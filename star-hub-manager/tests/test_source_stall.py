"""源连接器 binlog 停滞自愈：单次重启决策、heartbeat 解析与停滞状态行读写。"""

from datetime import datetime, timedelta
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from sqlalchemy import create_engine, delete, select
from sqlalchemy.orm import Session

from app.models import CdcSourceStallGuard
from app.services.source_stall import (
    ACTION_CAP,
    ACTION_RESTART,
    ACTION_WAIT,
    _WARNED_STALE,
    _decide_restart,
    _get_or_create_guard,
    _guard_by_connector,
    _heartbeat_ms,
    _restartable_connectors,
    _warn_stale_sample,
    position_advanced,
    purge_stall_guards,
)

_NOW = datetime(2026, 9, 15, 4, 36, 22)


class DecideRestartTest(unittest.TestCase):
    def test_first_restart_immediate(self):
        action, gate = _decide_restart(
            0, None, _NOW, restart_max=1, grace_sec=600
        )
        self.assertEqual(ACTION_RESTART, action)
        self.assertEqual(_NOW + timedelta(seconds=600), gate)

    def test_wait_within_grace_window(self):
        """重启后观察窗内：不重复动作、不告警。"""
        action, gate = _decide_restart(
            1, _NOW + timedelta(seconds=1), _NOW, restart_max=1, grace_sec=600
        )
        self.assertEqual(ACTION_WAIT, action)
        self.assertEqual(_NOW + timedelta(seconds=1), gate)

    def test_single_restart_only_then_cap(self):
        """只重启一次：观察窗结束后仍未推进即告警，不再重启。"""
        action, _ = _decide_restart(
            1, _NOW, _NOW, restart_max=1, grace_sec=600
        )
        self.assertEqual(ACTION_CAP, action)

    def test_cap_when_restart_disabled(self):
        """SOURCE_STALL_RESTART_MAX=0：只告警不重启。"""
        action, _ = _decide_restart(
            0, None, _NOW, restart_max=0, grace_sec=600
        )
        self.assertEqual(ACTION_CAP, action)

    def test_expired_grace_window_still_waits_when_below_max(self):
        """未重启过且门闸已过期：立即重启，不受旧门闸影响。"""
        action, gate = _decide_restart(
            0, _NOW - timedelta(seconds=1), _NOW, restart_max=1, grace_sec=600
        )
        self.assertEqual(ACTION_RESTART, action)
        self.assertEqual(_NOW + timedelta(seconds=600), gate)


class HeartbeatMsTest(unittest.TestCase):
    def test_numeric_string(self):
        self.assertEqual(10000, _heartbeat_ms({"heartbeat.interval.ms": "10000"}))
        self.assertEqual(10000, _heartbeat_ms({"heartbeat.interval.ms": 10000}))

    def test_missing_or_invalid(self):
        self.assertEqual(0, _heartbeat_ms({}))
        self.assertEqual(0, _heartbeat_ms(None))
        self.assertEqual(0, _heartbeat_ms({"heartbeat.interval.ms": ""}))
        self.assertEqual(0, _heartbeat_ms({"heartbeat.interval.ms": "abc"}))


class RestartableConnectorTest(unittest.TestCase):
    @patch("app.services.source_stall.cache.get_catalog")
    def test_instance_and_schema_incremental_sources_are_both_monitored(self, get_catalog):
        get_catalog.return_value = SimpleNamespace(connectors={
            "schema": SimpleNamespace(
                name="schema", role="source", desired_state="RUNNING",
                config_json={"heartbeat.interval.ms": "1000"},
            ),
            "instance": SimpleNamespace(
                name="instance", role="source_instance", desired_state="RUNNING",
                config_json={"heartbeat.interval.ms": "1000"},
            ),
            "init": SimpleNamespace(
                name="init", role="source_init", desired_state="RUNNING",
                config_json={"heartbeat.interval.ms": "1000"},
            ),
        })

        eligible, missing = _restartable_connectors(object())

        self.assertEqual({"schema", "instance"}, eligible)
        self.assertEqual(set(), missing)


class PositionAdvancedTest(unittest.TestCase):
    def test_same_file_and_pos_is_stalled(self):
        self.assertFalse(
            position_advanced("mysql-bin.290433", 94127445, "mysql-bin.290433", 94127445)
        )

    def test_pos_only(self):
        self.assertTrue(
            position_advanced("mysql-bin.290433", 94127445, "mysql-bin.290433", 94127531)
        )

    def test_file_only(self):
        self.assertTrue(
            position_advanced("mysql-bin.290433", 94127445, "mysql-bin.290434", 4)
        )


class GuardRowTest(unittest.TestCase):
    """停滞状态行按 connector_name（唯一键）存取：主键为自增 id。"""

    NAME = "cdc2kafka-i010-open_plugin"

    @classmethod
    def setUpClass(cls):
        cls.engine = create_engine("sqlite+pysqlite:///:memory:")
        CdcSourceStallGuard.__table__.create(cls.engine)

    def setUp(self):
        with Session(self.engine) as session:
            session.execute(delete(CdcSourceStallGuard))
            session.commit()

    def test_create_then_lookup_by_name(self):
        with Session(self.engine) as session:
            created = _get_or_create_guard(session, self.NAME, "i010", "open_plugin", _NOW)
            session.commit()
            self.assertIsNotNone(created.id)
            found = _guard_by_connector(session, self.NAME)
            self.assertIsNotNone(found)
            self.assertEqual(self.NAME, found.connector_name)
            self.assertEqual(0, found.restart_count)

    def test_get_or_create_is_idempotent(self):
        """重复调用不得插出第二行（connector_name 唯一键 + 先查后建）。"""
        with Session(self.engine) as session:
            _get_or_create_guard(session, self.NAME, "i010", "open_plugin", _NOW)
            session.commit()
            again = _get_or_create_guard(session, self.NAME, "i010", "open_plugin", _NOW)
            session.commit()
            rows = session.scalars(select(CdcSourceStallGuard)).all()
            self.assertEqual(1, len(rows))
            self.assertEqual(again.id, rows[0].id)

    def test_lookup_missing_returns_none(self):
        with Session(self.engine) as session:
            self.assertIsNone(_guard_by_connector(session, "never-existed"))

    def test_purge_removes_only_named(self):
        """connector 移除时清状态行：避免无界增长与同名重建继承旧计数。"""
        keep = "cdc2kafka-i010-e_luteos"
        with Session(self.engine) as session:
            for name in (self.NAME, keep):
                session.add(
                    CdcSourceStallGuard(
                        connector_name=name,
                        instance_name="i010",
                        schema_name="open_plugin",
                        restart_count=1,
                        updated_at=_NOW,
                    )
                )
            session.commit()
            self.assertEqual(1, purge_stall_guards(session, [self.NAME]))
            session.commit()
            left = session.scalars(select(CdcSourceStallGuard.connector_name)).all()
            self.assertEqual([keep], sorted(left))

    def test_purge_recreated_connector_starts_fresh(self):
        """同名 connector 重建后须从 0 次重启重新获得一次自愈机会。"""
        with Session(self.engine) as session:
            guard = _get_or_create_guard(session, self.NAME, "i010", "open_plugin", _NOW)
            guard.restart_count = 1
            session.commit()
            purge_stall_guards(session, [self.NAME])
            session.commit()
            fresh = _get_or_create_guard(session, self.NAME, "i010", "open_plugin", _NOW)
            self.assertEqual(0, fresh.restart_count)

    def test_purge_blank_names_is_noop(self):
        with Session(self.engine) as session:
            self.assertEqual(0, purge_stall_guards(session, []))
            self.assertEqual(0, purge_stall_guards(session, ["", None]))


class StaleSampleWarningTest(unittest.TestCase):
    """样本过期提示去重：采集停摆时每轮都过期，重复刷屏会掩盖停滞告警。"""

    NAME = "cdc2kafka-i010-open_plugin"

    def tearDown(self):
        _WARNED_STALE.discard(self.NAME)

    def test_warned_once_until_freshness_recovers(self):
        with self.assertLogs("star-hub-manager.source-stall", level="WARNING") as captured:
            _warn_stale_sample(self.NAME, _NOW)
            _warn_stale_sample(self.NAME, _NOW)
        self.assertEqual(1, len(captured.output))
        # 样本恢复新鲜后移除标记，使下一次停摆能再次提示。
        _WARNED_STALE.discard(self.NAME)
        with self.assertLogs("star-hub-manager.source-stall", level="WARNING") as again:
            _warn_stale_sample(self.NAME, _NOW)
        self.assertEqual(1, len(again.output))


if __name__ == "__main__":
    unittest.main()
