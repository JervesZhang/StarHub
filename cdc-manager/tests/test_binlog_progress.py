"""Binlog 位点采集与清理链路：采集目标选取、位点行计算、最新位点行清理。

采集落库走 MySQL 专有 `INSERT ... ON DUPLICATE KEY UPDATE`，sqlite 无法执行，
故拆成三段覆盖：目标选取与位点行计算为纯函数单测，行清理为 sqlite 真实 SQL 单测。
"""

from __future__ import annotations

from datetime import datetime
import unittest

from sqlalchemy import create_engine, delete, event, select
from sqlalchemy.orm import Session

from app.models import CdcBinlogOffset, CdcBinlogOffsetHistory, CdcSchema
from app.services.binlog_progress import (
    ROLE_SOURCE,
    ROLE_SOURCE_INIT,
    _collection_targets,
    _offset_row,
    purge_binlog_offsets,
    query_binlog_offsets,
)
from app.services.cache import CachedConnector, CachedSchema, CatalogSnapshot

_NOW_TS = 1_789_000_000.0
_COLLECT_TS = datetime(2026, 9, 16, 4, 0, 0)


def _schema(instance: str = "i010", schema: str = "open_plugin", *, enabled: bool = True):
    return CachedSchema(
        instance_name=instance,
        schema_name=schema,
        server_id=1,
        enabled=enabled,
        created_by="system",
        updated_by="system",
        created_at=None,
        updated_at=None,
    )


def _connector(name: str, role: str, *, desired_state: str = "RUNNING"):
    return CachedConnector(
        name=name,
        role=role,
        instance_name="i010",
        schema_name="open_plugin",
        desired_state=desired_state,
        config_json={},
        created_at=None,
        updated_at=None,
    )


def _snapshot(schemas, connectors):
    return CatalogSnapshot(
        instances={},
        schemas=list(schemas),
        tables=[],
        connectors={c.name: c for c in connectors},
        loaded_at=0.0,
    )


class CollectionTargetsTest(unittest.TestCase):
    """采集目标选取：init connector 收尾停止后不再采集，避免幽灵行复活。"""

    SRC = "cdc2kafka-i010-open_plugin"
    INIT = "cdc2kafka-init-i010-open_plugin"

    def test_running_init_is_collected(self):
        snap = _snapshot(
            [_schema()],
            [
                _connector(self.SRC, ROLE_SOURCE),
                _connector(self.INIT, ROLE_SOURCE_INIT, desired_state="RUNNING"),
            ],
        )
        self.assertEqual(
            [(self.SRC, "i010", "open_plugin", ROLE_SOURCE),
             (self.INIT, "i010", "open_plugin", ROLE_SOURCE_INIT)],
            _collection_targets(snap),
        )

    def test_stopped_init_is_skipped(self):
        """快照收尾后 init connector 置 STOPPED：其最新位点行不得再被写回。"""
        for state in ("STOPPED", "PAUSED"):
            with self.subTest(desired_state=state):
                snap = _snapshot(
                    [_schema()],
                    [
                        _connector(self.SRC, ROLE_SOURCE),
                        _connector(self.INIT, ROLE_SOURCE_INIT, desired_state=state),
                    ],
                )
                self.assertEqual(
                    [(self.SRC, "i010", "open_plugin", ROLE_SOURCE)],
                    _collection_targets(snap),
                )

    def test_absent_init_is_not_collected(self):
        """本轮从未创建过 init connector：不探测，避免 REST 404 触发整 topic 扫描。"""
        snap = _snapshot([_schema()], [_connector(self.SRC, ROLE_SOURCE)])
        self.assertEqual(
            [(self.SRC, "i010", "open_plugin", ROLE_SOURCE)],
            _collection_targets(snap),
        )

    def test_disabled_schema_skipped(self):
        snap = _snapshot(
            [_schema(enabled=False)],
            [
                _connector(self.SRC, ROLE_SOURCE),
                _connector(self.INIT, ROLE_SOURCE_INIT),
            ],
        )
        self.assertEqual([], _collection_targets(snap))


class OffsetRowTest(unittest.TestCase):
    """位点行计算：源库参数落列 + 跨文件估算用源库 max_binlog_size。"""

    def _row(self, *, role=ROLE_SOURCE, payload=None, master=None):
        return _offset_row(
            name="cdc2kafka-i010-open_plugin",
            instance="i010",
            schema="open_plugin",
            role=role,
            payload=payload if payload is not None else {"file": "mysql-bin.290505", "pos": 100},
            master=master,
            now_ts=_NOW_TS,
            collect_ts=_COLLECT_TS,
        )

    def test_master_variables_persisted(self):
        row = self._row(
            master={
                "file": "mysql-bin.290568",
                "pos": 275831525,
                "max_binlog_size": 536870912,
                "binlog_expire_logs_seconds": 604800,
            }
        )
        self.assertEqual(536870912, row["master_binlog_file_bytes"])
        self.assertEqual(604800, row["master_binlog_expire_sec"])

    def test_master_variables_absent_are_none(self):
        """权限/版本差异导致读不到时不报错，落 NULL 由估算回退兜底值。"""
        row = self._row(master={"file": "mysql-bin.290568", "pos": 275831525})
        self.assertIsNone(row["master_binlog_file_bytes"])
        self.assertIsNone(row["master_binlog_expire_sec"])

    def test_cross_file_uses_source_max_binlog_size(self):
        """跨 2 个文件：中间文件按源库 max_binlog_size 计，而非内置兜底值。"""
        row = self._row(
            payload={"file": "mysql-bin.290505", "pos": 193420358},
            master={
                "file": "mysql-bin.290507",
                "pos": 275831525,
                "max_binlog_size": 536870912,
            },
        )
        self.assertEqual(536870912 * 2 + 275831525 - 193420358, row["behind_bytes"])
        self.assertEqual(0, row["caught_up"])

    def test_init_role_behind_is_none(self):
        """init connector 以 snapshot 是否结束为准，不计算落后字节。"""
        row = self._row(
            role=ROLE_SOURCE_INIT,
            payload={"file": "mysql-bin.287164", "pos": 265648018, "snapshot": True},
        )
        self.assertIsNone(row["behind_bytes"])
        self.assertEqual(1, row["snapshot_in_progress"])
        self.assertEqual(0, row["caught_up"])

    def test_init_role_snapshot_done_caught_up(self):
        row = self._row(role=ROLE_SOURCE_INIT, payload={"file": "f", "pos": 1})
        self.assertEqual(1, row["caught_up"])




class BinlogQueryScopeTest(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite+pysqlite:///:memory:")

        @event.listens_for(self.engine, "connect")
        def _register_date_format(dbapi_connection, _connection_record):
            def _date_format(value, pattern):
                if value is None:
                    return None
                return datetime.fromisoformat(str(value)).strftime(pattern)

            dbapi_connection.create_function("date_format", 2, _date_format)

        CdcSchema.__table__.create(self.engine)
        CdcBinlogOffsetHistory.__table__.create(self.engine)
        self.db = Session(self.engine)
        self.addCleanup(self.db.close)

    def _add_history(self, row_id: int, name: str, schema: str | None, role: str):
        self.db.add(
            CdcBinlogOffsetHistory(
                id=row_id,
                connector_name=name,
                instance_name="i010",
                schema_name=schema,
                connector_role=role,
                snapshot_in_progress=0,
                caught_up=1,
                collect_ts=_COLLECT_TS,
            )
        )

    def test_instance_mode_schema_query_includes_shared_source_and_own_init_only(self):
        schema = CdcSchema(
            instance_name="i010",
            schema_name="sales",
            server_id=184001,
            init_server_id=184002,
            enabled=1,
            source_connector_mode="instance",
            created_by="tester",
            updated_by="tester",
            created_at=_COLLECT_TS,
            updated_at=_COLLECT_TS,
        )
        self.db.add(schema)
        self._add_history(1, "cdc2kafka-i010", None, ROLE_SOURCE)
        self._add_history(2, "cdc2kafka-init-i010-sales", "sales", ROLE_SOURCE_INIT)
        self._add_history(3, "cdc2kafka-i010-other", "other", ROLE_SOURCE)
        self._add_history(4, "cdc2kafka-init-i010-other", "other", ROLE_SOURCE_INIT)
        self.db.flush()

        rows = query_binlog_offsets(
            self.db,
            instance="i010",
            schema="sales",
            role=None,
            start=None,
            end=None,
            limit=20,
        )
        self.assertEqual(
            {"cdc2kafka-i010", "cdc2kafka-init-i010-sales"},
            {row.connector_name for row in rows},
        )

        source_rows = query_binlog_offsets(
            self.db,
            instance="i010",
            schema="sales",
            role=ROLE_SOURCE,
            start=None,
            end=None,
            limit=20,
        )
        self.assertEqual(["cdc2kafka-i010"], [row.connector_name for row in source_rows])

class PurgeBinlogOffsetsTest(unittest.TestCase):
    """最新位点行清理：只删指定 connector，历史样本按保留期留存。"""

    @classmethod
    def setUpClass(cls):
        cls.engine = create_engine("sqlite+pysqlite:///:memory:")
        CdcBinlogOffset.__table__.create(cls.engine)
        CdcBinlogOffsetHistory.__table__.create(cls.engine)

    def setUp(self):
        # 每例清空两表，避免用例间相互影响。
        with Session(self.engine) as session:
            session.execute(delete(CdcBinlogOffset))
            session.execute(delete(CdcBinlogOffsetHistory))
            session.commit()

    def _seed(self, session: Session, name: str) -> None:
        for model in (CdcBinlogOffset, CdcBinlogOffsetHistory):
            session.add(
                model(
                    connector_name=name,
                    instance_name="i010",
                    schema_name="open_plugin",
                    connector_role=ROLE_SOURCE,
                    caught_up=1,
                    collect_ts=_COLLECT_TS,
                )
            )
        session.commit()

    @staticmethod
    def _names(session: Session, model) -> list[str]:
        return sorted(session.scalars(select(model.connector_name)).all())

    def test_purges_only_named_connectors(self):
        keep = "cdc2kafka-i010-e_luteos"
        drop = "cdc2kafka-init-i010-e_luteos"
        with Session(self.engine) as session:
            self._seed(session, keep)
            self._seed(session, drop)
            self.assertEqual(1, purge_binlog_offsets(session, [drop]))
            session.commit()
            self.assertEqual([keep], self._names(session, CdcBinlogOffset))
            # 历史表不动：保留期由天级作业统一清理。
            self.assertEqual(
                sorted([drop, keep]), self._names(session, CdcBinlogOffsetHistory)
            )

    def test_blank_and_duplicate_names_are_safe(self):
        name = "cdc2kafka-init-i010-open_plugin"
        with Session(self.engine) as session:
            self._seed(session, name)
            self.assertEqual(0, purge_binlog_offsets(session, []))
            self.assertEqual(0, purge_binlog_offsets(session, ["", None]))
            self.assertEqual(1, purge_binlog_offsets(session, [name, name]))
            session.commit()
            self.assertEqual([], self._names(session, CdcBinlogOffset))

    def test_missing_name_is_noop(self):
        with Session(self.engine) as session:
            self._seed(session, "cdc2kafka-i010-e_luteos")
            self.assertEqual(0, purge_binlog_offsets(session, ["never-existed"]))
            self.assertEqual(1, len(self._names(session, CdcBinlogOffset)))


if __name__ == "__main__":
    unittest.main()
