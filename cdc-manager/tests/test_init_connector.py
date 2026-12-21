"""初始化轮次收尾判定：快照极快（未见 snapshot 标记）与无位点停滞两种极端。"""

from __future__ import annotations

import unittest
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest import mock

from app.connect_client import ConnectError
from app.exceptions import ConflictError
from app.services import init_connector as mod


class RoundTooYoungTest(unittest.TestCase):
    def _young(self, started_at, min_age):
        with mock.patch.object(
            mod, "get_settings", return_value=SimpleNamespace(init_monitor_min_age_sec=min_age)
        ):
            return mod._round_too_young(started_at)

    def test_within_window(self):
        now = datetime(2026, 9, 16, 10, 0, 0)
        with mock.patch.object(mod, "now_utc_naive", return_value=now):
            self.assertTrue(self._young(now - timedelta(seconds=30), 120))

    def test_past_window(self):
        now = datetime(2026, 9, 16, 10, 0, 0)
        with mock.patch.object(mod, "now_utc_naive", return_value=now):
            self.assertFalse(self._young(now - timedelta(seconds=121), 120))

    def test_zero_disables_guard(self):
        now = datetime(2026, 9, 16, 10, 0, 0)
        self.assertFalse(self._young(now, 0))

    def test_unknown_start(self):
        self.assertFalse(self._young(None, 120))


class OffsetsJudgementTest(unittest.TestCase):
    """判据不要求观测到 snapshot=true，只要求本轮产物存在且已摘标记。"""

    def _probe(self, read_ok, payload):
        return mock.patch.object(
            mod, "_read_offsets", return_value=(read_ok, payload)
        )

    def test_fast_snapshot_never_observed_marker(self):
        """快照快到监测未见 snapshot=true：本轮产物无标记即判定完成。"""
        with self._probe(True, {"file": "mysql-bin.000010", "pos": 4}):
            self.assertTrue(mod._init_offsets_done("c1"))

    def test_marker_still_present(self):
        with self._probe(True, {"file": "mysql-bin.000010", "pos": 4, "snapshot": True}):
            self.assertFalse(mod._init_offsets_done("c1"))

    def test_no_offsets_yet(self):
        with self._probe(True, None):
            self.assertFalse(mod._init_offsets_done("c1"))

    def test_read_failure_not_treated_as_done(self):
        with self._probe(False, None):
            self.assertFalse(mod._init_offsets_done("c1"))

    def test_stopped_without_offsets_is_error(self):
        """已停且无位点：位点不会再出现，等只会卡死，故直接判失败。"""
        with self._probe(True, None):
            self.assertEqual(
                mod._stopped_round_error("c1"),
                "init connector stopped without offsets",
            )

    def test_stopped_mid_snapshot_is_error(self):
        payload = {"file": "mysql-bin.000010", "pos": 4, "snapshot": True}
        with self._probe(True, payload):
            self.assertEqual(
                mod._stopped_round_error("c1"),
                "init connector stopped before snapshot completed",
            )

    def test_stopped_read_failure_not_judged(self):
        """位点读不到（Kafka / Connect 异常）：不可判定，等下一轮，不得当失败。"""
        with self._probe(False, None):
            self.assertIsNone(mod._stopped_round_error("c1"))

    def test_stopped_with_unmarked_offsets_not_judged(self):
        """位点已摘标记说明本轮其实完成（成功路径已先行判定），不判失败。"""
        with self._probe(True, {"file": "mysql-bin.000010", "pos": 4}):
            self.assertIsNone(mod._stopped_round_error("c1"))


class OffsetsClearanceTest(unittest.TestCase):
    """清空确认三态：读不到位点不能与「读到残留」「确认为空」混为一谈。"""

    def _verdict(self, read_ok, payload):
        with mock.patch.object(mod, "_read_offsets", return_value=(read_ok, payload)):
            return mod._offsets_clearance("c1")

    def test_clean(self):
        self.assertEqual(self._verdict(True, None), ("clean", None))

    def test_residual(self):
        payload = {"file": "mysql-bin.000010", "pos": 4}
        self.assertEqual(self._verdict(True, payload), ("residual", payload))

    def test_unknown_on_read_failure(self):
        self.assertEqual(self._verdict(False, None), ("unknown", None))


class ReadOffsetsDelegationTest(unittest.TestCase):
    """判定路径必须走权威读取：缓存里的上一轮位点会伪装成本轮快照产物。"""

    def test_delegates_to_exact_reader(self):
        payload = {"file": "mysql-bin.000010", "pos": 4}
        with mock.patch.object(
            mod, "read_offsets_exact", return_value=(True, payload)
        ) as probe:
            self.assertEqual(mod._read_offsets("c1"), (True, payload))
        probe.assert_called_once_with("c1")

    def test_error_is_undetermined_not_absent(self):
        """Kafka / Connect 异常：返回「不可判定」，不得退化成「无位点」（会误判失败）。"""
        with mock.patch.object(mod, "read_offsets_exact", side_effect=RuntimeError("kafka")):
            self.assertEqual(mod._read_offsets("c1"), (False, None))


class RoundStateTest(unittest.TestCase):
    """task 已 FAILED 而 connector 仍报 RUNNING：轮次必须判失败，不能无限等。"""

    def _state(self, connector_state, tasks):
        return mod._round_state(
            {"connector": {"state": connector_state}, "tasks": tasks}
        )

    def test_task_failed_escalates(self):
        self.assertEqual(
            self._state("RUNNING", [{"id": 0, "state": "FAILED"}]), "FAILED"
        )

    def test_all_running(self):
        self.assertEqual(
            self._state("RUNNING", [{"id": 0, "state": "RUNNING"}]), "RUNNING"
        )

    def test_rebalance_still_running(self):
        """rebalance / task 重启是瞬态的，不该把在跑的快照判失败。"""
        self.assertEqual(
            self._state("RUNNING", [{"id": 0, "state": "RESTARTING"}]), "RUNNING"
        )
        self.assertEqual(self._state("RUNNING", []), "RUNNING")

    def test_stopped_kept(self):
        self.assertEqual(self._state("STOPPED", [{"id": 0, "state": "STOPPED"}]), "STOPPED")

    def test_connector_failed_kept(self):
        self.assertEqual(self._state("FAILED", [{"id": 0, "state": "FAILED"}]), "FAILED")


class FinishVerdictTest(unittest.TestCase):
    def _judge(self, *, started_at, done, stopped_error, state, min_age=120):
        now = datetime(2026, 9, 16, 10, 0, 0)
        with mock.patch.object(
            mod, "_round_started_at", return_value=started_at
        ), mock.patch.object(mod, "_init_offsets_done", return_value=done), mock.patch.object(
            mod, "_stopped_round_error", return_value=stopped_error
        ), mock.patch.object(
            mod, "now_utc_naive", return_value=now
        ), mock.patch.object(
            mod,
            "get_settings",
            return_value=SimpleNamespace(init_monitor_min_age_sec=min_age),
        ):
            return mod._judge_finished_round(None, "i1", "db", "c1", state)

    def test_succeeded(self):
        started = datetime(2026, 9, 16, 9, 0, 0)
        self.assertEqual(
            self._judge(started_at=started, done=True, stopped_error=None, state="RUNNING"),
            (True, None),
        )

    def test_running_keeps_waiting(self):
        started = datetime(2026, 9, 16, 9, 0, 0)
        self.assertIsNone(
            self._judge(started_at=started, done=False, stopped_error=None, state="RUNNING")
        )

    def test_young_round_keeps_waiting(self):
        started = datetime(2026, 9, 16, 9, 59, 59)
        self.assertIsNone(
            self._judge(started_at=started, done=True, stopped_error=None, state="RUNNING")
        )

    def test_stopped_without_offsets_fails(self):
        started = datetime(2026, 9, 16, 9, 0, 0)
        self.assertEqual(
            self._judge(
                started_at=started,
                done=False,
                stopped_error="init connector stopped without offsets",
                state="STOPPED",
            ),
            (False, "init connector stopped without offsets"),
        )

    def test_stopped_mid_snapshot_fails(self):
        """连接器已停，快照不可能再完成：不能当成功，也不能无限等。"""
        started = datetime(2026, 9, 16, 9, 0, 0)
        self.assertEqual(
            self._judge(
                started_at=started,
                done=False,
                stopped_error="init connector stopped before snapshot completed",
                state="STOPPED",
            ),
            (False, "init connector stopped before snapshot completed"),
        )

    def test_stopped_unjudgeable_keeps_waiting(self):
        """读不到结论（位点读取失败）：已停也不能判失败，等下一轮监测重试。"""
        started = datetime(2026, 9, 16, 9, 0, 0)
        self.assertIsNone(
            self._judge(started_at=started, done=False, stopped_error=None, state="STOPPED")
        )

    def test_stopped_without_offsets_always_fails(self):
        """存活性：已停 + 无位点必须收尾，否则该库被永久占住。"""
        started = datetime(2026, 9, 16, 9, 0, 0)
        with mock.patch.object(
            mod, "_round_started_at", return_value=started
        ), mock.patch.object(
            mod, "_init_offsets_done", return_value=False
        ), mock.patch.object(
            mod, "_read_offsets", return_value=(True, None)
        ), mock.patch.object(
            mod, "now_utc_naive", return_value=datetime(2026, 9, 16, 10, 0, 0)
        ), mock.patch.object(
            mod,
            "get_settings",
            return_value=SimpleNamespace(init_monitor_min_age_sec=120),
        ):
            self.assertEqual(
                mod._judge_finished_round(None, "i1", "db", "c1", "STOPPED"),
                (False, "init connector stopped without offsets"),
            )

    def test_failed_state_ignores_min_age(self):
        started = datetime(2026, 9, 16, 9, 59, 59)
        self.assertEqual(
            self._judge(started_at=started, done=False, stopped_error=None, state="FAILED"),
            (False, "init connector FAILED"),
        )


class SourceOffsetsGateTest(unittest.TestCase):
    """init 轮次前置条件：增量 connector 存在且已落盘位点（消费起点已固定），不看运行态。"""

    def _gate(self, read_ok, payload, *, alive=True):
        db = mock.MagicMock()
        with mock.patch.object(mod, "is_alive", return_value=alive), mock.patch.object(
            mod, "_read_offsets", return_value=(read_ok, payload)
        ) as probe:
            mod.require_source_offsets(db, "i1", "db")
        return probe

    def test_recorded_offset_passes_without_any_status_check(self):
        """只看位点：已落盘即 P1 已固定，增量在暂停/重启也不阻断快照。"""
        probe = self._gate(True, {"file": "mysql-bin.000007", "pos": 4})
        probe.assert_called_once_with("cdc2kafka-i1-db")

    def test_in_progress_snapshot_marker_still_counts(self):
        """schema_only 抓 schema 期间可能写 snapshot 标记：位点已落盘即消费起点已固定。"""
        self._gate(True, {"file": "mysql-bin.000007", "pos": 4, "snapshot": True})

    def test_no_offset_blocks(self):
        with self.assertRaises(ConflictError) as ctx:
            self._gate(True, None)
        self.assertIn("cdc2kafka-i1-db", str(ctx.exception))

    def test_read_failure_blocks(self):
        with self.assertRaises(ConflictError) as ctx:
            self._gate(False, None)
        self.assertIn("cdc2kafka-i1-db", str(ctx.exception))

    def test_missing_connector_blocks_without_reading_offsets(self):
        """connector 已删：即便位点残留在 offsets topic 里也不得开快照。"""
        db = mock.MagicMock()
        with mock.patch.object(mod, "is_alive", return_value=False), mock.patch.object(
            mod, "_read_offsets"
        ) as probe:
            with self.assertRaises(ConflictError):
                mod.require_source_offsets(db, "i1", "db")
        probe.assert_not_called()


class DwdRebuildMarkerTest(unittest.TestCase):
    def test_only_enabled_selected_rebuild_modes_are_marked(self):
        from app.models import CdcDwdTable

        selected = [
            CdcDwdTable(src_table="t1", table_mode=mode, enabled=1,
                        first_hour_key="2026010100")
            for mode in ("hf", "df", "chain", "cur")
        ]
        untouched = CdcDwdTable(src_table="t2", table_mode="di", enabled=1,
                                first_hour_key="2026010100")
        db = mock.MagicMock()
        db.scalars.return_value.all.return_value = selected
        mod._reset_dwd_first_hour_keys(db, "i1", "db", ["t1"], "2026102214")
        self.assertEqual([row.first_hour_key for row in selected], ["2026102214"] * 4)
        self.assertEqual(untouched.first_hour_key, "2026010100")
        sql = str(db.scalars.call_args.args[0].compile(
            compile_kwargs={"literal_binds": True}
        ))
        for part in ("t1", "hf", "df", "chain", "cur", "enabled = 1"):
            self.assertIn(part, sql)
        self.assertNotIn("cdc_table.first_hour_key", sql)


class StartRoundFlowTest(unittest.TestCase):
    """轮次生命周期：删旧建新（冷启动快照），任何路径都不得调用 resume。"""

    def _run(
        self,
        state,
        *,
        managed,
        gate_error=None,
        cleared_read=(True, None),
        tombstones=0,
        repair_at=None,
        sink=None,
        topics_error=None,
    ):
        calls: list[tuple[str, str]] = [] if sink is None else sink
        # cleared_read 可传序列：按顺序取用，取到最后一个后重复（模拟修复后再次确认）。
        readings = list(cleared_read) if isinstance(cleared_read, list) else None

        def record(op):
            def inner(name, *args, **kwargs):
                calls.append((op, name))
                return {"connector": {"state": state or "RUNNING"}}

            return inner

        def verify(name):
            # 清空确认走 _read_offsets：connector 还在时应命中 REST，故插在 delete 之前。
            calls.append(("verify_offsets", name))
            if readings:
                return readings.pop(0) if len(readings) > 1 else readings[0]
            return cleared_read

        def purge(name):
            calls.append(("purge_offsets_tombstones", name))
            return tombstones

        client = mock.MagicMock()
        for op in ("stop", "delete_offsets", "delete_connector", "resume", "put_config"):
            setattr(client, op, record(op))
        client.create_connector = record("create_connector")
        with mock.patch.object(mod, "connect_client", client), mock.patch.object(
            mod, "_existing_state", return_value=state
        ), mock.patch.object(mod, "_round_managed", return_value=managed), mock.patch.object(
            mod, "_render_init_config", return_value={}
        ), mock.patch.object(
            mod, "require_schema_topics", side_effect=topics_error,
            return_value={"created": [], "existing": [], "errors": []},
        ), mock.patch.object(
            mod, "require_source_offsets", side_effect=gate_error
        ), mock.patch.object(
            mod, "_read_offsets", side_effect=verify
        ), mock.patch.object(
            mod, "purge_offsets_topic_tombstones", side_effect=purge
        ), mock.patch.object(
            mod, "_TOMBSTONE_REPAIR_AT", {} if repair_at is None else repair_at
        ), mock.patch(
            "app.services.catalog.upsert_connector_row"
        ) as upsert, mock.patch.object(mod, "_reset_dwd_first_hour_keys") as reset, \
            mock.patch.object(mod, "partition_hour_key", return_value="2026102214"):
            result = mod.start_init_round(None, "i1", "db", ["t1"])
            reset.assert_called_once_with(None, "i1", "db", ["t1"], "2026102214")
        return calls, result, upsert

    def test_rebuild_hour_follows_started_at_in_partition_timezone(self):
        from datetime import datetime

        started_at = datetime(2026, 10, 22, 5, 10)  # UTC, 13:10 Shanghai
        with mock.patch.object(mod, "require_source_offsets"), \
             mock.patch.object(mod, "_round_managed", return_value=False), \
             mock.patch.object(mod, "_render_init_config", return_value={}), \
             mock.patch.object(mod, "_existing_state", return_value=None), \
             mock.patch.object(mod, "_drop_stale_offsets"), \
             mock.patch.object(mod, "_require_absent_offsets_cleared"), \
             mock.patch.object(mod, "_reset_dwd_first_hour_keys") as reset, \
             mock.patch.object(mod.connect_client, "create_connector"), \
             mock.patch("app.services.catalog.upsert_connector_row"):
            mod.start_init_round(None, "i1", "db", ["t1"], started_at=started_at)
        self.assertEqual(reset.call_args.args[-1], mod.partition_hour_key(started_at))

    def test_schema_topic_failure_preserves_connector_and_offsets(self):
        from app.exceptions import KafkaTopicError

        for state in (None, "STOPPED"):
            with self.subTest(state=state):
                calls = []
                with self.assertRaisesRegex(KafkaTopicError, "history denied"):
                    self._run(state, managed=False, sink=calls, topics_error=KafkaTopicError("history denied"))
                self.assertEqual([], calls)

    def test_absent_clears_stale_offsets_then_creates(self):
        calls, result, upsert = self._run(None, managed=False)
        self.assertEqual(
            [op for op, _ in calls],
            ["delete_offsets", "verify_offsets", "create_connector"],
        )
        self.assertTrue(result["created"])
        upsert.assert_called_once()

    def test_finished_round_rebuilt_cold(self):
        for state, head in (("STOPPED", []), ("FAILED", ["stop"])):
            with self.subTest(state=state):
                calls, result, _ = self._run(state, managed=False)
                self.assertEqual(
                    [op for op, _ in calls],
                    [
                        *head,
                        "delete_offsets",
                        "verify_offsets",
                        "delete_connector",
                        "create_connector",
                    ],
                )
                self.assertFalse(result["created"])

    def test_clearance_verified_while_connector_still_exists(self):
        """常规路径的确认必须早于 delete_connector：connector 在，REST 才有权威答案，
        否则只能扫 connect-offsets topic（全分区遍历 + 持有库行锁）。"""
        calls, _, _ = self._run("STOPPED", managed=False)
        ops = [op for op, _ in calls]
        self.assertLess(ops.index("verify_offsets"), ops.index("delete_connector"))
        self.assertLess(ops.index("delete_offsets"), ops.index("verify_offsets"))

    def test_stopped_round_not_stopped_again(self):
        calls, _, _ = self._run("STOPPED", managed=False)
        self.assertNotIn(("stop", mod.init_source_name("i1", "db")), calls)

    def test_managed_round_waits_without_connect_calls(self):
        """受管轮次一律让位：connector 在否都一样，避免与监测线程的缺失判定打架。"""
        for state in (None, "RUNNING", "PAUSED", "FAILED", "STOPPED"):
            with self.subTest(state=state):
                with self.assertRaises(ConflictError):
                    self._run(state, managed=True)

    def test_missing_source_offsets_blocks_before_any_connect_call(self):
        """增量未落盘位点：一个 Connect 写操作都不该发生（连旧 connector 都不动）。"""
        blocked = ConflictError("增量 connector 尚无位点（消费起点未落盘）")
        for state in (None, "STOPPED", "FAILED"):
            with self.subTest(state=state):
                with self.assertRaises(ConflictError):
                    self._run(state, managed=False, gate_error=blocked)

    def test_never_resumes_or_puts_config(self):
        for state in (None, "STOPPED", "FAILED"):
            with self.subTest(state=state):
                calls, _, _ = self._run(state, managed=False)
                self.assertNotIn("resume", [op for op, _ in calls])
                self.assertNotIn("put_config", [op for op, _ in calls])

    def test_stale_offsets_block_create(self):
        """清完仍读到上一轮位点：不许建连——否则 initial_only 跳过快照，空转一轮却记为成功。"""
        stale = {"file": "mysql-bin.000010", "pos": 4}
        for state in (None, "STOPPED", "FAILED"):
            with self.subTest(state=state):
                with self.assertRaises(ConflictError) as ctx:
                    self._run(state, managed=False, cleared_read=(True, stale))
                self.assertIn("跳过快照", str(ctx.exception))
                self.assertIn("mysql-bin.000010:4", str(ctx.exception))

    def test_unverifiable_clearance_blocks_create(self):
        """位点清空后读不到结论：同样不建连，宁可下 tick 再来。"""
        with self.assertRaises(ConflictError) as ctx:
            self._run("STOPPED", managed=False, cleared_read=(False, None))
        self.assertIn("无法确认", str(ctx.exception))

    def test_verified_clear_create_proceeds(self):
        """确认无位点：正常冷启动（读到位点为空即放行，首轮同理）。"""
        calls, result, _ = self._run("STOPPED", managed=False)
        self.assertEqual(
            [op for op, _ in calls],
            ["delete_offsets", "verify_offsets", "delete_connector", "create_connector"],
        )
        self.assertFalse(result["created"])

    def test_stale_check_blocks_before_any_connect_write(self):
        """被拦下时不得留下任何 Connect 写痕迹（尤其没有 create_connector）。"""
        calls: list[tuple[str, str]] = []
        with self.assertRaises(ConflictError):
            self._run(
                None, managed=False, cleared_read=(True, {"pos": 4}), sink=calls
            )
        self.assertNotIn("create_connector", [op for op, _ in calls])

    def test_absent_residual_offsets_healed_by_tombstone(self):
        """connector 不在 + 扫到残留：官方 DELETE offsets 只会 404，按原始 key 写 tombstone 自救。"""
        stale = {"file": "mysql-bin.000010", "pos": 4}
        calls, result, _ = self._run(
            None,
            managed=False,
            cleared_read=[(True, stale), (True, None)],
            tombstones=1,
        )
        self.assertEqual(
            [op for op, _ in calls],
            [
                "delete_offsets",
                "verify_offsets",
                "purge_offsets_tombstones",
                "verify_offsets",
                "create_connector",
            ],
        )
        self.assertTrue(result["created"])
    def test_absent_repair_ineffective_keeps_blocking(self):
        """写了 tombstone 仍读到残留：不许建连（效果以读为准，不以「已发出写」为准）。"""
        stale = {"file": "mysql-bin.000010", "pos": 4}
        calls: list[tuple[str, str]] = []
        with self.assertRaises(ConflictError) as ctx:
            self._run(
                None,
                managed=False,
                cleared_read=[(True, stale), (True, stale)],
                tombstones=1,
                sink=calls,
            )
        self.assertIn("跳过快照", str(ctx.exception))
        self.assertEqual(
            [op for op, _ in calls].count("purge_offsets_tombstones"), 1
        )
        self.assertNotIn("create_connector", [op for op, _ in calls])

    def test_absent_repair_cools_down_without_rescanning(self):
        """修复无效后进入冷却：不再每 tick 扫数遍 topic（串行队列会被拖住）。"""
        stale = {"file": "mysql-bin.000010", "pos": 4}
        memo: dict[str, float] = {}
        for attempt in (1, 2):
            calls: list[tuple[str, str]] = []
            with self.subTest(attempt=attempt):
                with self.assertRaises(ConflictError) as ctx:
                    self._run(
                        None,
                        managed=False,
                        cleared_read=[(True, stale), (True, stale)],
                        tombstones=1,
                        repair_at=memo,
                        sink=calls,
                    )
                ops = [op for op, _ in calls]
                if attempt == 1:
                    self.assertEqual(ops.count("purge_offsets_tombstones"), 1)
                else:
                    # 冷却内：只做一次确认（扫描）即报错，不再写 tombstone。
                    self.assertEqual(ops, ["delete_offsets", "verify_offsets"])
                    self.assertIn("冷却", str(ctx.exception))

    def test_absent_unverifiable_does_not_tombstone(self):
        """读不到结论（Kafka 抖动）：不写 tombstone——无的放矢，且可能掩盖真实原因。"""
        calls: list[tuple[str, str]] = []
        with self.assertRaises(ConflictError) as ctx:
            self._run(
                None, managed=False, cleared_read=(False, None), tombstones=1, sink=calls
            )
        self.assertEqual([op for op, _ in calls], ["delete_offsets", "verify_offsets"])
        self.assertIn("无法确认", str(ctx.exception))

    def test_existing_round_never_writes_own_tombstone(self):
        """connector 还在时由官方 DELETE offsets 写 tombstone，控制面不重复写、不替它兜。"""
        stale = {"file": "mysql-bin.000010", "pos": 4}
        calls: list[tuple[str, str]] = []
        with self.assertRaises(ConflictError):
            self._run(
                "FAILED",
                managed=False,
                cleared_read=(True, stale),
                tombstones=1,
                sink=calls,
            )
        self.assertNotIn("purge_offsets_tombstones", [op for op, _ in calls])
        self.assertNotIn("create_connector", [op for op, _ in calls])


class StaleOffsetsTest(unittest.TestCase):
    """connector 不存在也要清位点：否则新建的 connector 会续跑旧位点、本轮无快照却报成功。"""

    def _call(self, exc):
        client = mock.MagicMock()
        client.delete_offsets.side_effect = exc
        with mock.patch.object(mod, "connect_client", client):
            return client, mod._drop_stale_offsets("c1")

    def test_clears_without_error(self):
        client, _ = self._call(None)
        client.delete_offsets.assert_called_once_with("c1")

    def test_tolerates_404(self):
        client, _ = self._call(ConnectError("connector not found", status_code=404))
        client.delete_offsets.assert_called_once_with("c1")

    def test_propagates_other_errors(self):
        boom = ConnectError("boom", status_code=500)
        with self.assertRaises(ConnectError):
            self._call(boom)


if __name__ == "__main__":
    unittest.main()
