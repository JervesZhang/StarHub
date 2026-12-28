"""库级接入队列：增量位点未落盘时先让位（不预建 / 不 PUT / 不白等）。"""

from __future__ import annotations

import unittest
from contextlib import ExitStack
from types import SimpleNamespace
from unittest import mock

from app.exceptions import ConflictError
from app.services import onboard_tasks as mod


class BatchDefersWithoutSourceOffsetsTest(unittest.TestCase):
    """增量位点未落盘：加表任务的预建 / PUT 绝不落地（它们不随事务回滚）。"""

    def _row(self):
        return SimpleNamespace(
            id=1,
            instance_name="i1",
            schema_name="db",
            kind=mod.KIND_ADD_TABLES,
            tables_json={"tables": ["t1"]},
            operator="tester",
            started_at=None,
        )

    def test_conflict_before_side_effects(self):
        rows = [self._row()]
        with mock.patch(
            "app.services.init_connector.require_source_offsets",
            side_effect=ConflictError("增量 connector 尚无位点（消费起点未落盘）"),
        ), mock.patch.object(mod, "is_alive", return_value=True), mock.patch.object(
            mod, "set_operator"
        ), mock.patch(
            "app.services.catalog.get_schema_row",
            return_value=SimpleNamespace(enabled=True),
        ), mock.patch(
            "app.services.catalog.apply_queued_add_tables"
        ) as apply_tables, mock.patch(
            "app.services.init_connector.start_init_round"
        ) as start_round:
            with self.assertRaises(ConflictError):
                mod._run_init_batch(None, rows)
        apply_tables.assert_not_called()
        start_round.assert_not_called()

    def test_passes_batch_start_to_source_add_and_init_round(self):
        from datetime import datetime

        row = self._row()
        row.started_at = datetime(2026, 10, 22, 5, 10)
        with mock.patch.object(mod, "is_alive", return_value=True), \
             mock.patch.object(mod, "set_operator"), \
             mock.patch("app.services.catalog.get_schema_row",
                        return_value=SimpleNamespace(enabled=True)), \
             mock.patch("app.services.catalog.apply_queued_add_tables") as apply_tables, \
             mock.patch("app.services.init_connector.require_source_offsets"), \
             mock.patch("app.services.init_connector.start_init_round") as start_round, \
             mock.patch.object(mod, "_save_running_result"):
            mod._run_init_batch(None, [row])
        apply_tables.assert_called_once_with(
            None, "i1", "db", ["t1"], started_at=row.started_at
        )
        start_round.assert_called_once_with(
            None, "i1", "db", ["t1"], started_at=row.started_at
        )

    def test_disabled_schema_cancels_without_gate(self):
        rows = [self._row()]
        with mock.patch(
            "app.services.init_connector.require_source_offsets"
        ) as gate, mock.patch(
            "app.services.catalog.get_schema_row",
            return_value=SimpleNamespace(enabled=False),
        ), mock.patch.object(
            mod, "_stamp_rows"
        ) as stamp:
            mod._run_init_batch(None, rows)
        gate.assert_not_called()
        self.assertEqual(stamp.call_args.args[1], mod.STATUS_CANCELLED)


class TableInitSelectionTest(unittest.TestCase):
    def setUp(self):
        self.db = mock.MagicMock()
        self.db.scalars.return_value.all.return_value = []
        stack = ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(mock.patch.object(mod, "lock_schema_row"))
        stack.enter_context(mock.patch.object(mod, "set_operator"))
        stack.enter_context(mock.patch.object(mod, "is_alive", return_value=True))
        stack.enter_context(mock.patch("app.services.catalog.get_schema_row", return_value=SimpleNamespace(enabled=True)))
        self.apply = stack.enter_context(mock.patch("app.services.catalog.apply_queued_add_tables", return_value={}))
        self.gate = stack.enter_context(mock.patch("app.services.init_connector.require_source_offsets"))
        self.start = stack.enter_context(mock.patch("app.services.init_connector.start_init_round", return_value={}))
        self.finish = stack.enter_context(mock.patch.object(mod, "_cas_stamp_active"))
        self.save = stack.enter_context(mock.patch.object(mod, "_save_running_result"))

    def add(self, task_id, names, skip):
        row = mod.enqueue_add_tables(self.db, "i1", "db", names, skip_init_tables=skip)
        row.id = task_id
        return row

    def test_all_incremental_add_finishes_without_snapshot(self):
        row = self.add(1, ["a", "b"], ["a", "b"])
        self.assertEqual(mod.task_out(row)["init_tables"], [])
        mod._run_init_batch(self.db, [row])
        self.apply.assert_called_once_with(self.db, "i1", "db", ["a", "b"], started_at=None)
        self.gate.assert_not_called()
        self.start.assert_not_called()
        self.finish.assert_called_once_with(self.db, [1], mod.STATUS_SUCCEEDED, result={"add_tables": {}})
        self.save.assert_not_called()

    def test_merged_add_and_manual_snapshot_keep_separate_table_sets(self):
        mixed = self.add(1, ["a", "b"], ["b"])
        incremental = self.add(2, ["c"], ["c"])
        manual = SimpleNamespace(id=3, kind=mod.KIND_SNAPSHOT, tables_json={"tables": ["d"]})
        mod._run_init_batch(self.db, [mixed, incremental, manual])
        self.apply.assert_called_once_with(self.db, "i1", "db", ["a", "b", "c"], started_at=None)
        self.start.assert_called_once_with(self.db, "i1", "db", ["a", "d"], started_at=None)
        self.assertEqual(self.finish.call_args.args[1], [2])
        self.assertEqual(self.save.call_args.args[1], [1, 3])

    def test_drop_last_snapshot_table_does_not_restore_default(self):
        row = self.add(1, ["a", "b"], ["b"])
        self.db.execute.return_value.scalars.return_value.all.return_value = [row]
        mod.drop_tables_from_pending(self.db, "i1", "db", ["a"])
        self.assertEqual(mod.task_tables(row), ["b"])
        self.assertEqual(mod.task_init_tables(row), [])
        self.assertEqual(row.status, mod.STATUS_PENDING)

    def test_readiness_only_tracks_tables_with_snapshots(self):
        mixed = self.add(1, ["a", "b"], ["b"])
        incremental = self.add(2, ["c"], ["c"])
        mixed.finished_at = mixed.created_at
        incremental.finished_at = incremental.created_at
        self.db.scalars.return_value.all.return_value = [mixed, incremental]
        self.assertEqual(mod.running_init_snapshot(self.db)[1], {("i1", "db"): {"a"}})
        self.assertEqual(mod.last_init_finished_by_table(self.db), {("i1", "db", "a"): mixed.finished_at})
        self.db.scalars.return_value.all.return_value = [incremental]
        self.assertEqual(mod.running_init_snapshot(self.db), ({}, {}))


class RoundOwnershipTest(unittest.TestCase):
    """队列的「有轮次在管」必须与 init_connector 同一判据（否则 stale 恢复会抢跑重试）。"""

    def test_delegates_to_round_managed(self):
        with mock.patch(
            "app.services.init_connector._round_managed", return_value=True
        ) as managed:
            self.assertTrue(mod._init_round_active(None, "i1", "db"))
        managed.assert_called_once_with(None, "i1", "db")


class InitFinishedByTableTest(unittest.TestCase):
    """采样下界按表保留；合并收尾同 finished_at 的任务表并集不丢。"""

    def test_same_finished_at_merges_tables(self):
        from datetime import datetime

        ts = datetime(2026, 10, 22, 6, 0)
        rows = [
            SimpleNamespace(
                instance_name="i1",
                schema_name="db",
                finished_at=ts,
                status=mod.STATUS_SUCCEEDED,
                tables_json={"tables": ["a"]},
            ),
            SimpleNamespace(
                instance_name="i1",
                schema_name="db",
                finished_at=ts,
                status=mod.STATUS_SUCCEEDED,
                tables_json={"tables": ["b"]},
            ),
        ]
        db = mock.MagicMock()
        db.scalars.return_value.all.return_value = rows
        out = mod.last_init_finished_by_table(db)
        self.assertEqual(out[("i1", "db", "a")], ts)
        self.assertEqual(out[("i1", "db", "b")], ts)

    def test_later_round_does_not_erase_other_table_floor(self):
        from datetime import datetime

        t1 = datetime(2026, 10, 22, 6, 0)
        t2 = datetime(2026, 10, 22, 7, 0)
        rows = [
            SimpleNamespace(
                instance_name="i1",
                schema_name="db",
                finished_at=t1,
                status=mod.STATUS_SUCCEEDED,
                tables_json={"tables": ["a"]},
            ),
            SimpleNamespace(
                instance_name="i1",
                schema_name="db",
                finished_at=t2,
                status=mod.STATUS_SUCCEEDED,
                tables_json={"tables": ["b"]},
            ),
        ]
        db = mock.MagicMock()
        db.scalars.return_value.all.return_value = rows
        out = mod.last_init_finished_by_table(db)
        self.assertEqual(out[("i1", "db", "a")], t1)
        self.assertEqual(out[("i1", "db", "b")], t2)


class RunningInitSnapshotTest(unittest.TestCase):
    def test_single_query_builds_rounds_and_tables(self):
        from datetime import datetime

        rows = [
            SimpleNamespace(
                instance_name="i1",
                schema_name="db",
                started_at=datetime(2026, 10, 22, 5, 0),
                created_at=datetime(2026, 10, 22, 4, 50),
                tables_json={"tables": ["a"]},
            ),
            SimpleNamespace(
                instance_name="i1",
                schema_name="db",
                started_at=datetime(2026, 10, 22, 5, 10),
                created_at=datetime(2026, 10, 22, 5, 5),
                tables_json={"tables": ["b"]},
            ),
        ]
        db = mock.MagicMock()
        db.scalars.return_value.all.return_value = rows
        rounds, tables = mod.running_init_snapshot(db)
        self.assertEqual(rounds[("i1", "db")], datetime(2026, 10, 22, 5, 0))
        self.assertEqual(tables[("i1", "db")], {"a", "b"})


if __name__ == "__main__":
    unittest.main()
