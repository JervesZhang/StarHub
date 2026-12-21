"""批量就绪任务修订/重新启用；SQLite 元数据验证，不访问 Dataphin。"""
from __future__ import annotations

from contextlib import redirect_stdout, redirect_stderr
from datetime import datetime
from io import StringIO
import json
import os
import unittest
from unittest.mock import patch

from sqlalchemy import Integer, MetaData, create_engine, select
from sqlalchemy.dialects.mysql import TINYINT
from sqlalchemy.orm import Session, sessionmaker

from app.config import Settings
from app.exceptions import DataphinError
from app.models import CdcDataphinTask, CdcDwdTable, CdcSchema, CdcTable
from app.schemas import DwdTableCreate, DwdTableUpdate
from app.services import dataphin as dp, dataphin_tasks as dt, dwd_tables
from scripts import republish_dataphin_readiness as script

NOW = datetime(2026, 12, 11, 12, 30)


class ReadinessFixture(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite:///:memory:")
        self.addCleanup(self.engine.dispose)
        metadata = MetaData()
        for model in (CdcSchema, CdcTable, CdcDwdTable, CdcDataphinTask):
            # 只转换测试库 DDL，显式 id 避免 BIGINT 自增差异；不改生产模型。
            table = model.__table__.to_metadata(metadata)
            for column in table.columns:
                if isinstance(column.type, TINYINT):
                    column.type = Integer()
            table.create(self.engine)
        self.db = Session(self.engine, autoflush=False)
        self.addCleanup(self.db.close)
        with patch.dict(os.environ, {}, clear=True):
            self.config = Settings(
                _env_file=None, dataphin_dwd_readiness_cron="0 23 * * * ?",
                dataphin_dwd_readiness_day_cron="0 37 1 * * ?",
                dataphin_readiness_retry_interval=120, dataphin_readiness_retry_times=0,
            )
        self.enterContext(patch.object(dp, "get_settings", return_value=self.config))
        self.enterContext(patch.object(dt, "get_settings", return_value=self.config))
        self.enterContext(patch.object(dt, "require_create_ready"))
        self.enterContext(patch.object(dt, "dataphin_ready", return_value=True))
        self.enterContext(patch.object(dt, "dataphin_create_ready", return_value=True))
        self.enterContext(patch.object(dt, "current_operator", return_value="tester"))
        self.enterContext(patch.object(dp, "_template_id_value", return_value="731"))
        # 任意远端访问都令测试失败，包括默认预览。
        self.call = self.enterContext(patch.object(dp, "_call", side_effect=AssertionError("remote call")))
        self.next_id = 0

    def add(self, *, mode="hi", instance="i030", schema="bigdata", table=None, **task_values):
        self.next_id += 1
        n = self.next_id
        table = table or f"t{n}"
        sch = self.db.scalar(select(CdcSchema).where(
            CdcSchema.instance_name == instance, CdcSchema.schema_name == schema,
        ))
        if sch is None:
            sch = CdcSchema(
                id=n, instance_name=instance, schema_name=schema,
                server_id=184000 + n, init_server_id=194000 + n,
                enabled=1, created_at=NOW, updated_at=NOW,
            )
            self.db.add(sch)
        source = CdcTable(
            id=n, instance_name=instance, schema_name=schema, table_name=table,
            enabled=1, created_at=NOW, updated_at=NOW,
        )
        dwd = CdcDwdTable(
            id=n, src_instance=instance, src_schema=schema, src_table=table,
            table_mode=mode, business_db="biz", pk_columns=["id"], enabled=1,
            created_at=NOW, updated_at=NOW,
        )
        values = dict(
            id=n, task_name=dt.dwd_readiness_task_name(instance, schema, table, mode),
            task_kind=dt.KIND_DWD_READINESS, src_instance=instance, src_schema=schema,
            src_table=table, table_mode=mode, directory=f"/readiness/cdc-{instance}/{schema}",
            template_name=dp.TPL_DWD_READINESS,
            # 刻意保留历史模板：脚本应按 table_mode 修正，而非照搬这个值。
            schedule_template=dt.SCHEDULE_TEMPLATE_HOURLY,
            params_json=[{"Key": "keep", "Value": "original"}], upstream_json=["old"],
            status=dt.STATUS_SUCCEEDED, ops_status=dt.OPS_PUBLISHED,
            ops_synced_at=NOW, file_id=731 + n, node_id=f"n_{n}", submit_id=88,
            error_message="old", finished_at=NOW, operator="old",
            created_at=NOW, updated_at=NOW,
        )
        values.update(task_values)
        task = CdcDataphinTask(**values)
        self.db.add_all([source, dwd, task])
        self.db.commit()
        return task, dwd, source, sch

    def command(self, task):
        return dp._submit_command(dt._spec_from_row(task), task.file_id)


class TestBatchReadiness(ReadinessFixture):
    def test_default_preview_no_mutations_and_exact_latest_config(self):
        hourly, *_ = self.add()
        daily, *_ = self.add(mode="di")
        report = script.republish_readiness_tasks(self.db)
        self.assertEqual((report["scanned"], report["eligible"], report["queued"]), (2, 2, 0))
        self.assertEqual(report["target_config"]["hourly"]["CronExpression"], "0 23 0 * * ?")
        self.assertEqual(report["target_config"]["hourly"]["CustomScheduleConfig"]["StartTime"], "00:23")
        self.assertEqual(report["target_config"]["daily"]["CronExpression"], "0 37 1 * * ?")
        self.assertEqual(report["target_config"]["ExecuteRerunConfig"], {
            "FollowSystem": False, "CustomRerunInterval": "120", "CustomRerunTimes": "0",
        })
        self.assertFalse(self.db.dirty)
        self.assertFalse(self.db.new)
        for task in (hourly, daily):
            self.assertEqual(task.status, dt.STATUS_SUCCEEDED)
            self.assertEqual(task.submit_id, 88)
            self.assertEqual(task.upstream_json, ["old"])
        self.call.assert_not_called()

    def test_apply_all_modes_reuses_publish_path_and_preserves_identifiers(self):
        tasks = [self.add(mode=mode)[0] for mode in sorted(dwd_tables.DWD_MODES)]
        with patch.object(dt, "publish_task", wraps=dt.publish_task) as publish:
            report = script.republish_readiness_tasks(self.db, apply=True)
        self.assertEqual(publish.call_count, len(tasks))
        self.assertEqual(report["queued"], len(tasks))
        self.db.commit()
        for task in tasks:
            with self.subTest(mode=task.table_mode):
                self.db.refresh(task)
                self.assertEqual(task.status, dt.STATUS_PENDING)
                self.assertEqual(task.file_id, 731 + task.id)
                self.assertEqual(task.node_id, f"n_{task.id}")
                self.assertIsNone(task.submit_id)
                self.assertIsNone(task.ops_status)
                self.assertIsNone(task.error_message)
                self.assertIsNone(task.finished_at)
                self.assertEqual(task.operator, "tester")
                self.assertEqual(task.params_json, [{"Key": "keep", "Value": "original"}])
                self.assertEqual(task.upstream_json, [])
                command = self.command(task)
                self.assertEqual(command["ExecuteRerunConfig"], report["target_config"]["ExecuteRerunConfig"])
                is_day = task.table_mode in dt.DWD_DAY_MODES
                self.assertEqual(command["SchedulePeriod"], "DAILY" if is_day else "HOURLY")
                self.assertEqual(command["CronExpression"], "0 37 1 * * ?" if is_day else "0 23 0 * * ?")
        # 重复执行不重复入队。
        self.assertEqual(script.republish_readiness_tasks(self.db, apply=True)["queued"], 0)
        self.call.assert_not_called()

    def test_disabled_deleted_missing_sources_skipped_even_when_ops_published(self):
        for source_kind, reason in (
            ("dwd", "dwd_table_disabled_or_missing"),
            ("source", "source_table_disabled_or_missing"),
            ("schema", "schema_disabled_or_missing"),
        ):
            for change in ("disable", "delete", "missing"):
                with self.subTest(source_kind=source_kind, change=change):
                    task, dwd, source, sch = self.add(schema=f"s{self.next_id + 1}")
                    target = {"dwd": dwd, "source": source, "schema": sch}[source_kind]
                    if change == "disable":
                        target.enabled = 0
                    elif change == "delete":
                        target.deleted_at = NOW
                    else:
                        self.db.delete(target)
                    self.db.commit()
                    report = script.republish_readiness_tasks(
                        self.db, apply=True, instance=task.src_instance, schema=task.src_schema,
                    )
                    self.assertEqual(report["queued"], 0)
                    self.assertEqual(report["tasks"][0]["reason"], reason)
                    self.assertEqual(task.ops_status, dt.OPS_PUBLISHED)
                    self.assertEqual(task.submit_id, 88)

    def test_manual_offline_pause_cancel_and_active_tasks_skipped(self):
        cases = (
            ({"ops_status": dt.OPS_UNPUBLISHED}, "paused_or_unpublished"),
            ({"ops_status": dt.OPS_PAUSED}, "paused_or_unpublished"),
            ({"status": dt.STATUS_CANCELLED}, "cancelled_or_unknown_status"),
            ({"status": dt.STATUS_PENDING}, "already_queued"),
            ({"status": dt.STATUS_RUNNING}, "already_queued"),
            ({"ops_status": "unknown"}, "unknown_ops_status"),
            ({"node_id": None}, "no_published_node"),
            ({"table_mode": "unknown"}, "invalid_source_or_mode"),
        )
        for values, _ in cases:
            self.add(**values)
        report = script.republish_readiness_tasks(self.db, apply=True)
        self.assertEqual(report["queued"], 0)
        self.assertEqual([r["reason"] for r in report["tasks"]], [reason for _, reason in cases])
        self.assertFalse(self.db.dirty)

    def test_scope_kind_and_legacy_or_failed_published_nodes(self):
        first, *_ = self.add(ops_status=None)
        failed, *_ = self.add(status=dt.STATUS_FAILED)
        self.add(instance="i031")
        self.add(schema="other")
        self.add(task_kind=dt.KIND_DWD_LOAD)
        report = script.republish_readiness_tasks(self.db, instance="i030", schema="bigdata")
        self.assertEqual([r["id"] for r in report["tasks"]], [first.id, failed.id])
        self.assertEqual(report["eligible"], 1)
        self.assertEqual(report["tasks"][0]["reason"], "unknown_ops_status")
        with self.assertRaises(ValueError):
            script.republish_readiness_tasks(self.db, schema="bigdata")

    def test_missing_retry_partial_retry_or_invalid_hourly_cron_fail_before_writes(self):
        task, *_ = self.add()
        for interval, times, cron in ((None, None, "0 23 * * * ?"),
                                      (60, None, "0 23 * * * ?"),
                                      (60, 3, "0 23 5 * * ?")):
            with self.subTest(interval=interval, times=times, cron=cron):
                self.config.dataphin_readiness_retry_interval = interval
                self.config.dataphin_readiness_retry_times = times
                self.config.dataphin_dwd_readiness_cron = cron
                with self.assertRaises(DataphinError):
                    script.republish_readiness_tasks(self.db, apply=True)
                self.assertEqual(task.status, dt.STATUS_SUCCEEDED)
                self.assertFalse(self.db.dirty)

    def test_incomplete_create_configuration_fails_without_resetting_any_task(self):
        task, *_ = self.add()
        with patch.object(dt, "require_create_ready", side_effect=DataphinError("missing template")):
            with self.assertRaises(DataphinError):
                script.republish_readiness_tasks(self.db, apply=True)
        self.assertEqual(task.ops_status, dt.OPS_PUBLISHED)
        self.assertEqual(task.submit_id, 88)
        self.assertFalse(self.db.dirty)

    def test_main_default_preview_and_apply_commits_only_explicitly(self):
        task, *_ = self.add()
        for argv in ([], ["--apply"]):
            with (
                self.subTest(argv=argv),
                patch.object(script, "session_factory", return_value=sessionmaker(self.engine, autoflush=False)),
                patch.object(script.os, "chdir") as chdir,
                patch.object(script, "set_operator") as operator,
                redirect_stdout(StringIO()) as out, redirect_stderr(StringIO()),
            ):
                self.assertEqual(script.main(argv), 0)
                report = json.loads(out.getvalue())
                self.assertEqual(report["queued"], 1 if argv else 0)
                chdir.assert_called_once_with(script.ROOT)
                operator.assert_called_once_with("readiness-republish")
                self.db.refresh(task)
                self.assertEqual(task.status, dt.STATUS_PENDING if argv else dt.STATUS_SUCCEEDED)

    def test_main_mid_batch_failure_rolls_back_all_and_hides_credentials(self):
        first, *_ = self.add(mode="di")
        second, *_ = self.add()
        publish = dt.publish_task
        def fail_second(db, task_id):
            if task_id == second.id:
                raise RuntimeError("mysql://secret-password@example.invalid")
            return publish(db, task_id)
        with (
            patch.object(script, "session_factory", return_value=sessionmaker(self.engine, autoflush=False)),
            patch.object(script.os, "chdir"), patch.object(script, "set_operator"),
            patch.object(dt, "publish_task", side_effect=fail_second),
            redirect_stdout(StringIO()) as out, redirect_stderr(StringIO()) as err,
        ):
            self.assertEqual(script.main(["--apply"]), 2)
        self.assertEqual(out.getvalue(), "")
        self.assertNotIn("secret-password", err.getvalue())
        for task in (first, second):
            self.db.refresh(task)
            self.assertEqual(task.status, dt.STATUS_SUCCEEDED)
            self.assertEqual(task.schedule_template, dt.SCHEDULE_TEMPLATE_HOURLY)
            self.assertEqual(task.submit_id, 88)


class TestReadinessReenable(ReadinessFixture):
    def test_disable_without_dataphin_then_reenable_forces_current_configuration(self):
        for mode in sorted(dwd_tables.DWD_MODES):
            with self.subTest(mode=mode):
                task, dwd, *_ = self.add(mode=mode)
                # 配置未就绪时停用保留旧生产态；此前重新启用会被这个状态跳过。
                with patch.object(dt, "dataphin_ready", return_value=False):
                    dwd_tables.update_dwd_table(
                        self.db, dwd.src_instance, dwd.src_schema, dwd.src_table, mode,
                        DwdTableUpdate(enabled=False),
                    )
                self.db.commit()
                self.assertEqual(task.ops_status, dt.OPS_PUBLISHED)
                self.assertEqual(task.status, dt.STATUS_SUCCEEDED)
                dwd_tables.update_dwd_table(
                    self.db, dwd.src_instance, dwd.src_schema, dwd.src_table, mode,
                    DwdTableUpdate(enabled=True),
                )
                self.db.commit()
                self.assertEqual(task.status, dt.STATUS_PENDING)
                self.assertEqual(task.file_id, 731 + task.id)
                self.assertEqual(task.node_id, f"n_{task.id}")
                self.assertEqual(task.upstream_json, [])
                command = self.command(task)
                self.assertEqual(command["ExecuteRerunConfig"]["CustomRerunTimes"], "0")
                self.assertEqual(command["CronExpression"], "0 37 1 * * ?" if mode in dt.DWD_DAY_MODES else "0 23 0 * * ?")
        self.call.assert_not_called()

    def test_normal_offline_reenable_and_submission_time_config_are_current(self):
        task, dwd, *_ = self.add(mode="df")
        with patch.object(dp, "offline_batch_task") as offline:
            dwd_tables.update_dwd_table(
                self.db, "i030", "bigdata", dwd.src_table, "df", DwdTableUpdate(enabled=False),
            )
        self.db.commit()
        offline.assert_called_once()
        self.assertEqual(task.ops_status, dt.OPS_UNPUBLISHED)
        self.assertIsNone(task.node_id)
        self.assertEqual(script.republish_readiness_tasks(self.db)["eligible"], 0)
        dwd_tables.update_dwd_table(
            self.db, "i030", "bigdata", dwd.src_table, "df", DwdTableUpdate(enabled=True),
        )
        self.db.commit()
        self.assertEqual(task.status, dt.STATUS_PENDING)
        # 配置不固化在队列；以后台真正提交时加载的最新值为准。
        self.config.dataphin_dwd_readiness_day_cron = "0 42 2 * * ?"
        self.config.dataphin_readiness_retry_interval = 180
        self.config.dataphin_readiness_retry_times = 7
        command = self.command(task)
        self.assertEqual(command["CronExpression"], "0 42 2 * * ?")
        self.assertEqual(command["ExecuteRerunConfig"], {
            "FollowSystem": False, "CustomRerunInterval": "180", "CustomRerunTimes": "7",
        })
        self.assertEqual(task.file_id, 731 + task.id)
        self.call.assert_not_called()

    def test_revive_deleted_enabled_config_also_forces_enqueue(self):
        task, dwd, *_ = self.add(mode="df")
        dwd.enabled = 0
        dwd.deleted_at = NOW
        self.db.commit()
        dwd_tables.create_dwd_table(
            self.db, dwd.src_instance, dwd.src_schema,
            DwdTableCreate(src_table=dwd.src_table, table_mode="df", business_db="biz", pk_columns=["id"], enabled=True),
        )
        self.db.commit()
        self.assertEqual(dwd.enabled, 1)
        self.assertIsNone(dwd.deleted_at)
        self.assertEqual(task.status, dt.STATUS_PENDING)
        self.assertEqual(task.file_id, 731 + task.id)
        self.assertEqual(self.command(task)["SchedulePeriod"], "DAILY")

    def test_unchanged_enabled_or_unconfigured_enable_does_not_claim_new_publication(self):
        task, dwd, *_ = self.add()
        dwd_tables.update_dwd_table(
            self.db, "i030", "bigdata", dwd.src_table, "hi", DwdTableUpdate(enabled=True),
        )
        self.assertEqual(task.status, dt.STATUS_SUCCEEDED)
        dwd.enabled = 0
        self.db.commit()
        with patch.object(dt, "dataphin_create_ready", return_value=False):
            dwd_tables.update_dwd_table(
                self.db, "i030", "bigdata", dwd.src_table, "hi", DwdTableUpdate(enabled=True),
            )
        self.assertEqual(task.status, dt.STATUS_SUCCEEDED)
        self.call.assert_not_called()


if __name__ == "__main__":
    unittest.main()
