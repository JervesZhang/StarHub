"""已发布节点重新发布：入队、幂等保护、FileId 复用与当前配置生效（无外部调用）。"""

from __future__ import annotations

import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from app.services import dataphin as dp
from app.services import dataphin_tasks as dt


def task(**overrides):
    values = dict(
        id=7,
        task_name="cdc_ods_load_i012_bigdata",
        task_kind=dt.KIND_ODS_LOAD,
        src_instance="i012",
        src_schema="bigdata",
        src_table=None,
        table_mode=None,
        directory="/ingestion/cdc-i012/bigdata",
        template_name=dt.TPL_ODS_LOAD,
        schedule_template="Mysql-CDC-小时调度",
        params_json=[{"Key": "bizhour", "Value": "$[HH-1/24]"}],
        upstream_json=["cdc_schema_ingestion_i012"],
        file_id=731,
        node_id="n_old",
        submit_id=88,
        status=dt.STATUS_SUCCEEDED,
        ops_status=dt.OPS_PUBLISHED,
        ops_synced_at="old",
        error_message="old error",
        finished_at="old",
        operator="old",
        updated_at=None,
    )
    values.update(overrides)
    return SimpleNamespace(**values)


class DataphinTaskFixture(unittest.TestCase):
    def setUp(self):
        self.db = MagicMock()
        self.row = task()
        self.lookup = self.enterContext(patch.object(dt, "_task_row", side_effect=lambda *a, **k: self.row))
        self.enterContext(patch.object(dt, "dataphin_ready", return_value=True))
        self.disabled = self.enterContext(patch.object(dt, "_source_disabled_reason", return_value=None))
        self.ready = self.enterContext(patch.object(dt, "require_create_ready"))
        self.enterContext(patch.object(dt, "current_operator", return_value="tester"))
        self.node = self.enterContext(patch.object(dp, "lookup_published_node", return_value={"node_id": "n_new"}))
        self.offline = self.enterContext(patch.object(dp, "offline_batch_task"))


class TestPublishTask(DataphinTaskFixture):
    def test_published_paused_and_unsynced_production_nodes_reenqueue(self):
        for ops_status in (dt.OPS_PUBLISHED, dt.OPS_PAUSED, None):
            with self.subTest(ops_status=ops_status):
                self.row = task(ops_status=ops_status)
                self.assertIs(dt.publish_task(self.db, 7), self.row)
                self.assertEqual(self.row.status, dt.STATUS_PENDING)
                self.assertEqual(self.row.file_id, 731)
                self.assertEqual(self.row.node_id, "n_old")
                self.assertIsNone(self.row.submit_id)
                self.assertIsNone(self.row.ops_status)
                self.assertIsNone(self.row.ops_synced_at)
                self.assertIsNone(self.row.error_message)
                self.assertIsNone(self.row.finished_at)
                self.assertEqual(self.row.operator, "tester")
        self.lookup.assert_called_with(self.db, 7, for_update=True)
        self.assertEqual(self.ready.call_count, 3)
        self.offline.assert_not_called()

    def test_production_node_without_recorded_file_id_can_reenqueue_for_probe(self):
        self.row.file_id = None
        dt.publish_task(self.db, 7)
        self.assertEqual(self.row.status, dt.STATUS_PENDING)
        self.assertIsNone(self.row.file_id)
        self.assertEqual(self.row.node_id, "n_old")

    def test_pending_running_and_duplicate_requests_are_rejected(self):
        for status in (dt.STATUS_PENDING, dt.STATUS_RUNNING):
            with self.subTest(status=status):
                self.row = task(status=status)
                with self.assertRaises(dt.ConflictError):
                    dt.publish_task(self.db, 7)
                self.assertEqual(self.row.submit_id, 88)
        self.row = task()
        dt.publish_task(self.db, 7)
        with self.assertRaises(dt.ConflictError):
            dt.publish_task(self.db, 7)

    def test_disabled_source_rejects_republish_and_manual_publish(self):
        self.disabled.return_value = "schema_disabled"
        for ops_status in (dt.OPS_PUBLISHED, dt.OPS_UNPUBLISHED):
            with self.subTest(ops_status=ops_status):
                self.row = task(ops_status=ops_status)
                with self.assertRaisesRegex(dt.ConflictError, "source disabled"):
                    dt.publish_task(self.db, 7)
                self.assertEqual(self.row.status, dt.STATUS_SUCCEEDED)
                self.assertEqual(self.row.submit_id, 88)
        self.ready.assert_not_called()

    def test_missing_create_configuration_does_not_reset_row(self):
        self.ready.side_effect = dt.DataphinError("missing template")
        with self.assertRaisesRegex(dt.DataphinError, "missing template"):
            dt.publish_task(self.db, 7)
        self.assertEqual(self.row.status, dt.STATUS_SUCCEEDED)
        self.assertEqual(self.row.ops_status, dt.OPS_PUBLISHED)
        self.assertEqual(self.row.submit_id, 88)
        self.db.flush.assert_not_called()

    def test_unpublished_node_uses_same_queue_path(self):
        self.row.ops_status = dt.OPS_UNPUBLISHED
        self.assertIs(dt.publish_task(self.db, 7), self.row)
        self.ready.assert_called_once()
        self.assertEqual(self.row.status, dt.STATUS_PENDING)
        self.assertEqual(self.row.file_id, 731)
        self.assertEqual(self.row.node_id, "n_old")
        self.assertIsNone(self.row.submit_id)
        self.assertIsNone(self.row.ops_status)

    def test_unpublished_node_without_identifiers_can_enqueue_first_submit(self):
        self.row = task(ops_status=dt.OPS_UNPUBLISHED, file_id=None, node_id=None, submit_id=None)
        dt.publish_task(self.db, 7)
        self.ready.assert_called_once()
        self.assertEqual(self.row.status, dt.STATUS_PENDING)
        self.assertIsNone(self.row.file_id)
        self.assertIsNone(self.row.node_id)

    def test_drain_missing_current_node_id_fails_without_losing_old_production_node(self):
        dt.publish_task(self.db, 7)
        self.db.scalars.return_value.all.return_value = [self.row]
        with (
            patch.object(dt, "dataphin_create_ready", return_value=True),
            patch.object(dt, "_recover_stale_running", return_value=0),
            patch.object(dt, "_upstream_blocked", return_value=False),
            patch.object(dp, "ensure_task_file", return_value=731),
            patch.object(dp, "prepare_submit_command", return_value={"FileId": 731}),
            patch.object(dp, "_call", return_value={"Success": True}),
            patch.object(dp, "get_batch_task_info", return_value={
                "node_id": "n_old", "published": True,
            }),
            self.assertLogs(dt.LOG, level="ERROR"),
        ):
            self.assertEqual(dt.drain_dataphin_tasks(self.db), 0)
        self.assertEqual(self.row.status, dt.STATUS_FAILED)
        self.assertEqual(self.row.node_id, "n_old")
        self.assertEqual(self.row.file_id, 731)
        self.assertIsNone(self.row.submit_id)
        self.assertIn("no NodeId", self.row.error_message)
        self.offline.assert_not_called()

    def test_successful_republish_can_return_same_node_without_submit_id(self):
        dt.publish_task(self.db, 7)
        self.db.scalars.return_value.all.return_value = [self.row]
        with (
            patch.object(dt, "dataphin_create_ready", return_value=True),
            patch.object(dt, "_recover_stale_running", return_value=0),
            patch.object(dt, "_upstream_blocked", return_value=False),
            patch.object(dp, "ensure_task_file", return_value=731),
            patch.object(dp, "submit_and_publish", return_value=SimpleNamespace(
                file_id=731, node_id="n_old", submit_id=None, published=True,
            )),
        ):
            self.assertEqual(dt.drain_dataphin_tasks(self.db), 1)
        self.assertEqual(self.row.node_id, "n_old")
        self.assertIsNone(self.row.submit_id)
        self.assertEqual(self.row.ops_status, dt.OPS_PUBLISHED)
        self.assertEqual(self.row.status, dt.STATUS_SUCCEEDED)

    def test_republish_drain_reuses_file_and_current_schedule_and_retry_configuration(self):
        settings = SimpleNamespace(
            dataphin_hourly_cron="0 15 * * * ?",
            dataphin_dwd_readiness_cron="0 20 * * * ?",
            dataphin_dwd_readiness_day_cron="0 30 1 * * ?",
            dataphin_ingestion_retry_interval=60,
            dataphin_ingestion_retry_times=3,
            dataphin_readiness_retry_interval=120,
            dataphin_readiness_retry_times=5,
        )
        cases = [
            (dt.KIND_ODS_LOAD, dt.TPL_ODS_LOAD, "Mysql-CDC-小时调度", "HOURLY", settings.dataphin_hourly_cron, "60", "3"),
            (dt.KIND_DWD_READINESS, dt.TPL_DWD_READINESS, dt.SCHEDULE_TEMPLATE_DWD_READINESS, "HOURLY", settings.dataphin_dwd_readiness_cron, "120", "5"),
            (dt.KIND_DWD_READINESS, dt.TPL_DWD_READINESS, dt.SCHEDULE_TEMPLATE_DWD_READINESS_DAY, "DAILY", settings.dataphin_dwd_readiness_day_cron, "120", "5"),
        ]
        for kind, template, schedule, period, cron, interval, times in cases:
            with self.subTest(kind=kind, period=period):
                self.row = task(task_kind=kind, template_name=template, schedule_template=schedule)
                dt.publish_task(self.db, 7)
                self.db.scalars.return_value.all.return_value = [self.row]
                with (
                    patch.object(dt, "dataphin_create_ready", return_value=True),
                    patch.object(dt, "_recover_stale_running", return_value=0),
                    patch.object(dt, "_upstream_blocked", return_value=False),
                    patch.object(dt, "get_settings", return_value=settings),
                    patch.object(dp, "get_settings", return_value=settings),
                    patch.object(dp, "ensure_task_file", return_value=731) as ensure,
                    patch.object(dp, "submit_and_publish", return_value=SimpleNamespace(file_id=731, node_id="n_new", submit_id=None)) as submit,
                ):
                    self.assertEqual(dt.drain_dataphin_tasks(self.db), 1)
                    spec, file_id = submit.call_args.args
                    self.assertEqual(file_id, 731)
                    self.assertEqual(submit.call_args.kwargs, {})
                    self.assertEqual(spec.cron_expression, cron)
                    self.assertEqual(spec.schedule_period, period)
                    self.assertEqual(spec.params, self.row.params_json)
                    self.assertEqual(spec.upstreams, self.row.upstream_json)
                    self.assertEqual(dp._execute_rerun_config(spec), {
                        "FollowSystem": False,
                        "CustomRerunInterval": interval,
                        "CustomRerunTimes": times,
                    })
                ensure.assert_called_once_with(spec, 731)
                self.assertEqual(self.row.status, dt.STATUS_SUCCEEDED)
                self.assertEqual(self.row.ops_status, dt.OPS_PUBLISHED)
                self.assertEqual(self.row.node_id, "n_new")
                self.assertIsNone(self.row.submit_id)
        self.offline.assert_not_called()


class TestRepublishUpstreams(DataphinTaskFixture):
    def test_publish_and_retry_refresh_only_current_dag_dependencies(self):
        cases = (
            (dt.KIND_SCHEMA_INGESTION, []),
            # 历史 evolve 不在现行 DAG，重发时保留原 upstream_json
            (dt.KIND_SCHEMA_EVOLVE, ["cdc_ods_load_i012_bigdata"]),
            (dt.KIND_ODS_LOAD, ["cdc_schema_ingestion_i012"]),
            (dt.KIND_DWD_LOAD, ["cdc_schema_ingestion_i012"]),
            (dt.KIND_DWD_READINESS, []),
            (dt.KIND_STG_LOAD, ["cdc_ods_load_i012_bigdata"]),
        )
        for action in (dt.publish_task, dt.retry_task):
            for kind, expected in cases:
                with self.subTest(action=action.__name__, kind=kind):
                    self.row = task(
                        task_kind=kind, status=dt.STATUS_FAILED,
                        upstream_json=["cdc_ods_load_i012_bigdata"],
                        params_json=[{"Key": "max_workers", "Value": "12"}],
                    )
                    params = self.row.params_json
                    action(self.db, 7)
                    self.assertEqual(self.row.upstream_json, expected)
                    self.assertIs(self.row.params_json, params)
                    self.assertEqual(self.row.directory, "/ingestion/cdc-i012/bigdata")
                    self.assertEqual(self.row.template_name, dt.TPL_ODS_LOAD)
                    self.assertEqual(self.row.schedule_template, dt.SCHEDULE_TEMPLATE_HOURLY)
                    self.assertEqual(self.row.file_id, 731)
                    self.assertEqual(self.row.node_id, "n_old")
                    self.assertEqual(self.row.status, dt.STATUS_PENDING)

    def test_dwd_republish_sends_current_dependency_through_real_sdk(self):
        import json
        import os
        from alibabacloud_dataphin_public20230630.client import Client
        from alibabacloud_tea_openapi.models import Config
        from app.config import Settings

        with patch.dict(os.environ, {}, clear=True):
            settings = Settings(_env_file=None, dataphin_tenant_id=11, dataphin_project_id=22)
        self.enterContext(patch.object(dt, "get_settings", return_value=settings))
        self.enterContext(patch.object(dp, "get_settings", return_value=settings))
        client = Client(Config(access_key_id="test", access_key_secret="test",
                               endpoint="example.invalid"))
        wire = self.enterContext(patch.object(client, "call_api", return_value={
            "body": {"Success": True, "SubmitResult": {"NodeId": "n_old"}},
        }))
        self.enterContext(patch.object(dp, "_client", return_value=client))
        self.enterContext(patch.object(dp, "require_template_id", return_value="731"))
        self.enterContext(patch.object(dp, "get_batch_task_info", return_value={
            "outputs": ["cdc_dwd_load_i012_bigdata"],
        }))
        resolved = self.enterContext(patch.object(
            dp, "_resolved_upstreams", side_effect=lambda spec, file_id: [
                dp._physical_upstream(name, "n_ingest") for name in spec.upstreams
            ],
        ))
        self.row = task(task_kind=dt.KIND_DWD_LOAD, template_name=dt.TPL_DWD_LOAD,
                        task_name="cdc_dwd_load_i012_bigdata",
                        upstream_json=["cdc_ods_load_i012_bigdata"])
        dt.publish_task(self.db, 7)
        self.db.scalars.return_value.all.return_value = [self.row]
        self.db.scalars.return_value.first.return_value = None
        with (
            patch.object(dt, "dataphin_create_ready", return_value=True),
            patch.object(dt, "_recover_stale_running", return_value=0),
            patch.object(dp, "ensure_task_file", return_value=731),
        ):
            self.assertEqual(dt.drain_dataphin_tasks(self.db), 1)
        # Check both the queue gate and the final JSON after SDK shrink serialization.
        gate = str(self.db.scalars.call_args.args[0].compile(
            compile_kwargs={"literal_binds": True},
        ))
        self.assertIn("cdc_schema_ingestion_i012", gate)
        self.assertNotIn("cdc_schema_evolve_i012_bigdata", gate)
        self.assertNotIn("cdc_ods_load_i012_bigdata", gate)
        wire.assert_called_once()
        params, request, _ = wire.call_args.args
        self.assertEqual(params.action, "SubmitBatchTask")
        command = json.loads(request.body["SubmitCommand"])
        self.assertEqual(command["FileId"], 731)
        self.assertEqual(command["UpStreamList"], [
            dp._physical_upstream("cdc_schema_ingestion_i012", "n_ingest"),
        ])
        self.assertEqual(resolved.call_args.args[0].upstreams,
                         ["cdc_schema_ingestion_i012"])
        self.assertEqual(self.row.node_id, "n_old")
        self.assertEqual(self.row.status, dt.STATUS_SUCCEEDED)

    def test_disabled_or_queued_task_does_not_refresh_dependencies(self):
        for status, reason in ((dt.STATUS_PENDING, None), (dt.STATUS_SUCCEEDED, "schema_disabled")):
            with self.subTest(status=status):
                self.row = task(task_kind=dt.KIND_DWD_LOAD, status=status,
                                upstream_json=["cdc_ods_load_i012_bigdata"])
                self.disabled.return_value = reason
                with self.assertRaises(dt.ConflictError):
                    dt.publish_task(self.db, 7)
                self.assertEqual(self.row.upstream_json, ["cdc_ods_load_i012_bigdata"])


class TestOfflineDuringRepublish(DataphinTaskFixture):
    def test_pending_and_running_republish_cannot_be_offlined(self):
        for status in (dt.STATUS_PENDING, dt.STATUS_RUNNING):
            with self.subTest(status=status):
                self.row = task(status=status, ops_status=None)
                with self.assertRaisesRegex(dt.ConflictError, "cannot offline"):
                    dt.offline_task(self.db, 7)
                self.assertEqual(self.row.node_id, "n_old")
                self.assertEqual(self.row.status, status)
        self.lookup.assert_called_with(self.db, 7, for_update=True)
        self.offline.assert_not_called()

    def test_readiness_manual_offline_rejects_queued_task(self):
        self.row = task(task_kind=dt.KIND_DWD_READINESS, status=dt.STATUS_PENDING)
        with patch.object(dt, "_readiness_row", return_value=self.row):
            with self.assertRaisesRegex(dt.ConflictError, "cannot offline"):
                dt.offline_dwd_readiness_task(self.db, "i012", "bigdata", "orders", "di")
        self.offline.assert_not_called()

    def test_readiness_manual_offline_without_task_is_noop(self):
        with patch.object(dt, "_readiness_row", return_value=None):
            self.assertIsNone(dt.offline_dwd_readiness_task(
                self.db, "i012", "bigdata", "orders", "di"
            ))
        self.lookup.assert_not_called()
        self.offline.assert_not_called()

    def test_published_paused_and_failed_republish_can_be_offlined(self):
        for status, ops_status in (
            (dt.STATUS_SUCCEEDED, dt.OPS_PUBLISHED),
            (dt.STATUS_SUCCEEDED, dt.OPS_PAUSED),
            (dt.STATUS_FAILED, None),
        ):
            with self.subTest(status=status, ops_status=ops_status):
                self.row = task(status=status, ops_status=ops_status)
                self.assertIs(dt.offline_task(self.db, 7), self.row)
                self.assertEqual(self.row.ops_status, dt.OPS_UNPUBLISHED)
                self.assertIsNone(self.row.node_id)
                self.assertEqual(self.row.status, status)
        self.lookup.assert_called_with(self.db, 7, for_update=True)
        self.assertEqual(self.offline.call_count, 3)

    def test_enqueue_then_offline_does_not_call_remote_offline(self):
        dt.publish_task(self.db, 7)
        with self.assertRaises(dt.ConflictError):
            dt.offline_task(self.db, 7)
        self.assertEqual(self.row.status, dt.STATUS_PENDING)
        self.offline.assert_not_called()

    def test_offline_then_publish_reuses_first_submit_queue_path(self):
        dt.offline_task(self.db, 7)
        dt.publish_task(self.db, 7)
        self.assertEqual(self.row.status, dt.STATUS_PENDING)
        self.assertEqual(self.row.file_id, 731)
        self.assertIsNone(self.row.submit_id)
        self.ready.assert_called_once()
        self.offline.assert_called_once()


class TestSubmitFreshness(unittest.TestCase):
    def setUp(self):
        self.spec = dp.DataphinTaskSpec(
            name="cdc_ods_load_i012_bigdata", directory="/ingestion/cdc-i012/bigdata",
            template_name=dt.TPL_ODS_LOAD, schedule_period="HOURLY",
            cron_expression="0 15 * * * ?",
        )
        self.enterContext(patch.object(dp, "prepare_submit_command", return_value={"FileId": 731}))
        self.call = self.enterContext(patch.object(dp, "_call", return_value={"Success": True}))
        self.info = self.enterContext(patch.object(dp, "get_batch_task_info", return_value={
            "node_id": "n_old", "published": True,
        }))

    def test_old_production_state_or_submit_id_cannot_replace_current_node_id(self):
        for data in (
            {"Success": True},
            {"SubmitResult": {"SubmitId": 99}},
            {"SubmitResult": {"NodeId": ""}, "CreateResult": {"NodeId": "n_old"}},
            {"SubmitResult": []},
        ):
            with self.subTest(data=data):
                self.call.return_value = data
                with self.assertRaisesRegex(dp.DataphinError, "no NodeId"):
                    dp.submit_and_publish(self.spec, 731)
        self.info.assert_not_called()

    def test_same_node_id_in_current_response_succeeds_without_submit_id(self):
        self.call.return_value = {"SubmitResult": {"NodeId": "n_old", "SubmitId": None}}
        result = dp.submit_and_publish(self.spec, 731)
        self.assertEqual(result.node_id, "n_old")
        self.assertIsNone(result.submit_id)
        self.assertTrue(result.published)
        self.call.assert_called_once()
        self.info.assert_not_called()

    def test_top_level_current_node_id_does_not_require_separate_publish(self):
        self.call.return_value = {"NodeId": "n_new", "SubmitId": 99}
        result = dp.submit_and_publish(self.spec, 731)
        self.assertEqual(result.node_id, "n_new")
        self.assertIsNone(result.submit_id)
        self.assertTrue(result.published)
        self.call.assert_called_once()
        self.info.assert_not_called()


class TestReadinessOfflineRoute(unittest.TestCase):
    def test_manual_route_rejects_queue_conflict_instead_of_using_disable_flow(self):
        from fastapi import HTTPException
        from app.routers import dataphin as router

        body = SimpleNamespace(instance="i012", schema_name="bigdata", table="orders", mode="di")
        db = MagicMock()
        with (
            patch.object(dt, "offline_dwd_readiness_task", side_effect=dt.ConflictError("cannot offline")) as manual,
            patch.object(dt, "offline_dwd_readiness_for_table") as disable,
        ):
            with self.assertRaises(HTTPException) as raised:
                router.offline_dataphin_readiness(body, db, None)
        self.assertEqual(raised.exception.status_code, 409)
        manual.assert_called_once_with(db, "i012", "bigdata", "orders", "di")
        disable.assert_not_called()


class TestTaskRowLock(unittest.TestCase):
    def test_publish_lookup_forces_row_lock_and_refresh(self):
        db = MagicMock()
        row = task()
        db.get.return_value = row
        self.assertIs(dt._task_row(db, 7, for_update=True), row)
        db.get.assert_called_once_with(dt.CdcDataphinTask, 7, with_for_update=True, populate_existing=True)


if __name__ == "__main__":
    unittest.main()
