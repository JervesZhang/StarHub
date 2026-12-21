"""BASIC 复用首次发布路径，不增加查询、回读或独立发布流程。"""

import os
import unittest
from unittest.mock import MagicMock, patch

from app.config import Settings
from app.services import dataphin as dp
from app.services import dataphin_tasks as dt
from tests.test_dataphin_republish import task


class TestBasicSharedSubmit(unittest.TestCase):
    def setUp(self):
        with patch.dict(os.environ, {}, clear=True):
            self.settings = Settings(_env_file=None,
                                     dataphin_tenant_id=11, dataphin_project_id=22,
                                     dataphin_ingestion_retry_interval=90,
                                     dataphin_ingestion_retry_times=4)
        self.enterContext(patch.object(dp, "get_settings", return_value=self.settings))
        self.spec = dp.DataphinTaskSpec("task", "/cdc", dp.TPL_DWD_LOAD,
                                        "HOURLY", "0 25 * * * ?", upstreams=["upstream"])
        self.edges = [dp._physical_upstream("upstream", "n_upstream")]
        self.enterContext(patch.object(dp, "require_template_id", return_value="731"))
        self.enterContext(patch.object(dp, "_resolved_upstreams", return_value=self.edges))
        self.info = self.enterContext(patch.object(dp, "get_batch_task_info", return_value={
            "node_id": "n_old", "published": True, "outputs": ["task"],
        }))
        self.invoke = self.enterContext(patch.object(dp, "_invoke", return_value={
            "Success": True, "SubmitResult": {"NodeId": "n_current", "SubmitId": None},
        }))

    def test_first_and_republish_use_the_same_submit_and_parameters(self):
        for republish in (False, True):
            with self.subTest(republish=republish):
                self.invoke.reset_mock()
                self.info.return_value = {
                    "node_id": "n_old" if republish else None,
                    "published": republish, "outputs": ["task"],
                }
                result = dp.submit_and_publish(self.spec, 731)
                self.assertEqual(result, dp.DataphinTaskResult(731, "n_current", None, True))
                self.invoke.assert_called_once()
                self.assertEqual(self.invoke.call_args.args[0], "submit_batch_task")
                command = self.invoke.call_args.args[2]["SubmitCommand"]
                self.assertEqual(command["FileId"], 731)
                self.assertEqual(command["UpStreamList"], self.edges)
                self.assertEqual(command["SchedulePeriod"], "HOURLY")
                self.assertEqual(command["CronExpression"], "0 25 0 * * ?")
                self.assertEqual(command["CustomScheduleConfig"]["Interval"], 60)
                self.assertEqual(command["ExecuteRerunConfig"], {
                    "FollowSystem": False, "CustomRerunInterval": "90", "CustomRerunTimes": "4",
                })
        # Only the existing prepare_submit_command reads task outputs; no additional readback.
        self.assertEqual(self.info.call_count, 2)

    def test_old_production_node_cannot_replace_missing_current_node(self):
        self.invoke.return_value["SubmitResult"] = {"SubmitId": None}
        with self.assertRaisesRegex(dp.DataphinError, "no NodeId"):
            dp.submit_and_publish(self.spec, 731)

    def test_submit_failure_does_not_reach_success_branch(self):
        self.invoke.return_value["Success"] = False
        with self.assertRaises(dp.DataphinError):
            dp.submit_and_publish(self.spec, 731)

    def test_basic_unpublished_node_uses_existing_queue_path(self):
        row = task(ops_status=dt.OPS_UNPUBLISHED)
        db = MagicMock()
        with (
            patch.object(dt, "get_settings", return_value=self.settings),
            patch.object(dt, "dataphin_ready", return_value=True),
            patch.object(dt, "_task_row", return_value=row),
            patch.object(dt, "_source_disabled_reason", return_value=None),
            patch.object(dt, "require_create_ready"),
        ):
            dt.publish_task(db, row.id)
        self.assertEqual(row.status, dt.STATUS_PENDING)
        self.assertEqual(row.file_id, 731)
        self.assertEqual(row.node_id, "n_old")
        self.assertIsNone(row.submit_id)
