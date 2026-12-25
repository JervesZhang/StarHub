"""Dataphin 执行失败重试：配置校验、任务分类、SDK 序列化与提交发布。"""

from __future__ import annotations

import json
import os
import unittest
from unittest.mock import patch

from pydantic import ValidationError

from app.config import Settings
from app.exceptions import DataphinError
from app.services import dataphin as dp


def settings(**values) -> Settings:
    with patch.dict(os.environ, {}, clear=True):
        return Settings(_env_file=None, **values)


def task(template_name: str = dp.TPL_SCHEMA_EVOLVE, period: str = "HOURLY"):
    return dp.DataphinTaskSpec(
        name="same_name_for_all_templates",
        directory="/same_directory",
        template_name=template_name,
        schedule_period=period,
        cron_expression="0 10 * * * ?" if period == "HOURLY" else "0 15 0 * * ?",
    )


class TestRetrySettings(unittest.TestCase):
    def test_defaults_preserve_current_task_config(self):
        config = settings()
        for group in ("ingestion", "readiness"):
            self.assertIsNone(getattr(config, f"dataphin_{group}_retry_interval"))
            self.assertIsNone(getattr(config, f"dataphin_{group}_retry_times"))

    def test_environment_values_are_loaded_independently(self):
        with patch.dict(os.environ, {
            "DATAPHIN_INGESTION_RETRY_INTERVAL": "60",
            "DATAPHIN_INGESTION_RETRY_TIMES": "3",
            "DATAPHIN_READINESS_RETRY_INTERVAL": "120",
            "DATAPHIN_READINESS_RETRY_TIMES": "5",
        }, clear=True):
            config = Settings(_env_file=None)
        self.assertEqual(config.dataphin_ingestion_retry_interval, 60)
        self.assertEqual(config.dataphin_ingestion_retry_times, 3)
        self.assertEqual(config.dataphin_readiness_retry_interval, 120)
        self.assertEqual(config.dataphin_readiness_retry_times, 5)

    def test_each_group_can_be_configured_alone(self):
        for group in ("ingestion", "readiness"):
            with self.subTest(group=group):
                config = settings(**{
                    f"dataphin_{group}_retry_interval": 60,
                    f"dataphin_{group}_retry_times": 0,
                })
                self.assertEqual(getattr(config, f"dataphin_{group}_retry_times"), 0)

    def test_partial_group_is_rejected(self):
        for group in ("ingestion", "readiness"):
            for suffix, value in (("interval", 60), ("times", 0)):
                with self.subTest(group=group, suffix=suffix):
                    with self.assertRaisesRegex(ValidationError, "must be configured together"):
                        settings(**{f"dataphin_{group}_retry_{suffix}": value})

    def test_invalid_values_are_rejected(self):
        for group in ("ingestion", "readiness"):
            for interval, times in ((0, 3), (-1, 3), (60, -1), (1.5, 3), (60, "oops")):
                with self.subTest(group=group, interval=interval, times=times):
                    with self.assertRaises(ValidationError):
                        settings(**{
                            f"dataphin_{group}_retry_interval": interval,
                            f"dataphin_{group}_retry_times": times,
                        })


class TestRetrySubmitCommand(unittest.TestCase):
    def command(self, config, spec):
        with (
            patch.object(dp, "get_settings", return_value=config),
            patch.object(dp, "_template_id_value", return_value="731"),
        ):
            return dp._submit_command(spec, 99)

    def test_unconfigured_group_omits_retry_field(self):
        for template in (dp.TPL_SCHEMA_EVOLVE, dp.TPL_DWD_READINESS):
            with self.subTest(template=template):
                command = self.command(settings(), task(template))
                self.assertNotIn("ExecuteRerunConfig", command)

    def test_template_selects_group_not_name_directory_or_period(self):
        config = settings(
            dataphin_project_id=22,
            dataphin_ingestion_retry_interval=60,
            dataphin_ingestion_retry_times=3,
            dataphin_readiness_retry_interval=120,
            dataphin_readiness_retry_times=5,
        )
        templates = (
            dp.TPL_SCHEMA_INGESTION, dp.TPL_SCHEMA_EVOLVE, dp.TPL_STG_LOAD,
            dp.TPL_ODS_LOAD, dp.TPL_DWD_LOAD, dp.TPL_DWD_READINESS,
        )
        for template in templates:
            for period in ("HOURLY", "DAILY"):
                with self.subTest(template=template, period=period):
                    command = self.command(config, task(template, period))
                    readiness = template == dp.TPL_DWD_READINESS
                    self.assertEqual(command["ExecuteRerunConfig"], {
                        "FollowSystem": False,
                        "CustomRerunInterval": "120" if readiness else "60",
                        "CustomRerunTimes": "5" if readiness else "3",
                    })
                    self.assertEqual(command["FileId"], 99)
                    self.assertEqual(command["ProjectId"], 22)

    def test_one_group_does_not_affect_the_other_and_zero_is_preserved(self):
        for group, configured_template, other_template in (
            ("ingestion", dp.TPL_SCHEMA_EVOLVE, dp.TPL_DWD_READINESS),
            ("readiness", dp.TPL_DWD_READINESS, dp.TPL_SCHEMA_EVOLVE),
        ):
            with self.subTest(group=group):
                config = settings(**{
                    f"dataphin_{group}_retry_interval": 60,
                    f"dataphin_{group}_retry_times": 0,
                })
                self.assertNotIn("ExecuteRerunConfig", self.command(config, task(other_template)))
                command = self.command(config, task(configured_template))
                self.assertEqual(command["ExecuteRerunConfig"]["CustomRerunTimes"], "0")

    def test_retry_survives_actual_sdk_shrink_serialization(self):
        from alibabacloud_dataphin_public20230630.client import Client
        from alibabacloud_tea_openapi.models import Config

        client = Client(Config(
            access_key_id="test", access_key_secret="test",
            endpoint="dataphin-public.cn-hangzhou.aliyuncs.com",
        ))
        configurations = (
            settings(),
            settings(
                dataphin_ingestion_retry_interval=60, dataphin_ingestion_retry_times=0,
                dataphin_readiness_retry_interval=120, dataphin_readiness_retry_times=5,
            ),
        )
        for config in configurations:
            for template, period in (
                (dp.TPL_SCHEMA_EVOLVE, "HOURLY"),
                (dp.TPL_DWD_READINESS, "HOURLY"),
                (dp.TPL_DWD_READINESS, "DAILY"),
            ):
                with self.subTest(config=config.model_dump(include={
                    "dataphin_ingestion_retry_times", "dataphin_readiness_retry_times",
                }), template=template, period=period):
                    command = self.command(config, task(template, period))
                    command["CodeTemplateVersion"] = -1
                    command["OfflineCodeTemplateParams"] = [{"Key": "x", "Value": "y"}]
                    with (
                        patch.object(dp, "_client", return_value=client),
                        patch.object(client, "call_api", return_value={"body": {"Success": True}}) as call_api,
                        patch.object(dp, "_openapi_rpc", side_effect=AssertionError("must use Submit SDK")),
                    ):
                        data = dp._invoke("submit_batch_task", "SubmitBatchTaskRequest", {
                            "OpTenantId": 11, "SubmitCommand": command,
                        })
                    self.assertTrue(data["Success"])
                    call_api.assert_called_once()
                    params, request, _ = call_api.call_args.args
                    self.assertEqual(params.action, "SubmitBatchTask")
                    wire = json.loads(request.body["SubmitCommand"])
                    if "ExecuteRerunConfig" in command:
                        self.assertEqual(wire["ExecuteRerunConfig"], command["ExecuteRerunConfig"])
                    else:
                        self.assertNotIn("ExecuteRerunConfig", wire)
                    self.assertNotIn("ParamList", wire)
                    self.assertEqual(wire["CodeTemplateVersion"], -1)
                    self.assertEqual(wire["OfflineCodeTemplateId"], "731")
                    self.assertEqual(wire["OfflineCodeTemplateParams"][0]["Value"], "y")
                    self.assertEqual(wire["SchedulePeriod"], period)
                    if period == "HOURLY":
                        self.assertEqual(wire["CustomScheduleConfig"], command["CustomScheduleConfig"])


class TestRetryPublishLifecycle(unittest.TestCase):
    def test_submit_carries_retry_and_no_update_is_called(self):
        config = settings(
            dataphin_tenant_id=11, dataphin_project_id=22,
            dataphin_ingestion_retry_interval=60, dataphin_ingestion_retry_times=3,
        )
        events = []
        with (
            patch.object(dp, "get_settings", return_value=config),
            patch.object(dp, "require_template_id", return_value="731"),
            patch.object(dp, "_template_id_value", return_value="731"),
            patch.object(dp, "get_batch_task_info", return_value={"published": False}),
            patch.object(dp, "_resolved_upstreams", return_value=[]),
            patch.object(dp, "_call", side_effect=lambda action, *a: events.append(action) or {"Success": True, "SubmitResult": {"NodeId": "n1", "SubmitId": None}}) as call,
        ):
            result = dp.submit_and_publish(task(), 99)
        self.assertEqual(events, ["submit_batch_task"])
        call.assert_called_once()
        payload = call.call_args.args[2]
        self.assertEqual(payload["SubmitCommand"]["ExecuteRerunConfig"], {
            "FollowSystem": False, "CustomRerunInterval": "60", "CustomRerunTimes": "3",
        })
        self.assertTrue(result.published)
        self.assertIsNone(result.submit_id)

    def test_failed_submit_does_not_report_success(self):
        config = settings(dataphin_tenant_id=11)
        for failure in (
            {"Success": False, "Code": "InvalidRetryConfig", "Message": "invalid"},
            DataphinError("network failure"),
        ):
            with (
                self.subTest(failure=failure),
                patch.object(dp, "get_settings", return_value=config),
                patch.object(dp, "prepare_submit_command", return_value={
                    "FileId": 99,
                    "ExecuteRerunConfig": {
                        "FollowSystem": False, "CustomRerunInterval": "60", "CustomRerunTimes": "3",
                    },
                }),
                patch.object(dp, "get_batch_task_info", return_value={"published": False}),
                patch.object(dp, "_invoke", side_effect=[failure]) as invoke,
            ):
                with self.assertRaises(DataphinError):
                    dp.submit_and_publish(task(), 99)
                invoke.assert_called_once()
                self.assertEqual(invoke.call_args.args[0], "submit_batch_task")


if __name__ == "__main__":
    unittest.main()
