"""线上调度对比测试：检查小时周期与 cron 起点结构，忽略分钟值和自定义时间段，无网络 / 数据库调用。"""
from __future__ import annotations

import importlib.util
import json
import os
import unittest
import warnings
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "check_dataphin_readiness_schedule.py"
SPEC = importlib.util.spec_from_file_location("readiness_schedule_check", SCRIPT)
check = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check)

EXPECTED = {
    "SchedulePeriod": "HOURLY", "CronExpression": "0 30 0 * * ?",
    "CustomScheduleConfig": {
        "SchedulePeriod": "DAY", "Interval": 60, "IntervalUnit": "MINUTE",
        "StartTime": "00:30", "EndTime": "23:30",
    },
}
NAME = "ods_cdc_open_plugin__op_amazon_distribution_order_i010_hi"
SETTINGS = SimpleNamespace(
    dataphin_tenant_id=1, dataphin_project_id=2,
    dataphin_readiness_dir="/readiness", dataphin_dwd_readiness_cron="0 30 * * * ?",
)


def good_info():
    return json.loads(json.dumps({"Name": NAME, "Published": True, **EXPECTED}))


def online_info():
    info = good_info()
    info.pop("Published")
    info["Id"] = "n_7"
    # 物理节点 API ScheduleType 是周期；代码任务 API ScheduleType 不是周期。
    info["ScheduleType"] = info.pop("SchedulePeriod")
    return info


def fake_dp():
    dp = SimpleNamespace(
        DIRECTORY_CATEGORY_CODE="codeManage",
        _invoke=MagicMock(), _openapi_rpc=MagicMock(),
        _require_success=MagicMock(),
        _is_dir_type=lambda kind: kind in ("dir", "directory", "folder"),
        _file_type_of=lambda item: item.get("FileType", ""),
        _console_env=lambda: "PROD", dataphin_ready=lambda: True,
        _submit_schedule=MagicMock(return_value=EXPECTED),
    )
    dp._invoke.return_value = {"Success": True, "PageResult": {"NodeList": [
        {"Id": "n_7", "Name": NAME, "SchedulePaused": False, "HasProd": True}]}}
    dp._openapi_rpc.side_effect = [{"TaskInfo": good_info()}, {"NodeInfo": online_info()}]
    return dp


class TestSchedule(unittest.TestCase):
    def test_hourly_missing_cron_is_unknown_but_missing_custom_is_ok(self):
        result = check.check_schedule({"SchedulePeriod": "HOURLY"}, EXPECTED)
        self.assertEqual(result["status"], "UNKNOWN")
        self.assertEqual(result["missing_fields"], ["CronExpression"])
        self.assertEqual(check.check_schedule({"SchedulePeriod": "HOURLY", "CronExpression": "0 30 0 * * ?"}, EXPECTED)["status"], "OK")

    def test_reported_batch_sample_is_ok(self):
        info = {"Name": NAME, "SchedulePeriod": "HOURLY", "CronExpression": "0 30 0 * * ?",
                "Published": False, "Paused": False, "CustomScheduleConfig": None}
        result = check.check_schedule(info, EXPECTED)
        self.assertEqual(result["status"], "OK")
        self.assertEqual(result["mismatches"], [])
        self.assertEqual(result["missing_fields"], [])

    def test_daily_outer_is_bad_even_when_custom_missing(self):
        result = check.check_schedule({"SchedulePeriod": "DAILY", "CustomScheduleConfig": None}, EXPECTED)
        self.assertEqual(result["status"], "MISMATCH")
        self.assertEqual([d["field"] for d in result["mismatches"]], ["SchedulePeriod"])
        self.assertEqual(result["missing_fields"], [])

    def test_null_empty_missing_or_malformed_custom_does_not_affect_result(self):
        for value in (None, {}, "", "bad-json", "[]", [], "null"):
            with self.subTest(value=value):
                info = {"SchedulePeriod": "HOURLY", "CronExpression": "0 30 0 * * ?", "CustomScheduleConfig": value}
                self.assertEqual(check.check_schedule(info, EXPECTED)["status"], "OK")

    def test_missing_period_is_unknown_and_not_inferred_from_cron(self):
        for info in ({}, {"CronExpression": "0 30 * * * ?"},
                     {"SchedulePeriod": None}, {"SchedulePeriod": "  "}):
            result = check.check_schedule(info, EXPECTED)
            self.assertEqual(result["status"], "UNKNOWN")
            self.assertEqual(result["missing_fields"], ["SchedulePeriod"])

    def test_non_hourly_periods_are_mismatch(self):
        for period in ("MINUTELY", "DAILY", "DAY", "WEEKLY", "MONTHLY", "YEARLY"):
            with self.subTest(period=period):
                self.assertEqual(check.check_schedule({"SchedulePeriod": period}, EXPECTED)["status"], "MISMATCH")

    def test_case_and_whitespace_normalized(self):
        self.assertEqual(check.check_schedule({"SchedulePeriod": " hourly ", "CronExpression": " 0   15  0 * * ? "}, EXPECTED)["status"], "OK")
        self.assertEqual(check.check_schedule({"ScheduleType": " hourly ", "CronExpression": "0 30 0 * * ?"}, EXPECTED, physical=True)["status"], "OK")

    def test_cron_minutes_and_custom_fields_are_not_compared(self):
        for cron in ("0 15 0 * * ?", "0 30 0 * * ?", "0 59 0 * * ?"):
            for custom in (None, {"Interval": 30, "IntervalUnit": "HOUR", "StartTime": "08:30", "EndTime": "20:30"}):
                with self.subTest(cron=cron, custom=custom):
                    result = check.check_schedule({"SchedulePeriod": "HOURLY", "CronExpression": cron,
                                                   "CustomScheduleConfig": custom}, EXPECTED)
                    self.assertEqual(result["status"], "OK")
                    self.assertEqual(result["mismatches"], [])
                    self.assertEqual(result["missing_fields"], [])

    def test_all_legal_minutes_are_accepted_without_matching_local_minute(self):
        for minute in range(60):
            with self.subTest(minute=minute):
                self.assertTrue(check.is_hourly_start_cron(f"0 {minute} 0 * * ?"))
                result = check.check_schedule({"SchedulePeriod": "HOURLY", "CronExpression": f"0 {minute} 0 * * ?"}, EXPECTED)
                self.assertEqual(result["status"], "OK")

    def test_hourly_wildcard_hour_and_invalid_start_crons_are_mismatch(self):
        for cron in ("0 30 * * * ?", "0 15 * * * ?", "0 30 * * *", "bad-cron",
                     "0 30 1 * * ?", "1 30 0 * * ?", "0 60 0 * * ?", "0 -1 0 * * ?",
                     "0 * 0 * * ?", "0 １５ 0 * * ?", "0 30 0 * * *", "0 30 0 * * ? 2026", 123):
            with self.subTest(cron=cron):
                result = check.check_schedule({"SchedulePeriod": "HOURLY", "CronExpression": cron}, EXPECTED)
                self.assertEqual(result["status"], "MISMATCH")
                self.assertEqual(result["missing_fields"], [])
                self.assertEqual([d["field"] for d in result["mismatches"]], ["CronExpression"])
                self.assertEqual(result["mismatches"][0]["expected"], "0 M 0 * * ?")

    def test_hourly_blank_cron_is_unknown(self):
        for cron in (None, "", "  "):
            result = check.check_schedule({"SchedulePeriod": "HOURLY", "CronExpression": cron}, EXPECTED)
            self.assertEqual(result["status"], "UNKNOWN")
            self.assertEqual(result["missing_fields"], ["CronExpression"])

    def test_online_schedule_type_alias_does_not_change_batch_semantics(self):
        info = online_info()
        self.assertEqual(check.check_schedule(info, EXPECTED, physical=True)["status"], "OK")
        self.assertEqual(check.check_schedule(info, EXPECTED)["status"], "UNKNOWN")
        info["ScheduleType"] = "NORMAL"
        self.assertEqual(check.check_schedule(info, EXPECTED, physical=True)["status"], "UNKNOWN")

    def test_multiple_custom_windows_do_not_affect_period_check(self):
        info = {"scheduleIntervalType": "HOURLY", "cronExpression": "0 30 0 * * ?", "customIntervalConfigs": [{"customInterval": 30}] * 2}
        self.assertEqual(check.check_schedule(info, EXPECTED, physical=True)["status"], "OK")

    def test_report_does_not_expose_code_or_parameters(self):
        info = good_info()
        info.update(Code="secret code", ParamList=[{"Value": "password"}])
        snapshot = check.check_schedule(info, EXPECTED)["actual"]
        self.assertNotIn("Code", snapshot)
        self.assertNotIn("ParamList", snapshot)


class TestDiscovery(unittest.TestCase):
    def test_hi_hf_only_current_and_legacy_names(self):
        for name in (NAME, "ods_cdc_db__table_i012_hf", "cdc_dwd_readiness_i012_db_table_hi"):
            self.assertIsNotNone(check.TASK_NAME.fullmatch(name))
        for name in ("ods_cdc_db__table_i012_di", "ods_cdc_db__table_i012_df",
                     "ods_cdc_db__table_i012_cur", "cdc_dwd_load_i012_hi", "random_hf"):
            self.assertIsNone(check.TASK_NAME.fullmatch(name))

    def test_recursive_uses_sdk_listquery_and_deduplicates(self):
        dp = fake_dp()
        dp._invoke.return_value = {"Success": True, "FileList": [
            {"Id": "7", "Name": NAME}, {"Id": 7, "Name": NAME},
            {"Id": 8, "Name": "ods_cdc_bigdata__orders_i012_hf"},
            {"Id": 9, "Name": "ods_cdc_bigdata__orders_i012_df"},
            {"Id": 10, "Name": NAME, "FileType": "directory"}]}
        result = check.discover(dp, SETTINGS, "/readiness/", "PROD")
        self.assertEqual({check.file_id(item) for item in result}, {7, 8})
        payload = dp._invoke.call_args.args[2]
        self.assertEqual(payload["ListQuery"]["Directory"], "/readiness/")
        self.assertTrue(payload["ListQuery"]["Recursive"])
        self.assertEqual(dp._invoke.call_args.args[1], "ListFilesRequest")
        dp._openapi_rpc.assert_not_called()

    def test_empty_is_distinct_from_unreturned_filelist(self):
        dp = fake_dp()
        dp._invoke.return_value = {"FileList": []}
        self.assertEqual(check.discover(dp, SETTINGS, "/", "PROD"), [])
        dp._invoke.return_value = {}
        with self.assertRaisesRegex(ValueError, "FileList"):
            check.discover(dp, SETTINGS, "/readiness", "PROD")

    def test_target_without_file_id_is_error(self):
        dp = fake_dp()
        dp._invoke.return_value = {"FileList": [{"Name": NAME}]}
        with self.assertRaisesRegex(ValueError, "FileId"):
            check.discover(dp, SETTINGS, "/readiness", "PROD")


class TestOnlineLookup(unittest.TestCase):
    def test_does_not_filter_out_daily_nodes(self):
        dp = fake_dp()
        self.assertEqual(check.find_online_node(dp, SETTINGS, NAME, "PROD")["Id"], "n_7")
        query = dp._invoke.call_args.args[2]["ListQuery"]
        self.assertEqual(query["ScheduleType"], "NORMAL")
        self.assertNotIn("SchedulePeriodList", query)
        self.assertNotIn("SchedulePaused", query)
        self.assertEqual(query["ProjectId"], 2)
        self.assertEqual(dp._invoke.call_args.args[2]["Env"], "PROD")

    def test_exact_name_and_project(self):
        dp = fake_dp()
        dp._invoke.return_value = {"PageResult": {"NodeList": [
            {"Id": "n_8", "Name": NAME + "_old"},
            {"Id": "n_9", "Name": NAME, "ProjectInfo": {"Id": 99}}]}}
        self.assertIsNone(check.find_online_node(dp, SETTINGS, NAME, "PROD"))

    def test_multiple_exact_nodes_are_not_arbitrarily_selected(self):
        dp = fake_dp()
        dp._invoke.return_value = {"PageResult": {"NodeList": [
            {"Id": "n_7", "Name": NAME}, {"Id": "n_8", "Name": NAME}]}}
        with self.assertRaisesRegex(ValueError, "多个"):
            check.find_online_node(dp, SETTINGS, NAME, "PROD")

    def test_pagination_repeated_page_is_error(self):
        dp = fake_dp()
        dp._invoke.return_value = {"PageResult": {"NodeList": [
            {"Id": str(i), "Name": "other"} for i in range(50)]}}
        with self.assertRaisesRegex(ValueError, "分页重复"):
            check.find_online_node(dp, SETTINGS, NAME, "PROD")


class TestInspection(unittest.TestCase):
    def inspect(self, dp):
        return check.inspect_task(dp, SETTINGS, {"Id": 7322969090508864, "Name": NAME}, "PROD", EXPECTED)

    def test_latest_user_confirmed_reference_matches_full_report(self):
        dp = fake_dp()
        name = "ods_cdc_bigdata__ods_amazon_order_i012_hi"
        node_id = "n_8447452075622858752"
        actual = {"SchedulePeriod": "HOURLY", "CronExpression": "0 30 0 * * ?",
                  "CustomScheduleConfig": None}
        batch = {"Name": name, "NodeId": node_id, "Published": True, "Paused": False,
                 "NeedPublish": None, "SchedulePeriod": "HOURLY", "CronExpression": "0 30 0 * * ?"}
        online = {"Id": node_id, "Name": name, "ScheduleType": "HOURLY", "CronExpression": "0 30 0 * * ?"}
        dp._openapi_rpc.side_effect = [{"TaskInfo": batch}, {"NodeInfo": online}]
        result = check.inspect_task(dp, SETTINGS, {
            "Id": 7334211332843584, "Name": name, "Directory": "/readiness/cdc-i012/bigdata/",
        }, "PROD", {"SchedulePeriod": "HOURLY"})
        self.assertEqual(result, {
            "file_id": 7334211332843584, "name": name, "directory": "/readiness/cdc-i012/bigdata/",
            "env": "PROD", "source": "GetPhysicalNode.NodeInfo", "batch_node_id": node_id,
            "batch_published": True, "batch_paused": False, "need_publish": None,
            "batch_check": {"status": "OK", "actual": actual, "mismatches": [], "missing_fields": []},
            "node_lookup_source": "GetBatchTaskInfo.NodeId", "node_id": node_id,
            "paused": None, "has_prod": None, "online_found": True, "status": "OK",
            "actual": actual, "mismatches": [], "missing_fields": [],
            "online_schedule_fields": {"ScheduleType": "HOURLY", "CronExpression": "0 30 0 * * ?"},
        })
        dp._invoke.assert_not_called()

    def test_reported_wildcard_hour_sample_is_mismatch_despite_online_hourly(self):
        dp = fake_dp()
        name = "ods_cdc_bigdata__ods_amazon_ad_sd_product_i012_hi"
        node_id = "n_8548790248424275968"
        batch = {"Name": name, "NodeId": node_id, "Published": True,
                 "CronExpression": "0 30 * * * ?"}
        online = {"Id": node_id, "Name": name, "ScheduleType": "HOURLY", "CronExpression": "0 30 * * * ?"}
        dp._openapi_rpc.side_effect = [{"TaskInfo": batch}, {"NodeInfo": online}]
        result = check.inspect_task(dp, SETTINGS, {
            "Id": 7346291787616896, "Name": name, "Directory": "/readiness/cdc-i012/bigdata/",
        }, "PROD", EXPECTED)
        self.assertEqual(result["status"], "MISMATCH")
        self.assertTrue(result["online_found"])
        self.assertEqual(result["actual"]["SchedulePeriod"], "HOURLY")
        self.assertEqual(result["batch_check"]["status"], "UNKNOWN")
        self.assertEqual(result["batch_check"]["missing_fields"], ["SchedulePeriod"])
        self.assertEqual(result["missing_fields"], [])
        self.assertEqual(result["mismatches"][0]["field"], "CronExpression")
        self.assertEqual(result["mismatches"][0]["actual"], "0 30 * * * ?")
        self.assertEqual(result["mismatches"][0]["expected"], "0 M 0 * * ?")
        dp._invoke.assert_not_called()

    def test_good_batch_cron_does_not_override_wildcard_online_cron(self):
        dp = fake_dp()
        online = online_info()
        online["CronExpression"] = "0 30 * * * ?"
        dp._openapi_rpc.side_effect = [{"TaskInfo": good_info()}, {"NodeInfo": online}]
        result = self.inspect(dp)
        self.assertEqual(result["batch_check"]["status"], "OK")
        self.assertEqual(result["status"], "MISMATCH")
        self.assertEqual(result["mismatches"][0]["field"], "CronExpression")

    def test_missing_online_cron_does_not_fallback_to_good_batch_cron(self):
        dp = fake_dp()
        online = online_info()
        online.pop("CronExpression")
        dp._openapi_rpc.side_effect = [{"TaskInfo": good_info()}, {"NodeInfo": online}]
        result = self.inspect(dp)
        self.assertEqual(result["batch_check"]["status"], "OK")
        self.assertEqual(result["status"], "UNKNOWN")
        self.assertEqual(result["missing_fields"], ["CronExpression"])

    def test_user_confirmed_hourly_reference_is_ok_despite_15_30_difference(self):
        dp = fake_dp()
        name = "ods_cdc_lute_os__t_multi_platform_price_item_i012_hf"
        node_id = "n_8337890139959263232"
        batch = {"Name": name, "NodeId": node_id, "Published": True,
                 "SchedulePeriod": "HOURLY", "CronExpression": "0 30 0 * * ?", "CustomScheduleConfig": None}
        online = {"Id": node_id, "Name": name, "ScheduleType": "HOURLY",
                  "CronExpression": "0 30 0 * * ?", "CustomScheduleConfig": None}
        dp._openapi_rpc.side_effect = [{"TaskInfo": batch}, {"NodeInfo": online}]
        old_expected = {**EXPECTED, "CronExpression": "0 15 0 * * ?"}
        result = check.inspect_task(dp, SETTINGS, {"Id": 7321150461847360, "Name": name}, "PROD", old_expected)
        self.assertEqual(result["status"], "OK")
        self.assertEqual(result["batch_check"]["status"], "OK")
        self.assertEqual(result["missing_fields"], [])
        self.assertEqual(result["mismatches"], [])
        dp._invoke.assert_not_called()

    def test_online_missing_period_is_unknown_even_with_hourly_batch(self):
        dp = fake_dp()
        online = online_info()
        online.pop("ScheduleType")
        dp._openapi_rpc.side_effect = [{"TaskInfo": good_info()}, {"NodeInfo": online}]
        result = self.inspect(dp)
        self.assertEqual(result["status"], "UNKNOWN")
        self.assertEqual(result["batch_check"]["status"], "OK")
        self.assertEqual(result["missing_fields"], ["SchedulePeriod"])

    def test_reported_batch_false_null_does_not_override_correct_online(self):
        dp = fake_dp()
        batch = good_info()
        batch.update(Published=False, Paused=False, CustomScheduleConfig=None)
        dp._openapi_rpc.side_effect = [{"TaskInfo": batch}, {"NodeInfo": online_info()}]
        result = self.inspect(dp)
        self.assertEqual(result["status"], "OK")
        self.assertEqual(result["batch_check"]["status"], "OK")
        self.assertFalse(result["batch_published"])
        self.assertEqual(result["source"], "GetPhysicalNode.NodeInfo")
        self.assertEqual(dp._openapi_rpc.call_args_list[1].args[1]["NodeId"], "n_7")

    def test_correct_batch_does_not_hide_daily_online(self):
        dp = fake_dp()
        online = online_info()
        online.update(ScheduleType="DAILY", CustomScheduleConfig=None)
        dp._openapi_rpc.side_effect = [{"TaskInfo": good_info()}, {"NodeInfo": online}]
        result = self.inspect(dp)
        self.assertEqual(result["status"], "MISMATCH")
        self.assertEqual(result["batch_check"]["status"], "OK")
        self.assertEqual(result["mismatches"][0]["actual"], "DAILY")

    def test_online_null_custom_is_ok_when_hourly(self):
        dp = fake_dp()
        online = online_info()
        online["CustomScheduleConfig"] = None
        dp._openapi_rpc.side_effect = [{"TaskInfo": good_info()}, {"NodeInfo": online}]
        result = self.inspect(dp)
        self.assertEqual(result["status"], "OK")
        self.assertEqual(result["missing_fields"], [])
        self.assertEqual(result["online_schedule_fields"]["ScheduleType"], "HOURLY")

    def test_absent_online_does_not_fallback_to_batch(self):
        dp = fake_dp()
        dp._invoke.return_value = {"PageResult": {"NodeList": []}}
        result = self.inspect(dp)
        self.assertEqual(result["status"], "UNKNOWN")
        self.assertFalse(result["online_found"])
        self.assertEqual(dp._openapi_rpc.call_count, 1)

    def test_no_production_version_is_not_marked_online_ok(self):
        dp = fake_dp()
        dp._invoke.return_value["PageResult"]["NodeList"][0]["HasProd"] = False
        result = self.inspect(dp)
        self.assertEqual(result["status"], "UNKNOWN")
        self.assertIn("production_version", result["missing_fields"])

    def test_batch_node_id_is_only_a_locator_and_skips_list_nodes(self):
        for published in (True, False):
            dp = fake_dp()
            batch = good_info()
            batch.update(NodeId="n_7", Published=published, CustomScheduleConfig=None)
            dp._invoke.side_effect = RuntimeError("DPN.Commons.InternalError")
            dp._openapi_rpc.side_effect = [{"TaskInfo": batch}, {"NodeInfo": online_info()}]
            result = self.inspect(dp)
            self.assertEqual(result["status"], "OK")
            self.assertEqual(result["batch_check"]["status"], "OK")
            self.assertEqual(result["node_lookup_source"], "GetBatchTaskInfo.NodeId")
            dp._invoke.assert_not_called()
            self.assertEqual([call.args[0] for call in dp._openapi_rpc.call_args_list],
                             ["get_batch_task_info", "get_physical_node"])

    def fallback_dp(self, online=None):
        dp = fake_dp()
        batch = good_info()
        batch.update(NodeOutputNameList=["project." + NAME], CustomScheduleConfig=None)
        online = online if online is not None else online_info()
        online.setdefault("ProjectInfo", {"Id": 2})
        dp._invoke.side_effect = RuntimeError("DPN.Commons.InternalError HttpStatusCode=400")
        dp._openapi_rpc.side_effect = [{"TaskInfo": batch}, {"NodeInfo": online}, {"NodeInfo": online}]
        return dp

    def test_internal_error_falls_back_to_output_and_verifies_physical_node(self):
        dp = self.fallback_dp()
        result = self.inspect(dp)
        self.assertEqual(result["status"], "OK")
        self.assertEqual(result["node_lookup_source"], "GetPhysicalNodeByOutputName")
        self.assertEqual(result["lookup_errors"][0]["action"], "ListNodes")
        self.assertIn("InternalError", result["lookup_errors"][0]["error"])
        self.assertEqual([call.args[0] for call in dp._openapi_rpc.call_args_list],
                         ["get_batch_task_info", "get_physical_node_by_output_name", "get_physical_node"])
        self.assertEqual(dp._openapi_rpc.call_args_list[1].args[1], {
            "OpTenantId": 1, "OutputName": "project." + NAME, "Env": "PROD"})

    def test_list_api_unsuccessful_body_also_uses_fallback(self):
        dp = self.fallback_dp()
        dp._invoke.side_effect = None
        dp._invoke.return_value = {"Success": False, "Code": "DPN.Commons.InternalError"}
        def require_success(action, data):
            if action == "list_nodes":
                raise RuntimeError("DPN.Commons.InternalError")
        dp._require_success.side_effect = require_success
        self.assertEqual(self.inspect(dp)["status"], "OK")

    def test_output_fallback_null_custom_is_ok_when_hourly(self):
        online = online_info()
        online["CustomScheduleConfig"] = None
        result = self.inspect(self.fallback_dp(online))
        self.assertEqual(result["status"], "OK")
        self.assertEqual(result["missing_fields"], [])

    def test_daily_online_is_detected_after_list_internal_error(self):
        online = online_info()
        online.update(ScheduleType="DAILY", CustomScheduleConfig=None)
        result = self.inspect(self.fallback_dp(online))
        self.assertEqual(result["status"], "MISMATCH")
        self.assertEqual(result["mismatches"][0]["actual"], "DAILY")
        self.assertEqual(result["missing_fields"], [])

    def test_output_fallback_preserves_requested_dev_environment(self):
        dp = self.fallback_dp()
        result = check.inspect_task(dp, SETTINGS, {"Id": 7, "Name": NAME}, "DEV", EXPECTED)
        self.assertEqual(result["status"], "OK")
        self.assertEqual(dp._openapi_rpc.call_args_list[0].args[1]["Env"], "dev")
        for call in dp._openapi_rpc.call_args_list[1:]:
            self.assertEqual(call.args[1]["Env"], "DEV")

    def test_output_fallback_without_online_project_is_unknown(self):
        dp = self.fallback_dp()
        online = online_info()
        dp._openapi_rpc.side_effect = [{"TaskInfo": good_info()}, {"NodeInfo": online}, {"NodeInfo": online}]
        result = self.inspect(dp)
        self.assertEqual(result["status"], "UNKNOWN")
        self.assertIn("online_project", result["missing_fields"])

    def test_output_fallback_rejects_wrong_name_or_project(self):
        for field, value in (("Name", NAME + "_old"), ("ProjectInfo", {"Id": 99})):
            online = online_info()
            online[field] = value
            dp = self.fallback_dp(online)
            dp._openapi_rpc.side_effect = [{"TaskInfo": good_info()}, {"NodeInfo": online}]
            result = self.inspect(dp)
            self.assertEqual(result["status"], "ERROR")
            self.assertEqual(len(result["lookup_errors"]), 2)
            self.assertNotIn("get_physical_node", [call.args[0] for call in dp._openapi_rpc.call_args_list])

    def test_output_fallback_tries_name_after_declared_output_failure(self):
        dp = self.fallback_dp()
        online = online_info()
        online["ProjectInfo"] = {"Id": 2}
        batch = good_info()
        batch["NodeOutputNameList"] = ["project." + NAME, "project." + NAME]
        dp._openapi_rpc.side_effect = [{"TaskInfo": batch}, RuntimeError("output not found"),
                                      {"NodeInfo": online}, {"NodeInfo": online}]
        result = self.inspect(dp)
        self.assertEqual(result["status"], "OK")
        self.assertEqual(result["lookup_output_name"], NAME)
        self.assertEqual(len(result["lookup_errors"]), 2)

    def test_output_fallback_failures_keep_original_list_error(self):
        dp = self.fallback_dp()
        dp._openapi_rpc.side_effect = [{"TaskInfo": good_info()}, RuntimeError("auth failed")]
        result = self.inspect(dp)
        self.assertEqual(result["status"], "ERROR")
        self.assertIn("InternalError", result["error"])
        self.assertIn("auth failed", result["lookup_errors"][1]["error"])

    def test_invalid_list_result_is_not_hidden_by_fallback(self):
        dp = fake_dp()
        dp._invoke.return_value = {"PageResult": {}}
        result = self.inspect(dp)
        self.assertEqual(result["status"], "ERROR")
        self.assertEqual(dp._openapi_rpc.call_count, 1)

    def test_online_id_mismatch_is_error(self):
        dp = fake_dp()
        online = online_info()
        online["Id"] = "n_wrong"
        dp._openapi_rpc.side_effect = [{"TaskInfo": good_info()}, {"NodeInfo": online}]
        self.assertEqual(self.inspect(dp)["status"], "ERROR")

    def test_explicit_file_id_rejects_non_readiness_task(self):
        dp = fake_dp()
        dp._openapi_rpc.side_effect = None
        dp._openapi_rpc.return_value = {"TaskInfo": {"Name": "unrelated_hi"}}
        self.assertEqual(self.inspect(dp)["status"], "ERROR")
        dp._invoke.assert_not_called()

    def test_errors_are_recorded(self):
        for action in ("batch", "online"):
            dp = fake_dp()
            dp._openapi_rpc.side_effect = ([RuntimeError("auth failed")] if action == "batch"
                                          else [{"TaskInfo": good_info()}, RuntimeError("auth failed")])
            result = self.inspect(dp)
            self.assertEqual(result["status"], "ERROR")
            self.assertIn("auth failed", result["error"])


class TestTlsWarnings(unittest.TestCase):
    @staticmethod
    def emit_warning(host="dataphin-openapi.luteos.com", category=None, module="urllib3.connectionpool"):
        from urllib3.exceptions import InsecureRequestWarning

        warnings.warn_explicit(
            f"Unverified HTTPS request is being made to host '{host}'. Adding certificate verification is strongly advised.",
            category or InsecureRequestWarning, filename="connectionpool.py", lineno=1110, module=module,
        )

    def test_disabled_or_absent_ignore_ssl_preserves_warnings(self):
        for settings in (SETTINGS, SimpleNamespace(dataphin_ignore_ssl=False)):
            with self.subTest(settings=settings), warnings.catch_warnings(record=True) as caught, \
                    redirect_stderr(StringIO()) as stderr:
                warnings.simplefilter("always")
                with check.dataphin_tls_warnings(settings):
                    self.emit_warning()
                self.assertEqual(len(caught), 1)
                self.assertEqual(stderr.getvalue(), "")

    def test_explicit_ignore_ssl_only_suppresses_target_host_and_category(self):
        for endpoint in ("dataphin-openapi.luteos.com", "https://dataphin-openapi.luteos.com:443/"):
            settings = SimpleNamespace(dataphin_ignore_ssl=True, dataphin_endpoint=endpoint)
            with self.subTest(endpoint=endpoint), warnings.catch_warnings(record=True) as caught, \
                    redirect_stderr(StringIO()) as stderr:
                warnings.simplefilter("always")
                with check.dataphin_tls_warnings(settings):
                    self.emit_warning()
                    self.emit_warning()
                    self.emit_warning(host="other.example.com")
                    self.emit_warning(category=UserWarning)
                    self.emit_warning(module="other_module")
                self.assertEqual(len(caught), 3)
                self.assertEqual(stderr.getvalue().count("DATAPHIN_IGNORE_SSL=true"), 1)
                self.assertIn("未校验", stderr.getvalue())
                # 离开巡检后恢复原有过滤器，不影响同进程其它代码。
                self.emit_warning()
                self.assertEqual(len(caught), 4)

    def test_missing_endpoint_does_not_hide_all_hosts_and_exception_restores_filters(self):
        settings = SimpleNamespace(dataphin_ignore_ssl=True)
        with warnings.catch_warnings(record=True) as caught, redirect_stderr(StringIO()):
            warnings.simplefilter("always")
            before = warnings.filters[:]
            with self.assertRaisesRegex(RuntimeError, "failed"):
                with check.dataphin_tls_warnings(settings):
                    self.emit_warning()
                    raise RuntimeError("failed")
            self.assertEqual(len(caught), 1)
            self.assertEqual(warnings.filters, before)


class TestMain(unittest.TestCase):
    def run_main(self, dp, args):
        before = Path.cwd()
        try:
            with patch.dict("sys.modules", {
                "app.config": SimpleNamespace(get_settings=lambda: SETTINGS),
                "app.services": SimpleNamespace(dataphin=dp),
            }), redirect_stdout(StringIO()), redirect_stderr(StringIO()):
                return check.main(args)
        finally:
            os.chdir(before)

    def test_main_applies_scoped_tls_filter_before_queries(self):
        settings = SimpleNamespace(**vars(SETTINGS), dataphin_ignore_ssl=True,
                                   dataphin_endpoint="dataphin-openapi.luteos.com")

        def discover(*args):
            TestTlsWarnings.emit_warning()
            return []

        with patch.object(check, "discover", side_effect=discover), \
                patch(__name__ + ".SETTINGS", settings), warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            self.assertEqual(self.run_main(fake_dp(), []), 2)
            self.assertEqual(caught, [])

    def test_default_exit_codes_and_hourly_shape_expected(self):
        for status, code in (("OK", 0), ("MISMATCH", 1), ("UNKNOWN", 2), ("ERROR", 2)):
            dp = fake_dp()
            with patch.object(check, "discover", return_value=[{"Id": 7}]), \
                 patch.object(check, "inspect_task", return_value={"status": status, "file_id": 7, "name": NAME}):
                self.assertEqual(self.run_main(dp, []), code)
            dp._submit_schedule.assert_not_called()
            dp._openapi_rpc.assert_not_called()

    def test_file_ids_deduplicated_and_error_does_not_stop_next(self):
        dp = fake_dp()
        dp._openapi_rpc.side_effect = [RuntimeError("first failed"), {"TaskInfo": good_info()}, {"NodeInfo": online_info()}]
        with patch.object(check, "discover") as discover:
            self.assertEqual(self.run_main(dp, ["--file-id", "7", "--file-id", "7", "--file-id", "8"]), 2)
            discover.assert_not_called()
        self.assertEqual([call.args[0] for call in dp._openapi_rpc.call_args_list],
                         ["get_batch_task_info", "get_batch_task_info", "get_physical_node"])

    def test_json_report_contains_separate_batch_and_online_results(self):
        dp = fake_dp()
        with patch.object(Path, "write_text") as write:
            self.assertEqual(self.run_main(dp, ["--file-id", "7", "--output", "report.json"]), 0)
        report = json.loads(write.call_args.args[0])
        self.assertTrue(report["read_only"])
        self.assertEqual(report["comparison_source"], "GetPhysicalNode.NodeInfo")
        self.assertEqual(report["summary"], {"OK": 1})
        self.assertEqual(report["tasks"][0]["batch_check"]["status"], "OK")
        self.assertEqual(report["tasks"][0]["status"], "OK")
        self.assertEqual(report["expected"], {"SchedulePeriod": "HOURLY", "CronExpression": "0 M 0 * * ?"})
        self.assertEqual(report["checked_fields"], ["SchedulePeriod", "CronExpression"])
        self.assertEqual(report["ignored_fields"], ["CronExpression.minute", "CustomScheduleConfig"])
        self.assertEqual(report["expected_source"], "current_manager_hourly_shape")

    def test_wildcard_online_cron_exits_mismatch(self):
        dp = fake_dp()
        online = online_info()
        online["CronExpression"] = "0 30 * * * ?"
        dp._openapi_rpc.side_effect = [{"TaskInfo": good_info()}, {"NodeInfo": online}]
        with patch.object(Path, "write_text") as write:
            self.assertEqual(self.run_main(dp, ["--file-id", "7346291787616896", "--output", "report.json"]), 1)
        report = json.loads(write.call_args.args[0])
        self.assertEqual(report["summary"], {"MISMATCH": 1})
        self.assertEqual(report["tasks"][0]["mismatches"][0]["field"], "CronExpression")

    def test_empty_scan_is_not_success(self):
        with patch.object(check, "discover", return_value=[]):
            self.assertEqual(self.run_main(fake_dp(), []), 2)

    def test_scan_api_failure_and_deprecated_cron_ignored(self):
        dp = fake_dp()
        dp._invoke.side_effect = RuntimeError("scan failed")
        self.assertEqual(self.run_main(dp, []), 2)
        dp = fake_dp()
        dp._submit_schedule.side_effect = ValueError("unsupported hourly cron")
        self.assertEqual(self.run_main(dp, ["--cron", "bad", "--file-id", "7"]), 0)
        dp._submit_schedule.assert_not_called()


if __name__ == "__main__":
    unittest.main()
