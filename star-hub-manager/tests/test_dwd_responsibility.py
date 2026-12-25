"""DWD must not wait for ODS hours before the source table was onboarded."""

from __future__ import annotations

import importlib.util
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

_MODULE_PATH = (
    Path(__file__).resolve().parents[2]
    / "templates/dataphin/cdc_dwd_load/cdc_dwd_load_template.py"
)
_SPEC = importlib.util.spec_from_file_location("cdc_dwd_responsibility_under_test", _MODULE_PATH)
dwd = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = dwd
_SPEC.loader.exec_module(dwd)


def metadata_row(table="ods_tiktok_ads_cost", mode="hi", source_first="2026111916", first=None):
    return {
        "src_table": table,
        "table_mode": mode,
        "business_db": "biz_db",
        "pk_columns": '["id"]',
        "track_columns": '["value"]',
        "first_hour_key": first,
        "source_first_hour_key": source_first,
    }


class DwdResponsibilityTest(unittest.TestCase):
    def setUp(self):
        self.cfg = SimpleNamespace(
            instance_name="i012", src_schema="bigdata", bizdate="20261119",
            bizhour="15", biz_hour_key="2026111915", datetime_shift_hours=-8,
            readiness_poll_interval_sec=30, readiness_wait_timeout_sec=0,
            continue_on_table_error=False, max_workers=8,
        )
        self.conn = MagicMock()
        self.cursor = self.conn.cursor.return_value.__enter__.return_value

    def load_configs(self, rows):
        self.cursor.fetchall.return_value = rows
        with patch.object(dwd, "mysql_connect", return_value=self.conn):
            return dwd.load_dwd_table_configs(self.cfg)

    def test_future_source_excluded_for_all_six_modes(self):
        for mode in sorted(dwd.DWD_MODES):
            with self.subTest(mode=mode):
                # hi may have no DWD start hour; source start remains authoritative.
                first = None if mode == "hi" else "2026111916"
                self.assertEqual(self.load_configs([metadata_row(mode=mode, first=first)]), [])

    def test_included_at_source_start_hour_for_all_six_modes(self):
        self.cfg.bizhour = "16"
        self.cfg.biz_hour_key = "2026111916"
        rows = [metadata_row(mode=mode) for mode in sorted(dwd.DWD_MODES)]
        configs = self.load_configs(rows)
        self.assertEqual([c.table_mode for c in configs], sorted(dwd.DWD_MODES))
        self.assertTrue(all(c.source_first_hour_key == "2026111916" for c in configs))

    def test_mixed_tables_keep_past_current_and_legacy_sources(self):
        rows = [
            metadata_row("legacy", source_first=None),
            metadata_row("past", source_first="2026111816"),
            metadata_row("current", source_first="2026111915"),
            metadata_row("future", source_first="2026111916"),
        ]
        self.assertEqual([c.src_table for c in self.load_configs(rows)], ["legacy", "past", "current"])

    def test_rebuild_hour_not_used_as_source_responsibility_boundary(self):
        configs = self.load_configs([
            metadata_row(mode="hf", source_first="2026111816", first="2026111916"),
        ])
        self.assertEqual(len(configs), 1)
        self.assertEqual(configs[0].first_hour_key, "2026111916")
        self.assertEqual(configs[0].source_first_hour_key, "2026111816")

    def test_future_source_is_logged_with_hour_table_and_mode(self):
        with self.assertLogs(dwd.LOG, level="INFO") as logs:
            self.assertEqual(self.load_configs([metadata_row()]), [])
        combined = "\n".join(logs.output)
        self.assertIn("hour=2026111915", combined)
        self.assertIn("ods_tiktok_ads_cost:hi", combined)
        self.assertIn("2026111916", combined)

    def test_invalid_source_start_hour_is_not_silently_skipped(self):
        with self.assertRaises(ValueError):
            self.load_configs([metadata_row(source_first="2026111925")])
        self.conn.close.assert_called_once_with()

    def test_main_before_source_start_does_not_wait_load_or_write_records(self):
        self.cursor.fetchall.return_value = [metadata_row()]
        with patch.object(dwd.EnvConfig, "from_env", return_value=self.cfg), \
                patch.object(dwd, "mysql_connect", return_value=self.conn), \
                patch.object(dwd, "query_prior_dwd_loads", return_value={}) as prior, \
                patch.object(dwd, "query_ods_ready", return_value=([], ["ods_tiktok_ads_cost"])) as readiness, \
                patch.object(dwd, "query_day_ods_ready", return_value=([], [])), \
                patch.object(dwd, "query_previous_dwd_ready", return_value=(set(), {})), \
                patch.object(dwd, "load_dwd_tables") as load, \
                patch.object(dwd, "persist_load_records") as persist, \
                patch.object(dwd, "StarRocksClient") as starrocks, \
                patch.object(dwd.time, "sleep") as sleep:
            self.assertEqual(dwd.main(), 0)
        for operation in (prior, readiness, load, persist, starrocks, sleep):
            operation.assert_not_called()
        self.conn.close.assert_called_once_with()

    def test_source_start_hour_still_fails_if_ods_record_is_missing(self):
        self.cfg.bizhour = "16"
        self.cfg.biz_hour_key = "2026111916"
        configs = self.load_configs([metadata_row()])
        with patch.object(dwd, "binlog_schema_ready", return_value=True), \
                patch.object(dwd, "ensure_dwd_schema"), \
                patch.object(dwd, "query_prior_dwd_loads", return_value={}), \
                patch.object(dwd, "query_ods_ready", return_value=([], ["ods_tiktok_ads_cost"])), \
                patch.object(dwd, "query_day_ods_ready", return_value=([], [])), \
                patch.object(dwd, "query_previous_dwd_ready", return_value=(set(), {})), \
                patch.object(dwd, "load_dwd_tables") as load, \
                patch.object(dwd, "persist_load_records") as persist:
            results = dwd.run(self.cfg, configs)
        self.assertEqual([r.status for r in results], ["failed"])
        self.assertIn("ods load record not ready", results[0].message)
        self.assertEqual(dwd.summarize(results), 1)
        load.assert_not_called()
        persist.assert_called_once()
        self.assertIs(persist.call_args.args[1][0], results[0])

    def test_ready_table_loads_without_waiting_for_other_ods_tables(self):
        configs = self.load_configs([
            metadata_row("fast", source_first=None),
            metadata_row("slow", source_first=None),
        ])
        loaded = dwd.TableLoadResult(table="fast", table_mode="hi", status="ok")
        with (
            patch.object(dwd, "binlog_schema_ready", return_value=True),
            patch.object(dwd, "ensure_dwd_schema"),
            patch.object(dwd, "query_prior_dwd_loads", return_value={}),
            patch.object(dwd, "query_ods_ready", return_value=(["fast"], ["slow"])) as readiness,
            patch.object(dwd, "query_previous_dwd_ready", return_value=({("fast", "hi")}, {})),
            patch.object(dwd, "load_dwd_tables", return_value=[loaded]) as load,
            patch.object(dwd, "persist_load_records"),
        ):
            results = dwd.run(self.cfg, configs)
        load.assert_called_once_with(self.cfg, [configs[0]])
        self.assertEqual(
            [call.args[1] for call in readiness.call_args_list], [["fast"], ["slow"]]
        )
        self.assertEqual([r.status for r in results], ["ok", "failed"])
        self.assertIn("ods load record not ready", results[1].message)

    def test_dwd_started_before_ods_polls_until_table_is_ready(self):
        self.cfg.readiness_wait_timeout_sec = 60
        configs = self.load_configs([metadata_row("orders", source_first=None)])
        loaded = dwd.TableLoadResult(table="orders", table_mode="hi", status="ok")
        with (
            patch.object(dwd, "binlog_schema_ready", return_value=True),
            patch.object(dwd, "ensure_dwd_schema"),
            patch.object(dwd, "query_prior_dwd_loads", return_value={}),
            patch.object(
                dwd, "query_ods_ready", side_effect=[([], ["orders"]), (["orders"], [])]
            ) as readiness,
            patch.object(dwd, "query_previous_dwd_ready", return_value=({("orders", "hi")}, {})),
            patch.object(dwd, "load_dwd_tables", return_value=[loaded]) as load,
            patch.object(dwd, "persist_load_records"),
            patch.object(dwd.time, "sleep") as sleep,
        ):
            results = dwd.run(self.cfg, configs)
        self.assertEqual(readiness.call_count, 2)
        sleep.assert_called_once_with(30)
        load.assert_called_once_with(self.cfg, configs)
        self.assertEqual(results, [loaded])

    def test_query_failure_closes_connection_and_propagates(self):
        self.cursor.execute.side_effect = RuntimeError("metadata query failed")
        with self.assertRaisesRegex(RuntimeError, "metadata query failed"):
            self.load_configs([])
        self.conn.close.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
