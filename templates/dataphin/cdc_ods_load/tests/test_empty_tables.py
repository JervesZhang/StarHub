"""Regression tests for schemas with no enabled/responsible ODS tables."""

import importlib.util
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

_TEMPLATE_PATH = Path(__file__).resolve().parents[1] / "cdc_ods_load_template.py"
_SPEC = importlib.util.spec_from_file_location("cdc_ods_load_template", _TEMPLATE_PATH)
ods = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = ods
_SPEC.loader.exec_module(ods)


class EmptyTablesTest(unittest.TestCase):
    def setUp(self):
        self.cfg = SimpleNamespace(
            instance_name="i012",
            src_schema="lute_os",
            biz_hour_key="2026111209",
        )
        self.conn = MagicMock()
        self.cursor = self.conn.cursor.return_value.__enter__.return_value
        self.env = {
            "SRC_INSTANCE": "i012",
            "SRC_SCHEMA": "lute_os",
            "BIZDATE": "20261112",
            "BIZHOUR": "09",
            "SR_HOST": "starrocks.example",
            "SR_USER": "test",
            "SR_DB": "ingestion_cdc",
            "OSS_BUCKET": "cdc-landing",
            "OSS_S3_ENDPOINT": "oss.example",
            "MYSQL_HOST": "mysql.example",
            "MYSQL_USER": "test",
        }

    def test_no_enabled_tables_returns_empty_and_closes_connection(self):
        self.cursor.fetchall.return_value = []
        with patch.object(ods, "mysql_connect", return_value=self.conn):
            with self.assertLogs(ods.LOG, level="INFO") as logs:
                self.assertEqual(ods.load_enabled_src_tables(self.cfg), [])
        self.assertTrue(any(
            "cdc_table has no enabled tables (instance=i012 schema=lute_os); skip"
            in message for message in logs.output
        ))
        self.assertTrue(all(message.startswith("INFO:") for message in logs.output))
        self.conn.close.assert_called_once_with()

    def test_future_tables_still_skip_successfully(self):
        self.cursor.fetchall.return_value = [("future_table", "2026111210")]
        with patch.object(ods, "mysql_connect", return_value=self.conn):
            self.assertEqual(ods.load_enabled_src_tables(self.cfg), [])
        self.conn.close.assert_called_once_with()

    def test_only_responsible_tables_are_returned(self):
        self.cursor.fetchall.return_value = [
            ("no_first_hour", None),
            ("past_table", "2026111208"),
            ("current_table", "2026111209"),
            ("future_table", "2026111210"),
        ]
        with patch.object(ods, "mysql_connect", return_value=self.conn):
            self.assertEqual(
                ods.load_enabled_src_tables(self.cfg),
                ["no_first_hour", "past_table", "current_table"],
            )

    def test_main_without_tables_exits_zero_without_downstream_work(self):
        self.cursor.fetchall.return_value = []
        with patch.dict(ods.os.environ, self.env, clear=True), \
                patch.object(ods, "mysql_connect", return_value=self.conn) as connect, \
                patch.object(ods, "StarRocksClient") as starrocks, \
                patch.object(ods, "query_landing_ready") as readiness, \
                patch.object(ods, "load_tables") as load, \
                patch.object(ods, "persist_load_records") as persist:
            with self.assertLogs(ods.LOG, level="INFO") as logs:
                self.assertEqual(ods.main(), 0)
        connect.assert_called_once()
        self.conn.close.assert_called_once_with()
        starrocks.assert_not_called()
        readiness.assert_not_called()
        load.assert_not_called()
        persist.assert_not_called()
        self.assertTrue(all(message.startswith("INFO:") for message in logs.output))
        self.assertIn("finished successfully", logs.output[-1])

    def test_query_failure_still_exits_nonzero_and_closes_connection(self):
        self.cursor.execute.side_effect = RuntimeError("metadata query failed")
        with patch.dict(ods.os.environ, self.env, clear=True), \
                patch.object(ods, "mysql_connect", return_value=self.conn):
            with self.assertLogs(ods.LOG, level="ERROR") as logs:
                self.assertEqual(ods.main(), 1)
        self.assertTrue(any("cdc_ods_load aborted" in message for message in logs.output))
        self.conn.close.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
