"""DWD readiness skips inactive tables without suppressing genuine failures."""

import importlib.util
import io
import sys
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

_PATH = Path(__file__).resolve().parents[1] / "cdc_dwd_readiness" / "cdc_dwd_readiness_template.py"
_SPEC = importlib.util.spec_from_file_location("test_dwd_readiness_template", _PATH)
readiness = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = readiness
_SPEC.loader.exec_module(readiness)


class DwdReadinessInactiveTableTest(unittest.TestCase):
    def setUp(self):
        self.cfg = readiness.EnvConfig(
            instance_name="i012", src_schema="lute_os", src_table="orders",
            table_mode="cur", bizdate="20261112", bizhour="09",
            mysql_host="mysql.example", mysql_user="test",
        )
        self.cfg.validate()

    def _connection(self, row):
        conn = MagicMock()
        cursor = conn.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = row
        return conn, cursor

    def _main(self, connect):
        stdout, stderr = io.StringIO(), io.StringIO()
        with patch.object(readiness.EnvConfig, "from_env", return_value=self.cfg), \
                patch.object(readiness, "mysql_connect", connect), \
                redirect_stdout(stdout), redirect_stderr(stderr):
            with self.assertLogs(readiness.LOG, level="INFO") as logs:
                rc = readiness.main()
        return rc, stdout.getvalue(), stderr.getvalue(), logs.output

    def test_no_active_table_returns_none_and_closes_connection(self):
        conn, cursor = self._connection(None)
        with patch.object(readiness, "mysql_connect", return_value=conn):
            self.assertIsNone(readiness.assert_dwd_table_enabled(self.cfg))
        conn.close.assert_called_once_with()
        sql, args = cursor.execute.call_args.args
        for predicate in (
            "d.enabled = 1", "t.enabled = 1", "s.enabled = 1",
            "d.deleted_at IS NULL", "t.deleted_at IS NULL",
            "s.deleted_at IS NULL", "i.deleted_at IS NULL",
        ):
            self.assertIn(predicate, sql)
        self.assertEqual(args, ("i012", "lute_os", "orders", "cur"))

    def test_missing_or_disabled_table_exits_zero_for_all_modes(self):
        for mode in sorted(readiness.DWD_MODES):
            with self.subTest(mode=mode):
                self.cfg.table_mode = mode
                conn, _ = self._connection(None)
                connect = MagicMock(return_value=conn)
                with patch.object(readiness, "query_load_snapshot") as snapshot:
                    rc, stdout, stderr, logs = self._main(connect)
                self.assertEqual(rc, 0)
                self.assertIn("SKIPPED=1", stdout)
                self.assertNotIn("DWD_READY=1", stdout)
                self.assertEqual(stderr, "")
                self.assertTrue(all(message.startswith("INFO:") for message in logs))
                snapshot.assert_not_called()
                connect.assert_called_once_with(self.cfg)
                conn.close.assert_called_once_with()

    def test_active_table_returns_business_db(self):
        conn, _ = self._connection({"business_db": " warehouse "})
        with patch.object(readiness, "mysql_connect", return_value=conn):
            self.assertEqual(readiness.assert_dwd_table_enabled(self.cfg), "warehouse")
        conn.close.assert_called_once_with()

    def test_active_table_ready_or_skipped_load_still_passes(self):
        at = datetime(2026, 11, 12, 10)
        for status in ("ok", "skipped"):
            with self.subTest(status=status):
                table_conn, _ = self._connection({"business_db": "warehouse"})
                load_conn, _ = self._connection({
                    "dwd_status": status, "dwd_loaded_at": at,
                    "ods_status": "ok", "ods_loaded_at": at,
                })
                rc, stdout, stderr, _ = self._main(MagicMock(side_effect=[table_conn, load_conn]))
                self.assertEqual(rc, 0)
                self.assertIn("DWD_READY=1", stdout)
                self.assertNotIn("SKIPPED=1", stdout)
                self.assertEqual(stderr, "")
                table_conn.close.assert_called_once_with()
                load_conn.close.assert_called_once_with()

    def test_active_table_not_ready_still_fails(self):
        at = datetime(2026, 11, 12, 10)
        cases = [
            ({}, "ods_record_missing"),
            ({"ods_status": "ok", "ods_loaded_at": at}, "dwd_record_missing"),
            ({"ods_status": "ok", "ods_loaded_at": at, "dwd_status": "failed"}, "dwd_status=failed"),
            ({"ods_status": "failed", "dwd_status": "ok"}, "ods_status=failed"),
            ({"ods_status": "ok", "ods_loaded_at": at, "dwd_status": "ok", "dwd_loaded_at": at - timedelta(seconds=1)}, "dwd_loaded_at_before_ods"),
        ]
        for row, reason in cases:
            with self.subTest(reason=reason):
                table_conn, _ = self._connection({"business_db": "warehouse"})
                load_conn, _ = self._connection(row)
                rc, stdout, stderr, _ = self._main(MagicMock(side_effect=[table_conn, load_conn]))
                self.assertEqual(rc, 1)
                self.assertIn(reason, stderr)
                self.assertNotIn("SKIPPED=1", stdout)
                self.assertNotIn("DWD_READY=1", stdout)
                table_conn.close.assert_called_once_with()
                load_conn.close.assert_called_once_with()

    def test_table_query_error_still_fails_and_closes_connection(self):
        conn, cursor = self._connection(None)
        cursor.execute.side_effect = RuntimeError("metadata query failed")
        rc, stdout, stderr, _ = self._main(MagicMock(return_value=conn))
        self.assertEqual(rc, 1)
        self.assertIn("metadata query failed", stderr)
        self.assertNotIn("SKIPPED=1", stdout)
        conn.close.assert_called_once_with()

    def test_database_connection_error_still_fails(self):
        rc, stdout, stderr, _ = self._main(MagicMock(side_effect=RuntimeError("connection failed")))
        self.assertEqual(rc, 1)
        self.assertIn("connection failed", stderr)
        self.assertNotIn("SKIPPED=1", stdout)

    def test_invalid_existing_business_db_is_not_treated_as_disabled(self):
        conn, _ = self._connection({"business_db": ""})
        rc, stdout, stderr, _ = self._main(MagicMock(return_value=conn))
        self.assertEqual(rc, 1)
        self.assertIn("business_db", stderr)
        self.assertNotIn("SKIPPED=1", stdout)
        conn.close.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
