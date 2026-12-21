"""源库 binlog 位点 SQL 按 MySQL 版本选择。"""

from __future__ import annotations

import unittest

from app.services.schema_query import (
    _parse_binlog_status_row,
    _read_source_binlog_variables,
    binlog_status_sql,
    binlog_status_sql_candidates,
    parse_mysql_server_version,
)


class ParseMysqlVersionTest(unittest.TestCase):
    def test_mysql_57(self):
        self.assertEqual(parse_mysql_server_version("5.7.44-log"), (5, 7, 44))

    def test_mysql_80(self):
        self.assertEqual(parse_mysql_server_version("8.0.36"), (8, 0, 36))

    def test_mysql_84(self):
        self.assertEqual(parse_mysql_server_version("8.4.5"), (8, 4, 5))

    def test_aurora(self):
        self.assertEqual(
            parse_mysql_server_version("8.0.32.mysql_aurora.3.05.2"), (8, 0, 32)
        )

    def test_mariadb_prefix(self):
        self.assertEqual(
            parse_mysql_server_version("5.5.5-10.6.16-MariaDB"), (10, 6, 16)
        )

    def test_empty(self):
        self.assertIsNone(parse_mysql_server_version(""))
        self.assertIsNone(parse_mysql_server_version(None))


    def test_mysql_84_log_suffix(self):
        self.assertEqual(parse_mysql_server_version("8.4.0-log"), (8, 4, 0))


class BinlogStatusSqlTest(unittest.TestCase):
    def test_mysql_5x(self):
        self.assertEqual(binlog_status_sql("5.6.51"), "SHOW MASTER STATUS")
        self.assertEqual(binlog_status_sql("5.7.44-log"), "SHOW MASTER STATUS")

    def test_mysql_80(self):
        self.assertEqual(binlog_status_sql("8.0.36"), "SHOW MASTER STATUS")
        self.assertEqual(binlog_status_sql("8.0.32.mysql_aurora.3.05.2"), "SHOW MASTER STATUS")

    def test_mysql_82_still_master(self):
        self.assertEqual(binlog_status_sql("8.2.0"), "SHOW MASTER STATUS")

    def test_mysql_84(self):
        self.assertEqual(binlog_status_sql("8.4.0"), "SHOW BINARY LOG STATUS")
        self.assertEqual(binlog_status_sql("9.0.1"), "SHOW BINARY LOG STATUS")

    def test_mariadb(self):
        self.assertEqual(binlog_status_sql("10.11.8-MariaDB"), "SHOW MASTER STATUS")
        self.assertEqual(binlog_status_sql("5.5.5-10.6.16-MariaDB"), "SHOW MASTER STATUS")

    def test_unknown_defaults_master(self):
        self.assertEqual(binlog_status_sql(""), "SHOW MASTER STATUS")
        self.assertEqual(binlog_status_sql("unknown"), "SHOW MASTER STATUS")

    def test_candidates_order(self):
        self.assertEqual(
            binlog_status_sql_candidates("5.7.44"),
            ("SHOW MASTER STATUS", "SHOW BINARY LOG STATUS"),
        )
        self.assertEqual(
            binlog_status_sql_candidates("8.4.0-log"),
            ("SHOW BINARY LOG STATUS", "SHOW MASTER STATUS"),
        )


class ParseBinlogStatusRowTest(unittest.TestCase):
    def test_empty_row_is_none(self):
        self.assertIsNone(_parse_binlog_status_row(None))
        self.assertIsNone(_parse_binlog_status_row({}))
        self.assertIsNone(_parse_binlog_status_row({"File": "", "Position": None}))

    def test_file_and_pos(self):
        out = _parse_binlog_status_row({"File": "mysql-bin.0001", "Position": 99})
        self.assertEqual(out["file"], "mysql-bin.0001")
        self.assertEqual(out["pos"], 99)

    def test_negative_pos_dropped(self):
        out = _parse_binlog_status_row({"File": "mysql-bin.0001", "Position": -5})
        self.assertIsNone(out["pos"])


class _StubCursor:
    """按 SHOW VARIABLES LIKE <name> 返回预置行；用于免连库验证参数解析。"""

    def __init__(self, values: dict[str, object], *, fail: set[str] | None = None):
        self.values = values
        self.fail = fail or set()
        self.row: dict[str, object] | None = None

    def execute(self, _sql, params=None):
        name = params[0]
        if name in self.fail:
            raise RuntimeError("denied")
        raw = self.values.get(name)
        self.row = None if raw is None else {"Variable_name": name, "Value": raw}

    def fetchone(self):
        return self.row


class ReadSourceBinlogVariablesTest(unittest.TestCase):
    def test_both_values(self):
        out = _read_source_binlog_variables(
            _StubCursor(
                {
                    "max_binlog_size": "524288000",
                    "binlog_expire_logs_seconds": "604800",
                }
            )
        )
        self.assertEqual(out["max_binlog_size"], 524_288_000)
        self.assertEqual(out["binlog_expire_logs_seconds"], 604_800)

    def test_missing_variable_is_none(self):
        out = _read_source_binlog_variables(
            _StubCursor({"binlog_expire_logs_seconds": "0"})
        )
        self.assertIsNone(out["max_binlog_size"])
        self.assertIsNone(out["binlog_expire_logs_seconds"])

    def test_invalid_value_is_none(self):
        out = _read_source_binlog_variables(
            _StubCursor({"max_binlog_size": "abc", "binlog_expire_logs_seconds": ""})
        )
        self.assertIsNone(out["max_binlog_size"])
        self.assertIsNone(out["binlog_expire_logs_seconds"])

    def test_query_failure_does_not_raise(self):
        """读参数失败不得阻断位点采集：该项返回 None，另一项仍按实际取值。"""
        out = _read_source_binlog_variables(
            _StubCursor(
                {"max_binlog_size": "1073741824", "binlog_expire_logs_seconds": "3600"},
                fail={"binlog_expire_logs_seconds"},
            )
        )
        self.assertEqual(out["max_binlog_size"], 1_073_741_824)
        self.assertIsNone(out["binlog_expire_logs_seconds"])


if __name__ == "__main__":
    unittest.main()
