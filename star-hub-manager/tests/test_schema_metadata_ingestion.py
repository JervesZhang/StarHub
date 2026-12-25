"""Self-contained Dataphin MySQL writer, exercised offline with a SQL translating fixture.

This verifies transactions and adapter behavior, NOT live MySQL locking or dialect acceptance.
"""
import importlib.util
from dataclasses import replace
from datetime import datetime
from pathlib import Path
import re
import sqlite3
import sys
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest
import pymysql

from app.services import schema_metadata as meta

PATH = Path(__file__).resolve().parents[2] / "templates/dataphin/cdc_schema_ingestion/cdc_schema_ingestion_template.py"
spec = importlib.util.spec_from_file_location("metadata_ingestion_template_test", PATH)
ingestion = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = ingestion
spec.loader.exec_module(ingestion)


def payload(*, pos=10, columns=None, change_type="ALTER", ddl="ALTER TABLE db.t1 ADD COLUMN x INT"):
    return dict(source=dict(name="cdc.i1", file="mysql-bin.000009", pos=pos),
                ts_ms=1797292800123, databaseName="db", ddl=ddl,
                tableChanges=[dict(id='"db"."t1"', type=change_type,
                    table=dict(comment=None, primaryKeyColumnNames=["id"], columns=columns or [
                        dict(name="id", position=1, typeName="BIGINT", optional=False, comment=None)]))])


def evt(pos=10):
    return ingestion.parse_schema_change_file(payload(pos=pos), "schema/key.json")[0]


class MySQLFixtureCursor:
    def __init__(self, connection):
        self.connection = connection
        self.cursor = connection.sql.cursor()
        self.rowcount = 0
    def __enter__(self):
        return self
    def __exit__(self, *_args):
        self.cursor.close()
    def execute(self, statement, args=()):
        self.connection.statements.append(statement)
        if self.connection.fail_on and self.connection.fail_on in statement:
            raise pymysql.OperationalError(1205, "injected failure")
        statement = statement.replace("`meta`.", "")
        statement = re.sub(r"\s+FOR UPDATE", "", statement)
        statement = re.sub(r"ON DUPLICATE KEY UPDATE (?:event_id=event_id|id=id)",
                           "ON CONFLICT DO NOTHING", statement)
        statement = statement.replace("UTC_TIMESTAMP(3)", "'2026-12-15 02:00:00.123'")
        statement = statement.replace("%s", "?")
        self.cursor.execute(statement, tuple(value.isoformat(" ") if isinstance(value, datetime) else value
                                             for value in args))
        self.rowcount = self.cursor.rowcount
    def fetchone(self):
        row = self.cursor.fetchone()
        if row is None:
            return None
        values = dict(row)
        if "event_ts" in values:
            values["event_ts"] = datetime.fromisoformat(values["event_ts"])
        return values


class MySQLFixtureConnection:
    def __init__(self):
        self.sql = sqlite3.connect(":memory:", isolation_level=None)
        self.sql.row_factory = sqlite3.Row
        self.statements = []
        self.fail_on = None
        self.begins = self.commits = self.rollbacks = self.closes = 0
        self.sql.executescript("""
            CREATE TABLE cdc_schema_history (
                id INTEGER PRIMARY KEY, event_id TEXT UNIQUE, instance_name TEXT, database_name TEXT,
                table_name TEXT, event_ts TEXT, ddl_type TEXT, ddl_sql TEXT, table_comment TEXT,
                primary_keys TEXT, columns_json TEXT, source_file TEXT, source_pos INTEGER, ingested_at TEXT,
                schema_evolve_note TEXT);
            CREATE TABLE cdc_schema_latest (
                id INTEGER PRIMARY KEY, instance_name TEXT, database_name TEXT, table_name TEXT,
                version INTEGER, event_ts TEXT, table_comment TEXT, primary_keys TEXT, columns_json TEXT,
                source_file TEXT, source_pos INTEGER, updated_at TEXT,
                UNIQUE(instance_name,database_name,table_name));
        """)
    def cursor(self, *_args):
        return MySQLFixtureCursor(self)
    def begin(self):
        self.begins += 1
        self.sql.execute("BEGIN")
    def commit(self):
        self.commits += 1
        self.sql.commit()
    def rollback(self):
        self.rollbacks += 1
        self.sql.rollback()
    def close(self):
        self.closes += 1
    def latest(self):
        row = self.sql.execute("SELECT * FROM cdc_schema_latest").fetchone()
        return dict(row) if row else None
    def count(self):
        return self.sql.execute("SELECT COUNT(*) FROM cdc_schema_history").fetchone()[0]


@pytest.fixture
def connection():
    conn = MySQLFixtureConnection()
    yield conn
    conn.sql.close()


CFG = SimpleNamespace(mysql_db="meta", instance_name="i1")


def test_mysql_adapter_replay_and_newer_source_snapshot(connection):
    assert ingestion._ingest_mysql_event(connection, CFG, evt()) == (1, 1)
    assert ingestion._ingest_mysql_event(connection, CFG, evt()) == (0, 0)
    assert ingestion._ingest_mysql_event(connection, CFG, evt(20)) == (1, 1)
    assert ingestion._ingest_mysql_event(connection, CFG, evt(5)) == (1, 0)
    assert connection.count() == 3
    assert connection.latest()["version"] == 2 and connection.latest()["source_pos"] == 20
    assert connection.begins == connection.commits == 4
    assert not any("cdc_table" in statement or "registry" in statement for statement in connection.statements)


def test_mysql_adapter_failure_rolls_back_history_and_latest(connection):
    ingestion._ingest_mysql_event(connection, CFG, evt())
    connection.fail_on = "SET version=version+1"
    with pytest.raises(pymysql.OperationalError):
        ingestion._ingest_mysql_event(connection, CFG, evt(20))
    assert connection.rollbacks == 3 and connection.count() == 1
    assert connection.latest()["version"] == 1 and connection.latest()["source_pos"] == 10


@pytest.mark.parametrize("bad_columns", [[dict(name="id", position=1, typeName="INT"), None],
                                        [dict(name="id", position=2, typeName="INT")],
                                        {"unexpected": "object"}])
def test_raw_malformed_snapshot_is_audited_without_filtered_latest(connection, bad_columns):
    event = ingestion.parse_schema_change_file(payload(columns=bad_columns), "bad/key.json")[0]
    assert event.raw_payload_available and event.raw_columns == bad_columns
    assert not ingestion._mysql_event_snapshot_valid(event)
    assert ingestion._ingest_mysql_event(connection, CFG, event) == (1, 0)
    assert connection.count() == 1 and connection.latest() is None


def test_mysql_writer_and_backend_validation_contract_match():
    for columns in ([dict(name="id", position=1, typeName="INT")], [], [None],
                    [dict(name="id", position=True, typeName="INT")]):
        assert ingestion.valid_source_columns(columns) == meta.valid_source_columns(columns)
    for ddl in ("ALTER TABLE t ADD COLUMN x INT", "RENAME TABLE t TO u", "ALTER TABLE t RENAME TO u",
                "ALTER TABLE t RENAME COLUMN x TO y", "ALTER TABLE t RENAME INDEX x TO y"):
        assert bool(ingestion.valid_source_event_type("ALTER", ddl)) == bool(meta.valid_source_event_type("ALTER", ddl))
    for new_file, old_file in (("mysql-bin.10", "mysql-bin.9"), ("other-bin.10", "mysql-bin.9")):
        assert ingestion.compare_source_positions(new_file, 1, old_file, 2) == meta.compare_source_positions(new_file, 1, old_file, 2)


def test_missing_primary_keys_cannot_become_confirmed_empty_snapshot(connection):
    data = payload()
    del data["tableChanges"][0]["table"]["primaryKeyColumnNames"]
    event = ingestion.parse_schema_change_file(data, "key")[0]
    assert event.primary_keys == [] and event.raw_primary_keys is None
    assert ingestion._ingest_mysql_event(connection, CFG, event) == (1, 0)
    assert connection.latest() is None


def test_mysql_ingestion_has_no_starrocks_dependency(connection):
    config = ingestion.EnvConfig(instance_name="i1", bizdate="20261215", bizhour="10")
    assert not hasattr(config, "schema_metadata_store") and not hasattr(ingestion, "StarRocksClient")
    reader = Mock()
    with (patch.object(ingestion, "load_schema_events_from_oss", return_value=[evt(20), evt(10)]),
          patch.object(ingestion, "mysql_connect", return_value=connection) as connect):
        assert ingestion.ingest_mysql_schema_changes(CFG, reader) == 2
    connect.assert_called_once_with(CFG, autocommit=False)
    assert connection.closes == 1 and connection.latest()["version"] == 2


def test_mysql_connection_sets_utc_and_disables_autocommit_for_ingestion():
    config = SimpleNamespace(mysql_host="localhost", mysql_port=3306, mysql_user="cdc", mysql_password="",
                             mysql_db="meta")
    with patch.object(ingestion.pymysql, "connect") as connect:
        ingestion.mysql_connect(config, autocommit=False)
    assert connect.call_args.kwargs["autocommit"] is False
    assert connect.call_args.kwargs["init_command"] == "SET SESSION time_zone = '+00:00'"


def test_mysql_adapter_rejects_coordinate_collision_on_retained_event_id(connection):
    event = evt()
    ingestion._ingest_mysql_event(connection, CFG, event)
    with pytest.raises(ValueError, match="reused"):
        ingestion._ingest_mysql_event(connection, CFG, replace(event, source_pos=99))
    assert connection.rollbacks == 1 and connection.count() == 1
    assert connection.latest()["version"] == 1


@pytest.mark.parametrize("changed", [dict(ddl_type="CREATE"), dict(ddl_sql="ALTER TABLE t1 DROP COLUMN id"),
                                      dict(event_ts=datetime(2026, 12, 15))])
def test_mysql_adapter_ignores_payload_drift_on_same_coordinates_replay(connection, changed):
    event = evt()
    ingestion._ingest_mysql_event(connection, CFG, event)
    assert ingestion._ingest_mysql_event(connection, CFG, replace(event, **changed)) == (0, 0)
    assert connection.count() == 1 and connection.latest()["version"] == 1


def test_mysql_adapter_retained_event_never_advances_latest(connection):
    """Already-ingested event_id must not bump latest even if latest lags coordinates."""
    first = evt(10)
    newer = evt(20)
    assert ingestion._ingest_mysql_event(connection, CFG, newer) == (1, 1)
    # Simulate retained older history while latest already moved ahead, then replay older.
    assert ingestion._ingest_mysql_event(connection, CFG, first) == (1, 0)
    version = connection.latest()["version"]
    assert ingestion._ingest_mysql_event(connection, CFG, first) == (0, 0)
    assert connection.latest()["version"] == version and connection.latest()["source_pos"] == 20


def test_mysql_configuration_requires_no_starrocks_parameters():
    env = dict(src_instance="i1", bizdate="20261215", bizhour="10",
               mysql_host="localhost", mysql_user="cdc",
               oss_endpoint="oss-cn-hangzhou.aliyuncs.com", oss_bucket="schema-bucket",
               oss_ak="test-ak", oss_sk="test-sk")
    with patch.dict(ingestion.os.environ, env, clear=True):
        config = ingestion.EnvConfig.from_env()
    assert not hasattr(config, "sr_host") and not hasattr(config, "schema_metadata_store")
    config.validate()


def test_main_uses_only_mysql_writer_without_fallback():
    config = ingestion.EnvConfig(instance_name="i1", bizdate="20261215", bizhour="10")
    reader = Mock()
    with (patch.object(ingestion.EnvConfig, "from_env", return_value=config),
          patch.object(ingestion, "assert_instance_active", return_value=True),
          patch.object(ingestion, "wait_schema_ready"),
          patch.object(ingestion, "SchemaChangeOssReader", return_value=reader),
          patch.object(ingestion, "ingest_mysql_schema_changes") as writer):
        assert ingestion.main() == 0
        writer.assert_called_once_with(config, reader)
        writer.side_effect = RuntimeError("MySQL unavailable")
        assert ingestion.main() == 1
    assert not hasattr(ingestion, "ingest_schema_changes")
    assert reader.close.call_count == 2


@pytest.mark.parametrize("ddl,expected", [
    ("ALTER TABLE t COMMENT 'RENAME TABLE old TO new'", True),
    ("ALTER TABLE t ADD COLUMN x VARCHAR(30) DEFAULT 'RENAME TO u'", True),
    ("ALTER TABLE t /* RENAME TABLE t TO u */ ADD COLUMN x INT", True),
    ("ALTER TABLE t ADD COLUMN x INT -- RENAME TABLE t TO u\n", True),
    ("ALTER TABLE t ADD COLUMN x INT # RENAME TABLE t TO u\n", True),
    ("ALTER TABLE t RENAME /* comment */ COLUMN x TO y", True),
    ("ALTER TABLE t RENAME /* comment */ INDEX x TO y", True),
    ("ALTER TABLE t RENAME /* comment */ TO u", False),
    ("RENAME /* comment */ TABLE t TO u", False),
    ("ALTER TABLE t /*!80000 RENAME TO u */", False),
    ("CREATE TABLE t (x INT COMMENT 'RENAME TABLE old TO new')", True),
    ("ALTER TABLE t ADD COLUMN \x60RENAME TABLE\x60 INT", True),
])
def test_ddl_classification_ignores_literals_and_non_executable_comments(ddl, expected):
    assert meta.valid_source_event_type("ALTER", ddl) is expected
    assert ingestion.valid_source_event_type("ALTER", ddl) is expected


@pytest.mark.parametrize("comment", [False, 0])
def test_invalid_table_comment_cannot_become_confirmed_empty(connection, comment):
    data = payload()
    data["tableChanges"][0]["table"]["comment"] = comment
    event = ingestion.parse_schema_change_file(data, "key")[0]
    assert not ingestion._mysql_event_snapshot_valid(event)
    with pytest.raises(ValueError, match="invalid table_comment"):
        ingestion._ingest_mysql_event(connection, CFG, event)
    assert connection.latest() is None and connection.count() == 0
