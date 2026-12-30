"""Offline transaction and lifecycle tests; not a live MySQL/warehouse acceptance test."""
import json
from dataclasses import replace
from datetime import datetime, timedelta
from unittest.mock import Mock

import pytest
from sqlalchemy import create_engine, event, select
from sqlalchemy.orm import Session

from app.db import _set_mysql_utc
from app.models import CdcDwdTable, CdcInstance, CdcSchema, CdcSchemaHistory, CdcSchemaLatest, CdcTable
from app.services import schema_metadata as meta

NOW = datetime(2026, 12, 15, 2, 0, 0, 123000)
COLS = [dict(name="id", position=1, typeName="BIGINT", typeExpression="BIGINT UNSIGNED", optional=False, comment="key"),
        dict(name="created_at", position=2, typeName="TIMESTAMP", typeExpression="TIMESTAMP(3)", optional=True,
             length=None, scale=3, comment="created")]
TARGET = [dict(column_name="id", target_type="LARGEINT", source_type="BIGINT", column_comment="key"),
          dict(column_name="created_at", target_type="DATETIME", source_type="TIMESTAMP", column_comment="created")]


def source_event(event_id="a", *, file="mysql-bin.000009", pos=10, **kwargs):
    return meta.SourceSchemaEvent(event_id, "i1", "db", "t1", NOW, "ALTER", COLS, ["id"],
                                  table_comment="", source_file=file, source_pos=pos, **kwargs)


@pytest.fixture
def db():
    engine = create_engine("sqlite:///:memory:")
    # Python's legacy SQLite driver otherwise releases a first SAVEPOINT without
    # an outer BEGIN; force real transactions so rollback tests reflect MySQL.
    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.isolation_level = None
    @event.listens_for(engine, "begin")
    def begin(connection):
        connection.exec_driver_sql("BEGIN")
    for model in (CdcInstance, CdcSchema, CdcTable, CdcDwdTable, CdcSchemaLatest, CdcSchemaHistory):
        model.__table__.create(engine)
    with Session(engine, autoflush=False, expire_on_commit=False) as session:
        yield session
    engine.dispose()


def onboard(db, *, modes=("cur", "chain")):
    db.add(CdcInstance(name="i1", db_host="127.0.0.1", db_port=3306, db_user="cdc", db_password="",
                       created_at=NOW, updated_at=NOW))
    db.add(CdcSchema(instance_name="i1", schema_name="db", enabled=1, server_id=184001, init_server_id=184002,
                     created_at=NOW, updated_at=NOW))
    table = CdcTable(instance_name="i1", schema_name="db", table_name="t1", enabled=1,
                     first_hour_key="2026121510", created_at=NOW, updated_at=NOW)
    db.add(table)
    configs = [CdcDwdTable(src_instance="i1", src_schema="db", src_table="t1", table_mode=mode,
                          business_db="warehouse", pk_columns=["id"], enabled=1,
                          created_at=NOW, updated_at=NOW) for mode in modes]
    db.add_all(configs)
    db.commit()
    return table, configs


def publish_binlog(db):
    config, latest = meta.binlog_candidates(db)[0]
    work = meta.capture_binlog_work(db, config, latest)
    meta.publish_binlog_success(db, work, TARGET, structure_verified=True, comments_verified=True, now=NOW)
    db.commit()
    return config, latest


def test_raw_complete_snapshot_validation():
    assert meta.valid_source_columns(COLS)
    for invalid in ([], {}, [COLS[0], None], [COLS[0], dict(name="x", position=3, typeName="INT")],
                    [COLS[0], dict(COLS[0])], [dict(COLS[0], typeName=None, typeExpression=None)],
                    [dict(COLS[0], position=True)], [dict(COLS[0], position="1")]):
        assert not meta.valid_source_columns(invalid)
    assert meta.valid_primary_keys([], COLS)
    for keys in (None, ["missing"], ["id", "ID"], [42]):
        assert not meta.valid_primary_keys(keys, COLS)


@pytest.mark.parametrize("new_file,new_pos,old_file,old_pos,expected", [
    ("mysql-bin.10", 1, "mysql-bin.9", 99999, 1),
    ("mysql-bin.9", 99999, "mysql-bin.10", 1, -1),
    ("mysql-bin.000009", 11, "mysql-bin.000009", 10, 1),
    ("mysql-bin.000009", 10, "mysql-bin.000009", 10, 0),
    ("other-bin.10", 1, "mysql-bin.9", 1, None),
    (None, 2, "mysql-bin.9", 1, None),
    ("mysql-bin.9", True, "mysql-bin.9", 1, None),
])
def test_coordinate_order(new_file, new_pos, old_file, old_pos, expected):
    assert meta.compare_source_positions(new_file, new_pos, old_file, old_pos) == expected


def test_source_ingestion_is_atomic_idempotent_and_keeps_full_attributes(db):
    table, modes = onboard(db)
    result = meta.ingest_source_events(db, [source_event(), source_event()])
    assert result.history_inserted == 1 and result.duplicates == 1 and result.snapshots_accepted == 1
    latest = db.scalar(select(CdcSchemaLatest))
    assert latest.version == 1 and latest.columns_json == COLS
    assert latest.columns_json[1]["length"] is None
    assert latest.event_ts == NOW and latest.updated_at.microsecond % 1000 == 0
    assert table.evolved_version == 0 and table.target_columns_json is None
    assert all(c.evolved_version == 0 for c in modes)
    db.rollback()
    assert db.scalar(select(CdcSchemaLatest)) is None
    assert db.scalar(select(CdcSchemaHistory)) is None


def test_batch_and_cross_batch_use_same_numeric_order_not_time_or_id(db):
    first = source_event("zzzz", file="mysql-bin.9", pos=100)
    newer = replace(source_event("0000", file="mysql-bin.10", pos=1), event_ts=NOW - timedelta(hours=1))
    result = meta.ingest_source_events(db, [newer, first], now=NOW)
    db.commit()
    assert result.snapshots_accepted == 2
    latest = db.scalar(select(CdcSchemaLatest))
    assert (latest.version, latest.source_file, latest.source_pos) == (2, "mysql-bin.10", 1)
    # Retained duplicate must not touch latest (no stale accounting on already-ingested ids).
    assert meta.ingest_source_events(db, [first], now=NOW).duplicates == 1
    assert latest.version == 2 and latest.source_file == "mysql-bin.10"
    # After history retention drops the row, re-ingest is a new history write but still stale vs latest.
    meta.cleanup_schema_history(db, 1, now=NOW + timedelta(days=2))
    db.commit()
    assert meta.ingest_source_events(db, [first], now=NOW + timedelta(days=2)).stale == 1
    assert latest.version == 2 and latest.source_file == "mysql-bin.10"


def test_incomparable_missing_and_conflicting_coordinates_never_overwrite_latest(db):
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    latest = db.scalar(select(CdcSchemaLatest))
    for evt in (source_event("b", file="other-bin.99", pos=1), source_event("c", file=None, pos=None),
                replace(source_event("d"), columns_json=[dict(COLS[0]), dict(COLS[1], typeName="DATETIME")])):
        result = meta.ingest_source_events(db, [replace(evt, event_ts=NOW + timedelta(days=1))])
        assert result.incomparable == 1 and result.snapshots_accepted == 0
    assert latest.version == 1 and latest.columns_json == COLS


@pytest.mark.parametrize("change", [dict(ddl_type="DROP", columns_json=[]), dict(ddl_type="RENAME"),
                                     dict(columns_json=[COLS[0], None]), dict(primary_keys=None)])
def test_table_retirement_and_invalid_payload_are_history_only(db, change):
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    result = meta.ingest_source_events(db, [replace(source_event("bad", pos=20), **change)])
    assert result.invalid == 1 and result.history_inserted == 1
    latest = db.scalar(select(CdcSchemaLatest))
    assert latest.version == 1 and latest.source_pos == 10
    history = db.scalar(select(CdcSchemaHistory).where(CdcSchemaHistory.event_id == "bad"))
    assert history.schema_evolved == 0 and history.schema_evolve_note["status"] == "history_only"


def test_reused_event_id_is_not_a_safe_duplicate(db):
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    with pytest.raises(ValueError, match="reused"):
        meta.ingest_source_events(db, [source_event(pos=20)])
    db.rollback()
    assert db.scalar(select(CdcSchemaLatest)).version == 1


def test_binlog_and_each_warehouse_mode_own_independent_success(db):
    table, modes = onboard(db)
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    config, latest = publish_binlog(db)
    assert meta.binlog_candidates(db) == []
    assert config.evolved_version == 1 and config.updated_at == NOW
    assert meta.binlog_load_ready(config, latest)
    assert all(not meta.warehouse_load_ready(mode, config, latest) for mode in modes)
    candidates = meta.warehouse_candidates(db)
    assert len(candidates) == 2
    selected = candidates[0][2]
    work = meta.capture_warehouse_work(selected, config)
    meta.publish_warehouse_success(db, work, TARGET, structure_verified=True, comments_verified=True, now=NOW)
    db.commit()
    assert selected.evolved_version == 1 and selected.last_evolved_at == NOW and selected.updated_at == NOW
    assert meta.warehouse_load_ready(selected, config, latest)
    assert len(meta.warehouse_candidates(db)) == 1  # retried without any new binlog DDL
    other = next(mode for mode in modes if mode is not selected)
    assert other.evolved_version == 0 and other.target_columns_json is None


def test_success_and_captured_history_rollback_together(db):
    table, _ = onboard(db)
    meta.ingest_source_events(db, [source_event("old", pos=1), source_event("current", pos=10)])
    db.commit()
    config, latest = meta.binlog_candidates(db)[0]
    work = meta.capture_binlog_work(db, config, latest)
    assert len(work.history_ids) == 2
    meta.publish_binlog_success(db, work, TARGET, structure_verified=True, comments_verified=True, now=NOW)
    db.rollback()
    db.refresh(table)
    assert table.evolved_version == 0 and table.target_columns_json is None
    assert all(row.schema_evolved == 0 for row in db.scalars(select(CdcSchemaHistory)))
    config, latest = publish_binlog(db)
    histories = {row.event_id: row for row in db.scalars(select(CdcSchemaHistory))}
    assert histories["old"].schema_evolve_note == dict(status="covered_by_latest", applied_version=2)
    assert histories["current"].schema_evolve_note == dict(status="applied_latest", applied_version=2)


def test_history_arriving_after_capture_is_not_blanket_marked(db):
    onboard(db)
    meta.ingest_source_events(db, [source_event("current", pos=10)])
    db.commit()
    config, latest = meta.binlog_candidates(db)[0]
    work = meta.capture_binlog_work(db, config, latest)
    meta.ingest_source_events(db, [source_event("late", pos=1)])
    meta.publish_binlog_success(db, work, TARGET, structure_verified=True, comments_verified=True, now=NOW)
    db.commit()
    late = db.scalar(select(CdcSchemaHistory).where(CdcSchemaHistory.event_id == "late"))
    assert late.schema_evolved == 0
    audit_work = meta.capture_binlog_work(db, config, latest)
    meta.publish_binlog_success(db, audit_work, TARGET, structure_verified=True, comments_verified=True, now=NOW)
    db.commit()
    assert late.schema_evolve_note["status"] == "covered_by_latest" and latest.version == 1


def test_no_success_on_partial_verification_or_stale_source(db):
    table, _ = onboard(db)
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    config, latest = meta.binlog_candidates(db)[0]
    work = meta.capture_binlog_work(db, config, latest)
    with pytest.raises(ValueError, match="physically verified"):
        meta.publish_binlog_success(db, work, TARGET, structure_verified=False, comments_verified=True)
    assert table.evolved_version == 0
    with pytest.raises(ValueError, match="incomplete"):
        meta.publish_binlog_success(db, work, [dict(TARGET[0], source_type=None)],
                                    structure_verified=True, comments_verified=True)
    meta.ingest_source_events(db, [source_event("new", pos=20)])
    with pytest.raises(ValueError, match="no longer current"):
        meta.publish_binlog_success(db, work, TARGET, structure_verified=True, comments_verified=True)
    assert table.evolved_version == 0


@pytest.mark.parametrize("scope", [CdcInstance, CdcSchema, CdcTable])
def test_disabled_or_deleted_scope_does_not_evolve(db, scope):
    table, _ = onboard(db)
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    assert len(meta.binlog_candidates(db)) == 1
    row = db.scalar(select(scope))
    row.deleted_at = NOW
    db.flush()
    assert meta.binlog_candidates(db) == [] and meta.warehouse_candidates(db) == []


def test_pause_restore_keeps_state_and_latest_version(db):
    table, modes = onboard(db)
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    config, latest = publish_binlog(db)
    config.enabled = 0
    db.commit()
    assert meta.warehouse_candidates(db) == [] and not meta.binlog_load_ready(config, latest)
    config.enabled = 1
    db.commit()
    assert latest.version == 1 and config.evolved_version == 1 and meta.binlog_candidates(db) == []
    assert len(meta.warehouse_candidates(db)) == 2
    modes[0].enabled = 0
    db.commit()
    assert len(meta.warehouse_candidates(db)) == 1
    modes[0].enabled = 1
    db.commit()
    assert len(meta.warehouse_candidates(db)) == 2


def test_source_ahead_blocks_warehouse_and_loading(db):
    table, modes = onboard(db)
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    config, latest = publish_binlog(db)
    work = meta.capture_warehouse_work(modes[0], config)
    meta.ingest_source_events(db, [source_event("new", pos=20)])
    db.commit()
    assert meta.warehouse_candidates(db) == [] and not meta.binlog_load_ready(config, latest)
    with pytest.raises(ValueError, match="no longer current"):
        meta.publish_warehouse_success(db, work, TARGET, structure_verified=True, comments_verified=True)
    assert modes[0].evolved_version == 0


def test_retained_target_columns_preserve_timestamp_semantics(db):
    onboard(db)
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    config, latest = publish_binlog(db)
    meta.ingest_source_events(db, [replace(source_event("drop_column", pos=20), columns_json=[COLS[0]])])
    db.commit()
    config, latest = publish_binlog(db)
    assert len(config.evolved_columns_json) == 1 and len(config.target_columns_json) == 2
    assert config.target_columns_json[1]["source_type"] == "TIMESTAMP"
    assert meta.binlog_load_ready(config, latest)


def test_source_projection_and_history_cleanup_do_not_require_history_for_snapshots(db):
    onboard(db)
    meta.ingest_source_events(db, [source_event()], now=NOW)
    db.commit()
    config, latest = publish_binlog(db)
    statements = []
    @event.listens_for(db.bind, "before_cursor_execute")
    def collect(_conn, _cursor, statement, _params, _context, _many):
        statements.append(statement)
    projected = meta.source_latest_rows(db, "i1", schema="db", table="t1")
    assert "columns_json" not in projected[0]
    assert "columns_json" not in statements[-1] and "cdc_schema_history" not in statements[-1]
    assert meta.source_latest_rows(db, "i1", include_columns=True)[0]["columns_json"] == COLS
    assert meta.cleanup_schema_history(db, 1, now=NOW + timedelta(days=2)) == 1
    db.commit()
    assert meta.binlog_load_ready(config, latest) and meta.source_latest_rows(db, "i1")[0]["version"] == 1
    with pytest.raises(ValueError):
        meta.cleanup_schema_history(db, 0)


def test_new_models_have_exact_responsibility_boundaries():
    assert len(CdcSchemaHistory.__table__.columns) == 20
    assert len(CdcSchemaLatest.__table__.columns) == 12
    assert not any(name in CdcSchemaLatest.__table__.columns
                   for name in ("event_id", "evolved_version", "needs_evolve", "target_columns_json"))
    for model in (CdcTable, CdcDwdTable):
        assert all(name in model.__table__.columns for name in ("evolved_version", "evolved_table_comment",
                    "evolved_primary_keys", "evolved_columns_json", "target_columns_json"))


def test_mysql_connection_is_initialized_in_utc_and_cursor_is_closed():
    connection = Mock()
    _set_mysql_utc(connection, None)
    connection.cursor.return_value.execute.assert_called_once_with("SET SESSION time_zone = '+00:00'")
    connection.cursor.return_value.close.assert_called_once()


def test_mysql_utc_initialization_failure_closes_cursor_and_propagates():
    connection = Mock()
    connection.cursor.return_value.execute.side_effect = RuntimeError("session init failed")
    with pytest.raises(RuntimeError, match="session init failed"):
        _set_mysql_utc(connection, None)
    connection.cursor.return_value.close.assert_called_once()


def test_retained_event_coordinate_collision_is_rejected(db):
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    with pytest.raises(ValueError, match="reused"):
        meta.ingest_source_events(db, [replace(source_event(), source_pos=99)])
    db.rollback()
    assert db.scalar(select(CdcSchemaLatest)).version == 1


@pytest.mark.parametrize("changed", [dict(ddl_type="CREATE"), dict(ddl_sql="ALTER TABLE t1 DROP COLUMN id"),
                                      dict(event_ts=NOW + timedelta(milliseconds=1))])
def test_retained_event_payload_drift_is_idempotent_on_replay(db, changed):
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    result = meta.ingest_source_events(db, [replace(source_event(), **changed)])
    assert result.duplicates == 1 and result.history_inserted == 0
    history = db.scalar(select(CdcSchemaHistory))
    assert history.ddl_type == "ALTER" and history.event_ts == NOW
    assert db.scalar(select(CdcSchemaLatest)).version == 1


@pytest.mark.parametrize("ddl", ["RENAME TABLE db.t1 TO db.t2", "ALTER TABLE db.t1 RENAME TO db.t2"])
def test_table_rename_with_alter_payload_remains_history_only(db, ddl):
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    result = meta.ingest_source_events(db, [replace(source_event("rename", pos=20), ddl_sql=ddl)])
    assert result.invalid == 1 and result.snapshots_accepted == 0
    assert db.scalar(select(CdcSchemaLatest)).version == 1


def test_readiness_and_capture_reject_different_business_keys(db):
    table, modes = onboard(db)
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    config, latest = publish_binlog(db)
    latest.table_name = "different"
    assert not meta.binlog_load_ready(config, latest)
    with pytest.raises(ValueError, match="do not match"):
        meta.capture_binlog_work(db, config, latest)
    modes[0].src_table = "different"
    assert not meta.warehouse_load_ready(modes[0], config, latest)
    with pytest.raises(ValueError, match="do not match"):
        meta.capture_warehouse_work(modes[0], config)


def test_ready_rejects_incomplete_target_coverage_and_unsupported_mode(db):
    table, modes = onboard(db)
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    config, latest = publish_binlog(db)
    work = meta.capture_warehouse_work(modes[0], config)
    config.target_columns_json = [TARGET[0]]
    assert not meta.binlog_load_ready(config, latest)
    config.target_columns_json = TARGET
    assert meta.binlog_load_ready(config, latest)
    modes[0].table_mode = "unknown"
    with pytest.raises(ValueError, match="unsupported warehouse mode"):
        meta.capture_warehouse_work(modes[0], config)
    with pytest.raises(ValueError, match="unsupported warehouse mode"):
        meta.publish_warehouse_success(db, replace(work, mode="unknown"), TARGET,
                                      structure_verified=True, comments_verified=True)
    assert modes[0].evolved_version == 0


@pytest.mark.parametrize("bad_type", ["DATETIME", "VARCHAR", "unknown"])
def test_publication_rejects_changed_current_temporal_semantics(db, bad_type):
    table, _ = onboard(db)
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    config, latest = meta.binlog_candidates(db)[0]
    work = meta.capture_binlog_work(db, config, latest)
    bad = [TARGET[0], dict(TARGET[1], source_type=bad_type)]
    with pytest.raises(ValueError, match="source semantics"):
        meta.publish_binlog_success(db, work, bad, structure_verified=True, comments_verified=True)
    assert table.evolved_version == 0


@pytest.mark.parametrize("bad", [[TARGET[0]], [TARGET[0], dict(TARGET[1], source_type="DATETIME")]])
def test_publication_cannot_drop_or_change_retained_target_semantics(db, bad):
    onboard(db)
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    config, latest = publish_binlog(db)
    meta.ingest_source_events(db, [replace(source_event("drop", pos=20), columns_json=[COLS[0]])])
    db.commit()
    work = meta.capture_binlog_work(db, config, latest)
    with pytest.raises(ValueError, match="retained|source semantics"):
        meta.publish_binlog_success(db, work, bad, structure_verified=True, comments_verified=True)
    assert config.evolved_version == 1 and config.target_columns_json == TARGET


def test_warehouse_captures_and_preserves_upstream_retained_semantics(db):
    _, modes = onboard(db)
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    config, latest = publish_binlog(db)
    meta.ingest_source_events(db, [replace(source_event("drop", pos=20), columns_json=[COLS[0]])])
    db.commit()
    config, latest = publish_binlog(db)
    work = meta.capture_warehouse_work(modes[0], config)
    assert work.upstream_target_columns == TARGET
    assert work.upstream_target_columns is not config.target_columns_json
    bad = [TARGET[0], dict(TARGET[1], source_type="DATETIME")]
    with pytest.raises(ValueError, match="source semantics"):
        meta.publish_warehouse_success(db, work, bad, structure_verified=True, comments_verified=True)
    assert modes[0].evolved_version == 0
    meta.publish_warehouse_success(db, work, TARGET, structure_verified=True, comments_verified=True, now=NOW)
    db.commit()
    assert meta.warehouse_load_ready(modes[0], config, latest)
    modes[0].target_columns_json = bad
    assert not meta.warehouse_load_ready(modes[0], config, latest)


def test_ready_requires_successful_source_snapshot_to_match_upstream(db):
    _, modes = onboard(db)
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    config, latest = publish_binlog(db)
    work = meta.capture_warehouse_work(modes[0], config)
    meta.publish_warehouse_success(db, work, TARGET, structure_verified=True, comments_verified=True, now=NOW)
    db.commit()
    modes[0].evolved_table_comment = "not the consumed source snapshot"
    assert not meta.warehouse_load_ready(modes[0], config, latest)
    config.evolved_table_comment = "not latest"
    assert not meta.binlog_load_ready(config, latest)


@pytest.mark.parametrize("comment", [False, 0, {}])
def test_invalid_table_comment_is_rejected_before_ingestion(db, comment):
    with pytest.raises(ValueError, match="invalid table_comment"):
        meta.ingest_source_events(db, [replace(source_event(), table_comment=comment)])
    assert db.scalar(select(CdcSchemaLatest)) is None
    assert db.scalar(select(CdcSchemaHistory)) is None


@pytest.mark.parametrize("source_type", ["timestamp", "TIMESTAMP(6)"])
def test_temporal_precision_and_case_do_not_change_source_semantics(db, source_type):
    onboard(db)
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    config, latest = meta.binlog_candidates(db)[0]
    work = meta.capture_binlog_work(db, config, latest)
    target = [TARGET[0], dict(TARGET[1], source_type=source_type, target_type="DATETIME(6)")]
    meta.publish_binlog_success(db, work, target, structure_verified=True, comments_verified=True, now=NOW)
    db.commit()
    assert meta.binlog_load_ready(config, latest)


def test_warehouse_publication_rejects_changed_upstream_target_after_capture(db):
    _, modes = onboard(db)
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    config, latest = publish_binlog(db)
    work = meta.capture_warehouse_work(modes[0], config)
    same_version = meta.capture_binlog_work(db, config, latest)
    revised = [TARGET[0], dict(TARGET[1], column_comment="verified new target comment")]
    meta.publish_binlog_success(db, same_version, revised, structure_verified=True, comments_verified=True, now=NOW)
    db.commit()
    with pytest.raises(ValueError, match="no longer current"):
        meta.publish_warehouse_success(db, work, TARGET, structure_verified=True, comments_verified=True)
    assert modes[0].evolved_version == 0


def test_warehouse_publication_cannot_remove_its_own_retained_business_column(db):
    _, modes = onboard(db)
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    config, latest = publish_binlog(db)
    work = meta.capture_warehouse_work(modes[0], config)
    extra = dict(column_name="legacy", target_type="DATETIME", source_type="DATETIME", column_comment="kept")
    meta.publish_warehouse_success(db, work, [*TARGET, extra], structure_verified=True, comments_verified=True, now=NOW)
    db.commit()
    work = meta.capture_warehouse_work(modes[0], config)
    with pytest.raises(ValueError, match="retained"):
        meta.publish_warehouse_success(db, work, TARGET, structure_verified=True, comments_verified=True)
    assert modes[0].target_columns_json == [*TARGET, extra]


@pytest.mark.parametrize("mode", meta.WAREHOUSE_MODES)
def test_late_history_is_audit_only_and_modes_remain_independent(db, mode):
    table, configs = onboard(db, modes=(mode,))
    meta.ingest_source_events(db, [source_event("latest", pos=20)])
    config, latest = meta.binlog_candidates(db)[0]
    meta.publish_binlog_success(db, meta.capture_binlog_work(db, config, latest), TARGET,
                               structure_verified=True, comments_verified=True)
    db.commit()
    meta.ingest_source_events(db, [source_event("late", pos=10), source_event("future", file="other.9"),
                                   replace(source_event("drop", pos=5), ddl_type="DROP")])
    assert meta.binlog_candidates(db) == []
    assert meta.audit_aligned_history(db, instance="i1", schema="db") == 1
    assert meta.audit_aligned_history(db) == 0
    histories = {r.event_id: r for r in db.scalars(select(CdcSchemaHistory))}
    assert histories["late"].schema_evolve_note == {"status": "covered_by_latest", "applied_version": 1}
    assert histories["future"].schema_evolved == histories["drop"].schema_evolved == 0
    assert latest.version == table.evolved_version == 1
    assert configs[0].evolved_version == 0
    assert len(meta.warehouse_candidates(db)) == 1


def test_audit_only_does_not_mark_disabled_or_invalid_success(db):
    table, _ = onboard(db)
    meta.ingest_source_events(db, [source_event("latest", pos=20)])
    config, latest = meta.binlog_candidates(db)[0]
    meta.publish_binlog_success(db, meta.capture_binlog_work(db, config, latest), TARGET,
                               structure_verified=True, comments_verified=True)
    meta.ingest_source_events(db, [source_event("late", pos=10)])
    table.enabled = 0
    db.flush()
    assert meta.audit_aligned_history(db) == 0
    table.enabled = 1
    table.evolved_columns_json = []
    db.flush()
    assert meta.audit_aligned_history(db) == 0


def test_import_is_idempotent_preserves_audit_and_never_guesses_latest(db):
    from app.services.schema_metadata_import import import_export
    row = dict(event_id="old", instance_name="i1", database_name="db", table_name="t1",
               event_ts=NOW, ddl_type="ALTER", columns_json=COLS, primary_keys=["id"],
               table_comment="", source_file="mysql-bin.9", source_pos=10, ingested_at=NOW,
               schema_evolved=1, schema_evolved_at=NOW, schema_evolve_note={"status": "legacy"})
    export = dict(history=[dict(row, id=999)], latest=[dict(row, id=888)], registry=[{}])
    result = import_export(db, export, now=NOW)
    assert result["history_inserted"] == result["latest_inserted"] == 1
    assert result["batches_committed"] == 0 and result["commit_every"] is None
    history = db.scalar(select(CdcSchemaHistory))
    latest = db.scalar(select(CdcSchemaLatest))
    assert history.id != 999 and latest.id != 888 and latest.version == 1
    assert history.schema_evolved == 1 and history.schema_evolve_note == {"status": "legacy"}
    assert import_export(db, export)["history_existing"] == 1
    history.schema_evolve_note = {"status": "applied_latest", "applied_version": 1}
    db.flush()
    import_export(db, export)
    assert history.schema_evolve_note["applied_version"] == 1
    skipped = import_export(db, {"latest": [dict(row, table_name="unknown", source_file=None)]})
    assert skipped["latest_skipped"] and skipped["latest_inserted"] == 0
    with pytest.raises(ValueError, match="cannot overwrite"):
        import_export(db, {"latest": [dict(row, source_pos=11)]})


def test_import_commit_every_persists_batches(db):
    from app.services.schema_metadata_import import import_export
    rows = [
        dict(event_id=f"e{i}", instance_name="i1", database_name="db", table_name=f"t{i}",
             event_ts=NOW, ddl_type="ALTER", columns_json=COLS, primary_keys=["id"],
             table_comment="", source_file="mysql-bin.9", source_pos=10 + i, ingested_at=NOW)
        for i in range(3)
    ]
    export = dict(history=rows, latest=rows, registry=[])
    report = import_export(db, export, now=NOW, commit_every=2)
    assert report["history_inserted"] == 3 and report["latest_inserted"] == 3
    assert report["batches_committed"] == 3  # 2 + 2 + 2(final partial of history+latest mix)
    assert db.scalars(select(CdcSchemaHistory)).all()
    assert len(db.scalars(select(CdcSchemaLatest)).all()) == 3


def test_export_legacy_starrocks_recovers_latest_coords_and_imports(db, monkeypatch, tmp_path):
    from app.services import schema_metadata_export as exporter
    from app.services.schema_metadata_import import import_export

    history_raw = [dict(
        event_id="e1", instance_name="i1", database_name="db", table_name="t1",
        event_ts=NOW, ddl_type="ALTER", ddl_sql=None, table_comment="",
        primary_keys=json.dumps(["id"]), columns_json=json.dumps(COLS),
        source_file="mysql-bin.000010", source_pos=20,
        schema_evolved=1, schema_evolved_at=NOW,
        schema_evolve_note=json.dumps({"status": "legacy"}),
        comment_synced=0, comment_synced_at=None, comment_sync_note=None,
        ingested_at=NOW,
    )]
    latest_raw = [dict(
        instance_name="i1", database_name="db", table_name="t1", event_id="e1",
        event_ts=NOW, ddl_type="ALTER", table_comment="",
        primary_keys=json.dumps(["id"]), columns_json=json.dumps(COLS),
    )]
    def fake_batches(sql, args=None, *, batch_size=500, read_timeout=300):
        if "mysql_schema_history" in sql:
            return [history_raw]
        if "mysql_schema_latest" in sql:
            return [latest_raw]
        raise AssertionError(sql)

    monkeypatch.setattr(exporter.starrocks, "iter_batches", fake_batches)
    payload = exporter.export_legacy_starrocks_metadata(meta_db="ingestion_cdc")
    assert payload["export_report"]["history_count"] == 1
    assert payload["export_report"]["latest_count"] == 1
    assert payload["export_report"]["registry_count"] == 0
    assert payload["registry"] == []
    assert not payload["export_report"]["latest_warnings"]
    assert payload["latest"][0]["source_file"] == "mysql-bin.000010"
    assert payload["latest"][0]["source_pos"] == 20
    assert payload["history"][0]["event_ts"].endswith("Z")
    assert isinstance(payload["history"][0]["columns_json"], list)
    report = import_export(db, dict(history=payload["history"], latest=payload["latest"]))
    assert report["history_inserted"] == report["latest_inserted"] == 1

    out = tmp_path / "reviewed-export.json"
    streamed = exporter.export_legacy_starrocks_metadata_to_path(out, meta_db="ingestion_cdc")
    assert streamed["history_count"] == streamed["latest_count"] == 1
    assert streamed["registry_count"] == 0
    assert out.is_file() and out.stat().st_size > 0
    file_report = import_export(db, out)
    assert file_report["history_existing"] == file_report["latest_existing"] == 1
    assert file_report["registry_reference_only"] == 0

    # Missing history match for latest.event_id → warning, still exportable for review.
    def missing_history_batches(sql, args=None, *, batch_size=500, read_timeout=300):
        if "mysql_schema_history" in sql:
            return []
        if "mysql_schema_latest" in sql:
            return [[dict(latest_raw[0], event_id="missing")]]
        raise AssertionError(sql)

    monkeypatch.setattr(exporter.starrocks, "iter_batches", missing_history_batches)
    bad = exporter.export_legacy_starrocks_metadata()
    assert bad["export_report"]["latest_warnings"][0]["reason"] == "history_event_missing_for_coordinates"
    assert bad["latest"][0]["source_file"] is None


def test_mysql_query_has_no_history_dependency_and_mode_audit_is_version_based(db):
    from app.services import schema_metadata_query as query
    table, modes = onboard(db, modes=("cur",))
    meta.ingest_source_events(db, [source_event()])
    config, latest = meta.binlog_candidates(db)[0]
    meta.publish_binlog_success(db, meta.capture_binlog_work(db, config, latest), TARGET,
                               structure_verified=True, comments_verified=True)
    modes[0].last_evolved_at = NOW + timedelta(days=100)
    db.flush()
    _, items = query.warehouse_history(db, "dwd", "i1", "db", "t1")
    assert not items[0]["applied_to_dwd"]  # Future time is not a success credential.
    modes[0].evolved_version = 1
    modes[0].last_evolved_at = None
    db.flush()
    _, items = query.warehouse_history(db, "dwd", "i1", "db", "t1")
    assert not items[0]["applied_to_dwd"]  # Version alone is not a complete successful snapshot.
    work = meta.capture_warehouse_work(modes[0], config)
    meta.publish_warehouse_success(db, work, TARGET, structure_verified=True, comments_verified=True)
    modes[0].last_evolved_at = None
    db.flush()
    _, items = query.warehouse_history(db, "dwd", "i1", "db", "t1")
    assert items[0]["applied_to_dwd"]
    db.query(CdcSchemaHistory).delete()
    rows = query.latest(db, "i1", "db", "t1", include_columns=True)
    assert rows[0]["columns"] == COLS and rows[0]["version"] == 1


@pytest.mark.parametrize("code,retries", [(1213, 3), (1205, 3), (2006, 1)])
def test_transaction_retries_only_mysql_lock_errors(code, retries):
    from sqlalchemy.exc import OperationalError
    from contextlib import nullcontext
    sessions = []
    def factory():
        session = Mock()
        session.__enter__ = Mock(return_value=session)
        session.__exit__ = Mock(return_value=False)
        session.begin.return_value = nullcontext()
        sessions.append(session)
        return session
    operation = Mock(side_effect=OperationalError("sql", {}, Exception(code, "test")))
    sleep = Mock()
    with pytest.raises(OperationalError):
        meta.run_metadata_transaction(factory, operation, sleep=sleep)
    assert len(sessions) == operation.call_count == retries
    assert sleep.call_count == retries - 1


def test_database_level_projections_do_not_select_large_json(db):
    from app.services import schema_metadata_query as query
    onboard(db)
    meta.ingest_source_events(db, [source_event()]); db.commit()
    publish_binlog(db)
    statements = []
    @event.listens_for(db.bind, "before_cursor_execute")
    def record(_conn, _cursor, statement, _params, _context, _many):
        statements.append(statement)
    items = query.latest(db, "i1", "db", include_columns=False)
    assert items[0]["version"] == 1
    query.attach_success(db, [dict(src_table="t1")], "ods", "i1", "db")
    assert not any("columns_json" in s or "target_columns_json" in s for s in statements)
    detailed = query.attach_success(db, [dict(src_table="t1", columns=[])], "ods", "i1", "db", include_columns=True)
    assert detailed[0]["target_columns"] == TARGET


def test_mysql_routes_do_not_fallback_to_legacy_metadata_or_source(db, monkeypatch):
    from app.services import schema_query as service
    from app.services import starrocks
    from app.routers import schema as router
    onboard(db,modes=("cur",))
    meta.ingest_source_events(db,[source_event()]);db.commit()
    publish_binlog(db)
    monkeypatch.setattr(starrocks, "fetchall", Mock(side_effect=AssertionError("legacy metadata read")))
    monkeypatch.setattr(starrocks, "fetchall_many", Mock(side_effect=AssertionError("legacy metadata batch read")))
    monkeypatch.setattr(service.cache,"get_catalog",Mock(side_effect=AssertionError("source fallback")))
    response = router.get_mysql_latest(instance="i1",schema="db",table="t1",
                                       include_columns=True,onboarded_only=False,db=db)
    assert response["items"][0]["columns"] == COLS
    result = router.get_mysql_history(instance="i1",schema="db",table="t1",ddl_type=None,evolved=True,
               from_ts=None,to_ts=None,limit=1,offset=0,db=db)
    assert result["count"] == 1 and result["items"][0]["schema_evolve_note"]["applied_version"] == 1
    with pytest.raises(KeyError): service.mysql_latest("missing",db=db)
    with pytest.raises(ValueError): service.mysql_latest("i1",table="t1",db=db)


@pytest.mark.parametrize("field,value", [("business_db", "different_db"), ("pk_columns", ["created"])])
def test_warehouse_publication_rechecks_captured_target_identity(db, field, value):
    _, modes = onboard(db)
    meta.ingest_source_events(db, [source_event()]); db.commit()
    config, _ = publish_binlog(db)
    work = meta.capture_warehouse_work(modes[0], config)
    assert work.business_db == modes[0].business_db and work.pk_columns == modes[0].pk_columns
    setattr(modes[0], field, value)
    db.commit()
    with pytest.raises(ValueError, match="no longer current"):
        meta.publish_warehouse_success(db, work, TARGET, structure_verified=True, comments_verified=True)
    assert modes[0].evolved_version == 0


def test_raw_stg_never_receives_binlog_success_metadata():
    from app.services.schema_metadata_query import attach_success
    items = [dict(layer="stg", src_table="t1", columns=[])]
    db = Mock()
    assert attach_success(db, items, "stg", "i1", "db", include_columns=True) == items
    db.execute.assert_not_called()
    assert "evolved_version" not in items[0] and "target_columns" not in items[0]


@pytest.mark.parametrize("layer,include_columns", [("ods", True), ("ods", False), ("stg", True)])
def test_warehouse_latest_only_projects_requested_success_details(db, monkeypatch, layer, include_columns):
    from app.services import schema_query as service, schema_metadata_query as query
    from app.services import databricks_client
    onboard(db, modes=("cur",))
    projection = Mock(side_effect=lambda _db, items, *args, **kwargs: items)
    monkeypatch.setattr(query, "attach_success", projection)
    monkeypatch.setattr(databricks_client, "require_warehouse", lambda engine=None: None)
    monkeypatch.setattr(databricks_client, "table_exists", lambda *args, **kwargs: False)
    items = service.warehouse_latest(layer, "i1", "db", "t1", include_columns=include_columns, db=db)
    assert items[0]["layer"] == layer
    assert items[0]["exists"] is False
    if layer == "ods":
        assert projection.call_args.kwargs["include_columns"] is include_columns
        assert items[0]["enabled"] is True
    else:
        projection.assert_not_called()
        assert items[0]["columns"] == []


@pytest.mark.parametrize("layer", ["ods", "dwd"])
def test_warehouse_latest_uses_mysql_success_snapshot_not_starrocks(db, monkeypatch, layer):
    from app.services import schema_query as service
    from app.services import starrocks
    from app.routers import schema as router
    from app.services import databricks_client

    table, modes = onboard(db, modes=("hi",))
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    publish_binlog(db)
    if layer == "dwd":
        work = meta.capture_warehouse_work(modes[0], table)
        meta.publish_warehouse_success(db, work, TARGET, structure_verified=True, comments_verified=True, now=NOW)
        db.commit()

    def forbidden(*_args, **_kwargs):
        raise AssertionError("warehouse schema APIs must not request StarRocks")

    for name in ("connect", "fetchall", "fetchall_many", "iter_batches"):
        monkeypatch.setattr(starrocks, name, forbidden)
    monkeypatch.setattr(databricks_client, "require_warehouse", lambda engine=None: None)
    monkeypatch.setattr(databricks_client, "table_exists", lambda *args, **kwargs: True)
    monkeypatch.setattr(
        databricks_client,
        "describe_table",
        lambda *args, **kwargs: [
            {"col_name": "id", "data_type": "bigint"},
            {"col_name": "created_at", "data_type": "timestamp"},
        ],
    )

    items = service.warehouse_latest(layer, "i1", "db", include_columns=False, db=db)
    assert len(items) == 1
    assert items[0]["exists"] is True
    assert items[0]["columns"] == []
    assert items[0]["evolved_version"] == 1

    detailed = service.warehouse_latest(layer, "i1", "db", "t1", mode="hi" if layer == "dwd" else None,
                                       include_columns=True, db=db)
    assert detailed[0]["exists"] is True
    assert [c["name"] for c in detailed[0]["columns"]] == ["id", "created_at"]
    assert detailed[0]["target_columns"] == TARGET

    response = router.get_warehouse_latest(
        layer=layer, instance="i1", schema="db", table="t1",
        mode="hi" if layer == "dwd" else None, include_columns=False, db=db,
    )
    assert response["count"] == 1 and response["items"][0]["exists"] is True


def test_warehouse_latest_lists_unbuilt_onboarded_tables_without_404(db, monkeypatch):
    from app.services import schema_query as service
    from app.services import starrocks
    from app.routers import schema as router
    from app.services import databricks_client

    onboard(db, modes=("hi",))
    for name in ("connect", "fetchall", "fetchall_many"):
        monkeypatch.setattr(starrocks, name, Mock(side_effect=AssertionError("no StarRocks")))
    monkeypatch.setattr(databricks_client, "require_warehouse", lambda engine=None: None)
    monkeypatch.setattr(databricks_client, "table_exists", lambda *args, **kwargs: False)

    ods = service.warehouse_latest("ods", "i1", "db", include_columns=False, db=db)
    dwd = service.warehouse_latest("dwd", "i1", "db", include_columns=False, db=db)
    assert len(ods) == 1 and ods[0]["exists"] is False and ods[0]["enabled"] is True
    assert len(dwd) == 1 and dwd[0]["exists"] is False and dwd[0]["table_mode"] == "hi"

    detail = router.get_warehouse_latest(
        layer="ods", instance="i1", schema="db", table="t1",
        mode=None, include_columns=True, db=db,
    )
    assert detail["items"][0]["exists"] is False
    assert detail["items"][0]["columns"] == []

@pytest.mark.parametrize("state", ["ready", "no_snapshot", "missing_table", "disabled"])
@pytest.mark.parametrize("include_columns", [False, True])
def test_mysql_metadata_reads_never_request_starrocks_for_empty_or_unready_state(db, monkeypatch, state, include_columns):
    from app.services import schema_query as query
    from app.services import starrocks

    table, _ = onboard(db, modes=("cur",))
    if state != "no_snapshot":
        meta.ingest_source_events(db, [source_event()])
        db.commit()
    if state == "disabled":
        table.enabled = 0
        db.commit()
    requests = []

    def forbidden(*args, **kwargs):
        requests.append((args, kwargs))
        raise AssertionError("source schema metadata must not request StarRocks or live source")

    monkeypatch.setattr(query, "_connect_source", forbidden)
    for name in ("connect", "fetchall", "fetchall_many", "iter_batches"):
        monkeypatch.setattr(starrocks, name, forbidden)
    selected = "absent" if state == "missing_table" else "t1"
    items = query.mysql_latest("i1", "db", selected, db=db, include_columns=include_columns, onboarded_only=True)
    count, history = query.mysql_history_page("i1", "db", selected, db=db)
    assert bool(items) == (state == "ready")
    assert count == len(history) == int(state not in {"no_snapshot", "missing_table"})
    if items:
        assert items[0]["metadata_store"] == "mysql"
        assert items[0]["version"] == 1
        if include_columns:
            assert items[0]["columns"] == COLS
    assert requests == []


def test_control_plane_query_error_does_not_trigger_starrocks_fallback(db, monkeypatch):
    from sqlalchemy.exc import OperationalError
    from app.services import schema_metadata_query as metadata_query, schema_query as query
    from app.services import starrocks

    onboard(db, modes=("cur",))
    error = OperationalError("SELECT cdc_schema_latest", {}, RuntimeError("control plane unavailable"))
    monkeypatch.setattr(metadata_query, "source_latest_rows", Mock(side_effect=error))
    single = Mock(side_effect=AssertionError("StarRocks fallback"))
    batch = Mock(side_effect=AssertionError("StarRocks fallback"))
    monkeypatch.setattr(starrocks, "fetchall", single)
    monkeypatch.setattr(starrocks, "fetchall_many", batch)
    with pytest.raises(OperationalError) as raised:
        query.mysql_latest("i1", "db", "t1", db=db)
    assert raised.value is error
    single.assert_not_called()
    batch.assert_not_called()



def test_comment_verification_failure_does_not_block_schema_publication_or_load(db):
    table, modes = onboard(db)
    meta.ingest_source_events(db, [source_event()])
    db.commit()
    config, latest = meta.binlog_candidates(db)[0]
    work = meta.capture_binlog_work(db, config, latest)
    targets = [dict(c, column_comment="not synchronized") for c in TARGET]
    meta.publish_binlog_success(db, work, targets, structure_verified=True, comments_verified=False, now=NOW)
    db.commit()
    assert table.evolved_version == latest.version and meta.binlog_load_ready(table, latest)
    history = db.scalar(select(CdcSchemaHistory))
    assert history.schema_evolved == 1 and history.schema_evolved_at == NOW
    assert history.comment_synced == 0 and history.comment_synced_at is None
    assert history.comment_sync_note == dict(status="not_synced", applied_version=latest.version)
    for mode in modes:
        mode_work = meta.capture_warehouse_work(mode, table)
        meta.publish_warehouse_success(db, mode_work, targets, structure_verified=True, comments_verified=False, now=NOW)
        db.commit()
        assert meta.warehouse_load_ready(mode, table, latest)
