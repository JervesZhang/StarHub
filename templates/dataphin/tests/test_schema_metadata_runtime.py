"""Offline portable consumer contract; live acceptance is separately opt-in."""
import importlib.util
import sys
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
from typing import get_type_hints
from unittest.mock import Mock
import pytest
import pymysql

BASE = Path(__file__).resolve().parents[1]

def load(name):
    spec = importlib.util.spec_from_file_location("metadata_test_" + name, BASE / name / (name + "_template.py"))
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module

EVOLVE = load("cdc_schema_evolve")
ODS = load("cdc_ods_load")
DWD = load("cdc_dwd_load")
RUNTIME = EVOLVE.schema_metadata_runtime
COLS = [dict(name="id", position=1, typeName="BIGINT", comment="key"),
        dict(name="ts", position=2, typeName="TIMESTAMP", comment="time")]
TARGETS = [dict(column_name="id", target_type="BIGINT", source_type="BIGINT", column_comment="key"),
           dict(column_name="ts", target_type="DATETIME", source_type="TIMESTAMP", column_comment="time")]
CFG = SimpleNamespace(instance_name="i1", src_schema="db", src_tables=["t1"])


def success(version=1):
    return dict(id=1, evolved_version=version, evolved_table_comment="", evolved_primary_keys=["id"],
                evolved_columns_json=deepcopy(COLS), target_columns_json=deepcopy(TARGETS))


def latest():
    return dict(version=1, columns_json=deepcopy(COLS), primary_keys=["id"], table_comment="",
                source_file="bin.1", source_pos=10)


def test_bundles_are_current_and_all_consumers_are_self_contained():
    spec = importlib.util.spec_from_file_location("metadata_bundle", BASE / "tools/bundle_schema_metadata.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.bundle(check=True)
    for name in module.TEMPLATES:
        runtime = load(name).schema_metadata_runtime
        assert runtime.valid_source_columns(COLS)
        assert get_type_hints(runtime._publication_values)["work"] is SimpleNamespace


@pytest.mark.parametrize("change", ["version", "columns", "target", "comment", "temporal"])
def test_readiness_rejects_incomplete_or_unaligned_success(change):
    row = success()
    if change == "version": row["evolved_version"] = 0
    if change == "columns": row["evolved_columns_json"] = []
    if change == "target": row["target_columns_json"] = None
    if change == "comment": row["evolved_table_comment"] = None
    if change == "temporal": row["target_columns_json"][1]["source_type"] = "DATETIME"
    assert not RUNTIME.ready(row, latest())


def test_mode_gate_independent_of_timestamp_and_requires_binlog_ready():
    binlog = success()
    mode = dict(success(), last_evolved_at=None)
    assert RUNTIME.mode_ready(mode, binlog, latest())
    mode["evolved_version"] = 0
    mode["last_evolved_at"] = "2999-01-01"
    assert not RUNTIME.mode_ready(mode, binlog, latest())
    mode["evolved_version"] = 1
    binlog["evolved_version"] = 0
    assert not RUNTIME.mode_ready(mode, binlog, latest())


def test_ods_and_dwd_consume_successful_target_columns_and_retained_source_types(monkeypatch):
    row = success()
    row["target_columns_json"].append(dict(column_name="deleted_ts", target_type="DATETIME",
                                          source_type="TIMESTAMP", column_comment="old"))
    for module in (ODS, DWD):
        monkeypatch.setattr(module.schema_metadata_runtime, "load_success", Mock(return_value=row))
        columns = module.load_success_columns(CFG, "t1")
        assert columns == ["id", "ts", "deleted_ts"]
    assert ODS.load_timestamp_columns(CFG, "t1", columns) == {"ts", "deleted_ts"}
    assert DWD.load_source_columns_batch(CFG, ["t1"])[0]["t1"][2]["typeName"] == "TIMESTAMP"


@pytest.mark.parametrize("problem", ["missing", "type", "unknown_retained", "narrow"])
def test_physical_verifier_rejects_partial_or_unsafe_targets(problem):
    sr = Mock()
    sr.list_column_types.return_value = [("id", "BIGINT"), ("ts", "DATETIME")]
    sr.list_column_comments.return_value = {"id": "key", "ts": "time"}
    sr.get_table_comment.return_value = ""
    old = deepcopy(TARGETS)
    if problem == "missing": sr.list_column_types.return_value.pop()
    if problem == "type": sr.list_column_types.return_value[0] = ("id", "INT")
    if problem == "unknown_retained": sr.list_column_types.return_value.append(("unknown", "DATETIME"))
    if problem == "narrow": old[0]["target_type"] = "LARGEINT"
    with pytest.raises(ValueError):
        RUNTIME.physical_targets(sr, "warehouse", "physical", COLS, old, EVOLVE.map_mysql_to_sr,
                                 EVOLVE._metadata_compatible, "")


def test_physical_targets_accepts_information_schema_largeint_alias():
    cols = [dict(name="id", position=1, typeName="BIGINT UNSIGNED", comment="key"),
            dict(name="ts", position=2, typeName="TIMESTAMP", comment="time")]
    sr = Mock()
    sr.list_column_types.return_value = [("id", "bigint(20) unsigned"), ("ts", "DATETIME")]
    sr.list_column_comments.return_value = {"id": "key", "ts": "time"}
    sr.get_table_comment.return_value = ""
    targets = RUNTIME.physical_targets(
        sr, "ods", "physical", cols, None, EVOLVE.map_mysql_to_sr, EVOLVE._metadata_compatible, "")
    assert targets[0]["target_type"] == "LARGEINT"


def test_physical_targets_keeps_legacy_tinyint_for_boolean_map():
    cols = [dict(name="flag", position=1, typeName="BIT", length=1, comment=""),
            dict(name="ts", position=2, typeName="TIMESTAMP", comment="time")]
    sr = Mock()
    sr.list_column_types.return_value = [("flag", "tinyint(4)"), ("ts", "DATETIME")]
    sr.list_column_comments.return_value = {"flag": "", "ts": "time"}
    sr.get_table_comment.return_value = ""
    targets = RUNTIME.physical_targets(
        sr, "ods", "physical", cols, None, EVOLVE.map_mysql_to_sr, EVOLVE._metadata_compatible, "")
    assert EVOLVE.map_mysql_to_sr(cols[0]) == "BOOLEAN"
    assert targets[0]["target_type"] == "TINYINT"


def test_comment_sync_applies_table_comment_only_and_skips_column_modify(caplog):
    sr = Mock()
    sr.get_table_comment.side_effect = ["old", ""]
    wait = Mock()
    result = RUNTIME.sync_comments(sr, CFG, "warehouse", "physical", [{"name": "id", "comment": "new"}], "", wait)
    assert sr.execute.call_count == wait.call_count == 1
    assert "MODIFY COLUMN" not in sr.execute.call_args.args[0]
    assert result == dict(verified=True, errors=[])
    assert not sr.list_column_comments.called
    sr.get_table_comment.side_effect = None
    sr.get_table_comment.return_value = "old"
    sr.execute.side_effect = RuntimeError("DDL failed")
    result = RUNTIME.sync_comments(sr, CFG, "warehouse", "physical", [{"name": "id", "comment": ""}], "", wait)
    assert not result["verified"] and any("DDL failed" in error for error in result["errors"])
    assert "comment sync skip" in caplog.text


@pytest.mark.parametrize("code,calls", [(1213, 3), (1205, 3), (2006, 1)])
def test_portable_transactions_retry_only_lock_errors(monkeypatch, code, calls):
    conn = Mock()
    conn.cursor.return_value.__enter__ = Mock(return_value=Mock())
    conn.cursor.return_value.__exit__ = Mock(return_value=False)
    connect = Mock(return_value=conn)
    monkeypatch.setattr(RUNTIME, "connect", connect)
    monkeypatch.setattr(RUNTIME.time, "sleep", Mock())
    operation = Mock(side_effect=pymysql.OperationalError(code, "error"))
    with pytest.raises(pymysql.OperationalError):
        RUNTIME.transaction(CFG, operation)
    assert connect.call_count == conn.rollback.call_count == conn.close.call_count == calls


@pytest.mark.parametrize("mode", ["cur", "chain", "hi", "di", "hf", "df"])
def test_modes_retry_even_without_new_binlog_and_two_targets_required(monkeypatch, mode):
    dwd = EVOLVE.DwdTableConfig("t1", mode, "warehouse", ["id"], [], 720)
    binlog_work = dict(config=success(), upstream=latest(), history_ids=[], mode=None, table="t1")
    mode_work = dict(config=dict(success(0), business_db="warehouse", pk_columns=["id"]),
                     upstream=latest(), history_ids=[], mode=mode, table="t1", upstream_targets=TARGETS)
    capture = Mock(side_effect=lambda cfg, table, mode=None: mode_work if mode else binlog_work)
    monkeypatch.setattr(RUNTIME, "capture", capture)
    monkeypatch.setattr(EVOLVE, "load_dwd_table_configs", Mock(return_value=[dwd]))
    sync = Mock()
    monkeypatch.setattr(EVOLVE, "_sync_one_dwd_target", sync)
    monkeypatch.setattr(EVOLVE, "_wait_schema_change_before_reconcile", Mock())
    monkeypatch.setattr(RUNTIME, "sync_comments", Mock(return_value=dict(verified=True, errors=[])))
    monkeypatch.setattr(RUNTIME, "physical_targets", Mock(return_value=TARGETS))
    publish = Mock()
    monkeypatch.setattr(RUNTIME, "publish", publish)
    sr = Mock()
    sr.tables_exist.return_value = []
    assert EVOLVE.evolve_mysql_metadata(CFG, sr) == []
    assert sync.call_count == 2 and publish.call_count == 1
    assert [c.args[2].business_db for c in sync.call_args_list] == ["warehouse", "warehouse_dev"]
    publish.reset_mock()
    sync.side_effect = [None, RuntimeError("development DDL failed")]
    failures = EVOLVE.evolve_mysql_metadata(CFG, sr)
    assert failures and not publish.called


def test_retired_and_incomparable_events_are_not_audited():
    hist = dict(latest(), ddl_type="ALTER", ddl_sql=None)
    assert RUNTIME.relation(hist, latest()) == "applied_latest"
    hist["source_file"] = "other.1"
    assert RUNTIME.relation(hist, latest()) is None
    hist["source_file"] = "bin.1"
    hist["ddl_type"] = "DROP"
    assert RUNTIME.relation(hist, latest()) is None


@pytest.mark.parametrize("mode",["cur","chain","hi","di","hf","df"])
def test_mode_physical_snapshot_excludes_technical_not_business_columns(mode):
    sr = Mock()
    technical = {"cur":[],"chain":["eff_start_ts","eff_end_ts","is_current"],
                 "hi":["dh"],"hf":["dh"],"di":["ds"],"df":["ds"]}[mode]
    sr.list_column_types.return_value = [(c["column_name"],c["target_type"]) for c in TARGETS] + [(c,"DATETIME") for c in technical]
    sr.list_column_comments.return_value = {c["column_name"]:c["column_comment"] for c in TARGETS}
    sr.get_table_comment.return_value = ""
    assert RUNTIME.physical_targets(sr,"warehouse","physical",COLS,TARGETS,EVOLVE.map_mysql_to_sr,
        EVOLVE._metadata_compatible,"",exclude_columns=EVOLVE.DWD_TECH_COLUMNS) == TARGETS


@pytest.mark.parametrize("problem", ["table_ddl", "table_read", "wait", "table_drift"])
def test_comment_sync_failure_is_audited_and_does_not_raise(problem, caplog):
    sr = Mock()
    sr.get_table_comment.return_value = ""
    sr.list_column_comments.return_value = {"id": "key", "ts": "time"}
    wait = Mock()
    if problem == "table_ddl":
        sr.get_table_comment.return_value = "old"
        sr.execute.side_effect = RuntimeError("table comment denied")
    elif problem == "table_read":
        sr.get_table_comment.side_effect = RuntimeError("table comment unavailable")
    elif problem == "wait":
        sr.get_table_comment.return_value = "old"
        wait.side_effect = RuntimeError("comment wait timeout")
    else:
        sr.get_table_comment.side_effect = ["", "drift"]
    outcome = RUNTIME.sync_comments(sr, CFG, "warehouse", "physical", COLS, "wanted", wait)
    assert outcome["verified"] is False and outcome["errors"]
    assert "comment sync skip" in caplog.text
    assert not any("MODIFY COLUMN" in str(c) for c in sr.execute.call_args_list)
    sr.list_column_types.return_value = [(c["column_name"], c["target_type"]) for c in TARGETS]
    targets = RUNTIME.physical_targets(sr, "warehouse", "physical", COLS, TARGETS,
                                      EVOLVE.map_mysql_to_sr, EVOLVE._metadata_compatible, "")
    assert RUNTIME.valid_target_columns(targets)
    assert RUNTIME.same_structure(targets, TARGETS)
    row = dict(success(), target_columns_json=targets)
    assert RUNTIME.ready(row, latest())


@pytest.mark.parametrize("comment_result", [None, dict(verified=False, errors=["comment denied"]),
                                           dict(verified=True, errors=[])])
def test_publication_audits_comments_separately_from_schema_success(monkeypatch, comment_result):
    previous = dict(success(0), target_columns_json=None)
    work = dict(config=previous, upstream=latest(), table="t1", mode=None,
                history_ids=[42], upstream_targets=[])
    history = dict(latest(), id=42, instance_name="i1", database_name="db", table_name="t1",
                   ddl_type="ALTER", ddl_sql=None, schema_evolved=0, comment_synced=0,
                   comment_sync_note={"status": "not_synced"})
    cur = Mock()
    cur.fetchone.return_value = history
    monkeypatch.setattr(RUNTIME, "transaction", lambda cfg, operation: operation(cur))
    monkeypatch.setattr(RUNTIME, "read_source", lambda *a, **kw: (previous, latest()))
    RUNTIME.publish(CFG, work, TARGETS, comment_result=comment_result)
    updates = [call.args for call in cur.execute.call_args_list if call.args[0].startswith("UPDATE")]
    assert any("SET evolved_version" in sql for sql, _ in updates)
    assert any("SET schema_evolved=1" in sql for sql, _ in updates)
    comment_updates = [args for args in updates if "SET comment_synced" in args[0]]
    if comment_result is None:
        assert not comment_updates  # Aligned-version/history-only path keeps the recorded outcome.
    else:
        import json
        assert len(comment_updates) == 1
        parameters = comment_updates[0][1]
        assert parameters[:2] == (int(comment_result["verified"]),) * 2
        note = json.loads(parameters[2])
        assert note == dict(status="applied_latest" if comment_result["verified"] else "not_synced",
                            applied_version=1, errors=comment_result["errors"])


@pytest.mark.parametrize("layer", ["ods", "dwd"])
def test_original_comment_helpers_skip_column_modify_and_only_touch_table_comment(layer, caplog):
    sr = Mock()
    sr.get_table_comment.return_value = "old"
    sr.list_column_comments.side_effect = RuntimeError("comment read denied")
    cfg = SimpleNamespace(sr_db="ingestion_cdc", instance_name="i1", src_schema="db")
    if layer == "ods":
        EVOLVE.apply_comments(sr, cfg, "t1", COLS, "wanted")
    else:
        EVOLVE.apply_dwd_comments(sr, "warehouse", "physical", "warehouse.physical",
                                 {"id": "key"}, "wanted")
    assert not sr.list_column_comments.called
    assert sr.execute.call_count == 1
    assert "MODIFY COLUMN" not in sr.execute.call_args.args[0]
    assert "COMMENT =" in sr.execute.call_args.args[0]
    sr.execute.side_effect = RuntimeError("table comment denied")
    if layer == "ods":
        EVOLVE.apply_comments(sr, cfg, "t1", COLS, "wanted")
    else:
        EVOLVE.apply_dwd_comments(sr, "warehouse", "physical", "warehouse.physical",
                                 {"id": "key"}, "wanted")
    assert "table comment skip" in caplog.text
