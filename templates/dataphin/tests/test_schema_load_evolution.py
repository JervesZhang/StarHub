"""Load-side evolution gates, independent failures, and unchanged scheduled DAG."""
import ast
import importlib.util
import sys
from copy import deepcopy
from pathlib import Path
from unittest.mock import Mock

import pytest

BASE = Path(__file__).resolve().parents[1]


def load(name):
    spec = importlib.util.spec_from_file_location("load_append_" + name, BASE / name / (name + "_template.py"))
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


ODS = load("cdc_ods_load")
DWD = load("cdc_dwd_load")
EVOLVE = load("cdc_schema_evolve")
COLS = [dict(name="id", typeName="BIGINT", position=1, comment="key")]
TARGETS = [dict(column_name="id", target_type="BIGINT", source_type="BIGINT", column_comment="key")]


def snapshot(version=1):
    return dict(id=1, evolved_version=version, evolved_columns_json=deepcopy(COLS),
                evolved_primary_keys=["id"], evolved_table_comment="", target_columns_json=deepcopy(TARGETS))


def latest():
    return dict(version=1, columns_json=deepcopy(COLS), primary_keys=["id"], table_comment="")


def mode_config(mode="hi", table="t1"):
    return DWD.DwdTableConfig(table, mode, "warehouse", ["id"], [], partition_live_number=720)


def config(layer):
    args = dict(instance_name="i1", src_schema="src", bizdate="20261215", bizhour="09", sr_host="sr",
                mysql_host="mysql", mysql_user="test", readiness_poll_interval_sec=1, readiness_wait_timeout_sec=2)
    if layer == "ods":
        args.update(src_tables=["t1"], oss_ak="ak", oss_sk="sk")
        return ODS.EnvConfig(**args)
    return DWD.EnvConfig(**args)


def physical_mocks(monkeypatch, module, mode=None, version=0):
    physical, runtime = module.schema_load_evolution, module.schema_metadata_runtime
    previous = snapshot(version)
    if version == 0:
        previous["target_columns_json"] = []
    if mode is not None:
        previous.update(business_db="warehouse", pk_columns=["id"], partition_live_number=720)
    work = dict(config=previous, upstream=latest(), table="t1", mode=mode,
                history_ids=[], history_notes=[], upstream_targets=deepcopy(TARGETS))
    sr = Mock()
    sr.tables_exist.return_value = set()
    monkeypatch.setattr(physical, "StarRocksClient", Mock(return_value=sr))
    monkeypatch.setattr(runtime, "capture", Mock(return_value=work))
    monkeypatch.setattr(runtime, "publish", Mock())
    monkeypatch.setattr(runtime, "record_failure", Mock())
    monkeypatch.setattr(runtime, "recover_retained_types", Mock(return_value={}))
    monkeypatch.setattr(runtime, "sync_comments", Mock(return_value=dict(verified=True, errors=[])))
    monkeypatch.setattr(runtime, "physical_targets", Mock(return_value=deepcopy(TARGETS)))
    monkeypatch.setattr(physical, "_wait_schema_change_before_reconcile", Mock())
    if module is ODS:
        monkeypatch.setattr(physical, "create_ods_table", Mock())
        monkeypatch.setattr(physical, "apply_alter_ods", Mock(return_value={}))
    else:
        monkeypatch.setattr(physical, "_sync_one_dwd_target", Mock())
    return physical, runtime, sr, work


@pytest.mark.parametrize("layer", ["ods", "dwd"])
def test_physical_helpers_are_exactly_the_scheduled_latest_implementation(layer):
    original = (BASE / "cdc_schema_evolve/cdc_schema_evolve_template.py").read_text(encoding="utf-8")
    tree = ast.parse(original)
    nodes = {n.name: n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.ClassDef))}
    spec = importlib.util.spec_from_file_location("load_append_bundle", BASE / "tools/bundle_schema_metadata.py")
    bundle = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(bundle)
    bundled = ast.parse(bundle.load_evolution_source(layer))
    count = 0
    for node in bundled.body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.name in nodes:
            assert ast.dump(node, include_attributes=False) == ast.dump(nodes[node.name], include_attributes=False)
            count += 1
    assert count >= 20
    bundle.bundle(check=True)
    assert not hasattr(EVOLVE, "schema_load_evolution")
    assert "failures = evolve_mysql_metadata(cfg, sr)" in original
    assert "return 2 if failures else 0" in original


@pytest.mark.parametrize("module", [ODS, DWD])
def test_both_published_loaders_are_self_contained(module):
    runtime = module.schema_load_evolution
    assert runtime.schema_metadata_runtime is module.schema_metadata_runtime
    assert runtime.StarRocksClient.tables_exist
    if module is ODS:
        assert runtime.map_mysql_to_sr(COLS[0]) == "BIGINT"
        assert not hasattr(runtime, "DwdTableConfig")
    else:
        # Decorated helpers retain their dataclass identity after bundling.
        assert runtime.DwdTableConfig("t1", "hi", "warehouse", ["id"], [], 720).partition_live_number == 720


@pytest.mark.parametrize("layer,module,owned,forbidden", [
    ("ods", ODS, {"evolve_binlog", "create_ods_table", "apply_alter_ods"},
     {"evolve_warehouse", "binlog_ready", "DwdTableConfig", "dwd_target_dbs",
      "create_dwd_table", "apply_alter_dwd", "apply_dwd_comments",
      "_sync_one_dwd_target", "load_dwd_table_configs"}),
    ("dwd", DWD, {"evolve_warehouse", "binlog_ready", "create_dwd_table", "apply_alter_dwd"},
     {"evolve_binlog", "create_ods_table", "apply_alter_ods", "apply_comments",
      "_alter_ods_and_wait", "load_ods_business_column_types", "map_mysql_to_sr"}),
])
def test_published_physical_runtime_contains_only_its_own_layer(layer, module, owned, forbidden):
    spec = importlib.util.spec_from_file_location("layer_bundle", BASE / "tools/bundle_schema_metadata.py")
    bundle = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(bundle)
    tree = ast.parse(bundle.load_evolution_source(layer))
    definitions = {node.name for node in tree.body if isinstance(node, (ast.FunctionDef, ast.ClassDef))}
    assert owned <= definitions
    assert not definitions & forbidden
    assert all(hasattr(module.schema_load_evolution, name) for name in owned)
    assert all(not hasattr(module.schema_load_evolution, name) for name in forbidden)


@pytest.mark.parametrize("layer", [None, "", "all", "ODS"])
def test_bundler_rejects_unspecified_or_combined_load_layer(layer):
    spec = importlib.util.spec_from_file_location("invalid_layer_bundle", BASE / "tools/bundle_schema_metadata.py")
    bundle = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(bundle)
    with pytest.raises(ValueError, match="unknown load evolution layer"):
        bundle.load_evolution_source(layer)


@pytest.mark.parametrize("ready", [False, True])
def test_dwd_binlog_readiness_is_a_metadata_only_probe(monkeypatch, ready):
    cfg = config("dwd")
    physical, runtime = DWD.schema_load_evolution, DWD.schema_metadata_runtime
    row, current, cursor = snapshot(), latest(), object()
    monkeypatch.setattr(runtime, "transaction", Mock(side_effect=lambda cfg, op: op(cursor)))
    monkeypatch.setattr(runtime, "read_source", Mock(return_value=(row, current)))
    monkeypatch.setattr(runtime, "ready", Mock(return_value=ready))
    monkeypatch.setattr(physical, "StarRocksClient", Mock())
    monkeypatch.setattr(physical, "evolve_warehouse", Mock())
    assert physical.binlog_ready(cfg, "t1") is ready
    runtime.transaction.assert_called_once()
    runtime.read_source.assert_called_once_with(cursor, cfg, "t1")
    runtime.ready.assert_called_once_with(row, current)
    physical.StarRocksClient.assert_not_called()
    physical.evolve_warehouse.assert_not_called()


def test_ods_physical_evolution_verifies_then_publishes(monkeypatch):
    p, r, sr, work = physical_mocks(monkeypatch, ODS)
    events = []
    p.create_ods_table.side_effect = lambda *args: events.append("create")
    r.sync_comments.side_effect = lambda *args: events.append("comments") or dict(verified=True, errors=[])
    r.physical_targets.side_effect = lambda *args, **kw: events.append("verify") or TARGETS
    r.publish.side_effect = lambda *args, **kwargs: events.append("publish")
    assert ODS.ensure_ods_schema(config("ods"), "t1") is True
    assert events == ["create", "comments", "verify", "publish"]
    r.capture.assert_called_once_with(config("ods"), "t1")
    r.publish.assert_called_once_with(config("ods"), work, TARGETS, comment_result=dict(verified=True, errors=[]))
    assert not hasattr(p, "_sync_one_dwd_target")
    p.create_ods_table.assert_called_once_with(sr, config("ods"), "t1", COLS, "")
    assert work["mode"] is None
    assert r.physical_targets.call_args.args[1:3] == (config("ods").sr_db, p.ods_table_name(config("ods"), "t1"))
    sr.close.assert_called_once()


@pytest.mark.parametrize("mode", sorted(DWD.DWD_MODES))
def test_dwd_each_mode_evolves_both_targets_before_publish(monkeypatch, mode):
    p, r, sr, work = physical_mocks(monkeypatch, DWD, mode=mode)
    cfg = config("dwd")
    DWD.ensure_dwd_schema(cfg, mode_config(mode))
    assert [call.args[2].business_db for call in p._sync_one_dwd_target.call_args_list] == ["warehouse", "warehouse_dev"]
    assert r.physical_targets.call_count == r.sync_comments.call_count == 2
    assert [call.args[1] for call in r.physical_targets.call_args_list] == ["warehouse", "warehouse_dev"]
    assert all(call.args[2] == p.dwd_table_name(cfg, "t1", mode) for call in r.physical_targets.call_args_list)
    assert work["mode"] == mode
    r.publish.assert_called_once_with(cfg, work, TARGETS, comment_result=dict(verified=True, errors=[]))
    assert not hasattr(p, "create_ods_table") and not hasattr(p, "apply_alter_ods")
    assert p._sync_one_dwd_target.call_args.args[2].partition_live_number == (720 if mode not in {"cur", "chain"} else None)
    sr.close.assert_called_once()


def test_dwd_business_db_already_dev_publishes_single_catalog(monkeypatch):
    p, r, sr, work = physical_mocks(monkeypatch, DWD, mode="di")
    work["config"]["business_db"] = "ingestion_cdc_dev"
    cfg = config("dwd")
    dwd = DWD.DwdTableConfig("t1", "di", "ingestion_cdc_dev", ["id"], [], partition_live_number=90)
    DWD.ensure_dwd_schema(cfg, dwd)
    assert [call.args[2].business_db for call in p._sync_one_dwd_target.call_args_list] == ["ingestion_cdc_dev"]
    assert r.physical_targets.call_count == 1
    r.publish.assert_called_once_with(cfg, work, TARGETS, comment_result=dict(verified=True, errors=[]))


def test_ods_type_warnings_keep_physical_and_still_publish(monkeypatch):
    p, r, sr, work = physical_mocks(monkeypatch, ODS)
    sr.tables_exist.return_value = {p.ods_table_name(config("ods"), "t1")}
    p.apply_alter_ods.return_value = {
        "errors": [],
        "type_warnings": ["type_incompatible:flag:TINYINT->BOOLEAN"],
    }
    ODS.ensure_ods_schema(config("ods"), "t1")
    r.publish.assert_called_once()
    p.create_ods_table.assert_not_called()


@pytest.mark.parametrize("problem", ["unsafe", "wait", "verify", "publish", "lost_target", "retry_job"])
def test_ods_evolution_failure_does_not_load_or_publish_success(monkeypatch, problem):
    p, r, sr, work = physical_mocks(monkeypatch, ODS, version=0 if problem != "lost_target" else 1)
    work["upstream"]["version"] = 2
    if problem == "unsafe":
        sr.tables_exist.return_value = {p.ods_table_name(config("ods"), "t1")}
        p.apply_alter_ods.return_value = {"errors": ["ods_widen_id:failed"]}
    elif problem in {"verify", "publish"}:
        getattr(r, {"verify": "physical_targets", "publish": "publish"}[problem]).side_effect = ValueError(problem)
    elif problem == "wait":
        p._wait_schema_change_before_reconcile.side_effect = ValueError(problem)
    elif problem == "retry_job":
        work["history_notes"] = [{"schema_change_job": {"db": "ingestion_cdc", "table": p.ods_table_name(config("ods"), "t1"), "job_id": "101"}}]
        p._wait_schema_change_before_reconcile.side_effect = ValueError("original job missing")
    bind = Mock()
    operation = Mock()
    monkeypatch.setattr(r, "bind_load", bind)
    monkeypatch.setattr(ODS, "_load_one_table_impl", operation)
    result = ODS.load_one_table(config("ods"), "t1")
    assert result.status == "failed"
    assert not bind.called and not operation.called
    if problem != "publish":
        assert not r.publish.called
    r.record_failure.assert_called_once()
    if problem in {"lost_target", "retry_job"}:
        assert not p.create_ods_table.called


@pytest.mark.parametrize("mode", sorted(DWD.DWD_MODES))
@pytest.mark.parametrize("problem", ["dev_failure", "different_targets", "missing_retained", "identity"])
def test_dwd_unsafe_or_partial_mode_cannot_publish_or_load(monkeypatch, mode, problem):
    p, r, sr, work = physical_mocks(monkeypatch, DWD, mode=mode)
    if problem == "dev_failure":
        p._sync_one_dwd_target.side_effect = [None, ValueError("dev failed")]
    elif problem == "different_targets":
        other = deepcopy(TARGETS)
        other[0]["target_type"] = "LARGEINT"
        r.physical_targets.side_effect = [TARGETS, other]
    elif problem == "missing_retained":
        work["config"]["evolved_version"] = 1
        work["upstream"]["version"] = 2
    else:
        work["config"]["business_db"] = "changed"
    bind, operation = Mock(), Mock()
    monkeypatch.setattr(r, "bind_load", bind)
    monkeypatch.setattr(DWD, "_load_one_impl", operation)
    result = DWD.load_one(config("dwd"), mode_config(mode))
    assert result.status == "failed"
    assert not bind.called and not operation.called and not r.publish.called
    if problem == "missing_retained":
        assert not p._sync_one_dwd_target.called


@pytest.mark.parametrize("layer", ["ods", "dwd"])
def test_aligned_version_is_idempotent_and_does_not_submit_ddl(monkeypatch, layer):
    module = ODS if layer == "ods" else DWD
    p, r, sr, work = physical_mocks(monkeypatch, module, mode=None if layer == "ods" else "hi", version=1)
    monkeypatch.setattr(r, "load_success", Mock(return_value=work["config"]))
    if layer == "ods":
        assert ODS.ensure_ods_schema(config(layer), "t1") is False
    else:
        DWD.ensure_dwd_schema(config(layer), mode_config())
    assert not p.StarRocksClient.called and not r.publish.called


def test_ods_hour_schema_ddl_prefers_desc_files_schema_project(monkeypatch):
    cfg = config("ods")
    objects = [ODS.ParquetObject(uri="s3://b/a.parquet", size=10, key="a.parquet")]
    project = Mock(return_value=7)
    monkeypatch.setattr(ODS, "prefer_files_schema_project", Mock(return_value=True))
    monkeypatch.setattr(ODS, "execute_ods_files_project_by_schema", project)
    flat = Mock(side_effect=AssertionError("flat insert must be skipped"))
    monkeypatch.setattr(ODS, "build_insert_files_sql", flat)
    affected = ODS.execute_ods_files_insert(
        Mock(), cfg, "t1", objects, ["id"], {"id": "BIGINT"}, set(),
        overwrite=False, prefer_schema_project=True,
    )
    assert affected == 7
    project.assert_called_once()
    flat.assert_not_called()


def test_ods_force_files_schema_project_from_evolve_skips_flat_path(monkeypatch):
    cfg = config("ods")
    cfg.force_files_schema_project = True
    objects = [ODS.ParquetObject(uri="s3://b/a.parquet", size=10, key="a.parquet")]
    project = Mock(return_value=3)
    monkeypatch.setattr(ODS, "prefer_files_schema_project", Mock(return_value=False))
    monkeypatch.setattr(ODS, "execute_ods_files_project_by_schema", project)
    monkeypatch.setattr(ODS, "resolve_hour_partition_name", Mock(return_value=None))
    clear_mode, affected = ODS.clear_and_load(
        Mock(), cfg, "t1", objects, ["id"], {"id": "BIGINT"}, set(),
        prefer_schema_project=True,
    )
    assert clear_mode in {"insert", "skip"} and affected == 3
    project.assert_called_once()


def test_aligned_incomplete_binlog_success_re_evolves(monkeypatch):
    p, r, sr, work = physical_mocks(monkeypatch, ODS, version=1)
    monkeypatch.setattr(r, "ready", Mock(return_value=False))
    physical = ODS.ods_table_name(config("ods"), "t1")
    sr.tables_exist.return_value = {physical}
    ODS.ensure_ods_schema(config("ods"), "t1")
    assert p.apply_alter_ods.called and r.publish.called


@pytest.mark.parametrize("entry", ["ods", "dwd", "backfill"])
def test_direct_load_evolves_before_binding_loading_and_fresh_check(monkeypatch, entry):
    module = ODS if entry == "ods" else DWD
    r = module.schema_metadata_runtime
    cfg = config("ods" if entry == "ods" else "dwd")
    events = []
    success = snapshot()
    success.update(business_db="warehouse", pk_columns=["id"])
    monkeypatch.setattr(module, "ensure_ods_schema" if entry == "ods" else "ensure_dwd_schema", Mock(side_effect=lambda *a: events.append("evolve")))
    monkeypatch.setattr(r, "bind_load", Mock(side_effect=lambda *a: events.append("bind") or (cfg, success)))
    def operation(*args):
        events.append("load")
        return module.TableLoadResult(table="t1", status="ok", **({} if entry == "ods" else {"table_mode": "hi"}))
    impl = {"ods": "_load_one_table_impl", "dwd": "_load_one_impl", "backfill": "_backfill_yesterday_r_impl"}[entry]
    monkeypatch.setattr(module, impl, operation)
    monkeypatch.setattr(r, "load_still_current", Mock(side_effect=lambda *a: events.append("fresh") or True))
    result = ODS.load_one_table(cfg, "t1") if entry == "ods" else (DWD.load_one(cfg, mode_config()) if entry == "dwd" else DWD.backfill_yesterday_r(cfg, mode_config()))
    assert events == ["evolve", "bind", "load", "fresh"]
    assert result._schema_metadata_success == success


def test_ods_empty_hour_still_evolves_before_file_listing(monkeypatch):
    cfg, events = config("ods"), []
    monkeypatch.setattr(ODS, "ensure_ods_schema", Mock(side_effect=lambda *a: events.append("evolve")))
    monkeypatch.setattr(ODS.schema_metadata_runtime, "bind_load", Mock(return_value=(cfg, snapshot())))
    monkeypatch.setattr(ODS.schema_metadata_runtime, "load_success", Mock(return_value=snapshot()))
    monkeypatch.setattr(ODS.schema_metadata_runtime, "load_still_current", Mock(return_value=True))
    monkeypatch.setattr(ODS, "list_hour_parquet_objects", Mock(side_effect=lambda *a: events.append("files") or []))
    monkeypatch.setattr(ODS, "StarRocksClient", Mock())
    monkeypatch.setattr(ODS, "resolve_hour_partition_name", Mock(return_value=None))
    result = ODS.load_one_table(cfg, "t1")
    assert result.status == "skipped" and result.rows_hint == 0
    assert events == ["evolve", "files"]


@pytest.mark.parametrize("max_workers", [1, 4])
def test_ods_run_per_table_evolve_then_load_isolates_failure(monkeypatch, max_workers):
    cfg, events = config("ods"), []
    cfg.src_tables = ["bad", "good"]
    cfg.max_workers = max_workers
    def evolve(cfg, table):
        events.append("evolve:" + table)
        if table == "bad":
            raise ValueError("unsafe")
    def run(scoped):
        assert scoped.src_tables == ["good"]
        events.append("load:" + scoped.src_tables[0])
        assert events.index("evolve:good") < events.index("load:good")
        return [ODS.TableLoadResult("good", "skipped", clear_mode="already")]
    monkeypatch.setattr(ODS, "ensure_ods_schema", evolve)
    monkeypatch.setattr(ODS, "_run_prepared", run)
    monkeypatch.setattr(ODS, "persist_load_records", Mock())
    assert [r.status for r in ODS.run(cfg)] == ["failed", "skipped"]
    assert set(events) >= {"evolve:bad", "evolve:good", "load:good"}
    assert not cfg.continue_on_table_error and cfg.src_tables == ["bad", "good"]


@pytest.mark.parametrize("max_workers", [1, 4])
def test_dwd_waits_per_source_without_blocking_other_modes_or_evolving_binlog(monkeypatch, max_workers):
    cfg, events = config("dwd"), []
    cfg.max_workers = max_workers
    modes = [mode_config("hi", "waiting"), mode_config("cur", "good"), mode_config("chain", "bad")]
    counts = {}
    def ready(cfg, table):
        counts[table] = counts.get(table, 0) + 1
        return table != "waiting" or counts[table] > 1
    def evolve(cfg, dwd):
        events.append("evolve:" + dwd.src_table)
        if dwd.src_table == "bad":
            raise ValueError("dev failed")
    def run(cfg, prepared):
        assert len(prepared) == 1
        events.append("load:" + prepared[0].src_table)
        assert events.index("evolve:" + prepared[0].src_table) < events.index(
            "load:" + prepared[0].src_table
        )
        return [DWD.TableLoadResult(d.src_table, d.table_mode, "ok") for d in prepared]
    monkeypatch.setattr(DWD, "binlog_schema_ready", ready)
    monkeypatch.setattr(DWD, "ensure_dwd_schema", evolve)
    monkeypatch.setattr(DWD, "_run_prepared", run)
    monkeypatch.setattr(DWD, "persist_load_records", Mock())
    monkeypatch.setattr(DWD.time, "sleep", Mock(side_effect=lambda *a: events.append("sleep")))
    result = DWD.run(cfg, modes)
    assert [r.status for r in result] == ["ok", "ok", "failed"]
    assert events.index("load:good") < events.index("sleep") < events.index("evolve:waiting")
    assert events.index("evolve:good") < events.index("load:good")


def test_dwd_upstream_timeout_never_evolves_or_loads_that_source(monkeypatch):
    cfg = config("dwd")
    monkeypatch.setattr(DWD, "binlog_schema_ready", Mock(return_value=False))
    evolve, load_op, persist = Mock(), Mock(), Mock()
    monkeypatch.setattr(DWD, "ensure_dwd_schema", evolve)
    monkeypatch.setattr(DWD, "_run_prepared", load_op)
    monkeypatch.setattr(DWD, "persist_load_records", persist)
    monkeypatch.setattr(DWD.time, "sleep", Mock())
    result = DWD.run(cfg, [mode_config()])
    assert result[0].status == "failed" and "binlog schema not aligned" in result[0].message
    assert not evolve.called and not load_op.called
    assert persist.call_args.args[1][0].status == "failed"


@pytest.mark.parametrize("mode", ["di", "df"])
def test_intraday_skip_binds_success_after_evolution_before_ledger(monkeypatch, mode):
    cfg = config("dwd")
    dwd = mode_config(mode)
    row = dict(snapshot(), business_db="warehouse", pk_columns=["id"])
    events = []
    monkeypatch.setattr(DWD, "binlog_schema_ready", Mock(return_value=True))
    monkeypatch.setattr(DWD, "ensure_dwd_schema", Mock(side_effect=lambda *a: events.append("evolve")))
    monkeypatch.setattr(DWD, "query_prior_dwd_loads", Mock(return_value={}))
    monkeypatch.setattr(DWD, "is_access_hour", Mock(return_value=False))
    monkeypatch.setattr(DWD.schema_metadata_runtime, "bind_load", Mock(side_effect=lambda *a: events.append("bind") or (cfg, row)))
    def persist(cfg, results, configs):
        if results:
            events.append("ledger")
            assert results[0]._schema_metadata_success == row
    monkeypatch.setattr(DWD, "persist_load_records", persist)
    result = DWD.run(cfg, [dwd])
    assert result[0].status == "skipped"
    assert events == ["evolve", "bind", "ledger"]


@pytest.mark.parametrize("layer", ["ods", "dwd"])
@pytest.mark.parametrize("race", [False, True, "exception"])
def test_prior_ledger_never_bypasses_fresh_schema_gate(monkeypatch, layer, race):
    module = ODS if layer == "ods" else DWD
    cfg, row = config(layer), dict(snapshot(), business_db="warehouse", pk_columns=["id"])
    monkeypatch.setattr(module.schema_metadata_runtime, "bind_load", Mock(return_value=(cfg, row)))
    fresh = Mock(side_effect=ValueError("changed")) if race == "exception" else Mock(return_value=not race)
    monkeypatch.setattr(module.schema_metadata_runtime, "load_still_current", fresh)
    key = "t1" if layer == "ods" else ("t1", "hi")
    record = module.TableLoadResult(table="t1", status="skipped", **({} if layer == "ods" else {"table_mode": "hi"}))
    monkeypatch.setattr(module, "_query_prior_" + layer + "_loads_impl", Mock(return_value={key: record}))
    found = module.query_prior_ods_loads(cfg, ["t1"]) if layer == "ods" else module.query_prior_dwd_loads(cfg, [mode_config()])
    assert bool(found) == (race is False)


@pytest.mark.parametrize("layer", ["ods", "dwd"])
@pytest.mark.parametrize("field,value", [("replication_num", 0), ("schema_change_wait_timeout_sec", 0),
                                         ("schema_change_warn_after_sec", -1), ("schema_change_warn_after_sec", 7200)])
def test_load_evolution_parameters_fail_closed(monkeypatch, layer, field, value):
    cfg = config(layer)
    setattr(cfg, field, value)
    with pytest.raises(ValueError):
        cfg.validate()

@pytest.mark.parametrize("mode", sorted(DWD.DWD_MODES))
def test_dwd_empty_window_keep_path_runs_only_after_mode_evolution(monkeypatch, mode):
    cfg, dwd, events = config("dwd"), mode_config(mode), []
    row = dict(snapshot(), business_db="warehouse", pk_columns=["id"])
    monkeypatch.setattr(DWD, "ensure_dwd_schema", Mock(side_effect=lambda *a: events.append("evolve")))
    monkeypatch.setattr(DWD.schema_metadata_runtime, "bind_load", Mock(return_value=(cfg, row)))
    monkeypatch.setattr(DWD.schema_metadata_runtime, "load_still_current", Mock(return_value=True))
    monkeypatch.setattr(DWD, "StarRocksClient", Mock())
    monkeypatch.setattr(DWD, "load_success_columns", Mock(return_value=["id"]))
    monkeypatch.setattr(DWD, "clear_rebuild_table", Mock())
    monkeypatch.setattr(DWD, "ods_window_has_rows", Mock(side_effect=lambda *a: events.append("rows") or False))
    monkeypatch.setattr(DWD, "prev_snapshot_has_rows", Mock(return_value=False))
    result = DWD.load_one(cfg, dwd)
    assert result.status == "skipped" and result.rows_hint == 0
    assert events == ["evolve", "rows"]
    assert result._schema_metadata_success == row


@pytest.mark.parametrize("layer", ["ods", "dwd"])
def test_actual_run_evolves_before_already_ledger_shortcut(monkeypatch, layer):
    module, cfg, events = (ODS if layer == "ods" else DWD), config(layer), []
    row = dict(snapshot(), business_db="warehouse", pk_columns=["id"])
    key = "t1" if layer == "ods" else ("t1", "hi")
    record = module.TableLoadResult(table="t1", status="skipped", clear_mode="already",
                                   **({} if layer == "ods" else {"table_mode": "hi"}))
    monkeypatch.setattr(module, "ensure_" + layer + "_schema", Mock(side_effect=lambda *a: events.append("evolve")))
    monkeypatch.setattr(module.schema_metadata_runtime, "bind_load", Mock(side_effect=lambda *a: events.append("bind") or (cfg, row)))
    monkeypatch.setattr(module.schema_metadata_runtime, "load_still_current", Mock(return_value=True))
    monkeypatch.setattr(module, "_query_prior_" + layer + "_loads_impl", Mock(side_effect=lambda *a: events.append("prior") or {key: record}))
    monkeypatch.setattr(module, "persist_load_records", Mock())
    if layer == "ods":
        monkeypatch.setattr(ODS, "StarRocksClient", Mock())
        monkeypatch.setattr(ODS, "validate_timestamp_timezone", Mock())
        query, load_op = Mock(), Mock()
        monkeypatch.setattr(ODS, "query_landing_ready", query)
        monkeypatch.setattr(ODS, "load_tables", load_op)
        result = ODS.run(cfg)
    else:
        monkeypatch.setattr(DWD, "binlog_schema_ready", Mock(return_value=True))
        query, load_op = Mock(), Mock()
        monkeypatch.setattr(DWD, "query_ods_ready", query)
        monkeypatch.setattr(DWD, "load_dwd_tables", load_op)
        result = DWD.run(cfg, [mode_config()])
    assert result == [record] and events == ["evolve", "bind", "prior"]
    assert not query.called and not load_op.called


@pytest.mark.parametrize("problem", ["table_ddl", "comment_wait", "comment_drift"])
def test_ods_table_comment_failures_publish_schema_and_continue_loading(monkeypatch, problem):
    real_sync = ODS.schema_metadata_runtime.sync_comments
    p, r, sr, work = physical_mocks(monkeypatch, ODS)
    monkeypatch.setattr(r, "sync_comments", real_sync)
    sr.get_table_comment.return_value = "old"
    sr.list_column_comments.return_value = {"id": "old"}
    if problem == "table_ddl":
        sr.execute.side_effect = RuntimeError("table comment denied")
    elif problem == "comment_wait":
        # The first wait is the required structural gate; only the comment wait fails.
        p._wait_schema_change_before_reconcile.side_effect = [None, RuntimeError("comment timeout")]
    else:
        sr.get_table_comment.side_effect = ["old", "drift"]
    success = snapshot()
    bind = Mock(return_value=(config("ods"), success))
    operation = Mock(return_value=ODS.TableLoadResult(table="t1", status="ok"))
    monkeypatch.setattr(r, "bind_load", bind)
    monkeypatch.setattr(r, "load_still_current", Mock(return_value=True))
    monkeypatch.setattr(ODS, "_load_one_table_impl", operation)
    result = ODS.load_one_table(config("ods"), "t1")
    assert result.status == "ok" and bind.called and operation.called
    r.publish.assert_called_once()
    outcome = r.publish.call_args.kwargs["comment_result"]
    assert not outcome["verified"] and outcome["errors"]
    assert not any("MODIFY COLUMN" in str(c) for c in sr.execute.call_args_list)
    r.record_failure.assert_not_called()


@pytest.mark.parametrize("mode", sorted(DWD.DWD_MODES))
@pytest.mark.parametrize("problem", ["dev_table_comment_ddl", "different_structure_comments"])
def test_dwd_only_comment_failures_or_drift_do_not_block_any_mode(monkeypatch, mode, problem):
    real_sync = DWD.schema_metadata_runtime.sync_comments
    p, r, sr, work = physical_mocks(monkeypatch, DWD, mode=mode)
    monkeypatch.setattr(r, "sync_comments", real_sync)
    sr.get_table_comment.return_value = "old"
    sr.list_column_comments.return_value = {"id": "key"}
    if problem == "dev_table_comment_ddl":
        sr.execute.side_effect = RuntimeError("dev comment denied")
    else:
        # 列注释漂移不再走 MODIFY；结构核验仍允许双库 column_comment 不一致。
        r.physical_targets.side_effect = [deepcopy(TARGETS), [dict(TARGETS[0], column_comment="old")]]
        monkeypatch.setattr(r, "sync_comments", Mock(return_value=dict(verified=True, errors=[])))
    success = dict(snapshot(), business_db="warehouse", pk_columns=["id"])
    monkeypatch.setattr(r, "bind_load", Mock(return_value=(config("dwd"), success)))
    monkeypatch.setattr(r, "load_still_current", Mock(return_value=True))
    operation = Mock(return_value=DWD.TableLoadResult(table="t1", table_mode=mode, status="ok"))
    monkeypatch.setattr(DWD, "_load_one_impl", operation)
    result = DWD.load_one(config("dwd"), mode_config(mode))
    assert result.status == "ok" and operation.called
    r.publish.assert_called_once()
    outcome = r.publish.call_args.kwargs["comment_result"]
    if problem == "dev_table_comment_ddl":
        assert not outcome["verified"] and any("warehouse_dev" in error for error in outcome["errors"])
        assert not any("MODIFY COLUMN" in str(c) for c in sr.execute.call_args_list)
    else:
        assert outcome["verified"]
    r.record_failure.assert_not_called()


@pytest.mark.parametrize("mode", [None] + sorted(DWD.DWD_MODES))
@pytest.mark.parametrize("problem", ["table_comment_ddl", "different_column_comments"])
def test_scheduled_evolve_preserves_comment_nonblocking_behavior(monkeypatch, mode, problem):
    r = EVOLVE.schema_metadata_runtime
    work = dict(config=snapshot(0), upstream=latest(), history_ids=[], history_notes=[],
                mode=None, table="t1", upstream_targets=deepcopy(TARGETS))
    dwd = EVOLVE.DwdTableConfig("t1", mode or "hi", "warehouse", ["id"], [], 720)
    if mode is not None:
        work["mode"] = mode
        work["config"].update(business_db="warehouse", pk_columns=["id"])
    monkeypatch.setattr(r, "capture", Mock(return_value=work))
    monkeypatch.setattr(EVOLVE, "load_dwd_table_configs", Mock(return_value=[dwd] if mode is not None else []))
    monkeypatch.setattr(EVOLVE, "create_ods_table", Mock())
    monkeypatch.setattr(EVOLVE, "_sync_one_dwd_target", Mock())
    monkeypatch.setattr(EVOLVE, "_wait_schema_change_before_reconcile", Mock())
    monkeypatch.setattr(r, "recover_retained_types", Mock(return_value={}))
    verify = Mock(return_value=TARGETS)
    if problem == "different_column_comments":
        verify.side_effect = [TARGETS, [dict(TARGETS[0], column_comment="different")]] if mode else [[dict(TARGETS[0], column_comment="different")]]
    monkeypatch.setattr(r, "physical_targets", verify)
    publish, failure = Mock(), Mock()
    monkeypatch.setattr(r, "publish", publish)
    monkeypatch.setattr(r, "record_failure", failure)
    sr = Mock()
    sr.tables_exist.return_value = set()
    sr.list_column_comments.return_value = {"id": "old"}
    if problem == "table_comment_ddl":
        sr.get_table_comment.return_value = "old"
        sr.execute.side_effect = RuntimeError("comment denied")
    else:
        sr.get_table_comment.return_value = ""  # 与 upstream 一致，不触发表注释 DDL
    cfg = config("ods")
    if mode is not None:
        cfg.src_tables = []
    assert EVOLVE.evolve_mysql_metadata(cfg, sr) == []
    publish.assert_called_once()
    outcome = publish.call_args.kwargs["comment_result"]
    if problem == "table_comment_ddl":
        assert not outcome["verified"]
    else:
        # 纯列注释差异不再触发 MODIFY，表注释一致时视为 synced。
        assert outcome["verified"]
    assert not any("MODIFY COLUMN" in str(c) for c in sr.execute.call_args_list)
    failure.assert_not_called()


@pytest.mark.parametrize("max_workers", [1, 4])
def test_scheduled_evolve_uses_thread_pool_and_isolates_binlog_failure(monkeypatch, max_workers):
    cfg = config("ods")
    cfg.src_tables = ["bad", "good"]
    cfg.max_workers = max_workers
    events = []

    def capture(cfg, table, mode=None):
        events.append("capture:" + table)
        if table == "bad":
            raise ValueError("unsafe")
        return dict(config=snapshot(1), upstream=latest(), table=table, mode=None,
                    history_ids=[], history_notes=[], upstream_targets=deepcopy(TARGETS))

    monkeypatch.setattr(EVOLVE.schema_metadata_runtime, "capture", capture)
    monkeypatch.setattr(EVOLVE.schema_metadata_runtime, "ready", Mock(return_value=True))
    monkeypatch.setattr(EVOLVE.schema_metadata_runtime, "publish", Mock())
    monkeypatch.setattr(EVOLVE.schema_metadata_runtime, "record_failure", Mock())
    monkeypatch.setattr(EVOLVE, "load_dwd_table_configs", Mock(return_value=[]))
    sr = Mock()
    monkeypatch.setattr(EVOLVE, "StarRocksClient", Mock(return_value=sr))
    failures = EVOLVE.evolve_mysql_metadata(cfg, sr)
    assert len(failures) == 1 and failures[0][0] == "bad"
    assert set(events) == {"capture:bad", "capture:good"}
    if max_workers > 1:
        assert EVOLVE.StarRocksClient.call_count == 2


@pytest.mark.parametrize("entry", ["scheduled", "load"])
@pytest.mark.parametrize("mode", sorted(DWD.DWD_MODES))
def test_latest_captured_mode_configuration_used_by_both_evolution_entries(monkeypatch, entry, mode):
    cfg = config("dwd")
    captured = dict(config=dict(snapshot(0), business_db="warehouse", pk_columns=["id"],
                                partition_live_number=48), upstream=latest(), table="t1", mode=mode,
                    history_ids=[], upstream_targets=deepcopy(TARGETS))
    dwd = mode_config(mode)  # Stale enumeration has 720, captured current value is 48.
    if entry == "scheduled":
        p, r = EVOLVE, EVOLVE.schema_metadata_runtime
        cfg.src_tables = []
        monkeypatch.setattr(p, "load_dwd_table_configs", Mock(return_value=[dwd]))
    else:
        p, r = DWD.schema_load_evolution, DWD.schema_metadata_runtime
    sr = Mock()
    sr.tables_exist.return_value = set()
    monkeypatch.setattr(r, "capture", Mock(return_value=captured))
    monkeypatch.setattr(p, "StarRocksClient", Mock(return_value=sr))
    sync = Mock()
    monkeypatch.setattr(p, "_sync_one_dwd_target", sync)
    monkeypatch.setattr(p, "_wait_schema_change_before_reconcile", Mock())
    monkeypatch.setattr(r, "sync_comments", Mock(return_value=dict(verified=True, errors=[])))
    monkeypatch.setattr(r, "physical_targets", Mock(return_value=TARGETS))
    publish = Mock()
    monkeypatch.setattr(r, "publish", publish)
    if entry == "scheduled":
        assert EVOLVE.evolve_mysql_metadata(cfg, sr) == []
    else:
        DWD.ensure_dwd_schema(cfg, dwd)
    assert [call.args[2].business_db for call in sync.call_args_list] == ["warehouse", "warehouse_dev"]
    assert all(call.args[2].partition_live_number == (None if mode in {"cur", "chain"} else 48)
               for call in sync.call_args_list)
    publish.assert_called_once_with(cfg, captured, TARGETS, comment_result=dict(verified=True, errors=[]))
