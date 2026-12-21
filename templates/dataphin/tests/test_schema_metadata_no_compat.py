"""No runtime authority switch, fallback writer or StarRocks metadata deployment."""
import ast
from pathlib import Path

BASE = Path(__file__).resolve().parents[1]
CONSUMERS = ("cdc_schema_evolve", "cdc_ods_load", "cdc_dwd_load",
             "cdc_schema_registry_audit", "cdc_tinyint1_audit", "cdc_dwd_datetime_repair")


def test_all_templates_have_only_mysql_metadata_authority():
    for name in (*CONSUMERS, "cdc_schema_ingestion"):
        source = (BASE / name / (name + "_template.py")).read_text(encoding="utf-8")
        tree = ast.parse(source)
        names = {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)}
        assert not any(n.startswith("_legacy_") for n in names), name
        for old in ("SCHEMA_METADATA_STORE", "schema_metadata_store", "mysql_schema_latest",
                    "mysql_schema_history", "cdc_column_registry"):
            assert old not in source, (name, old)
        if name in CONSUMERS:
            assert "# BEGIN GENERATED SCHEMA METADATA RUNTIME" in source
            assert "schema_metadata_runtime.enabled" not in source
        else:
            assert "StarRocksClient" not in source
            assert "SR_HOST" not in source
            assert "ingest_mysql_schema_changes" in source


def test_old_starrocks_metadata_install_scripts_are_not_shipped():
    for name in ("cdc_schema_ingestion", "cdc_schema_evolve"):
        assert not (BASE / name / "meta_ddl.sql").exists()

# Production text includes the generated runtime and split SQL fragments. These
# checks complement request-boundary tests; historical design docs are not code.
ROOT = BASE.parents[1]
OLD_METADATA = ("mysql_schema_latest", "mysql_schema_history", "cdc_column_registry",
                "SCHEMA_METADATA_STORE", "schema_metadata_store")


def _assert_no_old_metadata(source, path):
    import re

    compact = re.sub(r"[^a-z0-9_]", "", source.casefold())
    for old in OLD_METADATA:
        assert old.casefold() not in compact, (path, old)


def test_backend_and_all_dataphin_execution_sources_have_no_old_metadata_sql():
    paths = list((ROOT / "cdc-manager/app").rglob("*.py"))
    paths += list((ROOT / "cdc-manager/scripts").glob("*.py"))
    paths += list(BASE.glob("*/*_template.py"))
    paths += [BASE / "schema_metadata_runtime.py", BASE / "schema_load_evolution.py"]
    for path in paths:
        _assert_no_old_metadata(path.read_text(encoding="utf-8"), path)


def test_schema_metadata_backend_does_not_depend_on_starrocks():
    paths = list((ROOT / "cdc-manager/app/services").glob("schema_metadata*.py"))
    paths += [ROOT / "cdc-manager/scripts/import_schema_metadata.py"]
    for path in paths:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                assert "starrocks" not in (node.module or "").casefold(), path
            if isinstance(node, ast.Import):
                assert all("starrocks" not in alias.name.casefold() for alias in node.names), path
            if isinstance(node, ast.Attribute):
                # Target database naming for warehouse projections is not a request.
                assert not node.attr.casefold().startswith("starrocks") or node.attr == "starrocks_db", path


def test_schema_query_starrocks_requests_stay_in_physical_helpers():
    path = ROOT / "cdc-manager/app/services/schema_query.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    callers = set()
    for function in tree.body:
        if not isinstance(function, ast.FunctionDef):
            continue
        for node in ast.walk(function):
            if not isinstance(node, ast.Call):
                continue
            name = ast.unparse(node.func)
            if name in {"fetchall", "fetchall_many"} or name.startswith("starrocks."):
                callers.add(function.name)
    assert callers == {"_load_physical_columns", "_show_tables_map"}
    functions = {n.name: n for n in tree.body if isinstance(n, ast.FunctionDef)}
    assert "information_schema.columns" in ast.unparse(functions["_load_physical_columns"])
    assert "SHOW TABLES" in ast.unparse(functions["_show_tables_map"])


def test_complete_bundled_runtime_uses_mysql_for_metadata_and_sr_only_for_physical_work():
    import importlib.util

    path = BASE / "tools/bundle_schema_metadata.py"
    spec = importlib.util.spec_from_file_location("no_compat_bundle", path)
    bundle = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(bundle)
    source = bundle.runtime_source()
    _assert_no_old_metadata(source, path)
    tree = ast.parse(source)
    functions = {n.name: n for n in tree.body if isinstance(n, ast.FunctionDef)}
    connections = [n for n in ast.walk(functions["connect"]) if isinstance(n, ast.Call)
                   and ast.unparse(n.func) == "pymysql.connect"]
    assert len(connections) == 1
    keywords = {k.arg: ast.unparse(k.value) for k in connections[0].keywords}
    for name in ("host", "port", "user", "password", "db"):
        assert keywords["database" if name == "db" else name] == "cfg.mysql_" + name
    sr_helpers = {name for name, function in functions.items() for node in ast.walk(function)
                  if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name)
                  and node.value.id == "sr"}
    assert sr_helpers == {"sync_comments", "physical_targets"}


def test_obsolete_metadata_helpers_and_client_writers_are_removed():
    obsolete = {
        ROOT / "cdc-manager/app/services/schema_query.py": {
            "MYSQL_LATEST_META_COLS", "MYSQL_LATEST_COLS", "MYSQL_HISTORY_COLS", "_APPLIED_STATUSES",
            "fetch_source_table_live", "_attach_onboard", "_empty_latest_item"},
        BASE / "cdc_schema_ingestion/cdc_schema_ingestion_template.py": {
            "compact_columns", "MULTI_VALUES_CHUNK", "INGEST_EVENT_ID_CHUNK", "LATEST_KEY_CHUNK", "SQL_DEBUG_MAX"},
        BASE / "cdc_schema_evolve/cdc_schema_evolve_template.py": {
            "execute_values", "execute_long", "MULTI_VALUES_CHUNK", "NON_ADDITIVE_DDL_RE", "is_non_additive_ddl",
            "ADDITIVE_DDL_TYPES", "SCHEMA_VERIFY_WAIT_TIMEOUT_SEC", "SCHEMA_VERIFY_POLL_INTERVAL_SEC"},
        BASE / "cdc_schema_registry_audit/cdc_schema_registry_audit_template.py": {
            "SAFE_SR_TYPE_RE", "CHUNK_SIZE", "SQL_VALUES_CHUNK"},
    }
    for path, names in obsolete.items():
        tree = ast.parse(path.read_text(encoding="utf-8"))
        definitions = {n.name for n in ast.walk(tree) if isinstance(n, (ast.FunctionDef, ast.ClassDef))}
        definitions |= {n.id for n in ast.walk(tree) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)}
        assert not definitions.intersection(names), (path, definitions.intersection(names))


def test_mysql_metadata_helpers_do_not_accept_starrocks_clients():
    helpers = {"load_success_columns", "load_success_column_types", "load_source_columns_batch",
               "ensure_source_columns", "preload_source_columns", "load_timestamp_columns"}
    seen = set()
    for path in BASE.glob("*/*_template.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for function in tree.body:
            if isinstance(function, ast.FunctionDef) and function.name in helpers:
                seen.add(function.name)
                args = function.args.posonlyargs + function.args.args + function.args.kwonlyargs
                assert not {a.arg for a in args}.intersection({"sr", "starrocks", "col_types"}), path
        for call in ast.walk(tree):
            if isinstance(call, ast.Call) and isinstance(call.func, ast.Name) and call.func.id in helpers:
                assert call.args and isinstance(call.args[0], ast.Name) and call.args[0].id == "cfg", path
    assert seen == helpers
