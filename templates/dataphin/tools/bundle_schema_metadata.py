"""Build/check the self-contained metadata runtime in published templates."""
import argparse
import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
CONTRACT = ROOT / "cdc-manager/app/services/schema_metadata.py"
RUNTIME = ROOT / "templates/dataphin/schema_metadata_runtime.py"
NAMES = {"_ddl_structure_sql", "valid_source_event_type", "valid_source_columns", "valid_primary_keys",
         "valid_target_columns", "compare_source_positions", "_temporal_kind", "_source_type_semantics",
         "_current_source_semantics_match", "_known_target_semantics_match", "_successful_snapshot_matches",
         "_complete_success", "_publication_values"}
TEMPLATES = ("cdc_schema_evolve", "cdc_ods_load", "cdc_dwd_load", "cdc_schema_registry_audit",
             "cdc_tinyint1_audit", "cdc_dwd_datetime_repair")
START = "# BEGIN GENERATED SCHEMA METADATA RUNTIME\n"
END = "# END GENERATED SCHEMA METADATA RUNTIME\n"


def runtime_source():
    source = CONTRACT.read_text(encoding="utf-8")
    tree = ast.parse(source)
    constants = [ast.get_source_segment(source, n) for n in tree.body if isinstance(n, ast.Assign)
                 and any(isinstance(t, ast.Name) and t.id in {"_FILE_RE", "_DDL_NON_CODE"} for t in n.targets)]
    funcs = [ast.get_source_segment(source, n) for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in NAMES]
    return "from __future__ import annotations\n" + RUNTIME.read_text(encoding="utf-8") + "\n" + "\n\n".join(constants + funcs) + "\n"


PHYSICAL_START = "# BEGIN GENERATED LOAD EVOLUTION RUNTIME\n"
PHYSICAL_END = "# END GENERATED LOAD EVOLUTION RUNTIME\n"


def load_evolution_source(layer):
    """Bundle only the owning layer's current physical implementation.

    ODS owns binlog tables; DWD owns warehouse business/dev tables and only
    probes binlog readiness. Neither loader contains the other evolution entry.
    Helpers are still extracted from the latest full schema_evolve task.
    """
    entries = {"ods": {"evolve_binlog"}, "dwd": {"evolve_warehouse", "binlog_ready"}}
    if layer not in entries:
        raise ValueError("unknown load evolution layer: " + str(layer))
    path = ROOT / "templates/dataphin/cdc_schema_evolve/cdc_schema_evolve_template.py"
    source = path.read_text(encoding="utf-8")
    tree = ast.parse(source)
    orchestration_source = (ROOT / "templates/dataphin/schema_load_evolution.py").read_text(encoding="utf-8")
    orchestration_tree = ast.parse(orchestration_source)
    orchestration = "\n\n".join(ast.get_source_segment(orchestration_source, node)
                                for node in orchestration_tree.body
                                if isinstance(node, ast.FunctionDef) and node.name in entries[layer])
    definitions = {}
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            definitions[node.name] = node
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    definitions[target.id] = node
    needed = {node.id for node in ast.walk(ast.parse(orchestration))
              if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load)}
    selected = set()
    while needed:
        name = needed.pop()
        if name in selected or name not in definitions or name == "EnvConfig":
            continue
        selected.add(name)
        needed.update(node.id for node in ast.walk(definitions[name])
                      if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load)
                      and node.id not in selected)
    helpers = []
    for node in tree.body:
        if not any(definitions[name] is node for name in selected):
            continue
        if isinstance(node, (ast.ClassDef, ast.FunctionDef)) and node.decorator_list:
            start = min(decorator.lineno for decorator in node.decorator_list)
            helpers.append("\n".join(source.splitlines()[start - 1:node.end_lineno]))
        else:
            helpers.append(ast.get_source_segment(source, node))
    used = {node.id for node in ast.walk(ast.parse("\n".join(helpers + [orchestration])))
            if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load)}
    imports = []
    for node in tree.body:
        if isinstance(node, ast.ImportFrom) and node.module == "__future__":
            imports.append(ast.get_source_segment(source, node))
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            aliases = [alias for alias in node.names
                       if (alias.asname or alias.name.split(".")[0]) in used]
            if aliases:
                if isinstance(node, ast.Import):
                    imports.append(ast.unparse(ast.Import(names=aliases)))
                else:
                    imports.append(ast.unparse(ast.ImportFrom(module=node.module, names=aliases, level=node.level)))
    return "\n".join(imports + ["LOG = logging.getLogger(__name__)", "EnvConfig = Any"] + helpers + [orchestration]) + "\n"


def bundle_load_evolution(check=False):
    for layer in ("ods", "dwd"):
        source = load_evolution_source(layer)
        if "'" * 3 in source:
            raise ValueError("load evolution contains reserved bundle delimiter")
        delimiter = "'" * 3
        block = (PHYSICAL_START + "schema_load_evolution = _metadata_types.ModuleType(__name__ + '.schema_load_evolution')\n"
                 "_metadata_sys.modules[schema_load_evolution.__name__] = schema_load_evolution\n"
                 "exec(compile(r" + delimiter + source + delimiter + ", '<bundled-load-evolution>', 'exec'), schema_load_evolution.__dict__)\n"
                 "schema_load_evolution.schema_metadata_runtime = schema_metadata_runtime\n" + PHYSICAL_END)
        name = "cdc_" + layer + "_load"
        path = ROOT / "templates/dataphin" / name / (name + "_template.py")
        text = path.read_text(encoding="utf-8")
        if PHYSICAL_START in text:
            before, tail = text.split(PHYSICAL_START, 1)
            _, after = tail.split(PHYSICAL_END, 1)
            expected = before + block + after
        else:
            marker = "# BEGIN MYSQL METADATA CONSUMER\n"
            expected = text.replace(marker, block + "\n" + marker)
        if check and expected != text:
            raise ValueError("stale load evolution bundle: " + name)
        if not check:
            path.write_text(expected, encoding="utf-8")


def bundle(check=False):
    source = runtime_source()
    if "'''" in source:
        raise ValueError("runtime contains reserved bundle delimiter")
    block = (START + "import types as _metadata_types\nimport sys as _metadata_sys\n"
             "schema_metadata_runtime = _metadata_types.ModuleType(__name__ + '.schema_metadata_runtime')\n"
             "_metadata_sys.modules[schema_metadata_runtime.__name__] = schema_metadata_runtime\n"
             "exec(compile(r'''" + source + "''', '<bundled-schema-metadata>', 'exec'), schema_metadata_runtime.__dict__)\n" + END)
    for name in TEMPLATES:
        path = ROOT / "templates/dataphin" / name / (name + "_template.py")
        text = path.read_text(encoding="utf-8")
        if START in text:
            before, tail = text.split(START, 1)
            _, after = tail.split(END, 1)
            expected = before + block + after
        else:
            marker = "# BEGIN MYSQL METADATA CONSUMER\n"
            if marker not in text:
                raise ValueError("consumer missing: " + name)
            expected = text.replace(marker, block + "\n" + marker)
        if check and expected != text:
            raise ValueError("stale bundle: " + name)
        if not check:
            path.write_text(expected, encoding="utf-8")

    bundle_load_evolution(check)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    bundle(parser.parse_args().check)
