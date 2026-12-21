"""Execute installed dbt macro engine with synthetic read/statement boundaries.

Negative-only evidence: never authorize a write, execute SQL, access credentials,
or prove Cloud integration. The default guard MUST stop before the main statement.
"""
import argparse
from datetime import datetime, timezone
from hashlib import sha256
import importlib.metadata
import json
from pathlib import Path
import socket
import sys
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
PROJECT = ROOT / 'templates/dbt/databricks_cdc'
GUARD_ERROR = 'CDC remote prewrite integration is UNWIRED; no Delta write authorized'
BASELINE_ERROR = 'cur rebuild requires certified complete ODS history'


def exercise(*, mode, overrides=None, empty=False):
    from dbt.clients.jinja import MacroGenerator
    from dbt.contracts.graph.nodes import Macro
    from dbt.node_types import NodeType
    calls = []
    variables = dict(cdc_target_table='c.s.ods', cdc_hour='2026121409')
    if overrides:
        variables.update(overrides)

    def statement(name, caller=None, **kwargs):
        # Record the boundary only; never execute the SQL returned by dbt.
        calls.append(name)
        if caller:
            caller()
        return ''

    def fail(text):
        raise ValueError(text)

    context = dict(var=lambda name, default=None: variables.get(name, default),
        this=SimpleNamespace(database='c', schema='s', identifier='ods'),
        adapter=SimpleNamespace(get_relation=lambda **kwargs: '`c`.`s`.`ods`'),
        config=SimpleNamespace(require=lambda name: mode), statement=statement,
        exceptions=SimpleNamespace(raise_compiler_error=fail),
        sql='SELECT 1 WHERE false' if empty else 'SELECT 1')
    context['return'] = lambda value: value

    def macro(name, path):
        return MacroGenerator(Macro(name=name, resource_type=NodeType.Macro,
            package_name='databricks_cdc', path='macros/'+path,
            original_file_path='macros/'+path, unique_id='macro.databricks_cdc.'+name,
            macro_sql=(PROJECT/'macros'/path).read_text(encoding='utf-8')), context)

    if (PROJECT/'macros/cdc_remote_prewrite.sql').is_file():
        context['cdc_remote_prewrite'] = macro('cdc_remote_prewrite', 'cdc_remote_prewrite.sql')
    error = None
    try:
        macro('materialization_cdc_replace_databricks', 'cdc_replace.sql')()
    except Exception as exc:
        error = str(exc)
    return error, calls


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dependency-dir', type=Path, required=True)
    parser.add_argument('--output-dir', type=Path, required=True)
    args = parser.parse_args()
    out = args.output_dir.resolve()
    if not out.is_relative_to(ROOT):
        parser.error('workspace evidence output required')
    sys.path.insert(0, str(args.dependency_dir.resolve()))
    attempts = []

    def deny(*args, **kwargs):
        attempts.append('DENIED')
        raise RuntimeError('network forbidden')

    specifications = [
        ('ods_missing_trusted_guard', 'hour', {}, False, GUARD_ERROR),
        ('warehouse_true_still_requires_guard', 'cur_rebuild', {'cdc_full_history_confirmed': True}, False, GUARD_ERROR),
        ('cli_self_authorized_receipt_rejected', 'hour', {'cdc_prewrite_passed': True, 'cdc_guard_approved': True, 'cdc_guard_receipt': {'status':'PASS'}}, False, GUARD_ERROR),
        ('empty_hour_still_requires_guard', 'hour', {}, True, GUARD_ERROR),
        ('warehouse_integer_one_is_not_boolean', 'cur_rebuild', {'cdc_full_history_confirmed': 1}, False, BASELINE_ERROR),
        ('warehouse_float_one_is_not_boolean', 'cur_rebuild', {'cdc_full_history_confirmed': 1.0}, False, BASELINE_ERROR),
        ('warehouse_string_true_is_not_boolean', 'cur_rebuild', {'cdc_full_history_confirmed': 'true'}, False, BASELINE_ERROR),
        ('warehouse_false_is_not_baseline', 'cur_rebuild', {'cdc_full_history_confirmed': False}, False, BASELINE_ERROR),
        ('warehouse_absent_is_not_baseline', 'cur_rebuild', {}, False, BASELINE_ERROR),
    ]
    cases = []
    with patch.object(socket.socket, 'connect', deny), patch.object(socket.socket, 'connect_ex', deny), patch('socket.create_connection', deny):
        for name, mode, variables, empty, expected in specifications:
            error, calls = exercise(mode=mode, overrides=variables, empty=empty)
            checks = dict(expected_fail_closed_reason=error is not None and expected in error,
                          main_write_statement_not_reached='main' not in calls)
            cases.append(dict(id=name, status='PASS' if all(checks.values()) else 'FAIL',
                              checks=checks, observed_error=error, statement_boundaries=calls))
    sources = sorted([p for p in PROJECT.rglob('*') if p.is_file() and 'target' not in p.parts and 'logs' not in p.parts] + [Path(__file__).resolve()])
    report = dict(executed_at=datetime.now(timezone.utc).isoformat(),
        status='PASS' if not attempts and all(c['status']=='PASS' for c in cases) else 'FAIL',
        scope='REAL_DBT_MACRO_ENGINE_NEGATIVE_ONLY_NO_SQL_OR_TRUSTED_GUARD_INTEGRATION',
        versions={n:importlib.metadata.version(n) for n in ['dbt-core','dbt-databricks']},
        network_attempts=len(attempts), cases=cases,
        source_sha256={p.relative_to(ROOT).as_posix():sha256(p.read_bytes()).hexdigest() for p in sources},
        not_proven=['Trusted per-write guard adapter and entrypoint', 'Input authenticity/schema coverage/baseline/physical fencing',
                    'Actual materialization/Delta SQL/test execution', 'Cloud G1-G10 and business publication'])
    out.mkdir(parents=True, exist_ok=True)
    (out/'materialization_guard_result.json').write_text(json.dumps(report, ensure_ascii=False, indent=2)+'\n', encoding='utf-8')
    print(json.dumps({k:v for k,v in report.items() if k!='source_sha256'}, ensure_ascii=False))
    return 0 if report['status']=='PASS' else 1


if __name__ == '__main__':
    sys.exit(main())
