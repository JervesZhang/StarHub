"""Real offline dbt compile of generated load-plan vars, not Delta SQL execution.

Synthetic fixed inputs/footers/physical observations are NOT authenticated inputs.
No baseline flag is opened; no materialization or test SQL is executed. This
candidate does not enable a Cloud DAG, approved release, or remote publication.
"""
from datetime import datetime, timezone
from dataclasses import replace
from hashlib import sha256
import argparse
import importlib.metadata
import json
from pathlib import Path
import socket
import sys

ROOT = Path(__file__).resolve().parents[2]
PROJECT = ROOT / 'templates/dbt/databricks_cdc'
SCOPE = 'REAL_DBT_COMPILE_GENERATED_CONTENT_ONLY_NO_DELTA_SQL_OR_BASELINE_AUTHORIZATION'


def source_paths():
    # Fixed superset; registry independently freezes the exact expected names.
    roots = [PROJECT, ROOT/'templates/databricks/overseas_cdc', ROOT/'templates/databricks/tests']
    return sorted([p for root in roots for p in root.rglob('*')
                   if p.is_file() and '__pycache__' not in p.parts and 'target' not in p.parts and 'logs' not in p.parts]
                  + [Path(__file__).resolve(), ROOT/'templates/databricks/validate_static.py', ROOT/'templates/databricks/review_acceptance.py', ROOT/'templates/airflow/overseas_cdc_cloud_hourly.py', ROOT/'templates/airflow/overseas_cdc_hourly.py'])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dependency-dir', type=Path, required=True)
    parser.add_argument('--output-dir', type=Path, required=True)
    args = parser.parse_args()
    output = args.output_dir.resolve()
    if not output.is_relative_to(ROOT):
        parser.error('evidence output must stay in workspace')
    sys.path.insert(0, str(args.dependency_dir.resolve()))
    sys.path.insert(0, str(ROOT/'templates/databricks'))
    sys.path.insert(0, str(ROOT/'templates/databricks/tests'))
    from overseas_cdc.contracts import strict_json
    from overseas_cdc.dbt_load_plan import build_load_plan, validate_load_plan
    from overseas_cdc.dbt_quality import parse_artifact, metadata
    from overseas_cdc.dbt_stage_input import validate_compiled_model, hydrate_stage
    from test_dbt_load_plan import fixture
    from test_dbt_release import fixture as release_fixture
    from dbt.cli.main import dbtRunner

    versions = {name: importlib.metadata.version(name) for name in
                ['dbt-core', 'dbt-databricks', 'dbt-adapters', 'dbt-common', 'databricks-sdk', 'databricks-sql-connector', 'pyarrow']}
    output.mkdir(parents=True, exist_ok=True)
    profiles = output/'profiles'
    profiles.mkdir(exist_ok=True)
    (profiles/'profiles.yml').write_text("""databricks_cdc:
  target: offline
  outputs:
    offline:
      type: databricks
      catalog: c
      schema: default_schema
      host: offline.invalid
      http_path: /sql/1.0/warehouses/offline
      token: OFFLINE_NOT_A_SECRET
      threads: 1
""", encoding='utf-8')
    attempts = []
    def deny(*args, **kwargs):
        attempts.append('SOCKET_CONNECT_REFUSED')
        raise RuntimeError('offline validation forbids network')
    socket.socket.connect = deny
    socket.socket.connect_ex = deny
    socket.create_connection = deny
    cases = []
    fixtures = {}
    for label, options, index, tests in [
        ('nonempty', {}, 0, ['ods_hour_contract', 'ods_event_contract']),
        ('empty', {'empty':True}, 0, ['ods_hour_contract', 'ods_event_contract']),
        ('history', {}, 1, ['warehouse_key_contract', 'warehouse_event_contract']),
        ('mixed', {'mixed':True}, 0, ['ods_hour_contract', 'ods_event_contract']),
        ('transient', {'transient':True, 'mixed':True}, 0, ['ods_hour_contract', 'ods_event_contract']),
        ('multi', {'multi':True}, 2, ['ods_hour_contract', 'ods_event_contract'])]:
        inputs = fixture(**options)
        model = 'ods_warehouse' if label == 'history' else 'ods_binlog'
        release, _, _, _ = release_fixture()
        release = replace(release, model=model)
        f = inputs['frozen']
        inputs['frozen'] = replace(f, binding=replace(f.binding, release_digest=release.digest))
        raw = build_load_plan(**inputs)
        plan = validate_load_plan(raw, **inputs)
        if plan != strict_json(raw):
            raise RuntimeError('independent content reconstruction failed')
        filename = label + '_load_plan.json'
        (output/filename).write_bytes(raw)
        fixtures[filename] = sha256(raw).hexdigest()
        stage = plan['stages'][index]
        model = stage['model']
        hydrated = hydrate_stage(raw=raw, independent_inputs=inputs, release=release,
                                 source_table=stage['source_table'], run_id=100, task_run_id=101)
        if hydrated['stage'] != stage:
            raise RuntimeError('single-stage independent hydration differs')
        variables = hydrated['variables']
        command = 'compile_' + label
        directory = output/(command+'_'+model)
        argv = ['--no-send-anonymous-usage-stats', '--no-partial-parse', '--no-populate-cache', 'compile',
                '--project-dir', str(PROJECT), '--profiles-dir', str(profiles),
                '--target-path', str(directory), '--log-path', str(directory/'logs'),
                '--vars', json.dumps(variables), '--no-introspect', '--select', model, '--indirect-selection', 'eager']
        start = len(attempts)
        result = dbtRunner().invoke(argv)
        case = dict(command=command, dbt_command='compile', model=model, status='FAIL',
                    dbt_success=result.success, network_attempts=len(attempts)-start,
                    exception_type=type(result.exception).__name__ if result.exception else None,
                    input_plan=filename, variables=variables, checks={})
        if result.success:
            mraw = (directory/'manifest.json').read_bytes()
            rraw = (directory/'run_results.json').read_bytes()
            manifest = parse_artifact(mraw)
            results = parse_artifact(rraw)
            mm = metadata(manifest, 'manifest')
            rm = metadata(results, 'run-results')
            node_id = 'model.databricks_cdc.'+model
            test_ids = {'test.databricks_cdc.'+name for name in tests}
            node = manifest['nodes'].get(node_id, {})
            relation = variables['cdc_target_table'].split('.')
            rendered_relation = '.'.join('`'+part+'`' for part in relation)
            validate_compiled_model(model, node.get('compiled_code'), variables['cdc_select_sql'])
            checks = dict(
                supported_artifact_metadata=bool(mm and rm),
                matching_invocation_version=all(mm[k] == rm[k] for k in ['invocation_id', 'dbt_version']),
                one_enabled_model={key for key, value in manifest['nodes'].items() if value['resource_type']=='model'} == {node_id},
                exact_physical_relation=[node.get(k) for k in ['database', 'schema', 'alias']] == relation,
                complete_reviewed_model_sql_preserved=True,
                complete_independent_hydrated_vars=variables == hydrated['variables'] and all(
                    variables[k] == v for k, v in inputs['frozen'].binding.job_parameters().items()),
                baseline_permission_remains_false=variables['cdc_full_history_confirmed'] is False,
                exact_compiled_nodes={x['unique_id'] for x in results['results']} == {node_id}|test_ids,
                compile_statuses=all(x['status']=='success' for x in results['results']),
                two_blocking_tests=all(manifest['nodes'].get(key, {}).get('config', {}).get('severity', '').lower()=='error'
                                       and manifest['nodes'][key].get('depends_on', {}).get('nodes') == [node_id]
                                       for key in test_ids),
                test_sql_refs_actual_target=all(rendered_relation in manifest['nodes'].get(key, {}).get('compiled_code', '') for key in test_ids))
            case.update(checks=checks, manifest_sha256=sha256(mraw).hexdigest(), run_results_sha256=sha256(rraw).hexdigest(),
                        compiled_sql={key: manifest['nodes'][key].get('compiled_code') for key in sorted({node_id}|test_ids)})
            if all(checks.values()) and case['network_attempts']==0:
                case['status']='PASS'
        cases.append(case)
    report = dict(executed_at=datetime.now(timezone.utc).isoformat(), versions=versions,
                  environment='ISOLATED_LOCAL_SYNTHETIC_OBSERVATIONS_NOT_CLOUD_BOM', scope=SCOPE,
                  status='PASS' if all(c['status']=='PASS' for c in cases) else 'FAIL', network_attempts=len(attempts),
                  cases=cases, fixture_sha256=fixtures,
                  source_sha256={p.relative_to(ROOT).as_posix(): sha256(p.read_bytes()).hexdigest() for p in source_paths()},
                  not_proven=['Authenticated S3/footer/MySQL/physical observations', 'S3 freeze/schema coverage/full-history baseline',
                              'cdc_replace or read_files/Delta SQL execution', 'Quality test SQL execution',
                              'Authenticated release/hydration, installed prewrite adapter, artifact download/publication', 'Cloud G1-G10 acceptance'])
    (output/'dbt_load_plan_offline_result.json').write_text(json.dumps(report, ensure_ascii=False, indent=2)+'\n', encoding='utf-8')
    print(json.dumps({k:v for k,v in report.items() if k not in ['cases', 'source_sha256', 'fixture_sha256']}, ensure_ascii=False))
    return 0 if report['status']=='PASS' else 1


if __name__=='__main__':
    sys.exit(main())
