"""Installed independent adapter + real dbt compile; synthetic runtime, NO SQL.

Never modifies stock dbt adapter, never executes build/materialization/quality SQL.
The local injected runtime is ONLY scoped validator instrumentation. Production
runtime remains UNWIRED; real G1-G10 and trusted authentication/fencing are absent.
"""
import argparse
from contextlib import contextmanager
from dataclasses import replace
from copy import deepcopy
from datetime import datetime, timezone
from hashlib import sha256
import importlib.metadata
import json
import multiprocessing
from pathlib import Path
import socket
import sys
from types import SimpleNamespace
from unittest.mock import patch
import zipfile

ROOT = Path(__file__).resolve().parents[2]
PACKAGE = ROOT/'templates/databricks/dbt_adapter_candidate'
SCOPE = 'REAL_INSTALLED_INDEPENDENT_DBT_ADAPTER_AND_SYNTHETIC_HYDRATION_ONLY_NO_WRITES'


def source_paths():
    roots = [PACKAGE, ROOT/'templates/databricks/overseas_cdc', ROOT/'templates/databricks/job_workflow_candidate', ROOT/'templates/databricks/tests',
             ROOT/'templates/dbt/databricks_cdc/tests']
    return sorted([p for root in roots for p in root.rglob('*') if p.is_file() and
                   '__pycache__' not in p.parts and 'build' not in p.parts and
                   not any(x.endswith('.egg-info') for x in p.parts)] + [Path(__file__).resolve(), ROOT/'templates/databricks/validate_static.py', ROOT/'templates/databricks/review_acceptance.py', ROOT/'templates/airflow/overseas_cdc_cloud_hourly.py', ROOT/'templates/airflow/overseas_cdc_hourly.py'])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dependency-dir', type=Path, required=True)
    parser.add_argument('--installed-dir', type=Path, required=True)
    parser.add_argument('--wheel', type=Path, required=True)
    parser.add_argument('--output-dir', type=Path, required=True)
    args = parser.parse_args()
    installed = args.installed_dir.resolve()
    out = args.output_dir.resolve()
    if not all(p.is_relative_to(ROOT) for p in [installed, out, args.wheel.resolve()]):
        parser.error('installed wheel/evidence paths must stay in workspace')
    out.mkdir(parents=True, exist_ok=True)
    sys.path[:0] = [str(installed), str(args.dependency_dir.resolve()), str(ROOT/'templates/databricks/tests')]
    attempts = []
    def deny(*a, **kw):
        attempts.append('DENIED')
        raise RuntimeError('offline validation forbids network')
    socket.socket.connect = deny
    socket.socket.connect_ex = deny
    socket.create_connection = deny
    from dbt.adapters.factory import FACTORY
    from dbt.adapters.databricks.impl import DatabricksAdapter
    from dbt.adapters.overseas_cdc_candidate.impl import CdcCandidateAdapter
    import dbt.adapters.overseas_cdc_candidate.impl as impl
    from dbt.context.providers import RuntimeDatabaseWrapper
    from dbt.cli.main import dbtRunner
    from dbt.clients.jinja import MacroGenerator
    from dbt.contracts.graph.nodes import Macro
    from dbt.node_types import NodeType
    from overseas_cdc.contracts import ContractError, strict_json
    from overseas_cdc.remote_jobs import canonical
    from job_workflow_candidate.release import SourceScope
    from job_workflow_candidate.read_context import read_workflow_context
    import job_workflow_candidate.read_context as read_module
    from overseas_cdc.databricks_rest import DatabricksRestClient
    from test_job_workflow_read_context import running_fixture
    import job_workflow_candidate.stage_input as workflow_bridge
    from test_job_workflow import fixture as workflow_fixture
    from overseas_cdc.dbt_stage_input import MODEL_PREFIXES
    from overseas_cdc.dbt_load_plan import build_load_plan
    from overseas_cdc.remote_release import RemoteWriteGuard
    from overseas_cdc.mysql_run_store import MySQLRunStore
    from overseas_cdc.dbt_release import PARAMETERS
    from test_dbt_release import fixture as release_fixture
    from test_dbt_load_plan import fixture
    from test_mysql_run_store import SqlShapeConnection

    cases = []
    def record(name, checks, **extra):
        cases.append(dict(id=name, status='PASS' if all(checks.values()) else 'FAIL', checks=checks, **extra))
    def rejected(call, expected):
        try:
            call()
        except Exception as exc:
            return expected in str(exc)
        return False

    with zipfile.ZipFile(args.wheel) as wheel:
        names = wheel.namelist()
        source_map = {}
        for name in names:
            if name.startswith(('overseas_cdc/', 'job_workflow_candidate/')):
                source_map[name] = ROOT/'templates/databricks'/name
            elif name.startswith('dbt/'):
                source_map[name] = PACKAGE/name
        record('wheel_exact_source_and_installed_payload', dict(
            installed_payload_matches_source=all((installed/name).read_bytes() == path.read_bytes() == wheel.read(name)
                                                 for name, path in source_map.items()),
            complete_content_modules={name for name in source_map if name.startswith('overseas_cdc/')} ==
                                     {'overseas_cdc/'+p.name for p in (ROOT/'templates/databricks/overseas_cdc').glob('*.py')},
            complete_workflow_modules={name for name in source_map if name.startswith('job_workflow_candidate/')} ==
                {'job_workflow_candidate/'+p.name for p in (ROOT/'templates/databricks/job_workflow_candidate').glob('*.py')},
            independent_plugin_present='dbt/adapters/overseas_cdc_candidate/impl.py' in source_map,
            no_stock_adapter_overwrite=not any(n.startswith('dbt/adapters/databricks/') for n in names),
            blocking_tests_packaged=all('dbt/include/overseas_cdc_candidate/example_project/tests/'+n+'.sql' in names
                for n in ['ods_hour_contract','ods_event_contract','warehouse_key_contract','warehouse_event_contract']),
            both_models_packaged=all('dbt/include/overseas_cdc_candidate/example_project/models/'+m+'.sql' in names
                                     for m in ['ods_binlog','ods_warehouse'])))
    credentials_class = FACTORY.load_plugin('overseas_cdc_candidate')
    stock = FACTORY.get_adapter_class_by_name('databricks')
    credentials = credentials_class(database='c', schema='s', host='offline.invalid',
                                     http_path='/sql/1.0/warehouses/offline', token='OFFLINE_NOT_A_SECRET')
    config = SimpleNamespace(credentials=credentials, quoting={}, log_cache_events=False, flags={})
    adapter = CdcCandidateAdapter(config, multiprocessing.get_context('spawn'))
    wrapper = RuntimeDatabaseWrapper(adapter, None)
    record('real_plugin_factory_and_available_wrapper', dict(
        real_adapter_class=FACTORY.get_adapter_class_by_name('overseas_cdc_candidate') is CdcCandidateAdapter,
        stock_unchanged=stock is DatabricksAdapter and stock.type() == 'databricks',
        separate_type=adapter.type() == credentials.type == 'overseas_cdc_candidate',
        registration_matches_distribution=importlib.import_module('dbt.adapters.overseas_cdc_candidate.__version__').version == importlib.metadata.version('dbt-overseas-cdc-candidate'),
        hydration_exposed=callable(wrapper.cdc_hydrate_stage),
        prewrite_exposed=callable(wrapper.cdc_prewrite_content),
        installed_module_loaded=Path(impl.__file__).resolve().is_relative_to(installed),
        installed_workflow_bridge_loaded=Path(workflow_bridge.__file__).resolve().is_relative_to(installed),
        installed_read_context_loaded=Path(read_module.__file__).resolve().is_relative_to(installed)),
        adapter_type=adapter.type())

    counters = {'runtime':0, 'api':0, 'lease':0}
    current = {}
    def cli_for(context):
        frozen = context['independent_inputs']['frozen']
        model=context['workflow_release'].source_for_task(context['task_key'])[1] if 'workflow_release' in context else context['guard'].release.model
        return dict(frozen.binding.job_parameters(), cdc_load_model=model,
                    cdc_parent_run_id='100', cdc_task_run_id='101')
    def make_context(model='ods_binlog', **options):
        inputs = fixture(**options)
        release, _, _, remote = release_fixture()
        release = replace(release, model=model)
        f = inputs['frozen']
        inputs['frozen'] = replace(f, binding=replace(f.binding, release_digest=release.digest))
        b = inputs['frozen'].binding
        remote['job_parameters'] = b.job_parameters()
        remote['tasks'][0]['dbt_task'] = release.dbt_spec()
        remote['tasks'][0]['resolved_values']['dbt_task']['commands'] = release.commands(b,100,101)
        db = SqlShapeConnection()
        store = MySQLRunStore(db)
        store.bind_and_lease(b)
        store.record_run(b.digest,100)
        class Client:
            def inspect(self, *a, **kw):
                counters['api'] += 1
                return remote
        original = store.assert_prewrite_owner
        def owner(*a):
            counters['lease'] += 1
            return original(*a)
        store.assert_prewrite_owner = owner
        guard = RemoteWriteGuard(release=release, store=store, client=Client(),
                                 request=f.request, directories=inputs['directories'])
        source = 'u' if options.get('multi') else 't'
        return dict(raw=build_load_plan(**inputs), independent_inputs=inputs, guard=guard, source_table=source), db

    def make_workflow_context(model, source_name, **options):
        inputs = fixture(multi=True, **options)
        frozen = inputs['frozen']; document = strict_json(frozen.config_bytes)
        sources = tuple(sorted((SourceScope(document['instance'], document['database'], entry['source_table'],
            entry['ods_table'], entry['dwd_table']) for entry in document['tables']), key=lambda source: source.key))
        release = replace(workflow_fixture(), sources=sources)
        inputs['frozen'] = replace(frozen, binding=replace(frozen.binding, release_digest=release.digest))
        source = next(s for s in sources if s.source_table == source_name)
        # Actual read-context path, synthetic GET transport; no direct task scope
        # injection into the adapter. Production runtime services remain UNWIRED.
        remote, task_run_id = running_fixture(release, inputs['frozen'].binding, source.task_key(model), unstarted=model=='ods_binlog')
        selected = next(t for t in remote['tasks'] if t.get('run_id')==task_run_id)
        # This validator's fixed wrapper CLI is 100/101 for every isolated case.
        old_id=selected['run_id']; selected['run_id']=101
        for task in remote['tasks']:
            if task is not selected and task.get('run_id')==101:task['run_id']=old_id
            run=task.get('run_id')
            if run is not None and 'resolved_values' in task:
                kind='spark_python_task' if task['task_key']=='schema_evolve' else 'dbt_task'
                if kind=='spark_python_task':
                    task['resolved_values']={kind:dict(parameters=[canonical(inputs['frozen'].binding.job_parameters()),'--job-run-id','100','--task-run-id',str(run)])}
                else:
                    _,m=release.source_for_task(task['task_key'])
                    values=dict(inputs['frozen'].binding.job_parameters(),cdc_load_model=m,cdc_parent_run_id='100',cdc_task_run_id=str(run))
                    payload=canonical(values).replace("'", "'\"'\"'")
                    task['resolved_values']={kind:dict(commands=['dbt build --select '+m+' --indirect-selection eager --vars '+"'"+payload+"'"])}
        def reads(method,path,payload):
            if method!='GET':raise AssertionError('workflow read candidate cannot submit/write')
            if path=='/api/2.2/jobs/get':return dict(job_id=release.job_id,settings=release.settings())
            if path=='/api/2.2/jobs/runs/get':return deepcopy(remote)
            raise AssertionError('unexpected workflow read API')
        client=DatabricksRestClient(host=release.databricks_host,workspace_id=release.workspace_id,job_id=release.job_id,
            settings_digest=sha256(canonical(release.settings()).encode()).hexdigest(),authenticate=lambda: {},transport=reads)
        return read_workflow_context(client=client,release=release,raw=build_load_plan(**inputs),independent_inputs=inputs,
                                     parent_run_id=100,task_run_id=101)

    context, db = make_context()
    try:
        cli = cli_for(context)
        record('default_runtime_refuses_hydration_and_prewrite', dict(
            hydrate_unwired=rejected(lambda: wrapper.cdc_hydrate_stage(cli), 'runtime registry UNWIRED'),
            prewrite_unwired=rejected(lambda: wrapper.cdc_prewrite_content(cli, {}, '`c`.`s`.`ods`', 'SELECT 1'), 'runtime registry UNWIRED'),
            no_api_or_lease=counters['api'] == counters['lease'] == 0))
        record('caller_extra_sql_target_flags_backend_refused', dict(
            all_refused=all(rejected(lambda change=change: wrapper.cdc_hydrate_stage(dict(cli,**change)), 'exact fixed CLI')
                            for change in [dict(cdc_select_sql='SELECT 1'), dict(cdc_target_table='c.s.ods'),
                                           dict(approved=True), dict(runtime_module='attacker')]),
            no_api_or_lease=counters['api'] == counters['lease'] == 0))
    finally:
        db.db.close()

    @contextmanager
    def synthetic_runtime(cli):
        # ONLY validator instrumentation: not registered by env/CLI or shipped runtime.
        counters['runtime'] += 1
        yield current['context']

    profiles = out/'profiles'
    profiles.mkdir(exist_ok=True)
    (profiles/'profiles.yml').write_text("""databricks_cdc:
  target: offline
  outputs:
    offline:
      type: overseas_cdc_candidate
      catalog: c
      schema: default_schema
      host: offline.invalid
      http_path: /sql/1.0/warehouses/offline
      token: OFFLINE_NOT_A_SECRET
      threads: 1
""", encoding='utf-8')
    project = installed/'dbt/include/overseas_cdc_candidate/example_project'
    for label, model, options in [('nonempty','ods_binlog',{}), ('empty','ods_binlog',{'empty':True}),
                                  ('mixed_transient','ods_binlog',{'mixed':True,'transient':True}),
                                  ('multi','ods_binlog',{'multi':True}), ('warehouse','ods_warehouse',{}),
                                  ('workflow_t','ods_binlog',{}), ('workflow_u','ods_binlog',{'mixed':True,'transient':True}),
                                  ('workflow_t_warehouse','ods_warehouse',{}), ('workflow_u_warehouse','ods_warehouse',{'empty':True})]:
        workflow = label.startswith('workflow_')
        source_name = label.split('_')[1] if workflow else None
        if workflow:
            context, db = make_workflow_context(model,source_name,**options), None
        else:
            context, db = make_context(model,**options)
        current['context'] = context
        cli = cli_for(context)
        before = dict(counters)
        try:
            with patch.object(impl, 'services', synthetic_runtime):
                variables = wrapper.cdc_hydrate_stage(cli)
                directory = out/('compile_'+label+'_'+model)
                argv = ['--no-send-anonymous-usage-stats','--no-partial-parse','--no-populate-cache','compile',
                        '--project-dir',str(project),'--profiles-dir',str(profiles),'--target-path',str(directory),
                        '--log-path',str(directory/'logs'),'--vars',json.dumps(cli),
                        '--no-introspect','--select',model,'--indirect-selection','eager']
                result = dbtRunner().invoke(argv)
                checks = dict(real_dbt_compile_success=result.success, no_caller_sql_or_target=not {'cdc_select_sql','cdc_target_table'} & set(cli),
                              runtime_called=counters['runtime'] > before['runtime'], baseline_false=variables['cdc_full_history_confirmed'] is False,
                              no_remote_calls_during_compile=counters['api'] == before['api'] and counters['lease'] == before['lease'])
                artifacts = {}
                if result.success:
                    raw = (directory/'manifest.json').read_bytes()
                    manifest = json.loads(raw)
                    node = manifest['nodes']['model.databricks_cdc.'+model]
                    checks['complete_hydrated_sql'] = node['compiled_code'].strip() == MODEL_PREFIXES[model]+variables['cdc_select_sql']
                    checks['fixed_relation'] = '.'.join(node[k] for k in ['database','schema','alias']) == variables['cdc_target_table']
                    result_raw = (directory/'run_results.json').read_bytes()
                    run_results = json.loads(result_raw)
                    tests = ['ods_hour_contract','ods_event_contract'] if model == 'ods_binlog' else ['warehouse_key_contract','warehouse_event_contract']
                    test_ids = {'test.databricks_cdc.'+n for n in tests}
                    model_id = 'model.databricks_cdc.'+model
                    actual_tests = {k for k,n in manifest['nodes'].items() if n['resource_type']=='test'}
                    checks['exact_scoped_blocking_test_nodes'] = actual_tests == test_ids
                    checks['exact_selected_model_and_tests'] = {n['unique_id'] for n in run_results['results']} == {model_id,*test_ids}
                    checks['blocking_severity_and_model_dependencies'] = all(
                        manifest['nodes'][k]['config']['severity']=='error' and
                        manifest['nodes'][k]['depends_on']['nodes']==[model_id] for k in test_ids)
                    rendered = '.'.join('`'+p+'`' for p in variables['cdc_target_table'].split('.'))
                    checks['test_sql_hydrated_target_and_primary_keys'] = all(
                        rendered in manifest['nodes'][k].get('compiled_code','') and
                        '{{' not in manifest['nodes'][k].get('compiled_code','') for k in test_ids)
                    key_test = 'test.databricks_cdc.'+('ods_event_contract' if model=='ods_binlog' else 'warehouse_key_contract')
                    checks['test_sql_contains_all_fixed_keys'] = all('`'+key+'`' in manifest['nodes'][key_test]['compiled_code'] for key in variables['cdc_primary_keys'])
                    checks['hour_tests_bind_fixed_hour'] = model!='ods_binlog' or all(variables['cdc_hour'] in manifest['nodes'][k]['compiled_code'] for k in test_ids)
                    artifacts['manifest_sha256'] = sha256(raw).hexdigest()
                    artifacts['run_results_sha256'] = sha256(result_raw).hexdigest()
                record('installed_plugin_dbt_compile_'+label, checks, command='compile_'+label, model=model, **artifacts)
                relation = '.'.join('`'+v+'`' for v in variables['cdc_target_table'].split('.'))
                sql = MODEL_PREFIXES[model]+variables['cdc_select_sql']
                before_prewrite = dict(counters)
                refused = rejected(lambda: wrapper.cdc_prewrite_content(cli, variables, relation, sql), 'write authorization UNWIRED')
                record('installed_prewrite_content_never_grants_'+label, dict(
                    explicit_refusal=refused, original_remote_checked=counters['api'] == before_prewrite['api']+(0 if workflow else 1),
                    lease_checked=counters['lease'] == before_prewrite['lease']+(0 if workflow else 1),
                    workflow_content_not_live_authority=(not workflow or 'guard' not in context)))
        finally:
            if db is not None: db.db.close()
    context, db = make_context()
    current['context'] = context
    cli = cli_for(context)
    try:
        with patch.object(impl, 'services', synthetic_runtime):
            variables = wrapper.cdc_hydrate_stage(cli)
            sql = MODEL_PREFIXES['ods_binlog']+variables['cdc_select_sql']
            relation = '.'.join('`'+v+'`' for v in variables['cdc_target_table'].split('.'))
            before = dict(counters)
            refused = rejected(lambda: wrapper.cdc_prewrite_content(cli,dict(variables,approved=True),relation,sql),
                               'complete actual dbt vars differ')
            record('actual_wrapper_extra_vars_fail_before_remote', dict(refused=refused,
                   no_api=counters['api'] == before['api'], no_lease=counters['lease'] == before['lease']))
            db.db.execute('UPDATE cdc_cloud_target_lease SET owner_binding=NULL')
            before = dict(counters)
            refused = rejected(lambda: wrapper.cdc_prewrite_content(cli,variables,relation,sql), 'lease')
            record('actual_wrapper_lost_lease_never_grants', dict(refused=refused,
                   remote_rechecked=counters['api'] == before['api']+1,
                   lease_rechecked=counters['lease'] == before['lease']+1))
    finally:
        db.db.close()

    context = make_workflow_context('ods_binlog','u')
    current['context'] = context; cli = cli_for(context); before = dict(counters)
    with patch.object(impl, 'services', synthetic_runtime):
        variables = wrapper.cdc_hydrate_stage(cli)
        relation = '.'.join('`'+v+'`' for v in variables['cdc_target_table'].split('.'))
        sql = MODEL_PREFIXES['ods_binlog']+variables['cdc_select_sql']
        record('installed_workflow_exact_prewrite_content_mutations_refused', dict(
            extra_vars=rejected(lambda: wrapper.cdc_prewrite_content(cli,dict(variables,approved=True),relation,sql),'complete actual workflow vars differ'),
            foreign_relation=rejected(lambda: wrapper.cdc_prewrite_content(cli,variables,'`c`.`s`.`foreign`',sql),'exact scoped workflow relation'),
            sql_suffix=rejected(lambda: wrapper.cdc_prewrite_content(cli,variables,relation,sql+'; SELECT 1'),'complete'),
            no_live_api_or_lease=counters['api']==before['api'] and counters['lease']==before['lease']))
        changed = deepcopy(context); changed['task_key']='schema_evolve';current['context']=changed
        bad_task=rejected(lambda: wrapper.cdc_hydrate_stage(cli),'task')
        current['context']=make_workflow_context('ods_warehouse','t')
        foreign_stage=rejected(lambda: wrapper.cdc_hydrate_stage(cli),'CLI identities')
        changed=deepcopy(context);document=strict_json(changed['raw'])
        document['stages'][0]['variables']['cdc_select_sql']='SELECT 1';changed['raw']=canonical(document).encode()
        current['context']=changed
        rehashed=rejected(lambda: wrapper.cdc_hydrate_stage(cli),'load plan')
        record('installed_workflow_foreign_task_stage_rehashed_plan_refused',dict(
            foreign_task=bad_task,foreign_stage=foreign_stage,rehashed_sql=rehashed,
            no_live_api_or_lease=counters['api']==before['api'] and counters['lease']==before['lease']))

    # Execute the installed example materialization with actual dbt MacroGenerator.
    # No statement callable may be invoked; even a synthetic hook returning cannot
    # make this explicitly non-writing candidate silently finish successfully.
    for returning in [False, True]:
        context, db = make_context()
        current['context'] = context
        cli = cli_for(context)
        boundaries = []
        try:
            with patch.object(impl, 'services', synthetic_runtime):
                variables = wrapper.cdc_hydrate_stage(cli)
                parts = variables['cdc_target_table'].split('.')
                this = adapter.Relation.create(database=parts[0], schema=parts[1], identifier=parts[2])
                used = wrapper
                if returning:
                    used = SimpleNamespace(cdc_hydrate_stage=lambda values: variables,
                                           cdc_prewrite_content=lambda *a: boundaries.append('synthetic_hook_returned'))
                def forbidden_statement(*a, **kw):
                    boundaries.append('SQL_STATEMENT')
                    raise RuntimeError('SQL forbidden')
                def fail(text):
                    raise ContractError(text)
                ctx = dict(adapter=used, this=this, sql=MODEL_PREFIXES['ods_binlog']+variables['cdc_select_sql'],
                           var=lambda name: cli[name], exceptions=SimpleNamespace(raise_compiler_error=fail),
                           statement=forbidden_statement)
                macro = MacroGenerator(Macro(name='materialization_cdc_replace_overseas_cdc_candidate',
                    resource_type=NodeType.Macro, package_name='databricks_cdc', path='macros/cdc_replace.sql',
                    original_file_path='macros/cdc_replace.sql',
                    unique_id='macro.databricks_cdc.materialization_cdc_replace_overseas_cdc_candidate',
                    macro_sql=(project/'macros/cdc_replace.sql').read_text(encoding='utf-8')), ctx)
                expected = 'candidate materialization cannot authorize' if returning else 'adapter write authorization UNWIRED'
                refused = rejected(lambda: macro(), expected)
                record('installed_materialization_'+('returning_hook_still_refused' if returning else 'adapter_refusal_propagated'),
                       dict(refused=refused, no_sql='SQL_STATEMENT' not in boundaries,
                            returning_hook_reached=(not returning or 'synthetic_hook_returned' in boundaries)),
                       statement_boundaries=boundaries)
        finally:
            db.db.close()

    context, db = make_context()
    try:
        cli = cli_for(context)
        directory = out/'compile_default_unwired'
        result = dbtRunner().invoke(['--no-send-anonymous-usage-stats','--no-partial-parse', 'compile',
                   '--project-dir',str(project),'--profiles-dir',str(profiles),'--target-path',str(directory),
                   '--log-path',str(directory/'logs'),'--vars',json.dumps(cli),'--no-introspect','--select','ods_binlog'])
        error = str(result.exception or '')
        if result.result:
            error += str(result.result)
        record('real_dbt_default_project_rejects_unwired_hydration', dict(
            compile_refused=result.success is False, explicit_unwired_reason='runtime registry UNWIRED' in error))
    finally:
        db.db.close()

    import inspect
    import overseas_cdc.approved_runtime_candidate as registry_module
    import overseas_cdc.schema_capture_candidate as capture_module
    import overseas_cdc.input_publication_candidate as input_module
    record('default_runtime_restored_after_synthetic_compile', dict(
        original_factory_restored=impl.services is not synthetic_runtime,
        fixed_registry_imported_from_independent_install=Path(registry_module.__file__).resolve()==installed/'overseas_cdc/approved_runtime_candidate.py',
        fixed_registry_no_percall_approval_override=list(inspect.signature(registry_module.ApprovedRuntimeRegistry.services).parameters)==['self','deployment_digest'],
        pinned_capture_imported_from_independent_install=Path(capture_module.__file__).resolve()==installed/'overseas_cdc/schema_capture_candidate.py',
        pinned_capture_no_publish_or_overrides=not hasattr(capture_module.PinnedSchemaCaptureCandidate,'capture_and_publish') and list(inspect.signature(capture_module.PinnedSchemaCaptureCandidate.capture).parameters)==['self','request','config_bytes','readiness_bytes'],
        input_publisher_imported_from_independent_install=Path(input_module.__file__).resolve()==installed/'overseas_cdc/input_publication_candidate.py',
        input_publisher_no_authority_or_percall_override=not hasattr(input_module.S3InputPublisherCandidate,'capture_and_publish') and list(inspect.signature(input_module.S3InputPublisherCandidate.publish).parameters)==['self','frozen'],
        no_network=not attempts))
    report = dict(executed_at=datetime.now(timezone.utc).isoformat(), scope=SCOPE,
                  status='PASS' if cases and all(c['status']=='PASS' for c in cases) and not attempts else 'FAIL',
                  environment='INSTALLED_LOCAL_WHEEL_SYNTHETIC_RUNTIME_NOT_CLOUD', network_attempts=len(attempts),
                  versions={n:importlib.metadata.version(n) for n in ['dbt-core','dbt-databricks','dbt-overseas-cdc-candidate']},
                  cases=cases, wheel_sha256=sha256(args.wheel.read_bytes()).hexdigest(), counters=counters,
                  source_sha256={p.relative_to(ROOT).as_posix():sha256(p.read_bytes()).hexdigest() for p in source_paths()},
                  not_proven=['Trusted runtime/bootstrap/input authenticity', 'Stock Job dbt Task compatibility with custom profile/plugin',
                              'Production model/materialization integration', 'Physical SQL/fencing/baseline/barriers/quality/publication',
                              'Cloud/Databricks/S3/MySQL G1-G10 acceptance'])
    # Freeze wheel as an additional content fixture, not an approval receipt.
    (out/args.wheel.name).write_bytes(args.wheel.read_bytes())
    report['fixture_sha256'] = {args.wheel.name:report['wheel_sha256']}
    (out/'dbt_adapter_offline_result.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    print(json.dumps({k:v for k,v in report.items() if k not in ['source_sha256','cases']},ensure_ascii=False))
    return 0 if report['status']=='PASS' else 1


if __name__ == '__main__':
    sys.exit(main())
