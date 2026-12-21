"""Workflow content and synthetic artifact tests; NEVER Cloud or SQL evidence."""
from copy import deepcopy
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
import shlex
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from job_workflow_candidate.release import SourceScope, WorkflowRelease
from overseas_cdc.contracts import ContractError
from overseas_cdc.dbt_release import PARAMETERS
from overseas_cdc.dbt_quality import LOCAL_MODELS
from overseas_cdc.remote_jobs import canonical
from test_remote_jobs import binding as base_binding


def fixture():
    sources=(SourceScope('i','d','t','c.s.ods','c.s.cur'),SourceScope('i','d','u','c.s.ods_u','c.s.cur_u'))
    return WorkflowRelease('us-east-1',1,42,'https://github.com/example/private-cdc','gitHub','1'*40,
        'approved-command-compute','approved-schema-compute','approved-sp','https://offline.invalid',
        '0123456789abcdef','c','s',sources)


def artifacts(release,source,model,run=100,task=101):
    b=base_binding(release_digest=release.digest,target_tables=release.targets)
    node_id='model.databricks_cdc.'+model
    target=source.ods_target if model=='ods_binlog' else source.warehouse_target
    parts=target.split('.')
    meta=dict(invocation_id='aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa',dbt_version='1.10.15')
    manifest=dict(metadata=dict(meta,dbt_schema_version='https://schemas.getdbt.com/dbt/manifest/v12.json'),
        nodes={node_id:dict(unique_id=node_id,resource_type='model',database=parts[0],schema=parts[1],alias=parts[2])})
    results=dict(metadata=dict(meta,dbt_schema_version='https://schemas.getdbt.com/dbt/run-results/v6.json'),
        args=dict(which='build',vars=dict(b.job_parameters(),cdc_load_model=model,cdc_parent_run_id=str(run),cdc_task_run_id=str(task))),
        results=[dict(unique_id=node_id,status='success')])
    for name in LOCAL_MODELS[model]:
        key='test.databricks_cdc.'+name
        manifest['nodes'][key]=dict(unique_id=key,resource_type='test',config=dict(severity='error'),depends_on=dict(nodes=[node_id]))
        results['results'].append(dict(unique_id=key,status='pass',failures=0))
    return b,manifest,results


def completed_fixture(release):
    """Synthetic SDK-shaped observation, not a live run or schema proof."""
    from uuid import UUID
    b=base_binding(release_digest=release.digest,target_tables=release.targets)
    remote=dict(run_id=100,job_id=b.job_id,attempt_number=0,original_attempt_run_id=100,
        run_type='JOB_RUN',trigger='ONE_TIME',repair_history=[],job_parameters=[dict(name=k,value=v) for k,v in b.job_parameters().items()],
        git_source=dict(git_url=release.git_url,git_provider=release.git_provider,git_commit=release.git_commit,
            git_snapshot=dict(used_commit=release.git_commit)),state=dict(life_cycle_state='TERMINATED',result_state='SUCCESS'),tasks=[])
    pairs={}
    for index,spec in enumerate(release.tasks()):
        key=spec['task_key'];run=101+index
        task={k:deepcopy(v) for k,v in spec.items() if k not in ('max_retries','retry_on_timeout')}
        task.update(run_id=run,attempt_number=0,state=dict(life_cycle_state='TERMINATED',result_state='SUCCESS'))
        if key=='schema_evolve':
            task['resolved_values']=dict(spark_python_task=dict(parameters=[canonical(b.job_parameters()),'--job-run-id','100','--task-run-id',str(run)]))
        else:
            source,model=release.source_for_task(key)
            _,m,r=artifacts(release,source,model,run=100,task=run)
            for data in (m,r):data['metadata']['invocation_id']=str(UUID(int=run))
            pairs[key]=(canonical(m).encode(),canonical(r).encode())
            values=dict(b.job_parameters(),cdc_load_model=model,cdc_parent_run_id='100',cdc_task_run_id=str(run))
            payload=canonical(values).replace("'", "'\"'\"'")
            task['resolved_values']=dict(dbt_task=dict(commands=['dbt build --select '+model+' --indirect-selection eager --vars '+"'"+payload+"'"]))
        remote['tasks'].append(task)
    return b,remote,pairs


class JobWorkflowTest(unittest.TestCase):
    def setUp(self):self.release=fixture()

    def test_adapter_library_pin_is_explicit_in_release_bytes_and_digest(self):
        document=self.release.document()
        self.assertEqual(document['adapter_version'],'0.1.43')
        for task in self.release.tasks()[1:]:
            self.assertIn({'pypi':{'package':'dbt-overseas-cdc-candidate=='+document['adapter_version']}},task['libraries'])
        for version in ['0.1.2','0.1.3','latest',None,True]:
            with self.assertRaises(ContractError):replace(self.release,adapter_version=version)
        old=dict(document);old.pop('adapter_version');raw=canonical(old).encode()
        self.assertNotEqual(sha256(raw).hexdigest(),self.release.digest)
        with self.assertRaises(ContractError):WorkflowRelease.from_bytes(raw,sha256(raw).hexdigest())

    def test_all_ods_blocking_builds_precede_every_warehouse(self):
        tasks=self.release.tasks();self.assertEqual(len(tasks),5)
        ods={s.task_key('ods_binlog') for s in self.release.sources}
        self.assertEqual(tasks[0]['task_key'],'schema_evolve')
        self.assertNotIn('depends_on',tasks[0])
        for task in tasks[1:]:
            source,model=self.release.source_for_task(task['task_key'])
            deps={d['task_key'] for d in task['depends_on']}
            self.assertEqual(deps,{'schema_evolve'} if model=='ods_binlog' else ods)
            self.assertEqual(task['run_if'],'ALL_SUCCESS')
            self.assertEqual(task['max_retries'],0)
            self.assertIs(task['retry_on_timeout'],False)

    def test_fixed_cli_no_source_sql_target_or_approval(self):
        for task in self.release.tasks()[1:]:
            argv=shlex.split(task['dbt_task']['commands'][0])
            self.assertEqual(argv[:3],['dbt','build','--select'])
            from overseas_cdc.contracts import strict_json
            vars=strict_json(argv[-1]);self.assertEqual(set(vars),{*PARAMETERS,'cdc_load_model','cdc_parent_run_id','cdc_task_run_id'})
            self.assertEqual(vars['cdc_parent_run_id'],'{{job.run_id}}')
            self.assertEqual(vars['cdc_task_run_id'],'{{task.run_id}}')
            self.assertIn('--indirect-selection',argv)
            self.assertNotIn('warehouse_id',task['dbt_task'])
            self.assertEqual(task['dbt_task']['profiles_directory'],self.release.profiles_directory)

    def test_manual_profile_binds_warehouse_without_secret(self):
        profile=self.release.profile_bytes().decode()
        self.assertIn('type: overseas_cdc_candidate',profile)
        self.assertIn('/sql/1.0/warehouses/'+self.release.warehouse_id,profile)
        self.assertIn("env_var('DBT_ACCESS_TOKEN')",profile)
        self.assertIn('catalog: c',profile);self.assertIn('schema: s',profile)
        self.assertIn('host: https://offline.invalid',profile)
        self.assertNotIn('OFFLINE_TOKEN',profile)

    def test_bundle_requires_exact_dependencies_compute_pins_and_profile(self):
        self.release.validate_bundle(self.release.settings(),self.release.profile_bytes())
        for mutate in [lambda x:x.update(schedule={}),lambda x:x.update(max_concurrent_runs=True),
            lambda x:x['tasks'][-1].update(depends_on=x['tasks'][-1]['depends_on'][:1]),
            lambda x:x['tasks'][-1].update(run_if='ALL_DONE'),
            lambda x:x['tasks'][1].update(max_retries=1),
            lambda x:x['tasks'][1]['libraries'].pop(),
            lambda x:x['tasks'][1]['dbt_task'].update(warehouse_id=self.release.warehouse_id),
            lambda x:x['tasks'][0]['spark_python_task'].update(python_file='attacker.py')]:
            settings=self.release.settings();mutate(settings)
            with self.assertRaises(ContractError):self.release.validate_bundle(settings,self.release.profile_bytes())
        with self.assertRaises(ContractError):self.release.validate_bundle(self.release.settings(),b'caller profile')

    def test_source_alias_collisions_and_noncanonical_order_refused(self):
        s=self.release.sources[0]
        for sources in [(s,s),tuple(reversed(self.release.sources)),(s,replace(self.release.sources[1],ods_target=s.ods_target)),(),[s]]:
            with self.assertRaises(ContractError):replace(self.release,sources=sources)
        for value in ['C.s.ods','c.s.ods;DROP','c.s.cur',None]:
            with self.assertRaises(ContractError):replace(s,ods_target=value)

    def test_release_exact_serialization_not_self_authorization(self):
        raw=canonical(self.release.document()).encode()
        self.assertEqual(WorkflowRelease.from_bytes(raw,sha256(raw).hexdigest()),self.release)
        for raw in [b'{}',b' '+raw,canonical(dict(self.release.document(),approved=True)).encode(),canonical(dict(self.release.document(),sources=None)).encode()]:
            with self.assertRaises(ContractError):WorkflowRelease.from_bytes(raw,sha256(raw).hexdigest())

    def test_all_scoped_task_artifacts_target_and_build_tests(self):
        for source in self.release.sources:
            for model in LOCAL_MODELS:
                b,m,r=artifacts(self.release,source,model)
                proof=self.release.verify_task_artifacts(b,100,101,source.task_key(model),canonical(m).encode(),canonical(r).encode())
                self.assertEqual(proof['target'],source.ods_target if model=='ods_binlog' else source.warehouse_target)
                self.assertEqual(proof['scope'],'SCOPED_ARTIFACT_CONTENT_ONLY_NOT_AUTHENTICATED_OR_PUBLISHED')

    def test_foreign_source_artifacts_cannot_pass_global_target_allowlist(self):
        source,other=self.release.sources
        b,m,r=artifacts(self.release,other,'ods_binlog')
        with self.assertRaises(ContractError):self.release.verify_task_artifacts(b,100,101,source.task_key('ods_binlog'),canonical(m).encode(),canonical(r).encode())

    def test_task_artifacts_reject_warn_missing_skip_or_inconsistent_cli(self):
        source=self.release.sources[0];b,m,r=artifacts(self.release,source,'ods_binlog')
        key=source.task_key('ods_binlog')
        for change in [lambda x:x['results'].pop(),lambda x:x['results'][1].update(status='warn'),
            lambda x:x['results'][1].update(status='skipped'),lambda x:x['args'].update(which='compile'),
            lambda x:x['args']['vars'].update(approved=True),lambda x:x['args']['vars'].update(cdc_task_run_id='102')]:
            changed=deepcopy(r);change(changed)
            with self.assertRaises(ContractError):self.release.verify_task_artifacts(b,100,101,key,canonical(m).encode(),canonical(changed).encode())
        for change in [lambda x:x['nodes']['test.databricks_cdc.ods_hour_contract'].update(config=dict(severity='warn')),
            lambda x:x['nodes']['test.databricks_cdc.ods_hour_contract'].update(depends_on=dict(nodes=['model.foreign.t'])),
            lambda x:x.update(nodes=[]),lambda x:x['nodes']['test.databricks_cdc.ods_hour_contract'].update(config=None)]:
            changed=deepcopy(m);change(changed)
            with self.assertRaises(ContractError):self.release.verify_task_artifacts(b,100,101,key,canonical(changed).encode(),canonical(r).encode())

    def test_parent_task_binding_and_unknown_scope_refused(self):
        source=self.release.sources[0];b,m,r=artifacts(self.release,source,'ods_binlog')
        for args in [(b,100,100,source.task_key('ods_binlog')),(b,True,101,source.task_key('ods_binlog')),
            (b,100,101,'unknown'),(replace(b,release_digest='a'*64),100,101,source.task_key('ods_binlog'))]:
            with self.assertRaises(ContractError):self.release.verify_task_artifacts(*args,canonical(m).encode(),canonical(r).encode())

    def test_reserved_schema_entry_is_explicit_failure_not_local_worker(self):
        from job_workflow_candidate.schema_entry import main
        with self.assertRaisesRegex(RuntimeError,'UNWIRED'):main()
        raw=(Path(__file__).resolve().parents[1]/'job_workflow_candidate/schema_entry.py').read_text(encoding='utf-8')
        self.assertNotIn('worker --stage',raw);self.assertNotIn('subprocess',raw)

    def test_workflow_immutable_inputs_and_local_candidate_capacity(self):
        settings=self.release.settings();settings['tasks'].clear()
        self.assertEqual(len(self.release.tasks()),5)
        self.assertEqual(self.release.targets,('c.s.cur','c.s.cur_u','c.s.ods','c.s.ods_u'))
        with self.assertRaises(ContractError):replace(self.release,sources=tuple(SourceScope('i','d','t'+str(n),'c.s.o'+str(n),'c.s.w'+str(n)) for n in range(50)))


    def test_document_cannot_mutate_release_or_nested_sources(self):
        before=self.release.digest;document=self.release.document()
        document['sources'][0]['ods_target']='c.s.attacker'
        document['job_id']=99
        self.assertEqual(self.release.sources[0].ods_target,'c.s.ods')
        self.assertEqual(self.release.job_id,42);self.assertEqual(self.release.digest,before)

    def test_complete_run_content_requires_all_scoped_artifacts(self):
        b,r,a=completed_fixture(self.release)
        p=self.release.verify_completed_content(r,b,100,a)
        self.assertEqual(p['scope'],'COMPLETED_WORKFLOW_CONTENT_ONLY_NOT_AUTHENTICATED_OR_PUBLISHED')
        self.assertEqual(len(p['tasks']),4)
        again=deepcopy(r);again['tasks'].reverse()
        self.assertEqual(self.release.verify_completed_content(again,b,100,a)['tasks'],p['tasks'])

    def test_complete_run_refuses_missing_foreign_duplicate_task_or_id(self):
        b,r,a=completed_fixture(self.release)
        for change in [lambda x:x['tasks'].pop(),lambda x:x['tasks'].append(deepcopy(x['tasks'][0])),
            lambda x:x['tasks'][-1].update(task_key='foreign'),lambda x:x['tasks'][-1].update(task_key=x['tasks'][1]['task_key']),
            lambda x:x['tasks'][-1].update(run_id=x['tasks'][1]['run_id']),lambda x:x['tasks'][-1].update(run_id=100),
            lambda x:x['tasks'][-1].update(run_id=True),lambda x:x['tasks'][-1].update(run_id=2**63)]:
            changed=deepcopy(r);change(changed)
            with self.assertRaises(ContractError):self.release.verify_completed_content(changed,b,100,a)

    def test_complete_run_refuses_retry_repair_page_git_and_binding_drift(self):
        b,r,a=completed_fixture(self.release)
        for change in [lambda x:x.update(has_more=True),lambda x:x.update(next_page_token='next'),
            lambda x:x.pop('repair_history'),lambda x:x.update(repair_history=[{'type':'REPAIR'}]),
            lambda x:x.update(attempt_number=True),lambda x:x.update(original_attempt_run_id=99),
            lambda x:x.update(trigger='PERIODIC'),lambda x:x.update(overriding_parameters={}),
            lambda x:x['git_source']['git_snapshot'].update(used_commit='a'*40),
            lambda x:x['job_parameters'][0].update(value='foreign'),lambda x:x['tasks'][1].update(attempt_number=1)]:
            changed=deepcopy(r);change(changed)
            with self.assertRaises(ContractError):self.release.verify_completed_content(changed,b,100,a)
        for binding in [replace(b,release_digest='a'*64),replace(b,target_tables=('c.s.ods',))]:
            with self.assertRaises(ContractError):self.release.verify_completed_content(r,binding,100,a)

    def test_complete_run_refuses_weakened_dependency_compute_or_resolved_cli(self):
        b,r,a=completed_fixture(self.release)
        for change in [lambda x:x['tasks'][-1]['depends_on'].pop(),lambda x:x['tasks'][-1].update(run_if='ALL_DONE'),
            lambda x:x['tasks'][1]['libraries'].pop(),lambda x:x['tasks'][1].update(existing_cluster_id='foreign'),
            lambda x:x['tasks'][1].update(timeout_seconds=True),lambda x:x['tasks'][1].update(new_cluster={}),
            lambda x:x['tasks'][1].update(notebook_task={}),lambda x:x['tasks'][1].update(disabled=True),
            lambda x:x['tasks'][0]['spark_python_task'].update(python_file='attacker.py'),
            lambda x:x['tasks'][0]['resolved_values']['spark_python_task']['parameters'].pop(),
            lambda x:x['tasks'][1]['resolved_values']['dbt_task']['commands'].append('dbt run')]:
            changed=deepcopy(r);change(changed)
            with self.assertRaises(ContractError):self.release.verify_completed_content(changed,b,100,a)

    def test_complete_run_refuses_failed_skipped_cancelled_and_conflicting_state(self):
        b,r,a=completed_fixture(self.release)
        for target in ['parent','task']:
            for state in [dict(life_cycle_state='TERMINATED',result_state='FAILED'),dict(life_cycle_state='RUNNING'),
                dict(life_cycle_state='SKIPPED'),dict(life_cycle_state='TERMINATED',result_state='SUCCESS',user_cancelled_or_timedout=True)]:
                changed=deepcopy(r);obj=changed if target=='parent' else changed['tasks'][1];obj['state']=state
                with self.assertRaises(ContractError):self.release.verify_completed_content(changed,b,100,a)
            changed=deepcopy(r);obj=changed if target=='parent' else changed['tasks'][1]
            obj['status']=dict(state='TERMINATED',termination_details=dict(code='FAILED',type='FAILED'))
            with self.assertRaises(ContractError):self.release.verify_completed_content(changed,b,100,a)

    def test_complete_run_refuses_partial_foreign_replayed_or_warning_artifacts(self):
        from overseas_cdc.contracts import strict_json
        b,r,a=completed_fixture(self.release);keys=list(a)
        for changed in [{},dict(list(a.items())[:-1]),dict(a,foreign=a[keys[0]]),dict(a,**{keys[1]:a[keys[0]]})]:
            with self.assertRaises(ContractError):self.release.verify_completed_content(r,b,100,changed)
        for change in ['warn','version','invocation','invocation_alias']:
            changed=deepcopy(a);m=strict_json(changed[keys[1]][0]);result=strict_json(changed[keys[1]][1])
            if change=='warn':result['results'][1]['status']='warn'
            if change=='version':m['metadata']['dbt_version']=result['metadata']['dbt_version']='1.10.14'
            if change=='invocation':
                v=strict_json(a[keys[0]][0])['metadata']['invocation_id'];m['metadata']['invocation_id']=result['metadata']['invocation_id']=v
            if change=='invocation_alias':
                value='aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa'
                other_m=strict_json(changed[keys[0]][0]);other_r=strict_json(changed[keys[0]][1])
                for data in (other_m,other_r):data['metadata']['invocation_id']=value
                changed[keys[0]]=(canonical(other_m).encode(),canonical(other_r).encode())
                m['metadata']['invocation_id']=result['metadata']['invocation_id']=value.upper()
            changed[keys[1]]=(canonical(m).encode(),canonical(result).encode())
            with self.assertRaises(ContractError):self.release.verify_completed_content(r,b,100,changed)


if __name__ == '__main__':unittest.main()
