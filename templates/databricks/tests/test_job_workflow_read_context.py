"""Synthetic REST task lookup, never Cloud/authentication/write evidence."""
from copy import deepcopy
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError, strict_json
from overseas_cdc.remote_jobs import canonical
from overseas_cdc.databricks_rest import DatabricksRestClient
from job_workflow_candidate.read_context import read_workflow_context, inspect_running_task_content
from job_workflow_candidate.stage_input import hydrate_workflow_stage
from test_job_workflow_stage import workflow_inputs
from test_job_workflow import completed_fixture


def running_fixture(release,binding,task_key,*,unstarted=True):
    _,remote,_=completed_fixture(release)
    remote['job_parameters']=[dict(name=k,value=v) for k,v in binding.job_parameters().items()]
    remote['state']=dict(life_cycle_state='RUNNING')
    # Rewrite every resolved command after replacing the complete binding.
    for task in remote['tasks']:
        run=task['run_id'];key=task['task_key'];kind='spark_python_task' if key=='schema_evolve' else 'dbt_task'
        if kind=='spark_python_task':
            task['resolved_values']={kind:dict(parameters=[canonical(binding.job_parameters()),'--job-run-id','100','--task-run-id',str(run)])}
        else:
            _,model=release.source_for_task(key)
            values=dict(binding.job_parameters(),cdc_load_model=model,cdc_parent_run_id='100',cdc_task_run_id=str(run))
            payload=canonical(values).replace("'", "'\"'\"'")
            task['resolved_values']={kind:dict(commands=['dbt build --select '+model+' --indirect-selection eager --vars '+"'"+payload+"'"])}
        if key==task_key:task['state']=dict(life_cycle_state='RUNNING');selected=run
        elif unstarted and key!='schema_evolve' and release.source_for_task(key)[1]=='ods_warehouse':
            # Simulate not-yet-started tasks without manufacturing run identities.
            for field in ('run_id','attempt_number','resolved_values'):task.pop(field,None)
            task['state']=dict(life_cycle_state='BLOCKED')
    return remote,selected


def read_inputs(model='ods_binlog',source='t'):
    h=workflow_inputs(model,source);binding=h['independent_inputs']['frozen'].binding
    remote,task=running_fixture(h['release'],binding,h['task_key'],unstarted=model=='ods_binlog')
    calls=[];release=h['release']
    def transport(method,path,payload):
        calls.append((method,path,deepcopy(payload)))
        if method!='GET':raise AssertionError('read-only lookup must never submit/write')
        if path=='/api/2.2/jobs/get':return dict(job_id=release.job_id,settings=release.settings())
        if path=='/api/2.2/jobs/runs/get':return deepcopy(remote)
        raise AssertionError('unexpected API')
    client=DatabricksRestClient(host=release.databricks_host,workspace_id=release.workspace_id,job_id=release.job_id,
        settings_digest=sha256(canonical(release.settings()).encode()).hexdigest(),authenticate=lambda: {},transport=transport)
    args=dict(client=client,release=release,raw=h['raw'],independent_inputs=h['independent_inputs'],parent_run_id=100,task_run_id=task)
    return args,remote,calls,h


class WorkflowReadContextTest(unittest.TestCase):
    def test_four_stages_selected_only_by_actual_task_run_lookup(self):
        for source in ('t','u'):
            for model in ('ods_binlog','ods_warehouse'):
                args,remote,calls,h=read_inputs(model,source);ctx=read_workflow_context(**args)
                self.assertEqual(ctx['task_key'],h['task_key'])
                self.assertEqual(set(ctx),{'raw','independent_inputs','workflow_release','task_key'})
                result=hydrate_workflow_stage(raw=ctx['raw'],independent_inputs=ctx['independent_inputs'],release=ctx['workflow_release'],
                    task_key=ctx['task_key'],run_id=100,task_run_id=args['task_run_id'])
                self.assertEqual(result['stage']['model'],model)
                self.assertEqual([c[0] for c in calls],['GET','GET'])
                self.assertEqual(calls[1][2],dict(run_id=100,include_history='true',include_resolved_values='true'))
                ctx['independent_inputs']['physical_targets']['c.s.ods']['table_type']='EXTERNAL'
                self.assertEqual(args['independent_inputs']['physical_targets']['c.s.ods']['table_type'],'MANAGED')

    def test_all_warehouse_predecessors_successful_not_only_its_source(self):
        args,remote,_,_=read_inputs('ods_warehouse','t')
        for key in ('schema_evolve',args['release'].sources[1].task_key('ods_binlog')):
            task=next(t for t in remote['tasks'] if t['task_key']==key);before=deepcopy(task)
            task['state']=dict(life_cycle_state='RUNNING')
            with self.assertRaisesRegex(ContractError,'all fixed predecessor'):read_workflow_context(**args)
            task.clear();task.update(before)

    def test_whole_settings_drift_and_partial_pages_refused(self):
        args,remote,calls,_=read_inputs();client=args['client'];original=client.transport
        def altered(method,path,payload):
            result=original(method,path,payload)
            if path.endswith('/get') and 'settings' in result:result['settings']['tasks'][1]['max_retries']=1
            return result
        client.transport=altered
        with self.assertRaisesRegex(ContractError,'Job definition'):read_workflow_context(**args)
        self.assertEqual(len(calls),1)
        client.transport=original;remote['has_more']=True
        with self.assertRaisesRegex(ContractError,'has_more'):read_workflow_context(**args)

    def test_invalid_frozen_inputs_fail_before_rest(self):
        args,_,calls,_=read_inputs();raw=strict_json(args['raw']);raw['stages'][0]['variables']['cdc_select_sql']='SELECT 1'
        args['raw']=canonical(raw).encode()
        with self.assertRaisesRegex(ContractError,'load plan'):read_workflow_context(**args)
        self.assertEqual(calls,[])

    def test_actual_identity_duplicate_foreign_or_missing_refused(self):
        for mutation in ('absent','duplicate','foreign_key','schema','boolean','same_parent'):
            args,remote,_,_=read_inputs()
            if mutation=='absent':args['task_run_id']=999
            elif mutation=='duplicate':remote['tasks'][2]['run_id']=remote['tasks'][1]['run_id']
            elif mutation=='foreign_key':remote['tasks'][1]['task_key']='foreign'
            elif mutation=='schema':args['task_run_id']=remote['tasks'][0]['run_id']
            elif mutation=='boolean':args['task_run_id']=True
            else:args['task_run_id']=100
            with self.subTest(mutation=mutation),self.assertRaises(ContractError):read_workflow_context(**args)

    def test_repaired_retried_git_trigger_or_binding_drift_refused(self):
        for change in [lambda r:r.pop('repair_history'),lambda r:r.update(repair_history=[{'type':'REPAIR'}]),
            lambda r:r.update(attempt_number=1),lambda r:r.update(original_attempt_run_id=99),
            lambda r:r['git_source']['git_snapshot'].update(used_commit='a'*40),lambda r:r.update(trigger='PERIODIC'),
            lambda r:r.update(overriding_parameters={}),lambda r:r['job_parameters'][0].update(value='foreign')]:
            args,remote,_,_=read_inputs();change(remote)
            with self.assertRaises(ContractError):read_workflow_context(**args)

    def test_selected_must_running_and_no_conflicting_state_or_cancellation(self):
        for change in [lambda t:t.update(state=dict(life_cycle_state='PENDING')),
            lambda t:t.update(state=dict(life_cycle_state='TERMINATED',result_state='SUCCESS')),
            lambda t:t.update(state=dict(life_cycle_state='RUNNING',user_cancelled_or_timedout=True)),
            lambda t:t.update(status=dict(state='PENDING')),
            lambda t:t.update(status=dict(state='RUNNING',termination_details=dict(code='SUCCESS',type='SUCCESS')))]:
            args,remote,_,_=read_inputs();task=next(t for t in remote['tasks'] if t.get('run_id')==args['task_run_id']);change(task)
            with self.assertRaises(ContractError):read_workflow_context(**args)

    def test_unstarted_identity_not_invented_or_unknown_state(self):
        for change in [lambda t:t.update(resolved_values={}),lambda t:t.update(attempt_number=0),
            lambda t:t.update(state=dict(life_cycle_state='RUNNING')),lambda t:t.update(state=dict(life_cycle_state='UNKNOWN'))]:
            args,remote,_,_=read_inputs();change(remote['tasks'][-1])
            with self.assertRaises(ContractError):read_workflow_context(**args)

    def test_whole_graph_compute_dependency_and_resolved_cli_refused(self):
        for change in [lambda r:r['tasks'].pop(),lambda r:r['tasks'][-1]['depends_on'].pop(),
            lambda r:r['tasks'][1].update(existing_cluster_id='foreign'),lambda r:r['tasks'][1]['libraries'].pop(),
            lambda r:r['tasks'][1]['resolved_values']['dbt_task']['commands'].append('dbt run'),
            lambda r:r['tasks'][-1].update(notebook_task={})]:
            args,remote,_,_=read_inputs();change(remote)
            with self.assertRaises(ContractError):read_workflow_context(**args)

    def test_fixed_client_scope_before_any_io_and_runtime_stays_unwired(self):
        for field,value in [('workspace_id',2),('job_id',43),('host','https://foreign.invalid'),('settings_digest','0'*64)]:
            args,_,calls,_=read_inputs();setattr(args['client'],field,value)
            with self.assertRaisesRegex(ContractError,'REST client differs'):read_workflow_context(**args)
            self.assertEqual(calls,[])
        from overseas_cdc.dbt_adapter_runtime import services
        with self.assertRaisesRegex(ContractError,'UNWIRED'):
            with services({}):self.fail('must not open default registry')

    def test_actual_parent_running_not_merely_active(self):
        for change in [lambda r:r.update(state=dict(life_cycle_state='PENDING')),
            lambda r:r.update(status=dict(state='PENDING'))]:
            args,remote,_,_=read_inputs();change(remote)
            with self.assertRaisesRegex(ContractError,'parent must be RUNNING'):read_workflow_context(**args)

    def test_full_paginated_run_read_and_unknown_extra_task_rejected(self):
        args,remote,calls,h=read_inputs();original=args['client'].transport
        def pages(method,path,payload):
            result=original(method,path,payload)
            if path=='/api/2.2/jobs/runs/get':
                if 'page_token' not in payload:result['tasks']=result['tasks'][:2];result['next_page_token']='next'
                else:
                    self.assertEqual(payload['page_token'],'next')
                    result['tasks']=result['tasks'][2:];result['job_parameters']=[];result['repair_history']=[]
            return result
        args['client'].transport=pages;context=read_workflow_context(**args)
        self.assertEqual(context['task_key'],h['task_key']);self.assertEqual(len(calls),3)
        remote['tasks'][-1]['task_key']='unknown'
        with self.assertRaises(ContractError):read_workflow_context(**args)

    def test_input_observation_changed_during_read_cannot_hydrate(self):
        args,_,calls,_=read_inputs();original=args['client'].transport
        def changed(method,path,payload):
            result=original(method,path,payload)
            if path=='/api/2.2/jobs/runs/get':args['independent_inputs']['physical_targets']['c.s.ods']['table_type']='EXTERNAL'
            return result
        args['client'].transport=changed
        with self.assertRaisesRegex(ContractError,'Managed'):read_workflow_context(**args)
        self.assertEqual(len(calls),2)

    def test_later_page_parent_override_cannot_be_hidden_by_first_page(self):
        for field,value in [('trigger','FILE_ARRIVAL'),('overriding_parameters',{}),
                            ('iterations',[]),('trigger_info',{'type':'FILE_ARRIVAL'})]:
            with self.subTest(field=field):
                args,remote,calls,h=read_inputs();original=args['client'].transport
                def pages(method,path,payload):
                    result=original(method,path,payload)
                    if path=='/api/2.2/jobs/runs/get':
                        if 'page_token' not in payload:
                            result['tasks']=result['tasks'][:2];result['next_page_token']='p2'
                        else:
                            result['tasks']=result['tasks'][2:];result['job_parameters']=[];result['repair_history']=[]
                            result[field]=value
                    return result
                args['client'].transport=pages
                with self.assertRaises(ContractError):read_workflow_context(**args)
                self.assertTrue(all(c[0]=='GET' for c in calls))
