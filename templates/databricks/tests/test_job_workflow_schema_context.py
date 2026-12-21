"""Pre-evolution A/V/C + actual schema lookup + real store SQL-shape; no DDL/Cloud."""
from copy import deepcopy
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError, strict_json
from overseas_cdc.remote_jobs import RunRecord, canonical
from overseas_cdc.databricks_rest import DatabricksRestClient
from overseas_cdc.mysql_run_store import MySQLRunStore
from overseas_cdc.schema_evolve import SYSTEM_COLUMNS,DWD_SYSTEM_COLUMNS
from job_workflow_candidate.schema_context import schema_stage_content,read_schema_context,WorkflowSchemaStartupGate
from job_workflow_candidate.read_context import inspect_running_task_content,inspect_running_schema_content
from test_job_workflow_stage import workflow_inputs
from test_job_workflow_read_context import running_fixture
from test_mysql_run_store import SqlShapeConnection


def schema_fixture():
    h=workflow_inputs(transient=True);f=h['independent_inputs']['frozen']
    # Pending first initialization has no existing/evolved Delta or load plan.
    value=strict_json(f.schema_bytes)
    for row in value['tables']:
        source=row['snapshot']['source'];source.update(version=2,evolved_version=0,
            target_columns_json=[],evolved_primary_keys=[],evolved_columns_json=[],evolved_table_comment=None)
    raw=canonical(value).encode();f=replace(f,schema_bytes=raw,binding=replace(f.binding,schema_snapshot_digest=sha256(raw).hexdigest()))
    remote,task=running_fixture(h['release'],f.binding,'schema_evolve')
    for t in remote['tasks']:
        if t['task_key']!='schema_evolve':
            for field in ('run_id','attempt_number','resolved_values'):t.pop(field,None)
            t['state']=dict(life_cycle_state='BLOCKED')
    calls=[];release=h['release']
    def transport(method,path,payload):
        calls.append((method,path,deepcopy(payload)))
        if method!='GET':raise AssertionError('schema context cannot submit or write')
        if path=='/api/2.2/jobs/get':return dict(job_id=release.job_id,settings=release.settings())
        if path=='/api/2.2/jobs/runs/get':return deepcopy(remote)
        raise AssertionError('unexpected API')
    client=DatabricksRestClient(host=release.databricks_host,workspace_id=release.workspace_id,job_id=release.job_id,
        settings_digest=sha256(canonical(release.settings()).encode()).hexdigest(),authenticate=lambda:{},transport=transport)
    return dict(client=client,release=release,frozen=f,directories=h['independent_inputs']['directories'],
        parent_run_id=100,task_run_id=task),remote,calls


class WorkflowSchemaContextTest(unittest.TestCase):
    def setUp(self):
        self.args,self.remote,self.calls=schema_fixture();self.f=self.args['frozen']
        self.db=SqlShapeConnection();self.addCleanup(self.db.db.close);self.store=MySQLRunStore(self.db)
        self.store.bind_and_lease(self.f.binding);self.seconds=0.;self.sleeps=[]
    def gate(self):
        return WorkflowSchemaStartupGate(release=self.args['release'],store=self.store,client=self.args['client'],
            frozen=self.f,directories=self.args['directories'])
    def poke(self,gate=None):return (gate or self.gate()).poke(binding=self.f.binding,run_id=100,task_run_id=self.args['task_run_id'])
    def snapshot(self):return (self.db.rows('SELECT * FROM cdc_cloud_run'),self.db.rows('SELECT * FROM cdc_cloud_target_lease'))
    def sleep(self,seconds):self.sleeps.append(seconds);self.seconds+=seconds
    def wait(self,gate=None,**kw):
        return (gate or self.gate()).wait(binding=self.f.binding,run_id=100,task_run_id=self.args['task_run_id'],
            timeout_seconds=3,poll_seconds=1,clock=lambda:self.seconds,sleep=kw.pop('sleep',self.sleep),**kw)
    def test_pre_evolution_all_sources_both_targets_no_physical_load_dependency(self):
        result=read_schema_context(**self.args);plan=result['schema_plan']
        self.assertEqual(result['proof']['task_key'],'schema_evolve');self.assertEqual(len(plan['stages']),2)
        for stage in plan['stages']:
            self.assertEqual(stage['fixed_version'],2);self.assertEqual(stage['snapshot']['source']['evolved_version'],0)
            self.assertEqual({c['column_name'] for c in stage['columns']},{'id','value','transient'})
            self.assertEqual([t['system_columns'] for t in stage['targets']],[SYSTEM_COLUMNS,DWD_SYSTEM_COLUMNS])
        self.assertEqual(sorted(t['target_table'] for s in plan['stages'] for t in s['targets']),list(self.args['release'].targets))
        self.assertEqual([c[0] for c in self.calls],['GET','GET'])
        self.assertEqual(self.calls[1][2],dict(run_id=100,include_history='true',include_resolved_values='true'))
        result['schema_plan']['stages'][0]['snapshot']['source']['columns_json'].clear()
        self.assertTrue(strict_json(self.f.schema_bytes)['tables'][0]['snapshot']['source']['columns_json'])
    def test_schema_and_dbt_scope_cannot_substitute(self):
        kwargs=dict(release=self.args['release'],binding=self.f.binding,parent_run_id=100,task_run_id=self.args['task_run_id'],remote=self.remote)
        self.assertEqual(inspect_running_schema_content(**kwargs)['task_key'],'schema_evolve')
        with self.assertRaises(ContractError):inspect_running_task_content(**kwargs)
        h=workflow_inputs();remote,task=running_fixture(h['release'],h['independent_inputs']['frozen'].binding,h['task_key'])
        with self.assertRaises(ContractError):inspect_running_schema_content(**dict(kwargs,binding=h['independent_inputs']['frozen'].binding,remote=remote,task_run_id=task))
    def test_invalid_independent_schema_binding_and_input_fail_before_http(self):
        changed=deepcopy(strict_json(self.f.schema_bytes));changed['tables'][0]['snapshot']['source']['version']=99
        malformed=replace(self.f,schema_bytes=canonical(changed).encode(),binding=replace(self.f.binding,schema_snapshot_digest=sha256(canonical(changed).encode()).hexdigest()))
        changed['tables'][0]['snapshot']['source']['primary_keys']=[]
        raw=canonical(changed).encode();bad=replace(self.f,schema_bytes=raw,binding=replace(self.f.binding,schema_snapshot_digest=sha256(raw).hexdigest()))
        for f in [bad,replace(self.f,binding=replace(self.f.binding,release_digest='f'*64))]:
            with self.assertRaises(ContractError):read_schema_context(**dict(self.args,frozen=f))
        self.assertEqual(self.calls,[])
        # A higher valid fixed V is content, not evidence that it is real/approved.
        self.assertEqual(schema_stage_content(frozen=malformed,directories=self.args['directories'],release=self.args['release'])['stages'][0]['fixed_version'],99)
    def test_directory_snapshot_drift_and_endpoint_refused_before_http(self):
        value=strict_json(self.f.readiness_bytes);value['directories'][0]['objects'][0][2]='replacement'
        raw=canonical(value).encode();f=replace(self.f,readiness_bytes=raw,binding=replace(self.f.binding,readiness_digest=sha256(raw).hexdigest()))
        with self.assertRaises(ContractError):read_schema_context(**dict(self.args,frozen=f))
        self.args['client'].host='https://foreign.invalid'
        with self.assertRaises(ContractError):read_schema_context(**self.args)
        self.assertEqual(self.calls,[])
    def test_invalid_actual_ids_before_http(self):
        for change in [dict(parent_run_id=True),dict(task_run_id=True),dict(task_run_id=100),dict(parent_run_id=2**63)]:
            with self.assertRaises(ContractError):read_schema_context(**dict(self.args,**change))
        self.assertEqual(self.calls,[])
    def test_complete_graph_exact_schema_cli_git_history_required(self):
        original=deepcopy(self.remote)
        for change in [lambda r:r['tasks'].pop(),lambda r:r['tasks'][0]['resolved_values']['spark_python_task']['parameters'].append('--approved'),
            lambda r:r['git_source'].update(git_commit='f'*40),lambda r:r.update(repair_history=[dict(type='REPAIR')]),
            lambda r:r['tasks'][0].update(attempt_number=1),lambda r:r.update(overriding_parameters={})]:
            self.remote.clear();self.remote.update(deepcopy(original));change(self.remote)
            with self.assertRaises(ContractError):read_schema_context(**self.args)
    def test_pending_downstream_may_have_allocated_ids_but_not_execute(self):
        task=self.remote['tasks'][1];task['state']=dict(life_cycle_state='QUEUED');task.update(run_id=102,attempt_number=0)
        values=dict(self.f.binding.job_parameters(),cdc_load_model='ods_binlog',cdc_parent_run_id='100',cdc_task_run_id='102')
        task['resolved_values']=dict(dbt_task=dict(commands=["dbt build --select ods_binlog --indirect-selection eager --vars '"+canonical(values)+"'"]))
        self.assertEqual(read_schema_context(**self.args)['proof']['task_key'],'schema_evolve')
        task['state']=dict(life_cycle_state='RUNNING')
        with self.assertRaises(ContractError):read_schema_context(**self.args)
    def test_failed_successful_or_terminating_schema_never_ready(self):
        for state in [dict(life_cycle_state='TERMINATED',result_state='SUCCESS'),dict(life_cycle_state='TERMINATED',result_state='FAILED'),dict(life_cycle_state='TERMINATING')]:
            self.remote['tasks'][0]['state']=state
            with self.assertRaises(ContractError):read_schema_context(**self.args)
    def test_intent_read_only_pending_never_adopt_or_write(self):
        before=self.snapshot();self.assertIsNone(self.poke());self.assertEqual(self.snapshot(),before)
        with self.assertRaises(ContractError):self.store.assert_prewrite_owner(self.f.binding,100)
        self.assertEqual(self.snapshot(),before)
    def test_registered_same_original_run_ready_no_release_or_publish(self):
        self.store.record_run(self.f.binding.digest,100);before=self.snapshot()
        record=self.poke();self.assertEqual((record.status,record.run_id),('SUBMITTED',100));self.assertEqual(before,self.snapshot())
    def test_registration_between_pokes_resumes_same_run(self):
        def registered(seconds):self.sleep(seconds);self.store.record_run(self.f.binding.digest,100)
        record=self.wait(sleep=registered);self.assertEqual(record.run_id,100);self.assertEqual(len(self.calls),4);self.assertEqual(self.sleeps,[1])
    def test_timeout_retains_intent_and_all_leases(self):
        before=self.snapshot()
        with self.assertRaises(ContractError):self.wait()
        self.assertEqual(len(self.calls),6);self.assertEqual(before,self.snapshot());self.assertEqual(self.sleeps,[1,1,1])
    def test_lost_lease_terminal_or_wrong_run_never_wait(self):
        for sql in ["UPDATE cdc_cloud_target_lease SET owner_binding=NULL", "UPDATE cdc_cloud_run SET status='FAILED',run_id=100", "UPDATE cdc_cloud_run SET status='SUBMITTED',run_id=999"]:
            self.db.db.execute(sql);before=self.snapshot()
            with self.assertRaises(ContractError):self.wait()
            self.assertEqual(before,self.snapshot());self.assertEqual(self.sleeps,[])
            self.db.db.execute("UPDATE cdc_cloud_run SET status='INTENT',run_id=NULL");self.db.db.execute('UPDATE cdc_cloud_target_lease SET owner_binding=?',(self.f.binding.digest,))
    def test_backend_failure_redacted_and_interruption_propagates(self):
        for error in [RuntimeError('synthetic secret'),KeyboardInterrupt('stop')]:
            with patch.object(self.store,'assert_startup_owner',side_effect=error):
                if isinstance(error,KeyboardInterrupt):
                    with self.assertRaises(KeyboardInterrupt):self.poke()
                else:
                    with self.assertRaises(ContractError) as caught:self.poke()
                    self.assertNotIn('synthetic secret',str(caught.exception));self.assertTrue(caught.exception.__suppress_context__)
    def test_context_detached_and_revalidated_on_every_poke(self):
        gate=self.gate();self.args['directories']=();self.args['frozen']=replace(self.f,binding=replace(self.f.binding,release_digest='f'*64))
        self.assertIsNone(self.poke(gate));gate.directories=();before=self.snapshot();count=len(self.calls)
        with self.assertRaises(ContractError):self.poke(gate)
        self.assertEqual(count,len(self.calls));self.assertEqual(before,self.snapshot())
    def test_fabricated_owner_states_and_late_api_result_never_ready(self):
        for record in [None,replace(RunRecord(self.f.binding),run_id=100),RunRecord(self.f.binding,True,'SUBMITTED'),RunRecord(self.f.binding,100,'REMOTE_SUCCEEDED')]:
            with patch.object(self.store,'assert_startup_owner',return_value=record):
                with self.assertRaises(ContractError):self.poke()
        self.store.record_run(self.f.binding.digest,100);gate=self.gate();original=gate.poke
        def slow(**kw):result=original(**kw);self.seconds=4.;return result
        gate.poke=slow
        with self.assertRaises(ContractError):self.wait(gate)
    def test_preferred_only_actual_schema_status_and_conflict(self):
        for item in [self.remote,*self.remote['tasks']]:
            state=item.pop('state');item['status']=dict(state=state['life_cycle_state'])
        self.assertEqual(read_schema_context(**self.args)['proof']['task_key'],'schema_evolve')
        self.remote['tasks'][0]['state']=dict(life_cycle_state='TERMINATED',result_state='SUCCESS')
        with self.assertRaises(ContractError):read_schema_context(**self.args)
    def test_live_settings_drift_refused_before_get_run_or_owner(self):
        original=self.args['client'].transport
        def drift(method,path,payload):
            result=original(method,path,payload)
            if path=='/api/2.2/jobs/get':result['settings']['tasks'][0]['existing_cluster_id']='foreign'
            return result
        self.args['client'].transport=drift
        with self.assertRaises(ContractError):self.poke()
        self.assertEqual(len(self.calls),1)
        self.assertEqual(self.db.rows('SELECT * FROM cdc_cloud_run')[0]['status'],'INTENT')
    def test_fixed_version_history_set_not_current_latest_or_schema_hour(self):
        result=read_schema_context(**self.args)['schema_plan']
        before=deepcopy(result)
        source=result['stages'][0]['snapshot']['source'];source['version']=999
        result['stages'][0]['snapshot']['history'].clear()
        fresh=read_schema_context(**self.args)['schema_plan']
        self.assertEqual(fresh,before);self.assertEqual(fresh['stages'][0]['fixed_version'],2)
        self.assertEqual([e['id'] for e in fresh['stages'][0]['snapshot']['history']],[7])

    def test_default_schema_entry_still_unwired_not_content_approval(self):
        from job_workflow_candidate.schema_entry import main
        with self.assertRaisesRegex(RuntimeError,'UNWIRED'):main()


if __name__=='__main__':unittest.main()
