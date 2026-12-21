"""Explicit multi-source hourly candidate, synthetic APIs/SQLite; NOT Cloud acceptance."""
from copy import deepcopy
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
import sys
import types
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError,strict_json
from overseas_cdc.remote_jobs import canonical
from overseas_cdc.databricks_rest import DatabricksRestClient
from overseas_cdc.cloud_schedule import DirectorySpec,DirectoryPending,MySQLScheduleStore,RemoteHourlyController
from overseas_cdc.cloud_assembly import assemble,assemble_workflow
from job_workflow_candidate.cloud import WorkflowHourlyController,WorkflowReadClient,validate_workflow_mapping
from job_workflow_candidate.read_context import inspect_workflow_run_content
from test_job_workflow_stage import workflow_inputs
from test_job_workflow_read_context import running_fixture
from test_cloud_schedule import SlotConnection
from test_remote_jobs import FakeStore
from test_cloud_assembly import runtime_fixture,Dependencies


class WorkflowCloudTest(unittest.TestCase):
    def setUp(self):
        self.h=workflow_inputs();self.release=self.h['release'];self.f=self.h['independent_inputs']['frozen']
        self.request=self.f.request;self.binding=self.f.binding
        self.db=SlotConnection();self.addCleanup(self.db.db.close)
        self.slots=MySQLScheduleStore(self.db);self.runs=FakeStore();self.calls=[];self.captures=[]
        self.receipts=strict_json(self.f.readiness_bytes)['directories']
        self.remote,_=running_fixture(self.release,self.binding,self.h['task_key'])
        self.timeout=False;self.submissions=[]
        def transport(method,path,payload):
            self.calls.append((method,path,deepcopy(payload)))
            if path=='/api/2.2/jobs/get':return dict(job_id=self.release.job_id,settings=self.release.settings())
            if path=='/api/2.2/jobs/run-now':
                self.assertEqual(method,'POST');self.assertTrue(self.runs.owners)
                self.assertEqual(set(self.runs.owners),set(self.binding.lease_keys))
                self.submissions.append(deepcopy(payload))
                if self.timeout:self.timeout=False;raise TimeoutError('synthetic ambiguous accepted run')
                return dict(run_id=100)
            if path=='/api/2.2/jobs/runs/get':return deepcopy(self.remote)
            raise AssertionError('unexpected API')
        self.client=DatabricksRestClient(host=self.release.databricks_host,workspace_id=self.release.workspace_id,
            job_id=self.release.job_id,settings_digest=sha256(canonical(self.release.settings()).encode()).hexdigest(),
            authenticate=lambda:{},transport=transport)
        def capture(**kwargs):self.captures.append(kwargs);return self.f.schema_bytes
        self.authority=types.SimpleNamespace(capture_and_publish=capture)
        self.kwargs=dict(deployment_digest=self.request.deployment_digest,release=self.release,config_bytes=self.f.config_bytes,
            metastore_id=self.binding.metastore_id,target_tables=self.release.targets,
            directories=tuple(DirectorySpec(r['bucket'],r['prefix'].split('/hr=')[0],r['kind']) for r in self.receipts),
            slots=self.slots,runs=self.runs,client=self.client,s3=object(),authority=self.authority,
            expected_dag_id=self.request.dag_id,expected_timezone=self.request.timezone)
        self.controller=WorkflowHourlyController(**self.kwargs)
        outer=self
        def receipt(spec,s3,request):
            return deepcopy(next(r for r in outer.receipts if r['prefix'].split('/hr=')[0]==spec.root and r['kind']==spec.kind))
        p=patch('overseas_cdc.cloud_schedule.DirectorySpec.receipt',receipt);p.start();self.addCleanup(p.stop)
    def prepare(self):return self.controller.prepare(self.request)
    def inspect(self):
        return inspect_workflow_run_content(release=self.release,binding=self.binding,parent_run_id=100,remote=self.remote)
    def complete(self):
        self.remote,_=running_fixture(self.release,self.binding,self.h['task_key'],unstarted=False)
        self.remote['state']=dict(life_cycle_state='TERMINATED',result_state='SUCCESS')
        for task in self.remote['tasks']:task['state']=dict(life_cycle_state='TERMINATED',result_state='SUCCESS')

    def test_persistent_slot_original_submit_restart_no_resubmit(self):
        self.assertEqual(self.prepare(),self.f);self.assertEqual(self.prepare(),self.f)
        self.assertEqual(len(self.captures),1);self.assertFalse(self.calls)
        r=self.controller.poll(self.request);self.assertEqual((r.status,r.run_id),('SUBMITTED',100))
        r=WorkflowHourlyController(**self.kwargs).poll(self.request)
        self.assertEqual(r.run_id,100);self.assertEqual(len(self.submissions),1)
        self.assertEqual(self.submissions[0]['job_parameters'],self.binding.job_parameters())
        self.assertTrue(self.runs.owners)
    def test_ambiguous_submission_preserves_leases_same_token(self):
        self.prepare();self.timeout=True
        with self.assertRaises(TimeoutError):self.controller.poll(self.request)
        self.assertEqual(self.runs.runs[self.binding.digest].status,'INTENT');self.assertTrue(self.runs.owners)
        r=WorkflowHourlyController(**self.kwargs).poll(self.request)
        self.assertEqual(r.run_id,100);self.assertEqual(self.submissions[0],self.submissions[1])
    def test_whole_success_still_not_publish_or_release(self):
        self.prepare();self.complete();r=self.controller.poll(self.request)
        self.assertEqual(r.status,'REMOTE_SUCCEEDED');self.assertEqual(set(self.runs.owners),set(self.binding.lease_keys))
        before=deepcopy(self.calls)
        with self.assertRaisesRegex(ContractError,'not implemented'):self.controller.publish(self.request)
        self.assertEqual(self.calls,before);self.assertTrue(self.runs.owners)
    def test_no_implicit_prepare_or_wrong_deployment_dag_timezone(self):
        with self.assertRaisesRegex(ContractError,'persisted'):self.controller.poll(self.request)
        for req in [replace(self.request,deployment_digest='b'*64),replace(self.request,dag_id='other'),replace(self.request,timezone='Asia/Shanghai')]:
            with self.subTest(req=req),self.assertRaises(ContractError):self.controller.prepare(req)
        self.assertFalse(self.calls);self.assertFalse(self.captures)
    def test_entire_source_mapping_checked_before_capture(self):
        config=strict_json(self.f.config_bytes)
        for change in [lambda c:c.update(instance='foreign'),lambda c:c.update(database='foreign'),
            lambda c:c['tables'][1].update(ods_table=c['tables'][0]['ods_table'],dwd_table=c['tables'][0]['dwd_table'])]:
            changed=deepcopy(config);change(changed)
            with self.subTest(config=changed),self.assertRaises(ContractError):
                WorkflowHourlyController(**dict(self.kwargs,config_bytes=canonical(changed).encode())).prepare(self.request)
        self.assertFalse(self.captures);self.assertFalse(self.calls)
    def test_legacy_and_workflow_release_no_fallback(self):
        from test_remote_release import fixture
        legacy=fixture()[0]
        with self.assertRaises(ContractError):RemoteHourlyController(**self.kwargs)
        with self.assertRaises(ContractError):WorkflowHourlyController(**dict(self.kwargs,release=legacy))
        with self.assertRaises(ContractError):validate_workflow_mapping(self.release,self.f.config_bytes,('c.s.cur','c.s.ods'))
    def test_frozen_done_drift_or_disappearance_cannot_submit(self):
        self.prepare();self.receipts[0]['etag']='changed'
        with self.assertRaisesRegex(ContractError,'drift'):self.controller.poll(self.request)
        with patch('overseas_cdc.cloud_schedule.DirectorySpec.receipt',side_effect=DirectoryPending('synthetic missing done')):
            with self.assertRaises(ContractError):self.controller.poll(self.request)
        self.assertFalse(self.calls);self.assertFalse(self.runs.owners)
    def test_bridge_identity_submission_and_history_exact(self):
        bridge=WorkflowReadClient(client=self.client,release=self.release,binding=self.binding)
        for value in [dict(job_id=43),dict(idempotency_token='changed'),dict(job_parameters=dict(self.binding.job_parameters(),approved='true'))]:
            args=dict(job_id=self.binding.job_id,idempotency_token=self.binding.token,job_parameters=self.binding.job_parameters());args.update(value)
            with self.subTest(value=value),self.assertRaises(ContractError):bridge.submit(**args)
        for value in [1,False,None]:
            with self.subTest(value=value),self.assertRaises(ContractError):bridge.inspect(100,include_history=value,include_resolved_values=True)
        for change in [dict(host='https://other.invalid'),dict(workspace_id=2),dict(job_id=43),dict(settings_digest='b'*64)]:
            old={k:getattr(self.client,k) for k in change}
            for k,v in change.items():setattr(self.client,k,v)
            try:
                with self.subTest(change=change),self.assertRaises(ContractError):WorkflowReadClient(client=self.client,release=self.release,binding=self.binding)
            finally:
                for k,v in old.items():setattr(self.client,k,v)
        self.assertFalse(self.calls)
    def test_complete_graph_missing_foreign_git_cli_repair_rejected(self):
        original=deepcopy(self.remote)
        changes=[lambda r:r['tasks'].pop(),lambda r:r['git_source']['git_snapshot'].update(used_commit='b'*40),
            lambda r:r.update(repair_history=[dict(type='REPAIR')]),lambda r:r.update(attempt_number=1),
            lambda r:r['tasks'][0]['resolved_values']['spark_python_task']['parameters'].append('--approved')]
        for change in changes:
            self.remote=deepcopy(original);change(self.remote)
            with self.subTest(change=change),self.assertRaises(ContractError):self.inspect()
    def test_success_parent_cannot_hide_pending_task(self):
        self.prepare();self.remote['state']=dict(life_cycle_state='TERMINATED',result_state='SUCCESS')
        with self.assertRaisesRegex(ContractError,'all original tasks successful'):self.controller.poll(self.request)
        self.assertEqual(self.runs.runs[self.binding.digest].status,'SUBMITTED');self.assertTrue(self.runs.owners)
    def test_unstarted_entire_graph_no_manufactured_ids(self):
        for task in self.remote['tasks']:
            for field in ('run_id','attempt_number','resolved_values'):task.pop(field,None)
            task['state']=dict(life_cycle_state='PENDING')
        proof=self.inspect();self.assertEqual(proof['outcome'],'ACTIVE');self.assertEqual(len(proof['task_outcomes']),5)
    def test_allocated_queued_task_does_not_require_finished_ancestors(self):
        next(t for t in self.remote['tasks'] if t['task_key']=='schema_evolve')['state']=dict(life_cycle_state='RUNNING')
        for task in self.remote['tasks']:
            if task.get('run_id') is not None and task['task_key']!='schema_evolve':
                task['state']=dict(life_cycle_state='QUEUED')
        self.assertEqual(self.inspect()['outcome'],'ACTIVE')
    def test_failed_remote_remains_submitted_and_leases_retained(self):
        self.prepare();self.remote['state']=dict(life_cycle_state='TERMINATED',result_state='FAILED')
        with self.assertRaises(ContractError):self.controller.poll(self.request)
        self.assertEqual(self.runs.runs[self.binding.digest].status,'SUBMITTED');self.assertTrue(self.runs.owners)
        # Candidate deliberately fails closed; trusted failed-run reconciliation
        # is still an integration/recovery gap, not an automatic terminal grant.
    def test_active_preferred_termination_and_conflicting_states_refused(self):
        original=deepcopy(self.remote)
        for change in [lambda r:r.update(status=dict(state='RUNNING',termination_details=dict(code='SUCCESS',type='SUCCESS'))),
            lambda r:r.update(status=dict(state='TERMINATED',termination_details=dict(code='SUCCESS',type='SUCCESS'))),
            lambda r:r['tasks'][1].update(status=dict(state='RUNNING',termination_details=dict(code='SUCCESS',type='SUCCESS')))]:
            self.remote=deepcopy(original);change(self.remote)
            with self.subTest(change=change),self.assertRaises(ContractError):self.inspect()
    def test_whole_run_running_task_requires_successful_ancestors(self):
        original=deepcopy(self.remote)
        for key in ['schema_evolve',self.h['task_key']]:
            self.remote=deepcopy(original)
            task=next(t for t in self.remote['tasks'] if t['task_key']==key)
            task['state']=dict(life_cycle_state='RUNNING')
            # For schema_evolve case, ODS already RUNNING; for ODS case,
            # explicitly start a warehouse while its ODS is still RUNNING.
            if key!= 'schema_evolve':
                self.remote,_=running_fixture(self.release,self.binding,self.release.sources[0].task_key('ods_warehouse'),unstarted=False)
                next(t for t in self.remote['tasks'] if t['task_key']==key)['state']=dict(life_cycle_state='RUNNING')
            with self.subTest(key=key),self.assertRaisesRegex(ContractError,'predecessor'):self.inspect()


class WorkflowAssemblyTest(unittest.TestCase):
    def setUp(self):
        h=workflow_inputs();self.release=h['release'];self.f=h['independent_inputs']['frozen']
        spec,_,_,self.ca=runtime_fixture()
        self.spec=replace(spec,release_digest=self.release.digest,config_digest=sha256(self.f.config_bytes).hexdigest(),
            target_tables=self.release.targets,databricks_host=self.release.databricks_host,
            directories=tuple(DirectorySpec(r['bucket'],r['prefix'].split('/hr=')[0],r['kind']) for r in strict_json(self.f.readiness_bytes)['directories']))
        self.deps=Dependencies(self.spec);self.authority=types.SimpleNamespace(capture_and_publish=lambda **kwargs:self.f.schema_bytes)
    def args(self):
        return dict(spec=self.spec,release_bytes=canonical(self.release.document()).encode(),config_bytes=self.f.config_bytes,
            ca_bytes=self.ca,authority=self.authority,dependencies=self.deps)
    def test_explicit_workflow_entry_all_resources_closed_settings_digest(self):
        with assemble_workflow(**self.args()) as controller:
            self.assertIsInstance(controller,WorkflowHourlyController);self.assertEqual(controller.deployment_digest,self.spec.digest)
            self.assertEqual(controller.release,self.release)
            self.assertEqual([c[0] for c in self.deps.calls],['connection','connection','mysql','databricks','s3'])
            dbx=next(c[1] for c in self.deps.calls if c[0]=='databricks')
            self.assertEqual(dbx['settings_digest'],sha256(canonical(self.release.settings()).encode()).hexdigest())
            self.assertEqual(controller.expected_dag_id,self.spec.dag_id)
        self.assertEqual((self.deps.db.closed,self.deps.s3_client.closed),(1,1))
    def test_mapping_and_host_before_secret_lookup(self):
        config=strict_json(self.f.config_bytes);config['database']='foreign';raw=canonical(config).encode()
        for changes in [dict(config_bytes=raw,spec=replace(self.spec,config_digest=sha256(raw).hexdigest())),
            dict(spec=replace(self.spec,databricks_host='https://foreign.invalid'))]:
            with self.subTest(changes=changes),self.assertRaises(ContractError):
                with assemble_workflow(**dict(self.args(),**changes)):pass
        self.assertFalse(self.deps.calls)
    def test_missing_authority_and_bad_content_before_secret_lookup(self):
        for changes in [dict(authority=object()),dict(release_bytes=b'{}'),dict(config_bytes=b'{}'),dict(ca_bytes=b'bad')]:
            with self.subTest(changes=changes),self.assertRaises(ContractError):
                with assemble_workflow(**dict(self.args(),**changes)):pass
        self.assertFalse(self.deps.calls)
    def test_legacy_entry_cannot_consume_workflow_release(self):
        with self.assertRaises(ContractError):
            with assemble(**self.args()):pass
        self.assertFalse(self.deps.calls)
    def test_task_failure_redacted_resources_closed(self):
        with self.assertRaises(ContractError) as error:
            with assemble_workflow(**self.args()):raise RuntimeError('SYNTHETIC_SECRET')
        self.assertNotIn('SYNTHETIC_SECRET',str(error.exception));self.assertEqual((self.deps.db.closed,self.deps.s3_client.closed),(1,1))


if __name__=='__main__':unittest.main()
