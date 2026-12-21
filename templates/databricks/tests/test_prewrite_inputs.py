"""Read-only synthetic prewrite content, no authenticated inputs/physical fence."""
from copy import deepcopy
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError,strict_json
from overseas_cdc.remote_jobs import canonical
from overseas_cdc.remote_release import RemoteWriteGuard
from overseas_cdc.mysql_run_store import MySQLRunStore
from test_mysql_run_store import SqlShapeConnection
from test_remote_release import fixture as release_fixture
from test_dbt_load_plan import fixture as content_fixture

class PrewriteInputsTest(unittest.TestCase):
    def setup_guard(self, mutate=None, request_change=None, directory_change=None):
        self.release,_,_,_,self.remote=release_fixture()
        context=content_fixture();plan=context['frozen']
        self.request=plan.request;self.directories=context['directories']
        inputs=[strict_json(x) for x in (plan.config_bytes,plan.readiness_bytes,plan.schema_bytes)]
        if mutate:mutate(inputs)
        self.inputs=[canonical(x).encode('utf-8') for x in inputs]
        # Deliberately reseal cross-digests as a malicious content producer could.
        if isinstance(inputs[2],dict) and 'config_sha256' in inputs[2]:
            inputs[2]['config_sha256']=sha256(self.inputs[0]).hexdigest()
            inputs[2]['readiness_sha256']=sha256(self.inputs[1]).hexdigest()
            self.inputs[2]=canonical(inputs[2]).encode('utf-8')
        self.binding=replace(plan.binding,release_digest=self.release.digest,
            config_digest=sha256(self.inputs[0]).hexdigest(),readiness_digest=sha256(self.inputs[1]).hexdigest(),schema_snapshot_digest=sha256(self.inputs[2]).hexdigest())
        self.remote['job_parameters']=self.binding.job_parameters()
        self.remote['tasks'][0]['resolved_values']['spark_python_task']['parameters']=self.release.task_parameters(self.binding,100,101)
        self.db=SqlShapeConnection();self.addCleanup(self.db.db.close)
        self.store=MySQLRunStore(self.db);self.store.bind_and_lease(self.binding);self.store.record_run(self.binding.digest,100)
        self.api_calls=0;self.owner_calls=0;outer=self
        class Client:
            def inspect(self,*args,**kwargs):outer.api_calls+=1;return deepcopy(outer.remote)
        original=self.store.assert_prewrite_owner
        def owner(*args):self.owner_calls+=1;return original(*args)
        self.store.assert_prewrite_owner=owner
        if request_change:self.request=request_change(self.request)
        if directory_change:self.directories=directory_change(self.directories)
        self.guard=RemoteWriteGuard(release=self.release,store=self.store,client=Client(),request=self.request,directories=self.directories)
    def check(self):
        return self.guard.check(binding=self.binding,run_id=100,task_run_id=101,
            config_bytes=self.inputs[0],readiness_bytes=self.inputs[1],schema_bytes=self.inputs[2])
    def reject_without_io(self):
        before=[self.db.rows('SELECT * FROM '+name) for name in ('cdc_cloud_run','cdc_cloud_target_lease')]
        with self.assertRaises(ContractError):self.check()
        self.assertEqual((self.api_calls,self.owner_calls),(0,0))
        self.assertEqual(before,[self.db.rows('SELECT * FROM '+name) for name in ('cdc_cloud_run','cdc_cloud_target_lease')])
    def test_rehashed_arbitrary_schema_object_cannot_reach_api(self):
        self.setup_guard(lambda x:x.__setitem__(2,{}));self.reject_without_io()
    def test_rehashed_arbitrary_readiness_object_cannot_reach_api(self):
        self.setup_guard(lambda x:x.__setitem__(1,{}));self.reject_without_io()
    def test_rehashed_arbitrary_config_object_cannot_reach_api(self):
        self.setup_guard(lambda x:x.__setitem__(0,{}));self.reject_without_io()
    def test_rehashed_done_count_and_object_digest_mismatch_cannot_reach_api(self):
        for field,value in [('objects_sha256','0'*64),('marker',{})]:
            self.setup_guard(lambda x:x[1]['directories'][0].update({field:value}));self.reject_without_io()
    def test_rehashed_schema_source_target_and_version_conflict_cannot_reach_api(self):
        for field,value in [('source_table','foreign'),('ods_table','c.s.foreign')]:
            self.setup_guard(lambda x:x[2]['tables'][0].update({field:value}));self.reject_without_io()
        self.setup_guard(lambda x:x[2]['tables'][0]['snapshot']['source'].update(evolved_version=999));self.reject_without_io()
    def test_request_and_directory_context_must_be_fixed_independently(self):
        for change in [lambda r:replace(r,hour='2026121308'),lambda r:replace(r,dag_id='foreign'),lambda r:replace(r,dag_run_id='foreign'),lambda r:replace(r,schema_hour='2026121308')]:
            self.setup_guard(request_change=change);self.reject_without_io()
        self.setup_guard(directory_change=lambda ds:tuple(reversed(ds)));self.reject_without_io()
    def test_absent_context_does_not_fall_back_to_digest_only(self):
        self.setup_guard(request_change=lambda r:None);self.reject_without_io()
        self.setup_guard(directory_change=lambda d:None);self.reject_without_io()
    def test_valid_context_is_read_only_and_still_only_cooperative(self):
        self.setup_guard();result=self.check();self.assertEqual((self.api_calls,self.owner_calls),(1,1))
        self.assertEqual(result['scope'],'COOPERATIVE_PREWRITE_CONTENT_AND_API_ONLY_NOT_COMMIT_PROOF')
        self.assertNotIn('authenticated',result);self.assertNotIn('commit',result)
    def use_dbt_release(self):
        from test_dbt_release import fixture as dbt_fixture
        release,_,_,remote=dbt_fixture()
        self.binding=replace(self.binding,release_digest=release.digest)
        self.remote=remote;self.remote['job_parameters']=self.binding.job_parameters()
        self.remote['tasks'][0]['resolved_values']['dbt_task']['commands']=release.commands(self.binding,100,101)
        self.db=SqlShapeConnection();self.addCleanup(self.db.db.close)
        self.store=MySQLRunStore(self.db);self.store.bind_and_lease(self.binding);self.store.record_run(self.binding.digest,100)
        outer=self
        class Client:
            def inspect(self,*args,**kwargs):outer.api_calls+=1;return deepcopy(outer.remote)
        self.guard=RemoteWriteGuard(release=release,store=self.store,client=Client(),request=self.request,directories=self.directories)
    def test_preferred_dbt_release_consumes_same_complete_input_protocol(self):
        self.setup_guard();self.use_dbt_release();result=self.check()
        self.assertEqual(self.api_calls,1);self.assertEqual(result['binding_sha256'],self.binding.digest)
        self.assertNotIn('hydrated',result);self.assertNotIn('approved',result)
    def test_preferred_dbt_arbitrary_rehashed_schema_blocked_before_api(self):
        self.setup_guard(lambda x:x.__setitem__(2,{}));self.use_dbt_release();self.reject_without_io()
    def test_every_check_revalidates_input_context_no_cached_permission(self):
        self.setup_guard();self.check();self.assertEqual((self.api_calls,self.owner_calls),(1,1))
        self.guard.request=replace(self.request,schema_hour='2026121308')
        with self.assertRaises(ContractError):self.check()
        self.assertEqual((self.api_calls,self.owner_calls),(1,1))
    def test_valid_inputs_never_bypass_lost_lease_or_terminal_state(self):
        self.setup_guard();self.check();self.db.db.execute('UPDATE cdc_cloud_target_lease SET owner_binding=NULL')
        with self.assertRaises(ContractError):self.check()
        self.assertEqual((self.api_calls,self.owner_calls),(2,2))
        self.assertEqual({r['owner_binding'] for r in self.db.rows('SELECT * FROM cdc_cloud_target_lease')},{None})
        self.setup_guard();self.remote['state']={'life_cycle_state':'TERMINATED','result_state':'SUCCESS'}
        with self.assertRaises(ContractError):self.check()
        self.assertEqual((self.api_calls,self.owner_calls),(1,0))
    def test_preferred_dbt_actual_run_drift_never_reaches_ownership(self):
        self.setup_guard();self.use_dbt_release()
        self.remote['tasks'][0]['dbt_task']['warehouse_id']='fedcba9876543210'
        def deny(*args):self.fail('drift must be rejected before lease inspection')
        self.store.assert_prewrite_owner=deny
        with self.assertRaises(ContractError):self.check()
        self.assertEqual(self.api_calls,1)
        self.assertEqual({r['owner_binding'] for r in self.db.rows('SELECT * FROM cdc_cloud_target_lease')},{self.binding.digest})
    def test_empty_hour_complete_input_protocol_is_not_skipped(self):
        from overseas_cdc.remote_release import validate_prewrite_input_content
        args=content_fixture(True);plan=args['frozen']
        validate_prewrite_input_content(binding=plan.binding,request=plan.request,directories=args['directories'],
            config_bytes=plan.config_bytes,readiness_bytes=plan.readiness_bytes,schema_bytes=plan.schema_bytes)
        schema=strict_json(plan.schema_bytes);schema['tables'][0]['snapshot']['source']['evolved_version']=999
        raw=canonical(schema).encode('utf-8');b=replace(plan.binding,schema_snapshot_digest=sha256(raw).hexdigest())
        with self.assertRaises(ContractError):validate_prewrite_input_content(binding=b,request=plan.request,directories=args['directories'],
            config_bytes=plan.config_bytes,readiness_bytes=plan.readiness_bytes,schema_bytes=raw)

if __name__=='__main__':unittest.main()
