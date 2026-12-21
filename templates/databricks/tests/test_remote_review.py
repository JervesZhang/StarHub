"""Sixth-round regressions; fake contracts, never remote API certification."""
from dataclasses import replace
import unittest
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from test_remote_jobs import binding, FakeStore, FakeClient
from overseas_cdc.contracts import ContractError
from overseas_cdc.remote_jobs import RemoteCoordinator

class RemoteReviewTest(unittest.TestCase):
    def setUp(self):
        self.store=FakeStore(); self.client=FakeClient(self.store)
        self.coordinator=RemoteCoordinator(self.store,self.client)
    def response(self, transform):
        original=self.client.inspect
        self.client.inspect=lambda run_id,**kw:transform(original(run_id,**kw))
    def test_native_get_run_parameters_array_is_accepted(self):
        self.response(lambda r:dict(r,job_parameters=[dict(name=k,value=v) for k,v in r['job_parameters'].items()]))
        self.assertEqual(self.coordinator.step(binding()).status,'SUBMITTED')
    def test_duplicate_parameter_names_are_rejected(self):
        self.response(lambda r:dict(r,job_parameters=[dict(name=k,value=v) for k,v in r['job_parameters'].items()]*2))
        with self.assertRaises(ContractError):self.coordinator.step(binding())
    def test_success_then_running_cannot_release_stale_success(self):
        self.client.life='TERMINATED';self.client.result='SUCCESS';self.coordinator.step(binding())
        self.client.life='RUNNING';self.client.result=None
        with self.assertRaises(ContractError):self.coordinator.verify_and_release(binding(),lambda *_:'f'*64)
        self.assertTrue(self.store.owners)
    def test_success_then_failed_does_not_rewrite_terminal_status(self):
        self.client.life='TERMINATED';self.client.result='SUCCESS';self.coordinator.step(binding())
        self.client.result='FAILED'
        with self.assertRaises(ContractError):self.coordinator.step(binding())
        self.assertEqual(self.store.runs[binding().digest].status,'REMOTE_SUCCEEDED')
    def test_repaired_run_requires_explicit_recovery(self):
        self.client.life='TERMINATED';self.client.result='SUCCESS'
        self.response(lambda r:dict(r,repair_history=[dict(type='ORIGINAL'),dict(type='REPAIR',id=7)]))
        with self.assertRaises(ContractError):self.coordinator.verify_and_release(binding(),lambda *_:'f'*64)
        self.assertTrue(self.store.owners)
    def test_unconsumed_get_run_page_fails_closed(self):
        self.response(lambda r:dict(r,next_page_token='more'))
        with self.assertRaises(ContractError):self.coordinator.step(binding())
    def test_bad_response_shapes_raise_contract_error(self):
        for response in [[],dict(state=[]),dict(job_parameters=[]),dict(state={'life_cycle_state':1})]:
            with self.subTest(response=response):
                self.client.inspect=lambda _,**kw:response
                with self.assertRaises(ContractError):self.coordinator.step(binding())
    def test_persisted_boolean_run_id_is_not_remote_id(self):
        b=binding();self.store.runs[b.digest]=replace(self.store.bind_and_lease(b),run_id=True,status='SUBMITTED')
        self.client.inspect=lambda _,**kw:dict(run_id=True,job_id=b.job_id,job_parameters=b.job_parameters(),state={'life_cycle_state':'RUNNING'})
        with self.assertRaises(ContractError):self.coordinator.step(b)
    def test_physical_lease_namespace_uses_shared_metastore_not_dag_or_workspace(self):
        b=binding(workspace_id=1,metastore_id='aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa')
        other=binding(workspace_id=2,metastore_id=b.metastore_id,dag_id='other')
        self.assertEqual(b.lease_keys,other.lease_keys)
        self.assertNotEqual(b.token,other.token)
        self.assertNotEqual(b.lease_keys,binding(metastore_id='bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb').lease_keys)
    def test_preferred_status_success_is_supported(self):
        self.response(lambda r:{k:v for k,v in dict(r,status={'state':'TERMINATED','termination_details':{'code':'SUCCESS','type':'SUCCESS'}}).items() if k!='state'})
        self.assertEqual(self.coordinator.step(binding()).status,'REMOTE_SUCCEEDED')
    def test_conflicting_preferred_and_legacy_status_rejected(self):
        self.response(lambda r:dict(r,status={'state':'TERMINATED','termination_details':{'code':'SUCCESS','type':'SUCCESS'}}))
        with self.assertRaises(ContractError):self.coordinator.step(binding())

    def test_existing_run_store_race_never_regresses_verified(self):
        b=binding();self.coordinator.step(b)
        self.store.runs[b.digest]=replace(self.store.runs[b.digest],status='VERIFIED')
        self.assertEqual(self.coordinator.step(b).status,'VERIFIED')
    def test_invalid_physical_bindings_rejected(self):
        for values in [dict(workspace_id=True),dict(workspace_id=0),dict(metastore_id='not-uuid'),dict(region=1),dict(dag_id=' '),dict(target_tables=(1,))]:
            with self.subTest(values=values):
                with self.assertRaises(ContractError):binding(**values)
    def test_boolean_remote_job_identity_rejected(self):
        b=binding(job_id=1)
        self.response(lambda r:dict(r,job_id=True))
        with self.assertRaises(ContractError):self.coordinator.step(b)
    def test_success_missing_termination_type_is_not_verified(self):
        self.response(lambda r:{k:v for k,v in dict(r,status={'state':'TERMINATED','termination_details':{'code':'SUCCESS'}}).items() if k!='state'})
        with self.assertRaises(ContractError):self.coordinator.verify_and_release(binding(),lambda *_:'f'*64)

    def test_inspect_always_requests_history_and_resolved_values(self):
        self.coordinator.step(binding())
        self.assertEqual(self.client.inspect_options,{'include_history':True,'include_resolved_values':True})
