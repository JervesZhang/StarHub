"""Fake durable-store/client contract tests; NOT Databricks or MySQL integration."""
from dataclasses import replace
from pathlib import Path
import sys
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.remote_jobs import JobBinding,RunRecord,RemoteCoordinator


def binding(**kw):
    values=dict(region='us-east-1',dag_id='cdc',hour='2026121309',release_digest='a'*64,job_id=42,
                target_tables=('c.s.ods','c.s.cur'),config_digest='b'*64,readiness_digest='c'*64,
                schema_snapshot_digest='d'*64,workspace_id=1,metastore_id='aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa')
    return JobBinding(**(values|kw))


class FakeStore:
    def __init__(self):self.runs={};self.owners={};self.events=[]
    def bind_and_lease(self,b):
        self.events.append('bind')
        if b.digest in self.runs:return self.runs[b.digest]
        if any(t in self.owners for t in b.lease_keys):raise ContractError('target owned by another run')
        self.runs[b.digest]=RunRecord(b)
        self.owners.update({t:b.digest for t in b.lease_keys})
        return self.runs[b.digest]
    def record_run(self,key,run_id):
        r=self.runs[key]
        if r.run_id is not None and r.run_id!=run_id:raise ContractError('run id conflict')
        self.runs[key]=replace(r,run_id=run_id,status='SUBMITTED');return self.runs[key]
    def record_terminal(self,key,status):
        r=self.runs[key]
        if r.status in ('FAILED','VERIFIED'):raise ContractError('terminal regression')
        self.runs[key]=replace(r,status=status);return self.runs[key]
    def complete_and_release(self,key,evidence):
        r=self.runs[key]
        if r.status!='REMOTE_SUCCEEDED':raise ContractError('not remotely successful')
        self.runs[key]=replace(r,status='VERIFIED')
        for t in r.binding.lease_keys:
            if self.owners[t]!=key:raise ContractError('lost target ownership')
        for t in r.binding.lease_keys:del self.owners[t]
        return self.runs[key]


class FakeClient:
    def __init__(self,store):self.store=store;self.runs={};self.submit_calls=0;self.timeout_once=False;self.life='RUNNING';self.result=None
    def submit(self,**payload):
        self.assertion=bool(self.store.runs)
        self.submit_calls+=1
        key=payload['idempotency_token']
        self.runs.setdefault(key,dict(run_id=100+len(self.runs),job_id=payload['job_id'],job_parameters=payload['job_parameters']))
        if self.timeout_once:
            self.timeout_once=False;raise TimeoutError('accepted before timeout')
        return self.runs[key]['run_id']
    def inspect(self,run_id,**options):
        self.inspect_options=options
        r=next(r for r in self.runs.values() if r['run_id']==run_id)
        return dict(r,state={'life_cycle_state':self.life,'result_state':self.result})


class RemoteContractTest(unittest.TestCase):
    def setUp(self):self.store=FakeStore();self.client=FakeClient(self.store);self.coordinator=RemoteCoordinator(self.store,self.client)
    def test_binding_is_canonical_and_token_is_64_chars(self):
        b=binding();self.assertEqual(len(b.token),64)
        self.assertEqual(b.token,binding(target_tables=('C.S.CUR','C.S.ODS')).token)
        with self.assertRaises(ContractError):binding(target_tables=('c.s.t','C.S.T'))
    def test_changed_revision_or_release_changes_intent(self):
        b=binding();self.assertNotEqual(b.token,binding(readiness_digest='e'*64).token)
        self.assertNotEqual(b.token,binding(release_digest='e'*64).token)
    def test_ambiguous_submit_reuses_same_remote_run(self):
        self.client.timeout_once=True
        with self.assertRaises(TimeoutError):self.coordinator.step(binding())
        self.assertTrue(self.store.owners)
        result=self.coordinator.step(binding())
        self.assertEqual(result.run_id,100);self.assertEqual(len(self.client.runs),1)
        self.assertTrue(self.client.assertion);self.assertEqual(self.client.submit_calls,2)
    def test_restart_resumes_persisted_run_not_resubmit(self):
        self.coordinator.step(binding())
        RemoteCoordinator(self.store,self.client).step(binding())
        self.assertEqual(self.client.submit_calls,1)
    def test_target_lease_blocks_different_hours(self):
        self.coordinator.step(binding())
        with self.assertRaises(ContractError):self.coordinator.step(binding(hour='2026121310'))
        self.assertEqual(self.client.submit_calls,1)
    def test_partial_target_claim_is_atomic_in_store_contract(self):
        self.coordinator.step(binding())
        with self.assertRaises(ContractError):self.coordinator.step(binding(target_tables=('c.s.new','c.s.cur')))
        self.assertNotIn(binding().metastore_id+':c.s.new',self.store.owners)
    def test_remote_success_alone_does_not_release(self):
        self.client.life='TERMINATED';self.client.result='SUCCESS'
        result=self.coordinator.step(binding())
        self.assertEqual(result.status,'REMOTE_SUCCEEDED');self.assertTrue(self.store.owners)
    def test_failure_preserves_lease_and_blocks_resubmission(self):
        self.client.life='TERMINATED';self.client.result='FAILED'
        with self.assertRaises(ContractError):self.coordinator.step(binding())
        with self.assertRaises(ContractError):self.coordinator.step(binding())
        self.assertEqual(self.client.submit_calls,1);self.assertTrue(self.store.owners)
    def test_terminating_does_not_unlock(self):
        self.client.life='TERMINATING';self.coordinator.step(binding());self.assertTrue(self.store.owners)
    def test_missing_remote_run_is_not_fresh_submission(self):
        self.coordinator.step(binding());self.client.runs.clear()
        with self.assertRaises(StopIteration):self.coordinator.step(binding())
        self.assertEqual(self.client.submit_calls,1);self.assertTrue(self.store.owners)
    def test_invalid_evidence_does_not_release(self):
        self.client.life='TERMINATED';self.client.result='SUCCESS'
        with self.assertRaises(ContractError):self.coordinator.verify_and_release(binding(),lambda *_:True)
        self.assertTrue(self.store.owners)
    def test_verified_evidence_releases_and_repeat_is_idempotent(self):
        self.client.life='TERMINATED';self.client.result='SUCCESS'
        r=self.coordinator.verify_and_release(binding(),lambda *_:'f'*64)
        self.assertEqual(r.status,'VERIFIED');self.assertFalse(self.store.owners)
        self.assertEqual(self.coordinator.verify_and_release(binding(),lambda *_:(_ for _ in ()).throw(RuntimeError())).status,'VERIFIED')
    def test_unknown_lifecycle_does_not_release(self):
        self.client.life='UNKNOWN'
        with self.assertRaises(ContractError):self.coordinator.step(binding())
        self.assertTrue(self.store.owners)
    def test_invalid_binding_digests_and_generation(self):
        for kw in [dict(generation=True),dict(job_id=-1),dict(config_digest='x'*64)]:
            with self.assertRaises(ContractError):binding(**kw)
