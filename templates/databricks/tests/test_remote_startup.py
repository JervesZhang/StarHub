"""Synthetic API/SQLite startup handshake, NOT deployed remote/Cloud evidence."""
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.mysql_run_store import MySQLRunStore
from overseas_cdc import remote_release
from test_mysql_run_store import SqlShapeConnection
from test_remote_release import fixture


class RemoteStartupTest(unittest.TestCase):
    def setUp(self):
        self.release,_,self.b,self.inputs,self.remote=fixture()
        self.db=SqlShapeConnection();self.addCleanup(lambda:self.db.db.close())
        self.store=MySQLRunStore(self.db);self.store.bind_and_lease(self.b)
        self.calls=0;self.seconds=0.;self.sleeps=[]
        outer=self
        class Client:
            def inspect(self,run_id,**kw):
                outer.calls+=1
                outer.assertEqual(run_id,100)
                outer.assertEqual(kw,dict(include_history=True,include_resolved_values=True))
                return deepcopy(outer.remote)
        self.client=Client()
    def gate(self):return remote_release.RemoteStartupGate(release=self.release,store=self.store,client=self.client)
    def poke(self):return self.gate().poke(binding=self.b,run_id=100,task_run_id=101)
    def clock(self):return self.seconds
    def sleep(self,seconds):self.sleeps.append(seconds);self.seconds+=seconds
    def wait(self,**kw):
        return self.gate().wait(binding=self.b,run_id=100,task_run_id=101,
            timeout_seconds=kw.pop('timeout_seconds',3),poll_seconds=kw.pop('poll_seconds',1),
            clock=self.clock,sleep=kw.pop('sleep',self.sleep),**kw)
    def snapshot(self):
        return (self.db.rows('SELECT * FROM cdc_cloud_run'),self.db.rows('SELECT * FROM cdc_cloud_target_lease'))
    def test_intent_startup_is_read_only_pending_not_adoption(self):
        before=self.snapshot();self.assertIsNone(self.poke());self.assertEqual(before,self.snapshot())
        with self.assertRaises(ContractError):self.store.assert_prewrite_owner(self.b,100)
        self.assertEqual(before,self.snapshot())
    def test_same_registered_run_becomes_ready_still_not_write_or_release(self):
        self.store.record_run(self.b.digest,100);before=self.snapshot()
        record=self.poke();self.assertEqual(record.status,'SUBMITTED');self.assertEqual(record.run_id,100)
        self.assertEqual(before,self.snapshot())
    def test_registration_between_pokes_resolves_original_run(self):
        def registered(seconds):
            self.sleep(seconds);self.store.record_run(self.b.digest,100)
        record=self.wait(sleep=registered)
        self.assertEqual(record.run_id,100);self.assertEqual(self.calls,2);self.assertEqual(self.sleeps,[1])
        self.assertEqual({r['owner_binding'] for r in self.snapshot()[1]},{self.b.digest})
    def test_timeout_preserves_intent_and_all_leases_no_post_deadline_poke(self):
        before=self.snapshot()
        with self.assertRaises(ContractError):self.wait()
        self.assertEqual(self.calls,3);self.assertEqual(self.sleeps,[1,1,1]);self.assertEqual(before,self.snapshot())
    def test_ownership_missing_conflict_and_terminal_are_not_pending(self):
        mutations=["UPDATE cdc_cloud_target_lease SET owner_binding=NULL",
                   "UPDATE cdc_cloud_target_lease SET owner_binding='other'",
                   "DELETE FROM cdc_cloud_target_lease",
                   "UPDATE cdc_cloud_run SET run_id=102,status='SUBMITTED'",
                   "UPDATE cdc_cloud_run SET run_id=100,status='FAILED'",
                   "DELETE FROM cdc_cloud_run"]
        for sql in mutations:
            with self.subTest(sql=sql):
                try:
                    self.db.db.execute(sql);before=self.snapshot()
                    with self.assertRaises(ContractError):self.poke()
                    self.assertEqual(before,self.snapshot())
                finally:
                    # Independent SQLite fixtures are not MySQL concurrency proof.
                    self.db.db.close();self.db=SqlShapeConnection();self.store=MySQLRunStore(self.db)
                    self.store.bind_and_lease(self.b)
    def test_remote_retry_and_changed_parameters_fail_without_ledger_wait(self):
        for field,value in [('attempt_number',1),('job_parameters',{})]:
            old=self.remote[field];self.remote[field]=value;before=self.snapshot()
            try:
                with self.subTest(field=field),self.assertRaises(ContractError):self.wait()
                self.assertEqual(self.sleeps,[]);self.assertEqual(before,self.snapshot())
            finally:self.remote[field]=old
    def test_backend_outage_and_interruption_do_not_become_pending(self):
        def outage(*args,**kw):raise RuntimeError('synthetic secret must not escape')
        self.client.inspect=outage;before=self.snapshot()
        with self.assertRaises(ContractError) as ctx:self.wait()
        self.assertNotIn('secret',str(ctx.exception));self.assertEqual(self.sleeps,[]);self.assertEqual(before,self.snapshot())
        def interrupted(*args,**kw):raise KeyboardInterrupt('stop')
        self.client.inspect=interrupted
        with self.assertRaises(KeyboardInterrupt):self.wait()
        self.assertEqual(before,self.snapshot())
    def test_invalid_store_results_do_not_authorize_startup(self):
        original=self.store.bind_and_lease(self.b)
        records=[object(),replace(original,run_id=100),replace(original,status='SUBMITTED'),
                 replace(original,run_id=True,status='SUBMITTED'),replace(original,run_id=102,status='SUBMITTED'),
                 replace(original,run_id=100,status='REMOTE_SUCCEEDED')]
        before=self.snapshot()
        for record in records:
            with patch.object(self.store,'assert_startup_owner',return_value=record):
                with self.subTest(record=record),self.assertRaises(ContractError):self.poke()
        self.assertEqual(before,self.snapshot())
    def test_success_during_api_call_after_deadline_cannot_grant_ready(self):
        self.store.record_run(self.b.digest,100);original=self.client.inspect
        def slow(*args,**kw):
            result=original(*args,**kw);self.seconds=4.;return result
        self.client.inspect=slow;before=self.snapshot()
        with self.assertRaises(ContractError):self.wait()
        self.assertEqual(self.calls,1);self.assertEqual(self.sleeps,[]);self.assertEqual(before,self.snapshot())
    def test_backward_clock_and_sleep_interruption_preserve_intent(self):
        def backward(seconds):self.seconds=-1.
        before=self.snapshot()
        with self.assertRaises(ContractError):self.wait(sleep=backward)
        self.assertEqual(self.calls,1);self.assertEqual(before,self.snapshot())
        self.seconds=0.
        def interrupted(seconds):raise KeyboardInterrupt('stop')
        with self.assertRaises(KeyboardInterrupt):self.wait(sleep=interrupted)
        self.assertEqual(before,self.snapshot())
    def test_startup_ready_does_not_replace_last_prewrite_check(self):
        # Use complete content; missing context must not mask the lease check.
        from test_dbt_load_plan import fixture as content_fixture
        plan=content_fixture()['frozen'];directories=content_fixture()['directories']
        self.inputs=[plan.config_bytes,plan.readiness_bytes,plan.schema_bytes]
        self.b=replace(plan.binding,release_digest=self.release.digest)
        self.remote['job_parameters']=self.b.job_parameters()
        self.remote['tasks'][0]['resolved_values']['spark_python_task']['parameters']=self.release.task_parameters(self.b,100,101)
        self.store=MySQLRunStore(SqlShapeConnection());self.addCleanup(self.store.connection.db.close)
        self.store.bind_and_lease(self.b);self.store.record_run(self.b.digest,100)
        self.assertEqual(self.poke().status,'SUBMITTED')
        guard=remote_release.RemoteWriteGuard(release=self.release,store=self.store,client=self.client,request=plan.request,directories=directories)
        kwargs=dict(binding=self.b,run_id=100,task_run_id=101,config_bytes=self.inputs[0],readiness_bytes=self.inputs[1],schema_bytes=self.inputs[2])
        guard.check(**kwargs) # complete context MUST reach ownership and succeed
        self.store.connection.db.execute("UPDATE cdc_cloud_target_lease SET owner_binding=NULL")
        before=(self.store.connection.rows('SELECT * FROM cdc_cloud_run'),self.store.connection.rows('SELECT * FROM cdc_cloud_target_lease'))
        calls=self.calls
        with self.assertRaises(ContractError):guard.check(**kwargs)
        self.assertEqual(self.calls,calls+1)
        self.assertEqual(before,(self.store.connection.rows('SELECT * FROM cdc_cloud_run'),self.store.connection.rows('SELECT * FROM cdc_cloud_target_lease')))

    def test_invalid_wait_budget_and_clock_rejected_before_api(self):
        for kw in [dict(timeout_seconds=True),dict(timeout_seconds=0),dict(timeout_seconds=float('inf')),
                   dict(poll_seconds=0),dict(poll_seconds=True),dict(poll_seconds=4),dict(timeout_seconds=301)]:
            with self.subTest(kw=kw),self.assertRaises(ContractError):self.wait(**kw)
        self.assertEqual(self.calls,0)
        self.seconds=float('nan')
        with self.assertRaises(ContractError):self.wait()
        self.assertEqual(self.calls,0)


if __name__=='__main__':unittest.main()
