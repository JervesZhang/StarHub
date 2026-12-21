"""Synthetic driver transaction-state guard; no live MySQL isolation proof."""
from pathlib import Path
import sys
import unittest
from types import SimpleNamespace
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.mysql_run_store import MySQLRunStore
import test_schema_execution as execution
from test_mysql_run_store import SqlShapeConnection
from test_remote_jobs import binding

class SchemaTransactionStateTest(unittest.TestCase):
    def setUp(self):
        self.db=SqlShapeConnection();self.addCleanup(self.db.db.close)
        self.store=MySQLRunStore(self.db);self.binding=binding()
        self.store.bind_and_lease(self.binding);self.store.record_run(self.binding.digest,100)

    def test_cursor_outside_transaction_rejected_before_sql(self):
        count=len(self.db.commands)
        with self.db.cursor() as cur:
            with self.assertRaises(ContractError):self.store.assert_prewrite_owner_cursor(cur,self.binding,100)
        self.assertEqual(len(self.db.commands),count)

    def test_cursor_after_commit_rejected_before_sql(self):
        self.db.begin();self.db.commit();count=len(self.db.commands)
        with self.db.cursor() as cur:
            with self.assertRaises(ContractError):self.store.assert_prewrite_owner_cursor(cur,self.binding,100)
        self.assertEqual(len(self.db.commands),count)

    def test_autocommit_true_rejected_before_ddl(self):
        fx=execution.SchemaExecutionTest();fx.setUp();self.addCleanup(fx.doCleanups)
        fx.metadata.get_autocommit=lambda:True
        with self.assertRaises(ContractError):fx.run_candidate()
        self.assertEqual(fx.target.writes,[]);self.assertEqual(fx.metadata.updates,[])

    def test_ended_transaction_during_schema_update_never_success(self):
        fx=execution.SchemaExecutionTest();fx.setUp();self.addCleanup(fx.doCleanups)
        ended=[]; original=fx.metadata.execute
        def execute(sql,params):
            result=original(sql,params)
            if not ended and sql.startswith('UPDATE cdc_schema_latest'):
                ended.append(True);fx.metadata.commit()
            return result
        fx.metadata.execute=execute
        with self.assertRaises(ContractError):fx.run_candidate()
        self.assertEqual(fx.metadata.configs['t']['evolved_schema_version'],0)
        self.assertFalse(any(s.startswith('UPDATE cdc_schema_history') for s,p in fx.metadata.updates))

    def test_missing_or_noncallable_mode_rejected_before_any_io(self):
        for mode in (None,False,'false'):
            db=SimpleNamespace(get_autocommit=mode,server_status=1)
            with self.subTest(mode=mode),self.assertRaises(ContractError):
                MySQLRunStore(db).assert_transaction_session(active=True)

    def test_nonboolean_false_mode_rejected(self):
        for mode in (0,None,'false',{},True):
            db=SimpleNamespace(get_autocommit=lambda:mode,server_status=1)
            with self.subTest(mode=mode),self.assertRaises(ContractError):
                MySQLRunStore(db).assert_transaction_session(active=True)

    def test_invalid_or_autocommit_driver_status_rejected(self):
        for status in (True,None,'1',1.0,-1,65536,2,3):
            db=SimpleNamespace(get_autocommit=lambda:False,server_status=status)
            with self.subTest(status=status),self.assertRaises(ContractError):
                MySQLRunStore(db).assert_transaction_session(active=True)

    def test_exact_state_with_unrelated_flags_accepted(self):
        for status,active in ((0,False),(1,True),(8,False),(9,True),(32769,True)):
            db=SimpleNamespace(get_autocommit=lambda:False,server_status=status)
            with self.subTest(status=status):MySQLRunStore(db).assert_transaction_session(active=active)

    def test_mode_or_status_read_error_propagates_no_sql(self):
        def fail():raise RuntimeError('synthetic state observation outage')
        self.db.get_autocommit=fail;count=len(self.db.commands)
        with self.assertRaises(RuntimeError):self.store.assert_transaction_session(active=True)
        self.assertEqual(len(self.db.commands),count)

    def test_active_session_at_entry_rejected_before_remote_or_ddl(self):
        fx=execution.SchemaExecutionTest();fx.setUp();self.addCleanup(fx.doCleanups)
        fx.metadata.begin()
        with self.assertRaises(ContractError):fx.run_candidate()
        self.assertEqual(fx.calls,[]);self.assertEqual(fx.target.writes,[])
        self.assertTrue(fx.db.db.in_transaction);fx.metadata.rollback()

    def test_rollback_ended_cursor_rejected_before_sql(self):
        self.db.begin();self.db.rollback();count=len(self.db.commands)
        with self.db.cursor() as cur,self.assertRaises(ContractError):
            self.store.assert_prewrite_owner_cursor(cur,self.binding,100)
        self.assertEqual(len(self.db.commands),count)

    def test_invalid_active_argument_rejected(self):
        for active in (1,0,None,'true'):
            with self.subTest(active=active),self.assertRaises(ContractError):
                self.store.assert_transaction_session(active=active)

if __name__=='__main__':unittest.main()
