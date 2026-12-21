"""SQLite SQL-shape/rollback stand-in. NOT MySQL isolation/deadlock evidence."""
from dataclasses import replace
import json
from pathlib import Path
import sqlite3
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.mysql_run_store import MySQLRunStore
from overseas_cdc.remote_jobs import RemoteCoordinator
from test_remote_jobs import binding, FakeClient

class SqlShapeConnection:
    def __init__(self):
        self.db=sqlite3.connect(':memory:',isolation_level=None);self.db.row_factory=sqlite3.Row
        self.db.executescript("""CREATE TABLE cdc_cloud_run(
        binding_digest TEXT PRIMARY KEY,binding_json TEXT,workspace_id INTEGER,run_id INTEGER,status TEXT,
        evidence_digest TEXT,UNIQUE(workspace_id,run_id));
        CREATE TABLE cdc_cloud_target_lease(lease_key TEXT PRIMARY KEY,target_identity TEXT,owner_binding TEXT);""")
        self.fail_release_at=None;self.release_count=0;self.commands=[]
    def get_autocommit(self):return False
    @property
    def server_status(self):return int(self.db.in_transaction)
    def begin(self):self.db.execute('BEGIN');self.release_count=0
    def commit(self):self.db.commit()
    def rollback(self):self.db.rollback()
    def cursor(self):return SqlShapeCursor(self)
    def rows(self,sql):return [dict(r) for r in self.db.execute(sql)]

class SqlShapeCursor:
    def __init__(self,c):self.connection=c
    def __enter__(self):return self
    def __exit__(self,*args):pass
    def execute(self,sql,params=()):
        self.connection.commands.append(sql)
        if 'SET owner_binding=NULL' in sql:
            self.connection.release_count+=1
            if self.connection.release_count==self.connection.fail_release_at:raise RuntimeError('release outage')
        sql=sql.replace(' FOR UPDATE','').replace('%s','?')
        sql=sql.replace('ON DUPLICATE KEY UPDATE lease_key=lease_key','ON CONFLICT(lease_key) DO NOTHING')
        self.result=self.connection.db.execute(sql,params);self.rowcount=self.result.rowcount
    def fetchone(self):
        row=self.result.fetchone();return dict(row) if row is not None else None

class MySQLStoreShapeTest(unittest.TestCase):
    def setUp(self):self.db=SqlShapeConnection();self.store=MySQLRunStore(self.db);self.b=binding()
    def owners(self):return {r['target_identity']:r['owner_binding'] for r in self.db.rows('SELECT * FROM cdc_cloud_target_lease')}
    def submitted(self):
        self.store.bind_and_lease(self.b);return self.store.record_run(self.b.digest,100)
    def succeeded(self):self.submitted();return self.store.record_terminal(self.b.digest,'REMOTE_SUCCEEDED')
    def test_intent_and_all_leases_are_persisted(self):
        self.assertEqual(self.store.bind_and_lease(self.b).status,'INTENT')
        self.assertEqual(set(self.owners()),set(self.b.lease_keys))
        self.assertEqual(set(self.owners().values()),{self.b.digest})
        self.assertEqual(self.store.bind_and_lease(self.b).status,'INTENT')
    def test_target_conflict_rolls_back_new_intent_and_partial_claim(self):
        self.store.bind_and_lease(self.b)
        other=binding(hour='2026121310',target_tables=('c.s.new','c.s.cur'))
        with self.assertRaises(ContractError):self.store.bind_and_lease(other)
        self.assertEqual(len(self.db.rows('SELECT * FROM cdc_cloud_run')),1)
        self.assertEqual(set(self.owners()),set(self.b.lease_keys))
    def test_shared_metastore_blocks_cross_workspace_alias(self):
        self.store.bind_and_lease(self.b)
        with self.assertRaises(ContractError):self.store.bind_and_lease(binding(workspace_id=2,dag_id='other'))
    def test_different_metastore_does_not_share_physical_lease(self):
        self.store.bind_and_lease(self.b)
        self.store.bind_and_lease(binding(metastore_id='bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb'))
        self.assertEqual(len(self.owners()),4)
    def test_existing_intent_cannot_reacquire_lost_lease(self):
        self.store.bind_and_lease(self.b)
        self.db.db.execute('UPDATE cdc_cloud_target_lease SET owner_binding=NULL')
        with self.assertRaises(ContractError):self.store.bind_and_lease(self.b)
        self.assertEqual(set(self.owners().values()),{None})
    def test_run_id_conflict_retains_leases(self):
        self.submitted()
        with self.assertRaises(ContractError):self.store.record_run(self.b.digest,101)
        self.assertEqual(self.store.bind_and_lease(self.b).run_id,100)
        self.assertEqual(set(self.owners().values()),{self.b.digest})
    def test_run_id_unique_within_workspace(self):
        self.submitted();other=binding(target_tables=('c.s.other',));self.store.bind_and_lease(other)
        with self.assertRaises(sqlite3.IntegrityError):self.store.record_run(other.digest,100)
        self.assertEqual(self.store.bind_and_lease(other).status,'INTENT')
    def test_retry_record_run_never_regresses_terminal(self):
        self.succeeded();self.assertEqual(self.store.record_run(self.b.digest,100).status,'REMOTE_SUCCEEDED')
    def test_terminal_conflict_retains_original_status(self):
        self.succeeded()
        with self.assertRaises(ContractError):self.store.record_terminal(self.b.digest,'FAILED')
        self.assertEqual(self.store.bind_and_lease(self.b).status,'REMOTE_SUCCEEDED')
    def test_failure_never_releases_leases(self):
        self.submitted();self.store.record_terminal(self.b.digest,'FAILED')
        with self.assertRaises(ContractError):self.store.complete_and_release(self.b.digest,'f'*64)
        self.assertEqual(set(self.owners().values()),{self.b.digest})
    def test_release_outage_rolls_back_all_leases_and_proof(self):
        self.succeeded();self.db.fail_release_at=2
        with self.assertRaises(RuntimeError):self.store.complete_and_release(self.b.digest,'f'*64)
        self.assertEqual(set(self.owners().values()),{self.b.digest})
        row=self.db.rows('SELECT * FROM cdc_cloud_run')[0]
        self.assertEqual(row['status'],'REMOTE_SUCCEEDED');self.assertIsNone(row['evidence_digest'])
    def test_verified_repeat_does_not_reacquire_and_proof_immutable(self):
        self.succeeded();self.store.complete_and_release(self.b.digest,'f'*64)
        self.assertEqual(self.store.bind_and_lease(self.b).status,'VERIFIED')
        self.assertEqual(set(self.owners().values()),{None})
        self.assertEqual(self.store.complete_and_release(self.b.digest,'f'*64).status,'VERIFIED')
        with self.assertRaises(ContractError):self.store.complete_and_release(self.b.digest,'e'*64)
    def test_verified_old_binding_does_not_affect_new_owner(self):
        self.succeeded();self.store.complete_and_release(self.b.digest,'f'*64)
        other=binding(hour='2026121310');self.store.bind_and_lease(other)
        self.store.complete_and_release(self.b.digest,'f'*64)
        self.assertEqual(set(self.owners().values()),{other.digest})
    def test_bad_run_id_and_proof_reject_before_release(self):
        self.store.bind_and_lease(self.b)
        for value in [True,0,'100']:
            with self.assertRaises(ContractError):self.store.record_run(self.b.digest,value)
        self.store.record_run(self.b.digest,100);self.store.record_terminal(self.b.digest,'REMOTE_SUCCEEDED')
        with self.assertRaises(ContractError):self.store.complete_and_release(self.b.digest,True)
        self.assertEqual(set(self.owners().values()),{self.b.digest})
    def test_tampered_workspace_column_blocks(self):
        self.store.bind_and_lease(self.b);self.db.db.execute('UPDATE cdc_cloud_run SET workspace_id=9')
        with self.assertRaises(ContractError):self.store.bind_and_lease(self.b)
    def test_missing_lease_blocks_terminal_transition(self):
        self.submitted();self.db.db.execute('DELETE FROM cdc_cloud_target_lease')
        with self.assertRaises(ContractError):self.store.record_terminal(self.b.digest,'REMOTE_SUCCEEDED')
        self.assertEqual(self.db.rows('SELECT status FROM cdc_cloud_run')[0]['status'],'SUBMITTED')

    def test_changed_lease_identity_is_never_treated_as_same_target(self):
        self.store.bind_and_lease(self.b)
        self.db.db.execute("UPDATE cdc_cloud_target_lease SET target_identity='different'")
        with self.assertRaises(ContractError):self.store.bind_and_lease(self.b)
    def test_invalid_ledger_canonical_json_rejected(self):
        self.store.bind_and_lease(self.b)
        self.db.db.execute("UPDATE cdc_cloud_run SET binding_json=binding_json || ' '")
        with self.assertRaises(ContractError):self.store.bind_and_lease(self.b)
    def test_claim_outage_rolls_back_all_rows(self):
        original=SqlShapeCursor.execute
        def outage(cur,sql,params=()):
            if 'SET owner_binding=%s' in sql and len(self.owners())>1:raise RuntimeError('claim outage')
            return original(cur,sql,params)
        from unittest.mock import patch
        with patch.object(SqlShapeCursor,'execute',outage):
            with self.assertRaises(RuntimeError):self.store.bind_and_lease(self.b)
        self.assertEqual(self.owners(),{});self.assertEqual(self.db.rows('SELECT * FROM cdc_cloud_run'),[])
    def test_completed_record_run_retry_retains_new_owner(self):
        self.succeeded();self.store.complete_and_release(self.b.digest,'f'*64)
        other=binding(hour='2026121310');self.store.bind_and_lease(other)
        self.assertEqual(self.store.record_run(self.b.digest,100).status,'VERIFIED')
        self.assertEqual(set(self.owners().values()),{other.digest})
