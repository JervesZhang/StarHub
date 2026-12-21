"""Execute actual Worker prewrite guard statements with SQLite, not Cloud/Delta."""
import ast
from pathlib import Path
import sqlite3
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc import worker
from overseas_cdc.contracts import ContractError

ROOT=Path(__file__).resolve().parents[3]
COLS="id INTEGER, __cdc_op TEXT, __cdc_ts_ms INTEGER, __payload_hash TEXT, __source_epoch INTEGER, __source_file_number INTEGER, __source_pos INTEGER, __source_row INTEGER, __landing_hour TEXT, __landing_revision INTEGER, __input_file TEXT"

def event(op='r',pos=1,epoch=1,key=1,revision=1):
    return (key,op,100,op+str(pos)+str(epoch)+str(key),epoch,1,pos,0,'2026121309',revision,'s3://b/a.parquet')

class Target:
    def __init__(self,rows):
        self.db=sqlite3.connect(':memory:');self.db.execute('CREATE TABLE events ('+COLS+')')
        self.db.executemany('INSERT INTO events VALUES (?,?,?,?,?,?,?,?,?,?,?)',rows)
    def query(self,sql):
        # Only replace the fixed three-part identifier: SQLite has no UC catalog.
        return self.db.execute(sql.replace('`c`.`s`.`ods`','events')).fetchall()

def guard_statements(source):
    tree=ast.parse(source)
    branches=[n for n in ast.walk(tree) if isinstance(n,ast.If) and ast.unparse(n.test)=="stage == 'dwd_load'"]
    if len(branches)!=1:raise AssertionError('exact warehouse branch required')
    body=branches[0].body
    start=next(i for i,n in enumerate(body) if isinstance(n,ast.Expr) and isinstance(n.value,ast.Call) and isinstance(n.value.func,ast.Name) and n.value.func.id in ('validate_events','validate_warehouse_events'))
    end=next(i for i,n in enumerate(body[start:],start) if isinstance(n,ast.Assign) and isinstance(n.value,ast.Call) and isinstance(n.value.func,ast.Name) and n.value.func.id=='reorder_sql')
    if end<=start:raise AssertionError('prewrite guard is empty')
    return ast.fix_missing_locations(ast.Module(body=body[start:end],type_ignores=[]))

def execute_worker_guard(rows,source=None):
    target=Target(rows)
    try:
        if source is None:source=(ROOT/'templates/databricks/overseas_cdc/worker.py').read_text(encoding='utf-8')
        scope=dict(worker.__dict__,target=target,entry={'ods_table':'c.s.ods'},keys=['id'])
        exec(compile(guard_statements(source),'<actual Worker warehouse preflight>','exec'),scope)
    finally:target.db.close()

class WarehouseEventLifecycleTest(unittest.TestCase):
    def test_update_after_delete_blocks_before_warehouse_write(self):
        with self.assertRaises(ContractError):execute_worker_guard([event('r',1),event('d',2),event('u',3)])
    def test_update_after_repeated_delete_blocks(self):
        with self.assertRaises(ContractError):execute_worker_guard([event('r',1),event('d',2),event('d',3),event('u',4)])
    def test_first_update_in_new_source_epoch_blocks(self):
        with self.assertRaises(ContractError):execute_worker_guard([event('r',1),event('u',2),event('u',1,2)])
    def test_first_update_in_history_still_blocks(self):
        with self.assertRaises(ContractError):execute_worker_guard([event('u')])
    def test_delete_then_create_then_update_is_valid(self):
        execute_worker_guard([event('r',1),event('d',2),event('c',3),event('u',4)])
    def test_delete_then_read_then_update_is_valid(self):
        execute_worker_guard([event('r',1),event('d',2),event('r',3),event('u',4)])
    def test_first_delete_tombstone_is_valid(self):
        execute_worker_guard([event('d')])
    def test_first_delete_then_update_without_baseline_blocks(self):
        with self.assertRaises(ContractError):execute_worker_guard([event('d',1),event('u',2)])
    def test_new_epoch_read_then_update_is_valid(self):
        execute_worker_guard([event('r',1),event('u',2),event('r',1,2),event('u',2,2)])
    def test_identical_snapshot_replay_before_update_is_valid(self):
        execute_worker_guard([event('r'),event('r',revision=2),event('u',2)])
    def test_snapshot_keys_share_coordinate_without_lifecycle_conflict(self):
        execute_worker_guard([event('r',key=1),event('r',key=2),event('u',2,key=1)])
    def test_replayed_delete_before_update_blocks(self):
        with self.assertRaises(ContractError):execute_worker_guard([event('r'),event('d',2),event('d',2,revision=2),event('u',3)])
