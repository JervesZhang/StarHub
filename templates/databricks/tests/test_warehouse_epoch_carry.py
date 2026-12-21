"""Execute generated warehouse windows in SQLite with documented function lowering.

SQLite is NOT Databricks. Only last_value(named_struct(...),true).value and
array_contains are lowered to local equivalents; actual partition/order/frame
and all CTE/ranking SQL remain unchanged. No Cloud/physical Delta evidence.
"""
import json
from pathlib import Path
import re
import sqlite3
import sys
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from overseas_cdc.loading_sql import dwd_current_select, warehouse_lifecycle_query
from overseas_cdc.schema_evolve import SYSTEM_COLUMNS
from overseas_cdc.dbt_load_plan import build_load_plan
from overseas_cdc.contracts import strict_json
import test_dbt_load_plan as plan_fixture

COLUMNS = [{'column_name': 'id', 'target_type': 'BIGINT'},
           {'column_name': 'value', 'target_type': 'BIGINT'}]

class LastPresentWindow:
    def __init__(self): self.latest = None
    def step(self, value):
        if value is not None: self.latest = value
    def inverse(self, value): raise AssertionError('unexpected sliding frame')
    def value(self): return self.latest
    def finalize(self): return self.latest

def event(op='r', epoch=1, pos=1, value=9, present=('id', 'value'), key=1, revision=1):
    return dict(id=key, value=value, __landing_hour='2026121309',
                __landing_revision=revision, __source_epoch=epoch,
                __source_file_number=1, __source_pos=pos, __source_row=0,
                __cdc_op=op, __cdc_ts_ms=100,
                __payload_hash=json.dumps([key,op,epoch,pos,value,list(present)]),
                __input_file='s3://b/a.parquet', __present_columns=json.dumps(list(present)))

def lower_generated(sql):
    pattern = r"\(last_value\(CASE WHEN array_contains\(__present_columns,'([A-Za-z_][A-Za-z0-9_]*)'\) THEN named_struct\('value',`\1`\) END,true\) OVER \(([^)]*)\)\)\.value"
    def lower(match):
        name, window = match.groups()
        return f"json_extract(last_present(CASE WHEN array_contains(__present_columns,'{name}') THEN json_object('value',`{name}`) END) OVER ({window}),'$.value')"
    lowered, count = re.subn(pattern, lower, sql)
    if count != 2: raise AssertionError('both actual business carry expressions required')
    lowered = lowered.replace('`c`.`s`.`ods`', 'events')
    if 'last_value' in lowered or 'named_struct' in lowered:
        raise AssertionError('unsupported SQL left after exact lowering')
    return lowered

def execute_generated(rows, sql=None):
    if sql is None: sql = dwd_current_select('c.s.ods', COLUMNS, ['id'])
    with sqlite3.connect(':memory:') as db:
        db.create_window_function('last_present', 1, LastPresentWindow)
        db.create_function('array_contains', 2, lambda raw, name: name in json.loads(raw))
        names = ['id', 'value'] + [name for name, _ in SYSTEM_COLUMNS]
        types = ','.join('`'+name+'` '+('TEXT' if name in ('__landing_hour','__cdc_op','__payload_hash','__input_file','__present_columns') else 'INTEGER') for name in names)
        db.execute('CREATE TABLE events ('+types+')')
        db.executemany('INSERT INTO events VALUES ('+','.join('?' for _ in names)+')', [[row[name] for name in names] for row in rows])
        cursor = db.execute(lower_generated(sql))
        return [dict(zip([column[0] for column in cursor.description], row)) for row in cursor.fetchall()]

class WarehouseEpochCarryTest(unittest.TestCase):
    def test_new_epoch_first_delete_does_not_inherit_prior_values(self):
        rows = [event(), event('d',epoch=2,value=None,present=('id',))]
        self.assertIsNone(execute_generated(rows)[0]['value'])
    def test_new_epoch_delete_explicit_value_is_retained(self):
        rows = [event(),event('d',epoch=2,value=33)]
        self.assertEqual(execute_generated(rows)[0]['value'],33)
    def test_new_epoch_explicit_null_delete_stays_null(self):
        rows = [event(),event('d',epoch=2,value=None)]
        self.assertIsNone(execute_generated(rows)[0]['value'])
    def test_same_epoch_delete_missing_column_retains_current_value(self):
        rows = [event(),event('d',pos=2,value=None,present=('id',))]
        self.assertEqual(execute_generated(rows)[0]['value'],9)
    def test_new_epoch_read_resets_missing_optional_value(self):
        rows = [event(),event('r',epoch=2,value=None,present=('id',)),event('u',epoch=2,pos=2,value=None,present=('id',))]
        self.assertIsNone(execute_generated(rows)[0]['value'])
    def test_new_epoch_create_resets_missing_optional_value(self):
        rows = [event(),event('c',epoch=2,value=None,present=('id',)),event('u',epoch=2,pos=2,value=None,present=('id',))]
        self.assertIsNone(execute_generated(rows)[0]['value'])
    def test_update_to_null_is_not_last_nonnull_value(self):
        rows = [event(),event('u',pos=2,value=None)]
        self.assertIsNone(execute_generated(rows)[0]['value'])
    def test_missing_update_column_carries_same_generation(self):
        rows = [event(),event('u',pos=2,value=None,present=('id',))]
        self.assertEqual(execute_generated(rows)[0]['value'],9)
    def test_new_epoch_first_delete_replay_cannot_reintroduce_old_value(self):
        rows = [event(),event('d',epoch=2,value=None,present=('id',)),event('d',epoch=2,value=None,present=('id',),revision=2)]
        result=execute_generated(rows)[0]
        self.assertIsNone(result['value']);self.assertEqual(result['__landing_revision'],2)
    def test_second_and_third_epoch_delete_isolation(self):
        rows = [event(),event('d',epoch=2,value=22),event('d',epoch=3,value=None,present=('id',))]
        self.assertIsNone(execute_generated(rows)[0]['value'])
    def test_isolation_does_not_merge_other_primary_keys(self):
        rows = [event(),event(key=2,value=42),event('d',epoch=2,value=None,present=('id',))]
        result={row['id']:row for row in execute_generated(rows)}
        self.assertIsNone(result[1]['value']);self.assertEqual(result[2]['value'],42)
    def test_fixed_load_plan_contains_the_repaired_generated_windows(self):
        args=plan_fixture.fixture()
        plan=strict_json(build_load_plan(**args))
        stage=next(s for s in plan['stages'] if s['model']=='ods_warehouse')
        query=stage['variables']['cdc_select_sql']
        self.assertIn('PARTITION BY `id`,__source_epoch ORDER BY',query)
        self.assertIn('PARTITION BY `id`,__source_epoch,__generation ORDER BY',query)
    def test_first_delete_in_new_epoch_is_explicitly_allowed_by_lifecycle_guard(self):
        # The defect is in projection isolation, not a reason to ban tombstones.
        rows=[event(),event('d',epoch=2,value=None,present=('id',))]
        with sqlite3.connect(':memory:') as db:
            names=list(rows[0]);db.execute('CREATE TABLE events ('+','.join('`'+n+'`' for n in names)+')')
            db.executemany('INSERT INTO events VALUES ('+','.join('?' for _ in names)+')', [[row[n] for n in names] for row in rows])
            self.assertEqual(db.execute(warehouse_lifecycle_query('SELECT * FROM events',['id'])).fetchall(),[])

if __name__ == '__main__': unittest.main()
