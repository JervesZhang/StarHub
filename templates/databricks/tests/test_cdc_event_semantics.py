"""Actual generated SQL checked by SQLite; not Databricks SQL/Cloud proof."""
from copy import deepcopy
from pathlib import Path
import re
import sqlite3
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.loading_sql import parquet_select
from overseas_cdc.worker import validate_events
from test_overseas_cdc import envelope, COLUMNS, CONFIG

ROOT=Path(__file__).resolve().parents[3]
COLS="id INTEGER, __cdc_op TEXT, __cdc_ts_ms INTEGER, __payload_hash TEXT, __source_epoch INTEGER, __source_file_number INTEGER, __source_pos INTEGER, __source_row INTEGER, __landing_hour TEXT"

class Target:
    def __init__(self,rows):
        self.db=sqlite3.connect(':memory:');self.db.execute('CREATE TABLE events ('+COLS+')')
        self.db.executemany('INSERT INTO events VALUES (?,?,?,?,?,?,?,?,?)',rows)
    def query(self,sql):return self.db.execute(sql).fetchall()

def event(key,op='r',payload=None,pos=7,epoch=1):
    return (key,op,100,payload or str(key),epoch,1,pos,0,'2026121309')

def rendered_test():
    # Render only this fixed template's config/ref/hour/key loop. Real dbt compile
    # is independently required; no generic Jinja evaluator is invented here.
    sql=(ROOT/'templates/dbt/databricks_cdc/tests/ods_event_contract.sql').read_text(encoding='utf-8')
    sql=re.sub(r"\{\{ config\(severity='error'\) \}\}",'',sql)
    sql=sql.replace("{{ ref('ods_binlog') }}",'events').replace("{{ var('cdc_hour') }}",'2026121309')
    pattern=r"\{% for key in var\('cdc_primary_keys'\) %\}(.*?)\{% endfor %\}"
    sql=re.sub(pattern,lambda m:m[1].replace('{{ adapter.quote(key) }}','`id`'),sql,flags=re.S)
    if '{{' in sql or '{%' in sql:raise AssertionError('unreviewed template construct')
    return sql

class CdcEventSemanticsTest(unittest.TestCase):
    def quality(self,rows):
        target=Target(rows);self.addCleanup(target.db.close)
        return target.query(rendered_test())
    def worker(self,rows):
        target=Target(rows);self.addCleanup(target.db.close)
        return validate_events(target,'SELECT * FROM events',['id'])
    def test_snapshot_different_keys_shared_coordinate_passes_dbt_quality(self):
        self.assertEqual(self.quality([event(1),event(2)]),[])
    def test_snapshot_same_key_conflicting_payload_blocks_dbt_quality(self):
        self.assertTrue(self.quality([event(1,payload='a'),event(1,payload='b')]))
    def test_snapshot_identical_replay_passes_both_checks(self):
        rows=[event(1),event(1)];self.assertEqual(self.quality(rows),[]);self.worker(rows)
    def test_stream_different_keys_shared_coordinate_blocks_worker(self):
        with self.assertRaises(ContractError):self.worker([event(1,'u'),event(2,'u')])
    def test_stream_different_keys_shared_coordinate_blocks_dbt_quality(self):
        self.assertTrue(self.quality([event(1,'u'),event(2,'u')]))
    def test_stream_distinct_row_indices_pass_both_checks(self):
        first=event(1,'u');second=list(event(2,'u'));second[7]=1
        rows=[first,second];self.assertEqual(self.quality(rows),[]);self.worker(rows)
    def test_same_key_mixed_ops_coordinate_blocks_both_checks(self):
        rows=[event(1,'r','a'),event(1,'u','b')];self.assertTrue(self.quality(rows))
        with self.assertRaises(ContractError):self.worker(rows)
    def test_worker_rejects_nonpositive_epoch(self):
        for epoch in [0,-1]:
            with self.subTest(epoch=epoch),self.assertRaises(ContractError):self.worker([event(1,epoch=epoch)])
    def test_replay_in_another_hour_does_not_change_payload_expression(self):
        one=parquet_select('s3://b/a.parquet',envelope(),COLUMNS,'2026121309',1,CONFIG)
        two=parquet_select('s3://b/b.parquet',envelope(),COLUMNS,'2026121310',2,CONFIG)
        self.assertEqual(self.hash_expression(one),self.hash_expression(two))
    def hash_expression(self,sql):
        return next(line.strip() for line in sql.splitlines() if 'AS `__payload_hash`' in line)
    def test_payload_fingerprint_pins_null_serialization(self):
        sql=parquet_select('s3://b/a.parquet',envelope(),COLUMNS,'2026121309',1,CONFIG)
        self.assertIn("map('ignoreNullFields','false')",self.hash_expression(sql))
    def test_payload_fingerprint_includes_physical_schema_and_presence(self):
        for new in [False,True]:
            sql=parquet_select('s3://b/a.parquet',envelope(new),COLUMNS,'2026121309',1,CONFIG)
            expr=self.hash_expression(sql)
            self.assertIn("'physical_schema'",expr);self.assertIn("'present_columns'",expr)
            self.assertIn("CASE WHEN p.op='d'",expr)
    def test_nested_null_field_absence_has_different_fingerprint_projection(self):
        old=envelope();new=deepcopy(old)
        source=next(f for f in new['fields'] if f['name']=='source')['type']['fields']
        source.append({'name':'optional_null','type':'string'})
        a=parquet_select('s3://b/a.parquet',old,COLUMNS,'2026121309',1,CONFIG)
        b=parquet_select('s3://b/a.parquet',new,COLUMNS,'2026121309',1,CONFIG)
        self.assertNotEqual(self.hash_expression(a),self.hash_expression(b))
