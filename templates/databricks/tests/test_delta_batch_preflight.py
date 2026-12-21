"""Actual batch Delta algorithm on synthetic tables; not live/fencing/auth proof."""
from copy import deepcopy
from pathlib import Path
import re
import sys
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.schema_evolve import DeltaTarget, SYSTEM_COLUMNS, DWD_SYSTEM_COLUMNS
from test_delta_reconcile_preflight import physical
from test_overseas_cdc import COLUMNS


def requests():
    return [dict(fqn='c.s.binlog', columns=deepcopy(COLUMNS), system_columns=deepcopy(SYSTEM_COLUMNS), table_comment=''),
            dict(fqn='c.s.warehouse', columns=deepcopy(COLUMNS), system_columns=deepcopy(DWD_SYSTEM_COLUMNS), table_comment='')]


class BatchTarget(DeltaTarget):
    def __init__(self):
        self.tables={r['fqn']:(dict(comment=''), physical(r['columns'],r['system_columns'])) for r in requests()}
        self.events=[]; self.writes=[]; self.after_write=None; self.after_read=None
    def describe(self, fqn):
        self.events.append(('read',fqn))
        value=deepcopy(self.tables.get(fqn))
        if self.after_read:self.after_read(fqn)
        return value
    def execute(self, sql):
        self.events.append(('write',sql));self.writes.append(sql)
        fqn=re.search(r'(?:TABLE|ON TABLE) (`[^`]+`\.`[^`]+`\.`[^`]+`)',sql).group(1).replace('`','')
        if sql.startswith('CREATE TABLE'):
            r=next(r for r in requests() if r['fqn']==fqn)
            self.tables[fqn]=(dict(comment=r['table_comment']),physical(r['columns'],r['system_columns']))
        if sql.startswith('COMMENT ON TABLE'):
            self.tables[fqn][0]['comment']=sql.split(" IS '",1)[1][:-1]
        if ' ALTER COLUMN ' in sql:
            name,comment=re.search(r"ALTER COLUMN `([^`]+)` COMMENT '([^']*)'",sql).groups()
            next(c for c in self.tables[fqn][1] if c['column_name']==name)['comment']=comment
        if ' ADD COLUMNS ' in sql:

            name,typ,comment=re.search(r'ADD COLUMNS \(`([^`]+)` ([A-Z]+) COMMENT \'([^\']*)\'\)',sql).groups()
            self.tables[fqn][1].append(dict(column_name=name,full_data_type=typ,comment=comment))
        if self.after_write:self.after_write(fqn,sql)
    def check(self,fqn,sql):self.events.append(('check',fqn,sql))


class DeltaBatchPreflightTest(unittest.TestCase):
    def run_batch(self,t,items=None,check=None):
        items=requests() if items is None else items
        if hasattr(t,'reconcile_batch'):
            return t.reconcile_batch(items,before_ddl=t.check if check is None else check)
        # Baseline exactly matches existing sequential single-target capability.
        return [t.reconcile(r['fqn'],r['columns'],r['system_columns'],r['table_comment']) for r in items]
    def test_later_layer_known_type_conflict_prevents_first_layer_add(self):
        t=BatchTarget();t.tables['c.s.binlog'][1].pop(0);t.tables['c.s.warehouse'][1][0]['full_data_type']='DOUBLE'
        with self.assertRaises(ContractError):self.run_batch(t)
        self.assertEqual(t.writes,[])
    def test_all_targets_read_only_preflight_before_first_ddl(self):
        t=BatchTarget();t.tables['c.s.binlog'][1].pop(0)
        self.run_batch(t)
        first=next(i for i,e in enumerate(t.events) if e[0]=='write')
        self.assertIn(('read','c.s.warehouse'),t.events[:first])
    def test_check_failure_aborts_before_first_ddl(self):
        t=BatchTarget();t.tables['c.s.binlog'][1].pop(0)
        def reject(*args):raise ContractError('synthetic owner lost')
        with self.assertRaises(ContractError):self.run_batch(t,check=reject)
        self.assertEqual(t.writes,[])
    def test_every_ddl_has_immediate_exact_statement_check(self):
        t=BatchTarget();t.tables['c.s.binlog'][1][:]=physical(system=SYSTEM_COLUMNS)[2:]
        self.run_batch(t)
        for i,event in enumerate(t.events):
            if event[0]=='write':
                self.assertGreater(i,0);self.assertEqual(t.events[i-1],('check','c.s.binlog',event[1]))
    def test_later_write_drift_requires_final_reverify_of_first_layer(self):
        t=BatchTarget();t.tables['c.s.warehouse'][1].pop(0)
        def drift(fqn,sql):t.tables['c.s.binlog'][1][0]['full_data_type']='DOUBLE'
        t.after_write=drift
        with self.assertRaises(ContractError):self.run_batch(t)
        self.assertEqual(len(t.writes),1)

    def test_invalid_later_request_refused_before_any_io(self):
        for field,value in [('columns',[]),('table_comment',1),('fqn','bad;sql'),('system_columns',[('__bad','STRING')])]:
            t=BatchTarget();items=requests();items[-1][field]=value
            with self.subTest(field=field),self.assertRaises(ContractError):self.run_batch(t,items)
            self.assertEqual(t.events,[])
    def test_missing_noncallable_hook_and_empty_batch_refused_before_io(self):
        for hook in [None,True,{},'approved']:
            t=BatchTarget()
            with self.subTest(hook=hook),self.assertRaises(ContractError):t.reconcile_batch(requests(),before_ddl=hook)
            self.assertEqual(t.events,[])
        t=BatchTarget()
        for items in [[],None,{},tuple(requests())]:
            with self.subTest(items=items),self.assertRaises(ContractError):t.reconcile_batch(items,before_ddl=t.check)
        self.assertEqual(t.events,[])
    def test_duplicate_case_alias_and_incomplete_request_before_io(self):
        for change in ['same','case','missing','extra']:
            t=BatchTarget();items=requests()
            if change in ('same','case'):items[-1]['fqn']=items[0]['fqn'].upper() if change=='case' else items[0]['fqn']
            elif change=='missing':items[-1].pop('table_comment')
            else:items[-1]['approved']=True
            with self.subTest(change=change),self.assertRaises(ContractError):self.run_batch(t,items)
            self.assertEqual(t.events,[])
    def test_later_target_unregistered_and_duplicate_columns_zero_ddl(self):
        for change in ['foreign','duplicate']:
            t=BatchTarget();t.tables['c.s.binlog'][1].pop(0)
            col=deepcopy(t.tables['c.s.warehouse'][1][0])
            if change=='foreign':col['column_name']='foreign'
            t.tables['c.s.warehouse'][1].append(col)
            with self.subTest(change=change),self.assertRaises(ContractError):self.run_batch(t)
            self.assertEqual(t.writes,[])
    def test_preflight_is_read_only_and_missing_table_is_allowed(self):
        t=BatchTarget();t.tables.pop('c.s.binlog');r=requests()[0]
        self.assertIsNone(t.preflight(r['fqn'],r['columns'],r['system_columns'],r['table_comment']))
        self.assertEqual(t.writes,[])
        with self.assertRaises(ContractError):t.verify(r['fqn'],r['columns'],r['system_columns'],r['table_comment'])
    def test_new_table_create_has_exact_check_and_no_location(self):
        t=BatchTarget();t.tables.pop('c.s.binlog')
        self.assertEqual(self.run_batch(t),[COLUMNS,COLUMNS])
        self.assertEqual(len(t.writes),1);self.assertTrue(t.writes[0].startswith('CREATE TABLE'))
        self.assertIn('USING DELTA',t.writes[0]);self.assertNotIn('LOCATION',t.writes[0])
        i=next(i for i,e in enumerate(t.events) if e[0]=='write')
        self.assertEqual(t.events[i-1],('check','c.s.binlog',t.writes[0]))
    def test_table_and_column_comment_ddl_each_checked(self):
        t=BatchTarget();t.tables['c.s.binlog'][0]['comment']='old';t.tables['c.s.binlog'][1][0]['comment']='old'
        self.assertEqual(self.run_batch(t),[COLUMNS,COLUMNS]);self.assertEqual(len(t.writes),2)
        for i,e in enumerate(t.events):
            if e[0]=='write':self.assertEqual(t.events[i-1],('check','c.s.binlog',e[1]))
    def test_all_final_reads_occur_after_last_ddl(self):
        t=BatchTarget();t.tables['c.s.binlog'][1].pop(0);t.tables['c.s.warehouse'][1].pop(0)
        self.assertEqual(self.run_batch(t),[list(reversed(COLUMNS)),list(reversed(COLUMNS))])
        last=max(i for i,e in enumerate(t.events) if e[0]=='write')
        self.assertEqual(t.events[-2:],[('read','c.s.binlog'),('read','c.s.warehouse')]);self.assertLess(last,len(t.events)-2)
    def test_two_physical_business_orders_preserved_independently(self):
        t=BatchTarget();rows=t.tables['c.s.warehouse'][1];rows[0],rows[1]=rows[1],rows[0]
        actual=self.run_batch(t);self.assertEqual(actual,[COLUMNS,list(reversed(COLUMNS))]);self.assertEqual(t.writes,[])
    def test_describe_and_check_cannot_mutate_detached_batch_contract(self):
        t=BatchTarget();items=requests();t.tables['c.s.binlog'][1].pop(0)
        def mutate(*args):
            items[-1]['fqn']='c.s.foreign';items[0]['columns'][0]['target_type']='DOUBLE'
        t.after_read=mutate
        self.assertEqual(self.run_batch(t,items,check=mutate),[list(reversed(COLUMNS)),COLUMNS])
        self.assertNotIn('DOUBLE',t.writes[0]);self.assertEqual(items[-1]['fqn'],'c.s.foreign')
    def test_partial_ddl_error_propagates_and_retry_redescribes_idempotently(self):
        t=BatchTarget();t.tables['c.s.binlog'][1].pop(0);t.tables['c.s.warehouse'][1].pop(0)
        error=RuntimeError('synthetic transport after remote mutation')
        def fail(fqn,sql):raise error
        t.after_write=fail
        with self.assertRaises(RuntimeError) as raised:self.run_batch(t)
        self.assertIs(raised.exception,error);self.assertEqual(len(t.writes),1)
        t.after_write=None;t.events.clear()
        self.assertEqual(self.run_batch(t),[list(reversed(COLUMNS)),list(reversed(COLUMNS))]);self.assertEqual(len(t.writes),2)
        self.assertIn('warehouse',t.writes[-1]);self.assertEqual(t.events[:2],[('read','c.s.binlog'),('read','c.s.warehouse')])
    def test_check_failure_on_second_ddl_stops_no_partial_result(self):
        t=BatchTarget();t.tables['c.s.binlog'][1][:]=physical()[2:];calls=[]
        def check(fqn,sql):
            calls.append(sql)
            if len(calls)==2:raise ContractError('synthetic lost lease')
        with self.assertRaises(ContractError):self.run_batch(t,check=check)
        self.assertEqual(len(t.writes),1);self.assertEqual(len(calls),2)
    def test_final_missing_table_or_comment_drift_refuses_return(self):
        for change in ['missing','table_comment','column_comment']:
            t=BatchTarget();t.tables['c.s.warehouse'][1].pop(0)
            def drift(fqn,sql):
                if change=='missing':t.tables.pop('c.s.binlog')
                elif change=='table_comment':t.tables['c.s.binlog'][0]['comment']='drift'
                else:t.tables['c.s.binlog'][1][0]['comment']='drift'
            t.after_write=drift
            with self.subTest(change=change),self.assertRaises(ContractError):self.run_batch(t)
            self.assertEqual(len(t.writes),1)
    def test_no_ddl_batch_still_final_verifies_and_returns_detached(self):
        t=BatchTarget();actual=self.run_batch(t)
        self.assertEqual(actual,[COLUMNS,COLUMNS]);self.assertEqual(t.writes,[])
        actual[0][0]['target_type']='DOUBLE';self.assertEqual(t.tables['c.s.binlog'][1][0]['full_data_type'],'BIGINT')
    def test_default_cloud_schema_entry_remains_unwired(self):
        from job_workflow_candidate.schema_entry import main
        with self.assertRaisesRegex(RuntimeError,'UNWIRED'):main()

if __name__=='__main__':unittest.main()
