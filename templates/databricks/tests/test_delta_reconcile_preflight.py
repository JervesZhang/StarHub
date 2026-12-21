"""Actual DeltaTarget algorithm against synthetic describe/DDL; not live Delta."""
from copy import deepcopy
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.schema_evolve import DeltaTarget,SYSTEM_COLUMNS,DWD_SYSTEM_COLUMNS
from test_overseas_cdc import COLUMNS

def physical(columns=COLUMNS,system=SYSTEM_COLUMNS):
    return [dict(column_name=c['column_name'],full_data_type=c['target_type'],comment=c['column_comment']) for c in columns]+[dict(column_name=n,full_data_type=t,comment='') for n,t in system]
class ObservedTarget(DeltaTarget):
    def __init__(self,first=None,final=None,missing=False):
        self.first=physical() if first is None else first;self.final=self.first if final is None else final
        self.missing=missing;self.reads=0;self.writes=[]
    def describe(self,fqn):
        self.reads+=1
        if self.missing and self.reads==1:return None
        return dict(comment=''),deepcopy(self.first if self.reads==1 else self.final)
    def execute(self,sql):self.writes.append(sql)

class DeltaReconcilePreflightTest(unittest.TestCase):
    def test_duplicate_system_column_cannot_mask_missing_final_column(self):
        first=physical();bad=deepcopy(first);bad[-1]=deepcopy(bad[-2])
        t=ObservedTarget(final=bad)
        with self.assertRaises(ContractError):t.reconcile('c.s.t',COLUMNS)
        self.assertEqual(t.writes,[])
    def test_existing_duplicate_or_case_alias_columns_rejected_before_ddl(self):
        for name in ['__input_file','__INPUT_FILE']:
            rows=physical();rows[-1]=dict(rows[-2],column_name=name)
            t=ObservedTarget(first=rows)
            with self.subTest(name=name),self.assertRaises(ContractError):t.reconcile('c.s.t',COLUMNS)
            self.assertEqual(t.writes,[])
    def test_known_existing_type_conflict_prevents_earlier_add(self):
        rows=physical()[1:];rows[0]['full_data_type']='BIGINT'
        t=ObservedTarget(first=rows)
        with self.assertRaises(ContractError):t.reconcile('c.s.t',COLUMNS)
        self.assertEqual(t.writes,[])
    def test_all_desired_columns_validated_before_describe_or_create(self):
        invalids=[COLUMNS+[dict(COLUMNS[0])],COLUMNS+[dict(COLUMNS[0],column_name='ID')],
            COLUMNS+[dict(COLUMNS[0],column_name='__input_file')],
            [COLUMNS[0],dict(COLUMNS[1],target_type='STRING; DROP TABLE x')],
            [COLUMNS[0],dict(COLUMNS[1],column_comment=12)],[],{},[{}]]
        for columns in invalids:
            t=ObservedTarget(missing=True)
            with self.subTest(columns=columns),self.assertRaises(ContractError):t.reconcile('c.s.t',columns)
            self.assertEqual((t.reads,t.writes),(0,[]))
    def test_system_contract_collision_and_injection_fail_before_io(self):
        for systems in [SYSTEM_COLUMNS+[SYSTEM_COLUMNS[0]],SYSTEM_COLUMNS+[('id','BIGINT')],
            [('__input_file','STRING; DROP TABLE x')],[],[('not_reserved','STRING')],None]:
            t=ObservedTarget()
            with self.subTest(system=systems),self.assertRaises(ContractError):t.reconcile('c.s.t',COLUMNS,systems)
            self.assertEqual((t.reads,t.writes),(0,[]))
    def test_malformed_physical_rows_and_comments_fail_before_ddl(self):
        for row in [{},dict(column_name='id',full_data_type=None,comment=''),
                    dict(column_name='id',full_data_type=123,comment=''),
                    dict(column_name='id',full_data_type='BIGINT',comment=123)]:
            t=ObservedTarget(first=[row]+physical()[1:])
            with self.subTest(row=row),self.assertRaises(ContractError):t.reconcile('c.s.t',COLUMNS)
            self.assertEqual(t.writes,[])
    def test_unregistered_existing_column_never_adopted(self):
        t=ObservedTarget(first=physical()+[dict(column_name='foreign',full_data_type='STRING',comment='')])
        with self.assertRaises(ContractError):t.reconcile('c.s.t',COLUMNS)
        self.assertEqual(t.writes,[])
    def test_final_missing_column_is_rejected_even_after_add(self):
        rows=physical()[1:];t=ObservedTarget(first=rows,final=rows)
        with self.assertRaises(ContractError):t.reconcile('c.s.t',COLUMNS)
        self.assertEqual(len(t.writes),1);self.assertIn('ADD COLUMNS',t.writes[0])
    def test_valid_both_layers_read_only_detached_and_order_preserved(self):
        for system in [SYSTEM_COLUMNS,DWD_SYSTEM_COLUMNS]:
            columns=deepcopy(COLUMNS);rows=physical(columns,system);t=ObservedTarget(first=rows)
            actual=t.reconcile('c.s.t',columns,system)
            self.assertEqual(actual,COLUMNS);self.assertEqual(t.writes,[]);self.assertEqual(t.reads,2)
            actual[0]['target_type']='DOUBLE';self.assertEqual(columns,COLUMNS)
    def test_valid_create_is_managed_delta_no_location_then_final_check(self):
        t=ObservedTarget(missing=True)
        self.assertEqual(t.reconcile('c.s.t',COLUMNS),COLUMNS)
        self.assertEqual(len(t.writes),1);self.assertIn('USING DELTA',t.writes[0]);self.assertNotIn('LOCATION',t.writes[0]);self.assertEqual(t.reads,3)
    def test_existing_physical_order_is_retained_for_positional_loading(self):
        rows=physical();rows[0],rows[1]=rows[1],rows[0];t=ObservedTarget(first=rows)
        self.assertEqual([c['column_name'] for c in t.reconcile('c.s.t',COLUMNS)],['value','id'])
        self.assertEqual(t.writes,[])
    def test_invalid_table_comment_and_target_fail_before_io(self):
        for fqn,comment in [('c.s.t',123),('c.s.t; DROP x',''),(None,'')]:
            t=ObservedTarget()
            with self.subTest(fqn=fqn),self.assertRaises(ContractError):t.reconcile(fqn,COLUMNS,table_comment=comment)
            self.assertEqual((t.reads,t.writes),(0,[]))

    def test_final_duplicate_business_column_cannot_mask_missing_business(self):
        rows=physical();rows[1]=deepcopy(rows[0]);t=ObservedTarget(final=rows)
        with self.assertRaises(ContractError):t.reconcile('c.s.t',COLUMNS)
        self.assertEqual(t.writes,[])
    def test_final_type_and_comment_drift_refused_after_read_only_preflight(self):
        for field,value in [('full_data_type','DOUBLE'),('comment','changed')]:
            rows=physical();rows[0][field]=value;t=ObservedTarget(final=rows)
            with self.subTest(field=field),self.assertRaises(ContractError):t.reconcile('c.s.t',COLUMNS)
            self.assertEqual(t.writes,[])
    def test_valid_missing_business_column_adds_only_missing_and_verifies(self):
        rows=physical();t=ObservedTarget(first=rows[1:],final=rows)
        self.assertEqual(t.reconcile('c.s.t',COLUMNS),COLUMNS)
        self.assertEqual(len(t.writes),1);self.assertIn('ADD COLUMNS (`id` BIGINT',t.writes[0])
        self.assertEqual(t.reads,2)
    def test_normalized_types_and_explicit_null_comments_are_supported(self):
        columns=deepcopy(COLUMNS);columns[0]['target_type']=' bigint ';columns[0]['column_comment']=None
        rows=physical();rows[0]['full_data_type']=' big int ';rows[0]['comment']=None
        # Whitespace normalization preserves the documented current local contract.
        t=ObservedTarget(first=rows);self.assertEqual(t.reconcile('c.s.t',columns,table_comment=None),COLUMNS)
        self.assertEqual(t.writes,[]);self.assertEqual(columns[0]['target_type'],' bigint ')
    def test_create_still_requires_unique_complete_physical_post_observation(self):
        rows=physical();rows[-1]=deepcopy(rows[-2]);t=ObservedTarget(first=rows,missing=True)
        with self.assertRaises(ContractError):t.reconcile('c.s.t',COLUMNS)
        self.assertEqual(len(t.writes),1);self.assertTrue(t.writes[0].startswith('CREATE TABLE'))
    def test_describe_callback_cannot_mutate_fixed_desired_and_system_contract(self):
        columns=deepcopy(COLUMNS);systems=deepcopy(SYSTEM_COLUMNS);t=ObservedTarget();original=t.describe
        def changed(fqn):
            columns[0]['target_type']='DOUBLE';systems[0]=('__foreign','STRING')
            return original(fqn)
        t.describe=changed
        self.assertEqual(t.reconcile('c.s.t',columns,systems),COLUMNS);self.assertEqual(t.writes,[])

if __name__=='__main__':unittest.main()
