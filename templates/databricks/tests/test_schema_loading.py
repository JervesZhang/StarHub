"""Converged schema loading contracts; fake DB only, not Cloud authentication."""
from copy import deepcopy
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.worker import verified_metadata
from overseas_cdc.warehouse_progress import capture_warehouse,validate_warehouse
from test_overseas_cdc import source,COLUMNS
from test_warehouse_progress import FakeDb


def converged():
    row=deepcopy(source());row['evolved_version']=row['version']
    row['evolved_columns_json']=deepcopy(row['columns_json'])
    row['evolved_table_comment']=row['table_comment']
    return row

class LoadingDb:
    def __init__(self,row):self.row=row;self.pending=False
    def cursor(self):return self
    def __enter__(self):return self
    def __exit__(self,*args):pass
    def execute(self,sql,params=()):self.sql=sql
    def fetchone(self):
        return ({'id':7} if self.pending else None) if 'cdc_schema_history' in self.sql else self.row

class SchemaLoadingTest(unittest.TestCase):
    def setUp(self):
        self.config=dict(instance='a',database='b')
        self.entry=dict(source_table='t',warehouse_mode='cur',warehouse_business_db='s',dwd_table='c.s.t')
    def load(self,row):return verified_metadata(LoadingDb(row),self.config,self.entry)
    def test_valid_converged_schema_is_detached_and_retains_superset(self):
        row=converged();fixed,columns,keys=self.load(row)
        row['target_columns_json'][0]['column_name']='changed';row['evolved_primary_keys'].append('changed')
        self.assertEqual(columns,COLUMNS);self.assertEqual(keys,['id']);self.assertEqual(fixed['table_name'],'t')
        row=converged();row['target_columns_json'].append({'column_name':'retained','target_type':'STRING'})
        self.assertEqual(self.load(row)[1][-1]['column_name'],'retained')
    def test_load_rejects_foreign_source_identity(self):
        for field in ['instance_name','database_name','table_name']:
            row=converged();row[field]='foreign'
            with self.subTest(field=field),self.assertRaises(ContractError):self.load(row)
    def test_load_rejects_bool_float_string_version_pairs(self):
        for value in [True,1.,'1']:
            row=converged();row['version']=row['evolved_version']=value
            with self.subTest(value=value),self.assertRaises(ContractError):self.load(row)
    def test_load_rejects_unverified_current_schema_at_equal_version(self):
        for field,value in [('evolved_columns_json',[]),('evolved_primary_keys',['value']),('evolved_table_comment','other')]:
            row=converged();row[field]=value
            with self.subTest(field=field),self.assertRaises(ContractError):self.load(row)
    def test_load_rejects_missing_or_duplicate_invalid_pk(self):
        for keys in [[],['missing'],['id','id'],[True],'id',{}]:
            row=converged();row['primary_keys']=row['evolved_primary_keys']=keys
            with self.subTest(keys=keys),self.assertRaises(ContractError):self.load(row)
    def test_load_rejects_invalid_or_incomplete_verified_target(self):
        for columns in [[],{},[{'column_name':'id','target_type':'BIGINT'}],
                        COLUMNS+[COLUMNS[0]],COLUMNS+[dict(COLUMNS[0],column_name='ID')],
                        [dict(COLUMNS[0],target_type='INVALID'),COLUMNS[1]],
                        [dict(COLUMNS[0],column_name='__reserved'),COLUMNS[1]]]:
            row=converged();row['target_columns_json']=deepcopy(columns)
            with self.subTest(columns=columns),self.assertRaises(ContractError):self.load(row)
    def test_warehouse_checks_source_identity_before_config_or_publish(self):
        for field in ['instance_name','database_name','table_name']:
            db=FakeDb();db.source=converged();db.source[field]='foreign'
            with self.subTest(field=field),self.assertRaises(ContractError):
                capture_warehouse(db,self.config,self.entry,db.source)
            self.assertEqual(db.updates,[])
        db=FakeDb();db.source=converged();snapshot=capture_warehouse(db,self.config,self.entry,db.source)
        db.source['table_name']='foreign'
        with self.assertRaises(ContractError):validate_warehouse(db,snapshot,True)
        self.assertEqual(db.updates,[])
    def test_warehouse_bool_enabled_after_capture_cannot_publish(self):
        db=FakeDb();snapshot=capture_warehouse(db,self.config,self.entry,db.source)
        db.config['enabled']=True
        with self.assertRaises(ContractError):validate_warehouse(db,snapshot,True)
        self.assertEqual(db.updates,[])
    def test_warehouse_bool_enabled_and_version_do_not_authorize_progress(self):
        db=FakeDb();db.source=converged();db.config['enabled']=True
        with self.assertRaises(ContractError):capture_warehouse(db,self.config,self.entry,db.source)
        db.config['enabled']=1;db.source['version']=True;db.source['evolved_version']=1
        with self.assertRaises(ContractError):capture_warehouse(db,self.config,self.entry,db.source)

if __name__=='__main__':unittest.main()
