"""Fixed schema capture contracts. Synthetic DB, not MySQL/Delta/Cloud evidence."""
from copy import deepcopy
from pathlib import Path
import json
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.schema_evolve import Snapshot,capture,desired_columns
from test_overseas_cdc import source

KEY=('a','b','t')

class CaptureDb:
    def __init__(self,row=None,history=()):
        self.row=source() if row is None else row;self.history=history
        self.commits=0;self.rollbacks=0;self.commands=[]
    def begin(self):pass
    def commit(self):self.commits+=1
    def rollback(self):self.rollbacks+=1
    def cursor(self):return self
    def __enter__(self):return self
    def __exit__(self,*args):pass
    def execute(self,sql,params=()):self.sql=sql;self.commands.append((sql,params))
    def fetchone(self):return self.row
    def fetchall(self):return self.history


def event(**kw):
    return dict(source(),id=7,ddl_type='ALTER',ddl_sql='ALTER TABLE t ADD value VARCHAR(40)',**kw)

class SchemaCaptureTest(unittest.TestCase):
    def test_snapshot_version_pair_rejects_implicit_conversion(self):
        for field,values in [('version',[True,1.,'11',0,-1,None]),('evolved_version',[True,1.,'10',-1,12,None])]:
            for value in values:
                row=source();row[field]=value
                with self.subTest(field=field,value=value),self.assertRaises(ContractError):
                    _=Snapshot(row,()).version
    def test_snapshot_detaches_source_and_history_nested_content(self):
        row=source();history=event();snapshot=Snapshot(row,(history,))
        row['columns_json'][0]['name']='changed';row['primary_keys'].append('changed')
        history['columns_json'][0]['name']='history_changed'
        self.assertEqual(snapshot.source['columns_json'][0]['name'],'id')
        self.assertEqual(snapshot.source['primary_keys'],['id'])
        self.assertEqual(snapshot.history[0]['columns_json'][0]['name'],'id')
    def test_capture_rejects_foreign_source_before_history_query(self):
        for field in ['instance_name','database_name','table_name']:
            row=source();row[field]='foreign';db=CaptureDb(row)
            with self.subTest(field=field),self.assertRaises(ContractError):capture(db,KEY)
            self.assertEqual(db.commits,0);self.assertEqual(db.rollbacks,1)
            self.assertFalse(any('cdc_schema_history' in sql for sql,_ in db.commands))
    def test_capture_rejects_foreign_pending_history_including_future_coordinate(self):
        for field in ['instance_name','database_name','table_name']:
            for pos in [20,40]:
                item=event();item[field]='foreign';item['source_pos']=pos
                db=CaptureDb(history=(item,))
                with self.subTest(field=field,pos=pos),self.assertRaises(ContractError):capture(db,KEY)
                self.assertEqual(db.commits,0);self.assertEqual(db.rollbacks,1)
    def test_capture_never_silently_omits_history_newer_than_fixed_latest(self):
        item=event();item['source_pos']=40;db=CaptureDb(history=(item,))
        with self.assertRaises(ContractError):capture(db,KEY)
        self.assertEqual(db.commits,0);self.assertEqual(db.rollbacks,1)
    def test_capture_rejects_untyped_or_duplicate_history_ids(self):
        for value in [True,1.,'7',0,-1,None]:
            item=event();item['id']=value;db=CaptureDb(history=(item,))
            with self.subTest(value=value),self.assertRaises(ContractError):capture(db,KEY)
        db=CaptureDb(history=(event(),event()))
        with self.assertRaises(ContractError):capture(db,KEY)
    def test_invalid_identity_and_array_shapes_are_contract_errors(self):
        for field,value in [('instance_name',None),('database_name','bad/name'),('table_name',''),
                            ('columns_json',{}),('columns_json',[]),('primary_keys',{}),
                            ('target_columns_json',{}),('evolved_columns_json','invalid')]:
            row=source();row[field]=value;db=CaptureDb(row)
            with self.subTest(field=field,value=value),self.assertRaises(ContractError):capture(db,KEY)
    def test_duplicate_old_source_columns_cannot_hide_type_history(self):
        row=source();row['evolved_columns_json']=[{'name':'value','typeName':'INT','typeExpression':'INT'},
                                                 {'name':'value','typeName':'VARCHAR','typeExpression':'VARCHAR(40)'}]
        with self.assertRaises(ContractError):desired_columns(Snapshot(row,()),{})
    def test_valid_capture_normalizes_json_without_mutating_adapter_rows(self):
        row=source();item=event()
        for value in [row,item]:
            for field in ['columns_json','primary_keys','evolved_primary_keys','evolved_columns_json','target_columns_json']:
                value[field]=json.dumps(value[field])
        before=deepcopy((row,item));db=CaptureDb(row,(item,));snapshot=capture(db,KEY)
        self.assertEqual(snapshot.key,KEY);self.assertEqual(snapshot.version,11)
        self.assertEqual(snapshot.history[0]['id'],7);self.assertEqual(db.commits,1)
        self.assertEqual((row,item),before)
    def test_capture_rejects_string_or_bool_position_before_fixed_snapshot(self):
        for value in [True,'30',30.,None,-1]:
            row=source();row['source_pos']=value;db=CaptureDb(row)
            with self.subTest(value=value),self.assertRaises(ContractError):capture(db,KEY)
            self.assertEqual(db.rollbacks,1);self.assertEqual(db.commits,0)
    def test_snapshot_history_source_identity_cannot_be_foreign(self):
        item=event();item['table_name']='foreign'
        with self.assertRaises(ContractError):Snapshot(source(),(item,))

    def test_snapshot_rejects_duplicate_json_schema_members(self):
        for history in [False, True]:
            row=event() if history else source()
            row['columns_json']='[{"name":"hidden","name":"id","typeName":"BIGINT"}]'
            with self.subTest(history=history), self.assertRaises(ContractError):
                Snapshot(source(),(row,)) if history else Snapshot(row,())

    def test_snapshot_rejects_nonfinite_encoded_schema_values(self):
        for value in ['NaN', 'Infinity', '-Infinity', '1e999']:
            row=source();row['columns_json']='[{"name":"id","typeName":"BIGINT","length":'+value+'}]'
            with self.subTest(value=value), self.assertRaises(ContractError):Snapshot(row,())

    def test_snapshot_valid_first_version_zero_consumed_and_empty_pending(self):
        row=source(1);row['evolved_version']=0;row['evolved_primary_keys']=None
        row['evolved_columns_json']=None;row['target_columns_json']=None
        self.assertEqual(Snapshot(row,()).version,1)

if __name__=='__main__':unittest.main()
