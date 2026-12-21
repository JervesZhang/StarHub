"""Invalid raw schema snapshots must remain audit-only; synthetic SQL routing.

No MySQL server/Cloud integration, schema completeness authentication or DDL proof.
"""
from copy import deepcopy
import json
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.schema_ingestion import ingest_events,parse_records,valid_snapshot
import test_overseas_cdc as fixtures


class IngestionDb:
    def __init__(self,latest=None):
        self.latest=deepcopy(latest);self.history={};self.sql=[];self.commits=0;self.rollbacks=0
    def cursor(self):return self
    def __enter__(self):return self
    def __exit__(self,*args):pass
    def begin(self):self.old=deepcopy((self.latest,self.history))
    def commit(self):self.commits+=1
    def rollback(self):self.latest,self.history=self.old;self.rollbacks+=1
    def execute(self,sql,params=()):
        self.query=sql;self.params=params;self.sql.append((sql,deepcopy(params)))
        if sql.startswith('INSERT INTO cdc_schema_history'):
            fields=sql.split('(',1)[1].split(')',1)[0].split(',')
            row=dict(zip(fields,params));self.history.setdefault(row['event_id'],deepcopy(row))
        elif sql.startswith('INSERT INTO cdc_schema_latest'):
            self.latest={'synthetic_insert':True}
        elif sql.startswith('UPDATE cdc_schema_latest'):
            self.latest={'synthetic_update':True}
    def fetchone(self):
        if 'GET_LOCK' in self.query:return {'acquired':1}
        if 'RELEASE_LOCK' in self.query:return {'released':1}
        if 'FROM cdc_schema_history' in self.query:return deepcopy(self.history.get(self.params[0]))
        if 'FROM cdc_schema_latest' in self.query:return deepcopy(self.latest)
        raise AssertionError(self.query)


class SchemaIngestionSnapshotTest(unittest.TestCase):
    def payload(self):return deepcopy(fixtures.IngestionTest().event())
    def parsed(self,payload):return parse_records(json.dumps(payload).encode(),'schema/hour/a.json','a','b')[0]
    def assert_audit_only(self,payload):
        event=self.parsed(payload);db=IngestionDb()
        with self.assertRaises(ContractError):ingest_events(db,[event])
        self.assertIsNone(db.latest);self.assertEqual(db.commits,1);self.assertEqual(db.rollbacks,0)
        self.assertEqual(set(db.history),{event['event_id']})
        stored=db.history[event['event_id']]
        self.assertEqual(json.loads(stored['columns_json']),event['columns_json'])
        self.assertEqual(json.loads(stored['primary_keys']),event['primary_keys'])
        self.assertFalse(any(q.startswith(('UPDATE cdc_schema_latest','INSERT INTO cdc_schema_latest')) for q,_ in db.sql))

    def test_missing_column_name_retained_only_in_history(self):
        p=self.payload();p['tableChanges'][0]['table']['columns']=[{'typeName':'BIGINT'}]
        self.assert_audit_only(p)
    def test_nonobject_column_retained_only_in_history(self):
        p=self.payload();p['tableChanges'][0]['table']['columns']=['id']
        self.assert_audit_only(p)
    def test_missing_column_type_retained_only_in_history(self):
        p=self.payload();p['tableChanges'][0]['table']['columns']=[{'name':'id'}]
        self.assert_audit_only(p)
    def test_duplicate_case_alias_columns_retained_only_in_history(self):
        p=self.payload();p['tableChanges'][0]['table']['columns'].append({'name':'ID','typeName':'BIGINT'})
        self.assert_audit_only(p)
    def test_reserved_system_column_retained_only_in_history(self):
        p=self.payload();p['tableChanges'][0]['table']['columns'].append({'name':'__landing_hour','typeName':'STRING'})
        self.assert_audit_only(p)
    def test_primary_key_not_in_columns_retained_only_in_history(self):
        p=self.payload();p['tableChanges'][0]['table']['primaryKeyColumnNames']=['missing']
        self.assert_audit_only(p)
    def test_duplicate_primary_keys_retained_only_in_history(self):
        p=self.payload();p['tableChanges'][0]['table']['primaryKeyColumnNames']=['id','id']
        self.assert_audit_only(p)
    def test_malformed_column_attributes_retained_only_in_history(self):
        for field,value in [('comment',False),('optional',1),('position',False),('length','bad'),('scale',False),('typeName',False)]:
            with self.subTest(field=field):
                p=self.payload();p['tableChanges'][0]['table']['columns'][0][field]=value
                self.assert_audit_only(p)
    def test_malformed_table_comment_retained_only_in_history(self):
        p=self.payload();p['tableChanges'][0]['table']['comment']=False
        self.assert_audit_only(p)
    def test_false_null_and_nonarray_containers_are_not_normalized(self):
        for field in ('columns','primaryKeyColumnNames'):
            for value in (False,None,0,'',{},'id'):
                with self.subTest(field=field,value=value):
                    p=self.payload();p['tableChanges'][0]['table'][field]=value
                    with self.assertRaises(ContractError):self.parsed(p)
    def test_false_null_table_object_is_not_normalized(self):
        for value in (False,None,0,'',[],{}):
            with self.subTest(value=value):
                p=self.payload();p['tableChanges'][0]['table']=value
                if value=={}:
                    self.assert_audit_only(p)
                else:
                    with self.assertRaises(ContractError):self.parsed(p)
    def test_empty_or_absent_columns_still_audit_only(self):
        for remove in (False,True):
            with self.subTest(remove=remove):
                p=self.payload()
                if remove:p['tableChanges'][0]['table'].pop('columns')
                else:p['tableChanges'][0]['table']['columns']=[]
                self.assert_audit_only(p)
    def test_valid_snapshot_keeps_full_raw_metadata(self):
        p=self.payload();column=p['tableChanges'][0]['table']['columns'][0]
        column.update(typeExpression='BIGINT',length=None,scale=None,position=1,optional=False,comment='key',vendorField={'kept':True})
        p['tableChanges'][0]['table']['comment']='source table'
        event=self.parsed(p);self.assertTrue(valid_snapshot(event))
        db=IngestionDb();ingest_events(db,[event])
        self.assertIsNotNone(db.latest);self.assertEqual(db.commits,1)
        self.assertEqual(json.loads(db.history[event['event_id']]['columns_json']),[column])
    def test_missing_primary_key_metadata_is_audit_only(self):
        p=self.payload();p['tableChanges'][0]['table'].pop('primaryKeyColumnNames')
        self.assert_audit_only(p)
    def test_valid_no_primary_key_is_not_invented(self):
        p=self.payload();p['tableChanges'][0]['table']['primaryKeyColumnNames']=[]
        event=self.parsed(p);self.assertTrue(valid_snapshot(event));self.assertEqual(event['primary_keys'],[])
    def test_valid_type_expression_only_remains_accepted(self):
        p=self.payload();column=p['tableChanges'][0]['table']['columns'][0]
        column.pop('typeName');column['typeExpression']='DECIMAL(18,2)'
        event=self.parsed(p);self.assertTrue(valid_snapshot(event))
    def test_invalid_snapshot_never_replaces_existing_latest(self):
        p=self.payload();p['tableChanges'][0]['table']['columns']=[{'name':'id'}]
        event=self.parsed(p);latest=dict(event,version=3,evolved_version=2,source_pos=0)
        latest['columns_json']=[{'name':'id','typeName':'BIGINT'}];db=IngestionDb(latest)
        with self.assertRaises(ContractError):ingest_events(db,[event])
        self.assertEqual(db.latest,latest);self.assertEqual(db.commits,1)
    def test_direct_valid_snapshot_malformed_fields_return_false(self):
        base=self.parsed(self.payload())
        for patch in [{'ddl_sql':None},{'ddl_type':[]},{'columns_json':False},{'primary_keys':False},{'columns_json':[None]}]:
            with self.subTest(patch=patch):self.assertFalse(valid_snapshot(dict(base,**patch)))


if __name__=='__main__':unittest.main()
