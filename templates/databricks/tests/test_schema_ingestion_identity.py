"""Raw schema identity parsing, synthetic only; no live Connector/MySQL."""
from copy import deepcopy
from hashlib import sha1
import json
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.schema_ingestion import parse_records,ingest_events,valid_snapshot
import test_overseas_cdc as fixtures
from test_schema_ingestion_snapshot import IngestionDb

class SchemaIngestionIdentityTest(unittest.TestCase):
    def payload(self):return deepcopy(fixtures.IngestionTest().event())
    def parsed(self,p,instance='a',database='b'):
        return parse_records(json.dumps(p).encode(),'schema/hour/a.json',instance,database)
    def reject(self,p,**kwargs):
        db=IngestionDb()
        with self.assertRaises(ContractError):ingest_events(db,self.parsed(p,**kwargs))
        self.assertEqual(db.sql,[]);self.assertEqual(db.history,{})
        self.assertIsNone(db.latest);self.assertEqual(db.commits,0)
    def test_malformed_identifier_quotes_not_silently_stripped(self):
        for name in ['b.t"','"b.t','b.`t','b.t`','b."t`','"b`".t','"b"".t','b.t""', 'b.``t``']:
            with self.subTest(name=name):
                p=self.payload();p['tableChanges'][0]['id']=name;self.reject(p)
    def test_nontext_table_identity_is_not_string_coerced(self):
        for name in [None,False,0,[],{},['b','t']]:
            with self.subTest(name=name):
                p=self.payload();p['tableChanges'][0]['id']=name;self.reject(p)
    def test_empty_or_unsupported_identifier_parts_rejected_before_sql(self):
        for name in ['b.','b.1table','b.bad-name','b.t;DROP','b.t x','b.t\n','b.表','b.__internal.invalid','b.t.extra']:
            with self.subTest(name=name):
                p=self.payload();p['tableChanges'][0]['id']=name;self.reject(p)
    def test_whole_quoted_qualified_name_not_mistaken_for_two_parts(self):
        for name in ['"b.t"','`b.t`']:
            with self.subTest(name=name):
                p=self.payload();p['tableChanges'][0]['id']=name;self.reject(p)
    def test_supported_unquoted_double_and_backtick_identities_keep_source_event_id(self):
        for name in ['b.t','"b"."t"','`b`.`t`','b."t"','"b".t']:
            with self.subTest(name=name):
                p=self.payload();p['tableChanges'][0]['id']=name;e=self.parsed(p)[0]
                self.assertEqual((e['instance_name'],e['database_name'],e['table_name']),('a','b','t'))
                self.assertTrue(valid_snapshot(e))
                base='|'.join(str(x or '') for x in ['cdc.a','bin.000001',1,name,1000,'CREATE'])
                self.assertEqual(e['event_id'],sha1(base.encode()).hexdigest()[:32])
    def test_explicit_invalid_database_name_does_not_fall_back_to_source_db(self):
        for name in [False,0,'',[],{},1,'bad-name']:
            with self.subTest(name=name):
                p=self.payload();p['databaseName']=name;p['source']['db']='b';self.reject(p)
    def test_missing_or_null_database_name_uses_valid_source_db(self):
        for missing in [False,True]:
            with self.subTest(missing=missing):
                p=self.payload();p['source']['db']='b'
                if missing:p.pop('databaseName')
                else:p['databaseName']=None
                self.assertEqual(self.parsed(p)[0]['database_name'],'b')
    def test_missing_both_database_identities_rejected(self):
        p=self.payload();p.pop('databaseName');p['source'].pop('db',None);self.reject(p)
    def test_source_db_fallback_rejects_nontext_or_unsupported_values(self):
        for name in [False,0,'',None,[],{},'bad-name']:
            with self.subTest(name=name):
                p=self.payload();p.pop('databaseName');p['source']['db']=name;self.reject(p)
    def test_invalid_configured_instance_or_database_rejected_before_sql(self):
        for instance,database in [('bad-name','b'),('a','bad-name'),('', 'b'),('a',False),([], 'b')]:
            with self.subTest(instance=instance,database=database):self.reject(self.payload(),instance=instance,database=database)
    def test_valid_other_database_event_still_ignored(self):
        p=self.payload();p['databaseName']='other';p['tableChanges'][0]['id']='"other"."t"'
        self.assertEqual(self.parsed(p),[])
    def test_database_identity_mismatch_not_silently_routed(self):
        p=self.payload();p['tableChanges'][0]['id']='other.t';self.reject(p)

if __name__=='__main__':unittest.main()
