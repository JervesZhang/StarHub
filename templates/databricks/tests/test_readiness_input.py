"""Receipt CONTENT tests only: no network, S3 identity/freeze, coverage or Cloud."""
from copy import deepcopy
from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.readiness_input import validate_readiness_input
from overseas_cdc.remote_jobs import canonical
import test_cloud_schedule as schedule

class ReadinessInputTest(unittest.TestCase):
    def setUp(self):
        self.req=schedule.request()
        self.specs=(schedule.DirectorySpec('b','data/a','business'),schedule.DirectorySpec('b','schema/a','schema'))
    def value(self,req=None):
        return json.loads(canonical({'directories':schedule.input_receipts(req or self.req)}))
    def check(self,value,**kw):
        return validate_readiness_input(canonical(value).encode('utf-8'),request=kw.get('request',self.req),directories=kw.get('directories',self.specs))
    def objects(self,value,objects):
        row=value['directories'][0];row['objects']=objects
        row['objects_sha256']=sha256(json.dumps(objects,separators=(',', ':')).encode('utf-8')).hexdigest()
        row['marker']['file_count']=len(objects);row['marker']['total_bytes']=sum(o[1] for o in objects if type(o[1]) is int)
    def test_exact_empty_receipts_are_detached_not_authentication(self):
        value=self.value();got=self.check(value)
        got['directories'][0]['marker']['revision']=99
        self.assertEqual(value['directories'][0]['marker']['revision'],1)
        self.assertNotIn('approved',got)
    def test_distinct_business_schema_hours_use_their_own_spec(self):
        req=replace(self.req,schema_hour='2026121308')
        self.check(self.value(req),request=req)
        value=self.value(req);value['directories'][1]['marker']['hour']=req.hour
        with self.assertRaises(ContractError):self.check(value,request=req)
    def test_noncanonical_duplicate_nonfinite_oversized_documents_rejected(self):
        good=canonical(self.value()).encode('utf-8')
        for raw in [b' '+good,b'{"directories":[],"directories":[]}',b'{"directories":NaN}',b' '*1048577,b'[]',None]:
            with self.subTest(raw=str(raw)[:80]),self.assertRaises(ContractError):
                validate_readiness_input(raw,request=self.req,directories=self.specs)
    def test_missing_duplicate_reordered_and_extra_receipts_rejected(self):
        base=self.value()
        for rows in [[],base['directories'][:1],[base['directories'][0]]*2,list(reversed(base['directories'])),base['directories']+[base['directories'][0]]]:
            with self.subTest(rows=rows),self.assertRaises(ContractError):self.check({'directories':rows})
    def test_exact_document_and_receipt_fields_required(self):
        value=self.value();value['approved']=True
        with self.assertRaises(ContractError):self.check(value)
        for field in self.value()['directories'][0]:
            value=self.value();del value['directories'][0][field]
            with self.subTest(field=field),self.assertRaises(ContractError):self.check(value)
        value=self.value();value['directories'][0]['approved']=True
        with self.assertRaises(ContractError):self.check(value)
    def test_foreign_directory_kind_bucket_prefix_cannot_be_rehashed(self):
        for field,v in [('kind','schema'),('bucket','foreign'),('prefix','data/a/hr=2026121308/'),('prefix','foreign/hr=2026121309/')]:
            value=self.value();value['directories'][0][field]=v
            with self.subTest(field=field,v=v),self.assertRaises(ContractError):self.check(value)
        with self.assertRaises(ContractError):self.check(self.value(),directories=(self.specs[0],self.specs[0]))
    def test_done_hour_timezone_completion_count_types_rejected(self):
        for field,v in [('hour','2026121308'),('timezone','Asia/Shanghai'),('completed_at','2026-12-13T09:00:00Z'),('completed_at','2026-12-13T12:00:00'),('revision',True),('file_count',False),('total_bytes',-1)]:
            value=self.value();value['directories'][0]['marker'][field]=v
            with self.subTest(field=field,v=v),self.assertRaises(ContractError):self.check(value)
    def test_done_identity_and_digest_shapes_rejected(self):
        for field,v in [('etag',''),('etag',None),('version_id',True),('version_id',''),('objects_sha256','F'*64),('marker_sha256','z'*64),('marker_sha256',None)]:
            value=self.value();value['directories'][0][field]=v
            with self.subTest(field=field,v=v),self.assertRaises(ContractError):self.check(value)
    def test_nonempty_listing_and_unicode_digest_matches_snapshot_protocol(self):
        value=self.value();prefix=value['directories'][0]['prefix']
        self.objects(value,[[prefix+'数据.parquet',13,'"multipart-2"']]);self.check(value)
    def test_listing_digest_and_done_count_bytes_must_match(self):
        for field,v in [('file_count',1),('total_bytes',10)]:
            value=self.value();value['directories'][0]['marker'][field]=v
            with self.subTest(field=field),self.assertRaises(ContractError):self.check(value)
        value=self.value();value['directories'][0]['objects_sha256']='0'*64
        with self.assertRaises(ContractError):self.check(value)
    def test_outside_control_avro_subdirectory_and_bad_object_tuple_rejected(self):
        prefix=self.value()['directories'][0]['prefix']
        for key in ['other/a.parquet',prefix+'x.avro',prefix+'sub/x.parquet',prefix+'done.json',prefix]:
            value=self.value();self.objects(value,[[key,1,'e']])
            with self.subTest(key=key),self.assertRaises(ContractError):self.check(value)
        for obj in ['x',[prefix+'a.parquet',1],{},[prefix+'a.parquet',1,'e',None]]:
            value=self.value();value['directories'][0]['objects']=[obj]
            with self.subTest(obj=obj),self.assertRaises(ContractError):self.check(value)
    def test_duplicate_unordered_or_untyped_listing_rejected(self):
        prefix=self.value()['directories'][0]['prefix']
        for objects in [[[prefix+'a.parquet',1,'e']]*2,[[prefix+'b.parquet',1,'e'],[prefix+'a.parquet',1,'e']],[[prefix+'a.parquet',True,'e']],[[prefix+'a.parquet',0,'e']],[[prefix+'a.parquet','1','e']],[[prefix+'a.parquet',1,None]]]:
            value=self.value();self.objects(value,objects)
            with self.subTest(objects=objects),self.assertRaises(ContractError):self.check(value)
    def test_glob_and_escape_object_keys_rejected_before_freeze(self):
        prefix=self.value()['directories'][0]['prefix']
        for name in ['a*.parquet','a?.parquet','a[1].parquet','a{b,c}.parquet','a\\b.parquet','a\x00.parquet','a\n.parquet']:
            value=self.value();self.objects(value,[[prefix+name,1,'e']])
            with self.subTest(name=name),self.assertRaises(ContractError):self.check(value)

    def test_airflow_inspection_rejects_nonliteral_keys_before_readiness(self):
        from overseas_cdc.readiness import inspect_directory
        from test_overseas_cdc import S3
        prefix='root/hr=2026121309/'
        for name in ['a*.parquet','a?.parquet','a[1].parquet','a{b,c}.parquet','a\\b.parquet','a\x00.parquet','a\n.parquet']:
            s3=S3(files=[{'Key':prefix+name,'Size':4,'ETag':'e'}])
            with self.subTest(name=name),self.assertRaises(ContractError):
                inspect_directory(s3,'bucket',prefix,self.req.hour,'UTC','.parquet')

    def test_schema_listing_excludes_done_and_requires_json(self):
        value=self.value();row=value['directories'][1];row['objects']=[[row['prefix']+'event.json',5,'e']]
        row['marker'].update(file_count=1,total_bytes=5)
        row['objects_sha256']=sha256(json.dumps(row['objects'],separators=(',', ':')).encode()).hexdigest()
        self.check(value)
        row['objects'][0][0]=row['prefix']+'done.json'
        row['objects_sha256']=sha256(json.dumps(row['objects'],separators=(',', ':')).encode()).hexdigest()
        with self.assertRaises(ContractError):self.check(value)

if __name__=='__main__':unittest.main()
