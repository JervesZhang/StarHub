"""Bounded complete S3 body regression; synthetic streams, no S3 acceptance."""
from copy import deepcopy
from hashlib import sha256
import io
import json
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.readiness import DirectorySnapshot, _body, inspect_directory, recheck_directory
from overseas_cdc import worker
from overseas_cdc.cloud_schedule import DirectorySpec
from test_readiness_budget import S3, PREFIX, ORIGINAL_RECEIPT
import test_cloud_schedule as schedule

LIMIT=65536
class ShortBody:
    def __init__(self,chunks):self.chunks=list(chunks);self.closed=0;self.reads=[]
    def read(self,size):
        self.reads.append(size)
        if not self.chunks:return b''
        raw=self.chunks.pop(0)
        if isinstance(raw,BaseException):raise raw
        if isinstance(raw,bytes) and len(raw)>size:
            self.chunks.insert(0,raw[size:]);return raw[:size]
        return raw
    def close(self):self.closed+=1

class BodyS3(S3):
    def __init__(self,*args,body_factory=None,**kwargs):super().__init__(*args,**kwargs);self.body_factory=body_factory
    def get_object(self,**kwargs):
        self.gets+=1
        raw=json.dumps(self.marker).encode()
        result=self.body_factory(raw,self.gets) if self.body_factory else dict(Body=ShortBody([raw[:13],raw[13:]]),ContentLength=len(raw))
        if isinstance(result,dict) and 'Body' in result:self.streams.append(result['Body'])
        return dict(ETag='done',VersionId='v',**result) if isinstance(result,dict) else result

class ReadinessBodyTest(unittest.TestCase):
    def inspect(self,s3):return inspect_directory(s3,'b',PREFIX,'2026121309','UTC','.parquet')
    def test_short_reads_are_joined_to_eof_before_marker_parse(self):
        s3=BodyS3();snapshot=self.inspect(s3)
        self.assertEqual(snapshot.marker,s3.marker);self.assertEqual(s3.gets,2)
        self.assertTrue(all(b.closed==1 and len(b.reads)==3 for b in s3.streams))
        self.assertEqual(snapshot.marker_identity[2],json.dumps(s3.marker).encode())
    def test_valid_json_prefix_cannot_hide_trailing_document_or_invalid_utf8(self):
        for suffix in [b' {}',b'\xff',b' trailing']:
            s3=BodyS3(body_factory=lambda raw,n:dict(Body=ShortBody([raw,suffix]),ContentLength=len(raw)+len(suffix)))
            with self.subTest(suffix=suffix),self.assertRaises(ContractError):self.inspect(s3)
            self.assertEqual(s3.paginator_calls,0);self.assertEqual(s3.streams[0].closed,1)
    def test_completed_prefix_does_not_bypass_declared_length_at_eof(self):
        for delta in [1,-1]:
            s3=BodyS3(body_factory=lambda raw,n:dict(Body=ShortBody([raw]),ContentLength=len(raw)+delta))
            with self.subTest(delta=delta),self.assertRaises(ContractError):self.inspect(s3)
            self.assertEqual(s3.paginator_calls,0);self.assertEqual(s3.streams[0].closed,1)
    def test_invalid_or_overbudget_content_length_rejected_before_read(self):
        for value in [True,False,-1,'1',None,LIMIT+1]:
            body=ShortBody([RuntimeError('must not read')])
            with self.subTest(value=value),self.assertRaises(ContractError):_body(dict(Body=body,ContentLength=value))
            self.assertEqual(body.reads,[]);self.assertEqual(body.closed,1)
    def test_exact_limit_and_one_extra_byte_have_distinct_results(self):
        raw=json.dumps(S3().marker).encode();padded=raw+b' '*(LIMIT-len(raw))
        s3=BodyS3(body_factory=lambda raw,n:dict(Body=ShortBody([padded]),ContentLength=LIMIT))
        self.assertEqual(self.inspect(s3).marker,s3.marker)
        for header in [False,True]:
            body=ShortBody([padded,b' ']);result=dict(Body=body)
            if header:result['ContentLength']=LIMIT+1
            with self.subTest(header=header),self.assertRaises(ContractError):_body(result)
            self.assertEqual(body.closed,1);self.assertTrue(all(0<n<=65536 for n in body.reads))
    def test_invalid_read_result_or_missing_response_body_is_contract_error(self):
        for result in [None,[],{},dict(Body=None),dict(Body=object())]:
            with self.subTest(result=type(result).__name__),self.assertRaises(ContractError):_body(result)
        for value in [None,'{}',bytearray(b'{}'),1]:
            body=ShortBody([value])
            with self.subTest(value=type(value).__name__),self.assertRaises(ContractError):_body(dict(Body=body))
            self.assertEqual(body.closed,1)
    def test_nonconforming_stream_cannot_return_more_than_requested(self):
        body=ShortBody([])
        body.read=lambda size:b'x'*(size+1)
        with self.assertRaises(ContractError):_body(dict(Body=body))
        self.assertEqual(body.closed,1)
    def test_progress_read_budget_cannot_loop_indefinitely(self):
        body=ShortBody([])
        def tiny(size):
            body.reads.append(size)
            if len(body.reads)>1024:raise RuntimeError('must not read1025')
            return b' '
        body.read=tiny
        with self.assertRaises(ContractError):_body(dict(Body=body))
        self.assertEqual(len(body.reads),1024);self.assertEqual(body.closed,1)
    def test_read_errors_are_redacted_and_interrupt_still_closes_body(self):
        for error in [OSError('SYNTHETIC_SECRET'),TimeoutError('SYNTHETIC_SECRET')]:
            body=ShortBody([error])
            with self.subTest(error=type(error).__name__),self.assertRaises(ContractError) as caught:_body(dict(Body=body))
            self.assertNotIn('SYNTHETIC_SECRET',str(caught.exception));self.assertEqual(body.closed,1)
        body=ShortBody([KeyboardInterrupt()])
        with self.assertRaises(KeyboardInterrupt):_body(dict(Body=body))
        self.assertEqual(body.closed,1)
    def test_second_done_read_must_also_reach_eof_before_identity_success(self):
        def factory(raw,n):return dict(Body=ShortBody([raw]+([b' {}'] if n==2 else [])))
        s3=BodyS3(body_factory=factory)
        with self.assertRaises(ContractError):self.inspect(s3)
        self.assertEqual(s3.gets,2);self.assertEqual(s3.streams[-1].closed,1)
    def test_recheck_uses_complete_body_and_preserves_snapshot(self):
        s3=BodyS3();snapshot=self.inspect(s3);original=deepcopy(snapshot)
        s3.body_factory=lambda raw,n:dict(Body=ShortBody([raw,b' {}']))
        with self.assertRaises(ContractError):recheck_directory(s3,snapshot,'.parquet')
        self.assertEqual(snapshot,original);self.assertEqual(s3.streams[-1].closed,1)
    def test_controller_rejects_trailing_bytes_before_authority_or_freeze(self):
        fixture=schedule.CloudScheduleTest();fixture.setUp()
        try:
            s3=BodyS3(body_factory=lambda raw,n:dict(Body=ShortBody([raw,b' {}'])))
            fixture.controller.s3=s3
            with patch.object(DirectorySpec,'receipt',ORIGINAL_RECEIPT),self.assertRaises(ContractError):fixture.controller.prepare(fixture.req)
            self.assertEqual(fixture.captures,[]);self.assertIsNone(fixture.slots.load(fixture.req))
            self.assertEqual(fixture.client.submit_calls,0);self.assertFalse(fixture.runs.owners)
        finally:fixture.doCleanups()
    def test_schema_ingestion_reads_all_lines_before_parse_or_any_ingest(self):
        raw=b'{"first":1}\n';tail=b'{"second":2}\n';body=ShortBody([raw,tail])
        s3=SimpleNamespace(get_object=lambda **kw:dict(Body=body,ContentLength=len(raw+tail),ETag='fixed'))
        schema=DirectorySnapshot('b','schema/',{},('done',None,b'{}'),(('schema/events.json',len(raw+tail),'fixed'),))
        mysql=SimpleNamespace(close=lambda:None)
        with patch.object(worker,'directories',return_value=(schema,{})),patch.object(worker,'mysql_connection',return_value=mysql), \
             patch.object(worker,'parse_records',return_value=[]) as parse,patch.object(worker,'ingest_events') as ingest, \
             patch.object(worker,'recheck_directory'):
            worker._run_with_s3(s3,'schema_ingestion',dict(instance='a',database='b',timezone='UTC'), '2026121309')
        parse.assert_called_once_with(raw+tail,'schema/events.json','a','b',expected_hour='2026121309',expected_timezone='UTC');ingest.assert_called_once_with(mysql,[])
        self.assertEqual(body.closed,1)
    def test_schema_content_length_failure_prevents_parse_and_ingestion(self):
        body=ShortBody([b'{}\n']);s3=SimpleNamespace(get_object=lambda **kw:dict(Body=body,ContentLength=4,ETag='fixed'))
        schema=DirectorySnapshot('b','schema/',{},('done',None,b'{}'),(('schema/events.json',4,'fixed'),))
        mysql=SimpleNamespace(close=lambda:None)
        with patch.object(worker,'directories',return_value=(schema,{})),patch.object(worker,'mysql_connection',return_value=mysql), \
             patch.object(worker,'parse_records') as parse,patch.object(worker,'ingest_events') as ingest,patch.object(worker,'recheck_directory'):
            with self.assertRaises(ContractError):worker._run_with_s3(s3,'schema_ingestion',dict(instance='a',database='b',timezone='UTC'),'2026121309')
        parse.assert_not_called();ingest.assert_not_called();self.assertEqual(body.closed,1)
    def test_invalid_schema_read_limit_rejected_and_body_closed(self):
        for limit in [True,0,-1,'1',16*1024*1024+1]:
            body=ShortBody([RuntimeError('must not read')]);s3=SimpleNamespace(get_object=lambda **kw:dict(Body=body))
            schema=DirectorySnapshot('b','schema/',{},('done',None,b'{}'),(('schema/events.json',4,'fixed'),))
            mysql=SimpleNamespace(close=lambda:None)
            with patch.object(worker,'directories',return_value=(schema,{})),patch.object(worker,'mysql_connection',return_value=mysql), \
                 patch.object(worker,'parse_records') as parse,patch.object(worker,'ingest_events') as ingest,patch.object(worker,'recheck_directory'):
                with self.subTest(limit=limit),self.assertRaises(ContractError):worker._run_with_s3(s3,'schema_ingestion',dict(instance='a',database='b',timezone='UTC',max_schema_object_bytes=limit),'2026121309')
            parse.assert_not_called();ingest.assert_not_called();self.assertEqual(body.reads,[]);self.assertEqual(body.closed,0) # budget rejects before GET
    def test_legacy_missing_length_is_only_fixture_compatibility_not_authentication(self):
        body=ShortBody([b'a',b'b',b'c'])
        self.assertEqual(_body(dict(Body=body)),b'abc');self.assertEqual(body.closed,1)
    def test_close_failure_cannot_escape_as_secret_or_success(self):
        body=ShortBody([b'{}'])
        def close():body.closed+=1;raise OSError('SYNTHETIC_SECRET')
        body.close=close
        with self.assertRaises(ContractError) as caught:_body(dict(Body=body))
        self.assertNotIn('SYNTHETIC_SECRET',str(caught.exception));self.assertEqual(body.closed,1)

if __name__=='__main__':unittest.main()
