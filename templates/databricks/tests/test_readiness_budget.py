"""Bounded S3 enumeration tests; synthetic, never real freeze/Cloud evidence."""
from copy import deepcopy
import io
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.readiness import DirectorySnapshot, inspect_directory, recheck_directory
from overseas_cdc.cloud_schedule import DirectorySpec
from overseas_cdc.readiness_input import validate_readiness_input
from overseas_cdc.remote_jobs import canonical
import test_cloud_schedule as schedule

PREFIX='root/hr=2026121309/'
MAX_FILES=200
MAX_BYTES=1073741824
MAX_PAGES=20

class S3:
    def __init__(self,files=None,marker=None,pages=None):
        self.files=files if files is not None else [dict(Key=PREFIX+'a.parquet',Size=4,ETag='file')]
        self.marker=marker if marker is not None else dict(hour='2026121309',timezone='UTC',revision=1,file_count=1,total_bytes=4,completed_at='2026-12-13T10:00:00Z')
        self.pages=pages if pages is not None else [dict(Contents=self.files,IsTruncated=False)]
        self.gets=0;self.heads=0;self.page_reads=0;self.paginator_calls=0;self.calls=[];self.streams=[]
    def head_object(self,**kwargs): self.heads+=1;return {}
    def get_object(self,**kwargs):
        self.gets+=1;stream=io.BytesIO(json.dumps(self.marker).encode());self.streams.append(stream)
        return dict(Body=stream,ETag='done',VersionId='version')
    def get_paginator(self,name): self.paginator_calls+=1;return self
    def paginate(self,**kwargs):
        self.calls.append(kwargs)
        for page in self.pages:
            self.page_reads+=1
            if isinstance(page,BaseException):raise page
            yield page

class ReadinessBudgetTest(unittest.TestCase):
    def inspect(self,s3,extension='.parquet'):
        return inspect_directory(s3,'bucket',PREFIX,'2026121309','UTC',extension)
    def marker(self,count,size):
        value=deepcopy(S3().marker);value.update(file_count=count,total_bytes=size);return value
    def test_marker_file_and_byte_budget_reject_before_listing(self):
        for marker in [self.marker(MAX_FILES+1,MAX_FILES+1),self.marker(1,MAX_BYTES+1)]:
            s3=S3(marker=marker,pages=[RuntimeError('must not list')])
            with self.subTest(marker=marker),self.assertRaises(ContractError):self.inspect(s3)
            self.assertEqual(s3.paginator_calls,0);self.assertEqual(s3.gets,1)
            self.assertTrue(all(stream.closed for stream in s3.streams))
    def test_marker_zero_and_positive_count_byte_invariants_reject_before_listing(self):
        for count,size in [(0,4),(1,0),(5,4)]:
            s3=S3(marker=self.marker(count,size),pages=[RuntimeError('must not list')])
            with self.subTest(count=count,size=size),self.assertRaises(ContractError):self.inspect(s3)
            self.assertEqual(s3.paginator_calls,0)
    def test_listed_count_over_marker_rejects_before_next_page_or_recheck(self):
        files=S3().files+[dict(Key=PREFIX+'b.parquet',Size=4,ETag='b')]
        s3=S3(pages=[dict(Contents=files,IsTruncated=True,NextContinuationToken='next'),RuntimeError('must not continue')])
        with self.assertRaises(ContractError):self.inspect(s3)
        self.assertEqual(s3.page_reads,1);self.assertEqual(s3.gets,1)
    def test_listed_bytes_over_marker_rejects_before_next_page_or_recheck(self):
        s3=S3(pages=[dict(Contents=[dict(Key=PREFIX+'a.parquet',Size=5,ETag='a')],IsTruncated=True,NextContinuationToken='next'),RuntimeError('must not continue')])
        with self.assertRaises(ContractError):self.inspect(s3)
        self.assertEqual(s3.page_reads,1);self.assertEqual(s3.gets,1)
    def test_duplicate_object_rejects_on_first_repeated_page(self):
        s3=S3(marker=self.marker(2,8),pages=[dict(Contents=S3().files,IsTruncated=True,NextContinuationToken='n'),dict(Contents=S3().files,IsTruncated=False),RuntimeError('must not continue')])
        with self.assertRaises(ContractError):self.inspect(s3)
        self.assertEqual(s3.page_reads,2);self.assertEqual(s3.gets,1)
    def test_invalid_page_and_object_shapes_are_contract_errors(self):
        for page in [None,[],{'Contents':None},{'Contents':{}},{'Contents':[None]}, {'Contents':[{}]}, {'Contents':[{'Key':PREFIX+'a.parquet','Size':4}]}, {'Contents':[{'Key':PREFIX,'Size':True}]}]:
            s3=S3(pages=[page])
            with self.subTest(page=page),self.assertRaises(ContractError):self.inspect(s3)
            self.assertTrue(all(stream.closed for stream in s3.streams))
    def test_page_entry_budget_rejects_before_iteration(self):
        s3=S3(marker=self.marker(0,0),pages=[dict(Contents=[dict(Key=PREFIX,Size=0)]*1001,IsTruncated=False)])
        with self.assertRaises(ContractError):self.inspect(s3)
        self.assertEqual(s3.gets,1)
    def test_page_budget_rejects_before_fetching_twenty_first_page(self):
        pages=[dict(Contents=[],IsTruncated=True,NextContinuationToken=str(i)) for i in range(MAX_PAGES)]
        s3=S3(marker=self.marker(0,0),pages=pages+[RuntimeError('must not fetch page21')])
        with self.assertRaises(ContractError):self.inspect(s3)
        self.assertEqual(s3.page_reads,MAX_PAGES);self.assertEqual(s3.gets,1)
    def test_invalid_truncation_and_repeated_tokens_rejected(self):
        pages=[dict(Contents=[],IsTruncated=True,NextContinuationToken='same')]*2
        variants=[[dict(Contents=[],IsTruncated=True)], [dict(Contents=[],IsTruncated=1)], [dict(Contents=[],IsTruncated=False,NextContinuationToken='next')], [dict(Contents=[],NextContinuationToken='next')], [dict(Contents=[],IsTruncated=True,NextContinuationToken=' ')],pages]
        for value in variants:
            s3=S3(marker=self.marker(0,0),pages=value)
            with self.subTest(pages=value),self.assertRaises(ContractError):self.inspect(s3)
            self.assertEqual(s3.gets,1)
    def test_truncated_end_and_pages_after_terminal_rejected(self):
        for pages in [[dict(Contents=[],IsTruncated=True,NextContinuationToken='next')], [dict(Contents=[],IsTruncated=False),dict(Contents=[],IsTruncated=False)]]:
            s3=S3(marker=self.marker(0,0),pages=pages)
            with self.subTest(pages=pages),self.assertRaises(ContractError):self.inspect(s3)
            self.assertEqual(s3.gets,1)
    def test_exact_file_and_byte_limits_empty_schema_and_legacy_page_shape_preserved(self):
        sizes=[1]*(MAX_FILES-1)+[MAX_BYTES-(MAX_FILES-1)]
        files=[dict(Key=PREFIX+str(i)+'.parquet',Size=size,ETag=str(i)) for i,size in enumerate(sizes)]
        s3=S3(files=files,marker=self.marker(MAX_FILES,MAX_BYTES))
        self.assertEqual(len(self.inspect(s3).objects),MAX_FILES);self.assertEqual(s3.gets,2)
        self.assertNotIn('PaginationConfig',s3.calls[0]) # never use MaxItems to truncate a valid-looking receipt
        for extension,files in [('.parquet',[]),('.json',[dict(Key=PREFIX+'schema.json',Size=4,ETag='schema')])]:
            s3=S3(files=files,marker=self.marker(len(files),sum(f['Size'] for f in files)),pages=[dict(Contents=files)])
            with self.subTest(extension=extension):self.assertEqual(len(self.inspect(s3,extension).objects),len(files))
    def test_exact_twenty_pages_complete_without_partial_receipt(self):
        pages=[dict(Contents=[],IsTruncated=True,NextContinuationToken=str(i)) for i in range(MAX_PAGES-1)]
        pages.append(dict(Contents=S3().files,IsTruncated=False))
        s3=S3(pages=pages)
        self.assertEqual(len(self.inspect(s3).objects),1)
        self.assertEqual(s3.page_reads,MAX_PAGES);self.assertEqual(s3.gets,2)
    def test_empty_paginator_is_not_empty_hour_evidence(self):
        s3=S3(marker=self.marker(0,0),pages=[])
        with self.assertRaises(ContractError):self.inspect(s3)
        self.assertEqual(s3.gets,1)
    def test_recheck_and_directory_receipt_share_budget(self):
        s3=S3(marker=self.marker(MAX_FILES+1,MAX_FILES+1),pages=[RuntimeError('must not list')])
        snapshot=DirectorySnapshot('bucket',PREFIX,s3.marker,('done','version',b'{}'),())
        with self.assertRaises(ContractError):recheck_directory(s3,snapshot,'.parquet')
        with self.assertRaises(ContractError):DirectorySpec('bucket','root','business').receipt(s3,schedule.request())
        self.assertEqual(s3.paginator_calls,0);self.assertEqual(s3.heads,1)
    def test_rehashed_receipt_over_budget_cannot_pass_without_s3_io(self):
        req=schedule.request();rows=schedule.input_receipts(req)
        files=sorted([[rows[0]['prefix']+str(i)+'.parquet',1,str(i)] for i in range(MAX_FILES+1)])
        marker=deepcopy(rows[0]['marker']);marker.update(file_count=len(files),total_bytes=len(files))
        snapshot=DirectorySnapshot('b',rows[0]['prefix'],marker,('done',None,canonical(marker).encode()),tuple(tuple(f) for f in files))
        rows[0]=dict(kind='business',**snapshot.summary(),objects=files)
        raw=canonical(dict(directories=rows)).encode()
        specs=(DirectorySpec('b','data/a','business'),DirectorySpec('b','schema/a','schema'))
        with self.assertRaises(ContractError):validate_readiness_input(raw,request=req,directories=specs)
    def test_controller_rejects_budget_before_authority_freeze_or_submit(self):
        fixture=schedule.CloudScheduleTest();fixture.setUp()
        try:
            s3=S3(marker=self.marker(MAX_FILES+1,MAX_FILES+1),pages=[RuntimeError('must not list')])
            fixture.controller.s3=s3
            with patch.object(DirectorySpec,'receipt',ORIGINAL_RECEIPT):
                with self.assertRaises(ContractError):fixture.controller.prepare(fixture.req)
            self.assertEqual(fixture.captures,[]);self.assertIsNone(fixture.slots.load(fixture.req))
            self.assertEqual(fixture.client.submit_calls,0);self.assertFalse(fixture.runs.owners)
        finally: fixture.doCleanups()

ORIGINAL_RECEIPT=DirectorySpec.receipt
if __name__=='__main__':unittest.main()
