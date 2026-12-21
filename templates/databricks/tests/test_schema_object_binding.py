"""Synthetic fixed schema GET identity: not IAM, producer freeze or Cloud proof."""
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from overseas_cdc import readiness, worker
from overseas_cdc.contracts import ContractError
from overseas_cdc.readiness import DirectorySnapshot
from test_readiness_body import ShortBody

B='offline-bucket';P='schema/a/hr=2026121309/';K=P+'events.json';H='2026121309';RAW=b'{"a":1}\n'
def snapshot(objects=None):
    return DirectorySnapshot(B,P,{},('done',None,b'{}'),objects if objects is not None else ((K,len(RAW),'"fixed"'),))
class SchemaObjectBindingTest(unittest.TestCase):
    def call(self,s3,snap=None,key=K,limit=1024):
        return readiness.read_snapshot_object(s3,snapshot() if snap is None else snap,key,limit)
    def response(self,**updates):
        self.body=ShortBody([RAW[:3],RAW[3:]])
        value=dict(Body=self.body,ContentLength=len(RAW),ETag='"fixed"');value.update(updates)
        self.get=unittest.mock.Mock(return_value=value)
        return SimpleNamespace(get_object=self.get)
    def reject(self,s3):
        with self.assertRaises(ContractError):self.call(s3)
        self.assertEqual(self.body.reads,[]);self.assertEqual(self.body.closed,1)
    def test_exact_ifmatch_full_eof_before_input(self):
        s3=self.response();self.assertEqual(self.call(s3),RAW)
        self.get.assert_called_once_with(Bucket=B,Key=K,IfMatch='"fixed"')
        self.assertEqual(self.body.closed,1);self.assertGreater(len(self.body.reads),2)
    def test_changed_etag_rejected_before_body_read(self):self.reject(self.response(ETag='"changed"'))
    def test_missing_etag_rejected_before_body_read(self):
        s3=self.response();self.get.return_value.pop('ETag');self.reject(s3)
    def test_missing_content_length_rejected_before_body_read(self):
        s3=self.response();self.get.return_value.pop('ContentLength');self.reject(s3)
    def test_changed_length_rejected_before_body_read(self):self.reject(self.response(ContentLength=len(RAW)+1))
    def test_boolean_length_rejected_before_body_read(self):self.reject(self.response(ContentLength=True))
    def test_matching_metadata_short_body_cannot_return_input(self):
        s3=self.response();self.body.chunks=[b'{}']
        with self.assertRaises(ContractError):self.call(s3)
        self.assertEqual(self.body.closed,1)
    def test_invalid_budget_no_network(self):
        for value in [True,0,-1,'1',16*1024*1024+1,len(RAW)-1]:
            s3=self.response()
            with self.subTest(value=value),self.assertRaises(ContractError):self.call(s3,limit=value)
            self.get.assert_not_called()
    def test_invalid_snapshot_no_network(self):
        invalid=[SimpleNamespace(bucket=B,prefix=P,objects=((K,len(RAW),'"fixed"'),)),snapshot(()),
                 snapshot(((K,len(RAW),'"fixed"'),(K,len(RAW),'"fixed"'))),
                 snapshot(((K,True,'"fixed"'),)),snapshot(((K,0,'"fixed"'),)),
                 snapshot(((K,len(RAW),''),)),snapshot(((K,len(RAW)),)),
                 snapshot(((P+'done.json',len(RAW),'"fixed"'),))]
        for snap in invalid:
            s3=self.response()
            with self.subTest(snap=snap),self.assertRaises(ContractError):self.call(s3,snap=snap)
            self.get.assert_not_called()
    def test_outside_snapshot_no_network(self):
        s3=self.response()
        with self.assertRaises(ContractError):self.call(s3,key=P+'other.json')
        self.get.assert_not_called()
    def test_get_failure_redacted_without_retry_or_parse(self):
        s3=self.response();self.get.side_effect=RuntimeError('SYNTHETIC_SECRET')
        with self.assertRaises(ContractError) as caught:self.call(s3)
        self.assertNotIn('SYNTHETIC_SECRET',str(caught.exception));self.assertEqual(self.get.call_count,1)
    def test_interrupt_preserved(self):
        s3=self.response();self.get.side_effect=KeyboardInterrupt()
        with self.assertRaises(KeyboardInterrupt):self.call(s3)
    def test_mismatch_close_error_redacted(self):
        s3=self.response(ETag='"changed"')
        def close():self.body.closed+=1;raise RuntimeError('SYNTHETIC_SECRET')
        self.body.close=close
        with self.assertRaises(ContractError) as caught:self.call(s3)
        self.assertNotIn('SYNTHETIC_SECRET',str(caught.exception));self.assertEqual(self.body.closed,1)
    def worker_call(self,s3):
        mysql=SimpleNamespace(close=lambda:None)
        with patch.object(worker,'directories',return_value=(snapshot(),{})),patch.object(worker,'mysql_connection',return_value=mysql), \
             patch.object(worker,'parse_records',return_value=[]) as parse,patch.object(worker,'ingest_events') as ingest, \
             patch.object(worker,'recheck_directory') as recheck:
            try:worker._run_with_s3(s3,'schema_ingestion',dict(instance='a',database='b',timezone='UTC'),H)
            finally:self.parse=parse;self.ingest=ingest;self.recheck=recheck
    def test_worker_aba_substitution_rejected_before_metadata_commit(self):
        # Post-read listing can equal original again; a changed GET must not ingest.
        s3=self.response(ETag='"changed"')
        with self.assertRaises(ContractError):self.worker_call(s3)
        self.parse.assert_not_called();self.ingest.assert_not_called();self.recheck.assert_not_called()
        self.assertEqual(self.body.closed,1)
    def test_worker_pins_get_before_parse_and_ingest(self):
        s3=self.response();self.worker_call(s3)
        self.get.assert_called_once_with(Bucket=B,Key=K,IfMatch='"fixed"')
        self.parse.assert_called_once_with(RAW,K,'a','b',expected_hour=H,expected_timezone='UTC');self.ingest.assert_called_once()

if __name__=='__main__':unittest.main()
