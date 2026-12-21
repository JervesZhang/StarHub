"""Ambiguous JSON must not become done/config/schema evidence; fake S3 only."""
import io
import json
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.readiness import inspect_directory
from overseas_cdc.schema_ingestion import parse_records
from test_overseas_cdc import S3

class StrictLandingJsonTest(unittest.TestCase):
    def marker(self,extra):
        raw=json.dumps(S3().marker).encode()[:-1]+extra+b'}'
        class AmbiguousS3(S3):
            def get_object(self,**kwargs):return {'Body':io.BytesIO(raw),'ETag':'1','VersionId':'v'}
        return inspect_directory(AmbiguousS3(),'bucket','root/hr=2026121309/','2026121309','UTC','.parquet')
    def test_duplicate_done_member_is_not_readiness(self):
        for extra in [b',"revision":2',b',"file_count":1',b',"timezone":"UTC"']:
            with self.subTest(extra=extra):
                with self.assertRaises(ContractError):self.marker(extra)
    def test_nonfinite_done_extension_is_not_evidence(self):
        for extra in [b',"extra":NaN',b',"extra":1e999']:
            with self.subTest(extra=extra):
                with self.assertRaises(ContractError):self.marker(extra)
    def test_conflicting_schema_identity_members_cannot_be_discarded(self):
        raw=b'{"source":{"name":"cdc.other","name":"cdc.a"},"ts_ms":1,"tableChanges":[]}'
        with self.assertRaises(ContractError):parse_records(raw,'fixture.json','a','b')
    def test_nonfinite_schema_extension_is_not_metadata(self):
        raw=b'{"source":{"name":"cdc.a"},"ts_ms":1,"tableChanges":[],"extra":1e999}'
        with self.assertRaises(ContractError):parse_records(raw,'fixture.json','a','b')
    def test_schema_invalid_utf8_is_contract_error(self):
        with self.assertRaises(ContractError):parse_records(b'\xff','fixture.json','a','b')

    def test_duplicate_config_is_rejected_before_validation(self):
        from unittest.mock import patch
        from overseas_cdc.worker import load_config
        with patch('pathlib.Path.read_text',return_value='{"producer_freeze_confirmed":false,"producer_freeze_confirmed":true}'),patch('overseas_cdc.worker.validate_config') as validate:
            with self.assertRaises(ContractError):load_config('fake.json')
            validate.assert_not_called()
    def test_valid_json_preserves_native_types(self):
        from overseas_cdc.contracts import strict_json
        self.assertEqual(strict_json(b'{"x":[1,0.5,null,true]}'),{'x':[1,0.5,None,True]})
