"""Raw event scalar validation; local only, not live Connector/MySQL evidence."""
from datetime import datetime,timedelta
from pathlib import Path
import json,sys,unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.schema_ingestion import parse_records,valid_snapshot
import test_overseas_cdc as fixtures

class SchemaIngestionDdlScalarTest(unittest.TestCase):
    def parsed(self,payload):
        return parse_records(json.dumps(payload).encode(),'schema/a.json','a','b')[0]
    def test_nontext_ddl_not_silently_normalized(self):
        for value in (False,True,0,1,[],{},['ALTER'],{'sql':'ALTER'}):
            with self.subTest(value=value):
                p=fixtures.IngestionTest().event();p['ddl']=value
                with self.assertRaises(ContractError):self.parsed(p)
    def test_missing_and_null_ddl_remain_snapshot_compatible(self):
        for missing in (False,True):
            with self.subTest(missing=missing):
                p=fixtures.IngestionTest().event()
                if missing:p.pop('ddl',None)
                else:p['ddl']=None
                e=self.parsed(p);self.assertEqual(e['ddl_sql'],'');self.assertTrue(valid_snapshot(e))
    def test_text_ddl_is_preserved_exactly(self):
        p=fixtures.IngestionTest().event();p['ddl']='ALTER TABLE t ADD value VARCHAR(40) -- 原文'
        self.assertEqual(self.parsed(p)['ddl_sql'],p['ddl'])
    def test_explicit_empty_ddl_remains_snapshot_compatible(self):
        p=fixtures.IngestionTest().event();p['ddl']=''
        self.assertTrue(valid_snapshot(self.parsed(p)))

class SchemaIngestionTimestampTest(unittest.TestCase):
    def parsed(self,ts):
        p=fixtures.IngestionTest().event();p['ts_ms']=ts
        return parse_records(json.dumps(p).encode(),'schema/a.json','a','b')[0]
    def test_supported_upper_millisecond_boundary_is_platform_independent(self):
        self.assertEqual(self.parsed(253402300799999)['event_ts'],datetime(9999,12,31,23,59,59,999000))
    def test_exact_milliseconds_near_upper_boundary(self):
        for ts in (253402300799997,253402300799998):
            with self.subTest(ts=ts):
                self.assertEqual(self.parsed(ts)['event_ts'],datetime(1970,1,1)+timedelta(milliseconds=ts))
    def test_negative_timestamp_rejected(self):
        with self.assertRaises(ContractError):self.parsed(-1)
    def test_boolean_timestamp_rejected(self):
        for value in (False,True):
            with self.subTest(value=value):
                with self.assertRaises(ContractError):self.parsed(value)
    def test_noninteger_timestamp_rejected(self):
        for value in (1.0,'1000',None):
            with self.subTest(value=value):
                with self.assertRaises(ContractError):self.parsed(value)
    def test_timestamp_above_supported_range_rejected_as_contract_error(self):
        with self.assertRaises(ContractError):self.parsed(253402300800000)
    def test_unbounded_integer_rejected_as_contract_error(self):
        with self.assertRaises(ContractError):self.parsed(10**100)
    def test_ordinary_epoch_values_are_exact_and_utc_naive(self):
        for ts in (0,1,1000,1797274800123):
            with self.subTest(ts=ts):
                dt=self.parsed(ts)['event_ts']
                self.assertEqual(dt,datetime(1970,1,1)+timedelta(milliseconds=ts));self.assertIsNone(dt.tzinfo)

if __name__=='__main__':unittest.main()
