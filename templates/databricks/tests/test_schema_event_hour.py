"""Hour ownership before database/table filtering; not schema coverage or Cloud."""
from datetime import datetime, timedelta, timezone
from copy import deepcopy
import json
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo
from overseas_cdc.contracts import ContractError
from overseas_cdc import worker
from overseas_cdc.schema_ingestion import parse_records, MAX_EVENT_TS_MS
from overseas_cdc.readiness import DirectorySnapshot
import test_overseas_cdc as fixtures

H='2026121309';P='schema/a/hr='+H+'/';K=P+'events.json'
def stamp(value):return int((value-datetime(1970,1,1,tzinfo=timezone.utc)).total_seconds()*1000)
def event(ts=None,database='b',empty=False):
    value=deepcopy(fixtures.IngestionTest().event());value['ts_ms']=stamp(datetime(2026,12,13,9,tzinfo=timezone.utc)) if ts is None else ts
    value['databaseName']=database
    if empty:value['tableChanges']=[]
    else:value['tableChanges'][0]['id']='"'+database+'"."t"'
    return value
def raw(events):return ('\n'.join(json.dumps(e) for e in events)+'\n').encode()
class SchemaEventHourTest(unittest.TestCase):
    def parse(self,events,h=H,z='UTC'):
        return parse_records(raw(events),K,'a','b',expected_hour=h,expected_timezone=z)
    def run_worker(self,events,**config):
        payload=raw(events);snapshot=DirectorySnapshot('offline-bucket',P,{},('done',None,b'{}'),((K,len(payload),'"fixed"'),))
        mysql=SimpleNamespace(close=lambda:None)
        with patch.object(worker,'directories',return_value=(snapshot,{})),patch.object(worker,'mysql_connection',return_value=mysql), \
             patch.object(worker,'read_snapshot_object',return_value=payload),patch.object(worker,'ingest_events') as ingest, \
             patch.object(worker,'recheck_directory') as recheck:
            try:worker._run_with_s3(SimpleNamespace(),'schema_ingestion',dict(instance='a',database='b',timezone='UTC',**config),H)
            finally:self.ingest=ingest;self.recheck=recheck
    def test_worker_empty_tablechanges_outside_hour_rejected(self):
        with self.assertRaises(ContractError):self.run_worker([event(0,empty=True)])
        self.ingest.assert_not_called();self.recheck.assert_not_called()
    def test_worker_foreign_database_outside_hour_rejected(self):
        with self.assertRaises(ContractError):self.run_worker([event(0,database='other')])
        self.ingest.assert_not_called();self.recheck.assert_not_called()
    def test_worker_mixed_eligible_and_empty_outside_hour_no_ingest(self):
        with self.assertRaises(ContractError):self.run_worker([event(),event(0,empty=True)])
        self.ingest.assert_not_called();self.recheck.assert_not_called()
    def test_worker_schema_hour_override_not_business_hour(self):
        self.run_worker([event(stamp(datetime(2026,12,13,8,tzinfo=timezone.utc)))],schema_hour='2026121308')
        self.ingest.assert_called_once();self.assertEqual(self.ingest.call_args.args[1][0]['event_ts'].hour,8)
    def test_worker_same_hour_empty_and_foreign_records_remain_valid(self):
        self.run_worker([event(empty=True),event(database='other')])
        self.ingest.assert_called_once();self.assertEqual(self.ingest.call_args.args[1],[])
    def test_parser_each_approved_timezone_half_open_interval(self):
        for z in ['UTC','Asia/Shanghai','Asia/Singapore','Asia/Tokyo']:
            start=datetime(2026,12,13,9,tzinfo=ZoneInfo(z));ts=stamp(start)
            with self.subTest(z=z):
                self.assertEqual(len(self.parse([event(ts),event(ts+3599999)],z=z)),2)
                for bad in [ts-1,ts+3600000]:
                    with self.assertRaises(ContractError):self.parse([event(bad,empty=True)],z=z)
    def test_parser_foreign_database_same_hour_still_filtered(self):self.assertEqual(self.parse([event(database='other')]),[])
    def test_parser_empty_tablechanges_same_hour_no_fake_schema(self):self.assertEqual(self.parse([event(empty=True)]),[])
    def test_parser_no_tablechanges_field_still_validates_hour(self):
        value=event(0);value.pop('tableChanges')
        with self.assertRaises(ContractError):self.parse([value])
    def test_parser_checks_top_level_ts_not_source_ts(self):
        value=event(0);value['source']['ts_ms']=event()['ts_ms']
        with self.assertRaises(ContractError):self.parse([value])
        value=event();value['source']['ts_ms']=0;self.assertEqual(len(self.parse([value])),1)
    def test_parser_missing_pair_rejected_even_empty_input(self):
        for kwargs in [dict(expected_hour=H),dict(expected_timezone='UTC')]:
            with self.subTest(kwargs=kwargs),self.assertRaises(ContractError):parse_records(b'',K,'a','b',**kwargs)
    def test_parser_invalid_hour_rejected_even_empty_input(self):
        for value in [False,True,0,[],{},'', '2026023009','20261213090']:
            with self.subTest(value=value),self.assertRaises(ContractError):self.parse([],h=value)
    def test_parser_invalid_timezone_rejected_even_empty_input(self):
        for value in [False,0,[],{},'', 'Invalid/Zone','America/New_York']:
            with self.subTest(value=value),self.assertRaises(ContractError):self.parse([],z=value)
    def test_parser_timestamp_extremes_reject_without_datetime_overflow(self):
        for ts in [0,MAX_EVENT_TS_MS]:
            with self.subTest(ts=ts),self.assertRaises(ContractError):self.parse([event(ts,empty=True)],z='Asia/Tokyo')
    def test_parser_second_record_failure_returns_no_partial_events(self):
        with self.assertRaises(ContractError):self.parse([event(),event(0,database='other')])
    def test_parser_legacy_no_context_is_only_unbound_parse(self):
        self.assertEqual(len(parse_records(raw([event(0)]),K,'a','b')),1)
    def test_parser_early_year_does_not_depend_on_platform_strftime_padding(self):
        # 1970 boundary is well within existing data contract and avoids Windows strftime quirks.
        self.assertEqual(self.parse([event(0)],h='1970010100')[0]['event_ts'],datetime(1970,1,1))

if __name__=='__main__':unittest.main()
