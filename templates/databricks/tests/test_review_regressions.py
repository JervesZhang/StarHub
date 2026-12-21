"""Multi-round review regressions. No claim of cloud/provider integration."""
from __future__ import annotations

import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.loading_sql import parquet_select
from overseas_cdc.readiness import inspect_directory
from overseas_cdc.schema_evolve import Snapshot, desired_columns, evolve
from overseas_cdc.schema_ingestion import parse_records, valid_snapshot
from test_overseas_cdc import COLUMNS, CONFIG, S3, source, envelope


class ReviewRegressionTest(unittest.TestCase):
    def test_converged_evolve_still_verifies_actual_target(self):
        row=source(); row['evolved_version']=row['version']
        snapshot=Snapshot(row, ())
        class Drifted:
            def reconcile(self, *args, **kwargs):
                raise ContractError('physical target drift')
        with patch('overseas_cdc.schema_evolve.capture',return_value=snapshot):
            with self.assertRaisesRegex(ContractError,'physical target drift'):
                evolve(None,Drifted(),snapshot.key,'c.s.t',{})

    def test_pending_transient_column_is_not_lost(self):
        row=source()
        event=dict(row,source_pos=20,ddl_type='ALTER',ddl_sql='ALTER TABLE t ADD COLUMN transient bigint')
        event['columns_json']=row['columns_json']+[{'name':'transient','typeName':'BIGINT','typeExpression':'BIGINT'}]
        actual=desired_columns(Snapshot(row,(event,)),{})
        self.assertIn('transient',[c['column_name'] for c in actual])

    def test_pending_transient_type_change_is_blocked(self):
        row=source()
        older=dict(row,source_pos=20,ddl_type='ALTER',ddl_sql='ALTER TABLE t MODIFY id int')
        older['columns_json']=[{'name':'id','typeName':'INT','typeExpression':'INT'}]
        with self.assertRaises(ContractError):desired_columns(Snapshot(row,(older,)),{})

    def test_change_without_column_keyword_is_unsafe(self):
        event=dict(ddl_type='ALTER',ddl_sql='ALTER TABLE t CHANGE a b BIGINT',columns_json=[{'name':'b'}])
        self.assertFalse(valid_snapshot(event))

    def test_missing_etag_cannot_prove_directory_identity(self):
        s3=S3();s3.files[0].pop('ETag')
        with self.assertRaises(ContractError):
            inspect_directory(s3,'b','root/hr=2026121309/','2026121309','UTC','.parquet')

    def test_zero_byte_data_is_not_a_valid_empty_hour(self):
        s3=S3();s3.files[0]['Size']=0;s3.marker['total_bytes']=0
        with self.assertRaises(ContractError):
            inspect_directory(s3,'b','root/hr=2026121309/','2026121309','UTC','.parquet')

    def test_source_identity_is_required_in_parquet(self):
        physical=envelope()
        for f in physical['fields']:
            if f['name']=='source':
                f['type']['fields']=[c for c in f['type']['fields'] if c['name'] not in ('name','db','table')]
        with self.assertRaises(ContractError):
            parquet_select('s3://b/x.parquet',physical,COLUMNS,'2026121309',1,CONFIG)

    def test_business_identity_sql_fails_instead_of_filtering(self):
        from test_overseas_cdc import struct
        physical=envelope()
        next(f for f in physical['fields'] if f['name']=='source')['type']=struct(file='string',pos='long',row='integer',ts_ms='long',name='string',db='string',table='string')
        config=dict(CONFIG,expected_source_name='cdc.a',expected_database='b',expected_table='t')
        query=parquet_select('s3://b/x.parquet',physical,COLUMNS,'2026121309',1,config)
        self.assertIn('source identity mismatch',query)
        self.assertIn("p.source.name='cdc.a'",query)
        self.assertIn("p.source.db='b'",query)
        self.assertIn("p.source.table='t'",query)
        self.assertNotIn('WHERE p.source',query)

    def test_wrapped_null_schema_event_is_a_contract_error(self):
        with self.assertRaises(ContractError):parse_records(b'{"payload":null}','x','a','b')

    def test_cloud_cannot_enable_worker_local_prototype(self):
        from test_overseas_cdc import AirflowTemplateTest
        helpers=AirflowTemplateTest();module,_,_=helpers.template()
        config=helpers.config();config['deployment_environment']='cloud'
        with self.assertRaises(RuntimeError):module.OverseasHourlyDagFactory(config)

    def test_case_alias_target_collision_is_rejected(self):
        from overseas_cdc.worker import validate_config
        config=dict(instance='a',database='b',bucket='b',business_prefix='data',schema_prefix='schema',timezone='UTC',
                    producer_freeze_confirmed=True,databricks_sql_p0_confirmed=True,schema_hour_alignment_confirmed=True,
                    runtime_versions={},tables=[dict(source_table='t',ods_table='C.S.T',dwd_table='c.s.t',source_epoch=1,source_binlog_prefix='bin.')])
        with self.assertRaisesRegex(ContractError,'exclusive target'):
            validate_config(config)

    def test_comment_history_is_covered_by_current_not_replayed(self):
        row=source(); old=dict(row,source_pos=20,table_comment='old')
        old['columns_json']=[dict(c,comment='old') for c in row['columns_json']]
        result=desired_columns(Snapshot(row,(old,)),{})
        self.assertTrue(all(c['column_comment']=='' for c in result))

    def test_history_length_change_is_not_hidden_by_final_snapshot(self):
        row=source();old=dict(row,source_pos=20)
        old['columns_json']=[dict(c,length=999) for c in row['columns_json']]
        with self.assertRaises(ContractError):desired_columns(Snapshot(row,(old,)),{})

    def test_source_identity_field_type_must_be_string(self):
        physical=envelope()
        fields=next(f for f in physical['fields'] if f['name']=='source')['type']['fields']
        next(f for f in fields if f['name']=='db')['type']='long'
        with self.assertRaises(ContractError):parquet_select('s3://b/x.parquet',physical,COLUMNS,'2026121309',1,CONFIG)

    def test_source_position_cannot_be_float_or_string_cast(self):
        for typ in ['double','string']:
            physical=envelope()
            fields=next(f for f in physical['fields'] if f['name']=='source')['type']['fields']
            next(f for f in fields if f['name']=='pos')['type']=typ
            with self.assertRaises(ContractError):parquet_select('s3://b/x.parquet',physical,COLUMNS,'2026121309',1,CONFIG)

    def test_missing_deployment_mode_cannot_silently_enable_dag(self):
        from test_overseas_cdc import AirflowTemplateTest
        helper=AirflowTemplateTest();module,_,_=helper.template();config=helper.config()
        config.pop('deployment_environment')
        with self.assertRaises(RuntimeError):module.OverseasHourlyDagFactory(config)

    def test_pending_pk_switch_back_is_not_hidden(self):
        row=source();old=dict(row,source_pos=20,primary_keys=['value'])
        with self.assertRaises(ContractError):desired_columns(Snapshot(row,(old,)),{})

    def test_duplicate_listing_keys_are_rejected(self):
        s3=S3();s3.files*=2;s3.marker['file_count']=2;s3.marker['total_bytes']=8
        with self.assertRaises(ContractError):inspect_directory(s3,'b','root/hr=2026121309/','2026121309','UTC','.parquet')

    def test_malformed_completed_at_is_a_contract_error(self):
        for val in [None, True, '', 'not-a-date']:
            s3=S3();s3.marker['completed_at']=val
            with self.assertRaises(ContractError):inspect_directory(s3,'b','root/hr=2026121309/','2026121309','UTC','.parquet')

    def test_alter_table_rename_to_is_unsafe(self):
        self.assertFalse(valid_snapshot(dict(ddl_type='ALTER',ddl_sql='ALTER TABLE t RENAME TO new_t',columns_json=[{'name':'id'}])))

    def test_empty_expected_column_set_cannot_be_published(self):
        from overseas_cdc.schema_evolve import publish
        from test_overseas_cdc import FakeMysql
        with self.assertRaises(ContractError):publish(FakeMysql(),Snapshot(source(),()),[dict(COLUMNS[0],column_name='other')])

    def test_same_version_noop_refresh_is_retry_safe(self):
        from overseas_cdc.schema_evolve import publish
        from test_overseas_cdc import FakeMysql
        db=FakeMysql(evolved=11);db.rowcount=0
        publish(db,Snapshot(source(),()),COLUMNS)
        self.assertTrue(db.committed)

    def test_equal_versions_with_pending_history_cannot_load(self):
        from overseas_cdc.worker import verified_metadata
        class Db:
            def cursor(self):return self
            def __enter__(self):return self
            def __exit__(self,*args):pass
            def execute(self,sql,params):self.sql=sql
            def fetchone(self):
                if 'cdc_schema_history' in self.sql:return {'id':99}
                return dict(source(),version=11,evolved_version=11,evolved_primary_keys=['id'])
        with self.assertRaises(ContractError):verified_metadata(Db(),dict(instance='a',database='b'),dict(source_table='t'))

    def test_duplicate_event_id_with_different_immutable_data_is_rejected(self):
        from overseas_cdc.schema_ingestion import ingest_events
        event=parse_records(json.dumps(__import__('test_overseas_cdc').IngestionTest().event()).encode(),'x','a','b')[0]
        class Db:
            rowcount=0
            def begin(self):pass
            def commit(self):pass
            def rollback(self):pass
            def cursor(self):return self
            def __enter__(self):return self
            def __exit__(self,*args):pass
            def execute(self,sql,params):self.sql=sql
            def fetchone(self):
                if 'GET_LOCK' in self.sql:return {'acquired':1}
                if 'cdc_schema_history' in self.sql:return dict(event,ddl_sql='DIFFERENT')
                return None
        with self.assertRaises(ContractError):ingest_events(Db(),[event])

    def test_converged_reconcile_is_read_only_but_still_verifies(self):
        from overseas_cdc.schema_evolve import DeltaTarget,SYSTEM_COLUMNS
        class Target(DeltaTarget):
            def __init__(self):self.writes=[];self.reads=0
            def describe(self,fqn):
                self.reads+=1
                return ({'comment':''},[dict(column_name=c['column_name'],full_data_type=c['target_type'],comment=c['column_comment']) for c in COLUMNS]+
                        [dict(column_name=n,full_data_type=t,comment='') for n,t in SYSTEM_COLUMNS])
            def execute(self,sql):self.writes.append(sql)
        target=Target();self.assertEqual(target.reconcile('c.s.t',COLUMNS),COLUMNS)
        self.assertGreaterEqual(target.reads,2);self.assertEqual(target.writes,[])

    def test_acceptance_never_uses_local_green_as_cloud_proof(self):
        from review_acceptance import assess
        registry={'findings':[],'required_gates':[{'id':'G1','status':'PENDING','evidence':None}]}
        report=assess(registry,True,set())
        self.assertEqual(report['status'],'NOT_ACCEPTED')
        self.assertIn('G1:PENDING_INTEGRATION',report['blockers'])

    def test_hand_edited_gate_status_is_not_trusted(self):
        from review_acceptance import assess
        registry={'findings':[],'required_gates':[{'id':'G1','status':'PASS','evidence':'fake'}]}
        self.assertIn('G1:UNVERIFIED_EVIDENCE',assess(registry,True,set())['blockers'])

    def test_missing_regression_blocks_local_closure(self):
        from review_acceptance import assess
        registry={'findings':[{'id':'R1','status':'CLOSED_LOCAL','regression':'missing'}],'required_gates':[]}
        self.assertIn('R1:MISSING_REGRESSION',assess(registry,True,set())['blockers'])

    def test_review_registry_closed_findings_have_unique_ids_and_tests(self):
        import review_acceptance as review
        registry=json.loads(review.REGISTRY.read_text(encoding='utf-8'))
        self.assertEqual(len({f['id'] for f in registry['findings']}),len(registry['findings']))
        closed=[f for f in registry['findings'] if f['status']=='CLOSED_LOCAL']
        self.assertTrue(all(f['regression'] for f in closed))
        self.assertEqual({g['id'] for g in registry['required_gates']},{'G'+str(n) for n in range(1,11)})

    def test_skipped_regression_is_not_pass_evidence(self):
        from review_acceptance import RecordingResult
        import io
        class Sample(unittest.TestCase):
            @unittest.skip('not installed')
            def test_gate(self):pass
        result=unittest.TextTestRunner(stream=io.StringIO(),resultclass=RecordingResult).run(unittest.defaultTestLoader.loadTestsFromTestCase(Sample))
        self.assertEqual(result.passed_ids,set())
        self.assertEqual(result.outcomes[0]['outcome'],'SKIP')
    def test_subtest_failure_cannot_record_parent_pass(self):
        from review_acceptance import RecordingResult
        import io
        class Sample(unittest.TestCase):
            def test_case(self):
                with self.subTest(case=1):self.assertEqual(1,2)
        result=unittest.TextTestRunner(stream=io.StringIO(),resultclass=RecordingResult).run(unittest.defaultTestLoader.loadTestsFromTestCase(Sample))
        self.assertEqual(result.passed_ids,set())
        self.assertTrue(any(o['outcome']=='FAIL' for o in result.outcomes))
