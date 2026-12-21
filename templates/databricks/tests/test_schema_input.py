"""Fixed schema INPUT content tests; no ingestion/coverage/publication/auth."""
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError,strict_json
from overseas_cdc.schema_evolve import Snapshot
from overseas_cdc.schema_input import schema_input_bytes,validate_schema_input,configured_tables
from overseas_cdc.remote_jobs import canonical
import test_cloud_schedule as schedule
from test_overseas_cdc import source
from test_schema_capture import event

class SchemaInputTest(unittest.TestCase):
    def setUp(self):
        self.req=schedule.request();self.config=schedule.input_config();self.readiness=b'{"directories":[]}'
        self.targets=('c.s.cur','c.s.ods');self.metastore='aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa'
    def args(self):return dict(request=self.req,config_bytes=self.config,readiness_bytes=self.readiness,
        metastore_id=self.metastore,target_tables=self.targets)
    def row(self):
        row=deepcopy(source());row['evolved_table_comment']='previous'
        row['evolved_columns_json']=deepcopy(row['columns_json']);return row
    def build(self,row=None,history=()):
        return schema_input_bytes(**self.args(),snapshots={'t':Snapshot(row if row is not None else self.row(),tuple(history))})
    def value(self):return strict_json(self.build())
    def check(self,value):return validate_schema_input(canonical(value).encode('utf-8'),**self.args())
    def test_valid_fixed_capture_is_detached_and_not_coverage_approval(self):
        row=self.row();raw=self.build(row);row['columns_json'][0]['name']='changed'
        value=self.check(strict_json(raw));self.assertEqual(value['tables'][0]['snapshot']['source']['columns_json'][0]['name'],'id')
        self.assertNotIn('approved',value);self.assertNotIn('schema_covered',value)
    def test_transient_history_column_union_is_retained(self):
        pending=event();pending['columns_json'].append({'name':'transient','typeName':'BIGINT','typeExpression':'BIGINT'})
        value=strict_json(self.build(history=(pending,)))
        self.assertEqual(value['tables'][0]['snapshot']['history'][0]['columns_json'][-1]['name'],'transient')
    def test_equal_version_unverified_source_columns_or_comment_rejected(self):
        for field,value in [('evolved_columns_json',[]),('evolved_table_comment','different')]:
            row=self.row();row['evolved_version']=row['version'];row['evolved_columns_json']=deepcopy(row['columns_json'])
            row['evolved_table_comment']=row['table_comment'];row[field]=value
            with self.subTest(field=field),self.assertRaises(ContractError):self.build(row)
    def test_consumed_version_requires_complete_prior_verified_snapshot(self):
        for field,value in [('evolved_columns_json',[]),('evolved_columns_json',None),
                            ('target_columns_json',[]),('target_columns_json',None),
                            ('evolved_primary_keys',[]),('evolved_primary_keys',None)]:
            row=self.row();row[field]=value
            with self.subTest(field=field,value=value),self.assertRaises(ContractError):self.build(row)
    def test_consumed_snapshot_target_must_cover_retired_source_columns(self):
        row=self.row();row['evolved_columns_json'].append({'name':'retired','typeName':'BIGINT','typeExpression':'BIGINT'})
        with self.assertRaises(ContractError):self.build(row)
        row['target_columns_json'].append({'column_name':'retired','target_type':'BIGINT'})
        self.assertEqual(strict_json(self.build(row))['tables'][0]['snapshot']['source']['target_columns_json'][-1]['column_name'],'retired')
    def test_first_version_zero_consumed_has_explicit_empty_prior_snapshot(self):
        row=self.row();row['version']=1;row['evolved_version']=0
        row['evolved_primary_keys']=row['evolved_columns_json']=row['target_columns_json']=None
        row['evolved_table_comment']=None
        self.assertEqual(strict_json(self.build(row))['tables'][0]['snapshot']['source']['evolved_version'],0)
        row['target_columns_json']=[{'column_name':'id','target_type':'BIGINT'}]
        with self.assertRaises(ContractError):self.build(row)
    def test_pending_history_order_must_be_canonical_and_version_zero_has_no_prior_comment(self):
        first=event();second=event();first['id']=8;first['source_pos']=25
        second['id']=7;second['source_pos']=20
        value=strict_json(self.build(history=(second,first)))
        value['tables'][0]['snapshot']['history'].reverse()
        with self.assertRaises(ContractError):self.check(value)
        row=self.row();row['version']=1;row['evolved_version']=0
        row['evolved_primary_keys']=row['evolved_columns_json']=row['target_columns_json']=None
        row['evolved_table_comment']='prior verified comment'
        with self.assertRaises(ContractError):self.build(row)
    def test_foreign_request_and_content_digests_cannot_be_rehashed_into_valid_input(self):
        changes=[('hour','2026121310'),('schema_hour','2026121310'),('dag_id','foreign'),('dag_run_id','foreign'),
                 ('timezone','Asia/Shanghai'),('deployment_digest','b'*64)]
        for field,value in changes:
            document=self.value();document['request'][field]=value
            with self.subTest(field=field),self.assertRaises(ContractError):self.check(document)
        for field in ['config_sha256','readiness_sha256','metastore_id','target_tables']:
            document=self.value();document[field]=['c.s.other'] if field=='target_tables' else 'b'*64
            with self.subTest(field=field),self.assertRaises(ContractError):self.check(document)
    def test_missing_duplicate_foreign_and_target_changed_tables_fail(self):
        for kind in ['missing','duplicate','foreign','target']:
            value=self.value()
            if kind=='missing':value['tables']=[]
            elif kind=='duplicate':value['tables'].append(deepcopy(value['tables'][0]))
            elif kind=='foreign':value['tables'][0]['source_table']='foreign'
            else:value['tables'][0]['dwd_table']='c.s.other'
            with self.subTest(kind=kind),self.assertRaises(ContractError):self.check(value)
    def test_foreign_latest_and_history_source_fail(self):
        for field in ['instance_name','database_name','table_name']:
            row=self.row();row[field]='foreign'
            with self.subTest(field=field),self.assertRaises(ContractError):self.build(row)
            pending=event();pending[field]='foreign'
            with self.subTest(history=field),self.assertRaises(ContractError):self.build(history=(pending,))
    def test_future_history_and_duplicate_ids_are_not_silently_dropped(self):
        pending=event();pending['source_pos']=40
        with self.assertRaises(ContractError):self.build(history=(pending,))
        with self.assertRaises(ContractError):self.build(history=(event(),event()))
        for id in [True,1.,'7',0]:
            pending=event();pending['id']=id
            with self.subTest(id=id),self.assertRaises(ContractError):self.build(history=(pending,))
    def test_unsafe_pending_ddl_and_source_pk_changes_fail(self):
        pending=event();pending['ddl_sql']='DROP TABLE t'
        with self.assertRaises(ContractError):self.build(history=(pending,))
        pending=event();pending['primary_keys']=['value']
        with self.assertRaises(ContractError):self.build(history=(pending,))
    def test_source_version_bool_and_missing_pk_fail(self):
        for field,value in [('version',True),('evolved_version',True),('primary_keys',[])]:
            row=self.row();row[field]=value
            with self.subTest(field=field),self.assertRaises(ContractError):self.build(row)
    def test_verified_target_superset_and_reviewed_type_override_preserved(self):
        row=self.row();row['target_columns_json'].append({'column_name':'retained','target_type':'STRING'})
        self.assertEqual(strict_json(self.build(row))['tables'][0]['snapshot']['source']['target_columns_json'][-1]['column_name'],'retained')
        config=strict_json(self.config);config['tables'][0]['type_overrides']={'value':'BINARY'};self.config=canonical(config).encode()
        row=self.row();row['target_columns_json'][1]['target_type']='BINARY'
        self.assertEqual(strict_json(self.build(row))['tables'][0]['snapshot']['source']['target_columns_json'][1]['target_type'],'BINARY')
    def test_invalid_config_mapping_before_authority(self):
        for change in ['duplicate_source','duplicate_target','target_mismatch']:
            config=strict_json(self.config)
            if change=='duplicate_source':config['tables'].append(deepcopy(config['tables'][0]))
            elif change=='duplicate_target':config['tables'][0]['dwd_table']='c.s.ods'
            else:config['tables'][0]['dwd_table']='c.s.foreign'
            with self.subTest(change=change),self.assertRaises(ContractError):configured_tables(canonical(config).encode(),self.targets)
    def test_extra_self_approval_or_encoded_nested_array_is_rejected(self):
        value=self.value();value['approved']=True
        with self.assertRaises(ContractError):self.check(value)
        value=self.value();value['tables'][0]['snapshot']['source']['columns_json']=canonical(value['tables'][0]['snapshot']['source']['columns_json'])
        with self.assertRaises(ContractError):self.check(value)
    def test_noncanonical_duplicate_member_and_nonfinite_fail(self):
        for raw in [self.build()+b' ',b'{"format":"x","format":"y"}',b'{"n":1e999}']:
            with self.subTest(raw=raw[:80]),self.assertRaises(ContractError):validate_schema_input(raw,**self.args())
    def test_builder_canonicalizes_unordered_database_pending_history(self):
        first=event();second=event();first['id']=8;first['source_pos']=25
        second['id']=7;second['source_pos']=20
        self.assertEqual(self.build(history=(first,second)),self.build(history=(second,first)))
    def test_builder_requires_all_typed_snapshots(self):
        for snapshots in [{},{'t':object()},{'t':Snapshot(self.row(),()),'foreign':Snapshot(self.row(),())}]:
            with self.subTest(keys=list(snapshots)),self.assertRaises(ContractError):schema_input_bytes(**self.args(),snapshots=snapshots)

if __name__=='__main__':unittest.main()
