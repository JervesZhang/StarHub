"""Shared schema column shape tests; synthetic content, no Cloud/Delta proof."""
from copy import deepcopy
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError,strict_json
from overseas_cdc.remote_jobs import canonical
from overseas_cdc.schema_evolve import Snapshot,converged_schema,desired_columns,publish
from overseas_cdc.schema_ingestion import valid_snapshot
import test_schema_input as input_fixtures
import test_overseas_cdc as db_fixtures

BAD_FIELDS=[('comment',False),('comment',0),('comment',{}),('optional',0),('optional','false'),
    ('length',True),('length','40'),('scale',False),('scale',0.0),('position',0),('position',True),
    ('typeName',7),('typeExpression',False)]

class SchemaColumnContentTest(unittest.TestCase):
    def setUp(self):
        self.input=input_fixtures.SchemaInputTest();self.input.setUp()
    def row(self):return self.input.row()
    def mutate(self,row,field,value,prior=False):
        row['evolved_columns_json' if prior else 'columns_json'][1][field]=deepcopy(value)
        return row
    def test_current_fixed_builder_rejects_ingestion_invalid_columns(self):
        for field,value in BAD_FIELDS:
            row=self.mutate(self.row(),field,value)
            with self.subTest(field=field,value=value),self.assertRaises(ContractError):self.input.build(row)
    def test_serialized_fixed_input_revalidates_current_columns(self):
        for field,value in BAD_FIELDS:
            document=self.input.value();self.mutate(document['tables'][0]['snapshot']['source'],field,value)
            with self.subTest(field=field,value=value),self.assertRaises(ContractError):self.input.check(document)
    def test_prior_removed_columns_rejected_without_type_override_reinterpretation(self):
        for field,value in BAD_FIELDS:
            row=self.row();row['evolved_columns_json'].append(dict(name='retired',typeName='BIGINT',typeExpression='BIGINT'))
            row['target_columns_json'].append(dict(column_name='retired',target_type='BIGINT'))
            row['evolved_columns_json'][-1][field]=deepcopy(value)
            with self.subTest(field=field,value=value),self.assertRaises(ContractError):self.input.build(row)
    def test_direct_evolution_union_rejects_bad_current_shape_even_with_override(self):
        for field,value in BAD_FIELDS:
            row=self.mutate(self.row(),field,value)
            with self.subTest(field=field,value=value),self.assertRaises(ContractError):desired_columns(Snapshot(row,()),{'value':'STRING'})
    def test_direct_evolution_rejects_retained_bad_prior_shape(self):
        for field,value in [('comment',False),('optional',1),('position',0),('length','40')]:
            row=self.mutate(self.row(),field,value,prior=True)
            with self.subTest(field=field,value=value),self.assertRaises(ContractError):desired_columns(Snapshot(row,()),{})
    def test_converged_loading_rejects_both_equal_bad_snapshots(self):
        for field,value in BAD_FIELDS:
            row=self.mutate(self.row(),field,value);row['evolved_version']=row['version']
            row['evolved_columns_json']=deepcopy(row['columns_json']);row['evolved_table_comment']=row['table_comment']
            with self.subTest(field=field,value=value),self.assertRaises(ContractError):converged_schema(row,('a','b','t'))
    def test_publication_rejects_bad_source_before_any_sql_or_commit(self):
        for field,value in BAD_FIELDS:
            row=self.mutate(self.row(),field,value);db=db_fixtures.FakeMysql()
            with self.subTest(field=field,value=value),self.assertRaises(ContractError):publish(db,Snapshot(row,()),deepcopy(db_fixtures.COLUMNS))
            self.assertEqual(db.calls,[]);self.assertFalse(db.committed)
    def test_ingestion_rejection_policy_already_matches_invalid_shape(self):
        for field,value in BAD_FIELDS:
            row=self.mutate(self.row(),field,value);row.update(ddl_type='ALTER',ddl_sql='ALTER TABLE t ADD value VARCHAR(40)')
            with self.subTest(field=field,value=value):self.assertFalse(valid_snapshot(row))
    def test_vendor_attributes_and_valid_nullable_fields_remain_exact(self):
        row=self.row();column=row['columns_json'][1]
        column.update(comment=None,optional=False,length=40,scale=None,position=2,vendor={'raw':False})
        row['evolved_columns_json']=deepcopy(row['columns_json'])
        raw=self.input.build(row);fixed=self.input.check(strict_json(raw))
        self.assertEqual(fixed['tables'][0]['snapshot']['source']['columns_json'],row['columns_json'])
        self.assertEqual(desired_columns(Snapshot(row,()),{})[1]['column_comment'],'')
        row['evolved_version']=row['version'];row['evolved_table_comment']=row['table_comment']
        self.assertEqual(converged_schema(row,('a','b','t'))['columns_json'],row['columns_json'])

if __name__=='__main__':unittest.main()
