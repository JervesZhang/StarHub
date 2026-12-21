"""Decimal parsing regressions; no connector compatibility or physical SQL proof."""
from copy import deepcopy
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError,strict_json
from overseas_cdc.schema_evolve import Snapshot,mysql_type,desired_columns,publish
from overseas_cdc.schema_ingestion import valid_snapshot
import test_schema_input as input_fixtures
import test_overseas_cdc as db_fixtures

INVALID=['DECIMAL(-18,2)','NUMERIC(18,-2)','DECIMAL(18,2) garbage','NUMERIC(18,2,1)',
    'DECIMAL(18,2) (9,3)','DECIMAL(18,2.0)','DECIMAL()','NUMERIC(18,)','DECIMAL((18,2))']

class SchemaDecimalMappingTest(unittest.TestCase):
    def setUp(self):self.input=input_fixtures.SchemaInputTest();self.input.setUp()
    def column(self,expression='DECIMAL(18,2)',**attrs):return dict(name='value',typeName='DECIMAL',typeExpression=expression,**attrs)
    def row(self,expression='DECIMAL(18,2)',target='DECIMAL(18,2)',**attrs):
        row=self.input.row();row['columns_json'][1]=self.column(expression,**attrs)
        row['evolved_columns_json']=deepcopy(row['columns_json']);row['target_columns_json'][1].update(target_type=target,source_type='DECIMAL')
        return row
    def test_negative_precision_or_scale_is_not_stripped_to_positive(self):
        for expression in INVALID[:2]:
            with self.subTest(expression=expression),self.assertRaises(ContractError):mysql_type(self.column(expression),{})
    def test_malformed_explicit_expression_never_falls_back_to_metadata(self):
        for expression in INVALID[2:]:
            with self.subTest(expression=expression),self.assertRaises(ContractError):mysql_type(self.column(expression,length=18,scale=2),{})
    def test_precision_only_expression_uses_explicit_precision_and_zero_scale(self):
        for expression in ['DECIMAL(12)','NUMERIC ( 12 )']:
            with self.subTest(expression=expression):self.assertEqual(mysql_type(self.column(expression,length=10,scale=2),{}),'DECIMAL(12,0)')
    def test_exact_two_argument_expression_and_whitespace_preserved(self):
        for expression in ['DECIMAL(18,2)','numeric ( 18 , 2 )']:
            with self.subTest(expression=expression):self.assertEqual(mysql_type(self.column(expression,length=10,scale=0),{}),'DECIMAL(18,2)')
    def test_bare_type_uses_only_explicit_exact_metadata(self):
        for expression in ['DECIMAL','NUMERIC']:
            with self.subTest(expression=expression):self.assertEqual(mysql_type(self.column(expression,length=18,scale=2),{}),'DECIMAL(18,2)')
        for length,scale in [(18,'2'),('18',2),(True,0),(18,False),(18,None),(None,2)]:
            with self.subTest(length=length,scale=scale),self.assertRaises(ContractError):mysql_type(self.column('DECIMAL',length=length,scale=scale),{})
    def test_delta_precision_and_scale_bounds_still_fail_closed(self):
        for expression in ['DECIMAL(39,2)','DECIMAL(0,0)','DECIMAL(2,3)','DECIMAL(39)']:
            with self.subTest(expression=expression),self.assertRaises(ContractError):mysql_type(self.column(expression),{})
    def test_fixed_input_rejects_negative_and_malformed_mapping(self):
        for expression in INVALID:
            row=self.row(expression,length=18,scale=2)
            with self.subTest(expression=expression),self.assertRaises(ContractError):self.input.build(row)
    def test_serialized_fixed_input_revalidates_decimal_not_only_digest(self):
        for expression in INVALID:
            document=strict_json(self.input.build(self.row()))
            source=document['tables'][0]['snapshot']['source']
            source['columns_json'][1]=self.column(expression,length=18,scale=2)
            source['evolved_columns_json']=deepcopy(source['columns_json'])
            with self.subTest(expression=expression),self.assertRaises(ContractError):self.input.check(document)
    def test_transient_history_decimal_malformed_mapping_cannot_be_covered(self):
        row=self.input.row()
        for expression in INVALID:
            pending=dict(deepcopy(row),id=7,source_pos=20,ddl_type='ALTER',ddl_sql='ALTER TABLE t ADD transient DECIMAL(18,2)')
            pending['columns_json'].append(dict(self.column(expression,length=18,scale=2),name='transient'))
            self.assertTrue(valid_snapshot(pending))
            with self.subTest(expression=expression),self.assertRaises(ContractError):desired_columns(Snapshot(row,(pending,)),{})
    def test_publish_rejects_malformed_decimal_before_sql_or_commit(self):
        for expression in INVALID:
            row=self.row(expression,length=18,scale=2);db=db_fixtures.FakeMysql()
            with self.subTest(expression=expression),self.assertRaises(ContractError):publish(db,Snapshot(row,()),deepcopy(row['target_columns_json']))
            self.assertEqual(db.calls,[]);self.assertFalse(db.committed)
    def test_reviewed_override_and_raw_input_are_not_reinterpreted(self):
        row=self.row('DECIMAL(65,30)',target='STRING',length=65,scale=30)
        config=strict_json(self.input.config);config['tables'][0]['type_overrides']={'value':'STRING'}
        from overseas_cdc.remote_jobs import canonical
        self.input.config=canonical(config).encode()
        fixed=strict_json(self.input.build(row))['tables'][0]['snapshot']['source']
        self.assertEqual(fixed['columns_json'],row['columns_json'])
        self.assertEqual(desired_columns(Snapshot(row,()),{'value':'STRING'})[1]['target_type'],'STRING')
        # An override is explicit policy, not automatic source-type compatibility proof.
        self.assertEqual(mysql_type(self.column('DECIMAL(-18,2)'),{'value':'STRING'}),'STRING')

if __name__=='__main__':unittest.main()
