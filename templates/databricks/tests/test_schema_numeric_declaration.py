"""Numeric declaration regressions; real algorithm, synthetic metadata, not Cloud."""
from copy import deepcopy
from pathlib import Path
import sys
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError, strict_json
from overseas_cdc.schema_evolve import Snapshot, desired_columns, mysql_type, publish
from overseas_cdc.remote_jobs import canonical
import test_schema_input as input_fixtures
import test_overseas_cdc as db_fixtures


class SchemaNumericDeclarationTest(unittest.TestCase):
    def setUp(self):
        self.input = input_fixtures.SchemaInputTest()
        self.input.setUp()

    def column(self, expression, typename='FLOAT'):
        return dict(name='value', typeName=typename, typeExpression=expression)

    def row(self, expression, typename='FLOAT', target='FLOAT'):
        row = self.input.row()
        row['columns_json'][1] = self.column(expression, typename)
        row['evolved_columns_json'] = deepcopy(row['columns_json'])
        row['target_columns_json'][1].update(target_type=target, source_type=typename)
        return row

    def test_zerofill_numeric_never_implicitly_signed(self):
        for expression in ['INT(10) ZEROFILL', 'TINYINT(3) zerofill', 'BIGINT(20) ZEROFILL']:
            with self.subTest(expression=expression), self.assertRaises(ContractError):
                mysql_type(self.column(expression, expression.split('(')[0]), {})

    def test_float_precision_declaration_requires_reviewed_override(self):
        for expression in ['FLOAT(25)', 'FLOAT(24)', 'FLOAT(53)', 'FLOAT(23)', 'FLOAT(0)']:
            with self.subTest(expression=expression), self.assertRaises(ContractError):
                mysql_type(self.column(expression), {})

    def test_float_two_argument_declaration_requires_reviewed_override(self):
        for expression in ['FLOAT(7,4)', 'DOUBLE(16,5)']:
            with self.subTest(expression=expression), self.assertRaises(ContractError):
                mysql_type(self.column(expression, expression.split('(')[0]), {})

    def test_malformed_integer_declarations_are_not_truncated(self):
        for expression in ['INT(-11)', 'BIGINT(20', 'INT(11) garbage', 'INT(11,2)']:
            with self.subTest(expression=expression), self.assertRaises(ContractError):
                mysql_type(self.column(expression, expression.split('(')[0]), {})

    def test_malformed_float_declarations_are_not_truncated(self):
        for expression in ['FLOAT(-25)', 'FLOAT(25', 'DOUBLE(2,1)garbage']:
            with self.subTest(expression=expression), self.assertRaises(ContractError):
                mysql_type(self.column(expression, expression.split('(')[0]), {})

    def test_fixed_schema_input_rejects_precision_without_override(self):
        with self.assertRaises(ContractError):
            self.input.build(self.row('FLOAT(25)'))

    def test_publication_rejects_precision_before_sql_or_commit(self):
        row = self.row('FLOAT(25)')
        db = db_fixtures.FakeMysql()
        with self.assertRaises(ContractError):
            publish(db, Snapshot(row, ()), deepcopy(row['target_columns_json']))
        self.assertEqual(db.calls, [])
        self.assertFalse(db.committed)

    def test_transient_history_precision_cannot_be_marked_covered(self):
        row = self.input.row()
        history = deepcopy(row)
        history.update(id=7, source_pos=20, ddl_type='ALTER', ddl_sql='ALTER TABLE t ADD transient FLOAT(25)')
        history['columns_json'].append(dict(self.column('FLOAT(25)'), name='transient'))
        with self.assertRaises(ContractError):
            desired_columns(Snapshot(row, (history,)), {})

    def test_plain_numeric_and_integer_display_width_remain_supported(self):
        for expression, typename, expected in [('INT(11)', 'INT', 'INT'), ('INTEGER ( 11 )', 'INTEGER', 'INT'),
                ('tinyint(1)', 'TINYINT', 'TINYINT'), ('BIGINT(20)', 'BIGINT', 'BIGINT'),
                ('FLOAT', 'FLOAT', 'FLOAT'), ('DOUBLE', 'DOUBLE', 'DOUBLE'), ('BOOLEAN', 'BOOLEAN', 'BOOLEAN')]:
            with self.subTest(expression=expression):
                self.assertEqual(mysql_type(self.column(expression, typename), {}), expected)

    def test_explicit_unsigned_policy_still_blocks(self):
        for expression in ['BIGINT(20) UNSIGNED', 'INT UNSIGNED']:
            with self.subTest(expression=expression), self.assertRaises(ContractError):
                mysql_type(self.column(expression, expression.split('(')[0]), {})

    def test_reviewed_override_preserves_raw_float_declaration(self):
        row = self.row('FLOAT(25)', target='DOUBLE')
        config = strict_json(self.input.config)
        config['tables'][0]['type_overrides'] = {'value': 'DOUBLE'}
        self.input.config = canonical(config).encode()
        fixed = strict_json(self.input.build(row))['tables'][0]['snapshot']['source']
        self.assertEqual(fixed['columns_json'], row['columns_json'])
        self.assertEqual(desired_columns(Snapshot(row, ()), {'value': 'DOUBLE'})[1]['target_type'], 'DOUBLE')

    def test_reviewed_override_remains_explicit_policy_not_compatibility_proof(self):
        self.assertEqual(mysql_type(self.column('INT(10) ZEROFILL', 'INT'), {'value': 'BIGINT'}), 'BIGINT')
        self.assertEqual(mysql_type(self.column('FLOAT(25)'), {'value': 'DOUBLE'}), 'DOUBLE')
        with self.assertRaises(ContractError):
            mysql_type(self.column('FLOAT(25)'), {'value': 'DOUBLE; DROP TABLE x'})


if __name__ == '__main__':
    unittest.main()
