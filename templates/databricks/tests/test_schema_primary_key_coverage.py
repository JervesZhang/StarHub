"""Actual schema union/publication with synthetic DB; not physical/Cloud proof."""
from copy import deepcopy
from pathlib import Path
import sys
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.schema_evolve import Snapshot, desired_columns, evolve, publish
from overseas_cdc.schema_ingestion import valid_snapshot
from test_overseas_cdc import COLUMNS, FakeMysql, source
from test_schema_capture import CaptureDb, event
import test_schema_input as input_fixtures


def no_keys():
    row = source(1)
    row.update(evolved_version=0, primary_keys=[], evolved_primary_keys=None,
               evolved_columns_json=None, target_columns_json=None)
    return row


def missing_history_key():
    row = event()
    row['columns_json'] = row['columns_json'][1:]
    return row


class SchemaPrimaryKeyCoverageTest(unittest.TestCase):
    def test_empty_primary_keys_union_rejected(self):
        with self.assertRaises(ContractError):
            desired_columns(Snapshot(no_keys(), ()), {})

    def test_empty_primary_keys_publish_rejected_before_transaction(self):
        db = FakeMysql(evolved=0)
        with self.assertRaises(ContractError):
            publish(db, Snapshot(no_keys(), ()), deepcopy(COLUMNS))
        self.assertEqual(db.calls, [])
        self.assertFalse(db.committed)

    def test_empty_primary_keys_evolve_rejected_before_remote_reconcile(self):
        db = CaptureDb(no_keys())
        db.rowcount = 1
        calls = []
        class Target:
            def reconcile(self, *args, **kwargs):
                calls.append((args, kwargs))
                return deepcopy(COLUMNS)
        with self.assertRaises(ContractError):
            evolve(db, Target(), ('a', 'b', 't'), 'c.s.ods', {})
        self.assertEqual(calls, [])
        self.assertFalse(any(sql.startswith('UPDATE') for sql, _ in db.commands))

    def test_pending_history_missing_declared_key_union_rejected(self):
        history = missing_history_key()
        self.assertFalse(valid_snapshot(history))
        with self.assertRaises(ContractError):
            desired_columns(Snapshot(source(), (history,)), {})

    def test_pending_history_missing_declared_key_publish_rejected_before_sql(self):
        history = missing_history_key()
        db = FakeMysql()
        db.history = {7: history}
        with self.assertRaises(ContractError):
            publish(db, Snapshot(source(), (history,)), deepcopy(COLUMNS))
        self.assertEqual(db.calls, [])
        self.assertFalse(db.committed)

    def test_composite_key_missing_only_one_member_in_history_rejected(self):
        row = source(1)
        row.update(evolved_version=0, evolved_primary_keys=None, evolved_columns_json=None,
                   target_columns_json=None, primary_keys=['id', 'value'])
        history = missing_history_key()
        history['primary_keys'] = ['id', 'value']
        with self.assertRaises(ContractError):
            desired_columns(Snapshot(row, (history,)), {})

    def test_current_missing_key_remains_rejected(self):
        row = source()
        row['columns_json'] = row['columns_json'][1:]
        with self.assertRaises(ContractError):
            desired_columns(Snapshot(row, ()), {})

    def test_valid_full_history_preserves_retained_order_and_explicit_publication(self):
        history = event()
        columns = desired_columns(Snapshot(source(), (history,)), {})
        self.assertEqual(columns, COLUMNS)
        db = FakeMysql()
        db.history = {7: history}
        publish(db, Snapshot(source(), (history,)), list(reversed(deepcopy(columns))))
        self.assertTrue(db.committed)
        params = next(p for sql, p in db.calls if sql.startswith('UPDATE cdc_schema_history'))
        self.assertEqual(params[2], 7)

    def test_valid_composite_key_and_reordered_history_columns_remain_supported(self):
        row = source(1)
        row.update(evolved_version=0, evolved_primary_keys=None, evolved_columns_json=None,
                   target_columns_json=None, primary_keys=['id', 'value'])
        history = event()
        history['primary_keys'] = ['id', 'value']
        history['columns_json'].reverse()
        self.assertEqual({c['column_name'] for c in desired_columns(Snapshot(row, (history,)), {})},
                         {'id', 'value'})

    def test_cloud_fixed_input_already_rejects_missing_history_key(self):
        fx = input_fixtures.SchemaInputTest()
        fx.setUp()
        with self.assertRaises(ContractError):
            fx.build(history=(missing_history_key(),))


if __name__ == '__main__':
    unittest.main()
