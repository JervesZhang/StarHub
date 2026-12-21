"""Captured C must still exist with fixed content; synthetic only, no MySQL locks."""
from copy import deepcopy
from pathlib import Path
import sys
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError, json_text
from overseas_cdc.schema_evolve import Snapshot, publish
from test_overseas_cdc import COLUMNS, FakeMysql, source
import test_schema_execution as execution


def event(event_id=7):
    return dict(source(), id=event_id, ddl_type='ALTER', ddl_sql='ALTER TABLE t ADD value VARCHAR(40)')


class HistoryDb(FakeMysql):
    def __init__(self, events):
        super().__init__(); self.events = {e['id']:deepcopy(e) for e in events}; self.read_error = None
    def fetchone(self):
        sql, params = self.calls[-1]
        if 'FROM cdc_schema_history' in sql:
            if self.read_error:raise self.read_error
            return deepcopy(self.events.get(params[0]))
        return super().fetchone()


class SchemaHistoryPublicationTest(unittest.TestCase):
    def refuse(self, actual):
        db = HistoryDb([] if actual is None else [actual])
        with self.assertRaises(ContractError):publish(db, Snapshot(source(), (event(),)), deepcopy(COLUMNS))
        self.assertTrue(db.rolled_back); self.assertFalse(db.committed)
        self.assertFalse(any(sql.startswith('UPDATE') for sql, _ in db.calls))

    def test_missing_captured_history_refused_before_any_update(self):self.refuse(None)
    def test_replaced_coordinate_refused_before_any_update(self):
        row = event(); row['source_pos'] = 29; self.refuse(row)
    def test_replaced_columns_refused_before_any_update(self):
        row = event(); row['columns_json'][1]['typeExpression'] = 'VARCHAR(90)'; self.refuse(row)
    def test_replaced_keys_refused_before_any_update(self):
        row = event(); row['primary_keys'] = ['value']; self.refuse(row)
    def test_replaced_comment_refused_before_any_update(self):
        row = event(); row['table_comment'] = 'changed'; self.refuse(row)
    def test_replaced_ddl_refused_before_any_update(self):
        for field, value in [('ddl_type','DROP'), ('ddl_sql','DROP TABLE t')]:
            row = event(); row[field] = value
            with self.subTest(field=field):self.refuse(row)
    def test_foreign_identity_refused_before_any_update(self):
        row = event(); row['table_name'] = 'foreign'; self.refuse(row)
    def test_wrong_typed_id_refused_before_any_update(self):
        db = HistoryDb([event()]); db.events[7]['id'] = '7'
        with self.assertRaises(ContractError):publish(db, Snapshot(source(), (event(),)), deepcopy(COLUMNS))
        self.assertFalse(any(sql.startswith('UPDATE') for sql, _ in db.calls))
    def test_encoded_arrays_and_already_applied_noop_supported(self):
        row = event(); row.update(schema_evolved=1, comment_synced=1)
        for field in ('primary_keys','columns_json'):row[field] = json_text(row[field])
        db = HistoryDb([row]); db.rowcount = 0; db.current['evolved_version'] = 11
        publish(db, Snapshot(source(), (event(),)), deepcopy(COLUMNS)); self.assertTrue(db.committed)
    def test_entire_fixed_set_locked_sorted_before_first_update(self):
        rows = (event(9),event(7)); db = HistoryDb(rows)
        publish(db, Snapshot(source(), rows), deepcopy(COLUMNS))
        first = next(i for i,(s,p) in enumerate(db.calls) if s.startswith('UPDATE'))
        locks = [(s,p) for s,p in db.calls[:first] if 'FROM cdc_schema_history' in s]
        self.assertEqual([p[0] for s,p in locks],[7,9]); self.assertTrue(all(s.endswith('FOR UPDATE') for s,p in locks))
        self.assertTrue(db.committed)
    def test_history_read_error_propagates_before_any_update(self):
        db = HistoryDb([event()]); db.read_error = RuntimeError('synthetic read outage')
        with self.assertRaisesRegex(RuntimeError,'read outage'):publish(db, Snapshot(source(), (event(),)), deepcopy(COLUMNS))
        self.assertTrue(db.rolled_back); self.assertFalse(db.committed)
        self.assertFalse(any(sql.startswith('UPDATE') for sql, _ in db.calls))
    def test_missing_later_history_blocks_complete_set_before_updates(self):
        db = HistoryDb([event(7)])
        with self.assertRaises(ContractError):publish(db, Snapshot(source(), (event(7),event(9))), deepcopy(COLUMNS))
        self.assertFalse(any(sql.startswith('UPDATE') for sql, _ in db.calls)); self.assertTrue(db.rolled_back)
    def test_fixed_subset_does_not_consume_new_history(self):
        db = HistoryDb([event(7),event(9)]); publish(db, Snapshot(source(), (event(7),)), deepcopy(COLUMNS))
        updates = [p[2] for sql,p in db.calls if sql.startswith('UPDATE cdc_schema_history')]
        self.assertEqual(updates,[7]); self.assertTrue(db.committed)
    def test_captured_event_identity_and_time_cannot_be_replaced(self):
        fixed = dict(event(),event_id='fixed',event_ts='2026-12-13 09:00:00.123')
        for field in ('event_id','event_ts'):
            row = deepcopy(fixed); row[field] = 'foreign'; db = HistoryDb([row])
            with self.subTest(field=field), self.assertRaises(ContractError):
                publish(db, Snapshot(source(), (fixed,)), deepcopy(COLUMNS))
            self.assertFalse(any(sql.startswith('UPDATE') for sql, _ in db.calls))
    def test_missing_captured_optional_identity_is_not_equal(self):
        fixed = dict(event(),event_id='fixed'); db = HistoryDb([event()])
        with self.assertRaises(ContractError):publish(db, Snapshot(source(), (fixed,)), deepcopy(COLUMNS))
        self.assertFalse(any(sql.startswith('UPDATE') for sql, _ in db.calls))
    def test_history_read_interruption_rolls_back_preserves_exception(self):
        db = HistoryDb([event()]); error = KeyboardInterrupt('synthetic interruption'); db.read_error = error
        with self.assertRaises(KeyboardInterrupt) as caught:publish(db, Snapshot(source(), (event(),)), deepcopy(COLUMNS))
        self.assertIs(caught.exception,error); self.assertTrue(db.rolled_back); self.assertFalse(db.committed)
    def test_stored_coordinate_implicit_numeric_conversion_rejected(self):
        for value in (30.,True,'30'):
            row = event(); row['source_pos'] = value
            with self.subTest(value=value):self.refuse(row)
    def test_candidate_history_removed_after_physical_verification_no_success(self):
        fx = execution.SchemaExecutionTest('test_pending_two_sources_four_managed_targets_fixed_publication')
        fx.setUp(); self.addCleanup(fx.doCleanups)
        def remove(fqn, count):
            if count == 4:fx.metadata.pending['t'].clear()
        fx.target.after_verify = remove
        with self.assertRaises(ContractError):fx.run_candidate()
        self.assertEqual(fx.metadata.updates, [])
        self.assertTrue(all(c['evolved_schema_version'] == 0 for c in fx.metadata.configs.values()))
        self.assertEqual(len(fx.target.writes),4); fx.assert_retained()


if __name__ == '__main__':unittest.main()
