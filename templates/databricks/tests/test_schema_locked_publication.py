"""Fixed publication rejects locked-row drift; synthetic content, no live fencing."""
from copy import deepcopy
from pathlib import Path
import sys
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError, json_text
from overseas_cdc.schema_evolve import Snapshot, publish
from test_overseas_cdc import COLUMNS, FakeMysql, source
import test_schema_execution as execution


def locked_row(version=12, evolved=11):
    row = deepcopy(source())
    row.update(version=version, evolved_version=evolved, evolved_table_comment=row['table_comment'],
               evolved_primary_keys=deepcopy(row['primary_keys']), evolved_columns_json=deepcopy(row['columns_json']))
    return row


class SchemaLockedPublicationTest(unittest.TestCase):
    def refuse(self, current):
        db = FakeMysql(); db.current = current
        with self.assertRaises(ContractError):
            publish(db, Snapshot(source(), (dict(source(), id=7),)), deepcopy(COLUMNS))
        self.assertFalse(db.committed); self.assertTrue(db.rolled_back)
        self.assertFalse(any(sql.startswith('UPDATE') for sql, _ in db.calls))

    def test_same_evolved_version_wrong_columns_rejected_before_updates(self):
        row = locked_row(); row['evolved_columns_json'][0]['typeName'] = 'DOUBLE'; self.refuse(row)

    def test_same_evolved_version_wrong_keys_rejected_before_updates(self):
        row = locked_row(); row['evolved_primary_keys'] = ['value']; self.refuse(row)

    def test_same_evolved_version_wrong_comment_rejected_before_updates(self):
        row = locked_row(); row['evolved_table_comment'] = 'foreign'; self.refuse(row)

    def test_same_current_version_wrong_source_rejected_before_updates(self):
        row = locked_row(version=11, evolved=10); row['table_comment'] = 'foreign'; self.refuse(row)

    def test_foreign_locked_identity_rejected_before_updates(self):
        row = locked_row(); row['table_name'] = 'foreign'; self.refuse(row)

    def test_valid_fixed_v_future_latest_with_different_source_is_supported(self):
        row = locked_row(); row['table_comment'] = 'future V+1'; row['columns_json'].append(dict(name='future', typeName='BIGINT'))
        db = FakeMysql(); db.current = row
        publish(db, Snapshot(source(), (dict(source(), id=7),)), deepcopy(COLUMNS))
        self.assertTrue(db.committed)
        self.assertTrue(any(sql.startswith('UPDATE cdc_schema_history') for sql, _ in db.calls))

    def test_missing_or_invalid_evolved_comment_refused(self):
        for value in [True, 1, [], {}]:
            row = locked_row(); row['evolved_table_comment'] = value
            with self.subTest(value=value):self.refuse(row)
        row = locked_row(); del row['evolved_table_comment']; self.refuse(row)

    def test_encoded_arrays_and_null_empty_comments_are_supported(self):
        fixed = source(); fixed['table_comment'] = None
        row = locked_row(version=11); row['table_comment'] = ''; row['evolved_table_comment'] = ''
        for field in ('primary_keys', 'columns_json', 'target_columns_json', 'evolved_primary_keys', 'evolved_columns_json'):
            row[field] = json_text(row[field])
        db = FakeMysql(); db.current = row; db.rowcount = 0
        publish(db, Snapshot(fixed, ()), deepcopy(COLUMNS)); self.assertTrue(db.committed)

    def test_candidate_locked_evolved_drift_blocks_schema_and_progress(self):
        fx = execution.SchemaExecutionTest('test_pending_two_sources_four_managed_targets_fixed_publication')
        fx.setUp(); self.addCleanup(fx.doCleanups)
        def drift(fqn, count):
            if count == 4:
                row = fx.metadata.sources['t']; row.update(evolved_version=2, evolved_table_comment='foreign',
                    evolved_primary_keys=['id'], evolved_columns_json=deepcopy(row['columns_json']))
        fx.target.after_verify = drift
        with self.assertRaises(ContractError):fx.run_candidate()
        self.assertEqual(fx.metadata.updates, [])
        self.assertTrue(all(c['evolved_schema_version'] == 0 for c in fx.metadata.configs.values()))
        self.assertEqual(len(fx.target.writes), 4); fx.assert_retained()


if __name__ == '__main__':unittest.main()
