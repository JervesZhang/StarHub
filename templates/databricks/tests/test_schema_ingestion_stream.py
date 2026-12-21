"""Single-pass schema ingestion audit contract, synthetic SQL routing only.

No live MySQL, S3/Cloud authority, input completeness or Delta fencing evidence.
"""
from copy import deepcopy
import json
from pathlib import Path
import sys
import unittest
sys.path[:0] = [str(Path(__file__).resolve().parents[1]), str(Path(__file__).resolve().parent)]
from overseas_cdc.contracts import ContractError
from overseas_cdc.schema_ingestion import ingest_events, parse_records
from test_schema_ingestion_snapshot import IngestionDb
import test_overseas_cdc as fixtures


class OnePass:
    def __init__(self, events):
        self.events = events
        self.iterations = 0
    def __iter__(self):
        self.iterations += 1
        if self.iterations != 1:
            raise AssertionError('schema event stream traversed twice')
        yield from self.events


class SchemaIngestionStreamTest(unittest.TestCase):
    def event(self, unsafe=False):
        payload = deepcopy(fixtures.IngestionTest().event())
        if unsafe:
            payload['tableChanges'][0]['table']['columns'] = []
        return parse_records(json.dumps(payload).encode(), 'schema/hour/a.json', 'a', 'b')[0]

    def assert_audit(self, db, event, *, latest):
        self.assertEqual(db.commits, 1)
        self.assertEqual(db.rollbacks, 0)
        self.assertEqual(set(db.history), {event['event_id']})
        self.assertEqual(json.loads(db.history[event['event_id']]['columns_json']), event['columns_json'])
        self.assertEqual(db.latest is not None, latest)

    def test_unsafe_generator_commits_audit_but_never_returns_success(self):
        event = self.event(True); db = IngestionDb()
        with self.assertRaisesRegex(ContractError, 'unsafe/empty schema event'):
            ingest_events(db, (e for e in [event]))
        self.assert_audit(db, event, latest=False)

    def test_destructive_generator_commits_audit_but_never_returns_success(self):
        event = self.event(); event['ddl_type'] = 'DROP'; db = IngestionDb()
        with self.assertRaisesRegex(ContractError, 'unsafe/empty schema event'):
            ingest_events(db, iter([event]))
        self.assert_audit(db, event, latest=False)

    def mixed(self, unsafe_first):
        valid = self.event(); unsafe = self.event(True)
        unsafe['event_id'] = 'f' * 32
        ordered = [unsafe, valid] if unsafe_first else [valid, unsafe]
        db = IngestionDb()
        with self.assertRaisesRegex(ContractError, 'unsafe/empty schema event'):
            ingest_events(db, (e for e in ordered))
        self.assertEqual(db.commits, 2); self.assertEqual(db.rollbacks, 0)
        self.assertEqual(set(db.history), {valid['event_id'], unsafe['event_id']})
        self.assertIsNotNone(db.latest)
        self.assertEqual(json.loads(db.history[unsafe['event_id']]['columns_json']), [])

    def test_valid_then_unsafe_generator_keeps_both_audits_and_fails(self):
        self.mixed(False)

    def test_unsafe_then_valid_generator_keeps_both_audits_and_fails(self):
        self.mixed(True)

    def test_one_pass_unsafe_iterable_is_not_traversed_again(self):
        event = self.event(True); stream = OnePass([event]); db = IngestionDb()
        with self.assertRaisesRegex(ContractError, 'unsafe/empty schema event'):
            ingest_events(db, stream)
        self.assertEqual(stream.iterations, 1); self.assert_audit(db, event, latest=False)

    def test_one_pass_valid_iterable_is_not_traversed_again(self):
        event = self.event(); stream = OnePass([event]); db = IngestionDb()
        ingest_events(db, stream)
        self.assertEqual(stream.iterations, 1); self.assert_audit(db, event, latest=True)

    def test_empty_generator_does_not_acquire_lock_or_open_transaction(self):
        db = IngestionDb(); ingest_events(db, iter(()))
        self.assertEqual(db.sql, []); self.assertEqual(db.commits, 0)

    def test_postcommit_input_mutation_cannot_hide_unsafe_audit(self):
        event = self.event(True); original = deepcopy(event); db = IngestionDb()
        commit = db.commit
        def mutate():
            commit(); event['columns_json'] = deepcopy(self.event()['columns_json'])
        db.commit = mutate
        with self.assertRaisesRegex(ContractError, 'unsafe/empty schema event'):
            ingest_events(db, [event])
        self.assert_audit(db, original, latest=False)

    def test_postcommit_input_mutation_cannot_invent_unsafe_audit(self):
        event = self.event(); original = deepcopy(event); db = IngestionDb()
        commit = db.commit
        def mutate():
            commit(); event['columns_json'] = []
        db.commit = mutate
        ingest_events(db, [event])
        self.assert_audit(db, original, latest=True)

    def test_iterator_failure_preserves_original_error_and_committed_audit(self):
        event = self.event(True); db = IngestionDb()
        def stream():
            yield event
            raise RuntimeError('input stream failed')
        with self.assertRaisesRegex(RuntimeError, 'input stream failed'):
            ingest_events(db, stream())
        self.assert_audit(db, event, latest=False)

    def test_commit_failure_is_not_replaced_by_unsafe_summary(self):
        event = self.event(True); db = IngestionDb()
        def fail():
            raise RuntimeError('commit failed')
        db.commit = fail
        with self.assertRaisesRegex(RuntimeError, 'commit failed'):
            ingest_events(db, iter([event]))
        self.assertEqual(db.rollbacks, 1); self.assertEqual(db.history, {})
        self.assertIsNone(db.latest)


if __name__ == '__main__':
    unittest.main()
