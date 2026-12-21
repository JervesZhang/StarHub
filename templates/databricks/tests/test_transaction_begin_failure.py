"""Failed BEGIN must quarantine the session; DB-API/SQLite, not live MySQL."""
from pathlib import Path
import sys
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import transaction
from overseas_cdc.mysql_run_store import MySQLRunStore
from overseas_cdc.remote_jobs import RemoteCoordinator
import test_mysql_run_store as fixtures
from test_remote_jobs import binding, FakeClient


class FailedBeginConnection:
    def __init__(self, primary, close_error=None):
        self.primary = primary
        self.close_error = close_error
        self.calls = []
        self.closed = False
    def begin(self):
        self.calls.append('begin')
        raise self.primary
    def close(self):
        self.calls.append('close')
        self.closed = True
        if self.close_error is not None:
            raise self.close_error
    def rollback(self):
        self.calls.append('rollback')
    def commit(self):
        self.calls.append('commit')


class StartedThenLostConnection(fixtures.SqlShapeConnection):
    def __init__(self, primary):
        super().__init__()
        self.primary = primary
        self.events = []
        self.closed = False
        self.active_at_failure = False
    def begin(self):
        self.events.append('begin')
        super().begin()
        self.active_at_failure = self.db.in_transaction
        raise self.primary
    def close(self):
        self.events.append('close')
        self.closed = True
        self.db.close()
    def commit(self):
        self.events.append('commit')
        super().commit()
    def rollback(self):
        self.events.append('rollback')
        super().rollback()


class TransactionBeginFailureTest(unittest.TestCase):
    def check_failure(self, primary, cleanup=None):
        db = FailedBeginConnection(primary, cleanup)
        entered = []
        try:
            with transaction(db):
                entered.append(True)
        except BaseException as error:
            self.assertIs(error, primary)
        else:
            self.fail('BEGIN failure suppressed')
        self.assertFalse(entered)
        self.assertTrue(db.closed)
        self.assertEqual(db.calls, ['begin', 'close'])
        return db

    def test_begin_response_loss_closes_before_propagation(self):
        self.check_failure(RuntimeError('BEGIN response lost'))

    def test_begin_keyboard_interrupt_closes_and_preserves_original(self):
        self.check_failure(KeyboardInterrupt('interrupted BEGIN'))

    def test_begin_system_exit_closes_and_preserves_original(self):
        self.check_failure(SystemExit(7))

    def test_begin_generator_exit_closes_and_preserves_original(self):
        self.check_failure(GeneratorExit('cancelled BEGIN'))

    def test_close_exception_never_replaces_begin_exception(self):
        self.check_failure(ValueError('primary'), RuntimeError('SYNTHETIC_CLOSE_SECRET'))

    def test_close_interruption_never_replaces_begin_exception(self):
        self.check_failure(ValueError('primary'), KeyboardInterrupt('cleanup'))

    def test_close_exception_never_replaces_begin_interruption(self):
        self.check_failure(KeyboardInterrupt('primary'), RuntimeError('cleanup'))

    def test_failed_begin_never_issues_rollback_or_commit(self):
        db = self.check_failure(RuntimeError('outcome uncertain'))
        self.assertNotIn('rollback', db.calls)
        self.assertNotIn('commit', db.calls)

    def test_begin_started_then_response_lost_closes_active_session(self):
        primary = RuntimeError('response lost after transaction started')
        db = StartedThenLostConnection(primary)
        self.addCleanup(lambda: db.db.close())
        try:
            with transaction(db):
                self.fail('body must not execute')
        except BaseException as error:
            self.assertIs(error, primary)
        self.assertTrue(db.active_at_failure)
        self.assertTrue(db.closed)
        self.assertEqual(db.events, ['begin', 'close'])
        self.assertEqual(db.commands, [])

    def test_ledger_failed_begin_closes_without_any_lease_sql(self):
        primary = RuntimeError('ledger BEGIN response lost')
        db = StartedThenLostConnection(primary)
        self.addCleanup(lambda: db.db.close())
        with self.assertRaises(RuntimeError) as caught:
            MySQLRunStore(db).bind_and_lease(binding())
        self.assertIs(caught.exception, primary)
        self.assertTrue(db.closed)
        self.assertEqual(db.commands, [])
        self.assertEqual(db.events, ['begin', 'close'])

    def test_coordinator_failed_begin_never_submits_remote(self):
        primary = RuntimeError('coordinator BEGIN response lost')
        db = StartedThenLostConnection(primary)
        self.addCleanup(lambda: db.db.close())
        client = FakeClient(MySQLRunStore(db))
        coordinator = RemoteCoordinator(MySQLRunStore(db), client)
        with self.assertRaises(RuntimeError) as caught:
            coordinator.step(binding())
        self.assertIs(caught.exception, primary)
        self.assertTrue(db.closed)
        self.assertEqual(client.submit_calls, 0)
        self.assertEqual(db.commands, [])

    def test_successful_begin_keeps_existing_commit_lifecycle(self):
        from test_transaction_resources import Connection
        db = Connection()
        entered = []
        with transaction(db):
            entered.append(True)
        self.assertEqual(entered, [True])
        self.assertEqual(db.calls, ['begin', 'commit'])

    def test_body_failure_keeps_existing_rollback_lifecycle(self):
        from test_transaction_resources import Connection
        db = Connection()
        primary = ValueError('body failure')
        with self.assertRaises(ValueError) as caught:
            with transaction(db):
                raise primary
        self.assertIs(caught.exception, primary)
        self.assertEqual(db.calls, ['begin', 'rollback'])


if __name__ == '__main__':
    unittest.main()
