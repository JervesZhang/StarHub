"""DB-API cleanup fixtures, NOT InnoDB/commit recovery acceptance."""
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import transaction,source_lock


class Connection:
    def __init__(self):self.calls=[];self.commit_error=None;self.rollback_error=None;self.close_error=None
    def begin(self):self.calls.append('begin')
    def commit(self):
        self.calls.append('commit')
        if self.commit_error:raise self.commit_error
    def rollback(self):
        self.calls.append('rollback')
        if self.rollback_error:raise self.rollback_error
    def close(self):
        self.calls.append('close')
        if self.close_error:raise self.close_error


class TransactionResourceTest(unittest.TestCase):
    def test_rollback_failure_preserves_task_interruption_and_closes(self):
        db=Connection();db.rollback_error=RuntimeError('SYNTHETIC_ROLLBACK_SECRET');interruption=KeyboardInterrupt('task interrupted')
        try:
            with transaction(db):raise interruption
        except BaseException as error:
            self.assertIs(error,interruption)
            self.assertNotIn('SYNTHETIC_ROLLBACK_SECRET',str(error))
        else:self.fail('interruption suppressed')
        self.assertEqual(db.calls,['begin','rollback','close'])
    def test_rollback_failure_preserves_primary_error_even_if_close_fails(self):
        for cleanup in (RuntimeError('SYNTHETIC_CLOSE_SECRET'),KeyboardInterrupt('close interrupted')):
            db=Connection();db.rollback_error=RuntimeError('SYNTHETIC_ROLLBACK_SECRET');db.close_error=cleanup;primary=ValueError('invalid binding')
            with self.subTest(cleanup=type(cleanup).__name__):
                try:
                    with transaction(db):raise primary
                except BaseException as error:
                    self.assertIs(error,primary)
                    self.assertNotIn('SECRET',str(error))
                else:self.fail('primary error suppressed')
                self.assertEqual(db.calls,['begin','rollback','close'])
    def test_commit_and_rollback_failure_preserve_uncertain_commit_and_close(self):
        db=Connection();primary=RuntimeError('commit outcome unknown');db.commit_error=primary;db.rollback_error=RuntimeError('SYNTHETIC_ROLLBACK_SECRET')
        with self.assertRaises(RuntimeError) as caught:
            with transaction(db):pass
        self.assertIs(caught.exception,primary)
        self.assertEqual(db.calls,['begin','commit','rollback','close'])
    def test_successful_rollback_preserves_same_primary_error(self):
        db=Connection();primary=ValueError('business failure')
        with self.assertRaises(ValueError) as caught:
            with transaction(db):raise primary
        self.assertIs(caught.exception,primary);self.assertEqual(db.calls,['begin','rollback'])
    def test_success_commits_without_close_or_rollback(self):
        db=Connection()
        with transaction(db):pass
        self.assertEqual(db.calls,['begin','commit'])


class LockConnection(Connection):
    def __init__(self):super().__init__();self.release_error=None;self.release_value=1;self.acquired_value=1;self.query=None;self.acquire_error=None
    def cursor(self):return self
    def __enter__(self):return self
    def __exit__(self,*args):pass
    def execute(self,query,args):
        self.query=query;self.calls.append('release' if 'RELEASE_LOCK' in query else 'acquire')
        if 'RELEASE_LOCK' in query and self.release_error:raise self.release_error
        if 'GET_LOCK' in query and self.acquire_error:raise self.acquire_error
    def fetchone(self):return {'released':self.release_value} if 'RELEASE_LOCK' in self.query else {'acquired':self.acquired_value}


class SourceLockResourceTest(unittest.TestCase):
    def test_acquisition_requires_exact_integer_one_and_never_yields(self):
        for value in (0,None,True,'1'):
            db=LockConnection();db.acquired_value=value;entered=[]
            with self.subTest(value=value):
                with self.assertRaises(Exception):
                    with source_lock(db,('instance','schema','table')):entered.append(True)
                self.assertFalse(entered);self.assertEqual(db.calls,['acquire','close'])
    def test_acquisition_error_redacted_and_interruption_preserved_after_close(self):
        for primary in (RuntimeError('SYNTHETIC_LOCK_SECRET'),KeyboardInterrupt('acquire interrupted')):
            db=LockConnection();db.acquire_error=primary
            try:
                with source_lock(db,('instance','schema','table')):self.fail('must not yield')
            except BaseException as error:
                if isinstance(primary,Exception):
                    self.assertNotIn('SYNTHETIC_LOCK_SECRET',str(error));self.assertTrue(error.__suppress_context__)
                else:self.assertIs(error,primary)
            else:self.fail('error suppressed')
            self.assertEqual(db.calls,['acquire','close'])

    def test_release_failure_preserves_body_interruption_and_closes(self):
        db=LockConnection();db.release_error=RuntimeError('SYNTHETIC_LOCK_SECRET');primary=KeyboardInterrupt('task interrupted')
        try:
            with source_lock(db,('instance','schema','table')):raise primary
        except BaseException as error:self.assertIs(error,primary)
        else:self.fail('primary interruption suppressed')
        self.assertEqual(db.calls,['acquire','release','close'])
    def test_release_failure_after_success_cannot_be_success_or_disclose(self):
        for value in (0,None,True,'1'):
            db=LockConnection();db.release_value=value
            with self.subTest(value=value),self.assertRaises(Exception):
                with source_lock(db,('instance','schema','table')):pass
            self.assertEqual(db.calls,['acquire','release','close'])
        db=LockConnection();db.release_error=RuntimeError('SYNTHETIC_LOCK_SECRET')
        with self.assertRaises(Exception) as caught:
            with source_lock(db,('instance','schema','table')):pass
        self.assertNotIn('SYNTHETIC_LOCK_SECRET',str(caught.exception));self.assertTrue(caught.exception.__suppress_context__)
        self.assertEqual(db.calls,['acquire','release','close'])
    def test_release_task_interruption_after_success_closes_and_propagates(self):
        db=LockConnection();primary=KeyboardInterrupt('release interrupted');db.release_error=primary
        try:
            with source_lock(db,('instance','schema','table')):pass
        except BaseException as error:self.assertIs(error,primary)
        else:self.fail('release interruption suppressed')
        self.assertEqual(db.calls,['acquire','release','close'])
    def test_release_success_does_not_close_or_mask_body_error(self):
        db=LockConnection();primary=ValueError('business failure')
        with self.assertRaises(ValueError) as caught:
            with source_lock(db,('instance','schema','table')):raise primary
        self.assertIs(caught.exception,primary);self.assertEqual(db.calls,['acquire','release'])
        db=LockConnection()
        with source_lock(db,('instance','schema','table')):pass
        self.assertEqual(db.calls,['acquire','release'])


if __name__=='__main__':unittest.main()
