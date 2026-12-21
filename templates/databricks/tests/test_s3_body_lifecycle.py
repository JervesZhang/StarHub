"""S3 response lifecycle regression; synthetic bodies, no live identity proof."""
from pathlib import Path
import sys
import unittest
from types import SimpleNamespace
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.readiness import read_object_body,read_snapshot_object,DirectorySnapshot

class LifecycleBody:
    def __init__(self,read_error=None,close_error=None):
        self.read_error=read_error;self.close_error=close_error;self.closed=0
    def read(self,n):
        if self.read_error is not None:raise self.read_error
        return b''
    def close(self):
        self.closed+=1
        if self.close_error is not None:raise self.close_error

class S3BodyLifecycleTest(unittest.TestCase):
    def test_missing_read_but_closable_response_closed(self):
        body=LifecycleBody();body.read=None
        with self.assertRaises(ContractError):read_object_body({'Body':body},16)
        self.assertEqual(body.closed,1)
    def test_invalid_readable_body_close_interrupt_does_not_replace_contract_failure(self):
        body=LifecycleBody(close_error=KeyboardInterrupt());body.read=None
        with self.assertRaises(ContractError):read_object_body({'Body':body},16)
        self.assertEqual(body.closed,1)
    def test_primary_keyboard_interrupt_survives_cleanup_system_exit(self):
        primary=KeyboardInterrupt('primary');body=LifecycleBody(primary,SystemExit('cleanup'))
        with self.assertRaises(KeyboardInterrupt) as caught:read_object_body({'Body':body},16)
        self.assertIs(caught.exception,primary);self.assertEqual(body.closed,1)
    def test_primary_system_exit_survives_cleanup_keyboard_interrupt(self):
        primary=SystemExit('primary');body=LifecycleBody(primary,KeyboardInterrupt('cleanup'))
        with self.assertRaises(SystemExit) as caught:read_object_body({'Body':body},16)
        self.assertIs(caught.exception,primary);self.assertEqual(body.closed,1)
    def test_backend_error_remains_redacted_when_cleanup_interrupts(self):
        body=LifecycleBody(OSError('SECRET_BACKEND'),KeyboardInterrupt())
        with self.assertRaises(ContractError) as caught:read_object_body({'Body':body},16)
        self.assertNotIn('SECRET_BACKEND',str(caught.exception));self.assertEqual(body.closed,1)
    def test_invalid_length_primary_not_replaced_by_cleanup_interrupt(self):
        body=LifecycleBody(close_error=SystemExit())
        with self.assertRaises(ContractError):read_object_body({'Body':body,'ContentLength':True},16)
        self.assertEqual(body.closed,1)
    def test_successful_read_cleanup_interrupt_propagates_never_success(self):
        error=KeyboardInterrupt();body=LifecycleBody(close_error=error)
        with self.assertRaises(KeyboardInterrupt) as caught:read_object_body({'Body':body,'ContentLength':0},16)
        self.assertIs(caught.exception,error);self.assertEqual(body.closed,1)
    def test_successful_read_cleanup_exception_redacted(self):
        body=LifecycleBody(close_error=OSError('SECRET_CLOSE'))
        with self.assertRaises(ContractError) as caught:read_object_body({'Body':body,'ContentLength':0},16)
        self.assertNotIn('SECRET_CLOSE',str(caught.exception));self.assertEqual(body.closed,1)
    def test_schema_metadata_failure_not_replaced_by_cleanup_interrupt(self):
        body=LifecycleBody(close_error=KeyboardInterrupt())
        client=SimpleNamespace(get_object=lambda **kw:dict(Body=body,ETag='changed',ContentLength=2))
        fixed=DirectorySnapshot('b','schema/',{},('done',None,b'{}'),(('schema/a.json',2,'fixed'),))
        with self.assertRaises(ContractError) as caught:read_snapshot_object(client,fixed,'schema/a.json',16)
        self.assertIn('identity differs',str(caught.exception));self.assertEqual(body.closed,1)

if __name__=='__main__':unittest.main()
