"""Local Worker resource/TLS regression fixtures, NOT Cloud runtime approval."""
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
import sys
import types
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc import worker
from overseas_cdc.contracts import ContractError


class Resource:
    def __init__(self):self.closed=0;self.calls=[];self.fail=None
    @contextmanager
    def cursor(self):yield self
    def execute(self,*args):
        self.calls.append(args)
        if self.fail:raise self.fail
    def close(self):self.closed+=1


class WorkerTLSTest(unittest.TestCase):
    def setUp(self):
        self.ca=b'SYNTHETIC_CA';self.resource=Resource()
        self.env=dict(CDC_SCHEMA_MYSQL_HOST='ledger.invalid',CDC_SCHEMA_MYSQL_PORT='3306',CDC_SCHEMA_MYSQL_USER='user',
            CDC_SCHEMA_MYSQL_PASSWORD='SYNTHETIC_SECRET',CDC_SCHEMA_MYSQL_DATABASE='schema_candidate',
            CDC_SCHEMA_MYSQL_SSL_CA='approved-ca.pem',CDC_SCHEMA_MYSQL_SSL_CA_SHA256=sha256(self.ca).hexdigest())
        fake=types.ModuleType('pymysql');fake.connect=lambda **kwargs:self.resource;fake.cursors=types.SimpleNamespace(DictCursor=object)
        self.stack=[patch.dict('os.environ',self.env,clear=True),patch('pathlib.Path.read_bytes',return_value=self.ca),
                    patch.dict(sys.modules,{'pymysql':fake}),patch('overseas_cdc.worker.connect_mysql',return_value=self.resource,create=True)]
        for item in self.stack:item.start();self.addCleanup(item.stop)
        self.connect=self.stack[-1].target.connect_mysql
    def test_worker_uses_strict_shared_tls_adapter_and_approved_ca_digest(self):
        self.assertIs(worker.mysql_connection(),self.resource)
        self.connect.assert_called_once_with(host='ledger.invalid',port=3306,database='schema_candidate',user='user',
            password='SYNTHETIC_SECRET',ca_bytes=self.ca,ca_digest=sha256(self.ca).hexdigest())
        self.assertIn("SET SESSION time_zone='+00:00'",self.resource.calls[0][0])
    def test_worker_invalid_ca_or_missing_digest_never_connects(self):
        for change in ('changed_ca','missing_digest'):
            env=dict(self.env)
            if change=='missing_digest':env.pop('CDC_SCHEMA_MYSQL_SSL_CA_SHA256')
            else:env['CDC_SCHEMA_MYSQL_SSL_CA_SHA256']='f'*64
            with self.subTest(change=change),patch.dict('os.environ',env,clear=True):
                with self.assertRaises(ContractError):worker.mysql_connection()
        self.connect.assert_not_called()
    def test_worker_session_setup_failure_closes_and_redacts(self):
        self.resource.fail=RuntimeError('SYNTHETIC_SECRET')
        with self.assertRaises(ContractError) as caught:worker.mysql_connection()
        self.assertEqual(self.resource.closed,1)
        self.assertNotIn('SYNTHETIC_SECRET',str(caught.exception))


class WorkerS3ResourceTest(unittest.TestCase):
    def test_s3_is_closed_on_every_worker_exit(self):
        for stage,failure in [('validate',None),('validate',RuntimeError('directory failure')),
                              ('schema_ingestion',RuntimeError('mysql failure')),('validate',KeyboardInterrupt())]:
            s3=Resource();snapshot=types.SimpleNamespace(summary=lambda:{'synthetic':True})
            with self.subTest(stage=stage,failure=type(failure).__name__):
                with patch.object(worker,'s3_client',return_value=s3),patch.object(worker,'recheck_directory'), \
                     patch.object(worker,'directories',return_value=(snapshot,{}),side_effect=failure if stage=='validate' else None), \
                     patch.object(worker,'mysql_connection',side_effect=failure) as mysql:
                    if failure:
                        with self.assertRaises(type(failure)):worker.run(stage,{},'2026121309')
                    else:
                        self.assertEqual(worker.run(stage,{},'2026121309')['stage'],'validate')
                        mysql.assert_not_called()
                self.assertEqual(s3.closed,1)


if __name__=='__main__':unittest.main()
