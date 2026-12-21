"""Shared Cloud/Worker MySQL bootstrap fixtures, not real server evidence."""
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
import sys
import types
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc import mysql_tls
from overseas_cdc.contracts import ContractError

class Socket:
    def cipher(self):return ('SYNTHETIC', 'TLSv1.3', 256)
    def version(self):return 'TLSv1.3'

class Connection:
    def __init__(self,**kwargs):
        self.kwargs=kwargs;self._sock=Socket();self.server_status=0
        self.mode=False;self.row={'time_zone':'+00:00','autocommit':0}
        self.calls=[];self.closed=0;self.failure=None
    def connect(self):pass
    def close(self):self.closed+=1
    def get_autocommit(self):return self.mode
    @contextmanager
    def cursor(self):yield self
    def execute(self,sql):
        self.calls.append(sql)
        if self.failure:raise self.failure
    def fetchone(self):return self.row

class MySQLSessionTest(unittest.TestCase):
    def setUp(self):
        self.connection=Connection();self.ca=b'SYNTHETIC_CA'
        mods={'pymysql':types.ModuleType('pymysql'),
              'pymysql.connections':types.SimpleNamespace(Connection=Connection),
              'pymysql.constants':types.SimpleNamespace(CLIENT=types.SimpleNamespace(SSL=2048)),
              'pymysql.cursors':types.SimpleNamespace(DictCursor=object)}
        for item in [patch.dict(sys.modules,mods),patch('importlib.metadata.version',return_value='1.1.2'),
                     patch.object(mysql_tls,'tls_context',return_value=object()),
                     patch.object(mysql_tls,'tls_connection_class',return_value=lambda **kw:self.make(kw)),
                     patch.object(mysql_tls.ssl,'SSLSocket',Socket)]:
            item.start();self.addCleanup(item.stop)
    def make(self,kwargs):self.connection.kwargs=kwargs;return self.connection
    def connect(self):
        return mysql_tls.connect_mysql(host='synthetic.invalid',port=3306,database='cdc_schema',user='u',
            password='SYNTHETIC_SECRET',ca_bytes=self.ca,ca_digest=sha256(self.ca).hexdigest())
    def reject(self):
        with self.assertRaises(ContractError) as caught:self.connect()
        self.assertEqual(self.connection.closed,1)
        self.assertNotIn('SYNTHETIC_SECRET',str(caught.exception))
        self.assertTrue(caught.exception.__suppress_context__)
    def test_shared_connection_sets_and_reads_back_utc_before_return(self):
        self.assertIs(self.connect(),self.connection)
        self.assertEqual(self.connection.calls,["SET SESSION time_zone='+00:00'",
            'SELECT @@session.time_zone AS time_zone, @@session.autocommit AS autocommit'])
        self.assertEqual(self.connection.closed,0)
        self.assertIs(self.connection.kwargs['autocommit'],False)
    def test_non_utc_readback_is_closed_and_rejected(self):
        for zone in ['SYSTEM','+08:00','UTC',None]:
            with self.subTest(zone=zone):
                self.connection=Connection();self.connection.row['time_zone']=zone;self.reject()
    def test_invalid_or_missing_session_row_is_closed(self):
        for row in [None,(),{}, {'time_zone':'+00:00'}, {'time_zone':'+00:00','autocommit':False},
                    {'time_zone':'+00:00','autocommit':'0'}, {'time_zone':'+00:00','autocommit':1}]:
            with self.subTest(row=row):self.connection=Connection();self.connection.row=row;self.reject()
    def test_set_failure_is_closed_and_redacted(self):
        self.connection.failure=RuntimeError('SYNTHETIC_SECRET');self.reject()
    def test_readback_failure_is_closed_and_redacted(self):
        self.connection.fetchone=lambda:(_ for _ in ()).throw(RuntimeError('SYNTHETIC_SECRET'));self.reject()
    def test_non_idle_or_invalid_ok_status_is_rejected_before_select(self):
        for status in [None,True,-1,65536,1,2,3]:
            with self.subTest(status=status):
                self.connection=Connection();self.connection.server_status=status;self.reject()
                self.assertEqual(len(self.connection.calls),1)
    def test_non_false_client_autocommit_is_rejected(self):
        for mode in [True,None,0]:
            with self.subTest(mode=mode):
                self.connection=Connection();self.connection.mode=mode;self.reject()
    def test_task_interruption_closes_and_keeps_original_exception(self):
        interruption=KeyboardInterrupt('task cancelled');self.connection.failure=interruption
        with self.assertRaises(KeyboardInterrupt) as caught:self.connect()
        self.assertIs(caught.exception,interruption);self.assertEqual(self.connection.closed,1)
    def test_session_bootstrap_does_not_reconnect_commit_or_begin(self):
        self.connection.connect=unittest.mock.Mock()
        for name in ['commit','rollback','begin','ping']:
            setattr(self.connection,name,unittest.mock.Mock(side_effect=AssertionError(name)))
        self.connect();self.connection.connect.assert_called_once_with()
        self.assertEqual(len(self.connection.calls),2)

if __name__=='__main__':unittest.main()
