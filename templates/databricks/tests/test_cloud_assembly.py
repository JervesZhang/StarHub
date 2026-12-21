"""Synthetic runtime/secret/resource tests, not Cloud/MySQL/TLS acceptance."""
from contextlib import contextmanager
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
import ssl
import sys
import types
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.remote_jobs import canonical
from overseas_cdc.cloud_schedule import DirectorySpec,DirectoryPending
from overseas_cdc.cloud_assembly import RuntimeSpec,assemble,credentials,AirflowDependencies
from overseas_cdc.mysql_tls import tls_connection_class,close_quietly,tls_context
from test_remote_release import fixture
from test_remote_jobs import binding


def runtime_fixture():
    release,_,_,inputs,_=fixture()
    ca=b'SYNTHETIC_NOT_A_CA'
    spec=RuntimeSpec(dag_id='overseas_hourly',timezone='UTC',region=release.region,release_digest=release.digest,
        config_digest=sha256(inputs[0]).hexdigest(),metastore_id=binding().metastore_id,target_tables=('c.s.cur','c.s.ods'),
        directories=(DirectorySpec('b','data/a','business'),DirectorySpec('b','schema/a','schema')),
        databricks_host='https://workspace.invalid',databricks_conn_id='dbx_cdc',mysql_host='ledger.invalid',mysql_port=3306,
        ledger_database='cdc_execution',mysql_conn_id='mysql_execution',mysql_ca_digest=sha256(ca).hexdigest(),aws_conn_id='aws_cdc')
    return spec,canonical(release.__dict__).encode('utf-8'),inputs[0],ca


class Resource:
    def __init__(self):self.closed=0
    def close(self):self.closed+=1

class Dependencies:
    def __init__(self,spec):
        self.spec=spec;self.calls=[];self.db=Resource();self.s3_client=Resource();self.s3_client.meta=types.SimpleNamespace(region_name=spec.region)
        self.connections={spec.mysql_conn_id:types.SimpleNamespace(conn_type='mysql',host=spec.mysql_host,schema=spec.ledger_database,port=spec.mysql_port,login='user',password='SYNTHETIC_SECRET',extra_dejson={}),
            spec.databricks_conn_id:types.SimpleNamespace(conn_type='databricks',host=spec.databricks_host,schema=None,port=None,login='sp',password='SYNTHETIC_SECRET',extra_dejson={})}
    def connection(self,key):self.calls.append(('connection',key));return self.connections[key]
    def mysql(self,**kwargs):self.calls.append(('mysql',kwargs));return self.db
    def databricks(self,**kwargs):self.calls.append(('databricks',kwargs));return object()
    def s3(self,key,region):self.calls.append(('s3',key,region));return self.s3_client

class CloudAssemblyTest(unittest.TestCase):
    def setUp(self):
        self.spec,self.release,self.config,self.ca=runtime_fixture();self.deps=Dependencies(self.spec)
        self.authority=types.SimpleNamespace(capture_and_publish=lambda **kwargs:b'{"schema":true}')
    def services(self,**kwargs):
        args=dict(spec=self.spec,release_bytes=self.release,config_bytes=self.config,ca_bytes=self.ca,authority=self.authority,dependencies=self.deps)
        args.update(kwargs);return assemble(**args)
    def test_canonical_runtime_requires_external_expected_digest(self):
        raw=canonical(self.spec.document()).encode('utf-8')
        self.assertEqual(RuntimeSpec.from_bytes(raw,self.spec.digest),self.spec)
        for raw2,digest in [(raw,'f'*64),(b' '+raw,sha256(b' '+raw).hexdigest()),(raw.replace(b'"aws_cdc"',b'"aws_changed"'),self.spec.digest)]:
            with self.subTest(raw=raw2),self.assertRaises(ContractError):RuntimeSpec.from_bytes(raw2,digest)
    def test_runtime_rejects_unknown_or_secret_fields(self):
        doc=self.spec.document();doc['client_secret']='SYNTHETIC_SECRET';raw=canonical(doc).encode()
        with self.assertRaises(ContractError):RuntimeSpec.from_bytes(raw,sha256(raw).hexdigest())
    def test_runtime_endpoint_database_region_safety(self):
        for values in [dict(databricks_host='http://workspace.invalid'),dict(databricks_host='https://token@workspace.invalid'),dict(databricks_host='https://workspace.invalid/'),dict(mysql_host='https://ledger.invalid'),dict(mysql_port=True),dict(ledger_database='airflow'),dict(ledger_database='cdc_manager'),dict(region='other'),dict(aws_conn_id=self.spec.mysql_conn_id),dict(target_tables=('C.S.T','c.s.t'))]:
            with self.subTest(values=values),self.assertRaises((ContractError,ValueError)):replace(self.spec,**values)
    def test_assembled_controller_rejects_other_dag_or_timezone(self):
        from overseas_cdc.cloud_schedule import HourlyRequest
        with self.services() as controller:
            for values in [dict(dag_id='other_dag',timezone='UTC'),dict(dag_id=self.spec.dag_id,timezone='Asia/Shanghai')]:
                req=HourlyRequest(dag_run_id='run1',hour='2026121309',schema_hour='2026121309',deployment_digest=self.spec.digest,**values)
                with self.subTest(values=values),self.assertRaises(ContractError):controller._request(req)

    def test_assembly_pins_all_fields_and_closes_normal_poke(self):
        with self.services() as controller:
            self.assertEqual(controller.deployment_digest,self.spec.digest)
            self.assertEqual(controller.release.digest,self.spec.release_digest)
            self.assertEqual(self.deps.db.closed,0)
        self.assertEqual(self.deps.db.closed,1);self.assertEqual(self.deps.s3_client.closed,1)
        self.assertEqual([c[0] for c in self.deps.calls],['connection','connection','mysql','databricks','s3'])
    def test_no_authority_or_wrong_inputs_before_secret_lookup(self):
        for kwargs in [dict(authority=None),dict(config_bytes=b'{"wrong":true}'),dict(ca_bytes=b'changed'),dict(release_bytes=self.release+b' ')]:
            with self.subTest(kwargs=kwargs),self.assertRaises(ContractError):
                with self.services(**kwargs):pass
        self.assertFalse(self.deps.calls)
    def test_secret_endpoint_drift_blocks_all_network_connections(self):
        self.deps.connections[self.spec.databricks_conn_id].host='https://attacker.invalid'
        with self.assertRaises(ContractError):
            with self.services():pass
        self.assertEqual([c[0] for c in self.deps.calls],['connection','connection']);self.assertEqual(self.deps.db.closed,0)
    def test_mysql_connection_override_extras_rejected(self):
        for extra in [{'ssl_disabled':True},{'host':'attacker'},{'password':'SYNTHETIC_SECRET'},{'connect_kwargs':{}}]:
            self.deps.connections[self.spec.mysql_conn_id].extra_dejson=extra
            with self.subTest(extra=extra),self.assertRaises(ContractError):
                with self.services():pass
        self.assertFalse(any(c[0]=='mysql' for c in self.deps.calls))
    def test_secret_lookup_error_redacted(self):
        with patch.object(self.deps,'connection',side_effect=RuntimeError('SYNTHETIC_SECRET')):
            with self.assertRaises(ContractError) as caught:
                with self.services():pass
        self.assertNotIn('SYNTHETIC_SECRET',str(caught.exception));self.assertTrue(caught.exception.__suppress_context__)
    def test_databricks_discovery_failure_closes_mysql_and_redacts(self):
        with patch.object(self.deps,'databricks',side_effect=RuntimeError('SYNTHETIC_SECRET')):
            with self.assertRaises(ContractError) as caught:
                with self.services():pass
        self.assertEqual(self.deps.db.closed,1);self.assertNotIn('SYNTHETIC_SECRET',str(caught.exception))
    def test_s3_region_drift_closes_all_resources(self):
        self.deps.s3_client.meta.region_name='eu-west-1'
        with self.assertRaises(ContractError):
            with self.services():pass
        self.assertEqual(self.deps.db.closed,1);self.assertEqual(self.deps.s3_client.closed,1)
    def test_task_exception_redacted_and_connections_closed(self):
        with self.assertRaises(ContractError) as caught:
            with self.services():raise RuntimeError('SYNTHETIC_SECRET')
        self.assertNotIn('SYNTHETIC_SECRET',str(caught.exception));self.assertEqual(self.deps.db.closed,1);self.assertEqual(self.deps.s3_client.closed,1)
    def test_directory_pending_survives_context_for_reschedule(self):
        with self.assertRaises(DirectoryPending):
            with self.services():raise DirectoryPending('missing done')
        self.assertEqual(self.deps.db.closed,1);self.assertEqual(self.deps.s3_client.closed,1)
    def test_task_keyboard_interrupt_still_closes_without_mask(self):
        with self.assertRaises(KeyboardInterrupt):
            with self.services():raise KeyboardInterrupt()
        self.assertEqual(self.deps.db.closed,1);self.assertEqual(self.deps.s3_client.closed,1)
    def test_cleanup_error_cannot_leak_or_override_original(self):
        with patch.object(self.deps.db,'close',side_effect=RuntimeError('SYNTHETIC_SECRET')):
            with self.assertRaises(ContractError) as caught:
                with self.services():raise RuntimeError('original')
        self.assertNotIn('SYNTHETIC_SECRET',str(caught.exception));self.assertEqual(self.deps.s3_client.closed,1)
    def test_airflow_connection_get_only_at_runtime(self):
        calls=[];sdk=types.ModuleType('airflow.sdk')
        sdk.Connection=types.SimpleNamespace(get=lambda key:calls.append(key) or self.deps.connections[key])
        with patch.dict(sys.modules,{'airflow.sdk':sdk}):
            self.assertEqual(AirflowDependencies().connection(self.spec.mysql_conn_id),self.deps.connections[self.spec.mysql_conn_id])
        self.assertEqual(calls,[self.spec.mysql_conn_id])


class RequiredTLSTest(unittest.TestCase):
    def setUp(self):
        self.calls=[];outer=self
        class Base:
            def _request_authentication(self):outer.calls.append('auth');return 'called'
        self.cls=tls_connection_class(Base,2048)
        self.conn=self.cls();self.conn.ssl=True;self.conn.server_capabilities=2048
        self.conn.ctx=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT);self.conn.ctx.minimum_version=ssl.TLSVersion.TLSv1_2
    def test_no_ssl_capability_rejected_before_authentication(self):
        self.conn.server_capabilities=0
        with self.assertRaises(ContractError):self.conn._request_authentication()
        self.assertFalse(self.calls)
    def test_disabled_ssl_rejected_before_authentication(self):
        self.conn.ssl=False
        with self.assertRaises(ContractError):self.conn._request_authentication()
        self.assertFalse(self.calls)
    def test_bad_context_cannot_authenticate(self):
        self.conn.ctx.check_hostname=False
        with self.assertRaises(ContractError):self.conn._request_authentication()
        self.assertFalse(self.calls)
    def test_tls_candidate_calls_base_only_with_strict_context(self):
        self.assertEqual(self.conn._request_authentication(),'called');self.assertEqual(self.calls,['auth'])
    def test_mysql_connect_interrupt_closes_without_masking(self):
        from overseas_cdc.mysql_tls import connect_mysql
        client=types.ModuleType('pymysql.connections');constants=types.ModuleType('pymysql.constants');cursors=types.ModuleType('pymysql.cursors')
        class Fake:
            def __init__(self,**kwargs):pass
        connection=types.SimpleNamespace(connect=lambda:(_ for _ in ()).throw(KeyboardInterrupt()),close=lambda:None)
        client.Connection=Fake;constants.CLIENT=types.SimpleNamespace(SSL=2048);cursors.DictCursor=object()
        with patch.dict(sys.modules,{'pymysql.connections':client,'pymysql.constants':constants,'pymysql.cursors':cursors}),patch('importlib.metadata.version',return_value='1.1.2'),patch('overseas_cdc.mysql_tls.tls_connection_class',return_value=lambda **kwargs:connection),patch('overseas_cdc.mysql_tls.tls_context',return_value=object()),patch.object(connection,'close') as close:
            with self.assertRaises(KeyboardInterrupt):connect_mysql(host='offline.invalid',port=3306,database='cdc_execution',user='u',password='SYNTHETIC_SECRET',ca_bytes=b'ca',ca_digest='a'*64)
            self.assertEqual(close.call_count,1)

    def test_ca_content_mismatch_rejected(self):
        for raw,digest in [(b'bad','f'*64),(b'bad',sha256(b'bad').hexdigest())]:
            with self.subTest(raw=raw),self.assertRaises(ContractError):tls_context(raw,digest)


if __name__=='__main__':unittest.main()
