"""Synthetic Airflow/SQLite/S3/API contract tests, NOT real Cloud evidence."""
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import replace
from datetime import datetime,timezone
from hashlib import sha256
import importlib.util
from pathlib import Path
import sys
import types
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.cloud_schedule import (HourlyRequest,FrozenPlan,DirectorySpec,MySQLScheduleStore,RemoteHourlyController)
from overseas_cdc.remote_jobs import canonical
from test_mysql_run_store import SqlShapeConnection,SqlShapeCursor
from test_remote_jobs import FakeStore,FakeClient,binding
from test_remote_release import fixture
from overseas_cdc.schema_input import schema_input_bytes
from overseas_cdc.readiness import DirectorySnapshot
from overseas_cdc.schema_evolve import Snapshot
from test_overseas_cdc import source


class SlotCursor(SqlShapeCursor):
    def execute(self,sql,params=()):
        sql=sql.replace('ON DUPLICATE KEY UPDATE slot_key=slot_key','ON CONFLICT(slot_key) DO NOTHING')
        super().execute(sql,params)

class SlotConnection(SqlShapeConnection):
    def __init__(self):
        super().__init__()
        self.db.execute('CREATE TABLE cdc_cloud_schedule_slot(slot_key TEXT PRIMARY KEY,request_json TEXT,binding_digest TEXT,plan_json TEXT)')
    def cursor(self):return SlotCursor(self)


def request(**kwargs):
    return HourlyRequest(**dict(dict(dag_id='overseas_hourly',dag_run_id='scheduled/run-1',hour='2026121309',
        schema_hour='2026121309',timezone='UTC',deployment_digest='a'*64),**kwargs))


def input_config():
    return canonical(dict(instance='a',database='b',tables=[dict(source_table='t',
        ods_table='c.s.ods',dwd_table='c.s.cur',type_overrides={})])).encode('utf-8')


def input_receipts(req):
    rows=[]
    for kind,root in [('business','data/a'),('schema','schema/a')]:
        h=req.hour if kind=='business' else req.schema_hour
        marker=dict(hour=h,timezone=req.timezone,revision=1,file_count=0,total_bytes=0,
                    completed_at='2026-12-13T12:00:00+00:00')
        snapshot=DirectorySnapshot('b',root+'/hr='+h+'/',marker,('done-etag',None,canonical(marker).encode('utf-8')),())
        rows.append(dict(kind=kind,**snapshot.summary(),objects=snapshot.objects))
    return rows


def captured_inputs(req, config, readiness):
    row=deepcopy(source());row['evolved_table_comment']='previous'
    row['evolved_columns_json']=deepcopy(row['columns_json'])
    return schema_input_bytes(request=req,config_bytes=config,readiness_bytes=readiness,
        metastore_id=binding().metastore_id,target_tables=('c.s.cur','c.s.ods'),snapshots={'t':Snapshot(row,())})


class CloudScheduleTest(unittest.TestCase):
    def setUp(self):
        self.release,_,_,self.inputs,_=fixture()
        self.db=SlotConnection();self.slots=MySQLScheduleStore(self.db);self.runs=FakeStore();self.client=FakeClient(self.runs)
        self.req=request();self.receipts=input_receipts(self.req)
        self.captures=[]
        outer=self
        class Authority:
            def capture_and_publish(self,**kwargs):
                outer.captures.append(kwargs)
                return captured_inputs(kwargs['request'],kwargs['config_bytes'],kwargs['readiness_bytes'])
        self.authority=Authority()
        self.controller=RemoteHourlyController(deployment_digest='a'*64,release=self.release,config_bytes=input_config(),
            metastore_id=binding().metastore_id,target_tables=('c.s.cur','c.s.ods'),
            directories=[DirectorySpec('b','data/a','business'),DirectorySpec('b','schema/a','schema')],
            slots=self.slots,runs=self.runs,client=self.client,s3=object(),authority=self.authority)
        # Real inspect_directory has its own regression suite; this fixture ONLY
        # tests slot/remote orchestration, not S3 identity/completeness.
        self.patch=patch('overseas_cdc.cloud_schedule.DirectorySpec.receipt',side_effect=self.receipt)
        self.patch.start();self.addCleanup(self.patch.stop)
    def receipt(self,s3,req):
        # Each readiness() has exactly two calls.
        index=getattr(self,'index',0);self.index=index+1
        return deepcopy(self.receipts[index%2])
    def prepare(self):return self.controller.prepare(self.req)
    def test_invalid_physical_binding_cannot_call_input_authority(self):
        for name,value in [('metastore_id','invalid'),('target_tables',()),('target_tables',('C.S.T','c.s.t'))]:
            old=getattr(self.controller,name);setattr(self.controller,name,value)
            try:
                with self.subTest(name=name,value=value),self.assertRaises(ContractError):self.prepare()
            finally:setattr(self.controller,name,old)
        self.assertEqual(len(self.captures),0)
        self.assertIsNone(self.slots.load(self.req));self.assertEqual(self.client.submit_calls,0)

    def test_prepare_persists_before_any_remote_http(self):
        plan=self.prepare();self.assertEqual(self.client.submit_calls,0);self.assertFalse(self.runs.runs)
        self.assertEqual(self.slots.load(self.req),plan);self.assertEqual(len(self.captures),1)
    def test_repeat_prepare_never_recaptures_new_inputs(self):
        plan=self.prepare();self.receipts[0]['marker']['revision']=2
        self.assertEqual(self.prepare(),plan);self.assertEqual(len(self.captures),1)
    def test_repeat_prepare_rejects_runtime_drift_without_recapture(self):
        plan=self.prepare()
        for name,value in [('config_bytes',b'{"changed":true}'),('release',replace(self.release,job_id=43)),
                           ('target_tables',('c.s.other',)),('metastore_id','bbbbbbbb-bbbb-bbbb-bbbbbbbbbbbb')]:
            old=getattr(self.controller,name);setattr(self.controller,name,value)
            try:
                with self.subTest(name=name),self.assertRaises(ContractError):self.prepare()
            finally:setattr(self.controller,name,old)
        self.assertEqual(len(self.captures),1);self.assertEqual(self.client.submit_calls,0)
        self.assertEqual(self.slots.load(self.req),plan)
    def test_prepare_and_poll_reject_foreign_slot_request(self):
        plan=self.prepare()
        for change in [dict(dag_run_id='foreign/run'),dict(schema_hour='2026121310'),dict(timezone='Asia/Singapore')]:
            foreign=replace(plan,request=request(**change))
            with patch.object(self.slots,'load',return_value=foreign):
                for stage in [self.controller.prepare,self.controller.poll]:
                    with self.subTest(change=change,stage=stage.__name__),self.assertRaises(ContractError):stage(self.req)
        self.assertEqual(len(self.captures),1);self.assertEqual(self.client.submit_calls,0)
    def test_prepare_rejects_untyped_existing_slot(self):
        with patch.object(self.slots,'load',return_value=object()),self.assertRaises(ContractError):self.prepare()
        self.assertEqual(len(self.captures),0);self.assertEqual(self.client.submit_calls,0)
    def test_prepare_rejects_store_replacing_frozen_content(self):
        original=self.slots.freeze
        def changed(plan):
            original(plan)
            schema=b'{"changed":true}'
            return replace(plan,schema_bytes=schema,binding=replace(plan.binding,schema_snapshot_digest=sha256(schema).hexdigest()))
        with patch.object(self.slots,'freeze',side_effect=changed),self.assertRaises(ContractError):self.prepare()
        self.assertEqual(len(self.captures),1);self.assertEqual(self.client.submit_calls,0)

    def test_request_identity_ignores_changes_but_load_rejects_them(self):
        self.prepare()
        for change in [dict(hour='2026121310'),dict(schema_hour='2026121310'),dict(deployment_digest='b'*64),dict(timezone='Asia/Shanghai')]:
            with self.subTest(change=change):
                other=request(**change);self.assertEqual(other.slot_key,self.req.slot_key)
                with self.assertRaises(ContractError):self.slots.load(other)
        self.assertIsNone(self.slots.load(request(dag_run_id='new/run-2')))
    def test_changed_readiness_cannot_create_second_run_after_legacy_release(self):
        plan=self.prepare();self.client.life='TERMINATED';self.client.result='SUCCESS';self.controller.poll(self.req)
        self.runs.complete_and_release(plan.binding.digest,'f'*64) # synthetic old API, not real evidence
        self.receipts[0]['marker']['revision']=2
        with self.assertRaises(ContractError):self.controller.poll(self.req)
        self.assertEqual(self.client.submit_calls,1);self.assertEqual(len(self.client.runs),1)
        self.assertEqual(self.slots.load(self.req),plan)
    def test_ambiguous_submission_preserves_slot_and_token(self):
        plan=self.prepare();self.client.timeout_once=True
        with self.assertRaises(TimeoutError):self.controller.poll(self.req)
        self.assertTrue(self.runs.owners);self.assertEqual(self.slots.load(self.req),plan)
        self.controller.poll(self.req);self.assertEqual(len(self.client.runs),1)
    def test_restart_uses_persisted_slot_and_run(self):
        self.prepare();first=self.controller.poll(self.req)
        self.controller.slots=MySQLScheduleStore(self.db)
        self.assertEqual(self.controller.poll(self.req),first);self.assertEqual(self.client.submit_calls,1)
    def test_poll_never_prepares_implicitly(self):
        with self.assertRaises(ContractError):self.controller.poll(self.req)
        self.assertEqual(len(self.captures),0);self.assertEqual(self.client.submit_calls,0)
    def test_drift_before_first_submit_retains_original_slot(self):
        plan=self.prepare();self.receipts[0]['marker']['revision']=3
        with self.assertRaises(ContractError):self.controller.poll(self.req)
        self.assertEqual(self.client.submit_calls,0);self.assertEqual(self.slots.load(self.req),plan)
    def test_config_release_target_runtime_drift_fails_before_submit(self):
        plan=self.prepare()
        for name,value in [('config_bytes',b'{"changed":true}'),('release',replace(self.release,job_id=43)),('target_tables',('c.s.other',)),('metastore_id','bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb')]:
            old=getattr(self.controller,name);setattr(self.controller,name,value)
            try:
                with self.subTest(name=name),self.assertRaises(ContractError):self.controller.poll(self.req)
            finally:setattr(self.controller,name,old)
        self.assertEqual(self.client.submit_calls,0);self.assertEqual(self.slots.load(self.req),plan)
    def test_remote_success_is_not_publish_or_release(self):
        self.prepare();self.client.life='TERMINATED';self.client.result='SUCCESS'
        record=self.controller.poll(self.req);self.assertEqual(record.status,'REMOTE_SUCCEEDED')
        with self.assertRaises(ContractError):self.controller.publish(self.req)
        self.assertTrue(self.runs.owners)
    def test_legacy_verified_flag_does_not_pass_cloud_gate(self):
        plan=self.prepare();self.client.life='TERMINATED';self.client.result='SUCCESS';self.controller.poll(self.req)
        self.runs.complete_and_release(plan.binding.digest,'f'*64)
        with self.assertRaises(ContractError):self.controller.poll(self.req)
    def test_failure_and_timeout_never_cancel_or_release(self):
        self.prepare();self.client.life='TERMINATED';self.client.result='FAILED'
        with self.assertRaises(ContractError):self.controller.poll(self.req)
        self.assertTrue(self.runs.owners);self.assertEqual(self.client.submit_calls,1)
        with self.assertRaises(ContractError):self.controller.poll(self.req)
        self.assertEqual(self.client.submit_calls,1)
    def test_readiness_drift_during_capture_cannot_freeze_or_submit(self):
        def capture(**kwargs):
            self.receipts[0]['marker']['revision']=2
            return self.inputs[2]
        with patch.object(self.authority,'capture_and_publish',side_effect=capture):
            with self.assertRaises(ContractError):self.prepare()
        self.assertIsNone(self.slots.load(self.req));self.assertEqual(self.client.submit_calls,0)

    def test_authority_failure_cannot_leave_slot_or_submit(self):
        with patch.object(self.authority,'capture_and_publish',side_effect=ContractError('schema coverage missing')):
            with self.assertRaises(ContractError):self.prepare()
        self.assertIsNone(self.slots.load(self.req));self.assertEqual(self.client.submit_calls,0)
    def test_concurrent_changed_plan_never_overwrites_winner(self):
        plan=self.prepare();raw=b'{"different":true}'
        other=replace(plan,binding=replace(plan.binding,readiness_digest=sha256(raw).hexdigest()),readiness_bytes=raw)
        with self.assertRaises(ContractError):self.slots.freeze(other)
        self.assertEqual(self.slots.load(self.req),plan)
    def test_canonical_plan_roundtrip_and_corruption_fail_closed(self):
        plan=self.prepare();self.assertEqual(FrozenPlan.from_json(plan.to_json()),plan)
        with self.assertRaises(ContractError):FrozenPlan.from_json(' '+plan.to_json())
        self.db.db.execute('UPDATE cdc_cloud_schedule_slot SET binding_digest=?',('f'*64,))
        with self.assertRaises(ContractError):self.slots.load(self.req)
    def test_missing_done_waits_only_before_slot_and_never_masks_forbidden(self):
        from overseas_cdc.cloud_schedule import DirectoryPending
        class S3Error(Exception):
            def __init__(self,code,status):self.response={'Error':{'Code':code},'ResponseMetadata':{'HTTPStatusCode':status}}
        class S3:
            def head_object(self,**kwargs):raise S3Error('404',404)
        self.patch.stop() # exercise REAL candidate head/404 logic, not receipt fixture
        with self.assertRaises(DirectoryPending):DirectorySpec('b','x','business').receipt(S3(),self.req)
        class Forbidden:
            def head_object(self,**kwargs):raise S3Error('403',403)
        with self.assertRaises(S3Error):DirectorySpec('b','x','business').receipt(Forbidden(),self.req)
        self.patch.start()
        self.prepare()
        with patch('overseas_cdc.cloud_schedule.DirectorySpec.receipt',side_effect=DirectoryPending('done missing')):
            with self.assertRaises(ContractError):self.controller.poll(self.req)
        self.assertEqual(self.client.submit_calls,0)

    def test_missing_done_sensor_reschedules_not_skips_or_succeeds(self):
        from overseas_cdc.cloud_schedule import DirectoryPending
        module,_,_=airflow_module()
        sensor=module.OverseasCloudRemoteSensor(task_id='x',stage='prepare',deployment_digest='a'*64,timezone='UTC')
        class Controller:
            def prepare(self,req):raise DirectoryPending('done missing')
        @contextmanager
        def services(digest):yield Controller()
        with patch.object(module,'request_for',return_value=self.req),patch('overseas_cdc.cloud_runtime.services',services):
            self.assertIs(sensor.poke({}),False)

    def test_oversized_or_noncanonical_authority_bytes_cannot_freeze(self):
        for raw in [b' {"schema":true}',b'{"x":"'+b'x'*(1024*1024)+b'"}',b'[]']:
            with self.subTest(length=len(raw)),patch.object(self.authority,'capture_and_publish',return_value=raw):
                with self.assertRaises(ContractError):self.prepare()
        self.assertIsNone(self.slots.load(self.req));self.assertEqual(self.client.submit_calls,0)

    def test_request_and_directory_safety_contracts(self):
        for change in [dict(hour=None),dict(timezone='America/New_York'),dict(deployment_digest=True),dict(dag_run_id='x\n')]:
            with self.subTest(change=change),self.assertRaises((ContractError,TypeError)):request(**change)
        for root in ['../x','x/','/x','x//y','x/*','x/hr=2026121309','x/{hour}']:
            with self.subTest(root=root),self.assertRaises(ContractError):DirectorySpec('b',root,'business')


def airflow_module():
    nodes=[];edges=[]
    class Node:
        def __init__(self,**kwargs):self.kwargs=kwargs;self.task_id=kwargs.get('task_id');nodes.append(self)
        def __rshift__(self,other):edges.append((self.task_id,other.task_id));return other
    class Dag:
        def __init__(self,**kwargs):self.kwargs=kwargs
        def __enter__(self):return self
        def __exit__(self,*args):pass
    class Poke:
        def __init__(self,is_done,xcom_value=None):self.is_done,self.xcom_value=is_done,xcom_value
    class Timetable:
        def __init__(self,cron,*,timezone):self.cron,self.timezone=cron,timezone
    modules={n:types.ModuleType(n) for n in ('airflow','airflow.sdk','airflow.exceptions','airflow.timetables.interval')}
    sdk=modules['airflow.sdk'];sdk.DAG=Dag;sdk.BaseOperator=Node;sdk.BaseSensorOperator=Node;sdk.PokeReturnValue=Poke
    modules['airflow.exceptions'].AirflowException=RuntimeError
    modules['airflow.timetables.interval'].CronDataIntervalTimetable=Timetable
    path=Path(__file__).resolve().parents[2]/'airflow/overseas_cdc_cloud_hourly.py'
    with patch.dict(sys.modules,modules):
        spec=importlib.util.spec_from_file_location('cloud_hourly_test',path)
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    return module,nodes,edges


class CloudAirflowCandidateTest(unittest.TestCase):
    def setUp(self):self.module,self.nodes,self.edges=airflow_module()
    def test_factory_paused_hourly_serial_chain_no_import_registration(self):
        self.assertFalse(self.nodes)
        dag=self.module.OverseasCloudHourlyDagFactory(dag_id='cdc_cloud',deployment_digest='a'*64,timezone='UTC',
            start_date=datetime(2026,12,1,tzinfo=timezone.utc),pool='cdc_us').build()
        self.assertEqual(dag.kwargs['schedule'].cron,'0 * * * *');self.assertTrue(dag.kwargs['is_paused_upon_creation'])
        self.assertEqual(self.edges,[('prepare_frozen_inputs','wait_remote_job'),('wait_remote_job','verify_and_publish')])
        self.assertEqual(dag.kwargs['max_active_runs'],1);self.assertFalse(dag.kwargs['catchup'])
        for sensor in self.nodes[:2]:self.assertEqual(sensor.kwargs['mode'],'reschedule');self.assertFalse(sensor.kwargs['soft_fail'])
    def test_fail_open_and_fake_deferrable_overrides_rejected(self):
        for name,value in [('soft_fail',True),('silent_fail',True),('never_fail',True),('deferrable',True),('mode','poke')]:
            with self.subTest(name=name),self.assertRaises(RuntimeError):
                self.module.OverseasCloudRemoteSensor(task_id='x',stage='remote',deployment_digest='a'*64,timezone='UTC',**{name:value})
    def test_unwired_runtime_fails_closed_without_dependencies(self):
        from overseas_cdc.cloud_runtime import services
        with self.assertRaises(ContractError):
            with services('a'*64):pass
    def test_request_not_from_xcom_and_no_unknown_dag_conf(self):
        class Interval:
            minute=0;second=0;microsecond=0
            def in_timezone(self,zone):return self
            def strftime(self,fmt):return '2026121309'
            def __sub__(self,other):return types.SimpleNamespace(total_seconds=lambda:3600)
        context=dict(dag_run=types.SimpleNamespace(dag_id='cdc',run_id='run1',conf={}),data_interval_start=Interval(),data_interval_end=Interval())
        req=self.module.request_for(context,deployment_digest='a'*64,timezone='UTC')
        self.assertEqual(req.hour,'2026121309');self.assertEqual(req.dag_run_id,'run1')
        context['dag_run'].conf={'binding':'caller-controlled'}
        with self.assertRaises(RuntimeError):self.module.request_for(context,deployment_digest='a'*64,timezone='UTC')
    def test_sensor_does_not_read_xcom_or_publish_success(self):
        sensor=self.module.OverseasCloudRemoteSensor(task_id='x',stage='remote',deployment_digest='a'*64,timezone='UTC')
        b=binding()
        class Controller:
            def poll(self,req):return types.SimpleNamespace(binding=b,run_id=100,status='REMOTE_SUCCEEDED')
        @contextmanager
        def fake_services(digest):yield Controller()
        with patch.object(self.module,'request_for',return_value=request()),patch('overseas_cdc.cloud_runtime.services',fake_services):
            result=sensor.poke({})
        self.assertTrue(result.is_done);self.assertEqual(result.xcom_value['scope'],'REMOTE_SUCCEEDED_NOT_PUBLISHED')


if __name__=='__main__':unittest.main()
