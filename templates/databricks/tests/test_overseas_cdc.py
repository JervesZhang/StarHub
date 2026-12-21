"""Dependency-free contract tests; do not pretend to be cloud SQL integration tests."""

from __future__ import annotations

import io

import json

from pathlib import Path

import sys

import unittest

from unittest.mock import patch

import importlib.util

import types

from datetime import datetime, timedelta, timezone



sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from overseas_cdc.contracts import ContractError, compare_position, dtype, hour, ident, literal, table

from overseas_cdc.loading_sql import dwd_current_select, dwd_current_sql, empty_select, ods_hour_sql, parquet_select

from overseas_cdc.readiness import inspect_directory, recheck_directory

from overseas_cdc.schema_ingestion import parse_records, valid_snapshot

from overseas_cdc.schema_evolve import Snapshot, desired_columns, publish, DeltaTarget, SYSTEM_COLUMNS



COLUMNS = [{'column_name': 'id', 'target_type': 'BIGINT', 'source_type': 'BIGINT', 'column_comment': ''},

           {'column_name': 'value', 'target_type': 'STRING', 'source_type': 'VARCHAR', 'column_comment': ''}]

CONFIG = {'expected_source_name':'cdc.a','expected_database':'b','expected_table':'t','source_epoch': 1, 'source_binlog_prefix': 'mysql-bin.', 'homogeneous_event_schema_confirmed': True}



def struct(**fields):

    return {'type': 'struct', 'fields': [{'name': name, 'type': typ} for name, typ in fields.items()]}



def envelope(new=True):

    row = struct(id='long', **({'value': 'string'} if new else {}))

    return struct(before=row, after=row, op='string', source=struct(name='string',db='string',table='string',file='string', pos='long', row='integer', ts_ms='long'))



def source(version=11):

    return {'instance_name': 'a', 'database_name': 'b', 'table_name': 't', 'version': version,

            'evolved_version': 10, 'table_comment': 'fixed A', 'primary_keys': ['id'],

            'columns_json': [{'name': 'id', 'typeName': 'BIGINT', 'typeExpression': 'BIGINT'},

                             {'name': 'value', 'typeName': 'VARCHAR', 'typeExpression': 'VARCHAR(40)'}],

            'evolved_primary_keys': ['id'], 'evolved_columns_json': [],

            'target_columns_json': COLUMNS, 'source_file': 'mysql-bin.000010', 'source_pos': 30}



class S3:

    def __init__(self, files=None, marker=None):

        self.files = files if files is not None else [{'Key': 'root/hr=2026121309/a.parquet', 'Size': 4, 'ETag': 'a'}]

        self.marker = marker if marker is not None else {'hour': '2026121309', 'timezone': 'UTC', 'revision': 1,

            'file_count': 1, 'total_bytes': 4, 'completed_at': '2026-12-13T10:00:00Z'}

    def get_object(self, **kwargs):

        return {'Body': io.BytesIO(json.dumps(self.marker).encode()), 'ETag': str(self.marker['revision']), 'VersionId': 'v'}

    def get_paginator(self, name):return self

    def paginate(self, **kwargs):

        return [{'Contents': self.files + [{'Key': 'root/hr=2026121309/done.json', 'Size': 100, 'ETag': 'marker'}]}]



class ContractsTest(unittest.TestCase):

    def test_identifiers(self):

        self.assertEqual(table('c.s.t'), '`c`.`s`.`t`')

        for v in ['a;b', 'a`', '', 'a b']:

            with self.assertRaises(ContractError):ident(v)

        with self.assertRaises(ContractError):table('s.t')

        self.assertEqual(literal("a'b\\c"), "'a''b\\\\c'")

    def test_types(self):

        self.assertEqual(dtype('decimal(20, 4)'), 'DECIMAL(20,4)')

        for v in ['STRING; DROP TABLE x', 'DECIMAL(39,2)', 'DECIMAL(2,3)']:

            with self.assertRaises(ContractError):dtype(v)

    def test_hour_and_position(self):

        with self.assertRaises(ValueError):hour('2026023001')

        self.assertEqual(compare_position(('bin.9', 10), ('bin.10', 1)), -1)

        with self.assertRaises(ContractError):compare_position(('bin.9', 10), ('other.10', 1))

        with self.assertRaises(ContractError):compare_position((None, 10), ('bin.10', 1))



class ReadinessTest(unittest.TestCase):

    def test_done_is_excluded(self):

        snap = inspect_directory(S3(), 'bucket', 'root/hr=2026121309/', '2026121309', 'UTC', '.parquet')

        self.assertEqual(snap.keys, ['root/hr=2026121309/a.parquet'])

        self.assertEqual(len(snap.summary()['objects_sha256']), 64)

    def test_empty_hour(self):

        s3 = S3(files=[], marker={'hour': '2026121309', 'timezone': 'UTC', 'revision': 2, 'file_count': 0,

                                 'total_bytes': 0, 'completed_at': '2026-12-13T10:00:00Z'})

        self.assertEqual(inspect_directory(s3, 'bucket', 'root/hr=2026121309/', '2026121309', 'UTC', '.parquet').keys, [])

    def test_counts_and_timezone_fail(self):

        for field, value in [('total_bytes', 5), ('timezone', 'Asia/Shanghai'), ('revision', True), ('file_count', -1)]:

            s3 = S3();s3.marker[field] = value

            with self.assertRaises(ContractError):inspect_directory(s3, 'bucket', 'root/hr=2026121309/', '2026121309', 'UTC', '.parquet')

    def test_avro_manifest_rejected(self):

        for name in ['manifest.json', 'x.avro', 'sub/a.parquet']:

            with self.assertRaises(ContractError):

                inspect_directory(S3(files=[{'Key': 'root/hr=2026121309/' + name, 'Size': 4}]), 'bucket', 'root/hr=2026121309/', '2026121309', 'UTC', '.parquet')

    def test_change_fails(self):

        s3=S3();snap=inspect_directory(s3, 'bucket','root/hr=2026121309/','2026121309','UTC','.parquet')

        s3.marker['revision']=2

        with self.assertRaises(ContractError):recheck_directory(s3,snap,'.parquet')

    def test_permission_error_not_empty(self):

        s3=S3();s3.get_object=lambda **kwargs: (_ for _ in ()).throw(PermissionError())

        with self.assertRaises(PermissionError):inspect_directory(s3,'b','root/hr=2026121309/','2026121309','UTC','.parquet')

    def test_schema_same_directory(self):

        s3=S3(files=[{'Key':'root/hr=2026121309/cdc.a+0+1.json','Size':4,'ETag':'schema'}])

        snap=inspect_directory(s3,'b','root/hr=2026121309/','2026121309','UTC','.json')

        self.assertNotIn('root/hr=2026121309/done.json',snap.keys)



class LoadingTest(unittest.TestCase):

    def select(self, new=True, config=CONFIG):

        return parquet_select('s3://b/x.parquet', envelope(new), COLUMNS, '2026121309', 1, config)

    def test_mixed_schema(self):

        old,new=self.select(False),self.select(True)

        self.assertIn('CAST(NULL AS STRING)',old)

        self.assertIn('p.`after`.`value`',new)

        self.assertNotIn('coalesce(',new.lower())

        self.assertIn("CASE WHEN p.op='d'",new)

        self.assertIn("schema=>",old)

        self.assertIn("`before` STRUCT<",old)

        self.assertIn("^mysql",old)

    def test_no_glob_or_unverified_column(self):

        with self.assertRaises(ContractError):parquet_select('s3://b/*.parquet',envelope(),COLUMNS,'2026121309',1,CONFIG)

        with self.assertRaises(ContractError):parquet_select('s3://b/x.parquet',envelope(),COLUMNS[:1],'2026121309',1,CONFIG)

    def test_backward_presence_guard(self):

        with self.assertRaises(ContractError):self.select(config=dict(CONFIG,homogeneous_event_schema_confirmed=False))

    def test_logical_conversion_requires_config(self):

        physical=envelope();physical['fields'][1]['type']['fields'][1]['type']='long'

        with self.assertRaises(ContractError):parquet_select('s3://b/x.parquet',physical,COLUMNS,'2026121309',1,CONFIG)

    def test_empty_hour_overwrites(self):

        sql=ods_hour_sql('c.s.ods',[],COLUMNS,'2026121309')

        self.assertIn("REPLACE WHERE `__landing_hour`='2026121309'",sql)

        self.assertIn('WHERE false',sql)

        self.assertNotIn('DELETE',sql)

        self.assertNotIn('LOCATION',sql)

    def test_ods_keeps_events(self):

        sql=ods_hour_sql('c.s.ods',[self.select(False),self.select()],COLUMNS,'2026121309')

        self.assertIn('UNION ALL',sql)

        self.assertNotIn('row_number',sql)

    def test_cur_null_and_tombstone(self):

        sql=dwd_current_select('c.s.ods',COLUMNS,['id'])

        self.assertIn("named_struct('value',`value`)",sql)

        self.assertIn(')).value AS `value`',sql)

        self.assertIn('array_contains',sql)

        self.assertIn("(__cdc_op='d') AS __is_deleted",sql)

        self.assertIn('__generation',sql)

        self.assertIn('ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW',sql)

        self.assertNotIn('WHERE __is_deleted=false',sql)

    def test_cur_rebuild_requires_complete_history(self):

        with self.assertRaises(ContractError):dwd_current_sql('c.s.cur','SELECT 1',False)

        self.assertIn('REPLACE WHERE true',dwd_current_sql('c.s.cur','SELECT 1',True))

    def test_pk_required(self):

        with self.assertRaises(ContractError):dwd_current_select('c.s.ods',COLUMNS,[])



class IngestionTest(unittest.TestCase):

    def event(self):return {'source':{'name':'cdc.a','file':'bin.000001','pos':1},'ts_ms':1000,'databaseName':'b',

        'ddl':'CREATE TABLE t(id bigint)','tableChanges':[{'id':'"b"."t"','type':'CREATE','table':{'columns':[{'name':'id','typeName':'BIGINT'}],'primaryKeyColumnNames':['id']}}]}

    def test_json_lines_and_domestic_id(self):

        raw=json.dumps(self.event()).encode()

        events=parse_records(raw+b'\n'+raw,'key','a','b')

        self.assertEqual(len(events),2);self.assertEqual(events[0]['event_id'],events[1]['event_id'])

        self.assertEqual(len(events[0]['event_id']),32)

        self.assertTrue(valid_snapshot(events[0]))

    def test_empty_schema_is_not_baseline(self):

        e=self.event();e['tableChanges'][0]['table']['columns']=[]

        self.assertFalse(valid_snapshot(parse_records(json.dumps(e).encode(),'key','a','b')[0]))

    def test_wrong_instance_fails(self):

        with self.assertRaises(ContractError):parse_records(json.dumps(self.event()).encode(),'key','wrong','b')

    def test_rename_policy(self):

        e=parse_records(json.dumps(self.event()).encode(),'key','a','b')[0];e['ddl_sql']='ALTER TABLE t RENAME COLUMN a TO z'

        self.assertFalse(valid_snapshot(e))



class FakeMysql:

    def __init__(self, evolved=10, fail_history=False):self.current=dict(source(),version=12,evolved_version=evolved,evolved_table_comment='fixed A',evolved_columns_json=__import__('copy').deepcopy(source()['columns_json']));self.history={7:dict(source(),id=7)};self.calls=[];self.rowcount=1;self.committed=False;self.rolled_back=False;self.fail_history=fail_history

    def begin(self):pass

    def commit(self):self.committed=True

    def rollback(self):self.rolled_back=True

    def cursor(self):return self

    def __enter__(self):return self

    def __exit__(self,*args):pass

    def execute(self,sql,params=()):

        self.calls.append((sql,params))

        if self.fail_history and sql.startswith('UPDATE cdc_schema_history'):raise RuntimeError('publication fails')

    def fetchone(self):
        if self.calls and 'FROM cdc_schema_history' in self.calls[-1][0]:return self.history.get(self.calls[-1][1][0])
        return self.current



class EvolveTest(unittest.TestCase):

    def test_preserve_superset_order(self):

        s=source();s['columns_json']=s['columns_json'][:1]

        self.assertEqual([c['column_name'] for c in desired_columns(Snapshot(s,()),{})],['id','value'])

    def test_source_pk_change_blocked(self):

        s=source();s['primary_keys']=['value']

        with self.assertRaises(ContractError):desired_columns(Snapshot(s,()),{})

    def test_type_change_blocked(self):

        s=source();s['evolved_columns_json']=[{'name':'value','typeName':'INT','typeExpression':'INT'}]

        with self.assertRaises(ContractError):desired_columns(Snapshot(s,()),{})

    def test_temporal_override_required(self):

        s=source();s['columns_json']=[{'name':'created','typeName':'TIMESTAMP'}];s['target_columns_json']=None

        with self.assertRaises(ContractError):desired_columns(Snapshot(s,()),{})

    def test_fixed_v11_publication_with_current_v12(self):

        s=source();event=dict(s,id=7)

        db=FakeMysql();publish(db,Snapshot(s,(event,)),COLUMNS)

        sql,params=next(c for c in db.calls if c[0].startswith('UPDATE cdc_schema_latest'))

        self.assertEqual(params[:2],(11,'fixed A'))

        self.assertNotIn('evolved_version=version',sql)

        self.assertIn('evolved_version<%s AND version>=%s',sql)

        hs,hp=next(c for c in db.calls if c[0].startswith('UPDATE cdc_schema_history'))

        self.assertIn('WHERE id=%s AND',hs);self.assertEqual(hp[2],7);self.assertTrue(db.committed)

    def test_mysql_publication_rolls_back(self):

        db=FakeMysql(fail_history=True)

        with self.assertRaises(RuntimeError):publish(db,Snapshot(source(),(dict(source(),id=7),)),COLUMNS)

        self.assertTrue(db.rolled_back);self.assertFalse(db.committed)

    def test_newer_publication_cannot_regress(self):

        db=FakeMysql(evolved=12)

        with self.assertRaises(ContractError):publish(db,Snapshot(source(),()),COLUMNS)

    def test_managed_create_no_location(self):

        class Target(DeltaTarget):

            def __init__(self):self.sql=[];self.exists=False

            def execute(self,sql):

                self.sql.append(sql)

                if sql.startswith('CREATE'):self.exists=True

            def describe(self,fqn):

                if not self.exists:return None

                return ({'comment':''},[{'column_name':c['column_name'],'full_data_type':c['target_type'],'comment':''} for c in COLUMNS]+[{'column_name':n,'full_data_type':t,'comment':''} for n,t in SYSTEM_COLUMNS])

        target=Target();actual=target.reconcile('c.s.t',COLUMNS)

        self.assertEqual(actual,COLUMNS)

        self.assertIn('USING DELTA',target.sql[0]);self.assertNotIn('LOCATION',target.sql[0])



class StaticTest(unittest.TestCase):

    def test_all_python_compiles(self):

        roots=[Path(__file__).resolve().parents[1],Path(__file__).resolve().parents[2]/'airflow']

        for root in roots:

            for path in root.rglob('*.py'):compile(path.read_text(encoding='utf-8-sig'),str(path),'exec')

    def test_dbt_atomic_materialization(self):

        root=Path(__file__).resolve().parents[2]/'dbt/databricks_cdc'

        sql=(root/'macros/cdc_replace.sql').read_text()

        self.assertIn('INSERT INTO {{ target }} REPLACE WHERE {{ predicate }}',sql)

        self.assertNotIn('DELETE FROM',sql);self.assertNotIn('CREATE TABLE',sql)

        self.assertIn('if target is none',sql)





class AirflowTemplateTest(unittest.TestCase):

    def template(self):

        nodes = []

        edges = []

        class Node:

            def __init__(self, **kwargs):

                self.kwargs = kwargs

                self.task_id = kwargs['task_id']

                nodes.append(self)

            def __rshift__(self, other):

                edges.append((self.task_id, other.task_id))

                return other

        class Dag:

            def __init__(self, **kwargs):self.kwargs=kwargs

            def __enter__(self):return self

            def __exit__(self,*args):pass

        class Timetable:

            def __init__(self, cron, *, timezone):

                self.cron = cron

                self.timezone = timezone

        modules = {}

        for name in ['airflow','airflow.sdk','airflow.exceptions','airflow.timetables.interval','airflow.providers.standard.operators.python',

                     'airflow.providers.amazon.aws.hooks.s3','airflow.providers.amazon.aws.sensors.s3','pendulum']:

            modules[name] = types.ModuleType(name)

        modules['airflow.sdk'].DAG=Dag

        modules['airflow.exceptions'].AirflowException=RuntimeError

        modules['airflow.sdk'].BaseOperator=Node

        modules['airflow.timetables.interval'].CronDataIntervalTimetable=Timetable

        modules['airflow.providers.standard.operators.python'].PythonOperator=Node

        modules['airflow.providers.amazon.aws.hooks.s3'].S3Hook=Node

        modules['airflow.providers.amazon.aws.sensors.s3'].S3KeySensor=Node

        modules['pendulum'].parse=lambda value: datetime.fromisoformat(value.replace('Z','+00:00'))

        path=Path(__file__).resolve().parents[2]/'airflow/overseas_cdc_hourly.py'

        with patch.dict(sys.modules,modules),patch.dict('os.environ',{},clear=True):

            spec=importlib.util.spec_from_file_location('hourly_template_test',path)

            module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)

        module._test_modules=modules

        return module,nodes,edges

    def config(self):

        return dict(deployment_environment='local_prototype',allow_local_worker_prototype=True,producer_freeze_confirmed=True,schema_hour_alignment_confirmed=True,databricks_sql_p0_confirmed=True,timezone='UTC',

            runtime_versions={'apache-airflow':'3.4.1','apache-airflow-providers-standard':'P0_TEST_DOUBLE'},tables=[{'source_table':'orders'}],

            pool='serial',dag_id='test_cdc',start_date='2026-12-14T00:00:00Z',bucket='b',aws_conn_id='a',

            instance='i',database='db',business_prefix='root/data',schema_prefix='root/schema')

    def test_exact_sensors_and_linear_release(self):

        module,nodes,edges=self.template()

        with patch.dict(sys.modules,module._test_modules):dag=module.OverseasHourlyDagFactory(self.config()).build()

        self.assertEqual(dag.kwargs['schedule'].cron,'0 * * * *')

        self.assertEqual(dag.kwargs['schedule'].timezone,'UTC')

        self.assertTrue(dag.kwargs['catchup']);self.assertEqual(dag.kwargs['max_active_runs'],1)

        sensors=[n for n in nodes if n.task_id.startswith('wait_')]

        self.assertEqual(len(sensors),2)

        for sensor in sensors:

            self.assertFalse(sensor.kwargs['wildcard_match']);self.assertFalse(sensor.kwargs['soft_fail'])

            self.assertFalse(sensor.kwargs['deferrable']);self.assertEqual(sensor.kwargs['mode'],'reschedule')

            self.assertTrue(sensor.kwargs['bucket_key'].endswith('/done.json'))

        self.assertIn(('wait_schema_done','validate_directories'),edges)

        self.assertIn(('wait_data_done_orders','validate_directories'),edges)

        self.assertIn(('schema_evolve_ods_binlog','dbt_load_ods_binlog'),edges)

        self.assertIn(('dbt_load_ods_binlog','schema_evolve_ods_warehouse'),edges)

        self.assertIn(('schema_evolve_ods_warehouse','dbt_load_ods_warehouse'),edges)

    def test_block_unconfirmed_contract(self):

        module,_,_=self.template()

        for field in ['producer_freeze_confirmed','schema_hour_alignment_confirmed','databricks_sql_p0_confirmed']:

            config=self.config();config[field]=False

            with self.assertRaises(RuntimeError):module.OverseasHourlyDagFactory(config)

        config=self.config();config['timezone']='America/New_York'

        with self.assertRaises(RuntimeError):module.OverseasHourlyDagFactory(config)

    def test_airflow3_and_standard_provider_are_required(self):

        module,_,_=self.template()

        for version in ['2.10.5','4.0.0','']:

            config=self.config();config['runtime_versions']['apache-airflow']=version

            with self.assertRaises(RuntimeError):module.OverseasHourlyDagFactory(config)

        config=self.config();config['runtime_versions'].pop('apache-airflow-providers-standard')

        with self.assertRaises(RuntimeError):module.OverseasHourlyDagFactory(config)

    def test_scheduled_hour_and_retry_use_interval_not_wall_clock(self):

        module,_,_=self.template()

        class Date(datetime):

            def in_timezone(self,zone):return self

        start=Date(2026,12,14,13,tzinfo=timezone.utc)

        run=types.SimpleNamespace(conf={})

        for _ in range(2):

            result=module.resolve_hour_and_config(self.config(),dag_run=run,data_interval_start=start,data_interval_end=start+timedelta(hours=1))

            self.assertEqual(result['hour'],'2026121413')

        with self.assertRaises(RuntimeError):

            module.resolve_hour_and_config(self.config(),dag_run=run,data_interval_start=start,data_interval_end=start)

        with self.assertRaises(RuntimeError):

            module.resolve_hour_and_config(self.config(),dag_run=run,data_interval_start=start,data_interval_end=start+timedelta(hours=2))

    def test_catchup_disabled_preserves_explicit_interval_timetable(self):

        module,_,_=self.template()

        config=self.config();config['catchup']=False

        with patch.dict(sys.modules,module._test_modules):dag=module.OverseasHourlyDagFactory(config).build()

        self.assertFalse(dag.kwargs['catchup'])

        self.assertEqual(dag.kwargs['schedule'].cron,'0 * * * *')

        self.assertEqual(dag.kwargs['schedule'].timezone,'UTC')

    def test_explicit_backfill_hours_are_fixed(self):

        module,_,_=self.template()

        class Date(datetime):

            def in_timezone(self,zone):return self

        start=Date(2026,12,14,8,tzinfo=timezone.utc)

        run=types.SimpleNamespace(conf={'hour':'2026121309','schema_hour':'2026121310'})

        config=self.config()

        result=module.resolve_hour_and_config(config,dag_run=run,data_interval_start=start,data_interval_end=start+timedelta(hours=1))

        self.assertEqual(result['hour'],'2026121309');self.assertEqual(result['schema_hour'],'2026121310')

        self.assertNotIn('schema_hour',config);self.assertEqual(result['config']['schema_hour'],'2026121310')



if __name__=='__main__':unittest.main()

