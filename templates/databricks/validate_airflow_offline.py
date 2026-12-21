"""Actual pinned Airflow3 DAG/timetable/sensor API, not Cloud scheduler evidence."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
from hashlib import sha256
import importlib.metadata
import importlib.util
import json
import os
from pathlib import Path
import socket
import sys
from types import SimpleNamespace
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[2]
SCOPE='REAL_AIRFLOW3_LOCAL_DAG_TIMETABLE_SENSOR_ONLY_NOT_CLOUD_SCHEDULER'
SOURCE_NAMES=['templates/airflow/overseas_cdc_cloud_hourly.py',
    'templates/databricks/overseas_cdc/contracts.py','templates/databricks/overseas_cdc/cloud_schedule.py',
    'templates/databricks/overseas_cdc/cloud_runtime.py','templates/databricks/validate_airflow_offline.py',
    'templates/databricks/overseas_cdc/readiness.py',
    'templates/databricks/tests/test_s3_body_lifecycle.py']


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dependency-dir',type=Path,required=True)
    parser.add_argument('--output-dir',type=Path,required=True)
    args=parser.parse_args();dep=args.dependency_dir.resolve();out=args.output_dir.resolve()
    if not dep.is_relative_to(ROOT) or not out.is_relative_to(ROOT/'docs/review_evidence_20261214'):
        parser.error('isolated workspace dependencies/evidence required')
    out.mkdir(parents=True,exist_ok=True)
    os.environ['AIRFLOW_HOME']=str(ROOT/'.cdc-review-tests/round84_airflow_home')
    os.environ['AIRFLOW__CORE__LOAD_EXAMPLES']='False'
    os.environ['AIRFLOW__CORE__UNIT_TEST_MODE']='True'
    sys.path[:0]=[str(dep),str(ROOT/'templates/databricks'),str(ROOT/'templates/databricks/tests')]
    attempts=[];cases=[];fixtures={}
    def deny(*a,**kw):attempts.append('DENIED');raise RuntimeError('network forbidden')
    def save(name,raw):
        path=out/name;path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes(raw)
        fixtures[name]=sha256(raw).hexdigest()
    def run(name,fn):
        try:fn();cases.append(dict(id=name,status='PASS'))
        except Exception as error:cases.append(dict(id=name,status='FAIL',error_type=type(error).__name__,error=str(error)))
    with patch.object(socket.socket,'connect',deny),patch.object(socket.socket,'connect_ex',deny),patch('socket.create_connection',deny):
        import airflow
        import pendulum
        from airflow.sdk import BaseSensorOperator,PokeReturnValue
        from airflow.exceptions import AirflowException,AirflowRescheduleException,AirflowSensorTimeout
        from airflow.timetables.base import TimeRestriction
        from airflow.serialization.serialized_objects import SerializedDAG
        from overseas_cdc.contracts import ContractError
        from overseas_cdc.cloud_schedule import DirectoryPending
        versions={d.metadata['Name']:d.version for d in importlib.metadata.distributions(path=[str(dep)])}
        assert versions['apache-airflow']==versions['apache-airflow-core']=='3.1.3'
        assert versions['apache-airflow-task-sdk']=='1.1.3'
        assert Path(airflow.__file__).resolve().is_relative_to(dep)
        spec=importlib.util.spec_from_file_location('cdc_actual_airflow_review',ROOT/SOURCE_NAMES[0])
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        dags={};intervals={}
        def context(zone='UTC',conf=None):
            return dict(dag_run=SimpleNamespace(dag_id='offline_cdc',run_id='offline_manual_or_scheduled',conf=conf),
                data_interval_start=pendulum.datetime(2026,12,13,9,tz=zone),
                data_interval_end=pendulum.datetime(2026,12,13,10,tz=zone),
                ti=SimpleNamespace(get_first_reschedule_date=lambda context:None))
        for zone in ('UTC','Asia/Shanghai','Asia/Singapore','Asia/Tokyo'):
            def build(zone=zone):
                dag=module.OverseasCloudHourlyDagFactory(dag_id='offline_'+zone.replace('/','_'),
                    deployment_digest='a'*64,timezone=zone,start_date=pendulum.datetime(2026,12,1,tz=zone),pool='offline_pool').build()
                assert dag.max_active_runs==1 and not dag.catchup and dag.is_paused_upon_creation
                assert dag.timetable.serialize()==dict(expression='0 * * * *',timezone=zone)
                assert dag.task_ids==['prepare_frozen_inputs','wait_remote_job','verify_and_publish']
                assert [(t.task_id,sorted(t.downstream_task_ids)) for t in dag.tasks]==[
                    ('prepare_frozen_inputs',['wait_remote_job']),('wait_remote_job',['verify_and_publish']),('verify_and_publish',[])]
                for t in dag.tasks[:2]:assert isinstance(t,BaseSensorOperator) and t.reschedule and not t.soft_fail
                serialized=SerializedDAG.to_dict(dag)
                restored=SerializedDAG.from_dict(serialized)
                assert restored.task_ids==dag.task_ids and restored.timetable.serialize()==dag.timetable.serialize()
                save('dags/'+zone.replace('/','_')+'.json',(json.dumps(serialized,sort_keys=True,ensure_ascii=False)+'\n').encode())
                dags[zone]=dag
            run('actual_DAG_build_serialize_'+zone,build)
            def interval(zone=zone):
                dag=dags[zone]
                info=dag.timetable.next_dagrun_info(last_automated_data_interval=None,
                    restriction=TimeRestriction(earliest=pendulum.datetime(2026,12,13,9,tz=zone),
                        latest=pendulum.datetime(2026,12,13,13,tz=zone),catchup=True))
                assert (info.data_interval.end-info.data_interval.start).total_seconds()==3600
                assert info.run_after==info.data_interval.end
                ctx=context(zone);ctx.update(data_interval_start=info.data_interval.start,data_interval_end=info.data_interval.end)
                request=module.request_for(ctx,deployment_digest='a'*64,timezone=zone)
                assert request.hour==request.schema_hour=='2026121309' and request.timezone==zone
                intervals[zone]=info
            run('actual_CronDataInterval_hour_request_'+zone,interval)
        def manual():
            ctx=context(conf={'hour':'2026121208','schema_hour':'2026121207'})
            ctx['data_interval_end']=ctx['data_interval_start']
            request=module.request_for(ctx,deployment_digest='a'*64,timezone='UTC')
            assert (request.hour,request.schema_hour)==('2026121208','2026121207')
            assert ctx['dag_run'].conf=={'hour':'2026121208','schema_hour':'2026121207'}
        run('actual_Pendulum_manual_explicit_hours',manual)
        def invalid():
            with patch('overseas_cdc.cloud_runtime.services') as services:
                for conf in ([],False,{'hour':False},{'hour':'2026023009'},{'hour':'2026121309 '},{'unknown':'x'}):
                    try:sensor().poke(context(conf=conf))
                    except (ValueError,TypeError,AirflowException):pass
                    else:raise AssertionError('invalid manual conf accepted')
                services.assert_not_called()
        @contextmanager
        def service(controller):yield controller
        def sensor(stage='prepare',**kwargs):
            return module.OverseasCloudRemoteSensor(task_id='offline_sensor',stage=stage,
                deployment_digest='a'*64,timezone='UTC',poke_interval=120,timeout=21600,**kwargs)
        run('actual_request_rejects_invalid_manual_before_services',invalid)
        def pending():
            calls=[]
            def prepare(req):calls.append(req);raise DirectoryPending('missing done')
            ctl=SimpleNamespace(prepare=prepare)
            with patch('overseas_cdc.cloud_runtime.services',lambda digest:service(ctl)):
                try:sensor().execute(context())
                except AirflowRescheduleException:pass
                else:raise AssertionError('missing done did not reschedule')
            assert len(calls)==1
        run('actual_BaseSensor_execute_missing_done_reschedules_once',pending)
        def timeout():
            ctx=context();ctx['ti'].get_first_reschedule_date=lambda context:pendulum.datetime(2000,1,1,tz='UTC')
            def prepare(req):raise DirectoryPending('missing done')
            with patch('overseas_cdc.cloud_runtime.services',lambda digest:service(SimpleNamespace(prepare=prepare))):
                try:sensor().execute(ctx)
                except AirflowSensorTimeout:pass
                else:raise AssertionError('expired sensor not failed')
        run('actual_BaseSensor_execute_expired_done_wait_fails',timeout)
        def permission():
            def prepare(req):raise ContractError('synthetic permission failure')
            with patch('overseas_cdc.cloud_runtime.services',lambda digest:service(SimpleNamespace(prepare=prepare))):
                try:sensor().execute(context())
                except ContractError:pass
                else:raise AssertionError('permission failure swallowed')
        run('actual_BaseSensor_execute_backend_failure_not_pending',permission)
        def body_failure():
            from test_s3_body_lifecycle import LifecycleBody
            from overseas_cdc.readiness import read_object_body
            body=LifecycleBody(OSError('SECRET_BACKEND'),KeyboardInterrupt('cleanup'))
            def prepare(req):return read_object_body({'Body':body},16)
            with patch('overseas_cdc.cloud_runtime.services',lambda digest:service(SimpleNamespace(prepare=prepare))):
                try:sensor().execute(context())
                except ContractError as error:assert 'SECRET_BACKEND' not in str(error)
                else:raise AssertionError('S3 error became pending/success')
            assert body.closed==1
        run('actual_BaseSensor_S3_cleanup_interrupt_preserves_redacted_failure',body_failure)
        def body_interrupt():
            from test_s3_body_lifecycle import LifecycleBody
            from overseas_cdc.readiness import read_object_body
            primary=KeyboardInterrupt('primary');body=LifecycleBody(primary,SystemExit('cleanup'))
            def prepare(req):return read_object_body({'Body':body},16)
            with patch('overseas_cdc.cloud_runtime.services',lambda digest:service(SimpleNamespace(prepare=prepare))):
                try:sensor().execute(context())
                except KeyboardInterrupt as error:assert error is primary
                else:raise AssertionError('primary interruption became pending/success')
            assert body.closed==1
        run('actual_BaseSensor_S3_primary_interrupt_not_cleanup_or_pending',body_interrupt)
        def remote():
            ctl=SimpleNamespace(poll=lambda req:SimpleNamespace(status='REMOTE_SUCCEEDED',run_id=100,binding=SimpleNamespace(digest='b'*64)))
            with patch('overseas_cdc.cloud_runtime.services',lambda digest:service(ctl)):
                value=sensor(stage='remote').execute(context())
            assert value==dict(scope='REMOTE_SUCCEEDED_NOT_PUBLISHED',binding_sha256='b'*64,run_id=100)
        run('actual_BaseSensor_PokeReturnValue_remote_success_not_published',remote)
        def publish():
            def reject(req):raise ContractError('authenticated publish not implemented')
            with patch('overseas_cdc.cloud_runtime.services',lambda digest:service(SimpleNamespace(publish=reject))):
                task=module.OverseasCloudPublishGate(task_id='offline_publish',deployment_digest='a'*64,timezone='UTC')
                try:task.execute(context())
                except ContractError:pass
                else:raise AssertionError('publish boundary opened')
        run('actual_BaseOperator_publish_missing_integration_fails',publish)
        def unwired():
            try:sensor().execute(context())
            except ContractError:pass
            else:raise AssertionError('default Cloud runtime opened')
        run('actual_BaseSensor_default_runtime_UNWIRED_fails',unwired)
        for name in ('airflow/sdk/__init__.py','airflow/sdk/bases/sensor.py','airflow/sdk/definitions/dag.py',
                     'airflow/timetables/interval.py','airflow/serialization/serialized_objects.py'):
            save('installed_source/'+name,(dep/name).read_bytes())
        for wheel in sorted((ROOT/'docs/review_evidence_20261214/round84_airflow_wheels').glob('*.whl')):
            save('distribution_wheels/'+wheel.name,wheel.read_bytes())
        save('candidate_install_receipt.json',(json.dumps(dict(versions=versions,python=sys.version,
            platform=sys.platform,scope='ISOLATED_LOCAL_RESOLVER_NOT_OFFICIAL_CONSTRAINTS_OR_CLOUD_BOM'),sort_keys=True,indent=2)+'\n').encode())
    report=dict(executed_at=datetime.now(timezone.utc).isoformat(),status='PASS' if len(cases)==18 and all(c['status']=='PASS' for c in cases) and not attempts else 'FAIL',
        scope=SCOPE,versions=versions,network_attempts=len(attempts),cases=cases,fixture_sha256=fixtures,
        source_sha256={name:sha256((ROOT/name).read_bytes()).hexdigest() for name in SOURCE_NAMES},
        not_proven=['Windows unsupported for production Airflow; no Linux/Cloud scheduler process or DAG processor',
            'Resolver dependencies are not an official constraints or vendor-approved BOM',
            'No Airflow execution API/Secret Backend/Provider integration, real S3/Databricks/MySQL or G1-G10',
            'Controller/context inputs synthetic; real package APIs do not authenticate deployment or publication'])
    (out/'airflow_offline_result.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    print(json.dumps({k:v for k,v in report.items() if k not in ('source_sha256','versions')},ensure_ascii=False))
    return 0 if report['status']=='PASS' else 1

if __name__=='__main__':sys.exit(main())
