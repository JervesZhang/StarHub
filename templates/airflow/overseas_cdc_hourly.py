"""Reusable hourly Airflow DAG factory. Deploy beside a checked config file.



Only S3 done sensors determine readiness; no cdc-manager readiness API/table.

Airflow 3 interface prototype for a planned managed Cloud deployment.

Cloud product, exact runtime and Provider BOM remain procurement/P0 gates.

Worker-local schema/dbt execution below is NOT the recommended remote Job path.

"""

from __future__ import annotations

from datetime import timedelta

import json

import os

from pathlib import Path

from airflow.sdk import DAG, BaseOperator

from airflow.exceptions import AirflowException

from airflow.timetables.interval import CronDataIntervalTimetable

from airflow.providers.standard.operators.python import PythonOperator

from airflow.providers.amazon.aws.hooks.s3 import S3Hook

from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor





def resolve_hour_and_config(config, **context):

    # Mirror the remote candidate's strict override allowlist, even in the local prototype.
    conf = context['dag_run'].conf
    conf = {} if conf is None else conf
    if not isinstance(conf, dict) or set(conf) - {'hour', 'schema_hour'}:
        raise AirflowException('only explicit hour/schema_hour backfill overrides allowed')
    explicit = conf.get('hour')

    start = context['data_interval_start'].in_timezone(config['timezone'])

    end = context['data_interval_end'].in_timezone(config['timezone'])

    # A scheduler interval is one elapsed hour; business directories are ten-digit local wall-clock hours.

    # DST-ambiguous zones are prohibited by the factory; use UTC or a fixed-offset source zone.

    if 'hour' not in conf and (start.minute or start.second or start.microsecond or (end - start).total_seconds() != 3600):

        raise AirflowException('non-hour logical interval; supply validated dag_run.conf.hour for backfill')

    h = explicit if 'hour' in conf else start.strftime('%Y%m%d%H')

    from overseas_cdc.contracts import hour

    hour(h)

    # Freeze config in XCom, never reread a mutable file between tasks in the same run.

    schema_hour = conf.get('schema_hour', h)

    hour(schema_hour)

    pinned_config = json.loads(json.dumps(config))

    pinned_config['schema_hour'] = schema_hour

    return {'hour': h, 'schema_hour': schema_hour, 'config': pinned_config}





class OverseasCdcStageOperator(BaseOperator):

    def __init__(self, *, stage, aws_conn_id='aws_default', **kwargs):

        super().__init__(**kwargs)

        self.stage = stage

        self.aws_conn_id = aws_conn_id



    def execute(self, context):

        from overseas_cdc.worker import validate_config, run

        pinned = context['ti'].xcom_pull(task_ids='resolve_hour_and_config')

        config = pinned['config']

        validate_config(config)

        hook = S3Hook(aws_conn_id=self.aws_conn_id)

        credentials = hook.get_credentials()

        # Supply the same identity to boto3 and the temporary dbt/inspection subprocess.

        names = ['AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY', 'AWS_SESSION_TOKEN', 'AWS_DEFAULT_REGION']

        previous = {name: os.environ.get(name) for name in names}

        values = [credentials.access_key, credentials.secret_key, credentials.token, config['s3_region']]

        try:

            for name, value in zip(names, values):

                if value:

                    os.environ[name] = value

                else:

                    os.environ.pop(name, None)

            baseline = context['ti'].xcom_pull(task_ids='validate_directories') if self.stage != 'validate' else None

            result = run(self.stage, config, pinned['hour'], expected=baseline)

            self.log.info('CDC_AUDIT %s', json.dumps(result, ensure_ascii=False))

            return result  # small audit only; SQL/credentials and file lists do not enter XCom

        finally:

            for name, value in previous.items():

                if value is None:

                    os.environ.pop(name, None)

                else:

                    os.environ[name] = value





class OverseasHourlyDagFactory:

    def __init__(self, config):

        self.config = config

        # Fail closed: changing a few flags does not turn the local Worker into a Cloud Job architecture.

        if config.get('deployment_environment') != 'local_prototype' or config.get('allow_local_worker_prototype') is not True:

            raise AirflowException('Cloud remote Job path is not implemented; this DAG is opt-in local_prototype only')

        if config.get('producer_freeze_confirmed') is not True:

            raise AirflowException('external done publisher freeze contract must be confirmed before enabling DAG')

        # Ten-digit hour key cannot distinguish a repeated DST hour.

        if config['timezone'] not in ('UTC', 'Asia/Shanghai', 'Asia/Singapore', 'Asia/Tokyo'):

            raise AirflowException('use UTC or an approved non-DST directory timezone')

        if not config.get('runtime_versions') or any(not v for v in config['runtime_versions'].values()):

            raise AirflowException('pin connector/adapter/provider versions after P0; example is not deployment-ready')

        if str(config['runtime_versions'].get('apache-airflow', '')).split('.')[0] != '3':

            raise AirflowException('approved runtime must be Airflow 3; managed core is supplied by the Cloud vendor')

        if not config['runtime_versions'].get('apache-airflow-providers-standard'):

            raise AirflowException('pin the Cloud-approved Standard provider version in P0')

        if config.get('databricks_sql_p0_confirmed') is not True:

            raise AirflowException('actual Databricks/dbt SQL must pass P0 before enabling DAG')

        if config.get('schema_hour_alignment_confirmed') is not True:

            raise AirflowException('schema ts_ms/business source.ts_ms hour association must be proven in P0')

        if not config.get('tables'):

            raise AirflowException('enabled source tables required')



    def build(self):

        import pendulum

        c = self.config

        kwargs = dict(retries=2, retry_delay=timedelta(minutes=5), pool=c['pool'])

        # Explicit intervals: the run at 14:00 consumes [13:00, 14:00), not a zero-length cron interval.

        timetable = CronDataIntervalTimetable('0 * * * *', timezone=c['timezone'])

        with DAG(dag_id=c['dag_id'], schedule=timetable, start_date=pendulum.parse(c['start_date']),

                 catchup=c.get('catchup', True), max_active_runs=1, default_args=kwargs,

                 tags=['cdc', 'overseas', 'hourly', 'no-stg']) as dag:

            resolved = PythonOperator(task_id='resolve_hour_and_config', python_callable=resolve_hour_and_config,

                                      op_kwargs={'config': c})

            hour_jinja = "{{ ti.xcom_pull(task_ids='resolve_hour_and_config')['hour'] }}"

            schema_hour_jinja = "{{ ti.xcom_pull(task_ids='resolve_hour_and_config')['schema_hour'] }}"

            sensor_args = dict(bucket_name=c['bucket'], aws_conn_id=c['aws_conn_id'], wildcard_match=False,

                               mode='reschedule', deferrable=False, poke_interval=60,

                               timeout=c.get('readiness_timeout_seconds', 14400), soft_fail=False)

            schema_done = S3KeySensor(task_id='wait_schema_done',

                                     bucket_key=c['schema_prefix'].rstrip('/') + '/hr=' + schema_hour_jinja + '/done.json', **sensor_args)

            data_sensors = []

            for entry in c['tables']:

                topic = f"cdc.{c['instance']}.{c['database']}.{entry['source_table']}"

                data_sensors.append(S3KeySensor(task_id='wait_data_done_' + entry['source_table'],

                                               bucket_key=c['business_prefix'].rstrip('/') + '/' + topic + '/hr=' + hour_jinja + '/done.json',

                                               **sensor_args))

            stages = {}

            for stage, task_id in [('validate', 'validate_directories'), ('schema_ingestion', 'schema_ingestion'),

                                   ('schema_evolve', 'schema_evolve_ods_binlog'), ('ods_load', 'dbt_load_ods_binlog'),

                                   ('dwd_evolve', 'schema_evolve_ods_warehouse'), ('dwd_load', 'dbt_load_ods_warehouse')]:

                stages[stage] = OverseasCdcStageOperator(task_id=task_id, stage=stage, aws_conn_id=c['aws_conn_id'])

            resolved >> schema_done >> stages['validate']

            for sensor in data_sensors:

                resolved >> sensor >> stages['validate']

            stages['validate'] >> stages['schema_ingestion'] >> stages['schema_evolve'] >> stages['ods_load']

            stages['ods_load'] >> stages['dwd_evolve'] >> stages['dwd_load']

        return dag





# Import-safe when not explicitly configured; secrets must be provided by your approved secret backend.

if os.environ.get('CDC_OVERSEAS_DAG_CONFIG'):

    config_path = Path(os.environ['CDC_OVERSEAS_DAG_CONFIG'])

    dag = OverseasHourlyDagFactory(json.loads(config_path.read_text(encoding='utf-8-sig'))).build()

