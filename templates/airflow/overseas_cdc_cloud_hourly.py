"""Paused Airflow3 remote orchestration CANDIDATE, not Cloud-certified.

No module-level DAG registration/network/dependency discovery. Call the factory
from an independently approved immutable deployed bundle. cloud_runtime.services
is intentionally unwired; toggling a config flag cannot make this deployable.
Remote success is not DAG/business success: the final publication gate fails
closed until authenticated commit/artifact/quality evidence is implemented.
"""
from datetime import timedelta
from airflow.sdk import DAG, BaseOperator, BaseSensorOperator, PokeReturnValue
from airflow.exceptions import AirflowException
from airflow.timetables.interval import CronDataIntervalTimetable


def request_for(context,*,deployment_digest,timezone):
    from overseas_cdc.cloud_schedule import HourlyRequest
    dag_run=context['dag_run']
    # Only absent conf defaults; falsey non-objects must not silently select an hour.
    conf={} if dag_run.conf is None else dag_run.conf
    if not isinstance(conf,dict) or set(conf)-{'hour','schema_hour'}:
        raise AirflowException('only explicit hour/schema_hour backfill overrides allowed')
    start=context['data_interval_start'].in_timezone(timezone)
    end=context['data_interval_end'].in_timezone(timezone)
    if 'hour' not in conf and (start.minute or start.second or start.microsecond or (end-start).total_seconds()!=3600):
        raise AirflowException('non-hour data interval; explicit validated hour required')
    h=conf.get('hour',start.strftime('%Y%m%d%H'))
    return HourlyRequest(dag_id=dag_run.dag_id,dag_run_id=dag_run.run_id,hour=h,
        schema_hour=conf.get('schema_hour',h),timezone=timezone,deployment_digest=deployment_digest)


class OverseasCloudRemoteSensor(BaseSensorOperator):
    """One bounded controller call per poke; genuine reschedule, NOT deferrable."""
    def __init__(self,*,stage,deployment_digest,timezone,**kwargs):
        if stage not in ('prepare','remote'):raise AirflowException('explicit candidate stage required')
        if any(k in kwargs for k in ('mode','soft_fail','silent_fail','never_fail','deferrable')):
            raise AirflowException('candidate sensor safety mode cannot be overridden')
        from overseas_cdc.cloud_schedule import HourlyRequest
        HourlyRequest('validation','validation','2000010100','2000010100',timezone,deployment_digest)
        super().__init__(mode='reschedule',soft_fail=False,**kwargs)
        self.stage,self.deployment_digest,self.timezone=stage,deployment_digest,timezone

    def poke(self,context):
        from overseas_cdc.cloud_runtime import services
        request=request_for(context,deployment_digest=self.deployment_digest,timezone=self.timezone)
        # Runtime wiring is a missing integration, not a dynamic function in XCom.
        with services(self.deployment_digest) as controller:
            if self.stage=='prepare':
                from overseas_cdc.cloud_schedule import DirectoryPending
                try:plan=controller.prepare(request)
                except DirectoryPending:return False # exact pre-freeze 404 only; never skipped/success
                audit=dict(scope='FIXED_INPUT_CANDIDATE_NOT_PUBLISHED',slot_key=request.slot_key,binding_sha256=plan.binding.digest)
                return PokeReturnValue(True,audit)
            record=controller.poll(request)
            if record.status=='REMOTE_SUCCEEDED':
                return PokeReturnValue(True,dict(scope='REMOTE_SUCCEEDED_NOT_PUBLISHED',binding_sha256=record.binding.digest,run_id=record.run_id))
            return False

    # No on_kill cancellation: timeouts/clears retain remote run and durable leases.


class OverseasCloudPublishGate(BaseOperator):
    def __init__(self,*,deployment_digest,timezone,**kwargs):
        super().__init__(**kwargs)
        self.deployment_digest,self.timezone=deployment_digest,timezone

    def execute(self,context):
        from overseas_cdc.cloud_runtime import services
        request=request_for(context,deployment_digest=self.deployment_digest,timezone=self.timezone)
        with services(self.deployment_digest) as controller:
            return controller.publish(request) # currently ALWAYS fails closed, never releases


class OverseasCloudHourlyDagFactory:
    def __init__(self,*,dag_id,deployment_digest,timezone,start_date,pool):
        from overseas_cdc.cloud_schedule import HourlyRequest
        HourlyRequest(dag_id,'validation','2000010100','2000010100',timezone,deployment_digest)
        if not isinstance(pool,str) or not pool:raise AirflowException('approved regional pool required')
        if getattr(start_date,'tzinfo',None) is None:raise AirflowException('aware fixed start_date required')
        self.dag_id,self.deployment_digest,self.timezone,self.start_date,self.pool=dag_id,deployment_digest,timezone,start_date,pool

    def build(self):
        with DAG(dag_id=self.dag_id,schedule=CronDataIntervalTimetable('0 * * * *',timezone=self.timezone),
                 start_date=self.start_date,catchup=False,max_active_runs=1,is_paused_upon_creation=True,
                 default_args={'retries':2,'retry_delay':timedelta(minutes=5)},tags=['cdc','cloud-candidate-not-accepted']) as dag:
            args=dict(deployment_digest=self.deployment_digest,timezone=self.timezone,pool=self.pool,
                timeout=6*3600,poke_interval=120,execution_timeout=timedelta(minutes=10))
            prepare=OverseasCloudRemoteSensor(task_id='prepare_frozen_inputs',stage='prepare',**args)
            remote=OverseasCloudRemoteSensor(task_id='wait_remote_job',stage='remote',**args)
            publish=OverseasCloudPublishGate(task_id='verify_and_publish',deployment_digest=self.deployment_digest,
                timezone=self.timezone,pool=self.pool,execution_timeout=timedelta(minutes=10))
            prepare >> remote >> publish
        return dag
