"""Preferred Job dbt Task RELEASE CONTENT candidate; not a deployable pipeline.

One scoped blocking build task targets the SQL Warehouse; the command runtime is
separate approved compute. It binds immutable input DIGESTS, not their contents.
Current dbt models still need authenticated SQL/vars hydration and per-write guard;
that bridge, multi-stage evolve/ODS/warehouse workflow, artifacts and publication
are NOT implemented here. Cloud assembly/controller deliberately do not accept
this release. Do not substitute this scope for the required complete CDC chain.
"""
from dataclasses import dataclass
from hashlib import sha256
from pathlib import PurePosixPath
import re
from .contracts import ContractError, ident, strict_json
from .remote_jobs import JobBinding, RunRecord, canonical, inspect_outcome
from .remote_release import RemoteRelease

PARAMETERS=('cdc_binding_sha256','cdc_region','cdc_hour','cdc_release_sha256','cdc_config_sha256',
            'cdc_readiness_sha256','cdc_schema_sha256','cdc_generation','cdc_workspace_id','cdc_metastore_id')


def running(value, label):
    """Require a complete RUNNING legacy state and reject conflicting status."""
    state=value.get('state')
    if not isinstance(state,dict) or state.get('life_cycle_state')!='RUNNING' or state.get('result_state') is not None:
        raise ContractError(label+' must be RUNNING with no terminal result')
    if 'status' in value:
        status=value['status']
        if not isinstance(status,dict) or status.get('state')!='RUNNING' or status.get('termination_details') not in (None,{}):
            raise ContractError(label+' preferred status conflicts with RUNNING')


@dataclass(frozen=True)
class DbtTaskRelease:
    region: str
    workspace_id: int
    job_id: int
    settings_digest: str
    git_url: str
    git_provider: str
    git_commit: str
    task_key: str
    project_directory: str
    warehouse_id: str
    catalog: str
    schema: str
    model: str
    command_cluster_id: str
    service_principal_name: str
    task_timeout_seconds: int = 3600

    def __post_init__(self):
        # Reuse only common immutable release identity validation, not Python task
        # execution or its digest. No network, fake approval or entrypoint loading.
        RemoteRelease(self.region,self.workspace_id,self.job_id,self.settings_digest,
            self.git_url,self.git_provider,self.git_commit,self.task_key,'identity_validation_only.py')
        if not isinstance(self.project_directory,str):raise ContractError('relative Git dbt project required')
        path=PurePosixPath(self.project_directory)
        if (not self.project_directory or path.is_absolute() or path.as_posix()!=self.project_directory or
                any(p in ('','.', '..') for p in self.project_directory.split('/')) or
                any(c in self.project_directory for c in '\\:*?[]{}') or
                any(ord(c)<33 or ord(c)==127 for c in self.project_directory)):
            raise ContractError('canonical repository-relative dbt project directory required')
        if not isinstance(self.warehouse_id,str) or not re.fullmatch('[0-9a-f]{16}',self.warehouse_id):
            raise ContractError('fixed canonical SQL Warehouse id required')
        ident(self.catalog);ident(self.schema)
        if self.model not in ('ods_binlog','ods_warehouse'):raise ContractError('one approved CDC build model scope required')
        for value in (self.command_cluster_id,self.service_principal_name):
            if not isinstance(value,str) or not value or value!=value.strip() or any(ord(c)<33 or ord(c)==127 for c in value):
                raise ContractError('fixed compute and Run As identity required')
        if type(self.task_timeout_seconds) is not int or not 1<=self.task_timeout_seconds<=86400:
            raise ContractError('bounded exact task timeout required')

    @property
    def digest(self):return sha256(canonical(self.__dict__).encode('utf-8')).hexdigest()

    @classmethod
    def from_bytes(cls,raw,expected_digest):
        # expected digest must come from an independently approved bootstrap.
        if not isinstance(raw,bytes) or not raw or len(raw)>65536 or sha256(raw).hexdigest()!=expected_digest:
            raise ContractError('fixed externally approved dbt release bytes required')
        value=strict_json(raw)
        if not isinstance(value,dict) or set(value)!=set(cls.__dataclass_fields__):
            raise ContractError('exact dbt release document fields required')
        try:release=cls(**value)
        except TypeError:raise ContractError('invalid dbt release contract') from None
        if canonical(release.__dict__).encode('utf-8')!=raw:
            raise ContractError('canonical dbt release bytes required')
        return release

    def git_spec(self):return dict(git_url=self.git_url,git_provider=self.git_provider,git_commit=self.git_commit)

    def _command(self,values,run_id,task_run_id):
        variables=dict(values,cdc_load_model=self.model,cdc_parent_run_id=str(run_id),cdc_task_run_id=str(task_run_id))
        # Template placeholders contain no single quote. Actual binding is strictly
        # escaped as one POSIX argument; unsafe binding region remains rejected.
        payload=canonical(variables).replace("'", "'\"'\"'")
        return 'dbt build --select '+self.model+' --indirect-selection eager --vars '+"'"+payload+"'"

    def commands_template(self):
        return [self._command({k:'{{job.parameters.'+k+'}}' for k in PARAMETERS},'{{job.run_id}}','{{task.run_id}}')]

    def commands(self,binding,run_id,task_run_id):
        self._binding(binding,run_id,task_run_id)
        return [self._command(binding.job_parameters(),run_id,task_run_id)]

    def dbt_spec(self):
        return dict(commands=self.commands_template(),project_directory=self.project_directory,
                    source='GIT',warehouse_id=self.warehouse_id,catalog=self.catalog,schema=self.schema)

    def task_spec(self):
        return dict(task_key=self.task_key,max_retries=0,retry_on_timeout=False,
            timeout_seconds=self.task_timeout_seconds,existing_cluster_id=self.command_cluster_id,
            libraries=[dict(pypi=dict(package='dbt-core==1.10.15')),dict(pypi=dict(package='dbt-databricks==1.10.15'))],
            dbt_task=self.dbt_spec())

    def validate_settings(self,settings):
        if not isinstance(settings,dict) or sha256(canonical(settings).encode('utf-8')).hexdigest()!=self.settings_digest:
            raise ContractError('Job settings differ from approved dbt release')
        if settings.get('git_source')!=self.git_spec() or any(k in settings for k in ('schedule','trigger','continuous')):
            raise ContractError('exact Git commit and Airflow-only scheduling required')
        if type(settings.get('max_concurrent_runs')) is not int or settings['max_concurrent_runs']!=1:
            raise ContractError('single scoped dbt writer required')
        if settings.get('run_as')!={'service_principal_name':self.service_principal_name}:
            raise ContractError('fixed service principal Run As required')
        if settings.get('parameters')!=[dict(name=k,default='') for k in PARAMETERS]:
            raise ContractError('exact named fixed binding Job parameters required')
        tasks=settings.get('tasks')
        # canonical comparison is essential: Python True == 1 and False == 0.
        if not isinstance(tasks,list) or canonical(tasks)!=canonical([self.task_spec()]):
            raise ContractError('exact single Git dbt build task/warehouse/compute/version/timeout required')
        return settings

    def _binding(self,binding,run_id,task_run_id):
        if not isinstance(binding,JobBinding) or (binding.region,binding.workspace_id,binding.job_id,binding.release_digest)!=(self.region,self.workspace_id,self.job_id,self.digest):
            raise ContractError('fixed binding does not match this dbt release')
        if type(run_id) is not int or run_id<1 or type(task_run_id) is not int or task_run_id<1 or run_id==task_run_id:
            raise ContractError('distinct exact positive parent and individual dbt task ids required')
        if any(name.split('.')[:2]!=[self.catalog.lower(),self.schema.lower()] for name in binding.target_tables):
            raise ContractError('dbt release catalog/schema differs from physical leased targets')

    def validate_run(self,remote,binding,run_id,task_run_id):
        self._binding(binding,run_id,task_run_id)
        if inspect_outcome(remote,RunRecord(binding,run_id,'SUBMITTED'),binding)!='ACTIVE':
            raise ContractError('terminal Job cannot grant dbt write permission')
        if (type(remote.get('attempt_number')) is not int or remote['attempt_number']!=0 or
                type(remote.get('original_attempt_run_id')) is not int or remote['original_attempt_run_id']!=run_id or
                remote.get('run_type')!='JOB_RUN' or 'repair_history' not in remote):
            raise ContractError('complete original dbt Job identity/history required')
        git={**self.git_spec(),'git_snapshot':dict(used_commit=self.git_commit)}
        if remote.get('git_source')!=git:raise ContractError('actual dbt Git snapshot mismatch')
        tasks=remote.get('tasks')
        if not isinstance(tasks,list) or len(tasks)!=1 or not isinstance(tasks[0],dict):
            raise ContractError('complete single scoped dbt task required')
        task=tasks[0]
        if (task.get('task_key')!=self.task_key or type(task.get('run_id')) is not int or task['run_id']!=task_run_id or
                type(task.get('attempt_number')) is not int or task['attempt_number']!=0):
            raise ContractError('individual dbt task identity/attempt mismatch')
        if (task.get('disabled',False) is not False or task.get('depends_on') or task.get('run_if','ALL_SUCCESS')!='ALL_SUCCESS' or
                'git_source' in task or any(k.endswith('_task') and k!='dbt_task' for k in task)):
            raise ContractError('unapproved dbt task override/dependency/type')
        if task.get('dbt_task')!=self.dbt_spec():raise ContractError('actual dbt project/warehouse/command template differs')
        if task.get('resolved_values')!={'dbt_task':{'commands':self.commands(binding,run_id,task_run_id)}}:
            raise ContractError('actual resolved dbt binding commands differ')
        if task.get('existing_cluster_id')!=self.command_cluster_id:
            raise ContractError('actual dbt command compute differs')
        # This scoped candidate supports only fixed existing command compute.
        # SQL Warehouse remains a distinct identity in dbt_task, not this cluster.
        if any(k in task for k in ('new_cluster','job_cluster_key','environment_key')):
            raise ContractError('alternate dbt command compute override forbidden')
        if 'cluster_instance' in task:
            instance=task['cluster_instance']
            if not isinstance(instance,dict) or instance.get('cluster_id')!=self.command_cluster_id:
                raise ContractError('actual command cluster instance differs')
        if canonical(task.get('libraries'))!=canonical(self.task_spec()['libraries']):
            raise ContractError('complete exact actual dbt dependency pins required')
        if type(task.get('timeout_seconds')) is not int or task['timeout_seconds']!=self.task_timeout_seconds:
            raise ContractError('complete exact actual dbt timeout required')
        running(remote,'Job');running(task,'dbt task')
        return task
