"""Immutable Git-backed single-writer release / cooperative prewrite candidate.

Not a Cloud operator, authenticated release registry, permission fence, evidence
verifier or business publication implementation. All writes must invoke this
in the approved remote entry; generic callbacks and local tests are not proof
that a deployed Job did so. No unlock/submit/repair/INTENT adoption here.
"""
from __future__ import annotations
from dataclasses import dataclass
from hashlib import sha256
from pathlib import PurePosixPath
import re
from urllib.parse import urlsplit

from .contracts import ContractError, strict_json
from .remote_jobs import JobBinding, RunRecord, canonical, inspect_outcome


def digest_bytes(raw):
    if not isinstance(raw,bytes):raise ContractError('exact immutable artifact bytes required')
    return sha256(raw).hexdigest()


@dataclass(frozen=True)
class RemoteRelease:
    region: str
    workspace_id: int
    job_id: int
    settings_digest: str
    git_url: str
    git_provider: str
    git_commit: str
    task_key: str
    python_file: str

    def __post_init__(self):
        if any(type(v) is not int or v<1 for v in (self.workspace_id,self.job_id)):
            raise ContractError('release physical workspace/Job ids required')
        if not isinstance(self.settings_digest,str) or not re.fullmatch('[0-9a-f]{64}',self.settings_digest):
            raise ContractError('approved Job settings SHA256 required')
        if not isinstance(self.git_commit,str) or not re.fullmatch('[0-9a-f]{40}',self.git_commit):
            raise ContractError('fixed full Git commit required; not branch/tag')
        if any(not isinstance(v,str) or not re.fullmatch('[A-Za-z0-9_.-]+',v) for v in (self.region,self.task_key)):
            raise ContractError('fixed region/task key required')
        if self.git_provider not in ('gitHub','gitLab','bitbucketCloud','azureDevOpsServices'):
            raise ContractError('approved Git provider required')
        if not isinstance(self.git_url,str):raise ContractError('approved HTTPS Git URL required')
        try:
            parsed=urlsplit(self.git_url)
            unsafe=parsed.port is not None
        except ValueError:raise ContractError('invalid Git URL') from None
        if (parsed.scheme!='https' or not parsed.hostname or parsed.username or parsed.password or unsafe or
            parsed.query or parsed.fragment or not parsed.path or any(ord(c)<33 for c in self.git_url)):
            raise ContractError('Git URL cannot embed secrets/query/unsafe host')
        if not isinstance(self.python_file,str):raise ContractError('relative Git Python path required')
        path=PurePosixPath(self.python_file)
        if (path.is_absolute() or '..' in path.parts or '\\' in self.python_file or
            path.as_posix()!=self.python_file or not self.python_file.endswith('.py') or ':' in self.python_file):
            raise ContractError('canonical repository-relative Python path required')

    @classmethod
    def from_bytes(cls,raw,expected_digest):
        # expected_digest MUST come from independently approved bootstrap/registry,
        # not a Job parameter or an artifact's self-declared sha256.
        if digest_bytes(raw)!=expected_digest:raise ContractError('approved release bytes changed')
        value=strict_json(raw)
        if not isinstance(value,dict) or set(value)!=set(cls.__dataclass_fields__):
            raise ContractError('exact release document fields required')
        try:release=cls(**value)
        except TypeError:raise ContractError('invalid release contract') from None
        if canonical(release.__dict__).encode('utf-8')!=raw:
            raise ContractError('canonical approved release bytes required')
        return release

    @property
    def digest(self):return digest_bytes(canonical(self.__dict__).encode('utf-8'))

    def git_spec(self):
        return dict(git_url=self.git_url,git_provider=self.git_provider,git_commit=self.git_commit)

    def task_parameters(self,binding,run_id,task_run_id):
        values=binding.job_parameters()
        return [canonical(values),'--job-run-id',str(run_id),'--task-run-id',str(task_run_id)]

    def validate_settings(self,settings):
        if not isinstance(settings,dict) or digest_bytes(canonical(settings).encode('utf-8'))!=self.settings_digest:
            raise ContractError('Job settings differ from approved release')
        if settings.get('git_source')!=self.git_spec():raise ContractError('release must use exact Git commit')
        if any(k in settings for k in ('schedule','trigger','continuous')):
            raise ContractError('Airflow is the only scheduler; Job self-trigger forbidden')
        if type(settings.get('max_concurrent_runs')) is not int or settings['max_concurrent_runs']!=1:
            raise ContractError('single remote writer required')
        tasks=settings.get('tasks')
        if not isinstance(tasks,list) or len(tasks)!=1 or not isinstance(tasks[0],dict):
            raise ContractError('candidate supports exactly one guarded Python writer task')
        task=tasks[0]
        if task.get('task_key')!=self.task_key or task.get('max_retries')!=0 or type(task.get('max_retries')) is not int:
            raise ContractError('exact task identity and no automatic retries required')
        if task.get('disabled',False) is not False or task.get('depends_on') or task.get('run_if','ALL_SUCCESS')!='ALL_SUCCESS':
            raise ContractError('writer cannot be disabled/conditional')
        if 'git_source' in task or any(k.endswith('_task') and k!='spark_python_task' for k in task):
            raise ContractError('unapproved task type')
        spec=task.get('spark_python_task')
        expected=self.task_parameters_template()
        if spec!=dict(python_file=self.python_file,source='GIT',parameters=expected):
            raise ContractError('exact Git entry and resolved binding parameters required')
        principal=settings.get('run_as')
        if not isinstance(principal,dict) or set(principal)!={'service_principal_name'} or not isinstance(principal['service_principal_name'],str) or not principal['service_principal_name'].strip():
            raise ContractError('approved service principal Run As required')
        # Actual Run As auth/UC privileges and dependency/code deployment are real gates.
        return settings

    def task_parameters_template(self):
        keys=['cdc_binding_sha256','cdc_region','cdc_hour','cdc_release_sha256','cdc_config_sha256',
              'cdc_readiness_sha256','cdc_schema_sha256','cdc_generation','cdc_workspace_id','cdc_metastore_id']
        return [canonical({k:'{{job.parameters.'+k+'}}' for k in keys}),
                '--job-run-id','{{job.run_id}}','--task-run-id','{{task.run_id}}']

    def validate_run(self,remote,binding,run_id,task_run_id):
        if type(run_id) is not int or run_id<1 or type(task_run_id) is not int or task_run_id<1 or run_id==task_run_id:
            raise ContractError('distinct exact Job/task run ids required')
        if binding.region!=self.region or binding.workspace_id!=self.workspace_id or binding.job_id!=self.job_id or binding.release_digest!=self.digest:
            raise ContractError('fixed binding not approved by this release')
        if not isinstance(remote,dict):raise ContractError('complete API GetRun required')
        outcome=inspect_outcome(remote,RunRecord(binding,run_id,'SUBMITTED'),binding)
        if outcome!='ACTIVE':raise ContractError('cannot write after terminal Job state')
        if remote.get('attempt_number')!=0 or type(remote.get('attempt_number')) is not int or remote.get('original_attempt_run_id')!=run_id or type(remote.get('original_attempt_run_id')) is not int or remote.get('run_type')!='JOB_RUN':
            raise ContractError('original attempt identity fields required')
        if 'repair_history' not in remote or any(r.get('type')!='ORIGINAL' for r in remote['repair_history']):
            raise ContractError('complete original history required')
        git=remote.get('git_source')
        if not isinstance(git,dict) or git!={**self.git_spec(),'git_snapshot':{'used_commit':self.git_commit}}:
            raise ContractError('actual Git snapshot differs from approved commit')
        tasks=remote.get('tasks')
        if not isinstance(tasks,list) or len(tasks)!=1 or not isinstance(tasks[0],dict):
            raise ContractError('complete single writer task required')
        task=tasks[0]
        if task.get('task_key')!=self.task_key or type(task.get('run_id')) is not int or task['run_id']!=task_run_id or type(task.get('attempt_number')) is not int or task['attempt_number']!=0:
            raise ContractError('actual writer task identity/retry mismatch')
        if task.get('disabled',False) is not False or task.get('depends_on') or task.get('run_if','ALL_SUCCESS')!='ALL_SUCCESS' or any(k.endswith('_task') and k!='spark_python_task' for k in task):
            raise ContractError('unapproved actual writer task')
        if task.get('spark_python_task')!={'python_file':self.python_file,'source':'GIT','parameters':self.task_parameters_template()}:
            raise ContractError('actual Python entry/source changed')
        if task.get('git_source') not in (None,git):raise ContractError('task Git override forbidden')
        if task.get('resolved_values')!={'spark_python_task':{'parameters':self.task_parameters(binding,run_id,task_run_id)}}:
            raise ContractError('actual resolved writer parameters changed')
        state=task.get('state')
        if not isinstance(state,dict) or state.get('life_cycle_state')!='RUNNING' or state.get('result_state') is not None:
            raise ContractError('actual writer must be RUNNING before write')
        if 'status' in task and (not isinstance(task['status'],dict) or task['status'].get('state')!='RUNNING'):
            raise ContractError('actual task preferred status conflicts')
        if 'status' in remote and remote['status'].get('state')!='RUNNING':
            raise ContractError('Job must be RUNNING before write')
        if 'state' in remote and remote['state'].get('life_cycle_state')!='RUNNING':
            raise ContractError('Job must be RUNNING before write')
        return task


def validate_prewrite_input_content(*,binding,request,directories,config_bytes,readiness_bytes,schema_bytes):
    """Fixed protocol CONTENT only; no publisher/coverage/baseline authentication.

    Context must come from independently approved runtime/slot, never be inferred
    from the receipt. Call immediately before each write, not just at startup.
    Lazy imports avoid cloud_schedule -> remote_release import cycles.
    """
    from .cloud_schedule import HourlyRequest,DirectorySpec
    from .readiness_input import validate_readiness_input
    from .schema_input import validate_schema_input
    if not isinstance(binding,JobBinding) or not isinstance(request,HourlyRequest):
        raise ContractError('exact fixed prewrite request and binding required')
    if (request.dag_id,request.hour)!=(binding.dag_id,binding.hour):
        raise ContractError('prewrite request differs from binding DAG/hour')
    if not isinstance(directories,tuple) or not directories or any(not isinstance(d,DirectorySpec) for d in directories):
        raise ContractError('independently fixed immutable directory specs required')
    for raw,expected in [(config_bytes,binding.config_digest),(readiness_bytes,binding.readiness_digest),(schema_bytes,binding.schema_snapshot_digest)]:
        if digest_bytes(raw)!=expected:raise ContractError('fixed input bytes changed; no write')
    validate_readiness_input(readiness_bytes,request=request,directories=directories)
    validate_schema_input(schema_bytes,request=request,config_bytes=config_bytes,readiness_bytes=readiness_bytes,
        metastore_id=binding.metastore_id,target_tables=binding.target_tables)


class RemoteWriteGuard:
    """Cooperative prewrite candidate for Python OR scoped dbt releases.

    Accepting a dbt release here is NOT authenticated hydration, installed dbt
    materialization integration or Cloud wiring. The scoped dbt release still
    lacks load SQL/vars. No physical fencing, no bootstrap approval/publication.
    """
    def __init__(self,*,release,store,client,request=None,directories=None):
        from .dbt_release import DbtTaskRelease
        if not isinstance(release,(RemoteRelease,DbtTaskRelease)):
            raise ContractError('fixed Python or dbt release content candidate required')
        # Absent context must fail at check, never silently fall back to digests.
        self.release,self.store,self.client=release,store,client
        self.request,self.directories=request,directories

    def check(self,*,binding,run_id,task_run_id,config_bytes,readiness_bytes,schema_bytes):
        validate_prewrite_input_content(binding=binding,request=self.request,directories=self.directories,
            config_bytes=config_bytes,readiness_bytes=readiness_bytes,schema_bytes=schema_bytes)
        remote=self.client.inspect(run_id,include_history=True,include_resolved_values=True)
        self.release.validate_run(remote,binding,run_id,task_run_id)
        # Last prewrite check, read-only; remote never submits/adopts/reclaims an INTENT.
        record=self.store.assert_prewrite_owner(binding,run_id)
        if not isinstance(record,RunRecord) or record.binding!=binding or record.run_id!=run_id or record.status!='SUBMITTED':
            raise ContractError('invalid prewrite ownership result')
        return {'scope':'COOPERATIVE_PREWRITE_CONTENT_AND_API_ONLY_NOT_COMMIT_PROOF',
                'binding_sha256':binding.digest,'run_id':run_id,'task_run_id':task_run_id}


class RemoteStartupGate:
    """Opt-in remote candidate: wait only for Airflow record_run after RunNow.

    API acceptance can precede ledger CAS. INTENT + retained ownership + exact
    RUNNING original API identity permits waiting, NOT writing. No remote CAS,
    submit, cancel, repair, lease acquisition/release or publication is performed.
    This candidate is NOT wired into a deployed entry and does not prove Cloud
    execution. Call RemoteWriteGuard again immediately before every Delta write;
    startup success alone has no physical fencing/commit/authentication semantics.
    """
    def __init__(self,*,release,store,client):
        if not isinstance(release,RemoteRelease):raise ContractError('fixed release required')
        self.release,self.store,self.client=release,store,client

    def poke(self,*,binding,run_id,task_run_id):
        if not isinstance(binding,JobBinding):raise ContractError('fixed startup binding required')
        if type(run_id) is not int or run_id<1 or type(task_run_id) is not int or task_run_id<1 or run_id==task_run_id:
            raise ContractError('distinct positive exact Job/task run ids required')
        try:
            remote=self.client.inspect(run_id,include_history=True,include_resolved_values=True)
            self.release.validate_run(remote,binding,run_id,task_run_id)
            record=self.store.assert_startup_owner(binding,run_id)
        except ContractError:raise
        except Exception:
            raise ContractError('remote startup backend failed; no wait/write; leases retained') from None
        if not isinstance(record,RunRecord) or record.binding!=binding:
            raise ContractError('invalid startup owner result')
        if record.status=='INTENT' and record.run_id is None:return None
        if record.status=='SUBMITTED' and type(record.run_id) is int and record.run_id==run_id:return record
        raise ContractError('invalid startup owner state; no wait/write')

    def wait(self,*,binding,run_id,task_run_id,timeout_seconds=120,poll_seconds=2,clock=None,sleep=None):
        """Cooperative deadline, not a hard preemptive I/O/process timeout.

        A blocking backend may return after the budget; its result is then refused.
        Approved REST/MySQL timeouts and remote task/process kill boundaries still
        require deployment wiring/testing. No lease release on timeout or kill.
        """
        import math
        import time
        for value in (timeout_seconds,poll_seconds):
            if type(value) not in (int,float) or not math.isfinite(value) or value<=0:
                raise ContractError('finite positive startup wait budget required')
        if timeout_seconds>300 or poll_seconds>timeout_seconds:
            raise ContractError('startup wait must be bounded <=300 seconds')
        clock=time.monotonic if clock is None else clock
        sleep=time.sleep if sleep is None else sleep
        if not callable(clock) or not callable(sleep):raise ContractError('startup clock/sleep required')
        previous=None
        def now():
            nonlocal previous
            value=clock()
            if type(value) not in (int,float) or not math.isfinite(value) or (previous is not None and value<previous):
                raise ContractError('invalid/nonmonotonic startup clock')
            previous=value
            return value
        deadline=now()+timeout_seconds
        if not math.isfinite(deadline):raise ContractError('invalid startup deadline')
        while True:
            if now()>=deadline:
                raise ContractError('startup registration timeout; INTENT/run/leases retained; no write')
            record=self.poke(binding=binding,run_id=run_id,task_run_id=task_run_id)
            remaining=deadline-now()
            if remaining<=0:
                raise ContractError('startup deadline exceeded; no write; leases retained')
            if record is not None:return record
            sleep(min(poll_seconds,remaining))
