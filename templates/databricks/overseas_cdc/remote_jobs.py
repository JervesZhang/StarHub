"""Remote Job recovery CONTRACT prototype; not a deployed Cloud operator/store.

Store must be persistent, atomic and shared by all submission entry points.
Never use task-local memory/XCom or expiring locks as its production replacement.
No automatic unlock on timeout or cancellation request; only verified completion
can release ownership after quality/artifact evidence and physical commit checks.
"""
from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import json
from uuid import UUID
from typing import Protocol

from .contracts import ContractError, hour, table


def canonical(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',', ':'),allow_nan=False)


@dataclass(frozen=True)
class JobBinding:
    region: str
    dag_id: str
    hour: str
    release_digest: str
    job_id: int
    target_tables: tuple[str, ...]
    config_digest: str
    readiness_digest: str
    schema_snapshot_digest: str
    workspace_id: int
    metastore_id: str
    generation: int = 1

    def __post_init__(self):
        if not isinstance(self.hour,str):
            raise ContractError('fixed hour string required')
        hour(self.hour)
        if type(self.job_id) is not int or self.job_id < 1 or type(self.generation) is not int or self.generation < 1:
            raise ContractError('positive job_id/generation required')
        if type(self.workspace_id) is not int or self.workspace_id < 1:
            raise ContractError('positive physical workspace id required')
        try:
            metastore=str(UUID(self.metastore_id))
        except (ValueError,TypeError,AttributeError):
            raise ContractError('physical UC metastore UUID required') from None
        object.__setattr__(self,'metastore_id',metastore)
        if any(not isinstance(v,str) or not v.strip() or v!=v.strip() for v in (self.region,self.dag_id)):
            raise ContractError('region and DAG identity required')
        for value in [self.release_digest,self.config_digest,self.readiness_digest,self.schema_snapshot_digest]:
            if not isinstance(value,str) or len(value)!=64 or any(c not in '0123456789abcdef' for c in value):
                raise ContractError('fixed release/config/readiness/schema SHA256 required')
        if not isinstance(self.target_tables,tuple) or not self.target_tables:
            raise ContractError('nonempty immutable target table tuple required')
        normalized=[]
        for fqn in self.target_tables:
            if not isinstance(fqn,str):
                raise ContractError('UC table names must be strings')
            table(fqn);normalized.append(fqn.lower())
        if len(set(normalized))!=len(normalized):
            raise ContractError('case-alias duplicate target lease keys')
        object.__setattr__(self,'target_tables',tuple(sorted(normalized)))

    @property
    def lease_keys(self):
        # Two workspaces sharing one UC metastore must serialize the SAME table.
        return tuple(self.metastore_id + ':' + name for name in self.target_tables)

    @property
    def digest(self):
        return sha256(canonical(self.__dict__).encode()).hexdigest()

    @property
    def token(self):
        # Airflow retry attempt and execution time deliberately NOT included.
        return self.digest  # 64 characters; caller preserves same token after ambiguous submit.

    def job_parameters(self):
        # Job must bind this to a verified immutable regional release/config artifact.
        return {'cdc_binding_sha256':self.digest,'cdc_region':self.region,'cdc_hour':self.hour,
                'cdc_release_sha256':self.release_digest,'cdc_config_sha256':self.config_digest,
                'cdc_readiness_sha256':self.readiness_digest,'cdc_schema_sha256':self.schema_snapshot_digest,
                'cdc_generation':str(self.generation),'cdc_workspace_id':str(self.workspace_id),
                'cdc_metastore_id':self.metastore_id}


@dataclass(frozen=True)
class RunRecord:
    binding: JobBinding
    run_id: int | None = None
    status: str = 'INTENT'


class Store(Protocol):
    def bind_and_lease(self, binding: JobBinding) -> RunRecord:
        """Atomically persist INTENT and acquire ALL target leases or none.

        Same binding resumes; a different binding owning any target rejects.
        Lease namespace is physical metastore/table, shared across workspace aliases; not DAG/hour.
        """
        ...

    def record_run(self, binding_digest: str, run_id: int) -> RunRecord:
        """Atomic CAS: same id is idempotent; different id rejects and retains leases."""
        ...

    def record_terminal(self, binding_digest: str, status: str) -> RunRecord:
        """Monotonic terminal status; FAILED retains leases for controlled recovery."""
        ...

    def complete_and_release(self, binding_digest: str, evidence_digest: str) -> RunRecord:
        """Only REMOTE_SUCCEEDED -> VERIFIED; persist evidence and release ALL leases atomically."""
        ...


class Client(Protocol):
    def submit(self, *, job_id: int, idempotency_token: str, job_parameters: dict) -> int: ...
    def inspect(self, run_id: int, *, include_history: bool, include_resolved_values: bool) -> dict:
        """Read pinned workspace GetRun with history/resolved values; never swallow pagination or repairs."""
        ...


class RemoteCoordinator:
    def __init__(self,store: Store,client: Client):
        self.store,self.client=store,client

    def step(self,binding: JobBinding):
        record=self.store.bind_and_lease(binding)  # persist BEFORE any HTTP request
        self._validate_record(record,binding)
        if record.status=='VERIFIED':
            return record
        if record.status=='FAILED':
            raise ContractError('remote failure retains target ownership; explicit recovery required')
        if record.status not in ('INTENT','SUBMITTED','REMOTE_SUCCEEDED'):
            raise ContractError('unknown persisted remote run state')
        if record.run_id is None:
            if record.status!='INTENT':
                raise ContractError('persisted remote state missing run id')
            # Network timeout/crash may occur after remote accepts. Retry same token,
            # even when local record_run did not happen. A deleted run API error is not swallowed.
            run_id=self.client.submit(job_id=binding.job_id,idempotency_token=binding.token,
                                      job_parameters=binding.job_parameters())
            if type(run_id) is not int or run_id < 1:
                raise ContractError('invalid remote run id; preserve INTENT and target leases')
            record=self.store.record_run(binding.digest,run_id)
        self._validate_record(record,binding)
        remote=self.client.inspect(record.run_id,include_history=True,include_resolved_values=True)
        outcome=inspect_outcome(remote,record,binding)
        # No terminal regression or implicit repair: stale success cannot unlock a running writer.
        if record.status=='REMOTE_SUCCEEDED' and outcome!='REMOTE_SUCCEEDED':
            raise ContractError('remote terminal state changed; explicit recovery required; leases retained')
        if outcome=='ACTIVE':
            return record
        if outcome=='FAILED':
            self.store.record_terminal(binding.digest,'FAILED')
            raise ContractError('remote Job did not succeed; target leases retained')
        result=self.store.record_terminal(binding.digest,'REMOTE_SUCCEEDED')
        self._validate_record(result,binding)
        if result.status not in ('REMOTE_SUCCEEDED','VERIFIED'):
            raise ContractError('store did not persist remote success')
        return result

    @staticmethod
    def _validate_record(record,binding):
        if not isinstance(record,RunRecord) or record.binding!=binding:
            raise ContractError('stored binding collision or invalid record; never resubmit')
        if record.status not in ('INTENT','SUBMITTED','REMOTE_SUCCEEDED','FAILED','VERIFIED'):
            raise ContractError('unknown persisted remote run state')
        if record.run_id is not None and (type(record.run_id) is not int or record.run_id<1):
            raise ContractError('invalid persisted remote id; retain target leases')
        if record.status!='INTENT' and record.run_id is None:
            raise ContractError('persisted remote state missing run id')
        if record.status=='INTENT' and record.run_id is not None:
            raise ContractError('intent cannot contain run id without SUBMITTED transition')

    def verify_and_release(self,binding: JobBinding,verify_evidence):
        # Validator must check same binding/run/task ids, physical Delta commit,
        # quality, immutable artifacts and region. Returning a caller boolean is NOT supported.
        record=self.step(binding)
        if record.status=='VERIFIED':
            return record
        if record.status!='REMOTE_SUCCEEDED':
            raise ContractError('remote still in progress; not eligible for publish/release')
        proof=verify_evidence(binding,record.run_id)
        if not isinstance(proof,str) or len(proof)!=64 or any(c not in '0123456789abcdef' for c in proof):
            raise ContractError('verified regional evidence digest required; not a boolean flag')
        result=self.store.complete_and_release(binding.digest,proof)
        self._validate_record(result,binding)
        if result.status!='VERIFIED':
            raise ContractError('store did not persist verified completion')
        return result


def parameter_map(value):
    # Jobs GetRun uses [{name, default, value}], NOT RunNow's {name:value}.
    # A normalized adapter may supply a mapping; it must preserve every key/value.
    if isinstance(value,list):
        result={}
        for entry in value:
            if not isinstance(entry,dict) or not isinstance(entry.get('name'),str) or not isinstance(entry.get('value'),str):
                raise ContractError('invalid resolved remote parameter entry')
            if entry['name'] in result:
                raise ContractError('duplicate remote parameter name')
            result[entry['name']]=entry['value']
        return result
    if isinstance(value,dict) and all(isinstance(k,str) and isinstance(v,str) for k,v in value.items()):
        return value
    raise ContractError('invalid remote job parameters')


def inspect_original_attempt(remote,run_id):
    """No implicit retry/repair adoption. Missing fields need stricter release guard."""
    if 'attempt_number' in remote and (type(remote['attempt_number']) is not int or remote['attempt_number']!=0):
        raise ContractError('remote retry/invalid attempt requires explicit recovery; leases retained')
    if 'original_attempt_run_id' in remote and (type(remote['original_attempt_run_id']) is not int or remote['original_attempt_run_id']!=run_id):
        raise ContractError('original run identity changed; explicit recovery required')
    if 'run_type' in remote and remote['run_type']!='JOB_RUN':
        raise ContractError('only approved RunNow JOB_RUN supported')
    tasks=remote.get('tasks',[])
    if not isinstance(tasks,list) or any(not isinstance(t,dict) for t in tasks):
        raise ContractError('invalid task attempt array')
    for task in tasks:
        if 'attempt_number' in task and (type(task['attempt_number']) is not int or task['attempt_number']!=0):
            raise ContractError('task retry requires explicit recovery; leases retained')


def inspect_outcome(remote,record,binding):
    if not isinstance(remote,dict):
        raise ContractError('remote response must be object')
    for key,expected in [('run_id',record.run_id),('job_id',binding.job_id)]:
        if type(remote.get(key)) is not int or remote[key]!=expected:
            raise ContractError('remote run identity mismatch; retain target leases')
    inspect_original_attempt(remote,record.run_id)
    if remote.get('has_more') or remote.get('next_page_token'):
        raise ContractError('unconsumed GetRun page; adapter must retrieve all pages')
    if parameter_map(remote.get('job_parameters'))!=binding.job_parameters():
        raise ContractError('remote binding parameters mismatch; retain target leases')
    repairs=remote.get('repair_history',[])
    if not isinstance(repairs,list) or any(not isinstance(r,dict) or r.get('type')!='ORIGINAL' for r in repairs):
        raise ContractError('repair/unknown history requires explicit recovery; leases retained')
    # Client adapter MUST request include_history=true; missing repair_history alone
    # cannot establish absence of repair. This contract is not a live SDK adapter.
    legacy=None; preferred=None
    if 'state' in remote:
        state=remote['state']
        if not isinstance(state,dict):raise ContractError('invalid legacy state')
        life=state.get('life_cycle_state');result=state.get('result_state')
        if not isinstance(life,str) or (result is not None and not isinstance(result,str)):
            raise ContractError('invalid legacy lifecycle/result')
        if life in ('PENDING','RUNNING','TERMINATING','QUEUED','BLOCKED','WAITING_FOR_RETRY'):
            if result is not None:raise ContractError('active run cannot have terminal result')
            legacy='ACTIVE'
        elif life=='TERMINATED':
            if not result:raise ContractError('terminal run missing result')
            legacy='REMOTE_SUCCEEDED' if result=='SUCCESS' else 'FAILED'
        elif life in ('SKIPPED','INTERNAL_ERROR'):
            legacy='FAILED'
        else:raise ContractError('unrecognized remote lifecycle; no release')
    if 'status' in remote:
        status=remote['status']
        if not isinstance(status,dict):raise ContractError('invalid preferred status')
        life=status.get('state');details=status.get('termination_details',{})
        if not isinstance(details,dict):raise ContractError('invalid termination details')
        if life in ('BLOCKED','PENDING','QUEUED','RUNNING','TERMINATING','WAITING'):
            preferred='ACTIVE'
        elif life=='TERMINATED':
            code=details.get('code');kind=details.get('type')
            if not isinstance(code,str) or not code or not isinstance(kind,str) or not kind:
                raise ContractError('terminal status missing termination code/type')
            preferred='REMOTE_SUCCEEDED' if code==kind=='SUCCESS' else 'FAILED'
        else:raise ContractError('unrecognized preferred lifecycle; no release')
    if legacy and preferred and legacy!=preferred:
        raise ContractError('legacy/preferred remote status conflict; no release')
    if not (preferred or legacy):raise ContractError('remote status unavailable')
    return preferred or legacy
