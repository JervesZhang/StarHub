"""Fixed pre-evolution schema context and read-only startup, NOT a DDL grant.

Explicit deployed callers must independently authenticate release/input/RunAs.
No load plan, footer or already-evolved Delta table is needed to select schema
work. No DB schema capture, DDL, publication, submit/adopt/release or default
registry wiring. Every poke revalidates frozen A/V/C and full actual Job/GetRun.
"""
from copy import deepcopy
from hashlib import sha256
from overseas_cdc.contracts import ContractError
from overseas_cdc.cloud_schedule import FrozenPlan
from overseas_cdc.remote_jobs import RunRecord, canonical
from overseas_cdc.remote_release import RemoteStartupGate, validate_prewrite_input_content
from overseas_cdc.schema_evolve import Snapshot, desired_columns, SYSTEM_COLUMNS, DWD_SYSTEM_COLUMNS
from overseas_cdc.schema_input import configured_tables, normalized_snapshot, validate_schema_input
from .cloud import WorkflowReadClient, validate_workflow_mapping
from .read_context import inspect_running_schema_content


def schema_stage_content(*,frozen,directories,release):
    """All configured fixed snapshots -> two-layer evolution CONTENT, no I/O.

    Physical verification of both managed targets must precede publishing fixed V.
    This detached plan is not coverage, a baseline, a lock or execution authority.
    Pending V/C are valid here: unlike dbt loading, evolution precedes convergence.
    """
    if not isinstance(frozen,FrozenPlan):raise ContractError('fixed schema FrozenPlan required')
    binding=frozen.binding
    validate_workflow_mapping(release,frozen.config_bytes,binding.target_tables)
    if (binding.region,binding.workspace_id,binding.job_id,binding.release_digest,binding.target_tables)!=(
        release.region,release.workspace_id,release.job_id,release.digest,release.targets):
        raise ContractError('complete fixed schema binding differs from workflow')
    validate_prewrite_input_content(binding=binding,request=frozen.request,directories=directories,
        config_bytes=frozen.config_bytes,readiness_bytes=frozen.readiness_bytes,schema_bytes=frozen.schema_bytes)
    value=validate_schema_input(frozen.schema_bytes,request=frozen.request,config_bytes=frozen.config_bytes,
        readiness_bytes=frozen.readiness_bytes,metastore_id=binding.metastore_id,target_tables=binding.target_tables)
    config,entries=configured_tables(frozen.config_bytes,binding.target_tables)
    stages=[]
    for row in value['tables']:
        name=row['source_table'];entry=entries[name]
        normalized=normalized_snapshot(row['snapshot'],(config['instance'],config['database'],name),entry.get('type_overrides',{}))
        snapshot=Snapshot(normalized['source'],tuple(normalized['history']))
        columns=desired_columns(snapshot,entry.get('type_overrides',{}))
        stages.append(dict(source=list(snapshot.key),fixed_version=snapshot.version,
            snapshot=dict(source=snapshot.source,history=list(snapshot.history)),columns=columns,
            targets=[dict(model='ods_binlog',target_table=row['ods_table'],system_columns=SYSTEM_COLUMNS),
                     dict(model='ods_warehouse',target_table=row['dwd_table'],system_columns=DWD_SYSTEM_COLUMNS)]))
    return deepcopy(dict(scope='SCHEMA_EVOLUTION_PLAN_CONTENT_ONLY_NOT_DDL_AUTHORIZATION',
        binding_sha256=binding.digest,release_sha256=release.digest,schema_sha256=sha256(frozen.schema_bytes).hexdigest(),
        stages=stages))


def read_schema_context(*,client,release,frozen,directories,parent_run_id,task_run_id):
    """Two GETs, exact actual running schema scope, no physical table dependency.

    Invalid independent input/endpoint/id fails before HTTP. REST transport may
    be synthetic in tests; this API cannot establish input or caller approval.
    """
    if any(type(v) is not int or not 1<=v<=2**63-1 for v in (parent_run_id,task_run_id)) or parent_run_id==task_run_id:
        raise ContractError('distinct bounded actual schema parent/task ids required')
    plan=schema_stage_content(frozen=frozen,directories=directories,release=release)
    bridge=WorkflowReadClient(client=client,release=release,binding=frozen.binding)
    remote=bridge.inspect(parent_run_id,include_history=True,include_resolved_values=True)
    proof=inspect_running_schema_content(release=release,binding=frozen.binding,parent_run_id=parent_run_id,
        task_run_id=task_run_id,remote=remote)
    return deepcopy(dict(scope='RUNNING_SCHEMA_CONTEXT_CONTENT_ONLY_NOT_DDL_AUTHORIZATION',schema_plan=plan,proof=proof))


class WorkflowSchemaStartupGate(RemoteStartupGate):
    """Read-only original-run registration handshake; inherited bounded wait.

    INTENT with full ownership may wait but cannot adopt, claim or write.
    SUBMITTED for the same original run is startup readiness only; no target DDL
    may use it as a per-write guard, lease fencing or permission. Every poke does
    full immutable-input/Job/GetRun checks before reading the persistent owner.
    Default schema_entry remains UNWIRED until a trusted DDL runtime is provided.
    """
    def __init__(self,*,release,store,client,frozen,directories):
        schema_stage_content(frozen=frozen,directories=directories,release=release)
        WorkflowReadClient(client=client,release=release,binding=frozen.binding)
        self.release,self.frozen,self.directories=deepcopy((release,frozen,directories))
        self.store,self.client=store,client

    def poke(self,*,binding,run_id,task_run_id):
        if binding!=self.frozen.binding:raise ContractError('startup binding differs from independently fixed schema input')
        try:
            read_schema_context(client=self.client,release=self.release,frozen=self.frozen,directories=self.directories,
                parent_run_id=run_id,task_run_id=task_run_id)
            record=self.store.assert_startup_owner(binding,run_id)
        except ContractError:raise
        except Exception:
            raise ContractError('schema startup backend failed; no wait/DDL; leases retained') from None
        if not isinstance(record,RunRecord) or record.binding!=binding:
            raise ContractError('invalid schema startup owner result')
        if record.status=='INTENT' and record.run_id is None:return None
        if record.status=='SUBMITTED' and type(record.run_id) is int and record.run_id==run_id:return record
        raise ContractError('invalid schema startup owner state; no wait/DDL')
