"""Read-only running-task lookup; no bootstrap/auth authority, lease or SQL writer.

Explicit caller supplies independently fixed release/inputs/client. Only actual
GET Job/GetRun content selects task scope; no CLI task key/source/target. Default
runtime services do NOT call this candidate. A passed content observation cannot
certify predecessor quality, schema physical state, baseline or safe write fencing.
"""
from copy import deepcopy
from hashlib import sha256
from overseas_cdc.contracts import ContractError
from overseas_cdc.databricks_rest import DatabricksRestClient
from overseas_cdc.remote_jobs import JobBinding, RunRecord, canonical, inspect_outcome
from .release import WorkflowRelease
from .stage_input import hydrate_workflow_stage


def _bounded(value):
    return type(value) is int and 1<=value<=2**63-1


# Frozen local SDK0.63 content vocabulary; not a live Cloud compatibility claim.
_FAILED_RESULTS = frozenset(('FAILED','TIMEDOUT','CANCELED','MAXIMUM_CONCURRENT_RUNS_REACHED',
    'EXCLUDED','SUCCESS_WITH_FAILURES','UPSTREAM_FAILED','UPSTREAM_CANCELED'))
_TERMINATION_CODES = frozenset(('SUCCESS','SUCCESS_WITH_FAILURES','USER_CANCELED','CANCELED','SKIPPED',
    'INTERNAL_ERROR','DRIVER_ERROR','CLUSTER_ERROR','REPOSITORY_CHECKOUT_FAILED','INVALID_CLUSTER_REQUEST',
    'WORKSPACE_RUN_LIMIT_EXCEEDED','FEATURE_DISABLED','CLUSTER_REQUEST_LIMIT_EXCEEDED','INVALID_RUN_CONFIGURATION',
    'LIBRARY_INSTALLATION_ERROR','MAX_CONCURRENT_RUNS_EXCEEDED','MAX_JOB_QUEUE_SIZE_EXCEEDED',
    'MAX_SPARK_CONTEXTS_EXCEEDED','RESOURCE_NOT_FOUND','RUN_EXECUTION_ERROR','STORAGE_ACCESS_ERROR','UNAUTHORIZED_ERROR'))
_TERMINATION_TYPES = frozenset(('SUCCESS','INTERNAL_ERROR','CLIENT_ERROR','CLOUD_FAILURE'))


def _terminal_content(value):
    """Strict terminal vocabulary for failure reconciliation, never a release grant."""
    state,status=value.get('state'),value.get('status')
    if 'state' in value:
        if not isinstance(state,dict) or state.get('life_cycle_state') not in ('TERMINATED','SKIPPED','INTERNAL_ERROR'):
            raise ContractError('failed workflow requires every supplied state terminal')
        result=state.get('result_state')
        if result not in _FAILED_RESULTS | {'SUCCESS'} and not (
            state['life_cycle_state'] in ('SKIPPED','INTERNAL_ERROR') and result is None):
            raise ContractError('unreviewed terminal workflow result')
        if state['life_cycle_state']!='TERMINATED' and result=='SUCCESS':
            raise ContractError('skipped/error workflow cannot report success')
    if 'status' in value:
        if not isinstance(status,dict) or status.get('state')!='TERMINATED':
            raise ContractError('failed workflow requires every supplied status terminal')
        details=status.get('termination_details')
        if not isinstance(details,dict) or details.get('code') not in _TERMINATION_CODES or details.get('type') not in _TERMINATION_TYPES:
            raise ContractError('unreviewed terminal workflow code/type')
        if details['code']=='SUCCESS' and details['type']!='SUCCESS':
            raise ContractError('inconsistent terminal workflow success type')
    if not ('state' in value or 'status' in value):raise ContractError('terminal workflow status required')


def _cancelled_content(value,failed):
    state=value.get('state')
    if isinstance(state,dict):
        flag=state.get('user_cancelled_or_timedout',False)
        if type(flag) is not bool or (flag and not failed):
            raise ContractError('cancelled/timedout workflow refused outside terminal failure reconciliation')


def inspect_workflow_run_content(*,release,binding,parent_run_id,remote,task_run_id=None,selected_kind="dbt"):
    """Fully retrieved original workflow; terminal failure never hydrates/writes/releases.

    Unstarted PENDING/BLOCKED/QUEUED tasks may omit task run/attempt/resolved values;
    never invent those identities. Started tasks and successful predecessors must
    have unique bounded ids, original attempts and exact resolved CLI. Exact full
    structural graph is required even for not-yet-started tasks. Running/successful
    descendants require successful original ancestors. No repair/retry; no write grant.
    """
    if selected_kind not in ('dbt','schema') or (task_run_id is None and selected_kind!='dbt'):
        raise ContractError('explicit selected workflow task kind required')
    if not isinstance(release,WorkflowRelease) or not isinstance(binding,JobBinding) or (
        binding.region,binding.workspace_id,binding.job_id,binding.release_digest,binding.target_tables)!=(
        release.region,release.workspace_id,release.job_id,release.digest,release.targets):
        raise ContractError('complete independently fixed workflow binding required')
    if not _bounded(parent_run_id) or (task_run_id is not None and (not _bounded(task_run_id) or parent_run_id==task_run_id)):
        raise ContractError('distinct bounded actual parent/task ids required')
    parent_outcome=inspect_outcome(remote,RunRecord(binding,parent_run_id,'SUBMITTED'),binding)
    failed = parent_outcome == 'FAILED' and task_run_id is None
    if parent_outcome not in ('ACTIVE','REMOTE_SUCCEEDED') and not failed:
        raise ContractError('original active or successful workflow parent content required')
    if failed: _terminal_content(remote)
    if parent_outcome=='ACTIVE' and isinstance(remote.get('status'),dict) and remote['status'].get('termination_details'):
        raise ContractError('active workflow parent cannot have termination details')
    if task_run_id is not None and (parent_outcome!='ACTIVE' or any(
        remote[field].get('life_cycle_state' if field=='state' else 'state')!='RUNNING'
        for field in ('state','status') if field in remote)):
        raise ContractError('actual parent must be RUNNING for task hydration')
    if (type(remote.get('attempt_number')) is not int or remote['attempt_number']!=0 or
        type(remote.get('original_attempt_run_id')) is not int or remote['original_attempt_run_id']!=parent_run_id or
        remote.get('run_type')!='JOB_RUN' or 'repair_history' not in remote or
        remote['repair_history'] not in ([],[{'type':'ORIGINAL'}])):
        raise ContractError('complete original workflow history; no repair/retry')
    git=dict(git_url=release.git_url,git_provider=release.git_provider,git_commit=release.git_commit,
             git_snapshot=dict(used_commit=release.git_commit))
    if canonical(remote.get('git_source'))!=canonical(git):raise ContractError('fixed actual workflow Git snapshot required')
    if remote.get('trigger')!='ONE_TIME' or any(k in remote for k in ('schedule','trigger_info','overriding_parameters','iterations')):
        raise ContractError('unreviewed workflow trigger/override refused')
    _cancelled_content(remote,failed)
    expected={t['task_key']:t for t in release.tasks()};tasks=remote.get('tasks')
    if not isinstance(tasks,list) or len(tasks)!=len(expected):raise ContractError('complete workflow task graph required')
    observed={};ids={parent_run_id};outcomes={};selected=None
    for task in tasks:
        if not isinstance(task,dict):raise ContractError('workflow task object required')
        key=task.get('task_key')
        if not isinstance(key,str) or key not in expected or key in observed:raise ContractError('foreign/missing/duplicate workflow task key')
        observed[key]=task;spec=expected[key];kind='spark_python_task' if key=='schema_evolve' else 'dbt_task'
        if any(k.endswith('_task') and k!=kind for k in task) or any(k in task for k in ('git_source','new_cluster','job_cluster_key','environment_key')):
            raise ContractError('alternate workflow task/source/compute override refused')
        for field in (kind,'existing_cluster_id','timeout_seconds','run_if'):
            if canonical(task.get(field))!=canonical(spec[field]):raise ContractError('exact workflow task '+field+' required')
        for field in ('depends_on','libraries'):
            if canonical(task.get(field,[]))!=canonical(spec.get(field,[])):raise ContractError('exact workflow graph/libraries required')
        if task.get('disabled',False) is not False:raise ContractError('disabled workflow task refused')
        if 'cluster_instance' in task and (not isinstance(task['cluster_instance'],dict) or
            task['cluster_instance'].get('cluster_id')!=spec['existing_cluster_id']):
            raise ContractError('actual workflow cluster mismatch')
        state=task.get('state');status=task.get('status')
        _cancelled_content(task,failed)
        if failed: _terminal_content(task)
        run=task.get('run_id')
        if run is None:
            if failed:
                # A skipped dependency has no execution identity. Do not invent
                # ids/CLI/attempts to force a failed Job to look complete.
                legacy=isinstance(state,dict) and state.get('life_cycle_state') in ('SKIPPED','TERMINATED') and state.get('result_state') in ('EXCLUDED','UPSTREAM_FAILED','UPSTREAM_CANCELED','MAXIMUM_CONCURRENT_RUNS_REACHED')
                preferred=isinstance(status,dict) and status.get('termination_details',{}).get('code')=='SKIPPED'
                if (('state' in task and not legacy) or ('status' in task and not preferred) or not (legacy or preferred) or
                    'resolved_values' in task or 'attempt_number' in task):
                    raise ContractError('terminal unexecuted workflow task requires skipped content without invented identity')
                outcomes[key]='UNEXECUTED_FAILED';continue
            # A not-yet-started task is not evidence about any actual run id.
            legacy=isinstance(state,dict) and state.get('life_cycle_state') in ('PENDING','BLOCKED','QUEUED') and state.get('result_state') is None
            preferred=isinstance(status,dict) and status.get('state') in ('PENDING','BLOCKED','QUEUED') and not status.get('termination_details')
            if (('state' in task and not legacy) or ('status' in task and not preferred) or
                not (legacy or preferred) or 'resolved_values' in task or 'attempt_number' in task):
                raise ContractError('unstarted workflow task may only have pending state without invented identity')
            outcomes[key]='UNSTARTED';continue
        if not _bounded(run) or run in ids:raise ContractError('unique bounded actual workflow task ids required')
        ids.add(run)
        if type(task.get('attempt_number')) is not int or task['attempt_number']!=0:raise ContractError('original task attempt required')
        outcome=inspect_outcome(dict(run_id=run,job_id=binding.job_id,job_parameters=binding.job_parameters(),
            **{k:task[k] for k in ('state','status') if k in task}),RunRecord(binding,run,'SUBMITTED'),binding)
        if outcome=='FAILED' and not failed:raise ContractError('failed/skipped workflow task refused')
        if isinstance(status,dict) and outcome=='ACTIVE' and status.get('termination_details'):
            raise ContractError('active workflow task cannot have termination details')
        if kind=='spark_python_task':
            resolved={kind:dict(parameters=[canonical(binding.job_parameters()),'--job-run-id',str(parent_run_id),'--task-run-id',str(run)])}
        else:
            _,model=release.source_for_task(key)
            values=dict(binding.job_parameters(),cdc_load_model=model,cdc_parent_run_id=str(parent_run_id),cdc_task_run_id=str(run))
            payload=canonical(values).replace("'", "'\"'\"'")
            command='dbt build --select '+model+' --indirect-selection eager --vars '+"'"+payload+"'"
            resolved={kind:dict(commands=[command])}
        if canonical(task.get('resolved_values'))!=canonical(resolved):raise ContractError('exact resolved actual workflow task CLI required')
        outcomes[key]=outcome
        if run==task_run_id:
            selected=key
            running=(('state' not in task or isinstance(state,dict) and state.get('life_cycle_state')=='RUNNING') and
                ('status' not in task or isinstance(status,dict) and status.get('state')=='RUNNING'))
            if outcome!='ACTIVE' or not running:raise ContractError('selected actual task must be RUNNING')
    if parent_outcome=='REMOTE_SUCCEEDED' and any(outcome!='REMOTE_SUCCEEDED' for outcome in outcomes.values()):
        raise ContractError('successful parent requires all original tasks successful')
    # Validate the graph independently of task selection. A whole-run poll must
    # not accept a descendant already RUNNING/TERMINATING or successful while
    # any original predecessor is pending/running. Allocated-but-queued task ids
    # are not execution evidence and may legitimately precede dependencies.
    for key, task in observed.items():
        skipped = (isinstance(task.get('state'),dict) and task['state'].get('result_state') in
            ('EXCLUDED','UPSTREAM_FAILED','UPSTREAM_CANCELED','MAXIMUM_CONCURRENT_RUNS_REACHED')) or (
            isinstance(task.get('status'),dict) and task['status'].get('termination_details',{}).get('code')=='SKIPPED')
        executing = outcomes[key] == 'REMOTE_SUCCEEDED' or (outcomes[key] == 'FAILED' and not skipped) or any(
            isinstance(task.get(field), dict) and task[field].get(lifecycle) in ('RUNNING', 'TERMINATING')
            for field, lifecycle in (('state', 'life_cycle_state'), ('status', 'state')))
        if executing:
            ancestors = set(); pending = [d['task_key'] for d in expected[key].get('depends_on', [])]
            while pending:
                predecessor = pending.pop()
                if predecessor in ancestors: continue
                ancestors.add(predecessor)
                pending.extend(d['task_key'] for d in expected[predecessor].get('depends_on', []))
            if any(outcomes[predecessor] != 'REMOTE_SUCCEEDED' for predecessor in ancestors):
                raise ContractError('all fixed predecessor tasks must have successful original content')
    if task_run_id is None:
        return dict(scope='WORKFLOW_RUN_CONTENT_ONLY_NOT_AUTHORIZATION',outcome=parent_outcome,
            parent_run_id=parent_run_id,binding_sha256=binding.digest,release_sha256=release.digest,
            remote_sha256=sha256(canonical(remote).encode()).hexdigest(),task_outcomes=deepcopy(outcomes))
    if selected is None:raise ContractError('actual task run id absent from complete workflow')
    if selected_kind=='schema':
        if selected!='schema_evolve':raise ContractError('actual running schema task id required; dbt task cannot substitute')
        return dict(scope='RUNNING_SCHEMA_LOOKUP_CONTENT_ONLY_NOT_AUTHORIZATION',task_key=selected,
            sources=[list(source.key) for source in release.sources],targets=list(release.targets),
            parent_run_id=parent_run_id,task_run_id=task_run_id,binding_sha256=binding.digest,
            release_sha256=release.digest,remote_sha256=sha256(canonical(remote).encode()).hexdigest())
    source,model=release.source_for_task(selected)
    ancestors=set();pending=[d['task_key'] for d in expected[selected]['depends_on']]
    while pending:
        key=pending.pop()
        if key in ancestors:continue
        ancestors.add(key);pending.extend(d['task_key'] for d in expected[key].get('depends_on',[]))
    if any(outcomes[key]!='REMOTE_SUCCEEDED' for key in ancestors):
        raise ContractError('all fixed predecessor tasks must have successful original content')
    return dict(scope='RUNNING_TASK_LOOKUP_CONTENT_ONLY_NOT_AUTHORIZATION',task_key=selected,source=list(source.key),model=model,
        parent_run_id=parent_run_id,task_run_id=task_run_id,binding_sha256=binding.digest,release_sha256=release.digest,
        predecessor_task_keys=sorted(ancestors),remote_sha256=sha256(canonical(remote).encode()).hexdigest())


def inspect_running_task_content(*,release,binding,parent_run_id,task_run_id,remote):
    if not _bounded(task_run_id):raise ContractError('bounded actual task id required')
    return inspect_workflow_run_content(release=release,binding=binding,parent_run_id=parent_run_id,
        task_run_id=task_run_id,remote=remote)


def inspect_running_schema_content(*,release,binding,parent_run_id,task_run_id,remote):
    if not _bounded(task_run_id):raise ContractError('bounded actual schema task id required')
    return inspect_workflow_run_content(release=release,binding=binding,parent_run_id=parent_run_id,
        task_run_id=task_run_id,remote=remote,selected_kind='schema')


def read_workflow_context(*,client,release,raw,independent_inputs,parent_run_id,task_run_id):
    """Two explicit read APIs then independent hydration, no registration or writes.

    A real REST transport authenticates through its configured OAuth provider;
    injected transports used in local tests are NOT authenticated evidence. This
    candidate does not authenticate the supplied approved release/input bootstrap.
    """
    if not isinstance(release,WorkflowRelease) or not isinstance(client,DatabricksRestClient):
        raise ContractError('fixed workflow and read-only Databricks REST client required')
    if (client.host,client.workspace_id,client.job_id,client.settings_digest)!=(
        release.databricks_host,release.workspace_id,release.job_id,sha256(canonical(release.settings()).encode()).hexdigest()):
        raise ContractError('REST client differs from fixed workflow host/workspace/job/settings')
    if not isinstance(independent_inputs,dict) or 'frozen' not in independent_inputs:
        raise ContractError('independent fixed workflow load inputs required')
    # All independent content is checked before any REST request; a provisional
    # task key validates all source mappings but never selects runtime scope.
    provisional=release.sources[0].task_key('ods_binlog')
    hydrate_workflow_stage(raw=raw,independent_inputs=independent_inputs,release=release,task_key=provisional,
                          run_id=parent_run_id,task_run_id=task_run_id)
    settings=client.inspect_settings()
    if canonical(settings)!=canonical(release.settings()):raise ContractError('exact fixed live workflow settings required')
    remote=client.inspect(parent_run_id,include_history=True,include_resolved_values=True)
    proof=inspect_running_task_content(release=release,binding=independent_inputs['frozen'].binding,
        parent_run_id=parent_run_id,task_run_id=task_run_id,remote=remote)
    hydrate_workflow_stage(raw=raw,independent_inputs=independent_inputs,release=release,task_key=proof['task_key'],
                          run_id=parent_run_id,task_run_id=task_run_id)
    return deepcopy(dict(raw=raw,independent_inputs=independent_inputs,workflow_release=release,task_key=proof['task_key']))
