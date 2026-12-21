"""Multi-source task-to-model CONTENT bridge; no live authority or write path.

Task key must come from an independent runtime's actual task-run lookup, NEVER
from CLI source/target/SQL vars. Default runtime still raises UNWIRED. Exact
content validation does not authenticate that runtime, inputs or observations.
"""
from copy import deepcopy
from overseas_cdc.contracts import ContractError
from overseas_cdc.dbt_load_plan import validate_load_plan
from overseas_cdc.dbt_stage_input import validate_compiled_model
from overseas_cdc.remote_jobs import canonical
from overseas_cdc.schema_input import configured_tables
from .release import WorkflowRelease


def hydrate_workflow_stage(*,raw,independent_inputs,release,task_key,run_id,task_run_id):
    if not isinstance(release,WorkflowRelease):raise ContractError('fixed workflow release required')
    if any(type(v) is not int or not 1<=v<=2**63-1 for v in (run_id,task_run_id)) or run_id==task_run_id:
        raise ContractError('distinct bounded actual workflow run/task ids required')
    if not isinstance(independent_inputs,dict) or set(independent_inputs)!={'frozen','directories','footers','physical_targets','expected_runtime'}:
        raise ContractError('complete independently fixed workflow load inputs required')
    plan=validate_load_plan(raw,**independent_inputs)
    frozen=independent_inputs['frozen'];binding=frozen.binding
    if (binding.region,binding.workspace_id,binding.job_id,binding.release_digest,binding.target_tables)!=(
            release.region,release.workspace_id,release.job_id,release.digest,release.targets):
        raise ContractError('complete load inputs differ from workflow binding')
    config,entries=configured_tables(frozen.config_bytes,binding.target_tables)
    wanted={(config['instance'],config['database'],name):(entry['ods_table'],entry['dwd_table']) for name,entry in entries.items()}
    actual={source.key:(source.ods_target,source.warehouse_target) for source in release.sources}
    if canonical(sorted(wanted.items()))!=canonical(sorted(actual.items())):
        raise ContractError('entire fixed workflow source/target mapping differs from load configuration')
    source,model=release.source_for_task(task_key)
    stages=[s for s in plan['stages'] if s['source_table']==source.source_table and s['model']==model]
    if len(stages)!=1:raise ContractError('exactly one independently scoped workflow model stage required')
    stage=deepcopy(stages[0]);target=source.ods_target if model=='ods_binlog' else source.warehouse_target
    if stage['target_table']!=target or stage['variables']['cdc_target_table']!=target:
        raise ContractError('workflow stage differs from independently fixed physical target')
    variables=dict(binding.job_parameters(),**stage['variables'],cdc_parent_run_id=str(run_id),cdc_task_run_id=str(task_run_id))
    if variables['cdc_full_history_confirmed'] is not False:raise ContractError('workflow content cannot certify baseline')
    return dict(scope='WORKFLOW_STAGE_CONTENT_ONLY_NOT_AUTHORIZATION',stage=stage,variables=variables,
                task_key=task_key,source=list(source.key),release_sha256=release.digest)


def check_workflow_stage_content(*,actual_variables,compiled_sql,target_relation,**inputs):
    hydrated=hydrate_workflow_stage(**inputs)
    try:match=isinstance(actual_variables,dict) and canonical(actual_variables)==canonical(hydrated['variables'])
    except (TypeError,ValueError,OverflowError):match=False
    if not match:raise ContractError('complete actual workflow vars differ from independently rebuilt stage')
    stage=hydrated['stage'];relation='.'.join('`'+p+'`' for p in stage['target_table'].split('.'))
    if target_relation!=relation:raise ContractError('exact scoped workflow relation required')
    validate_compiled_model(stage['model'],compiled_sql,stage['variables']['cdc_select_sql'])
    return dict(scope='WORKFLOW_PREWRITE_CONTENT_ONLY_NEVER_WRITE_PERMISSION',task_key=hydrated['task_key'],
                source=hydrated['source'],target=stage['target_table'])
