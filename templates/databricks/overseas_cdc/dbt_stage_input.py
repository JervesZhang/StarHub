"""Single dbt stage CONTENT hydration/prewrite bridge; NOT installed adapter/auth.

Never load caller SQL, grant a baseline, enable Cloud, or execute a statement.
Independent observations must still be authenticated by the deployment boundary.
Bundled cdc_remote_prewrite remains UNWIRED and refuses every materialization.
"""
from copy import deepcopy
from .contracts import ContractError
from .dbt_load_plan import validate_load_plan
from .dbt_release import DbtTaskRelease
from .remote_jobs import canonical
from .remote_release import RemoteWriteGuard

# Exact reviewed model wrappers, not SQL suffix/substring authorization. A model
# change must update these constants and real dbt compile regression together.
MODEL_PREFIXES = {
    'ods_binlog': '-- Generated exact-file Parquet UNION ALL or a typed WHERE false select for zero files.\n\n'
                  '-- Preserve EVERY CDC event. No source-PK deduplication at this layer.\n\n',
    'ods_warehouse': '-- ODS (数仓), previously named DWD. Keep delete tombstones to reject late resurrection.\n\n'
                     '-- Full-history rebuild also removes state contributed by a corrected/empty old hour.\n\n',
}


def validate_compiled_model(model, compiled_sql, select_sql):
    """Only surrounding whitespace is harmless; preserve ALL interior SQL bytes."""
    if (not isinstance(model, str) or model not in MODEL_PREFIXES or not isinstance(compiled_sql, str) or
            not isinstance(select_sql, str) or not select_sql or select_sql != select_sql.strip() or
            compiled_sql.strip() != MODEL_PREFIXES[model] + select_sql):
        raise ContractError('complete compiled dbt SQL differs from exact reviewed model and stage')


def hydrate_stage(*, raw, independent_inputs, release, source_table, run_id, task_run_id):
    """Rebuild every call from detached independent inputs; no grant/cache/CLI SQL."""
    if not isinstance(independent_inputs, dict) or set(independent_inputs) != {
            'frozen', 'directories', 'footers', 'physical_targets', 'expected_runtime'}:
        raise ContractError('complete independently fixed load inputs required')
    if not isinstance(release, DbtTaskRelease) or not isinstance(source_table, str):
        raise ContractError('fixed scoped dbt release/source required')
    plan = validate_load_plan(raw, **independent_inputs)
    frozen = independent_inputs['frozen']
    # Validate release/run/catalog identities even before selecting a single stage.
    release.commands(frozen.binding, run_id, task_run_id)
    stages = [stage for stage in plan['stages']
              if stage['source_table'] == source_table and stage['model'] == release.model]
    if len(stages) != 1:
        raise ContractError('exactly one fixed source/model stage required')
    stage = deepcopy(stages[0])
    variables = dict(frozen.binding.job_parameters(), **stage['variables'],
                     cdc_parent_run_id=str(run_id), cdc_task_run_id=str(task_run_id))
    if variables['cdc_full_history_confirmed'] is not False:
        raise ContractError('content candidate cannot certify full-history baseline')
    return {'scope': 'SINGLE_DBT_STAGE_CONTENT_ONLY_NOT_AUTHORIZATION',
            'stage': stage, 'variables': variables}


def check_stage_prewrite(*, raw, independent_inputs, guard, source_table, run_id,
                         task_run_id, actual_variables, compiled_sql, target_relation):
    """Read-only check EVERY call; never substitutes for installed trusted hook.

    target_relation is the adapter-rendered fully qualified backtick relation.
    It is content here, not an authenticated physical/managed-table observation.
    """
    if not isinstance(guard, RemoteWriteGuard):
        raise ContractError('complete remote write guard content candidate required')
    hydrated = hydrate_stage(raw=raw, independent_inputs=independent_inputs,
                             release=guard.release, source_table=source_table,
                             run_id=run_id, task_run_id=task_run_id)
    frozen = independent_inputs['frozen']
    if (guard.request != frozen.request or guard.directories is None or
            tuple(guard.directories) != tuple(independent_inputs['directories'])):
        raise ContractError('remote guard differs from independently fixed stage context')
    # Canonical JSON comparison rejects 0 == False and extra self-issued flags.
    try:
        match = isinstance(actual_variables, dict) and canonical(actual_variables) == canonical(hydrated['variables'])
    except (TypeError, ValueError, OverflowError):
        match = False
    if not match:
        raise ContractError('complete actual dbt vars differ from independently rebuilt stage')
    stage = hydrated['stage']
    relation = '.'.join('`' + part + '`' for part in stage['target_table'].split('.'))
    if target_relation != relation:
        raise ContractError('actual dbt relation differs from fixed physical stage')
    validate_compiled_model(stage['model'], compiled_sql, stage['variables']['cdc_select_sql'])
    checked = guard.check(binding=frozen.binding, run_id=run_id, task_run_id=task_run_id,
                          config_bytes=frozen.config_bytes, readiness_bytes=frozen.readiness_bytes,
                          schema_bytes=frozen.schema_bytes)
    return {'scope': 'SCOPED_DBT_CONTENT_AND_REMOTE_CHECK_ONLY_NOT_WRITE_AUTHORIZATION',
            'source_table': source_table, 'model': stage['model'], 'target_relation': relation,
            'binding_sha256': frozen.binding.digest, 'remote_check': deepcopy(checked)}
