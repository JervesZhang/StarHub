"""Actual available dbt methods; runtime factory UNWIRED, no write grant path.

The installed plugin is distinct from stock Databricks. CLI only supplies fixed
identities; no dynamic import, approved flag, receipt, SQL, target or backend.
Production authentication/physical fencing must be independently implemented.
Even successful cooperative checks below ALWAYS refuse writing in this candidate.
"""
from dataclasses import dataclass
from dbt.adapters.base.meta import available
from dbt.adapters.databricks.impl import DatabricksAdapter
from dbt.adapters.databricks.credentials import DatabricksCredentials
from dbt.adapters.databricks.connections import DatabricksConnectionManager
from overseas_cdc.contracts import ContractError
from overseas_cdc.dbt_release import PARAMETERS
from overseas_cdc.dbt_stage_input import hydrate_stage, check_stage_prewrite
from overseas_cdc.remote_jobs import canonical
from overseas_cdc.remote_release import RemoteWriteGuard
from overseas_cdc.dbt_adapter_runtime import services
from job_workflow_candidate.stage_input import hydrate_workflow_stage, check_workflow_stage_content


@dataclass
class CdcCandidateCredentials(DatabricksCredentials):
    @property
    def type(self):
        return 'overseas_cdc_candidate'


class CdcCandidateConnectionManager(DatabricksConnectionManager):
    TYPE = 'overseas_cdc_candidate'


def fixed_cli(values):
    expected = {*PARAMETERS, 'cdc_load_model', 'cdc_parent_run_id', 'cdc_task_run_id'}
    if not isinstance(values, dict) or set(values) != expected:
        raise ContractError('exact fixed CLI identities only; no SQL/target/approval/backend')
    if any(not isinstance(v, str) or not v or len(v) > 256 for v in values.values()):
        raise ContractError('bounded fixed string CLI identities required')
    ids = []
    for name in ('cdc_parent_run_id', 'cdc_task_run_id'):
        text = values[name]
        if not text.isascii() or not text.isdigit() or str(int(text)) != text or not 1 <= int(text) <= 2**63-1:
            raise ContractError('canonical positive bounded run/task identities required')
        ids.append(int(text))
    if ids[0] == ids[1] or values['cdc_load_model'] not in ('ods_binlog', 'ods_warehouse'):
        raise ContractError('distinct run/task and scoped CDC model required')
    return dict(values), ids[0], ids[1]


def workflow_context(context):
    return isinstance(context, dict) and set(context) == {'raw','independent_inputs','workflow_release','task_key'}


def workflow_inputs(context, run_id, task_run_id):
    return dict(raw=context['raw'],independent_inputs=context['independent_inputs'],
                release=context['workflow_release'],task_key=context['task_key'],run_id=run_id,task_run_id=task_run_id)


def prepared(context, cli, run_id, task_run_id):
    # The registry contract is not an approval receipt. Validate all candidate
    # contents again even after independently supplied runtime lookup.
    if workflow_context(context):
        hydrated = hydrate_workflow_stage(**workflow_inputs(context, run_id, task_run_id))
        wanted = {k: hydrated['variables'][k] for k in cli}
        if canonical(wanted) != canonical(cli):
            raise ContractError('CLI identities differ from independently scoped workflow stage')
        return hydrated
    if not isinstance(context, dict) or set(context) != {'raw', 'independent_inputs', 'guard', 'source_table'}:
        raise ContractError('complete independently fixed adapter context required')
    if not isinstance(context['guard'], RemoteWriteGuard):
        raise ContractError('complete independent remote guard required')
    hydrated = hydrate_stage(raw=context['raw'], independent_inputs=context['independent_inputs'],
                             release=context['guard'].release, source_table=context['source_table'],
                             run_id=run_id, task_run_id=task_run_id)
    wanted = {k: hydrated['variables'][k] for k in cli}
    if canonical(wanted) != canonical(cli):
        raise ContractError('CLI identities differ from independently hydrated stage')
    return hydrated


class CdcCandidateAdapter(DatabricksAdapter):
    ConnectionManager = CdcCandidateConnectionManager

    @available
    def cdc_hydrate_stage(self, cli_variables):
        cli, run_id, task_run_id = fixed_cli(cli_variables)
        # No self._runtime setter, env selection, monkeypatch of stock adapter,
        # or caller-provided backend. Default services raises before any I/O.
        with services(cli) as context:
            return prepared(context, cli, run_id, task_run_id)['variables']

    @available
    def cdc_prewrite_content(self, cli_variables, actual_variables, target_relation, compiled_sql):
        cli, run_id, task_run_id = fixed_cli(cli_variables)
        with services(cli) as context:
            prepared(context, cli, run_id, task_run_id)
            if workflow_context(context):
                check_workflow_stage_content(**workflow_inputs(context, run_id, task_run_id),
                    actual_variables=actual_variables, target_relation=target_relation, compiled_sql=compiled_sql)
                # No multi-workflow live guard/lease/baseline authority yet. A valid
                # content bridge MUST NOT fall through into a SQL writer.
                raise ContractError('CDC adapter write authorization UNWIRED; workflow content cannot authorize Delta write')
            check_stage_prewrite(raw=context['raw'], independent_inputs=context['independent_inputs'],
                                 guard=context['guard'], source_table=context['source_table'],
                                 run_id=run_id, task_run_id=task_run_id, actual_variables=actual_variables,
                                 target_relation=target_relation, compiled_sql=compiled_sql)
        # Content/API/lease checks are NOT schema/barrier/freeze/commit authority.
        raise ContractError('CDC adapter write authorization UNWIRED; cooperative content cannot authorize Delta write')
