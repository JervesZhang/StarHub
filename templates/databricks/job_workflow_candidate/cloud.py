"""Explicit WorkflowRelease hourly orchestration candidate; NOT deployed/approved.

Persistent slots/leases and fixed entire source map, no local dbt, no Manager
readiness. Whole original GetRun content is checked before accepting remote
success. Not authentication, task quality, commits, baseline or publication.
Default runtime services remains UNWIRED; never auto-fallback to legacy release.
"""
from hashlib import sha256
from overseas_cdc.contracts import ContractError
from overseas_cdc.remote_jobs import canonical,JobBinding
from overseas_cdc.schema_input import configured_tables
from overseas_cdc.cloud_schedule import RemoteHourlyController
from overseas_cdc.databricks_rest import DatabricksRestClient
from .release import WorkflowRelease
from .read_context import inspect_workflow_run_content


def validate_workflow_mapping(release,config_bytes,target_tables):
    if not isinstance(release,WorkflowRelease) or target_tables!=release.targets:
        raise ContractError('complete fixed workflow release/target scope required')
    config,entries=configured_tables(config_bytes,target_tables)
    actual={(config['instance'],config['database'],name):(row['ods_table'],row['dwd_table'])
        for name,row in entries.items()}
    expected={source.key:(source.ods_target,source.warehouse_target) for source in release.sources}
    if actual!=expected:raise ContractError('entire workflow source-to-two-target mapping differs from fixed config')


class WorkflowReadClient:
    """Bounded read/submit bridge, not a live auth or SQL authorization certificate."""
    def __init__(self,*,client,release,binding):
        if not isinstance(client,DatabricksRestClient) or not isinstance(release,WorkflowRelease):
            raise ContractError('fixed workflow REST client required')
        if (client.host,client.workspace_id,client.job_id,client.settings_digest)!=(
            release.databricks_host,release.workspace_id,release.job_id,sha256(canonical(release.settings()).encode()).hexdigest()):
            raise ContractError('workflow REST host/workspace/job/settings mismatch')
        if not isinstance(binding,JobBinding) or (binding.region,binding.workspace_id,binding.job_id,binding.release_digest,binding.target_tables)!=(
            release.region,release.workspace_id,release.job_id,release.digest,release.targets):
            raise ContractError('complete workflow run binding required')
        self.client,self.release,self.binding=client,release,binding

    def submit(self,*,job_id,idempotency_token,job_parameters):
        if (job_id,idempotency_token,job_parameters)!=(self.binding.job_id,self.binding.token,self.binding.job_parameters()):
            raise ContractError('fixed original workflow submission required')
        return self.client.submit(job_id=job_id,idempotency_token=idempotency_token,job_parameters=job_parameters)

    def inspect(self,run_id,*,include_history,include_resolved_values):
        if include_history is not True or include_resolved_values is not True:
            raise ContractError('complete workflow original history/resolved required')
        settings=self.client.inspect_settings()
        if canonical(settings)!=canonical(self.release.settings()):raise ContractError('fixed workflow settings content mismatch')
        remote=self.client.inspect(run_id,include_history=True,include_resolved_values=True)
        inspect_workflow_run_content(release=self.release,binding=self.binding,parent_run_id=run_id,remote=remote)
        return remote


class WorkflowHourlyController(RemoteHourlyController):
    """Explicit multi-source preferred Job dbt Task path, no writer/publication."""
    def _validate_release(self,release):
        if not isinstance(release,WorkflowRelease):raise ContractError('fixed multi-source WorkflowRelease required; no legacy fallback')

    def _binding(self,request,readiness_digest,schema_digest):
        validate_workflow_mapping(self.release,self.config_bytes,self.target_tables)
        return super()._binding(request,readiness_digest,schema_digest)

    def _client_for_plan(self,plan):
        return WorkflowReadClient(client=self.client,release=self.release,binding=plan.binding)
