"""Fail-closed dbt artifact content verifier candidate; no Cloud downloader here.

The caller must retrieve artifacts using the individual dbt task run id, authenticate
the API and preserve immutable bytes in regional storage. Local files or a caller's
boolean are NOT production evidence. This verifies content only, never deployment.
"""
from __future__ import annotations
from dataclasses import dataclass
from hashlib import sha256
import json
import math
from uuid import UUID
from .contracts import ContractError
from .remote_jobs import JobBinding, canonical


@dataclass(frozen=True)
class DbtArtifactBinding:
    binding: JobBinding
    parent_run_id: int
    dbt_task_run_id: int
    task_key: str
    required_models: tuple[str,...]
    required_tests: tuple[str,...]

    def __post_init__(self):
        if not isinstance(self.binding,JobBinding):raise ContractError('fixed Job binding required')
        if any(type(v) is not int or v<1 for v in (self.parent_run_id,self.dbt_task_run_id)):
            raise ContractError('parent and individual dbt task run ids required')
        if self.parent_run_id==self.dbt_task_run_id:raise ContractError('individual dbt task id required, not parent id')
        if not isinstance(self.task_key,str) or not self.task_key.strip():raise ContractError('approved task key required')
        for values,prefix in [(self.required_models,'model.'),(self.required_tests,'test.')]:
            if not isinstance(values,tuple) or not values or any(not isinstance(v,str) for v in values) or len(set(values))!=len(values):
                raise ContractError('nonempty unique approved model/test node sets required')
            if any(not isinstance(v,str) or not v.startswith(prefix) or len(v.split('.'))<3 for v in values):
                raise ContractError('invalid approved model/test unique id')


def parse_artifact(raw):
    if not isinstance(raw,bytes) or not raw:raise ContractError('immutable artifact bytes required')
    def pairs(items):
        result={}
        for key,value in items:
            if key in result:raise ContractError('duplicate artifact JSON key')
            result[key]=value
        return result
    def finite_float(text):
        value=float(text)
        if not math.isfinite(value):raise ContractError('nonfinite artifact JSON number')
        return value
    try:
        value=json.loads(raw.decode('utf-8'),object_pairs_hook=pairs,parse_float=finite_float,
                         parse_constant=lambda _:(_ for _ in ()).throw(ContractError('nonfinite artifact JSON')))
    except (ValueError,UnicodeError):
        raise ContractError('invalid dbt artifact JSON') from None
    if not isinstance(value,dict):raise ContractError('dbt artifact must be object')
    return value


def metadata(value,name):
    meta=value.get('metadata')
    if not isinstance(meta,dict):raise ContractError('dbt artifact metadata missing')
    invocation=meta.get('invocation_id')
    try:UUID(invocation)
    except (TypeError,ValueError,AttributeError):raise ContractError('valid dbt invocation id required') from None
    version=meta.get('dbt_version');schema=meta.get('dbt_schema_version')
    # Candidate parser is tested against this exact artifact contract (dbt 1.10.x).
    # New artifact schemas require explicit review, not a substring/host-only check.
    supported={'manifest':'https://schemas.getdbt.com/dbt/manifest/v12.json',
               'run-results':'https://schemas.getdbt.com/dbt/run-results/v6.json'}
    if not isinstance(version,str) or not version or name not in supported or schema!=supported[name]:
        raise ContractError('supported exact dbt artifact version/schema metadata required')
    return meta


def verify_dbt_artifact_content(scope,manifest_bytes,results_bytes):
    """Return deterministic content proof. NOT authenticated cloud receipt validation.

    Candidate requires one blocking dbt build producing matching manifest and
    run_results, with an exact approved set of model/test nodes; use actual adapter
    P0 to confirm the invocation behavior. Missing/empty/skip/warn is never PASS.
    """
    if not isinstance(scope,DbtArtifactBinding):raise ContractError('fixed artifact binding required')
    mm=verify_build_content(scope.binding.target_tables,scope.required_models,scope.required_tests,
                            manifest_bytes,results_bytes)
    payload=dict(binding_digest=scope.binding.digest,parent_run_id=scope.parent_run_id,
                 dbt_task_run_id=scope.dbt_task_run_id,task_key=scope.task_key,
                 invocation_id=mm['invocation_id'],dbt_version=mm['dbt_version'],
                 required_models=sorted(scope.required_models),required_tests=sorted(scope.required_tests),
                 manifest_sha256=sha256(manifest_bytes).hexdigest(),results_sha256=sha256(results_bytes).hexdigest())
    return dict(payload,content_proof_sha256=sha256(canonical(payload).encode()).hexdigest(),
                scope='CONTENT_ONLY_NOT_AUTHENTICATED_CLOUD_EVIDENCE')


LOCAL_MODELS = {
    'ods_binlog': ('ods_hour_contract','ods_event_contract'),
    'ods_warehouse': ('warehouse_key_contract','warehouse_event_contract'),
}


def verify_build_content(target_tables,required_models,required_tests,manifest_bytes,results_bytes):
    manifest=parse_artifact(manifest_bytes);results=parse_artifact(results_bytes)
    mm=metadata(manifest,'manifest');rm=metadata(results,'run-results')
    if mm['invocation_id']!=rm['invocation_id'] or mm['dbt_version']!=rm['dbt_version']:
        raise ContractError('mixed dbt invocations/versions')
    nodes=manifest.get('nodes');entries=results.get('results');args=results.get('args')
    if not isinstance(nodes,dict) or not isinstance(entries,list) or not entries:
        raise ContractError('manifest nodes/nonempty run results required')
    if not isinstance(args,dict) or args.get('which')!='build':
        raise ContractError('blocking dbt build required; compile/run alone is not quality evidence')
    expected=set(required_models+required_tests);seen=set();physical=set();tested=set()
    for entry in entries:
        if not isinstance(entry,dict):raise ContractError('invalid dbt result entry')
        node_id=entry.get('unique_id')
        if not isinstance(node_id,str) or node_id in seen or node_id not in expected:
            raise ContractError('duplicate/unapproved dbt node result')
        seen.add(node_id);node=nodes.get(node_id)
        resource='model' if node_id in required_models else 'test'
        if not isinstance(node,dict) or node.get('unique_id')!=node_id or node.get('resource_type')!=resource:
            raise ContractError('result/manifest node identity mismatch')
        if resource=='model':
            parts=[node.get(k) for k in ('database','schema','alias')]
            if any(not isinstance(p,str) or not p for p in parts):
                raise ContractError('resolved model catalog/schema/alias required')
            target='.'.join(parts).lower()
            if target not in target_tables or target in physical:
                raise ContractError('model physical target mismatch/duplicate')
            physical.add(target)
        else:
            dependencies=node.get('depends_on')
            dependencies=dependencies.get('nodes') if isinstance(dependencies,dict) else None
            if not isinstance(dependencies,list) or any(not isinstance(n,str) for n in dependencies):
                raise ContractError('quality test model dependencies required')
            models={n for n in dependencies if n.startswith('model.')}
            if not models or not models.issubset(required_models):
                raise ContractError('quality test must depend on approved loaded model(s)')
            tested.update(models)
        if entry.get('status')!=('success' if resource=='model' else 'pass'):
            raise ContractError('dbt error/fail/skip/warn is blocking')
        if resource=='test' and (type(entry.get('failures')) is not int or entry['failures']!=0):
            raise ContractError('dbt tests require zero failures')
    if seen!=expected:raise ContractError('missing approved dbt model/test result')
    if tested!=set(required_models):raise ContractError('loaded model missing blocking quality tests')
    return mm


def verify_local_build_content(target_table,model,manifest_bytes,results_bytes):
    # Content-only prototype: no invented Cloud parent/task/workspace identities.
    if model not in LOCAL_MODELS: raise ContractError('approved local dbt model required')
    from .contracts import table
    table(target_table)
    models=('model.databricks_cdc.'+model,)
    tests=tuple('test.databricks_cdc.'+name for name in LOCAL_MODELS[model])
    meta=verify_build_content((target_table.lower(),),models,tests,manifest_bytes,results_bytes)
    proof=dict(target_table=target_table.lower(),model=model,required_tests=tests,
               invocation_id=meta['invocation_id'],dbt_version=meta['dbt_version'],
               manifest_sha256=sha256(manifest_bytes).hexdigest(),results_sha256=sha256(results_bytes).hexdigest())
    return dict(proof,content_proof_sha256=sha256(canonical(proof).encode()).hexdigest(),
                scope='LOCAL_CONTENT_ONLY_NOT_AUTHENTICATED_CLOUD_EVIDENCE')
