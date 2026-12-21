"""Deterministic TWO-STAGE dbt load CONTENT plan; NOT write authorization.

Consume fixed config/readiness/A-V-C content plus detached per-object footer and
physical target observations. Never accept caller SQL or infer globs. Caller must
independently authenticate observations, freeze S3, perform fixed schema evolve,
prove complete ODS history and enforce every prewrite check before deployment.
Warehouse vars deliberately retain full_history_confirmed=False: this module
cannot prove a baseline. No Cloud/controller wiring or publication is provided.
"""
from copy import deepcopy
from hashlib import sha256
import re
from .contracts import ContractError, dtype, ident, table, strict_json
from .cloud_schedule import FrozenPlan, DirectorySpec
from .readiness_input import validate_readiness_input
from .schema_input import validate_schema_input, configured_tables
from .schema_evolve import Snapshot, desired_columns, SYSTEM_COLUMNS, DWD_SYSTEM_COLUMNS
from .loading_sql import parquet_select, empty_select, dwd_current_select, validate_expression
from .remote_jobs import canonical

FORMAT='cdc.dbt_load_content_candidate.v1'


def _digest(raw):
    if not isinstance(raw,bytes):raise ContractError('exact immutable input bytes required')
    return sha256(raw).hexdigest()


def _physical(observation, expected):
    if not isinstance(observation,dict) or set(observation)!={'provider','table_type','columns'}:
        raise ContractError('exact detached physical target observation required')
    if observation['provider']!='delta' or observation['table_type']!='MANAGED':
        raise ContractError('observed UC Delta Managed target required; no external/STG target')
    rows=observation['columns']
    if not isinstance(rows,list) or not rows:raise ContractError('complete physical target column order required')
    names=[];types={}
    for row in rows:
        if not isinstance(row,dict) or set(row)!={'column_name','target_type'}:
            raise ContractError('exact physical column content required')
        name=row['column_name'];ident(name)
        if name.lower() in {n.lower() for n in names} or not isinstance(row['target_type'],str):
            raise ContractError('unique exact physical columns/types required')
        names.append(name);types[name]='ARRAY<STRING>' if row['target_type']=='ARRAY<STRING>' else dtype(row['target_type'])
    wanted={n:('ARRAY<STRING>' if t=='ARRAY<STRING>' else dtype(t)) for n,t in expected}
    if types!=wanted:raise ContractError('physical target differs from fixed additive A/V/C and system columns')
    return names


def _projection(config,columns):
    # Static contract MUST hold for zero-file hours as well as nonempty inputs.
    if type(config.get('source_epoch')) is not int or config['source_epoch']<1:
        raise ContractError('exact positive source epoch required even for empty hours')
    prefix=config.get('source_binlog_prefix')
    if not isinstance(prefix,str) or not re.fullmatch(r'[A-Za-z0-9_.-]+',prefix):
        raise ContractError('explicit safe baseline lineage required even for empty hours')
    if config.get('homogeneous_event_schema_confirmed') is not True:
        raise ContractError('field-presence contract remains required for empty hours')
    expressions=config.get('column_expressions',{})
    if not isinstance(expressions,dict) or set(expressions)-{c['column_name'] for c in columns}:
        raise ContractError('reviewed projection keys must be verified business columns')
    for expression in expressions.values():validate_expression(expression)
    if 'source_row_expression' in config:validate_expression(config['source_row_expression'])


def _ordered(query,names):
    return 'SELECT '+','.join(ident(n) for n in names)+' FROM ('+query+') AS projected'


def build_load_plan(*, frozen, directories, footers, physical_targets, expected_runtime):
    """Pure candidate generation. Input observations are CONTENT, not receipts of auth.

    footers maps every exact business S3 URI to its key/size/ETag tuple + struct
    schema. This prevents accidental association with a foreign/replaced object,
    but a matching ETag is NOT a SHA/content hash or immutable S3 freeze proof.
    """
    if not isinstance(frozen,FrozenPlan):raise ContractError('fixed preparation slot required')
    b=frozen.binding;r=frozen.request
    if (b.dag_id,b.hour)!=(r.dag_id,r.hour) or any(_digest(raw)!=digest for raw,digest in (
        (frozen.config_bytes,b.config_digest),(frozen.readiness_bytes,b.readiness_digest),
        (frozen.schema_bytes,b.schema_snapshot_digest))):
        raise ContractError('load inputs differ from fixed binding')
    if not isinstance(expected_runtime,str) or not expected_runtime or len(expected_runtime)>128 or any(ord(c)<33 or ord(c)==127 for c in expected_runtime):
        raise ContractError('fixed bounded candidate SQL runtime required')
    specs=tuple(directories)
    if any(not isinstance(s,DirectorySpec) for s in specs):raise ContractError('fixed directory specs required')
    ready=validate_readiness_input(frozen.readiness_bytes,request=r,directories=specs)
    schema=validate_schema_input(frozen.schema_bytes,request=r,config_bytes=frozen.config_bytes,
        readiness_bytes=frozen.readiness_bytes,metastore_id=b.metastore_id,target_tables=b.target_tables)
    config,entries=configured_tables(frozen.config_bytes,b.target_tables)
    if not isinstance(footers,dict) or not isinstance(physical_targets,dict) or set(physical_targets)!=set(b.target_tables):
        raise ContractError('exact footer and all leased physical target observation mappings required')
    routing={};used=set()
    for name,entry in entries.items():
        pair=(entry.get('business_bucket'),entry.get('business_root'))
        if any(not isinstance(v,str) for v in pair) or pair in used:
            raise ContractError('independent one-business-directory-per-source routing required')
        matches=[i for i,s in enumerate(specs) if s.kind=='business' and (s.bucket,s.root)==pair]
        if len(matches)!=1:raise ContractError('source routing differs from fixed business directory specs')
        used.add(pair);routing[name]=ready['directories'][matches[0]]
    if used!={(s.bucket,s.root) for s in specs if s.kind=='business'}:
        raise ContractError('every business directory must have exactly one configured source')
    all_objects={'s3://'+row['bucket']+'/'+o[0]:o for row in routing.values() for o in row['objects']}
    if set(footers)!=set(all_objects):raise ContractError('one exact footer per fixed Parquet object; no missing/extra input')
    for uri,obj in all_objects.items():
        footer=footers[uri]
        if not isinstance(footer,dict) or set(footer)!={'object','schema'} or canonical(footer['object'])!=canonical(obj):
            raise ContractError('footer object identity differs from frozen directory tuple')
    stages=[]
    for fixed in schema['tables']:
        name=fixed['source_table'];entry=entries[name];snap=Snapshot(fixed['snapshot']['source'],tuple(fixed['snapshot']['history']))
        columns=desired_columns(snap,entry.get('type_overrides',{}));keys=snap.source['primary_keys']
        projection=deepcopy(entry)
        if (projection.get('expected_source_name')!=config.get('business_source_name') or
            not isinstance(config.get('business_source_name'),str) or not config['business_source_name'] or
            projection.get('expected_database')!=config['database'] or projection.get('expected_table')!=name):
            raise ContractError('business projection identity differs from fixed routing config')
        _projection(projection,columns)
        row=routing[name];selects=[]
        for obj in row['objects']:
            uri='s3://'+row['bucket']+'/'+obj[0]
            selects.append(parquet_select(uri,footers[uri]['schema'],columns,r.hour,row['marker']['revision'],projection))
        query='\nUNION ALL\n'.join(selects) if selects else empty_select(columns)
        business=[(c['column_name'],c['target_type']) for c in columns]
        ods=entry['ods_table'];warehouse=entry['dwd_table']
        ods_order=_physical(physical_targets[ods],business+SYSTEM_COLUMNS)
        warehouse_order=_physical(physical_targets[warehouse],business+DWD_SYSTEM_COLUMNS)
        query=_ordered(query,ods_order)
        cur=_ordered(dwd_current_select(ods,columns,keys),warehouse_order)
        for model,target,sql,prerequisites in [
            ('ods_binlog',ods,query,['authenticated_fixed_inputs','S3_freeze_and_field_presence','fixed_schema_evolve_physical_publish','lease_and_run_prewrite','CDC_events_and_coordinate_conflicts']),
            ('ods_warehouse',warehouse,cur,['ODS_binlog_build_and_blocking_tests_passed','complete_continuous_ODS_history_from_baseline','ODS_event_coordinate_conflicts_and_per_epoch_baseline_delete_lifecycle','warehouse_fixed_schema_progress','lease_and_run_prewrite'])]:
            variables=dict(cdc_load_model=model,cdc_select_sql=sql,cdc_target_table=target,cdc_hour=r.hour,
                cdc_primary_keys=keys,cdc_full_history_confirmed=False,cdc_expected_runtime=expected_runtime)
            stages.append(dict(source_table=name,model=model,target_table=target,variables=variables,
                fixed_version=snap.source['version'],captured_history_ids=[e['id'] for e in snap.history],
                required_prewrite_checks=prerequisites))
    # Per-table ODS then warehouse is NOT a runnable global Job DAG. Deployment
    # must enforce all ODS dependency/test barriers before warehouse/publish.
    result=dict(format=FORMAT,binding_sha256=b.digest,config_sha256=b.config_digest,
        readiness_sha256=b.readiness_digest,schema_sha256=b.schema_snapshot_digest,
        footer_observations_sha256=sha256(canonical(footers).encode('utf-8')).hexdigest(),
        physical_observations_sha256=sha256(canonical(physical_targets).encode('utf-8')).hexdigest(),
        stages=stages,scope='CONTENT_ONLY_NOT_APPROVED_EXECUTABLE_JOB_OR_PUBLICATION')
    raw=canonical(result).encode('utf-8')
    if len(raw)>8*1024*1024:raise ContractError('bounded load plan required; do not push SQL into XCom/Job params')
    return raw


def validate_load_plan(raw,**independent_inputs):
    """Rebuild content using INDEPENDENT inputs, never trust report self-hashes/SQL."""
    if not isinstance(raw,bytes) or not raw or len(raw)>8*1024*1024:
        raise ContractError('bounded exact load plan bytes required')
    if raw!=build_load_plan(**independent_inputs):raise ContractError('load plan SQL/vars differ from independently fixed content')
    return deepcopy(strict_json(raw))
