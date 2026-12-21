"""Real dbt parse/compile only: no Delta writes, credentials, or production gate PASS.

Run with --dependency-dir pointing to a separately installed candidate dependency
set. All socket connects are denied; telemetry, cache population and introspection
are disabled. Compile does not execute cdc_replace or any test SQL on Databricks.
"""
from __future__ import annotations
import argparse
from datetime import datetime,timezone
from hashlib import sha256
import importlib.metadata
import json
from pathlib import Path
import socket
import sys

ROOT=Path(__file__).resolve().parents[2]
PROJECT=ROOT/'templates/dbt/databricks_cdc'
MODELS={'ods_binlog':('ods','ods_hour_contract','ods_event_contract'),
        'ods_warehouse':('cur','warehouse_key_contract','warehouse_event_contract')}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dependency-dir',type=Path,required=True)
    parser.add_argument('--output-dir',type=Path,required=True)
    args=parser.parse_args()
    output=args.output_dir.resolve()
    if not output.is_relative_to(ROOT):parser.error('evidence output must stay in workspace')
    sys.path.insert(0,str(args.dependency_dir.resolve()))
    sys.path.insert(0,str(Path(__file__).resolve().parent))
    from overseas_cdc.dbt_quality import parse_artifact,metadata
    from dbt.cli.main import dbtRunner
    packages=['dbt-core','dbt-databricks','dbt-adapters','dbt-common','databricks-sdk',
              'databricks-sql-connector','pyarrow']
    versions={name:importlib.metadata.version(name) for name in packages}
    output.mkdir(parents=True,exist_ok=True)
    profile=output/'profiles';profile.mkdir(exist_ok=True)
    (profile/'profiles.yml').write_text("""databricks_cdc:
  target: offline
  outputs:
    offline:
      type: databricks
      catalog: c
      schema: default_schema
      host: offline.invalid
      http_path: /sql/1.0/warehouses/offline
      token: OFFLINE_NOT_A_SECRET
      threads: 1
""",encoding='utf-8')
    attempts=[]
    def deny(*a,**kw):
        attempts.append('SOCKET_CONNECT_REFUSED')
        raise RuntimeError('offline validation forbids network')
    socket.socket.connect=deny;socket.socket.connect_ex=deny;socket.create_connection=deny
    cases=[]
    for command in ['parse','compile']:
        for model,(alias,*tests) in MODELS.items():
            directory=output/(command+'_'+model)
            variables=dict(cdc_load_model=model,cdc_target_table='c.s.'+alias,
                           cdc_select_sql='SELECT 1',cdc_hour='2026121409',
                           cdc_full_history_confirmed=model=='ods_warehouse',cdc_primary_keys=['id'])
            argv=['--no-send-anonymous-usage-stats','--no-partial-parse','--no-populate-cache',command,
                  '--project-dir',str(PROJECT),'--profiles-dir',str(profile),
                  '--target-path',str(directory),'--log-path',str(directory/'logs'),
                  '--vars',json.dumps(variables)]
            if command=='compile':argv+=['--no-introspect','--select',model]
            start=len(attempts);result=dbtRunner().invoke(argv)
            case=dict(command=command,model=model,status='FAIL',dbt_success=result.success,
                      exception_type=type(result.exception).__name__ if result.exception else None,
                      network_attempts=len(attempts)-start,checks={})
            if result.success:
                manifest_bytes=(directory/'manifest.json').read_bytes()
                manifest=parse_artifact(manifest_bytes)
                manifest_metadata=metadata(manifest,'manifest')
                node_id='model.databricks_cdc.'+model;test_ids={'test.databricks_cdc.'+name for name in tests}
                node=manifest['nodes'].get(node_id,{})
                enabled_models={key for key,value in manifest['nodes'].items() if value['resource_type']=='model'}
                checks=dict(supported_manifest_metadata=bool(manifest_metadata),
                            one_enabled_model=enabled_models=={node_id},
                            physical_relation=[node.get(k) for k in ['database','schema','alias']]==['c','s',alias],
                            two_blocking_tests=all(manifest['nodes'].get(key,{}).get('config',{}).get('severity','').lower()=='error'
                                                   and manifest['nodes'][key].get('depends_on',{}).get('nodes')==[node_id]
                                                   for key in test_ids))
                case['manifest_sha256']=sha256(manifest_bytes).hexdigest()
                if command=='compile':
                    raw=(directory/'run_results.json').read_bytes();run=parse_artifact(raw)
                    run_metadata=metadata(run,'run-results')
                    checks['supported_results_metadata']=bool(run_metadata)
                    checks['matching_invocation_version']=all(run_metadata[k]==manifest_metadata[k] for k in ['invocation_id','dbt_version'])
                    checks['exact_compiled_nodes']={x['unique_id'] for x in run['results']}=={node_id}|test_ids
                    checks['compile_statuses']=all(x['status']=='success' for x in run['results'])
                    checks['test_sql_ref_actual_target']=all('`c`.`s`.`'+alias+'`' in manifest['nodes'][key].get('compiled_code','') for key in test_ids)
                    case['compiled_sql']={key:manifest['nodes'][key].get('compiled_code') for key in {node_id}|test_ids}
                    case['run_results_sha256']=sha256(raw).hexdigest()
                case['checks']=checks
                if all(checks.values()) and case['network_attempts']==0:case['status']='PASS'
            cases.append(case)
    sources=[p for p in PROJECT.rglob('*') if p.is_file() and 'target' not in p.parts and 'logs' not in p.parts]
    sources.extend([Path(__file__).resolve(),ROOT/'templates/databricks/overseas_cdc/dbt_quality.py'])
    report=dict(executed_at=datetime.now(timezone.utc).isoformat(),versions=versions,
                environment='isolated_local_candidate_not_cloud_BOM',
                scope='REAL_DBT_PARSE_COMPILE_ONLY_NO_DELTA_SQL_OR_TEST_EXECUTION',
                status='PASS' if all(c['status']=='PASS' for c in cases) else 'FAIL',
                network_attempts=len(attempts),cases=cases,
                source_sha256={p.relative_to(ROOT).as_posix():sha256(p.read_bytes()).hexdigest() for p in sources},
                not_proven=['cdc_replace execution','read_files/Delta SQL semantics','quality test SQL execution',
                            'Cloud BOM/DAG','OAuth/UC','regional artifact authenticity','G1-G10 acceptance'])
    (output/'offline_result.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    print(json.dumps({k:v for k,v in report.items() if k not in ['cases','source_sha256']},ensure_ascii=False))
    return 0 if report['status']=='PASS' else 1


if __name__=='__main__':sys.exit(main())
