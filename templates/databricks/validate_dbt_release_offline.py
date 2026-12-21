"""Real SDK shapes for scoped dbt Task content candidate; no Cloud/auth/SQL writes."""
import argparse
from datetime import datetime,timezone
from hashlib import sha256
import importlib.metadata
import json
from pathlib import Path
import socket
import sys
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[2]


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dependency-dir',type=Path,required=True)
    parser.add_argument('--output-dir',type=Path,required=True)
    args=parser.parse_args();out=args.output_dir.resolve()
    if not out.is_relative_to(ROOT):parser.error('workspace output required')
    sys.path[:0]=[str(args.dependency_dir.resolve()),str(ROOT/'templates/databricks'),str(ROOT/'templates/databricks/tests')]
    attempts=[];cases=[]
    def deny(*a,**kw):attempts.append('DENIED');raise RuntimeError('network forbidden')
    with patch.object(socket.socket,'connect',deny),patch.object(socket.socket,'connect_ex',deny),patch('socket.create_connection',deny):
        from databricks.sdk.service.jobs import Run,JobSettings
        from overseas_cdc.contracts import ContractError
        from test_dbt_release import fixture
        release,settings,b,remote=fixture()
        settings2=JobSettings.from_dict(settings).as_dict()
        release.validate_settings(settings2)
        cases.append(dict(id='actual_sdk_JobSettings_scoped_dbt_warehouse_command_compute_shape',status='PASS'))
        remote['job_parameters']=[{'name':k,'value':v} for k,v in b.job_parameters().items()]
        # SDK as_dict intentionally drops empty list. Never invent history proof
        # in an adapter that received a partial normalized representation.
        empty=Run.from_dict(remote).as_dict()
        blocked=False
        try:release.validate_run(empty,b,100,101)
        except ContractError:blocked='repair_history' not in empty
        cases.append(dict(id='actual_sdk_dropped_empty_history_fails_closed',status='PASS' if blocked else 'FAIL'))
        remote['repair_history']=[{'type':'ORIGINAL','id':100}]
        run=Run.from_dict(remote).as_dict()
        release.validate_run(run,b,100,101)
        cases.append(dict(id='actual_sdk_Run_dbt_resolved_commands_pins_timeout_original_shape',status='PASS'))
        # Real SDK shape feeds the complete synthetic prewrite chain. This is NOT
        # real GetRun/auth/SQL, and normalizing cannot manufacture missing history.
        from test_prewrite_inputs import PrewriteInputsTest
        check=PrewriteInputsTest(methodName='test_valid_context_is_read_only_and_still_only_cooperative')
        try:
            check.setup_guard()
            check.use_dbt_release()
            check.remote['repair_history']=[{'type':'ORIGINAL','id':100}]
            check.remote['job_parameters']=[{'name':k,'value':v} for k,v in check.binding.job_parameters().items()]
            check.remote=Run.from_dict(check.remote).as_dict()
            result=check.check()
            if result['scope']!='COOPERATIVE_PREWRITE_CONTENT_AND_API_ONLY_NOT_COMMIT_PROOF':
                raise RuntimeError('prewrite cannot promote scope')
            cases.append(dict(id='actual_sdk_Run_complete_input_prewrite_with_synthetic_ledger',status='PASS'))
        finally:
            check.doCleanups()

    sources=[Path(__file__).resolve(),ROOT/'templates/databricks/overseas_cdc/dbt_release.py',ROOT/'templates/databricks/overseas_cdc/remote_release.py',
        ROOT/'templates/databricks/overseas_cdc/remote_jobs.py',ROOT/'templates/databricks/overseas_cdc/contracts.py',
        ROOT/'templates/databricks/tests/test_dbt_release.py',ROOT/'templates/databricks/tests/test_remote_jobs.py',
        ROOT/'templates/databricks/tests/test_mysql_run_store.py',ROOT/'templates/databricks/overseas_cdc/mysql_run_store.py']
    sources += [p for base in ['templates/databricks/overseas_cdc','templates/databricks/tests']
                for p in (ROOT/base).rglob('*.py') if '__pycache__' not in p.parts]
    # Synthetic Airflow regressions dynamically import both templates; include their bytes.
    sources += [ROOT/'templates/airflow/overseas_cdc_cloud_hourly.py', ROOT/'templates/airflow/overseas_cdc_hourly.py']
    sources += [ROOT/'templates/databricks/validate_static.py', ROOT/'templates/databricks/review_acceptance.py']
    sources=sorted(set(sources))
    report=dict(executed_at=datetime.now(timezone.utc).isoformat(),status='PASS' if not attempts and all(c['status']=='PASS' for c in cases) else 'FAIL',
        scope='REAL_SDK_MODELS_WITH_SYNTHETIC_DBT_RELEASE_ONLY_NOT_REMOTE_EXECUTION',environment='isolated_local_candidate_not_Cloud_BOM',
        versions={'databricks-sdk':importlib.metadata.version('databricks-sdk')},network_attempts=len(attempts),cases=cases,
        source_sha256={p.relative_to(ROOT).as_posix():sha256(p.read_bytes()).hexdigest() for p in sources},
        installed_jobs_source_sha256=sha256((args.dependency_dir/'databricks/sdk/service/jobs.py').read_bytes()).hexdigest(),
        not_proven=['complete multi-stage CDC job and authenticated hydration','real GetRun field completeness','actual Run As/permissions','remote per-write guard and Cloud controller wiring','installed CLI cluster state and dependency resolution','real MySQL ownership/concurrency',
                    'physical Delta commits','authenticated artifacts/quality/business publication','G1-G10 acceptance'])
    out.mkdir(parents=True,exist_ok=True);(out/'dbt_release_offline_result.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    print(json.dumps({k:v for k,v in report.items() if k!='source_sha256'},ensure_ascii=False))
    return 0 if report['status']=='PASS' else 1


if __name__=='__main__':sys.exit(main())
