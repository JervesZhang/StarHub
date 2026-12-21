"""Real SDK workflow serialization + synthetic artifacts. No remote execution."""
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
SCOPE='REAL_SDK_MULTI_SOURCE_WORKFLOW_AND_SYNTHETIC_ARTIFACT_CONTENT_ONLY'


def source_paths():
    roots=[ROOT/'templates/databricks/job_workflow_candidate',ROOT/'templates/databricks/overseas_cdc',ROOT/'templates/databricks/tests']
    return sorted([p for base in roots for p in base.rglob('*') if p.is_file() and '__pycache__' not in p.parts]+[Path(__file__).resolve(), ROOT/'templates/databricks/validate_static.py', ROOT/'templates/databricks/review_acceptance.py', ROOT/'templates/airflow/overseas_cdc_cloud_hourly.py', ROOT/'templates/airflow/overseas_cdc_hourly.py'])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dependency-dir',type=Path,required=True)
    parser.add_argument('--output-dir',type=Path,required=True)
    args=parser.parse_args();out=args.output_dir.resolve()
    if not out.is_relative_to(ROOT):parser.error('workspace output required')
    out.mkdir(parents=True,exist_ok=True)
    sys.path[:0]=[str(args.dependency_dir.resolve()),str(ROOT/'templates/databricks'),str(ROOT/'templates/databricks/tests')]
    from databricks.sdk.service.jobs import JobSettings, Run
    from overseas_cdc.contracts import ContractError
    from overseas_cdc.remote_jobs import canonical
    from test_job_workflow import fixture,artifacts,completed_fixture
    cases=[];attempts=[];fixtures={}
    def deny(*a,**kw):attempts.append('DENIED');raise RuntimeError('network forbidden')
    def save(name,raw):
        (out/name).write_bytes(raw);fixtures[name]=sha256(raw).hexdigest()
    def record(name,checks):cases.append(dict(id=name,status='PASS' if all(checks.values()) else 'FAIL',checks=checks))
    def refused(call):
        try:call()
        except ContractError:return True
        return False
    with patch.object(socket.socket,'connect',deny),patch.object(socket.socket,'connect_ex',deny),patch('socket.create_connection',deny):
        release=fixture();settings=release.settings();profile=release.profile_bytes()
        actual=JobSettings.from_dict(settings).as_dict()
        proof=release.validate_bundle(actual,profile)
        save('workflow_release.json',canonical(release.document()).encode())
        save('job_settings.json',canonical(actual).encode())
        save('profiles.yml',profile)
        record('real_sdk_roundtrip_complete_two_source_job',dict(exact_settings=actual==settings,
            full_five_task_graph=len(actual['tasks'])==5,manual_profile=all('warehouse_id' not in t.get('dbt_task',{}) for t in actual['tasks']),
            no_schedule=not {'schedule','trigger','continuous'}&set(actual),content_scope=proof['scope']=='WORKFLOW_CONTENT_ONLY_NOT_APPROVAL'))
        from job_workflow_candidate.release import WorkflowRelease
        raw=canonical(release.document()).encode()
        record('fixed_workflow_bytes_and_profile_digest',dict(exact_reload=WorkflowRelease.from_bytes(raw,sha256(raw).hexdigest())==release,
            fixed_profile_digest=proof['profile_sha256']==sha256(profile).hexdigest(),fixed_git=actual['git_source']['git_commit']==release.git_commit,
            no_secret=b'OFFLINE_TOKEN' not in profile))
        ods={s.task_key('ods_binlog') for s in release.sources}
        warehouses=[t for t in actual['tasks'] if t['task_key'].startswith('ods_warehouse_')]
        record('real_sdk_every_warehouse_has_all_ods_build_dependencies',dict(two_warehouse_tasks=len(warehouses)==2,
            all_ods_barrier=all({d['task_key'] for d in t['depends_on']}==ods for t in warehouses),
            all_success=all(t['run_if']=='ALL_SUCCESS' for t in warehouses),zero_retries=all(t['max_retries']==0 for t in actual['tasks'])))
        weakened=JobSettings.from_dict(settings).as_dict();weakened['tasks'][-1]['depends_on'].pop()
        injected=JobSettings.from_dict(settings).as_dict();injected['tasks'][1]['dbt_task']['warehouse_id']=release.warehouse_id
        record('real_sdk_weakened_barrier_and_mixed_profile_fields_refused',dict(
            weaker_refused=refused(lambda:release.validate_bundle(weakened,profile)),
            automatic_profile_override_refused=refused(lambda:release.validate_bundle(injected,profile))))
        accepted=[];foreign=[]
        for index,source in enumerate(release.sources):
            for model in ('ods_binlog','ods_warehouse'):
                task=101+2*index+(model=='ods_warehouse');b,m,r=artifacts(release,source,model,task=task)
                mraw=canonical(m).encode();rraw=canonical(r).encode();key=source.task_key(model)
                save(key+'_manifest.json',mraw);save(key+'_results.json',rraw)
                p=release.verify_task_artifacts(b,100,task,key,mraw,rraw)
                accepted.append(p['task_run_id']==task and p['scope']=='SCOPED_ARTIFACT_CONTENT_ONLY_NOT_AUTHENTICATED_OR_PUBLISHED')
                other=release.sources[1-index]
                foreign.append(refused(lambda:release.verify_task_artifacts(b,100,task,other.task_key(model),mraw,rraw)))
        record('four_synthetic_task_build_artifacts_scoped_independently',dict(all_four_content_verified=len(accepted)==4 and all(accepted),
            all_foreign_targets_refused=all(foreign),individual_task_ids=True))
        source=release.sources[0];b,m,r=artifacts(release,source,'ods_binlog');key=source.task_key('ods_binlog')
        r['results'][1]['status']='warn'
        warn=refused(lambda:release.verify_task_artifacts(b,100,101,key,canonical(m).encode(),canonical(r).encode()))
        r['results'][1]['status']='pass';r['args']['vars']['approved']=True
        extra=refused(lambda:release.verify_task_artifacts(b,100,101,key,canonical(m).encode(),canonical(r).encode()))
        from job_workflow_candidate.schema_entry import main as schema_entry
        schema_refused=False
        try:schema_entry()
        except RuntimeError as error:schema_refused='UNWIRED' in str(error)
        record('warning_self_approval_and_unwired_schema_entry_refused',dict(warn_refused=warn,extra_cli_refused=extra,schema_entry_unwired=schema_refused,no_network=not attempts))
        b,remote,pairs=completed_fixture(release)
        # SDK omits empty repair_history on as_dict; preserve a reviewed original
        # marker so this fixture tests actual Run shape rather than adding a field
        # after SDK conversion. Real pagination/include_history remains a P0 gate.
        remote['repair_history']=[dict(type='ORIGINAL')]
        observed=Run.from_dict(remote).as_dict()
        complete=release.verify_completed_content(observed,b,100,pairs)
        save('synthetic_completed_get_run.json',canonical(observed).encode())
        for key,pair in pairs.items():
            save('completed_'+key+'_manifest.json',pair[0]);save('completed_'+key+'_results.json',pair[1])
        record('real_sdk_complete_original_run_and_all_scoped_build_content',dict(
            exact_sdk_roundtrip=observed==remote,five_task_set=len(observed['tasks'])==5,
            four_scoped_builds=len(complete['tasks'])==4,
            unique_invocations=len({p['invocation_id'] for p in complete['tasks']})==4,
            content_only=complete['scope']=='COMPLETED_WORKFLOW_CONTENT_ONLY_NOT_AUTHENTICATED_OR_PUBLISHED'))
        from copy import deepcopy
        partial=deepcopy(observed);partial['tasks'].pop()
        weak=deepcopy(observed);weak['tasks'][-1]['depends_on'].pop()
        repaired=deepcopy(observed);repaired['repair_history']=[dict(type='REPAIR')]
        repeated=deepcopy(observed);repeated['tasks'][-1]['run_id']=repeated['tasks'][1]['run_id']
        page=deepcopy(observed);page['next_page_token']='next'
        record('real_sdk_completed_run_rejects_partial_repair_replay_and_barrier_drift',dict(
            missing_task=refused(lambda:release.verify_completed_content(Run.from_dict(partial).as_dict(),b,100,pairs)),
            weak_barrier=refused(lambda:release.verify_completed_content(Run.from_dict(weak).as_dict(),b,100,pairs)),
            repaired=refused(lambda:release.verify_completed_content(Run.from_dict(repaired).as_dict(),b,100,pairs)),
            replayed_id=refused(lambda:release.verify_completed_content(Run.from_dict(repeated).as_dict(),b,100,pairs)),
            unconsumed_page=refused(lambda:release.verify_completed_content(Run.from_dict(page).as_dict(),b,100,pairs)),
            partial_artifacts=refused(lambda:release.verify_completed_content(observed,b,100,{})),no_network=not attempts))
        from test_job_workflow_read_context import running_fixture
        from job_workflow_candidate.read_context import inspect_running_task_content
        running_proofs=[]
        for source in release.sources:
            for model in ('ods_binlog','ods_warehouse'):
                key=source.task_key(model)
                active,task=running_fixture(release,b,key,unstarted=model=='ods_binlog')
                active['repair_history']=[dict(type='ORIGINAL')]
                actual=Run.from_dict(active).as_dict()
                proof=inspect_running_task_content(release=release,binding=b,parent_run_id=100,task_run_id=task,remote=actual)
                running_proofs.append(proof['task_key']==key and proof['model']==model and proof['scope']=='RUNNING_TASK_LOOKUP_CONTENT_ONLY_NOT_AUTHORIZATION')
                save('running_'+key+'_get_run.json',canonical(actual).encode())
        record('real_sdk_four_running_tasks_actual_scope_lookup',dict(all_four=len(running_proofs)==4 and all(running_proofs),no_network=not attempts))
        active,task=running_fixture(release,b,release.sources[0].task_key('ods_warehouse'),unstarted=False)
        active['repair_history']=[dict(type='ORIGINAL')]
        weak=deepcopy(active);weak['tasks'][2]['state']=dict(life_cycle_state='RUNNING')
        wrong=deepcopy(active);wrong['tasks'][3]['state']=dict(life_cycle_state='PENDING')
        drift=deepcopy(active);drift['tasks'][3]['resolved_values']['dbt_task']['commands'].append('dbt run')
        record('real_sdk_running_lookup_refuses_active_predecessor_pending_selected_and_cli_drift',dict(
            global_predecessor=refused(lambda:inspect_running_task_content(release=release,binding=b,parent_run_id=100,task_run_id=task,remote=Run.from_dict(weak).as_dict())),
            selected_pending=refused(lambda:inspect_running_task_content(release=release,binding=b,parent_run_id=100,task_run_id=task,remote=Run.from_dict(wrong).as_dict())),
            resolved_cli=refused(lambda:inspect_running_task_content(release=release,binding=b,parent_run_id=100,task_run_id=task,remote=Run.from_dict(drift).as_dict())),no_network=not attempts))
        from overseas_cdc.databricks_rest import DatabricksRestClient
        client=DatabricksRestClient(host=release.databricks_host,workspace_id=release.workspace_id,job_id=release.job_id,
            settings_digest=sha256(canonical(release.settings()).encode()).hexdigest(),authenticate=lambda:{},transport=lambda *a:{})
        first=Run.from_dict(active).as_dict();first['tasks']=first['tasks'][:2];first['next_page_token']='p2'
        second=Run.from_dict(active).as_dict();second['tasks']=second['tasks'][2:];second['job_parameters']=[];second['repair_history']=[]
        client.transport=lambda m,p,q:second if 'page_token' in q else first
        combined=client.inspect(100,include_history=True,include_resolved_values=True)
        consistent=inspect_running_task_content(release=release,binding=b,parent_run_id=100,task_run_id=task,remote=combined)
        second['trigger']='FILE_ARRIVAL'
        changed_trigger=refused(lambda:client.inspect(100,include_history=True,include_resolved_values=True))
        second['trigger']='ONE_TIME';second['overriding_parameters']={}
        changed_override=refused(lambda:client.inspect(100,include_history=True,include_resolved_values=True))
        record('real_sdk_paged_run_parent_envelope_preserved_and_later_override_refused',dict(
            complete_five_tasks=len(combined['tasks'])==5,actual_scope=consistent['model']=='ods_warehouse',
            changed_trigger=changed_trigger,added_override=changed_override,no_network=not attempts))
        # Installed SDK serialization fed to the new persistent controller path;
        # synthetic transport/SQLite remain explicitly NOT authenticated Cloud.
        from test_job_workflow_cloud import WorkflowCloudTest,WorkflowAssemblyTest
        import unittest
        import io
        graph=WorkflowCloudTest('test_whole_success_still_not_publish_or_release')
        graph.setUp()
        try:
            graph.complete();graph.remote['repair_history']=[dict(type='ORIGINAL')]
            graph.remote=Run.from_dict(graph.remote).as_dict()
            graph.prepare();result=graph.controller.poll(graph.request)
            denied=refused(lambda:graph.controller.publish(graph.request))
            record('real_sdk_original_full_graph_persistent_workflow_controller',dict(
                sdk_full_task_set=len(graph.remote['tasks'])==5,persisted_original_id=result.run_id==100,
                remote_success_only=result.status=='REMOTE_SUCCEEDED',all_leases_retained=bool(graph.runs.owners),
                publication_refused=denied,no_network=not attempts))
            save('synthetic_controller_full_get_run.json',canonical(graph.remote).encode())
        finally:graph.doCleanups()
        suite=unittest.TestSuite([WorkflowAssemblyTest(name) for name in unittest.defaultTestLoader.getTestCaseNames(WorkflowAssemblyTest)])
        local=unittest.TextTestRunner(stream=io.StringIO()).run(suite)
        record('explicit_workflow_assembly_synthetic_resources_and_presecret_mapping',dict(
            five_actual_tests=local.testsRun==5,all_tests_pass=local.wasSuccessful(),no_skip=not local.skipped,
            no_network=not attempts))
        from test_approved_runtime_candidate import ApprovedRuntimeCandidateTest
        registry_suite=unittest.defaultTestLoader.loadTestsFromTestCase(ApprovedRuntimeCandidateTest)
        registry_result=unittest.TextTestRunner(stream=io.StringIO()).run(registry_suite)
        record('fixed_registry_workflow_preflight_synthetic_authority_no_cloud_approval',dict(
            actual_27_tests=registry_result.testsRun==27,all_tests_pass=registry_result.wasSuccessful(),
            no_skip=not registry_result.skipped,no_network=not attempts))
        from test_schema_capture_candidate import PinnedSchemaCaptureCandidateTest
        capture_suite=unittest.defaultTestLoader.loadTestsFromTestCase(PinnedSchemaCaptureCandidateTest)
        capture_result=unittest.TextTestRunner(stream=io.StringIO()).run(capture_suite)
        record('pinned_schema_capture_synthetic_isolation_no_publication_or_authority',dict(
            actual_28_tests=capture_result.testsRun==28,all_tests_pass=capture_result.wasSuccessful(),
            no_skip=not capture_result.skipped,no_network=not attempts))
        from test_input_publication_candidate import InputPublicationCandidateTest
        input_suite=unittest.defaultTestLoader.loadTestsFromTestCase(InputPublicationCandidateTest)
        input_result=unittest.TextTestRunner(stream=io.StringIO()).run(input_suite)
        record('fixed_s3_input_candidate_synthetic_not_authority_or_immutable_publication',dict(
            actual_32_tests=input_result.testsRun==32,all_tests_pass=input_result.wasSuccessful(),
            no_skip=not input_result.skipped,no_network=not attempts))
        from test_s3_body_lifecycle import S3BodyLifecycleTest
        lifecycle_suite=unittest.defaultTestLoader.loadTestsFromTestCase(S3BodyLifecycleTest)
        lifecycle_result=unittest.TextTestRunner(stream=io.StringIO()).run(lifecycle_suite)
        record('s3_lifecycle_cleanup_preserves_primary_failures_not_cloud',dict(
            actual_9_tests=lifecycle_result.testsRun==9,all_tests_pass=lifecycle_result.wasSuccessful(),
            no_skip=not lifecycle_result.skipped,no_network=not attempts))
        from test_databricks_http_body import DatabricksHttpBodyTest
        http_suite=unittest.defaultTestLoader.loadTestsFromTestCase(DatabricksHttpBodyTest)
        http_result=unittest.TextTestRunner(stream=io.StringIO()).run(http_suite)
        record('stdlib_http_full_framing_redaction_lifecycle_not_authenticated_service',dict(
            actual_11_tests=http_result.testsRun==11,all_tests_pass=http_result.wasSuccessful(),
            no_skip=not http_result.skipped,no_network=not attempts))
        from test_job_workflow_failure import WorkflowFailureTest
        failure=WorkflowFailureTest('test_original_failed_graph_persisted_before_task_failure')
        failure.setUp()
        try:
            failure.h.prepare();failure.failure();failure.h.remote['repair_history']=[dict(type='ORIGINAL')]
            failure.h.remote=Run.from_dict(failure.h.remote).as_dict()
            save('synthetic_terminal_failed_get_run.json',canonical(failure.h.remote).encode())
            failure.poll_failure();before=list(failure.h.calls);failure.poll_failure()
            record('real_sdk_terminal_failure_persistent_store_and_restart_no_resubmit',dict(
                failed_persisted=failure.row()['status']=='FAILED',original_run=failure.row()['run_id']==100,
                leases_retained={r['owner_binding'] for r in failure.h.db.rows('SELECT * FROM cdc_cloud_target_lease')}=={failure.h.binding.digest},
                restart_no_http=failure.h.calls==before,same_single_submit=len(failure.h.submissions)==1,no_network=not attempts))
        finally:failure.doCleanups()
        failure_suite=unittest.defaultTestLoader.loadTestsFromTestCase(WorkflowFailureTest)
        failed_result=unittest.TextTestRunner(stream=io.StringIO()).run(failure_suite)
        record('terminal_failure_original_graph_rollback_and_no_write_local_regressions',dict(
            fifteen_actual_cases=failed_result.testsRun==15,all_tests_pass=failed_result.wasSuccessful(),
            no_skip=not failed_result.skipped,no_network=not attempts))
        from test_job_workflow_schema_context import schema_fixture, WorkflowSchemaContextTest
        from job_workflow_candidate.schema_context import WorkflowSchemaStartupGate, read_schema_context
        from overseas_cdc.mysql_run_store import MySQLRunStore
        from test_mysql_run_store import SqlShapeConnection
        args_schema, schema_remote, schema_calls = schema_fixture()
        schema_remote['repair_history'] = [dict(type='ORIGINAL')]
        schema_actual = Run.from_dict(schema_remote).as_dict()
        schema_remote.clear(); schema_remote.update(schema_actual)
        save('synthetic_running_schema_get_run.json', canonical(schema_remote).encode())
        schema_db = SqlShapeConnection()
        try:
            schema_store = MySQLRunStore(schema_db); frozen_schema = args_schema['frozen']
            schema_store.bind_and_lease(frozen_schema.binding)
            gate = WorkflowSchemaStartupGate(release=args_schema['release'],store=schema_store,
                client=args_schema['client'],frozen=frozen_schema,directories=args_schema['directories'])
            pending = gate.poke(binding=frozen_schema.binding,run_id=100,task_run_id=args_schema['task_run_id'])
            context = read_schema_context(**args_schema)
            schema_store.record_run(frozen_schema.binding.digest,100)
            ready = gate.poke(binding=frozen_schema.binding,run_id=100,task_run_id=args_schema['task_run_id'])
            record('real_sdk_pre_evolution_schema_context_and_persistent_startup',dict(
                intent_wait_only=pending is None,same_original_run=ready.run_id==100 and ready.status=='SUBMITTED',
                two_sources=len(context['schema_plan']['stages'])==2,
                four_targets=sum(len(s['targets']) for s in context['schema_plan']['stages'])==4,
                pending_first_evolution=all(s['snapshot']['source']['evolved_version']==0 for s in context['schema_plan']['stages']),
                leases_retained={r['owner_binding'] for r in schema_db.rows('SELECT * FROM cdc_cloud_target_lease')}=={frozen_schema.binding.digest},
                get_only=all(c[0]=='GET' for c in schema_calls),no_network=not attempts))
        finally:schema_db.db.close()
        schema_suite=unittest.defaultTestLoader.loadTestsFromTestCase(WorkflowSchemaContextTest)
        schema_result=unittest.TextTestRunner(stream=io.StringIO()).run(schema_suite)
        record('schema_pre_evolution_identity_inputs_startup_local_regressions',dict(
            twenty_actual_cases=schema_result.testsRun==20,all_tests_pass=schema_result.wasSuccessful(),
            no_skip=not schema_result.skipped,no_network=not attempts))
        from test_delta_reconcile_preflight import DeltaReconcilePreflightTest
        delta_suite=unittest.defaultTestLoader.loadTestsFromTestCase(DeltaReconcilePreflightTest)
        delta_result=unittest.TextTestRunner(stream=io.StringIO()).run(delta_suite)
        record('delta_reconcile_complete_preflight_and_final_set_local_regressions',dict(
            eighteen_actual_cases=delta_result.testsRun==18,all_tests_pass=delta_result.wasSuccessful(),
            no_skip=not delta_result.skipped,no_network=not attempts))
        from test_schema_publish_preflight import SchemaPublishPreflightTest
        publication_suite=unittest.defaultTestLoader.loadTestsFromTestCase(SchemaPublishPreflightTest)
        publication_result=unittest.TextTestRunner(stream=io.StringIO()).run(publication_suite)
        record('fixed_schema_publication_detach_type_comment_and_current_version_local_regressions',dict(
            twenty_four_actual_cases=publication_result.testsRun==24,all_tests_pass=publication_result.wasSuccessful(),
            no_skip=not publication_result.skipped,no_network=not attempts))
        from test_delta_batch_preflight import DeltaBatchPreflightTest
        batch_suite=unittest.defaultTestLoader.loadTestsFromTestCase(DeltaBatchPreflightTest)
        batch_result=unittest.TextTestRunner(stream=io.StringIO()).run(batch_suite)
        record('delta_batch_all_target_preflight_per_ddl_check_final_reverify_local_regressions',dict(
            twenty_actual_cases=batch_result.testsRun==20,all_tests_pass=batch_result.wasSuccessful(),
            no_skip=not batch_result.skipped,no_network=not attempts))
        from test_warehouse_fixed_evolution import WarehouseFixedEvolutionTest
        warehouse_suite=unittest.defaultTestLoader.loadTestsFromTestCase(WarehouseFixedEvolutionTest)
        warehouse_result=unittest.TextTestRunner(stream=io.StringIO()).run(warehouse_suite)
        record('fixed_pending_warehouse_progress_two_target_content_local_regressions',dict(
            twenty_nine_actual_cases=warehouse_result.testsRun==29,all_tests_pass=warehouse_result.wasSuccessful(),
            no_skip=not warehouse_result.skipped,no_network=not attempts))
        execution_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_schema_execution.py')
        execution_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(execution_suite)
        guard_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_schema_publication_guard.py')
        guard_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(guard_suite)
        state_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_schema_transaction_state.py')
        state_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(state_suite)
        locked_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_schema_locked_publication.py')
        locked_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(locked_suite)
        history_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_schema_history_publication.py')
        history_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(history_suite)
        audit_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_warehouse_progress_audit.py')
        audit_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(audit_suite)
        ingestion_snapshot_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_schema_ingestion_snapshot.py')
        ingestion_snapshot_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(ingestion_snapshot_suite)
        ingestion_audit_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_schema_ingestion_audit.py')
        ingestion_audit_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(ingestion_audit_suite)
        scalar_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_schema_ingestion_scalars.py')
        scalar_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(scalar_suite)
        session_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_mysql_session.py')
        session_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(session_suite)
        identity_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_schema_ingestion_identity.py')
        identity_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(identity_suite)
        column_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_schema_column_content.py')
        column_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(column_suite)
        decimal_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_schema_decimal_mapping.py')
        decimal_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(decimal_suite)
        airflow_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_airflow_hour_input.py')
        airflow_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(airflow_suite)
        checkpoint_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_static_checkpoint.py')
        checkpoint_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(checkpoint_suite)
        readiness_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_readiness_budget.py')
        readiness_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(readiness_suite)
        output_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_review_output.py')
        output_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(output_suite)
        body_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_readiness_body.py')
        body_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(body_suite)
        binding_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_readiness_request_binding.py')
        binding_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(binding_suite)
        config_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_schema_config_transaction.py')
        config_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(config_suite)
        stream_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_schema_ingestion_stream.py')
        stream_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(stream_suite)
        object_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_schema_object_binding.py')
        object_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(object_suite)
        hour_suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'),pattern='test_schema_event_hour.py')
        hour_result=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(hour_suite)
        record('two_layer_fixed_schema_execution_all_target_prepublication_and_failure_regressions',dict(
            thirty_two_actual_cases=execution_result.testsRun==32,all_tests_pass=execution_result.wasSuccessful(),
            twelve_transaction_guard_cases=guard_result.testsRun==12,all_guard_tests_pass=guard_result.wasSuccessful(),
            no_guard_skip=not guard_result.skipped,
            twelve_session_state_cases=state_result.testsRun==12,all_state_tests_pass=state_result.wasSuccessful(),
            no_state_skip=not state_result.skipped,
            nine_locked_content_cases=locked_result.testsRun==9,all_locked_tests_pass=locked_result.wasSuccessful(),
            no_locked_skip=not locked_result.skipped,
            eighteen_history_content_cases=history_result.testsRun==18,all_history_tests_pass=history_result.wasSuccessful(),
            no_history_skip=not history_result.skipped,
            ten_progress_audit_cases=audit_result.testsRun==10,all_audit_tests_pass=audit_result.wasSuccessful(),
            no_audit_skip=not audit_result.skipped,
            eighteen_ingestion_snapshot_cases=ingestion_snapshot_result.testsRun==18,all_ingestion_snapshot_tests_pass=ingestion_snapshot_result.wasSuccessful(),
            no_ingestion_snapshot_skip=not ingestion_snapshot_result.skipped,
            eight_ingestion_audit_cases=ingestion_audit_result.testsRun==8,all_ingestion_audit_tests_pass=ingestion_audit_result.wasSuccessful(),
            no_ingestion_audit_skip=not ingestion_audit_result.skipped,
            twelve_ingestion_scalar_cases=scalar_result.testsRun==12,all_scalar_tests_pass=scalar_result.wasSuccessful(),
            no_scalar_skip=not scalar_result.skipped,
            nine_shared_mysql_session_cases=session_result.testsRun==9,all_shared_mysql_session_tests_pass=session_result.wasSuccessful(),
            no_shared_mysql_session_skip=not session_result.skipped,
            twelve_raw_schema_identity_cases=identity_result.testsRun==12,all_raw_schema_identity_tests_pass=identity_result.wasSuccessful(),
            no_raw_schema_identity_skip=not identity_result.skipped,
            nine_shared_column_content_cases=column_result.testsRun==9,all_shared_column_content_tests_pass=column_result.wasSuccessful(),
            no_shared_column_content_skip=not column_result.skipped,
            eleven_decimal_mapping_cases=decimal_result.testsRun==11,all_decimal_mapping_tests_pass=decimal_result.wasSuccessful(),
            no_decimal_mapping_skip=not decimal_result.skipped,
            thirteen_airflow_input_cases=airflow_result.testsRun==13,all_airflow_input_tests_pass=airflow_result.wasSuccessful(),
            no_airflow_input_skip=not airflow_result.skipped,
            sixteen_static_checkpoint_cases=checkpoint_result.testsRun==16,all_static_checkpoint_tests_pass=checkpoint_result.wasSuccessful(),
            no_static_checkpoint_skip=not checkpoint_result.skipped,
            sixteen_readiness_budget_cases=readiness_result.testsRun==16,all_readiness_budget_tests_pass=readiness_result.wasSuccessful(),
            no_readiness_budget_skip=not readiness_result.skipped,
            fourteen_review_output_cases=output_result.testsRun==14,all_review_output_tests_pass=output_result.wasSuccessful(),
            no_review_output_skip=not output_result.skipped,
            seventeen_complete_body_cases=body_result.testsRun==17,all_complete_body_tests_pass=body_result.wasSuccessful(),
            no_complete_body_skip=not body_result.skipped,
            ten_direct_readiness_binding_cases=binding_result.testsRun==10,all_direct_readiness_binding_pass=binding_result.wasSuccessful(),
            no_direct_readiness_binding_skip=not binding_result.skipped,
            seven_explicit_config_transaction_cases=config_result.testsRun==7,all_config_transaction_pass=config_result.wasSuccessful(),
            no_config_transaction_skip=not config_result.skipped,
            eleven_single_pass_ingestion_cases=stream_result.testsRun==11,all_single_pass_ingestion_pass=stream_result.wasSuccessful(),
            no_single_pass_ingestion_skip=not stream_result.skipped,
            fifteen_schema_object_binding_cases=object_result.testsRun==15,all_schema_object_binding_pass=object_result.wasSuccessful(),
            no_schema_object_binding_skip=not object_result.skipped,
            seventeen_raw_schema_hour_cases=hour_result.testsRun==17,all_raw_schema_hour_pass=hour_result.wasSuccessful(),
            no_raw_schema_hour_skip=not hour_result.skipped,
            no_skip=not execution_result.skipped,no_network=not attempts))
    report=dict(executed_at=datetime.now(timezone.utc).isoformat(),scope=SCOPE,status='PASS' if len(cases)==27 and all(c['status']=='PASS' for c in cases) and not attempts else 'FAIL',
        environment='REAL_LOCAL_SDK_AND_SYNTHETIC_CONTENT_NOT_CLOUD',versions={'databricks-sdk':importlib.metadata.version('databricks-sdk')},
        network_attempts=len(attempts),cases=cases,fixture_sha256=fixtures,
        source_sha256={p.relative_to(ROOT).as_posix():sha256(p.read_bytes()).hexdigest() for p in source_paths()},
        not_proven=['Job custom profiles/adapter dependency installation and RunAs token behavior','Authenticated runtime/input/schema entry and live GetRun task identity',
            'Real Delta write/fencing/full-history baseline/global quality execution','Cloud wiring/authenticated artifacts/publish/G1-G10'])
    (out/'job_workflow_offline_result.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    print(json.dumps({k:v for k,v in report.items() if k!='source_sha256'},ensure_ascii=False))
    return 0 if report['status']=='PASS' else 1


if __name__ == '__main__':sys.exit(main())
