"""Original terminal-failure reconciliation; real store SQL via SQLite, NOT MySQL/Cloud."""
from copy import deepcopy
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.mysql_run_store import MySQLRunStore
from job_workflow_candidate.cloud import WorkflowHourlyController
from job_workflow_candidate.read_context import inspect_running_task_content
import test_job_workflow_cloud as cloud_fixture
from test_cloud_schedule import SlotCursor


class FailureCursor(SlotCursor):
    def execute(self,sql,params=()):
        super().execute(sql,params)
        if sql.startswith('UPDATE cdc_cloud_run SET status=') and getattr(self.connection,'fail_terminal',False):
            self.connection.fail_terminal=False
            raise RuntimeError('synthetic failure after terminal UPDATE')


class WorkflowFailureTest(unittest.TestCase):
    def setUp(self):
        self.h=cloud_fixture.WorkflowCloudTest('test_whole_success_still_not_publish_or_release')
        self.h.setUp();self.addCleanup(self.h.doCleanups)
        self.h.runs=MySQLRunStore(self.h.db);self.h.kwargs['runs']=self.h.runs
        self.h.controller=WorkflowHourlyController(**self.h.kwargs)
        original=self.h.client.transport
        def transport(method,path,payload):
            if path=='/api/2.2/jobs/run-now':
                self.h.calls.append((method,path,deepcopy(payload)))
                self.assertEqual(method,'POST')
                self.assertEqual({r['owner_binding'] for r in self.h.db.rows('SELECT * FROM cdc_cloud_target_lease')},{self.h.binding.digest})
                self.h.submissions.append(deepcopy(payload));return dict(run_id=100)
            return original(method,path,payload)
        self.h.client.transport=transport
    def failure(self):
        self.h.complete()
        self.h.remote['state']=dict(life_cycle_state='TERMINATED',result_state='FAILED')
        self.h.remote['tasks'][1]['state']=dict(life_cycle_state='TERMINATED',result_state='FAILED')
        for task in self.h.remote['tasks']:
            if task['task_key'].startswith('ods_warehouse_'):
                for field in ('run_id','attempt_number','resolved_values'):task.pop(field,None)
                task['state']=dict(life_cycle_state='SKIPPED',result_state='UPSTREAM_FAILED')
        return self.h.remote
    def row(self):return self.h.db.rows('SELECT * FROM cdc_cloud_run')[0]
    def assert_owned(self):
        self.assertEqual({r['owner_binding'] for r in self.h.db.rows('SELECT * FROM cdc_cloud_target_lease')},{self.h.binding.digest})
    def poll_failure(self):
        with self.assertRaises(ContractError):self.h.controller.poll(self.h.request)
    def test_original_failed_graph_persisted_before_task_failure(self):
        self.h.prepare();self.failure();self.poll_failure()
        self.assertEqual((self.row()['status'],self.row()['run_id']),('FAILED',100));self.assert_owned()
        self.assertIsNone(self.row()['evidence_digest'])
        self.assertEqual(len(self.h.submissions),1)
    def test_restart_after_failed_no_get_submit_repair_or_release(self):
        self.h.prepare();self.failure();self.poll_failure()
        self.assertEqual(self.row()['status'],'FAILED')
        before=deepcopy(self.h.calls)
        self.h.controller=WorkflowHourlyController(**dict(self.h.kwargs,runs=MySQLRunStore(self.h.db)))
        self.poll_failure();self.assertEqual(self.h.calls,before);self.assert_owned()
        with self.assertRaises(ContractError):self.h.controller.publish(self.h.request)
        self.assertEqual(self.h.calls,before);self.assert_owned()
    def test_terminal_store_outage_rolls_back_retry_same_original_run(self):
        self.h.prepare();self.failure();self.h.db.fail_terminal=True
        with patch.object(self.h.db,'cursor',side_effect=lambda:FailureCursor(self.h.db)):
            with self.assertRaisesRegex(RuntimeError,'after terminal UPDATE'):self.h.controller.poll(self.h.request)
        self.assertEqual(self.row()['status'],'SUBMITTED');self.assert_owned()
        self.poll_failure();self.assertEqual(self.row()['status'],'FAILED');self.assert_owned()
        self.assertEqual(len(self.h.submissions),1)
    def test_terminal_failed_parent_with_running_task_not_persisted(self):
        self.h.prepare();self.failure();self.h.remote['tasks'][1]['state']=dict(life_cycle_state='RUNNING')
        self.poll_failure();self.assertEqual(self.row()['status'],'SUBMITTED');self.assert_owned()
    def test_failed_parent_cannot_mask_foreign_missing_repair_override(self):
        self.h.prepare();original=deepcopy(self.failure())
        for change in [lambda r:r['tasks'].pop(),lambda r:r['git_source']['git_snapshot'].update(used_commit='b'*40),
            lambda r:r.update(repair_history=[dict(type='REPAIR')]),lambda r:r.update(overriding_parameters={}),
            lambda r:r['tasks'][1]['resolved_values']['dbt_task']['commands'].append('dbt run')]:
            self.h.remote=deepcopy(original);change(self.h.remote)
            self.poll_failure();self.assertEqual(self.row()['status'],'SUBMITTED');self.assert_owned()
        self.assertEqual(len(self.h.submissions),1)
    def test_active_parent_cannot_promote_failed_child_to_terminal(self):
        self.h.prepare();self.failure();self.h.remote['state']=dict(life_cycle_state='RUNNING')
        self.poll_failure();self.assertEqual(self.row()['status'],'SUBMITTED');self.assert_owned()
    def test_failed_run_never_hydrates_a_running_stage(self):
        self.failure()
        with self.assertRaises(ContractError):inspect_running_task_content(release=self.h.release,binding=self.h.binding,
            parent_run_id=100,task_run_id=102,remote=self.h.remote)
    def test_failed_remote_cannot_regress_previously_persisted_success(self):
        self.h.prepare();self.h.complete();self.h.controller.poll(self.h.request)
        self.assertEqual(self.row()['status'],'REMOTE_SUCCEEDED');self.failure();self.poll_failure()
        self.assertEqual(self.row()['status'],'REMOTE_SUCCEEDED');self.assert_owned()
    def test_unknown_termination_or_result_never_terminalizes(self):
        self.h.prepare();original=deepcopy(self.failure())
        for change in [lambda r:r['state'].update(result_state='UNREVIEWED'),
            lambda r:r.update(status=dict(state='TERMINATED',termination_details=dict(code='UNREVIEWED',type='CLIENT_ERROR'))),
            lambda r:r['tasks'][1].update(state=dict(life_cycle_state='TERMINATED',result_state='UNREVIEWED'))]:
            self.h.remote=deepcopy(original);change(self.h.remote);self.poll_failure()
            self.assertEqual(self.row()['status'],'SUBMITTED');self.assert_owned()
    def test_failed_descendant_cannot_bypass_original_successful_ancestors(self):
        self.h.prepare();self.failure();self.h.remote['tasks'][0]['state']=dict(life_cycle_state='TERMINATED',result_state='FAILED')
        self.poll_failure();self.assertEqual(self.row()['status'],'SUBMITTED');self.assert_owned()
    def test_schema_failure_all_unexecuted_descendants_persist_failed(self):
        self.h.prepare();self.failure();self.h.remote['tasks'][0]['state']=dict(life_cycle_state='TERMINATED',result_state='FAILED')
        for task in self.h.remote['tasks'][1:]:
            for field in ('run_id','attempt_number','resolved_values'):task.pop(field,None)
            task['state']=dict(life_cycle_state='SKIPPED',result_state='UPSTREAM_FAILED')
        self.poll_failure();self.assertEqual(self.row()['status'],'FAILED');self.assert_owned()
    def test_terminal_cancel_flag_requires_boolean_not_authorization(self):
        self.h.prepare();original=deepcopy(self.failure())
        for value in [1,'true',None]:
            self.h.remote=deepcopy(original);self.h.remote['state']['user_cancelled_or_timedout']=value
            self.poll_failure();self.assertEqual(self.row()['status'],'SUBMITTED');self.assert_owned()
        self.h.remote=deepcopy(original);self.h.remote['state']['user_cancelled_or_timedout']=True
        self.h.remote['state']['result_state']='CANCELED';self.poll_failure()
        self.assertEqual(self.row()['status'],'FAILED');self.assert_owned()
    def test_preferred_terminal_failed_with_skipped_without_ids(self):
        self.h.prepare();self.failure()
        for item in [self.h.remote,*self.h.remote['tasks']]:
            state=item.pop('state')
            code='SUCCESS' if state.get('result_state')=='SUCCESS' else ('SKIPPED' if item.get('run_id') is None else 'RUN_EXECUTION_ERROR')
            item['status']=dict(state='TERMINATED',termination_details=dict(code=code,type='SUCCESS' if code=='SUCCESS' else 'CLIENT_ERROR'))
        self.poll_failure();self.assertEqual(self.row()['status'],'FAILED');self.assert_owned()
    def test_preferred_failed_descendant_requires_successful_ancestors(self):
        self.h.prepare();self.failure()
        for item in [self.h.remote,*self.h.remote['tasks']]:
            state=item.pop('state')
            code='SUCCESS' if state.get('result_state')=='SUCCESS' else ('SKIPPED' if item.get('run_id') is None else 'RUN_EXECUTION_ERROR')
            item['status']=dict(state='TERMINATED',termination_details=dict(code=code,type='SUCCESS' if code=='SUCCESS' else 'CLIENT_ERROR'))
        self.h.remote['tasks'][0]['status']=dict(state='TERMINATED',termination_details=dict(code='RUN_EXECUTION_ERROR',type='CLIENT_ERROR'))
        self.poll_failure();self.assertEqual(self.row()['status'],'SUBMITTED');self.assert_owned()
    def test_terminal_conflicting_or_unstarted_invented_identity_refused(self):
        self.h.prepare();original=deepcopy(self.failure())
        for change in [lambda r:r.update(status=dict(state='RUNNING')),
            lambda r:r['tasks'][-1].update(resolved_values={}),lambda r:r['tasks'][-1].update(attempt_number=0),
            lambda r:r['tasks'][-1].update(run_id=True),lambda r:r['tasks'][1].update(status=dict(state='RUNNING'))]:
            self.h.remote=deepcopy(original);change(self.h.remote);self.poll_failure()
            self.assertEqual(self.row()['status'],'SUBMITTED');self.assert_owned()


if __name__=='__main__':unittest.main()
