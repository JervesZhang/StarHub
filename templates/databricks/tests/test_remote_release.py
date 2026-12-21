"""Synthetic release/API/SQLite contract tests; NOT Cloud authorization/commits."""
from copy import deepcopy
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.remote_jobs import canonical
from overseas_cdc.remote_release import RemoteRelease, RemoteWriteGuard
from overseas_cdc.mysql_run_store import MySQLRunStore
from test_mysql_run_store import SqlShapeConnection
from test_remote_jobs import binding


def fixture():
    release=RemoteRelease(region='us-east-1',workspace_id=1,job_id=42,settings_digest='e'*64,
        git_url='https://github.com/example/private-cdc',git_provider='gitHub',git_commit='1'*40,
        task_key='cdc_writer',python_file='templates/databricks/remote_guarded_entry.py')
    settings=dict(name='cdc_remote_candidate',max_concurrent_runs=1,run_as={'service_principal_name':'approved-sp'},
        git_source=release.git_spec(),tasks=[dict(task_key=release.task_key,max_retries=0,
        spark_python_task=dict(python_file=release.python_file,source='GIT',parameters=release.task_parameters_template()),
        existing_cluster_id='candidate-approved-compute')])
    release=replace(release,settings_digest=sha256(canonical(settings).encode()).hexdigest())
    inputs=[canonical({'kind':kind}).encode() for kind in ('config','readiness','schema')]
    b=binding(release_digest=release.digest,config_digest=sha256(inputs[0]).hexdigest(),
              readiness_digest=sha256(inputs[1]).hexdigest(),schema_snapshot_digest=sha256(inputs[2]).hexdigest())
    task=dict(task_key=release.task_key,run_id=101,attempt_number=0,state={'life_cycle_state':'RUNNING'},
        spark_python_task=deepcopy(settings['tasks'][0]['spark_python_task']),
        resolved_values={'spark_python_task':{'parameters':release.task_parameters(b,100,101)}})
    remote=dict(run_id=100,job_id=42,run_type='JOB_RUN',attempt_number=0,original_attempt_run_id=100,
        state={'life_cycle_state':'RUNNING'},job_parameters=b.job_parameters(),repair_history=[],tasks=[task],
        git_source={**release.git_spec(),'git_snapshot':{'used_commit':release.git_commit}})
    return release,settings,b,inputs,remote


class RemoteReleaseTest(unittest.TestCase):
    def setUp(self):
        self.release,self.settings,self.b,self.inputs,self.remote=fixture()
        from test_dbt_load_plan import fixture as content_fixture
        context=content_fixture();plan=context['frozen'];self.request=plan.request;self.directories=context['directories']
        self.inputs=[plan.config_bytes,plan.readiness_bytes,plan.schema_bytes]
        self.b=replace(plan.binding,release_digest=self.release.digest)
        self.remote['job_parameters']=self.b.job_parameters()
        self.remote['tasks'][0]['resolved_values']['spark_python_task']['parameters']=self.release.task_parameters(self.b,100,101)
        self.db=SqlShapeConnection();self.addCleanup(self.db.db.close);self.store=MySQLRunStore(self.db)
        self.store.bind_and_lease(self.b);self.store.record_run(self.b.digest,100)
        test=self
        class Client:
            def inspect(self,run_id,**kw):
                test.assertEqual(run_id,100);test.assertEqual(kw,{'include_history':True,'include_resolved_values':True})
                return deepcopy(test.remote)
        self.guard=RemoteWriteGuard(release=self.release,store=self.store,client=Client(),request=self.request,directories=self.directories)
    def check(self):
        return self.guard.check(binding=self.b,run_id=100,task_run_id=101,
            config_bytes=self.inputs[0],readiness_bytes=self.inputs[1],schema_bytes=self.inputs[2])
    def reseal_settings(self):
        return replace(self.release,settings_digest=sha256(canonical(self.settings).encode()).hexdigest())
    def assert_owners_retained(self):
        self.assertEqual({r['owner_binding'] for r in self.db.rows('SELECT * FROM cdc_cloud_target_lease')},{self.b.digest})
    def test_exact_release_and_run_guard_is_read_only(self):
        self.release.validate_settings(self.settings)
        before=self.db.rows('SELECT * FROM cdc_cloud_run')
        self.assertIn('NOT_COMMIT_PROOF',self.check()['scope'])
        self.assertEqual(before,self.db.rows('SELECT * FROM cdc_cloud_run'));self.assert_owners_retained()
    def test_release_requires_external_digest_and_canonical_bytes(self):
        raw=canonical(self.release.__dict__).encode();digest=sha256(raw).hexdigest()
        self.assertEqual(RemoteRelease.from_bytes(raw,digest),self.release)
        with self.assertRaises(ContractError):RemoteRelease.from_bytes(raw,'f'*64)
        raw=b' '+raw
        with self.assertRaises(ContractError):RemoteRelease.from_bytes(raw,sha256(raw).hexdigest())
    def test_release_rejects_git_secrets_and_unsafe_paths(self):
        for values in [dict(git_commit='main'),dict(git_url='https://token@github.com/repo'),dict(git_url='https://github.com/repo?token=x'),dict(python_file='../entry.py'),dict(python_file='/entry.py'),dict(python_file='x\\entry.py'),dict(workspace_id=True)]:
            with self.subTest(values=values),self.assertRaises(ContractError):replace(self.release,**values)
    def test_settings_fingerprint_does_not_approve_unsafe_scheduler(self):
        for field in ('schedule','continuous','trigger'):
            with self.subTest(field=field):
                self.settings[field]={}
                with self.assertRaises(ContractError):self.reseal_settings().validate_settings(self.settings)
                self.settings.pop(field)
    def test_settings_requires_single_guarded_git_writer(self):
        for mutation in ['multi','workspace','retries','run_as','disabled']:
            with self.subTest(mutation=mutation):
                settings=deepcopy(self.settings)
                if mutation=='multi':settings['tasks']*=2
                if mutation=='workspace':settings['tasks'][0]['spark_python_task']['source']='WORKSPACE'
                if mutation=='retries':settings['tasks'][0]['max_retries']=1
                if mutation=='run_as':settings['run_as']={'user_name':'admin'}
                if mutation=='disabled':settings['tasks'][0]['disabled']=True
                release=replace(self.release,settings_digest=sha256(canonical(settings).encode()).hexdigest())
                with self.assertRaises(ContractError):release.validate_settings(settings)
    def test_preflight_settings_hash_cannot_hide_actual_git_change(self):
        self.release.validate_settings(self.settings)
        self.remote['git_source']['git_snapshot']['used_commit']='2'*40
        with self.assertRaises(ContractError):self.check()
        self.assert_owners_retained()
    def test_actual_task_entry_or_source_change_blocks(self):
        for field,value in [('python_file','other.py'),('source','WORKSPACE')]:
            with self.subTest(field=field):
                spec=self.remote['tasks'][0]['spark_python_task'];old=spec[field];spec[field]=value
                with self.assertRaises(ContractError):self.check()
                spec[field]=old
        self.assert_owners_retained()
    def test_actual_resolved_parameters_change_blocks(self):
        self.remote['tasks'][0]['resolved_values']['spark_python_task']['parameters'][0]='{}'
        with self.assertRaises(ContractError):self.check()
        self.assert_owners_retained()
    def test_missing_history_attempt_or_git_snapshot_blocks(self):
        for field in ['repair_history','attempt_number','original_attempt_run_id','git_source']:
            with self.subTest(field=field):
                value=self.remote.pop(field)
                with self.assertRaises(ContractError):self.check()
                self.remote[field]=value
    def test_actual_extra_task_or_retry_blocks(self):
        self.remote['tasks']*=2
        with self.assertRaises(ContractError):self.check()
        self.remote['tasks']=self.remote['tasks'][:1];self.remote['tasks'][0]['attempt_number']=1
        with self.assertRaises(ContractError):self.check()
    def test_terminal_or_conflicting_task_status_blocks(self):
        self.remote['tasks'][0]['state']['life_cycle_state']='TERMINATED'
        with self.assertRaises(ContractError):self.check()
        self.remote['tasks'][0]['state']['life_cycle_state']='RUNNING'
        self.remote['tasks'][0]['status']={'state':'TERMINATING'}
        with self.assertRaises(ContractError):self.check()
    def test_input_mutation_blocks_before_api_or_ownership_check(self):
        self.inputs[0]=canonical({'kind':'other'}).encode()
        self.guard.client.inspect=lambda *a,**kw:self.fail('must reject input before remote API')
        with self.assertRaises(ContractError):self.check()
        self.assert_owners_retained()
    def test_content_digest_does_not_allow_ambiguous_json(self):
        self.inputs[0]=b'{"a":1,"a":2}'
        self.b=replace(self.b,config_digest=sha256(self.inputs[0]).hexdigest())
        with self.assertRaises(ContractError):self.check()
    def test_ownership_loss_blocks_without_reclaim(self):
        self.db.db.execute('UPDATE cdc_cloud_target_lease SET owner_binding=NULL')
        with self.assertRaises(ContractError):self.check()
        self.assertEqual({r['owner_binding'] for r in self.db.rows('SELECT * FROM cdc_cloud_target_lease')},{None})
    def test_remote_cannot_adopt_intent_during_record_run_gap(self):
        self.db.db.execute("UPDATE cdc_cloud_run SET status='INTENT',run_id=NULL")
        with self.assertRaises(ContractError):self.check()
        self.assertEqual(self.store.bind_and_lease(self.b).status,'INTENT');self.assert_owners_retained()
    def test_terminal_ledger_status_blocks_no_unlock(self):
        self.store.record_terminal(self.b.digest,'REMOTE_SUCCEEDED')
        with self.assertRaises(ContractError):self.check()
        self.assert_owners_retained()
    def test_other_run_id_cannot_use_existing_owner(self):
        with self.assertRaises(ContractError):self.store.assert_prewrite_owner(self.b,102)
        self.assert_owners_retained()

    def test_task_git_override_and_fanout_not_approved_even_if_settings_resealed(self):
        for field in ['git_source','for_each_task']:
            with self.subTest(field=field):
                self.settings['tasks'][0][field]={}
                with self.assertRaises(ContractError):self.reseal_settings().validate_settings(self.settings)
                self.settings['tasks'][0].pop(field)
    def test_missing_or_bool_task_status_ids_do_not_grant_write(self):
        for field,value in [('run_id',True),('attempt_number',False),('resolved_values',None),('state',None)]:
            with self.subTest(field=field):
                task=self.remote['tasks'][0];old=task[field];task[field]=value
                with self.assertRaises(ContractError):self.check()
                task[field]=old
