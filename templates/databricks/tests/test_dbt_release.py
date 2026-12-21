"""Preferred dbt Task synthetic contracts; not Cloud or SQL write validation."""
from copy import deepcopy
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
import shlex
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError, strict_json
from overseas_cdc.dbt_release import DbtTaskRelease, PARAMETERS
from overseas_cdc.remote_jobs import canonical
import test_remote_jobs as jobs


def fixture():
    release=DbtTaskRelease(region='us-east-1',workspace_id=1,job_id=42,settings_digest='e'*64,
        git_url='https://github.com/example/private-cdc',git_provider='gitHub',git_commit='1'*40,
        task_key='ods_build',project_directory='templates/dbt/databricks_cdc',warehouse_id='0123456789abcdef',
        catalog='c',schema='s',model='ods_binlog',command_cluster_id='approved-dbt-command-compute',
        service_principal_name='approved-sp')
    settings=dict(name='cdc_dbt_release_content_candidate',max_concurrent_runs=1,
        git_source=release.git_spec(),run_as={'service_principal_name':release.service_principal_name},
        parameters=[dict(name=k,default='') for k in PARAMETERS],tasks=[release.task_spec()])
    release=replace(release,settings_digest=sha256(canonical(settings).encode('utf-8')).hexdigest())
    binding=jobs.binding(release_digest=release.digest)
    task=dict(task_key=release.task_key,run_id=101,attempt_number=0,dbt_task=release.dbt_spec(),
        existing_cluster_id=release.command_cluster_id,libraries=release.task_spec()['libraries'],
        timeout_seconds=release.task_timeout_seconds,resolved_values={'dbt_task':{'commands':release.commands(binding,100,101)}},
        state={'life_cycle_state':'RUNNING'})
    remote=dict(run_id=100,job_id=42,run_type='JOB_RUN',attempt_number=0,original_attempt_run_id=100,
        job_parameters=binding.job_parameters(),repair_history=[],tasks=[task],
        git_source={**release.git_spec(),'git_snapshot':{'used_commit':release.git_commit}},state={'life_cycle_state':'RUNNING'})
    return release,settings,binding,remote


class DbtReleaseTest(unittest.TestCase):
    def setUp(self):self.release,self.settings,self.binding,self.remote=fixture()
    def check(self):return self.release.validate_run(self.remote,self.binding,100,101)
    def reseal(self,settings):return replace(self.release,settings_digest=sha256(canonical(settings).encode('utf-8')).hexdigest())
    def test_exact_preferred_release_settings_and_run_read_only(self):
        before=deepcopy(self.remote);self.release.validate_settings(self.settings)
        self.assertEqual(self.check()['task_key'],'ods_build');self.assertEqual(self.remote,before)
        self.assertIn('dbt_task',self.settings['tasks'][0]);self.assertNotIn('spark_python_task',self.settings['tasks'][0])
    def test_fixed_release_bytes_require_independent_expected_digest(self):
        raw=canonical(self.release.__dict__).encode('utf-8')
        self.assertEqual(DbtTaskRelease.from_bytes(raw,self.release.digest),self.release)
        for changed,digest in [(raw,'0'*64),(b' '+raw,sha256(b' '+raw).hexdigest()),(b'{}',sha256(b'{}').hexdigest())]:
            with self.subTest(raw=changed),self.assertRaises(ContractError):DbtTaskRelease.from_bytes(changed,digest)
        value=dict(self.release.__dict__,approved=True);raw=canonical(value).encode()
        with self.assertRaises(ContractError):DbtTaskRelease.from_bytes(raw,sha256(raw).hexdigest())
    def test_identity_path_compute_model_timeout_validation(self):
        for values in [dict(git_commit='main'),dict(git_url='https://token@github.com/repo'),dict(project_directory='../dbt'),
            dict(project_directory='dbt//x'),dict(project_directory='dbt/[x]'),dict(project_directory='dbt\\x'),
            dict(project_directory='dbt\nx'),dict(warehouse_id='unknown'),dict(warehouse_id=True),dict(catalog='c;DROP'),
            dict(model='arbitrary'),dict(command_cluster_id=' c'),dict(service_principal_name='sp\n'),
            dict(task_timeout_seconds=True),dict(task_timeout_seconds=0),dict(task_timeout_seconds=86401)]:
            with self.subTest(values=values),self.assertRaises(ContractError):replace(self.release,**values)
    def test_one_blocking_build_has_all_exact_binding_parameters(self):
        command=self.release.commands(self.binding,100,101)[0];argv=shlex.split(command)
        self.assertEqual(argv[:7],['dbt','build','--select','ods_binlog','--indirect-selection','eager','--vars'])
        variables=strict_json(argv[7]);self.assertEqual(len(argv),8)
        for key,value in self.binding.job_parameters().items():self.assertEqual(variables[key],value)
        self.assertEqual(variables['cdc_parent_run_id'],'100');self.assertEqual(variables['cdc_task_run_id'],'101')
        self.assertNotIn('cdc_select_sql',variables);self.assertNotIn('cdc_target_table',variables)
        self.assertNotIn('approved',variables) # missing trusted hydration MUST remain a real blocker
    def test_shell_argument_preserves_special_region_without_injection(self):
        # Illegal region remains rejected; only the serialization helper is exercised
        # with adversarial text. This helper never authorizes a JobBinding.
        text="us'$(id)"
        with self.assertRaises(ContractError):replace(self.release,region=text)
        argv=shlex.split(self.release._command({'cdc_region':text},100,101));self.assertEqual(len(argv),8)
        self.assertEqual(strict_json(argv[7])['cdc_region'],text)
    def test_settings_digest_cannot_approve_profile_task_or_command_drift(self):
        for key,value in [('profiles_directory','x'),('warehouse_id','fedcba9876543210'),('source','WORKSPACE'),
            ('commands',['dbt run']),('commands',['dbt build --profiles-dir /tmp/other']),('catalog','other')]:
            s=deepcopy(self.settings);s['tasks'][0]['dbt_task'][key]=value
            with self.subTest(key=key,value=value),self.assertRaises(ContractError):self.reseal(s).validate_settings(s)
        for key,value in [('max_retries',True),('max_retries',1),('retry_on_timeout',True),('timeout_seconds',True),
            ('existing_cluster_id','other'),('spark_python_task',{}),('depends_on',[{'task_key':'other'}]),('run_if','ALL_DONE')]:
            s=deepcopy(self.settings);s['tasks'][0][key]=value
            with self.subTest(key=key,value=value),self.assertRaises(ContractError):self.reseal(s).validate_settings(s)
    def test_settings_scheduler_extra_task_run_as_and_parameters_rejected(self):
        for field,value in [('schedule',{}),('trigger',{}),('continuous',{}),('tasks',[]),('tasks',self.settings['tasks']*2),
            ('run_as',{'user_name':'user'}),('run_as',{'service_principal_name':'different'}),('parameters',[]),('max_concurrent_runs',True)]:
            s=deepcopy(self.settings);s[field]=value
            with self.subTest(field=field),self.assertRaises(ContractError):self.reseal(s).validate_settings(s)
    def test_unapproved_dependency_versions_rejected_even_rehashed(self):
        s=deepcopy(self.settings);s['tasks'][0]['libraries'][0]['pypi']['package']='dbt-core>=1.10'
        with self.assertRaises(ContractError):self.reseal(s).validate_settings(s)
    def test_actual_dbt_project_warehouse_resolved_values_compute_rejected(self):
        for key,value in [('warehouse_id','fedcba9876543210'),('commands',['dbt run']),('source','WORKSPACE'),('profiles_directory','other')]:
            remote=deepcopy(self.remote);remote['tasks'][0]['dbt_task'][key]=value
            with self.subTest(key=key),self.assertRaises(ContractError):self.release.validate_run(remote,self.binding,100,101)
        for field,value in [('resolved_values',{}),('resolved_values',{'dbt_task':{'commands':['dbt run']}}),('existing_cluster_id','other'),
            ('spark_python_task',{}),('disabled',True),('depends_on',[{'task_key':'other'}])]:
            remote=deepcopy(self.remote);remote['tasks'][0][field]=value
            with self.subTest(field=field),self.assertRaises(ContractError):self.release.validate_run(remote,self.binding,100,101)
    def test_actual_alternate_compute_and_cluster_instance_are_rejected(self):
        for key,value in [('new_cluster',{}),('job_cluster_key','other'),('environment_key','other'),
            ('cluster_instance',{}),('cluster_instance',{'cluster_id':'other'}),
            ('cluster_instance',{'cluster_id':True})]:
            remote=deepcopy(self.remote);remote['tasks'][0][key]=value
            with self.subTest(key=key,value=value),self.assertRaises(ContractError):
                self.release.validate_run(remote,self.binding,100,101)
        remote=deepcopy(self.remote);remote['tasks'][0]['cluster_instance']={'cluster_id':self.release.command_cluster_id}
        self.release.validate_run(remote,self.binding,100,101)
    def test_actual_dependencies_and_timeout_cannot_drift_or_disappear(self):
        for field,value in [('libraries',[]),('libraries',None),('libraries',[{'pypi':{'package':'dbt-core>=1.10'}}]),
            ('timeout_seconds',0),('timeout_seconds',True),('timeout_seconds',3601)]:
            remote=deepcopy(self.remote);remote['tasks'][0][field]=value
            with self.subTest(field=field,value=value),self.assertRaises(ContractError):
                self.release.validate_run(remote,self.binding,100,101)
        for field in ['libraries','timeout_seconds']:
            remote=deepcopy(self.remote);del remote['tasks'][0][field]
            with self.subTest(missing=field),self.assertRaises(ContractError):
                self.release.validate_run(remote,self.binding,100,101)
    def test_original_parent_task_git_history_and_parameters_required(self):
        for field,value in [('run_id',101),('job_id',True),('attempt_number',False),('original_attempt_run_id',True),
            ('run_type','SUBMIT_RUN'),('repair_history',[{'type':'REPAIR'}]),('job_parameters',{}),('git_source',{}),('tasks',[])]:
            remote=deepcopy(self.remote);remote[field]=value
            with self.subTest(field=field),self.assertRaises(ContractError):self.release.validate_run(remote,self.binding,100,101)
        remote=deepcopy(self.remote);del remote['repair_history']
        with self.assertRaises(ContractError):self.release.validate_run(remote,self.binding,100,101)
        for field,value in [('run_id',100),('attempt_number',False),('task_key','foreign')]:
            remote=deepcopy(self.remote);remote['tasks'][0][field]=value
            with self.subTest(field=field),self.assertRaises(ContractError):self.release.validate_run(remote,self.binding,100,101)
    def test_terminal_job_or_task_cannot_grant_write_permission(self):
        for index in [None,0]:
            remote=deepcopy(self.remote);v=remote if index is None else remote['tasks'][index]
            v['state']={'life_cycle_state':'TERMINATED','result_state':'SUCCESS'}
            with self.subTest(index=index),self.assertRaises(ContractError):self.release.validate_run(remote,self.binding,100,101)
    def test_preferred_task_state_cannot_hide_termination_details(self):
        for details in [{'type':'SUCCESS','code':'SUCCESS'},{'type':'FAILURE'},'bad']:
            remote=deepcopy(self.remote);remote['tasks'][0]['status']={'state':'RUNNING','termination_details':details}
            with self.subTest(details=details),self.assertRaises(ContractError):self.release.validate_run(remote,self.binding,100,101)
    def test_parent_task_and_physical_target_binding_must_match(self):
        for b in [replace(self.binding,release_digest='0'*64),replace(self.binding,workspace_id=2),replace(self.binding,target_tables=('other.s.ods',))]:
            with self.subTest(binding=b),self.assertRaises(ContractError):self.release.commands(b,100,101)
        for ids in [(100,100),(True,101),(100,False),(100,0)]:
            with self.subTest(ids=ids),self.assertRaises(ContractError):self.release.commands(self.binding,*ids)
    def test_existing_cloud_controller_does_not_silently_enable_incomplete_dbt_release(self):
        import test_cloud_schedule as schedule
        with self.assertRaises(ContractError):schedule.RemoteHourlyController(deployment_digest='a'*64,release=self.release,
            config_bytes=schedule.input_config(),metastore_id=self.binding.metastore_id,target_tables=self.binding.target_tables,
            directories=(schedule.DirectorySpec('b','data/a','business'),schedule.DirectorySpec('b','schema/a','schema')),
            slots=None,runs=None,client=None,s3=None,authority=None)

if __name__=='__main__':unittest.main()
