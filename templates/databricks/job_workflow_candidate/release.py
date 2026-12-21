"""Exact multi-source evolve -> all ODS builds -> warehouse builds CONTENT graph.

No authenticated registry, input capture, live Run validation, write authorization
or publication. Cloud assembly intentionally does NOT accept this release. Custom
profile mode has no warehouse/catalog/schema fields on dbt_task; the independently
reviewed profiles file binds SQL Warehouse. Never infer approval from a digest.
"""
from dataclasses import dataclass, asdict
from hashlib import sha256
import re
from uuid import UUID
from overseas_cdc.contracts import ContractError, ident, table, strict_json
from overseas_cdc.dbt_release import DbtTaskRelease, PARAMETERS
from overseas_cdc.dbt_quality import LOCAL_MODELS, verify_build_content, parse_artifact
from overseas_cdc.remote_jobs import JobBinding, RunRecord, canonical, inspect_outcome


@dataclass(frozen=True)
class SourceScope:
    instance: str
    database: str
    source_table: str
    ods_target: str
    warehouse_target: str

    def __post_init__(self):
        for value in (self.instance,self.database,self.source_table):ident(value)
        for value in (self.ods_target,self.warehouse_target):
            if not isinstance(value,str) or value!=value.lower():raise ContractError('canonical lowercase physical target required')
            table(value)
        if self.ods_target==self.warehouse_target:raise ContractError('distinct binlog and warehouse targets required')

    @property
    def key(self):return (self.instance,self.database,self.source_table)

    def task_key(self,model):
        if model not in LOCAL_MODELS:raise ContractError('fixed CDC stage required')
        return model+'_'+sha256(canonical(self.key).encode()).hexdigest()[:32]


@dataclass(frozen=True)
class WorkflowRelease:
    region: str
    workspace_id: int
    job_id: int
    git_url: str
    git_provider: str
    git_commit: str
    command_cluster_id: str
    schema_cluster_id: str
    service_principal_name: str
    databricks_host: str
    warehouse_id: str
    catalog: str
    schema: str
    sources: tuple[SourceScope,...]
    task_timeout_seconds: int = 3600
    adapter_version: str = "0.1.43"

    project_directory = 'templates/databricks/dbt_adapter_candidate/dbt/include/overseas_cdc_candidate/example_project'
    profiles_directory = 'templates/databricks/job_workflow_candidate/profiles'
    schema_entry = 'templates/databricks/job_workflow_candidate/schema_entry.py'

    def __post_init__(self):
        if self.adapter_version!='0.1.43':raise ContractError('fixed independently packaged adapter version required')
        # Reuse reviewed identity validation, never its single-task execution scope.
        DbtTaskRelease(self.region,self.workspace_id,self.job_id,'0'*64,self.git_url,self.git_provider,
            self.git_commit,'schema_evolve',self.project_directory,self.warehouse_id,self.catalog,self.schema,
            'ods_binlog',self.command_cluster_id,self.service_principal_name,self.task_timeout_seconds)
        if not isinstance(self.schema_cluster_id,str) or not re.fullmatch('[A-Za-z0-9_-]{1,128}',self.schema_cluster_id):
            raise ContractError('fixed schema command compute required')
        if not isinstance(self.databricks_host,str) or not re.fullmatch('https://[a-z0-9]+(?:[.-][a-z0-9]+)*',self.databricks_host):
            raise ContractError('canonical fixed HTTPS SQL Warehouse host required')
        if (not isinstance(self.sources,tuple) or not 1<=len(self.sources)<=49 or
            any(not isinstance(s,SourceScope) for s in self.sources)):
            raise ContractError('1..49 independently scoped sources required')
        if len({s.key for s in self.sources})!=len(self.sources):raise ContractError('duplicate source identity')
        if tuple(sorted(self.sources,key=lambda s:s.key))!=self.sources:raise ContractError('canonical source order required')
        targets=[t for s in self.sources for t in (s.ods_target,s.warehouse_target)]
        if len(set(targets))!=len(targets):raise ContractError('duplicate physical target across all stages')
        if any(t.split('.')[:2]!=[self.catalog.lower(),self.schema.lower()] for t in targets):
            raise ContractError('all scoped targets must match fixed SQL Warehouse profile catalog/schema')
        keys=[s.task_key(m) for s in self.sources for m in LOCAL_MODELS]
        if len(set(keys))!=len(keys):raise ContractError('task-key collision')

    def document(self):return asdict(self)

    @property
    def digest(self):return sha256(canonical(self.document()).encode()).hexdigest()

    @classmethod
    def from_bytes(cls,raw,expected_digest):
        if not isinstance(raw,bytes) or not raw or len(raw)>262144 or sha256(raw).hexdigest()!=expected_digest:
            raise ContractError('independently approved exact bounded workflow bytes required')
        value=strict_json(raw)
        if not isinstance(value,dict) or set(value)!=set(cls.__dataclass_fields__):raise ContractError('exact workflow fields required')
        try:
            value['sources']=tuple(SourceScope(**s) for s in value['sources'])
            result=cls(**value)
        except (TypeError,KeyError):raise ContractError('invalid workflow source shape') from None
        if canonical(result.document()).encode()!=raw:raise ContractError('canonical workflow bytes required')
        return result

    @property
    def targets(self):return tuple(sorted(t for s in self.sources for t in (s.ods_target,s.warehouse_target)))

    def profile_bytes(self):
        # Commit this independently reviewed file at profiles_directory. Token is
        # supplied only by Databricks Run As injection, never caller vars or Git.
        return ("databricks_cdc:\n  target: fixed_warehouse\n  outputs:\n    fixed_warehouse:\n"
            "      type: overseas_cdc_candidate\n      catalog: "+self.catalog+"\n      schema: "+self.schema+
            "\n      host: "+self.databricks_host+"\n      http_path: /sql/1.0/warehouses/"+self.warehouse_id+
            "\n      token: \"{{ env_var('DBT_ACCESS_TOKEN') }}\"\n      threads: 1\n").encode()

    def _variables(self,model):
        return dict({k:'{{job.parameters.'+k+'}}' for k in PARAMETERS},cdc_load_model=model,
                    cdc_parent_run_id='{{job.run_id}}',cdc_task_run_id='{{task.run_id}}')

    def _task_base(self,key):
        return dict(task_key=key,max_retries=0,retry_on_timeout=False,
                    timeout_seconds=self.task_timeout_seconds,run_if='ALL_SUCCESS')

    def tasks(self):
        # Resolve source via the independently fixed task-key/run registry, not a
        # CLI table/SQL/target variable. That authenticated runtime is still absent.
        tasks=[dict(self._task_base('schema_evolve'),existing_cluster_id=self.schema_cluster_id,
            spark_python_task=dict(python_file=self.schema_entry,source='GIT',parameters=[
                canonical({k:'{{job.parameters.'+k+'}}' for k in PARAMETERS}),
                '--job-run-id','{{job.run_id}}','--task-run-id','{{task.run_id}}']))]
        ods_keys=[s.task_key('ods_binlog') for s in sorted(self.sources,key=lambda s:s.key)]
        for model in LOCAL_MODELS:
            for source in sorted(self.sources,key=lambda s:s.key):
                key=source.task_key(model)
                command='dbt build --select '+model+' --indirect-selection eager --vars '+"'"+canonical(self._variables(model))+"'"
                tasks.append(dict(self._task_base(key),depends_on=[dict(task_key=k) for k in
                    (['schema_evolve'] if model=='ods_binlog' else ods_keys)],
                    existing_cluster_id=self.command_cluster_id,libraries=[
                        dict(pypi=dict(package='dbt-core==1.10.15')),
                        dict(pypi=dict(package='dbt-databricks==1.10.15')),
                        dict(pypi=dict(package='dbt-overseas-cdc-candidate=='+self.adapter_version))],
                    dbt_task=dict(commands=[command],project_directory=self.project_directory,source='GIT',
                                  profiles_directory=self.profiles_directory)))
        return tasks

    def settings(self):
        return dict(name='overseas_cdc_workflow_CONTENT_NOT_DEPLOYABLE',max_concurrent_runs=1,
            git_source=dict(git_url=self.git_url,git_provider=self.git_provider,git_commit=self.git_commit),
            run_as=dict(service_principal_name=self.service_principal_name),
            parameters=[dict(name=k,default='') for k in PARAMETERS],tasks=self.tasks())

    def validate_bundle(self,settings,profile):
        if not isinstance(settings,dict) or canonical(settings)!=canonical(self.settings()):
            raise ContractError('exact complete fixed workflow graph/compute/dependencies required')
        if profile!=self.profile_bytes():raise ContractError('exact fixed manual SQL Warehouse profile required')
        return dict(scope='WORKFLOW_CONTENT_ONLY_NOT_APPROVAL',release_sha256=self.digest,
                    settings_sha256=sha256(canonical(settings).encode()).hexdigest(),profile_sha256=sha256(profile).hexdigest())

    def source_for_task(self,task_key):
        values=[(s,m) for s in self.sources for m in LOCAL_MODELS if s.task_key(m)==task_key]
        if len(values)!=1:raise ContractError('exact independently scoped dbt task key required')
        return values[0]

    def verify_task_artifacts(self,binding,parent_run_id,task_run_id,task_key,manifest_bytes,results_bytes):
        if not isinstance(binding,JobBinding) or (binding.region,binding.workspace_id,binding.job_id,binding.release_digest,binding.target_tables)!=(
                self.region,self.workspace_id,self.job_id,self.digest,self.targets):
            raise ContractError('fixed complete workflow binding required')
        if any(type(n) is not int or not 1<=n<=2**63-1 for n in (parent_run_id,task_run_id)) or parent_run_id==task_run_id:
            raise ContractError('distinct bounded parent and individual task run ids required')
        source,model=self.source_for_task(task_key)
        models=('model.databricks_cdc.'+model,)
        tests=tuple('test.databricks_cdc.'+n for n in LOCAL_MODELS[model])
        target=source.ods_target if model=='ods_binlog' else source.warehouse_target
        if any(not isinstance(raw,bytes) or not raw or len(raw)>32*1024*1024 for raw in (manifest_bytes,results_bytes)):
            raise ContractError('bounded immutable per-task artifacts required')
        results=parse_artifact(results_bytes)
        args=results.get('args')
        expected_vars=dict(binding.job_parameters(),cdc_load_model=model,cdc_parent_run_id=str(parent_run_id),cdc_task_run_id=str(task_run_id))
        if not isinstance(args,dict) or canonical(args.get('vars'))!=canonical(expected_vars):
            raise ContractError('actual build vars must match complete fixed task identities')
        manifest=parse_artifact(manifest_bytes)
        nodes=manifest.get('nodes',{})
        if not isinstance(nodes,dict):raise ContractError('complete manifest node map required')
        for test in tests:
            node=nodes.get(test)
            config=node.get('config') if isinstance(node,dict) else None
            dependencies=node.get('depends_on') if isinstance(node,dict) else None
            if not isinstance(config,dict) or config.get('severity')!='error' or not isinstance(dependencies,dict) or dependencies.get('nodes')!=list(models):
                raise ContractError('exact scoped blocking error-severity tests required')
        meta=verify_build_content((target,),models,tests,manifest_bytes,results_bytes)
        return dict(scope='SCOPED_ARTIFACT_CONTENT_ONLY_NOT_AUTHENTICATED_OR_PUBLISHED',
            binding_sha256=binding.digest,parent_run_id=parent_run_id,task_run_id=task_run_id,task_key=task_key,
            source=list(source.key),target=target,invocation_id=meta['invocation_id'],
            manifest_sha256=sha256(manifest_bytes).hexdigest(),results_sha256=sha256(results_bytes).hexdigest())

    def verify_completed_content(self,remote,binding,parent_run_id,artifacts):
        """Whole-run CONTENT only. Not live authentication, fencing or publish.

        Requires a fully paginated GetRun(include_history=true) observation and
        separately fetched immutable task artifacts. This function does not fetch
        them, authorize an input, execute SQL, release leases or claim a baseline.
        RunTask lacks retry fields: exact settings must be verified separately.
        """
        if (not isinstance(binding,JobBinding) or
                (binding.region,binding.workspace_id,binding.job_id,binding.release_digest,binding.target_tables)!=
                (self.region,self.workspace_id,self.job_id,self.digest,self.targets)):
            raise ContractError('complete fixed workflow binding required')
        if type(parent_run_id) is not int or not 1<=parent_run_id<=2**63-1:
            raise ContractError('bounded positive workflow parent id required')
        if inspect_outcome(remote,RunRecord(binding,parent_run_id,'SUBMITTED'),binding)!='REMOTE_SUCCEEDED':
            raise ContractError('completed successful original workflow content required')
        if (type(remote.get('attempt_number')) is not int or remote['attempt_number']!=0 or
                type(remote.get('original_attempt_run_id')) is not int or remote['original_attempt_run_id']!=parent_run_id or
                remote.get('run_type')!='JOB_RUN' or 'repair_history' not in remote or
                remote.get('repair_history') not in ([],[{'type':'ORIGINAL'}])):
            raise ContractError('complete original workflow history; repairs/retries forbidden')
        git=dict(git_url=self.git_url,git_provider=self.git_provider,git_commit=self.git_commit,
                 git_snapshot=dict(used_commit=self.git_commit))
        if canonical(remote.get('git_source'))!=canonical(git):raise ContractError('actual fixed workflow Git snapshot required')
        if remote.get('trigger')!='ONE_TIME' or any(k in remote for k in ('schedule','trigger_info','overriding_parameters','iterations')):
            raise ContractError('unreviewed trigger/parameter/iteration override refused')
        if isinstance(remote.get('state'),dict) and remote['state'].get('user_cancelled_or_timedout',False) is not False:
            raise ContractError('cancelled/timedout workflow refused')
        expected={t['task_key']:t for t in self.tasks()}
        tasks=remote.get('tasks')
        if not isinstance(tasks,list) or len(tasks)!=len(expected):raise ContractError('complete exact workflow task set required')
        observed={};ids={parent_run_id}
        for task in tasks:
            if not isinstance(task,dict):raise ContractError('workflow task object required')
            key=task.get('task_key');run=task.get('run_id')
            if not isinstance(key,str) or key not in expected or key in observed:raise ContractError('missing/foreign/duplicate task key')
            if type(run) is not int or not 1<=run<=2**63-1 or run in ids:raise ContractError('distinct bounded individual workflow task ids required')
            ids.add(run);observed[key]=task
            if type(task.get('attempt_number')) is not int or task['attempt_number']!=0 or task.get('disabled',False) is not False:
                raise ContractError('complete original enabled task required')
            if isinstance(task.get('state'),dict) and task['state'].get('user_cancelled_or_timedout',False) is not False:
                raise ContractError('cancelled/timedout workflow task refused')
            spec=expected[key];kind='spark_python_task' if key=='schema_evolve' else 'dbt_task'
            if any(k.endswith('_task') and k!=kind for k in task) or any(k in task for k in ('git_source','new_cluster','job_cluster_key','environment_key')):
                raise ContractError('alternate workflow task/source/compute override refused')
            for field in (kind,'existing_cluster_id','timeout_seconds','run_if'):
                if canonical(task.get(field))!=canonical(spec[field]):raise ContractError('exact actual workflow task '+field+' required')
            for field,default in (('depends_on',[]),('libraries',[])):
                if canonical(task.get(field,default))!=canonical(spec.get(field,default)):
                    raise ContractError('exact complete workflow dependencies/libraries required')
            if 'cluster_instance' in task and (not isinstance(task['cluster_instance'],dict) or
                    task['cluster_instance'].get('cluster_id')!=spec['existing_cluster_id']):
                raise ContractError('actual workflow cluster instance mismatch')
            if inspect_outcome(dict(run_id=run,job_id=binding.job_id,job_parameters=binding.job_parameters(),
                    **{k:task[k] for k in ('state','status') if k in task}),RunRecord(binding,run,'SUBMITTED'),binding)!='REMOTE_SUCCEEDED':
                raise ContractError('all workflow tasks must terminate successfully')
            if kind=='spark_python_task':
                resolved={kind:dict(parameters=[canonical(binding.job_parameters()),'--job-run-id',str(parent_run_id),'--task-run-id',str(run)])}
            else:
                _,model=self.source_for_task(key)
                values=dict(binding.job_parameters(),cdc_load_model=model,cdc_parent_run_id=str(parent_run_id),cdc_task_run_id=str(run))
                payload=canonical(values).replace("'", "'\"'\"'")
                command='dbt build --select '+model+' --indirect-selection eager --vars '+"'"+payload+"'"
                resolved={kind:dict(commands=[command])}
            if canonical(task.get('resolved_values'))!=canonical(resolved):raise ContractError('exact resolved workflow task identities required')
        keys=set(expected)-{'schema_evolve'}
        if not isinstance(artifacts,dict) or set(artifacts)!=keys:raise ContractError('exact all-dbt-task artifact coverage required')
        proofs=[];invocations=set()
        for key in sorted(keys):
            pair=artifacts[key]
            if not isinstance(pair,tuple) or len(pair)!=2:raise ContractError('immutable manifest/results tuple required')
            proof=self.verify_task_artifacts(binding,parent_run_id,observed[key]['run_id'],key,*pair)
            if parse_artifact(pair[0])['metadata']['dbt_version']!='1.10.15':raise ContractError('fixed reviewed dbt version required')
            invocation=str(UUID(proof['invocation_id']))
            if invocation in invocations:raise ContractError('distinct actual dbt invocations required')
            invocations.add(invocation);proofs.append(proof)
        result=dict(scope='COMPLETED_WORKFLOW_CONTENT_ONLY_NOT_AUTHENTICATED_OR_PUBLISHED',
            binding_sha256=binding.digest,parent_run_id=parent_run_id,release_sha256=self.digest,
            remote_sha256=sha256(canonical(remote).encode()).hexdigest(),tasks=proofs)
        return dict(result,content_sha256=sha256(canonical(result).encode()).hexdigest())
