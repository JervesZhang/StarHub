"""Multi-table bridge synthetic content tests; no remote auth/SQL/write grant."""
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
import sys
import unittest
sys.path[:0]=[str(Path(__file__).resolve().parents[1])]
from overseas_cdc.contracts import ContractError,strict_json
from overseas_cdc.dbt_load_plan import build_load_plan
from overseas_cdc.dbt_stage_input import MODEL_PREFIXES
from overseas_cdc.remote_jobs import canonical
from job_workflow_candidate.stage_input import hydrate_workflow_stage,check_workflow_stage_content
from test_job_workflow import fixture as workflow_fixture
from job_workflow_candidate.release import SourceScope


def workflow_inputs(model='ods_binlog',source_name='t',**options):
    from test_dbt_load_plan import fixture
    inputs=fixture(multi=True,**options);f=inputs['frozen'];config=strict_json(f.config_bytes)
    sources=tuple(sorted((SourceScope(config['instance'],config['database'],t['source_table'],
        t['ods_table'],t['dwd_table']) for t in config['tables']),key=lambda source:source.key))
    release=replace(workflow_fixture(),sources=sources)
    inputs['frozen']=replace(f,binding=replace(f.binding,release_digest=release.digest))
    source=next(s for s in release.sources if s.source_table==source_name)
    return dict(raw=build_load_plan(**inputs),independent_inputs=inputs,release=release,
        task_key=source.task_key(model),run_id=100,task_run_id=101)


class JobWorkflowStageTest(unittest.TestCase):
    def test_four_exact_scoped_stages_and_detached_variables(self):
        for name in ('t','u'):
            for model in ('ods_binlog','ods_warehouse'):
                inputs=workflow_inputs(model,name);h=hydrate_workflow_stage(**inputs)
                source,_=inputs['release'].source_for_task(inputs['task_key'])
                target=source.ods_target if model=='ods_binlog' else source.warehouse_target
                self.assertEqual(h['stage']['target_table'],target);self.assertEqual(h['source'],list(source.key))
                self.assertIs(h['variables']['cdc_full_history_confirmed'],False)
                h['variables']['cdc_select_sql']='attacker';self.assertNotEqual(h,hydrate_workflow_stage(**inputs))

    def test_empty_and_mixed_footer_all_stage_generation(self):
        for options in ({'empty':True},{'mixed':True,'transient':True}):
            for model in ('ods_binlog','ods_warehouse'):
                inputs=workflow_inputs(model,'u',**options);h=hydrate_workflow_stage(**inputs)
                self.assertEqual(h['variables']['cdc_hour'],'2026121309')
                if options.get('empty') and model=='ods_binlog':self.assertIn('WHERE false',h['variables']['cdc_select_sql'])

    def test_entire_source_mapping_checked_not_only_selected_target(self):
        inputs=workflow_inputs();release=inputs['release'];a,b=release.sources
        for sources in [(replace(a,instance='foreign'),b),(a,replace(b,source_table='foreign')),
            (replace(a,ods_target=b.ods_target,warehouse_target=b.warehouse_target),replace(b,ods_target=a.ods_target,warehouse_target=a.warehouse_target))]:
            altered=replace(release,sources=tuple(sorted(sources,key=lambda s:s.key)))
            changed=deepcopy(inputs);changed['release']=altered
            f=changed['independent_inputs']['frozen'];changed['independent_inputs']['frozen']=replace(f,binding=replace(f.binding,release_digest=altered.digest))
            changed['raw']=build_load_plan(**changed['independent_inputs'])
            with self.assertRaises(ContractError):hydrate_workflow_stage(**changed)

    def test_foreign_binding_identity_task_and_lease_scope_refused(self):
        for change in [dict(run_id=True),dict(task_run_id=100),dict(task_run_id=2**63),dict(task_key='schema_evolve'),dict(release=None)]:
            with self.assertRaises(ContractError):hydrate_workflow_stage(**dict(workflow_inputs(),**change))
        inputs=workflow_inputs();changed=deepcopy(inputs);f=changed['independent_inputs']['frozen']
        changed['independent_inputs']['frozen']=replace(f,binding=replace(f.binding,workspace_id=2))
        changed['raw']=build_load_plan(**changed['independent_inputs'])
        with self.assertRaises(ContractError):hydrate_workflow_stage(**changed)

    def test_rehashed_plan_physical_and_footer_drift_refused(self):
        inputs=workflow_inputs();v=strict_json(inputs['raw']);v['stages'][0]['variables']['cdc_select_sql']='SELECT 1'
        with self.assertRaises(ContractError):hydrate_workflow_stage(**dict(inputs,raw=canonical(v).encode()))
        for change in [lambda x:x['physical_targets']['c.s.ods'].update(table_type='EXTERNAL'),
            lambda x:next(iter(x['footers'].values()))['object'].__setitem__(2,'replaced')]:
            changed=deepcopy(inputs);change(changed['independent_inputs'])
            with self.assertRaises(ContractError):hydrate_workflow_stage(**changed)

    def test_prewrite_content_exact_vars_relation_sql_never_grants(self):
        for model in ('ods_binlog','ods_warehouse'):
            inputs=workflow_inputs(model,'u');h=hydrate_workflow_stage(**inputs)
            variables=h['variables'];sql=MODEL_PREFIXES[model]+variables['cdc_select_sql']
            relation='.'.join('`'+p+'`' for p in variables['cdc_target_table'].split('.'))
            args=dict(inputs,actual_variables=variables,compiled_sql=sql,target_relation=relation)
            p=check_workflow_stage_content(**args)
            self.assertEqual(p['scope'],'WORKFLOW_PREWRITE_CONTENT_ONLY_NEVER_WRITE_PERMISSION')
            for change in [dict(actual_variables=dict(variables,approved=True)),dict(actual_variables=dict(variables,cdc_full_history_confirmed=0)),
                dict(compiled_sql='DROP TABLE x;'+sql),dict(compiled_sql=sql+';'),dict(target_relation='`c`.`s`.`ods`')]:
                with self.assertRaises(ContractError):check_workflow_stage_content(**dict(args,**change))

    def test_cross_source_and_stage_cannot_reuse_vars_or_sql(self):
        first=workflow_inputs();h=hydrate_workflow_stage(**first);v=h['variables']
        for model,name in [('ods_binlog','u'),('ods_warehouse','t')]:
            other=workflow_inputs(model,name)
            with self.assertRaises(ContractError):check_workflow_stage_content(**other,actual_variables=v,
                compiled_sql=MODEL_PREFIXES['ods_binlog']+v['cdc_select_sql'],target_relation='`c`.`s`.`ods`')

    def test_missing_extra_or_invalid_independent_inputs_refused(self):
        inputs=workflow_inputs()
        for value in [None,{},dict(inputs['independent_inputs'],approved=True)]:
            with self.assertRaises(ContractError):hydrate_workflow_stage(**dict(inputs,independent_inputs=value))
        with self.assertRaises(ContractError):hydrate_workflow_stage(**dict(inputs,raw=b' '+inputs['raw']))
        h=hydrate_workflow_stage(**inputs)
        with self.assertRaises(ContractError):check_workflow_stage_content(**inputs,actual_variables=dict(h['variables'],bad=float('nan')),
            compiled_sql=MODEL_PREFIXES['ods_binlog']+h['variables']['cdc_select_sql'],target_relation='`c`.`s`.`ods`')


if __name__=='__main__':unittest.main()
