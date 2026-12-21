"""Candidate adapter source/CLI validation; no real adapter/SQL in default suite."""
import ast
from pathlib import Path
import unittest
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from contextlib import contextmanager
from overseas_cdc.contracts import ContractError
from overseas_cdc.dbt_release import PARAMETERS
from overseas_cdc.dbt_adapter_runtime import services

BASE = Path(__file__).resolve().parents[1]/'dbt_adapter_candidate'
IMPL = BASE/'dbt/adapters/overseas_cdc_candidate/impl.py'


class DbtAdapterBoundaryTest(unittest.TestCase):
    def fixed_cli(self):
        tree = ast.parse(IMPL.read_text(encoding='utf-8'))
        function = next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='fixed_cli')
        scope = {'ContractError':ContractError,'PARAMETERS':PARAMETERS}
        exec(compile(ast.Module(body=[function],type_ignores=[]),str(IMPL),'exec'),scope)
        return scope['fixed_cli']

    def cli(self):
        from test_dbt_release import fixture
        release,_,binding,_ = fixture()
        return dict(binding.job_parameters(),cdc_load_model=release.model,cdc_parent_run_id='100',cdc_task_run_id='101')

    def test_exact_cli_contract_has_no_authority_or_sql(self):
        cli = self.cli()
        returned,run,task = self.fixed_cli()(cli)
        self.assertEqual((run,task),(100,101))
        returned['cdc_hour']='changed'
        self.assertNotEqual(returned,cli)
        for extra in [{'cdc_select_sql':'SELECT 1'},{'cdc_target_table':'c.s.ods'},{'approved':True},
                      {'runtime_module':'attacker'}, {'cdc_guard_receipt':{'status':'PASS'}}]:
            with self.assertRaises(ContractError):self.fixed_cli()(dict(cli,**extra))
        for key in cli:
            changed=dict(cli);changed.pop(key)
            with self.assertRaises(ContractError):self.fixed_cli()(changed)

    def test_numeric_identity_and_shape_fail_closed(self):
        cli=self.cli()
        for value in [True,1,0,'0','01','100.0','-1','١٠٠','1'*257,str(2**63),None]:
            with self.subTest(value=value),self.assertRaises(ContractError):
                self.fixed_cli()(dict(cli,cdc_parent_run_id=value))
        with self.assertRaises(ContractError):self.fixed_cli()(dict(cli,cdc_task_run_id='100'))
        for value in ['arbitrary',False,None]:
            with self.assertRaises(ContractError):self.fixed_cli()(dict(cli,cdc_load_model=value))

    def test_default_runtime_never_yields_context(self):
        for cli in [self.cli(),dict(self.cli(),approved=True),None]:
            with self.assertRaisesRegex(ContractError,'runtime registry UNWIRED'):
                with services(cli):self.fail('default runtime must not yield')
        raw=(IMPL.parents[4]/'overseas_cdc/dbt_adapter_runtime.py').read_text(encoding='utf-8')
        self.assertNotIn('getenv',raw)
        self.assertNotIn('import_module',raw)

    def test_independent_plugin_not_stock_replacement(self):
        init=(IMPL.parent/'__init__.py').read_text(encoding='utf-8')
        self.assertIn('dependencies=["databricks"]',init)
        raw=IMPL.read_text(encoding='utf-8')
        self.assertIn("TYPE = 'overseas_cdc_candidate'",raw)
        self.assertNotIn('FACTORY',raw)
        self.assertNotIn('setattr(',raw)
        self.assertNotIn('import_module',raw)
        self.assertFalse((BASE/'dbt/adapters/databricks').exists())

    def test_candidate_method_checks_before_unconditional_write_refusal(self):
        tree=ast.parse(IMPL.read_text(encoding='utf-8'))
        adapter=next(n for n in tree.body if isinstance(n,ast.ClassDef) and n.name=='CdcCandidateAdapter')
        method=next(n for n in adapter.body if isinstance(n,ast.FunctionDef) and n.name=='cdc_prewrite_content')
        self.assertIsInstance(method.body[-1],ast.Raise)
        self.assertEqual([d.id for d in method.decorator_list],['available'])
        calls=[ast.get_source_segment(IMPL.read_text(encoding='utf-8'),n.func) for n in ast.walk(method) if isinstance(n,ast.Call)]
        self.assertIn('check_stage_prewrite',calls)
        self.assertNotIn('execute',calls)
        self.assertFalse(any(isinstance(n,ast.Return) for n in ast.walk(method)))

    def test_example_models_hydrate_from_fixed_cli_not_sql_var(self):
        project=BASE/'dbt/include/overseas_cdc_candidate/example_project'
        for model in ['ods_binlog','ods_warehouse']:
            raw=(project/'models'/(model+'.sql')).read_text(encoding='utf-8')
            self.assertIn('adapter.cdc_hydrate_stage(cli)',raw)
            self.assertIn("stage['cdc_select_sql']",raw)
            self.assertNotIn("var('cdc_select_sql')",raw)
            self.assertNotIn("var('cdc_target_table')",raw)
        raw=(project/'macros/cdc_replace.sql').read_text(encoding='utf-8')
        self.assertIn('adapter.cdc_prewrite_content(cli, stage, this | string, sql)',raw)
        self.assertIn("exceptions.raise_compiler_error('CDC candidate materialization cannot authorize Delta writes')",raw)
        self.assertNotIn('statement(',raw)
        self.assertNotIn('INSERT ',raw)
        self.assertNotIn('CREATE ',raw)


    def test_candidate_packages_complete_blocking_tests(self):
        project = BASE/'dbt/include/overseas_cdc_candidate/example_project'
        names = {'ods_hour_contract.sql','ods_event_contract.sql','warehouse_key_contract.sql','warehouse_event_contract.sql'}
        self.assertEqual({p.name for p in (project/'tests').glob('*.sql')}, names)
        self.assertIn('"example_project/tests/*.sql"', (BASE/'pyproject.toml').read_text(encoding='utf-8'))
        for name in names:
            raw=(project/'tests'/name).read_text(encoding='utf-8')
            model='ods_binlog' if name.startswith('ods_') else 'ods_warehouse'
            self.assertIn("var('cdc_load_model') == '"+model+"'",raw)
            self.assertIn("config(severity='error')",raw)
            self.assertIn("ref('"+model+"')",raw)
            self.assertIn('config(enabled=false)',raw)
            self.assertIn('adapter.cdc_hydrate_stage(cli)',raw)
            self.assertNotIn("var('cdc_primary_keys')",raw)
            self.assertNotIn("var('cdc_hour')",raw)

    def test_candidate_test_body_matches_reviewed_main_contract(self):
        main=BASE.parents[1]/'dbt/databricks_cdc/tests'
        project=BASE/'dbt/include/overseas_cdc_candidate/example_project'
        for source in main.glob('*.sql'):
            raw=(project/'tests'/source.name).read_text(encoding='utf-8')
            body=raw.split("{% set stage = adapter.cdc_hydrate_stage(cli) %}\n",1)[1].split('{% else %}',1)[0].rstrip()
            expected=source.read_text(encoding='utf-8').replace("var('cdc_hour')","stage['cdc_hour']").replace("var('cdc_primary_keys')","stage['cdc_primary_keys']").rstrip()
            self.assertEqual(body,expected)

    def test_workflow_branch_checks_content_then_always_refuses_write(self):
        tree=ast.parse(IMPL.read_text(encoding='utf-8'))
        adapter=next(n for n in tree.body if isinstance(n,ast.ClassDef) and n.name=='CdcCandidateAdapter')
        method=next(n for n in adapter.body if isinstance(n,ast.FunctionDef) and n.name=='cdc_prewrite_content')
        branch=next(n for n in ast.walk(method) if isinstance(n,ast.If) and isinstance(n.test,ast.Call) and
            isinstance(n.test.func,ast.Name) and n.test.func.id=='workflow_context')
        self.assertIsInstance(branch.body[-1],ast.Raise)
        self.assertEqual(branch.body[0].value.func.id,'check_workflow_stage_content')
        self.assertFalse(any(isinstance(n,ast.Return) for n in ast.walk(branch)))
        raw=(BASE/'pyproject.toml').read_text(encoding='utf-8')
        self.assertIn('"job_workflow_candidate*"',raw)

    def test_distribution_registration_and_workflow_library_versions_match(self):
        import tomllib
        distribution = tomllib.loads((BASE/'pyproject.toml').read_text(encoding='utf-8'))['project']['version']
        tree = ast.parse((BASE/'dbt/adapters/overseas_cdc_candidate/__version__.py').read_text(encoding='utf-8'))
        registration = ast.literal_eval(tree.body[0].value)
        self.assertEqual(registration,distribution)
        from test_job_workflow import fixture
        for task in fixture().settings()['tasks'][1:]:
            packages = [library['pypi']['package'] for library in task['libraries'] if 'pypi' in library]
            self.assertIn('dbt-overseas-cdc-candidate=='+distribution,packages)

if __name__=='__main__':unittest.main()
