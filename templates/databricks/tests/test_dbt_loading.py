"""Local subprocess/artifact/static-template contracts; no dbt adapter SQL execution."""
from pathlib import Path
import json
import sys
import shutil
from uuid import uuid4
from types import SimpleNamespace
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.worker import run_dbt
ROOT=Path(__file__).resolve().parents[2]/'dbt/databricks_cdc'

class DbtLoadingTest(unittest.TestCase):
    def setUp(self):
        workspace=Path(__file__).resolve().parents[3]
        directory=workspace/'.cdc-review-tests'/uuid4().hex
        directory.mkdir(parents=True)
        def cleanup():
            resolved=directory.resolve()
            if not resolved.is_relative_to(workspace) or resolved==workspace: raise RuntimeError('unsafe test cleanup')
            shutil.rmtree(resolved)
            if not any(directory.parent.iterdir()): directory.parent.rmdir()
        self.addCleanup(cleanup)
        self.tmp=SimpleNamespace(name=str(directory))
        self.config={'dbt_project_dir':str(ROOT),'dbt_profiles_dir':self.tmp.name,
                     'databricks_runtime':'13.3','dbt_artifact_dir':self.tmp.name}
        self.calls=[];self.test_state='pass';self.model_state='success';self.returncode=0
        self.target='c.s.t';self.emit=True;self.alias='t'
    def fake_build(self,argv,**kwargs):
        self.calls.append((argv,kwargs))
        model=argv[argv.index('--select')+1];model_id='model.databricks_cdc.'+model
        names=['ods_hour_contract','ods_event_contract'] if model=='ods_binlog' else ['warehouse_key_contract','warehouse_event_contract']
        meta={'invocation_id':'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa','dbt_version':'1.10.0'}
        manifest={'metadata':dict(meta,dbt_schema_version='https://schemas.getdbt.com/dbt/manifest/v12.json'),
                  'nodes':{model_id:dict(unique_id=model_id,resource_type='model',database='c',schema='s',alias=self.alias)}}
        results=[dict(unique_id=model_id,status=self.model_state)]
        for name in names:
            node='test.databricks_cdc.'+name
            manifest['nodes'][node]=dict(unique_id=node,resource_type='test',depends_on={'nodes':[model_id]})
            results.append(dict(unique_id=node,status=self.test_state,failures=0 if self.test_state=='pass' else 1))
        output=Path(argv[argv.index('--target-path')+1]);output.mkdir(parents=True,exist_ok=True)
        if self.emit:
            (output/'manifest.json').write_text(json.dumps(manifest),encoding='utf-8')
            (output/'run_results.json').write_text(json.dumps(dict(metadata=dict(meta,dbt_schema_version='https://schemas.getdbt.com/dbt/run-results/v6.json'),args={'which':argv[1]},results=results)),encoding='utf-8')
        from types import SimpleNamespace
        return SimpleNamespace(returncode=self.returncode)
    def run_build(self,stage='ods_load'):
        with patch('subprocess.run',side_effect=self.fake_build):
            return run_dbt(self.config,stage,'SELECT 1',self.target,'2026121409',['id'])
    def test_worker_uses_build_and_retains_content_artifacts(self):
        proof=self.run_build()
        self.assertEqual(self.calls[0][0][1],'build')
        self.assertEqual(proof['scope'],'LOCAL_CONTENT_ONLY_NOT_AUTHENTICATED_CLOUD_EVIDENCE')
        self.assertTrue((Path(proof['artifact_directory'])/'target/manifest.json').exists())
        self.assertTrue((Path(proof['artifact_directory'])/'content_receipt.json').exists())
    def test_quality_failure_blocks_worker_and_preserves_failure_artifacts(self):
        self.test_state='fail'
        with self.assertRaises(ContractError):self.run_build()
        self.assertTrue(list(Path(self.tmp.name).glob('*/target/run_results.json')))
    def test_skip_and_warn_cannot_release_load(self):
        for state in ['skipped','warn']:
            self.test_state=state
            with self.subTest(state=state):
                with self.assertRaises(ContractError):self.run_build()
    def test_wrong_physical_model_alias_is_blocking(self):
        self.alias='wrong'
        with self.assertRaises(ContractError):self.run_build()
    def test_missing_artifact_is_not_success(self):
        self.emit=False
        with self.assertRaises(ContractError):self.run_build()
    def test_nonzero_exit_preserves_files_but_is_redacted_failure(self):
        self.returncode=1
        with self.assertRaises(ContractError) as error:self.run_build()
        self.assertNotIn('SELECT',str(error.exception))
        self.assertTrue(list(Path(self.tmp.name).glob('*/target/manifest.json')))
    def test_warehouse_build_selects_only_warehouse_and_has_pk_vars(self):
        self.run_build('dwd_load');argv=self.calls[0][0]
        self.assertEqual(argv[argv.index('--select')+1],'ods_warehouse')
        self.assertEqual(json.loads(argv[argv.index('--vars')+1])['cdc_primary_keys'],['id'])
    def test_invalid_stage_and_pk_rejected_before_subprocess(self):
        with self.assertRaises(ContractError):self.run_build('schema_evolve')
        for keys in [[],['id','ID'],["id' OR 1=1"]]:
            with patch('subprocess.run',side_effect=self.fake_build):
                with self.subTest(keys=keys):
                    with self.assertRaises(ContractError):run_dbt(self.config,'dwd_load','SELECT 1',self.target,'2026121409',keys)
        self.assertEqual(self.calls,[])
    def test_artifact_root_required_before_subprocess(self):
        del self.config['dbt_artifact_dir']
        with self.assertRaises(ContractError):self.run_build()
        self.assertEqual(self.calls,[])
    def test_models_pin_manifest_alias_database_schema_to_target(self):
        for name in ['ods_binlog','ods_warehouse']:
            sql=(ROOT/'models'/f'{name}.sql').read_text(encoding='utf-8')
            for setting in ['alias=','database=','schema=']:
                self.assertIn(setting,sql)
        guard=(ROOT/'macros/cdc_replace.sql').read_text(encoding='utf-8')
        self.assertIn('this.database',guard);self.assertIn('this.schema',guard);self.assertIn('this.identifier',guard)
        self.assertTrue((ROOT/'macros/generate_schema_name.sql').exists())
    def test_blocking_data_tests_reference_both_actual_model_relations(self):
        names=['ods_hour_contract','ods_event_contract','warehouse_key_contract','warehouse_event_contract']
        for name in names:
            sql=(ROOT/'tests'/f'{name}.sql').read_text(encoding='utf-8')
            self.assertIn("severity='error'",sql)
            self.assertIn("ref('ods_binlog')" if name.startswith('ods_') else "ref('ods_warehouse')",sql)

    def test_only_selected_model_is_enabled_avoiding_duplicate_relation(self):
        self.run_build();argv=self.calls[0][0]
        self.assertEqual(json.loads(argv[argv.index('--vars')+1])['cdc_load_model'],'ods_binlog')
        for model in ['ods_binlog','ods_warehouse']:
            sql=(ROOT/'models'/f'{model}.sql').read_text(encoding='utf-8')
            self.assertIn("enabled=(var('cdc_load_model') == '"+model+"')",sql)
