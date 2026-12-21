"""Synthetic dbt artifact tests, not adapter dbt build execution."""
from dataclasses import replace
import copy
import json
import unittest
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from test_remote_jobs import binding
from overseas_cdc.contracts import ContractError
from overseas_cdc.dbt_quality import DbtArtifactBinding,verify_dbt_artifact_content

class DbtQualityTest(unittest.TestCase):
    def setUp(self):
        self.scope=DbtArtifactBinding(binding(),100,101,'dbt_build',('model.p.ods',),('test.p.unique',))
        metadata=dict(invocation_id='aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa',dbt_version='1.10.0')
        self.manifest=dict(metadata=dict(metadata,dbt_schema_version='https://schemas.getdbt.com/dbt/manifest/v12.json'),
           nodes={'model.p.ods':dict(unique_id='model.p.ods',resource_type='model',database='c',schema='s',alias='ods'),
                  'test.p.unique':dict(unique_id='test.p.unique',resource_type='test',depends_on={'nodes':['model.p.ods']})})
        self.results=dict(metadata=dict(metadata,dbt_schema_version='https://schemas.getdbt.com/dbt/run-results/v6.json'),
           args={'which':'build'},results=[dict(unique_id='model.p.ods',status='success'),dict(unique_id='test.p.unique',status='pass',failures=0)])
    def verify(self):return verify_dbt_artifact_content(self.scope,json.dumps(self.manifest).encode(),json.dumps(self.results).encode())
    def test_complete_build_returns_content_only_proof(self):
        proof=self.verify();self.assertEqual(len(proof['content_proof_sha256']),64)
        self.assertEqual(proof['scope'],'CONTENT_ONLY_NOT_AUTHENTICATED_CLOUD_EVIDENCE')
        self.assertEqual(proof,self.verify())
    def test_missing_quality_or_empty_results_rejected(self):
        for entries in [[],self.results['results'][:1]]:
            self.results['results']=entries
            with self.assertRaises(ContractError):self.verify()
    def test_all_nonpass_test_states_are_blocking(self):
        for status in ['warn','fail','error','skipped','success',None]:
            self.results['results'][1]['status']=status
            with self.subTest(status=status):
                with self.assertRaises(ContractError):self.verify()
    def test_success_model_alone_never_proves_tests(self):
        self.results['results'][0]['status']='skipped'
        with self.assertRaises(ContractError):self.verify()
    def test_nonzero_or_boolean_failures_rejected(self):
        for value in [1,True,None,'0']:
            self.results['results'][1]['failures']=value
            with self.assertRaises(ContractError):self.verify()
    def test_compile_run_or_test_is_not_approved_build(self):
        for value in ['compile','run','test',None]:
            self.results['args']['which']=value
            with self.assertRaises(ContractError):self.verify()
    def test_mixed_invocations_rejected(self):
        self.results['metadata']['invocation_id']='bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb'
        with self.assertRaises(ContractError):self.verify()
    def test_mixed_versions_rejected(self):
        self.results['metadata']['dbt_version']='other'
        with self.assertRaises(ContractError):self.verify()
    def test_duplicate_and_unapproved_result_rejected(self):
        self.results['results'].append(copy.deepcopy(self.results['results'][0]))
        with self.assertRaises(ContractError):self.verify()
        self.results['results'][-1]['unique_id']='model.p.other'
        with self.assertRaises(ContractError):self.verify()
    def test_manifest_type_and_id_mismatch_rejected(self):
        self.manifest['nodes']['test.p.unique']['resource_type']='model'
        with self.assertRaises(ContractError):self.verify()
    def test_invalid_json_and_duplicate_keys_rejected(self):
        for raw in [b'',b'[]',b'{',b'{"x":1,"x":2}',b'{"x":NaN}',b'\xff']:
            with self.subTest(raw=raw):
                with self.assertRaises(ContractError):verify_dbt_artifact_content(self.scope,raw,b'{}')
    def test_missing_version_and_bad_schema_rejected(self):
        del self.results['metadata']['dbt_version']
        with self.assertRaises(ContractError):self.verify()
    def test_parent_id_is_not_individual_task_id(self):
        with self.assertRaises(ContractError):replace(self.scope,dbt_task_run_id=100)
        with self.assertRaises(ContractError):replace(self.scope,dbt_task_run_id=True)
    def test_release_required_quality_set_cannot_be_empty(self):
        with self.assertRaises(ContractError):replace(self.scope,required_tests=())
        with self.assertRaises(ContractError):replace(self.scope,required_models=('model.p.ods','model.p.ods'))
    def test_proof_is_bound_to_specific_task_and_job(self):
        a=self.verify();self.scope=replace(self.scope,dbt_task_run_id=102)
        self.assertNotEqual(a['content_proof_sha256'],self.verify()['content_proof_sha256'])

    def test_quality_node_must_depend_on_approved_loaded_model(self):
        self.manifest['nodes']['test.p.unique']['depends_on']={'nodes':['model.p.unrelated']}
        with self.assertRaises(ContractError):self.verify()
    def test_model_physical_target_must_match_fixed_job_binding(self):
        self.manifest['nodes']['model.p.ods'].update(database='wrong',schema='s',alias='ods')
        with self.assertRaises(ContractError):self.verify()
    def test_empty_metadata_invocation_is_not_evidence(self):
        self.manifest['metadata']['invocation_id']=None
        with self.assertRaises(ContractError):self.verify()
    def test_invalid_required_node_collection_is_contract_error(self):
        with self.assertRaises(ContractError):replace(self.scope,required_tests=([],))

    def test_overflow_json_artifact_cannot_be_content_evidence(self):
        from overseas_cdc.dbt_quality import parse_artifact
        for raw in [b'{"elapsed_time":1e999}',b'{"stats":{"value":-1e999}}']:
            with self.subTest(raw=raw):
                with self.assertRaises(ContractError):parse_artifact(raw)

    def test_artifact_schema_must_be_supported_official_exact_uri(self):
        from overseas_cdc.dbt_quality import metadata
        for name in ['manifest','run-results']:
            for uri in ['https://unapproved.example/'+name+'/v12.json',
                        'https://schemas.getdbt.com/dbt/'+name+'/v999.json',
                        'https://schemas.getdbt.com/dbt/'+name+'/v12.json?fake=1']:
                with self.subTest(name=name,uri=uri):
                    value={'metadata':dict(self.manifest['metadata'],dbt_schema_version=uri)}
                    with self.assertRaises(ContractError):metadata(value,name)
