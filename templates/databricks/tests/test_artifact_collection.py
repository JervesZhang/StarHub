"""Whole workflow synthetic collection integration, not Cloud or publish evidence."""
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
import json
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import test_artifact_download as downloads
import test_artifact_retention as retention
from job_workflow_candidate.artifact_collection import collect_workflow_artifacts
from overseas_cdc.contracts import ContractError
from overseas_cdc.remote_jobs import RunRecord, canonical


class ArtifactCollectionTest(unittest.TestCase):
    def setUp(self):
        self.d=downloads.ArtifactDownloadTest('test_successful_original_task_download_and_private_retention')
        self.d.setUp();self.addCleanup(self.d.temp.cleanup)
        self.s3=retention.MemoryS3();self.policy=retention.retention_policy(self.d.policy)
        self.run=RunRecord(self.d.binding,100,'REMOTE_SUCCEEDED')
        self.lookups=[];self.selected=None;self.fail_ids=set();self.api_hook=lambda method,path,result:None
        self.changed_pair={};self.interruption=None;self.download_count=0
        api=self.d.api
        def transport(method,path,payload):
            if path.endswith('/get-output'):
                self.selected=next(t for t in self.d.remote['tasks'] if t.get('run_id')==payload['run_id'])
                self.lookups.append(payload['run_id'])
                if payload['run_id'] in self.fail_ids:raise ContractError('CAPABILITY_SECRET')
                task=self.selected
                result=dict(metadata=dict(run_id=task['run_id'],job_id=self.d.binding.job_id,job_run_id=100,
                    attempt_number=0,original_attempt_run_id=task['run_id'],state=deepcopy(task['state'])),
                    dbt_output=deepcopy(self.d.output['dbt_output']))
            else:result=api(method,path,payload)
            self.api_hook(method,path,result)
            return result
        self.client=self.d.client();self.client.transport=transport
    def archive(self,request):
        self.download_count+=1
        if self.interruption is not None:raise self.interruption
        pair=self.changed_pair.get(self.selected['task_key'],self.d.pairs[self.selected['task_key']])
        return downloads.Response(downloads.zipped(list(zip(('target/manifest.json','target/run_results.json'),pair))))
    def collect(self,**changes):
        values=dict(record=self.run,client=self.client,release=self.d.release,download_policy=self.d.policy,
            retention_policy=self.policy,s3=self.s3,now=retention.NOW,transport=self.archive)
        values.update(changes);return collect_workflow_artifacts(**values)
    def journals(self):
        return [json.loads(p.read_text(encoding='utf-8')) for p in self.d.root.glob('workflow-artifacts-*/collection.json')]
    def failed(self):
        self.d.remote['state']['result_state']='FAILED'
        self.d.remote['tasks'][-1]['state']['result_state']='FAILED'
        self.run=replace(self.run,status='FAILED')

    def test_success_all_actual_dbt_tasks_retained_and_aggregate_quality(self):
        result=self.collect()
        ids=[t['run_id'] for t in self.d.remote['tasks'][1:]]
        self.assertEqual(self.lookups,ids);self.assertEqual(len(self.s3.objects),16)
        self.assertEqual(result['status'],'RETAINED_WORKFLOW_CONTENT_NOT_PUBLISHED')
        self.assertEqual(len(result['workflow_content']['tasks']),4)
        self.assertTrue(all(r['status']=='TASK_CONTENT_RETAINED_NOT_PUBLISHED' for r in result['tasks']))
        self.assertNotIn('schema_evolve',[r['task_key'] for r in result['tasks']])
        self.assertTrue(all(method=='GET' for method,path,payload in self.d.calls))
        self.assertEqual(self.journals()[0],{k:v for k,v in result.items() if k!='private_directory'})

    def test_failed_parent_retains_diagnostics_never_success_proof(self):
        self.failed();result=self.collect()
        self.assertEqual(result['status'],'FAILED_WORKFLOW_DIAGNOSTICS_RETAINED')
        self.assertNotIn('workflow_content',result);self.assertEqual(len(self.s3.objects),16)
        self.assertTrue(all(r['download_status']=='FAILED_WORKFLOW_DIAGNOSTICS_ONLY' for r in result['tasks']))

    def test_success_one_download_failure_still_attempts_all_and_rejects(self):
        self.fail_ids={self.d.remote['tasks'][1]['run_id']}
        with self.assertRaises(ContractError):self.collect()
        self.assertEqual(len(self.lookups),4);self.assertEqual(len(self.s3.objects),12)
        journal=self.journals()[0]
        self.assertEqual(journal['status'],'COLLECTION_FAILED_OR_UNCERTAIN_NOT_PUBLISHED')
        self.assertEqual(journal['tasks'][0]['status'],'TASK_RETRIEVAL_OR_RETENTION_FAILED_OR_UNCERTAIN')
        self.assertNotIn('workflow_content',journal)

    def test_failed_parent_missing_output_is_incomplete_not_success(self):
        self.failed();self.fail_ids={self.d.remote['tasks'][2]['run_id']}
        result=self.collect()
        self.assertEqual(result['status'],'FAILED_WORKFLOW_DIAGNOSTICS_INCOMPLETE')
        self.assertEqual(len(self.lookups),4);self.assertNotIn('workflow_content',result)

    def test_duplicate_invocations_reject_whole_success_after_retention(self):
        first=next(iter(self.d.pairs.values()))
        invocation=json.loads(first[0])['metadata']['invocation_id']
        key=list(self.d.pairs)[1];pair=[]
        for raw in self.d.pairs[key]:
            value=json.loads(raw);value['metadata']['invocation_id']=invocation;pair.append(canonical(value).encode())
        self.changed_pair[key]=tuple(pair)
        with self.assertRaises(ContractError):self.collect()
        self.assertEqual(len(self.s3.objects),16);self.assertNotIn('workflow_content',self.journals()[0])

    def test_blocking_quality_failure_retains_other_tasks_no_aggregate(self):
        key=list(self.d.pairs)[1];manifest,raw=self.d.pairs[key]
        value=json.loads(raw);value['results'][-1]['status']='fail';value['results'][-1]['failures']=1
        self.changed_pair[key]=(manifest,canonical(value).encode())
        with self.assertRaises(ContractError):self.collect()
        self.assertEqual(len(self.lookups),4);self.assertEqual(len(self.s3.objects),12)

    def test_parent_drift_at_final_observation_preserves_all_objects_rejects(self):
        def drift(method,path,result):
            if path.endswith('/runs/get') and self.download_count==4 and self.d.observations==10:
                result['run_name']='changed'
        self.api_hook=drift
        with self.assertRaises(ContractError):self.collect()
        self.assertEqual(len(self.s3.objects),16)
        self.assertEqual(self.journals()[0]['status'],'COLLECTION_FAILED_OR_UNCERTAIN_NOT_PUBLISHED')

    def test_terminal_record_mismatch_before_artifact_lookup(self):
        with self.assertRaises(ContractError):self.collect(record=replace(self.run,status='FAILED'))
        self.assertFalse(self.lookups);self.assertFalse(self.s3.calls);self.assertFalse(self.journals())

    def test_invalid_record_and_policy_before_any_http(self):
        for record in [None,replace(self.run,status='VERIFIED'),replace(self.run,status='SUBMITTED'),
                       replace(self.run,run_id=True),replace(self.run,binding=None)]:
            with self.subTest(record=record),self.assertRaises(ContractError):self.collect(record=record)
        for changes in [dict(download_policy=None),dict(retention_policy=None),dict(now=retention.NOW.replace(tzinfo=None)),
                        dict(now=retention.NOW.replace(microsecond=1)),
                        dict(retention_policy=replace(self.policy,download_policy=replace(self.d.policy,allowed_headers=())))]:
            with self.subTest(changes=changes),self.assertRaises(ContractError):self.collect(**changes)
        self.assertFalse(self.d.calls);self.assertFalse(self.lookups);self.assertFalse(self.s3.calls)

    def test_foreign_client_region_or_binding_before_any_http(self):
        self.s3.meta.region_name='ap-southeast-1'
        with self.assertRaises(ContractError):self.collect()
        self.s3.meta.region_name='us-east-1'
        with self.assertRaises(ContractError):self.collect(record=replace(self.run,binding=replace(self.d.binding,release_digest='a'*64)))
        self.assertFalse(self.d.calls);self.assertFalse(self.lookups)

    def test_partial_retention_failure_attempts_later_tasks_keeps_uncertainty(self):
        def fail(result):
            if len(self.s3.objects)==2:raise RuntimeError('SECRET_NETWORK_DETAIL')
        self.s3.change_put=fail
        with self.assertRaises(ContractError):self.collect()
        self.assertEqual(len(self.lookups),4);self.assertEqual(len(self.s3.objects),14)
        self.assertEqual(self.journals()[0]['tasks'][0]['status'],'TASK_RETRIEVAL_OR_RETENTION_FAILED_OR_UNCERTAIN')

    def test_interrupt_propagates_with_collection_and_download_journals(self):
        error=KeyboardInterrupt('stopped');self.interruption=error
        with self.assertRaises(KeyboardInterrupt) as caught:self.collect()
        self.assertIs(caught.exception,error);self.assertEqual(len(self.lookups),1)
        self.assertEqual(self.journals()[0]['status'],'COLLECTION_FAILED_OR_UNCERTAIN_NOT_PUBLISHED')
        self.assertFalse(self.s3.calls)

    def test_repeated_collection_new_attempts_and_keys(self):
        first=self.collect();second=self.collect()
        self.assertNotEqual(first['private_directory'],second['private_directory'])
        self.assertEqual(len(self.s3.objects),32);self.assertEqual(len(self.journals()),2)

    def test_no_capability_localpath_or_publish_in_stored_collection(self):
        result=self.collect();text=json.dumps(self.journals())
        for secret in ('CAPABILITY_SECRET','HEADER_SECRET','retention_directory','private_journal','private_directory'):
            self.assertNotIn(secret,text)
        self.assertNotIn('business_published',result);self.assertNotIn('lease_released',result)
        self.assertFalse(any(n in ('delete_object','put_object_retention') for n,p in self.s3.calls))


if __name__=='__main__':unittest.main()