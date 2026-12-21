"""Synthetic S3 content retention tests, never live WORM/authentication proof."""
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timezone
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
import base64
import json
import sys
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import test_artifact_download as downloads
from job_workflow_candidate.artifact_retention import RetentionPolicy, retain_task_artifacts
from overseas_cdc.cloud_schedule import DirectorySpec
from overseas_cdc.contracts import ContractError

NOW=datetime(2026,12,15,3,0,tzinfo=timezone.utc)
OWNER='123456789012'
KMS='arn:aws:kms:us-east-1:'+OWNER+':key/00000000-0000-0000-0000-000000000001'


def retention_policy(download_policy):
    return RetentionPolicy('us-east-1','evidence-test-bucket','runtime-evidence',OWNER,KMS,30,
        download_policy,(DirectorySpec('landing-test-bucket','business/i','business'),
                         DirectorySpec('landing-test-bucket','schema/i','schema')))


class MemoryS3:
    def __init__(self):
        self.meta=SimpleNamespace(region_name='us-east-1');self.calls=[];self.objects={};self.streams=[]
        self.region='us-east-1';self.versioning='Enabled';self.lock='Enabled'
        self.change_put=lambda response:None;self.change_get=lambda response:None
        self.fail_at=None;self.interruption=None
    def response(self):return {'ResponseMetadata':{'HTTPStatusCode':200,'RequestId':'request-'+str(len(self.calls))}}
    def call(self, name, params):
        self.calls.append((name,dict(params)))
        if self.interruption is not None:raise self.interruption
        if self.fail_at==name:raise RuntimeError('SECRET_NETWORK_DETAIL')
    def get_bucket_location(self,**params):
        self.call('get_bucket_location',params);return dict(self.response(),LocationConstraint=self.region)
    def get_bucket_versioning(self,**params):
        self.call('get_bucket_versioning',params);return dict(self.response(),Status=self.versioning)
    def get_object_lock_configuration(self,**params):
        self.call('get_object_lock_configuration',params)
        return dict(self.response(),ObjectLockConfiguration={'ObjectLockEnabled':self.lock})
    def put_object(self,**params):
        self.call('put_object',params)
        assert params['IfNoneMatch']=='*' and params['ObjectLockMode']=='COMPLIANCE'
        assert params['ExpectedBucketOwner']==OWNER and params['SSEKMSKeyId']==KMS
        assert params['ChecksumSHA256']==base64.b64encode(sha256(params['Body']).digest()).decode()
        if params['Key'] in self.objects:raise AssertionError('overwrite attempted')
        self.objects[params['Key']]=dict(params)
        result=dict(self.response(),VersionId='version-'+str(len(self.objects)),ETag='"etag-'+str(len(self.objects))+'"',
                    ChecksumSHA256=params['ChecksumSHA256'],ServerSideEncryption='aws:kms',SSEKMSKeyId=KMS)
        self.objects[params['Key']]['result']=dict(result);self.change_put(result);return result
    def get_object(self,**params):
        self.call('get_object',params);obj=self.objects[params['Key']];put=obj['result']
        assert params['VersionId']==put['VersionId'] and params['IfMatch']==put['ETag']
        assert params['ChecksumMode']=='ENABLED' and params['ExpectedBucketOwner']==OWNER
        stream=BytesIO(obj['Body']);self.streams.append(stream)
        result=dict(self.response(),Body=stream,ContentLength=len(obj['Body']),Metadata=obj['Metadata'],
                    VersionId=put['VersionId'],ETag=put['ETag'],ChecksumSHA256=put['ChecksumSHA256'],
                    ServerSideEncryption='aws:kms',SSEKMSKeyId=KMS,ObjectLockMode='COMPLIANCE',
                    ObjectLockRetainUntilDate=obj['ObjectLockRetainUntilDate'])
        self.change_get(result);return result


class ArtifactRetentionTest(unittest.TestCase):
    def setUp(self):
        self.download=downloads.ArtifactDownloadTest('test_successful_original_task_download_and_private_retention')
        self.download.setUp();self.addCleanup(self.download.temp.cleanup)
        self.record=self.download.retrieve();self.s3=MemoryS3();self.policy=retention_policy(self.download.policy)
    def retain(self,**changes):
        values=dict(s3=self.s3,policy=self.policy,record=self.record,binding=self.download.binding,
            release=self.download.release,parent_run_id=100,task_run_id=self.download.task_id,now=NOW)
        values.update(changes);return retain_task_artifacts(**values)
    def journals(self):
        return [json.loads(p.read_text(encoding='utf-8')) for p in sorted(Path(self.record['retention_directory']).glob('retention-progress-*.json'), key=lambda p: p.stat().st_mtime_ns)]

    def test_four_retained_versions_receipt_last_and_readback(self):
        result=self.retain();self.assertEqual(result['status'],'RETAINED_CONTENT_NOT_PUBLISHED')
        self.assertEqual([x['name'] for x in result['objects']],['artifacts.archive','manifest.json','run_results.json','receipt.json'])
        self.assertTrue(all(x['status']=='RETAINED_VERSION_CONTENT_VERIFIED' for x in result['objects']))
        self.assertTrue(all(s.closed for s in self.s3.streams));self.assertIsNone(result['planned_key'])
        self.assertEqual(len(self.s3.objects),4)
        receipt=json.loads(list(self.s3.objects.values())[-1]['Body'])
        self.assertEqual(len(receipt['objects']),3);self.assertEqual(receipt['status'],'RETAINED_CONTENT_NOT_PUBLISHED')
        self.assertEqual(self.journals()[0]['status'],result['status'])

    def test_fixed_owner_kms_compliance_checksum_all_calls(self):
        result=self.retain()
        for name,params in self.s3.calls:
            self.assertEqual(params['ExpectedBucketOwner'],OWNER)
            if name=='put_object':
                self.assertEqual(params['IfNoneMatch'],'*');self.assertEqual(params['ObjectLockMode'],'COMPLIANCE')
                self.assertEqual(params['ObjectLockRetainUntilDate'].isoformat(),result['retained_until'])
                self.assertNotIn('ACL',params)
        self.assertTrue(all(name not in ('delete_object','put_object_retention') for name,_ in self.s3.calls))

    def test_repeat_has_new_keys_never_overwrite_or_reuse_receipt(self):
        first=self.retain();second=self.retain()
        self.assertNotEqual(first['attempt_id'],second['attempt_id']);self.assertEqual(len(self.s3.objects),8)
        self.assertEqual(len(self.journals()),2)

    def test_bucket_region_versioning_and_lock_failure_before_writes(self):
        for field,value in [('region','ap-southeast-1'),('versioning','Suspended'),('lock','Disabled')]:
            self.s3=MemoryS3();setattr(self.s3,field,value)
            with self.subTest(field=field),self.assertRaises(ContractError):self.retain()
            self.assertFalse(self.s3.objects)

    def test_policy_rejects_landing_overlap_owner_kms_and_retention(self):
        for changes in [dict(bucket='landing-test-bucket',prefix='business/i/evidence'),
                        dict(prefix='../evidence'),dict(expected_bucket_owner='999999999999'),
                        dict(kms_key_arn=KMS.replace('us-east-1','ap-southeast-1')),
                        dict(retention_days=True),dict(retention_days=0),dict(retention_days=3651)]:
            with self.subTest(changes=changes),self.assertRaises(ContractError):replace(self.policy,**changes)
        self.assertFalse(self.s3.calls)

    def test_foreign_binding_client_region_and_invalid_clock_before_network(self):
        variants=[dict(binding=replace(self.download.binding,release_digest='a'*64)),
                  dict(task_run_id=100),dict(task_run_id=True),dict(now=NOW.replace(tzinfo=None)),
                  dict(now=NOW.replace(microsecond=1))]
        for changes in variants:
            with self.subTest(changes=changes),self.assertRaises(ContractError):self.retain(**changes)
        self.s3.meta.region_name='ap-southeast-1'
        with self.assertRaises(ContractError):self.retain()
        self.assertFalse(self.s3.calls)

    def test_local_bytes_receipt_or_build_mutation_before_s3(self):
        path=Path(self.record['retention_directory'])/'manifest.json';raw=path.read_bytes();path.write_bytes(raw+b' ')
        with self.assertRaises(ContractError):self.retain()
        path.write_bytes(raw)
        altered=dict(self.record,build_content={})
        with self.assertRaises(ContractError):self.retain(record=altered)
        altered=dict(self.record,task_key='schema_evolve')
        with self.assertRaises(ContractError):self.retain(record=altered)
        self.assertFalse(self.s3.calls)

    def test_missing_null_version_checksum_or_kms_keeps_exact_planned_key(self):
        for key,value in [('VersionId','null'),('VersionId',None),('ChecksumSHA256','bad'),
                          ('ServerSideEncryption','AES256'),('SSEKMSKeyId','wrong')]:
            self.s3=MemoryS3();self.s3.change_put=lambda r,k=key,v=value:r.update({k:v})
            with self.subTest(key=key),self.assertRaises(ContractError):self.retain()
            journal=next(j for j in self.journals() if j.get('planned_key') in self.s3.objects)
            self.assertEqual(journal['status'],'RETENTION_FAILED_OR_UNCERTAIN_NOT_PUBLISHED')
            self.assertEqual(journal['planned_key'],next(iter(self.s3.objects)))
            self.assertFalse(any(name=='get_object' for name,_ in self.s3.calls))

    def test_version_bytes_length_checksum_metadata_and_lock_drift_close_body(self):
        for key,value in [('VersionId','different'),('ETag','different'),('ChecksumSHA256','different'),
                          ('ContentLength',1),('Metadata',{}),('ObjectLockMode','GOVERNANCE'),
                          ('ObjectLockRetainUntilDate',NOW),('SSEKMSKeyId','different')]:
            self.s3=MemoryS3();self.s3.change_get=lambda r,k=key,v=value:r.update({k:v})
            with self.subTest(key=key),self.assertRaises(ContractError):self.retain()
            self.assertTrue(all(s.closed for s in self.s3.streams));self.assertEqual(len(self.s3.objects),1)
            journal=next(j for j in self.journals() if j.get('planned_key') in self.s3.objects)
            self.assertEqual(journal['objects'][0]['status'],'WRITE_OBSERVED_NOT_VERIFIED')

    def test_403_or_uncertain_get_no_delete_no_receipt_no_success(self):
        self.s3.fail_at='get_object'
        with self.assertRaises(ContractError) as caught:self.retain()
        self.assertNotIn('SECRET_NETWORK_DETAIL',str(caught.exception))
        self.assertNotIn('SECRET_NETWORK_DETAIL',str(self.journals()))
        self.assertEqual(len(self.s3.objects),1)
        self.assertFalse(any(key.endswith('receipt.json') for key in self.s3.objects))

    def test_partial_second_write_retains_first_and_planned_second(self):
        def fail(result):
            if len(self.s3.objects)==2:raise RuntimeError('lost response')
        self.s3.change_put=fail
        with self.assertRaises(ContractError):self.retain()
        journal=self.journals()[0];self.assertEqual(len(self.s3.objects),2)
        self.assertEqual(len(journal['objects']),1);self.assertTrue(journal['planned_key'].endswith('manifest.json'))

    def test_missing_http_request_identity_is_not_retention_evidence(self):
        self.s3.change_get=lambda r:r.pop('ResponseMetadata')
        with self.assertRaises(ContractError):self.retain()
        self.assertTrue(self.s3.streams[0].closed)

    def test_failed_download_is_never_success_receipt_or_publish(self):
        self.record['status']='RETRIEVAL_FAILED_NOT_PUBLISHED'
        with self.assertRaises(ContractError):self.retain()
        self.assertFalse(self.s3.calls)

    def test_interruption_remains_primary_with_private_journal(self):
        interruption=KeyboardInterrupt('interrupted');self.s3.interruption=interruption
        with self.assertRaises(KeyboardInterrupt) as caught:self.retain()
        self.assertIs(caught.exception,interruption)
        self.assertEqual(self.journals()[0]['status'],'RETENTION_FAILED_OR_UNCERTAIN_NOT_PUBLISHED')

    def test_remote_receipt_does_not_include_local_path_or_download_capabilities(self):
        self.retain();text=list(self.s3.objects.values())[-1]['Body'].decode()
        for secret in ['CAPABILITY_SECRET','HEADER_SECRET','retention_directory','private_journal']:
            self.assertNotIn(secret,text)


    def test_failed_original_workflow_diagnostics_retained_not_build_success(self):
        d=self.download;d.task=d.remote['tasks'][-1];d.task_id=d.task['run_id']
        d.task['state']['result_state']='FAILED';d.remote['state']['result_state']='FAILED'
        d.output['metadata']=dict(run_id=d.task_id,job_id=d.binding.job_id,job_run_id=100,
            original_attempt_run_id=d.task_id,attempt_number=0,state=deepcopy(d.task['state']))
        d.archive=downloads.zipped(list(zip(('manifest.json','run_results.json'),d.pairs[d.task['task_key']])))
        self.record=d.retrieve();result=self.retain()
        self.assertEqual(result['download_status'],'FAILED_WORKFLOW_DIAGNOSTICS_ONLY')
        self.assertEqual(len(result['objects']),4)
        receipt=json.loads(list(self.s3.objects.values())[-1]['Body'])
        self.assertEqual(receipt['download_status'],'FAILED_WORKFLOW_DIAGNOSTICS_ONLY')
        self.assertNotIn('build_content',receipt);self.assertNotIn('business_published',receipt)

    def test_self_consistent_receipt_cannot_hide_archive_pair_mismatch(self):
        root=Path(self.record['retention_directory'])
        archive=downloads.zipped([('manifest.json',b'{}'),('run_results.json',b'{}')])
        (root/'artifacts.archive').write_bytes(archive)
        self.record['files']['artifacts.archive']=sha256(archive).hexdigest()
        receipt={k:v for k,v in self.record.items() if k!='retention_directory'}
        (root/'receipt.json').write_text(json.dumps(receipt),encoding='utf-8')
        with self.assertRaises(ContractError):self.retain()
        self.assertFalse(self.s3.calls)

    def test_malformed_files_map_refused_before_network(self):
        root=Path(self.record['retention_directory'])
        for value in [None,True,[],list(self.record['files'])]:
            record=dict(self.record,files=value)
            (root/'receipt.json').write_text(json.dumps({k:v for k,v in record.items() if k!='retention_directory'}),encoding='utf-8')
            with self.subTest(value=value),self.assertRaises(ContractError):self.retain(record=record)
        self.assertFalse(self.s3.calls)

    def test_retention_clock_overflow_refused_before_network(self):
        with self.assertRaises(ContractError):self.retain(now=datetime(9999,12,31,tzinfo=timezone.utc))
        self.assertFalse(self.s3.calls)

    def test_corrupted_readback_body_closed_and_version_kept(self):
        def corrupt(response):
            response['Body'].seek(0);response['Body'].write(b'BAD');response['Body'].seek(0)
        self.s3.change_get=corrupt
        with self.assertRaises(ContractError):self.retain()
        self.assertTrue(self.s3.streams[0].closed);self.assertEqual(len(self.s3.objects),1)
        self.assertFalse(any(k.endswith('receipt.json') for k in self.s3.objects))

    def test_put_http_identity_absent_retains_uncertain_planned_key(self):
        self.s3.change_put=lambda r:r.pop('ResponseMetadata')
        with self.assertRaises(ContractError):self.retain()
        journal=self.journals()[0]
        self.assertEqual(journal['planned_key'],next(iter(self.s3.objects)))
        self.assertFalse(any(n=='get_object' for n,p in self.s3.calls))

if __name__=='__main__':unittest.main()
