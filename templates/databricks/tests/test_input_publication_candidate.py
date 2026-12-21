"""Synthetic S3 publication cases, NOT remote access/immutability/Cloud proof."""
from copy import deepcopy
from dataclasses import replace
from hashlib import sha256
import io
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from overseas_cdc import input_publication_candidate as subject
from overseas_cdc.cloud_schedule import DirectorySpec, FrozenPlan
from overseas_cdc.contracts import ContractError, strict_json
from overseas_cdc.remote_jobs import JobBinding, canonical
from overseas_cdc.schema_evolve import Snapshot
from overseas_cdc.schema_input import schema_input_bytes
from job_workflow_candidate.release import SourceScope
import test_cloud_schedule as schedule
from test_job_workflow import fixture
from test_overseas_cdc import source


class SyntheticConflict(Exception):
    def __init__(self, code='PreconditionFailed', status=412):
        self.response = dict(Error=dict(Code=code), ResponseMetadata=dict(HTTPStatusCode=status))


class SyntheticS3:
    def __init__(self, region, kms):
        self.meta = SimpleNamespace(region_name=region)
        self.kms = kms
        self.calls = []
        self.raw = None
        self.put_error = None
        self.get_error = None
        self.put_override = {}
        self.get_override = {}
        self.streams = []
        self.body_factory = io.BytesIO
    def response(self):
        return dict(VersionId='version-1', ETag='"opaque-etag"',
                    ServerSideEncryption='aws:kms', SSEKMSKeyId=self.kms)
    def put_object(self, **kw):
        self.calls.append(('put', kw))
        if self.put_error: raise self.put_error
        self.raw = kw['Body']
        return dict(self.response(), **self.put_override)
    def get_object(self, **kw):
        self.calls.append(('get', kw))
        if self.get_error: raise self.get_error
        stream = self.body_factory(self.raw)
        self.streams.append(stream)
        response = dict(self.response(), Body=stream, ContentLength=len(self.raw))
        response.update(self.get_override)
        return response


class InputPublicationCandidateTest(unittest.TestCase):
    def setUp(self):
        self.request = schedule.request()
        self.config = schedule.input_config()
        self.directories = (DirectorySpec('b', 'data/a', 'business'), DirectorySpec('b', 'schema/a', 'schema'))
        self.release = replace(fixture(), sources=(SourceScope('a','b','t','c.s.ods','c.s.cur'),))
        self.metastore = 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa'
        self.readiness = canonical(dict(directories=schedule.input_receipts(self.request))).encode()
        row = deepcopy(source()); row['evolved_table_comment'] = 'previous'
        row['evolved_columns_json'] = deepcopy(row['columns_json'])
        schema = schema_input_bytes(request=self.request, config_bytes=self.config, readiness_bytes=self.readiness,
                                    metastore_id=self.metastore, target_tables=self.release.targets,
                                    snapshots={'t':Snapshot(row, ())})
        binding = JobBinding(self.release.region, self.request.dag_id, self.request.hour, self.release.digest,
                             self.release.job_id, self.release.targets, sha256(self.config).hexdigest(),
                             sha256(self.readiness).hexdigest(), sha256(schema).hexdigest(),
                             self.release.workspace_id, self.metastore)
        self.frozen = FrozenPlan(self.request, binding, self.config, self.readiness, schema)
        self.kms = 'arn:aws:kms:us-east-1:123456789012:key/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa'
        self.s3 = SyntheticS3(self.release.region, self.kms)
        self.publisher = subject.S3InputPublisherCandidate(
            self.s3, self.release.region, 'runtime-inputs', 'job-inputs/v1', '123456789012', self.kms,
            self.request.deployment_digest, self.request.dag_id, self.request.timezone, self.config,
            self.release, self.metastore, self.directories)
    def publish(self, frozen=None): return self.publisher.publish(frozen=frozen or self.frozen)
    def existing(self):
        self.s3.raw = self.frozen.to_json().encode()
        self.s3.put_error = SyntheticConflict()
    def test_valid_publication_single_put_then_version_pinned_complete_get(self):
        ref = self.publish()
        raw = self.frozen.to_json().encode()
        self.assertEqual(ref.sha256, sha256(raw).hexdigest())
        self.assertEqual(ref.key, 'job-inputs/v1/' + ref.sha256 + '.json')
        self.assertEqual([k for k,v in self.s3.calls], ['put','get'])
        put, get = self.s3.calls[0][1], self.s3.calls[1][1]
        self.assertEqual(put['IfNoneMatch'], '*'); self.assertEqual(put['Body'], raw)
        self.assertEqual(put['ExpectedBucketOwner'], '123456789012')
        self.assertEqual(put['SSEKMSKeyId'], self.kms); self.assertEqual(put['ChecksumAlgorithm'], 'SHA256')
        self.assertEqual(get['VersionId'], ref.version_id); self.assertEqual(get['IfMatch'], ref.etag)
        self.assertTrue(self.s3.streams[0].closed)
    def test_remote_read_hydrates_exact_frozen_plan_no_current_recapture(self):
        ref = self.publish(); self.s3.calls.clear()
        self.assertEqual(self.publisher.read(frozen=self.frozen, published=ref), self.frozen)
        self.assertEqual([k for k,v in self.s3.calls], ['get'])
    def test_exact_412_existing_equal_content_is_idempotent_candidate(self):
        self.existing(); ref = self.publish()
        self.assertEqual(ref.version_id, 'version-1')
        self.assertNotIn('VersionId', self.s3.calls[-1][1])
        self.assertTrue(self.s3.streams[0].closed)
    def test_existing_wrong_content_same_length_rejected_not_etag_success(self):
        self.existing(); self.s3.raw = b'x' * len(self.s3.raw)
        with self.assertRaises(ContractError): self.publish()
        self.assertTrue(self.s3.streams[0].closed)
        self.assertEqual(len(self.s3.calls), 2)
    def test_existing_wrong_length_rejected_closed(self):
        self.existing(); self.s3.raw = b'{}'
        with self.assertRaises(ContractError): self.publish()
        self.assertTrue(self.s3.streams[0].closed)
    def test_unknown_or_409_conflict_no_get_or_retry(self):
        for error in (SyntheticConflict('ConditionalRequestConflict',409), SyntheticConflict('AccessDenied',403),
                      SyntheticConflict('NoSuchKey',404), SyntheticConflict('PreconditionFailed',403),
                      SyntheticConflict('other',412), RuntimeError('secret-token')):
            self.s3.calls.clear(); self.s3.put_error=error
            with self.subTest(error=type(error)), self.assertRaises(ContractError) as caught: self.publish()
            self.assertNotIn('secret-token', str(caught.exception))
            self.assertEqual([k for k,v in self.s3.calls], ['put'])
    def test_uncertain_put_no_delete_recovery_or_lease_release(self):
        self.s3.put_error = TimeoutError('secret-host')
        with self.assertRaises(ContractError) as caught: self.publish()
        self.assertNotIn('secret-host', str(caught.exception)); self.assertEqual(len(self.s3.calls),1)
    def test_put_response_requires_version_not_null(self):
        for version in (None, '', 'null', True, ' v', 'v\n'):
            self.s3.calls.clear(); self.s3.put_override={'VersionId':version}
            with self.subTest(version=version), self.assertRaises(ContractError): self.publish()
            self.assertEqual(len(self.s3.calls),1)
    def test_put_response_requires_fixed_kms_and_etag(self):
        for override in ({'ETag':''},{'ETag':True},{'ServerSideEncryption':'AES256'},
                         {'SSEKMSKeyId':'wrong-key'}):
            self.s3.calls.clear(); self.s3.put_override=override
            with self.subTest(override=override), self.assertRaises(ContractError): self.publish()
            self.assertEqual(len(self.s3.calls),1)
    def test_version_or_etag_get_mismatch_closed_no_success(self):
        for override in ({'VersionId':'version-2'},{'ETag':'other'}, {'VersionId':'null'}):
            self.s3.get_override=override
            with self.subTest(override=override), self.assertRaises(ContractError): self.publish()
            self.assertTrue(self.s3.streams[-1].closed)
    def test_get_response_wrong_kms_or_length_closed(self):
        for override in ({'ServerSideEncryption':'AES256'},{'SSEKMSKeyId':'wrong'}, {'ContentLength':True}):
            # Synthetic response merges exactly like the remote dictionary.
            original = self.s3.get_object
            def getter(**kw):
                result = original(**kw); result.update(override); return result
            with self.subTest(override=override), patch.object(self.s3,'get_object',side_effect=getter):
                with self.assertRaises(ContractError): self.publish()
            self.assertTrue(self.s3.streams[-1].closed)
    def test_get_error_never_unpinned_fallback_or_retry(self):
        for error in (SyntheticConflict('NoSuchVersion',404), RuntimeError('signed-secret-url')):
            self.s3.calls.clear(); self.s3.get_error=error
            with self.subTest(error=type(error)), self.assertRaises(ContractError) as caught: self.publish()
            self.assertNotIn('signed-secret-url',str(caught.exception))
            self.assertEqual([k for k,v in self.s3.calls], ['put','get'])
    def test_short_reads_require_eof_and_are_closed(self):
        class Short(io.BytesIO):
            def read(self,n=-1): return super().read(min(n,13))
        self.s3.body_factory=Short; self.publish()
        self.assertTrue(self.s3.streams[-1].closed)
    def test_truncated_body_never_returns_partial_bundle(self):
        class Short(io.BytesIO):
            def __init__(self,raw): super().__init__(raw[:-1])
        self.s3.body_factory=Short
        with self.assertRaises(ContractError): self.publish()
        self.assertTrue(self.s3.streams[-1].closed)
    def test_close_failure_not_publication_success(self):
        class Broken(io.BytesIO):
            def close(self): super().close(); raise RuntimeError('close-secret')
        self.s3.body_factory=Broken
        with self.assertRaises(ContractError) as caught: self.publish()
        self.assertNotIn('close-secret',str(caught.exception))
    def test_interrupt_put_propagates_no_get(self):
        self.s3.put_error=KeyboardInterrupt()
        with self.assertRaises(KeyboardInterrupt): self.publish()
        self.assertEqual(len(self.s3.calls),1)
    def test_interrupt_read_propagates_and_closes(self):
        class Interrupted(io.BytesIO):
            def read(self,n=-1): raise KeyboardInterrupt()
        self.s3.body_factory=Interrupted
        with self.assertRaises(KeyboardInterrupt): self.publish()
        self.assertTrue(self.s3.streams[-1].closed)
    def test_cross_deployment_dag_timezone_rejected_before_io(self):
        for kw in (dict(deployment_digest='b'*64),dict(dag_id='other'),dict(timezone='Asia/Shanghai')):
            wrong = replace(self.frozen,request=replace(self.request,**kw)) if 'dag_id' not in kw else None
            with self.subTest(kw=kw), self.assertRaises(ContractError):
                if wrong is None:
                    wrong_binding=replace(self.frozen.binding,dag_id='other')
                    wrong=replace(self.frozen,request=replace(self.request,**kw),binding=wrong_binding)
                self.publish(wrong)
        self.assertEqual(self.s3.calls,[])
    def test_cross_release_workspace_metastore_or_region_rejected_before_io(self):
        for kw in (dict(release_digest='b'*64),dict(workspace_id=2),dict(job_id=43),
                   dict(metastore_id='bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb'),dict(region='us-west-2')):
            with self.subTest(kw=kw), self.assertRaises(ContractError):
                self.publish(replace(self.frozen,binding=replace(self.frozen.binding,**kw)))
        self.assertEqual(self.s3.calls,[])
    def test_self_consistent_modified_config_rejected_before_io(self):
        config=strict_json(self.config); config['added']='ignored'
        raw=canonical(config).encode()
        wrong=replace(self.frozen,config_bytes=raw,binding=replace(self.frozen.binding,config_digest=sha256(raw).hexdigest()))
        with self.assertRaises(ContractError): self.publish(wrong)
        self.assertEqual(self.s3.calls,[])
    def test_self_consistent_wrong_receipt_is_not_approval(self):
        readiness=strict_json(self.readiness); readiness['directories'][0]['prefix']='wrong/'
        raw=canonical(readiness).encode()
        wrong=replace(self.frozen,readiness_bytes=raw,binding=replace(self.frozen.binding,readiness_digest=sha256(raw).hexdigest()))
        with self.assertRaises(ContractError): self.publish(wrong)
        self.assertEqual(self.s3.calls,[])
    def test_wrong_client_region_rejected_before_put(self):
        self.s3.meta.region_name='us-west-2'
        with self.assertRaises(ContractError): self.publish()
        self.assertEqual(self.s3.calls,[])
    def test_bundle_budget_preio_rejected(self):
        with patch.object(subject,'MAX_INPUT_BUNDLE_BYTES',1), self.assertRaises(ContractError): self.publish()
        self.assertEqual(self.s3.calls,[])
    def test_invalid_prefix_owner_kms_or_landing_overlap_constructor_rejected(self):
        values=[dict(prefix='job/../inputs'),dict(prefix='/job'),dict(prefix='job/'),dict(prefix='job/*'),
                dict(expected_bucket_owner='x'),dict(expected_bucket_owner=True),dict(kms_key_arn='alias/key'),
                dict(kms_key_arn=self.kms.replace('us-east-1','us-west-2')),
                dict(bucket='runtime-inputs',prefix='data/a',directories=(DirectorySpec('runtime-inputs','data/a','business'),DirectorySpec('b','schema/a','schema')))]
        for kw in values:
            with self.subTest(kw=kw),self.assertRaises(ContractError): replace(self.publisher,**kw)
        self.assertEqual(self.s3.calls,[])
    def test_reference_wrong_bucket_key_digest_rejected_before_read(self):
        ref=self.publish(); self.s3.calls.clear()
        for kw in (dict(bucket='other-bucket'),dict(key='job-inputs/v1/other.json'),dict(sha256='f'*64)):
            with self.subTest(kw=kw), self.assertRaises(ContractError):
                self.publisher.read(frozen=self.frozen,published=replace(ref,**kw))
        self.assertEqual(self.s3.calls,[])
    def test_reference_invalid_identity_rejected(self):
        ref=self.publish()
        for kw in (dict(version_id='null'),dict(etag=''),dict(version_id=True),dict(key=' bad'),dict(sha256=True)):
            with self.subTest(kw=kw),self.assertRaises(ContractError): replace(ref,**kw)
    def test_no_percall_bucket_key_config_or_credentials_override(self):
        for key in ('bucket','prefix','s3','kms_key_arn','expected_bucket_owner','deployment_digest'):
            with self.subTest(key=key),self.assertRaises(TypeError): self.publisher.publish(frozen=self.frozen,**{key:'other'})
        self.assertEqual(self.s3.calls,[])
    def test_no_default_cloud_wiring_or_capture_and_publish(self):
        import inspect
        from overseas_cdc import cloud_runtime
        self.assertNotIn('input_publication_candidate',inspect.getsource(cloud_runtime.services))
        self.assertFalse(hasattr(self.publisher,'capture_and_publish'))
    def test_malformed_error_metadata_redacted_no_get(self):
        for response in (None, {}, {'Error':None,'ResponseMetadata':[]},
                         {'Error':[],'ResponseMetadata':{'HTTPStatusCode':412}}):
            error=RuntimeError('secret-token');error.response=response
            self.s3.calls.clear();self.s3.put_error=error
            with self.subTest(response=response),self.assertRaises(ContractError) as caught: self.publish()
            self.assertNotIn('secret-token',str(caught.exception))
            self.assertEqual([k for k,v in self.s3.calls],['put'])
    def test_metadata_failure_preserves_error_over_cleanup_interrupt(self):
        class BadClose(io.BytesIO):
            def close(self):
                super().close()
                raise KeyboardInterrupt()
        self.s3.body_factory=BadClose;self.s3.get_override={'VersionId':'wrong'}
        with self.assertRaises(ContractError): self.publish()
        self.assertTrue(self.s3.streams[-1].closed)
    def test_mutated_frozen_content_revalidated_before_io(self):
        object.__setattr__(self.frozen,'readiness_bytes',b'{}')
        with self.assertRaises(ContractError): self.publish()
        self.assertEqual(self.s3.calls,[])
    def test_same_bounded_version_etag_never_content_checksum_claim(self):
        ref=self.publish(); self.assertEqual(ref.etag,'"opaque-etag"')
        self.assertNotEqual(ref.etag,ref.sha256)


if __name__=='__main__': unittest.main()
