"""Single version-pinned S3 input bundle CANDIDATE; never default Cloud authority.

This is a runtime input artifact, NOT a new Landing manifest/control directory.
No independent approval, producer freeze, source coverage, retention policy or
physical fencing is implemented. Expected deployment inputs must be protected.
Conditional create + version GET + exact bytes are consistency checks, not proof
of immutable storage/remote RunAs permission. Partial objects are never deleted;
publication failure propagates and does not release leases or authorize writes.
"""
from dataclasses import dataclass
from hashlib import sha256
import re

from .cloud_schedule import FrozenPlan, DirectorySpec
from .contracts import ContractError
from .readiness import read_object_body
from .remote_release import validate_prewrite_input_content

MAX_INPUT_BUNDLE_BYTES = 4 * 1024 * 1024


def _identity(value):
    return (isinstance(value, str) and 0 < len(value) <= 2048 and
            value == value.strip() and not any(ord(c) < 33 or ord(c) == 127 for c in value))


@dataclass(frozen=True)
class PublishedInputCandidate:
    bucket: str
    key: str
    sha256: str
    version_id: str
    etag: str

    def __post_init__(self):
        if (not all(_identity(v) for v in (self.bucket, self.key, self.version_id, self.etag)) or
                self.version_id == 'null' or not isinstance(self.sha256, str) or
                not re.fullmatch('[0-9a-f]{64}', self.sha256)):
            raise ContractError('exact version-pinned input artifact identity required')


@dataclass(frozen=True)
class S3InputPublisherCandidate:
    """Fixed single-object publication/read; no capture_and_publish or auth issuance.

    s3 must be an independently configured versioned general-purpose bucket client
    with a protected principal. KMS ARN/owner/region/inputs are fixed deployment
    inputs, never overrides in conf or artifact content. Real IAM/retention/token
    rotation/remote access and immutable publication remain G3/G8/G9 requirements.
    """
    s3: object
    region: str
    bucket: str
    prefix: str
    expected_bucket_owner: str
    kms_key_arn: str
    deployment_digest: str
    dag_id: str
    timezone: str
    config_bytes: bytes
    release: object
    metastore_id: str
    directories: tuple

    def __post_init__(self):
        from .cloud_schedule import HourlyRequest
        from job_workflow_candidate.release import WorkflowRelease
        from job_workflow_candidate.cloud import validate_workflow_mapping
        HourlyRequest(self.dag_id, 'publication-contract', '2026121309', '2026121309',
                      self.timezone, self.deployment_digest)
        if (not isinstance(self.release, WorkflowRelease) or self.release.region != self.region or
                type(self.config_bytes) is not bytes):
            raise ContractError('fixed workflow region/config required before publication')
        validate_workflow_mapping(self.release, self.config_bytes, self.release.targets)
        if (not isinstance(self.bucket, str) or not re.fullmatch('[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]', self.bucket) or
                '..' in self.bucket or '.-' in self.bucket or '-.' in self.bucket or
                not isinstance(self.prefix, str) or not self.prefix or len(self.prefix) > 256 or
                any(not re.fullmatch('[A-Za-z0-9_-]+', p) for p in self.prefix.split('/'))):
            raise ContractError('fixed general-purpose bucket and safe runtime artifact prefix required')
        if (not isinstance(self.expected_bucket_owner, str) or
                not re.fullmatch('[0-9]{12}', self.expected_bucket_owner) or
                not isinstance(self.kms_key_arn, str) or not re.fullmatch(
                    'arn:aws:kms:' + re.escape(self.region) + ':' + self.expected_bucket_owner +
                    ':key/[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', self.kms_key_arn)):
            raise ContractError('fixed expected account and regional KMS key ARN required')
        if (not isinstance(self.directories, tuple) or not self.directories or
                any(not isinstance(d, DirectorySpec) for d in self.directories) or
                {d.kind for d in self.directories} != {'business', 'schema'} or
                len({(d.bucket, d.root) for d in self.directories}) != len(self.directories)):
            raise ContractError('fixed complete Landing directory scope required')
        for spec in self.directories:
            if spec.bucket == self.bucket and (self.prefix == spec.root or
                    self.prefix.startswith(spec.root + '/') or spec.root.startswith(self.prefix + '/')):
                raise ContractError('runtime input artifact must not mutate any Landing directory')
        from uuid import UUID
        try:
            if str(UUID(self.metastore_id)) != self.metastore_id:
                raise ValueError()
        except (ValueError, TypeError, AttributeError):
            raise ContractError('canonical fixed metastore required') from None

    def _content(self, frozen):
        from job_workflow_candidate.cloud import validate_workflow_mapping
        if not isinstance(frozen, FrozenPlan):
            raise ContractError('exact persisted FrozenPlan required; never recapture current schema')
        request, binding = frozen.request, frozen.binding
        if ((request.deployment_digest, request.dag_id, request.timezone) !=
                (self.deployment_digest, self.dag_id, self.timezone) or
                frozen.config_bytes != self.config_bytes or
                (binding.region, binding.workspace_id, binding.job_id, binding.release_digest,
                 binding.target_tables, binding.metastore_id) !=
                (self.region, self.release.workspace_id, self.release.job_id, self.release.digest,
                 self.release.targets, self.metastore_id)):
            raise ContractError('frozen input differs from fixed publication deployment')
        validate_workflow_mapping(self.release, frozen.config_bytes, binding.target_tables)
        validate_prewrite_input_content(binding=binding, request=request, directories=self.directories,
                                        config_bytes=frozen.config_bytes,
                                        readiness_bytes=frozen.readiness_bytes, schema_bytes=frozen.schema_bytes)
        raw = frozen.to_json().encode('utf-8')
        if not raw or len(raw) > MAX_INPUT_BUNDLE_BYTES:
            raise ContractError('bounded canonical input bundle required')
        digest = sha256(raw).hexdigest()
        return raw, digest, self.prefix + '/' + digest + '.json'

    def _client(self):
        if getattr(getattr(self.s3, 'meta', None), 'region_name', None) != self.region:
            raise ContractError('fixed S3 client region required; no endpoint fallback')

    def _response(self, result):
        if (not isinstance(result, dict) or not _identity(result.get('VersionId')) or
                result['VersionId'] == 'null' or not _identity(result.get('ETag')) or
                result.get('ServerSideEncryption') != 'aws:kms' or
                result.get('SSEKMSKeyId') != self.kms_key_arn):
            raise ContractError('exact versioned KMS input artifact response required')

    def publish(self, *, frozen):
        raw, digest, key = self._content(frozen)
        self._client()
        try:
            result = self.s3.put_object(Bucket=self.bucket, Key=key, Body=raw,
                ExpectedBucketOwner=self.expected_bucket_owner, IfNoneMatch='*',
                ContentType='application/json', ChecksumAlgorithm='SHA256',
                ServerSideEncryption='aws:kms', SSEKMSKeyId=self.kms_key_arn)
        except Exception as error:
            response = getattr(error, 'response', None)
            if (isinstance(response, dict) and
                    isinstance(response.get('ResponseMetadata'), dict) and
                    isinstance(response.get('Error'), dict) and
                    response['ResponseMetadata'].get('HTTPStatusCode') == 412 and
                    response['Error'].get('Code') == 'PreconditionFailed'):
                # Only exact conditional conflict may compare existing content.
                # Never infer success from HEAD/ETag/hash or retry PUT unconditionally.
                return self._read(raw, digest, key, None)
            raise ContractError('input publication failed or outcome uncertain; no retry/delete/release') from None
        self._response(result)
        ref = PublishedInputCandidate(self.bucket, key, digest, result['VersionId'], result['ETag'])
        return self._read(raw, digest, key, ref)

    def read(self, *, frozen, published):
        raw, digest, key = self._content(frozen)
        if (not isinstance(published, PublishedInputCandidate) or
                (published.bucket, published.key, published.sha256) != (self.bucket, key, digest)):
            raise ContractError('published reference differs from exact fixed bundle')
        self._client()
        self._read(raw, digest, key, published)
        return FrozenPlan.from_json(raw.decode('utf-8'))

    def _read(self, raw, digest, key, published):
        params = dict(Bucket=self.bucket, Key=key, ExpectedBucketOwner=self.expected_bucket_owner)
        if published is not None:
            params.update(VersionId=published.version_id, IfMatch=published.etag)
        try:
            result = self.s3.get_object(**params)
        except Exception:
            raise ContractError('fixed input artifact GET failed; no fallback or partial success') from None
        try:
            self._response(result)
            if (type(result.get('ContentLength')) is not int or result['ContentLength'] != len(raw) or
                    (published is not None and (result['VersionId'], result['ETag']) !=
                     (published.version_id, published.etag))):
                raise ContractError('input artifact version/length differs from fixed bundle')
        except BaseException:
            close = getattr(result.get('Body') if isinstance(result, dict) else None, 'close', None)
            if callable(close):
                try:
                    close()
                except BaseException:
                    pass
            raise
        actual = read_object_body(result, MAX_INPUT_BUNDLE_BYTES)
        if actual != raw or sha256(actual).hexdigest() != digest:
            raise ContractError('input artifact differs from exact fixed bytes; no publication success')
        return PublishedInputCandidate(self.bucket, key, digest, result['VersionId'], result['ETag'])
