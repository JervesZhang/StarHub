"""Explicit S3 version/COMPLIANCE retention candidate, not a publication gate.

No default runtime calls this. Independently approved regional client/policy and
private download root are required. S3 version/bytes/KMS/retention observations
are content checks, not proof of original run authentication, source authority,
physical Delta commits or business publication. No delete/unlock/lease release.
COMPLIANCE retention is irreversible until expiry: only invoke after independent
retention/IAM/cost/privacy approval; local SDK tests do NOT approve deployment.
"""
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import base64
import json
from pathlib import Path
import re
from uuid import uuid4

from overseas_cdc.cloud_schedule import DirectorySpec
from overseas_cdc.contracts import ContractError, strict_json
from overseas_cdc.readiness import read_object_body
from overseas_cdc.remote_jobs import JobBinding, canonical
from .artifact_download import ArtifactPolicy, MAX_MEMBER, unpack_artifacts
from .release import WorkflowRelease

FILES = ('artifacts.archive', 'manifest.json', 'run_results.json')
SUCCESS = 'CONTENT_VERIFIED_NOT_PUBLISHED'
FAILED = 'FAILED_WORKFLOW_DIAGNOSTICS_ONLY'


@dataclass(frozen=True)
class RetentionPolicy:
    region: str
    bucket: str
    prefix: str
    expected_bucket_owner: str
    kms_key_arn: str
    retention_days: int
    download_policy: ArtifactPolicy
    landing_directories: tuple[DirectorySpec, ...]

    def __post_init__(self):
        if not isinstance(self.region, str) or not re.fullmatch(r'[a-z]{2}-[a-z]+-[0-9]', self.region):
            raise ContractError('fixed approved AWS region required')
        if (type(self.bucket) is not str or not re.fullmatch(r'[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]', self.bucket)
                or '..' in self.bucket or '.-' in self.bucket or '-.' in self.bucket
                or re.fullmatch(r'[0-9.]+', self.bucket)):
            raise ContractError('fixed general-purpose evidence bucket required')
        if (type(self.prefix) is not str or len(self.prefix) > 256 or not self.prefix
                or any(not re.fullmatch(r'[A-Za-z0-9_-]+', p) for p in self.prefix.split('/'))):
            raise ContractError('fixed safe regional evidence prefix required')
        if (type(self.expected_bucket_owner) is not str or not re.fullmatch(r'[0-9]{12}', self.expected_bucket_owner)
                or type(self.kms_key_arn) is not str or not re.fullmatch(
                    'arn:aws:kms:' + re.escape(self.region) + ':' + self.expected_bucket_owner +
                    r':key/[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', self.kms_key_arn)):
            raise ContractError('fixed regional owner/KMS key ARN required')
        if type(self.retention_days) is not int or not 1 <= self.retention_days <= 3650:
            raise ContractError('explicit approved bounded retention days required')
        if not isinstance(self.download_policy, ArtifactPolicy):
            raise ContractError('fixed private download policy required')
        self.download_policy.__post_init__()
        if (type(self.landing_directories) is not tuple or not self.landing_directories
                or any(not isinstance(d, DirectorySpec) for d in self.landing_directories)
                or {d.kind for d in self.landing_directories} != {'business', 'schema'}):
            raise ContractError('complete fixed business/schema Landing scope required')
        for d in self.landing_directories:
            if self.bucket == d.bucket and (self.prefix == d.root or self.prefix.startswith(d.root + '/')
                                          or d.root.startswith(self.prefix + '/')):
                raise ContractError('evidence retention must not mutate Landing/control scope')


def _identity(value):
    return type(value) is str and 0 < len(value) <= 2048 and not any(ord(c) <= 32 or ord(c) == 127 for c in value)


def _response(value):
    metadata = value.get('ResponseMetadata') if isinstance(value, dict) else None
    if (not isinstance(metadata, dict) or type(metadata.get('HTTPStatusCode')) is not int
            or metadata['HTTPStatusCode'] != 200 or not _identity(metadata.get('RequestId'))):
        raise ContractError('complete S3 HTTP200 request identity required')
    return metadata['RequestId']


def _download_bytes(record, policy, binding, release, parent_run_id, task_run_id):
    if not isinstance(record, dict) or record.get('status') not in (SUCCESS, FAILED):
        raise ContractError('complete downloaded content/failed diagnostic receipt required')
    expected = dict(scope='LOCAL_RETRIEVED_ARTIFACT_CONTENT_NOT_COMMIT_OR_PUBLICATION',
        binding_sha256=binding.digest, release_sha256=release.digest,
        parent_run_id=parent_run_id, task_run_id=task_run_id)
    if (any(record.get(k) != v or type(record.get(k)) is not type(v) for k, v in expected.items())
            or record.get('workflow_outcome') != ('REMOTE_SUCCEEDED' if record['status'] == SUCCESS else 'FAILED')):
        raise ContractError('download identity/outcome differs from independent fixed binding')
    source, model = release.source_for_task(record.get('task_key'))
    root = policy.download_policy.retention_root.resolve()
    value = record.get('retention_directory')
    if type(value) is not str:
        raise ContractError('exact local download attempt required')
    attempt = Path(value)
    if (not attempt.is_absolute() or attempt.parent != root or attempt.resolve() != attempt
            or not re.fullmatch(r'dbt-artifacts-[0-9a-f]{32}', attempt.name) or not attempt.is_dir()
            or attempt.is_symlink() or getattr(attempt, 'is_junction', lambda: False)()):
        raise ContractError('fixed private immediate download attempt required')
    contents = {}
    for name in (*FILES, 'receipt.json'):
        p = attempt / name
        if not p.is_file() or p.is_symlink() or p.stat().st_size > MAX_MEMBER:
            raise ContractError('complete ordinary bounded downloaded artifact files required')
        with p.open('rb') as handle:
            contents[name] = handle.read(MAX_MEMBER + 1)
        if not contents[name] or len(contents[name]) > MAX_MEMBER:
            raise ContractError('empty/oversized downloaded artifact file refused')
    receipt = strict_json(contents['receipt.json'])
    if canonical(receipt) != canonical({k:v for k,v in record.items() if k != 'retention_directory'}):
        raise ContractError('saved download receipt differs from exact returned content')
    if (type(record.get('files')) is not dict or set(record['files']) != set(FILES)
            or any(record['files'][name] != sha256(contents[name]).hexdigest() for name in FILES)):
        raise ContractError('download bytes differ from exact receipt hashes')
    pair = unpack_artifacts(contents['artifacts.archive'], policy.download_policy.archive_format)
    if pair != (contents['manifest.json'], contents['run_results.json']):
        raise ContractError('retained archive differs from downloaded artifact pair')
    if record['status'] == SUCCESS:
        proof = release.verify_task_artifacts(binding, parent_run_id, task_run_id, record['task_key'],
                                             contents['manifest.json'], contents['run_results.json'])
        if canonical(proof) != canonical(record.get('build_content')):
            raise ContractError('downloaded successful build content differs on recheck')
    elif 'build_content' in record:
        raise ContractError('failed workflow cannot carry successful build proof')
    return attempt, contents


def retain_task_artifacts(*, s3, policy, record, binding, release, parent_run_id, task_run_id, now):
    """Create-only individual version retention and last receipt, not run success.

    All local bytes validated before network. Partial/uncertain writes are retained
    with planned keys in a private progress journal; never retry unconditionally,
    delete, overwrite or downgrade retention. A new explicit attempt has new keys.
    Exact GetObject VersionId/IfMatch/checksum/KMS/COMPLIANCE/date/bytes are checked.
    IAM/privacy/region/retention authenticity and live SDK remain G8/G9 pending.
    """
    if not isinstance(policy, RetentionPolicy):
        raise ContractError('independently fixed retention policy required')
    policy.__post_init__()
    if (not isinstance(binding, JobBinding) or not isinstance(release, WorkflowRelease)
            or (binding.region,binding.workspace_id,binding.job_id,binding.release_digest,binding.target_tables) !=
               (release.region,release.workspace_id,release.job_id,release.digest,release.targets)
            or binding.region != policy.region
            or any(type(v) is not int or not 1 <= v <= 2**63-1 for v in (parent_run_id, task_run_id))
            or parent_run_id == task_run_id):
        raise ContractError('fixed independent workflow/binding/task/region required')
    if (type(now) is not datetime or now.tzinfo != timezone.utc or now.microsecond != 0):
        raise ContractError('independently supplied exact UTC-second retention clock required')
    try:
        until = now + timedelta(days=policy.retention_days)
    except OverflowError:
        raise ContractError('retention date outside supported UTC range') from None
    if getattr(getattr(s3, 'meta', None), 'region_name', None) != policy.region:
        raise ContractError('fixed regional S3 evidence client required')
    attempt, contents = _download_bytes(record, policy, binding, release, parent_run_id, task_run_id)
    attempt_id = uuid4().hex
    prefix = f'{policy.prefix}/{binding.digest}/{parent_run_id}-{task_run_id}/{attempt_id}/'
    progress = dict(scope='S3_RETENTION_CONTENT_NOT_AUTHENTICATED_RUN_OR_PUBLICATION',
        status='RETENTION_IN_PROGRESS', binding_sha256=binding.digest, release_sha256=release.digest,
        parent_run_id=parent_run_id, task_run_id=task_run_id, task_key=record['task_key'],
        download_status=record['status'], region=policy.region, bucket=policy.bucket,
        attempt_id=attempt_id, retained_until=until.isoformat(), objects=[], planned_key=None)
    journal = attempt / ('retention-progress-' + attempt_id + '.json')

    def save_progress():
        raw = (json.dumps(progress, ensure_ascii=False, indent=2) + '\n').encode()
        temp = journal.with_name(journal.name + '.tmp-' + uuid4().hex)
        with temp.open('xb') as handle:
            handle.write(raw)
        temp.replace(journal)  # private current attempt only, never sealed or remote objects

    try:
        save_progress()
        params = dict(Bucket=policy.bucket, ExpectedBucketOwner=policy.expected_bucket_owner)
        _response(location := s3.get_bucket_location(**params))
        if (location.get('LocationConstraint') or 'us-east-1') != policy.region:
            raise ContractError('actual evidence bucket region differs')
        _response(versioning := s3.get_bucket_versioning(**params))
        if versioning.get('Status') != 'Enabled':
            raise ContractError('evidence bucket versioning must be enabled')
        _response(lock := s3.get_object_lock_configuration(**params))
        if lock.get('ObjectLockConfiguration', {}).get('ObjectLockEnabled') != 'Enabled':
            raise ContractError('evidence bucket Object Lock must be enabled')

        def put(name, raw):
            key = prefix + name
            progress['planned_key'] = key
            save_progress()  # crash/response-loss leaves exact possibly-written key
            checksum = base64.b64encode(sha256(raw).digest()).decode('ascii')
            metadata = {'binding-sha256': binding.digest, 'release-sha256': release.digest,
                        'parent-run-id': str(parent_run_id), 'task-run-id': str(task_run_id)}
            result = s3.put_object(**params, Key=key, Body=raw, ContentLength=len(raw),
                ContentType='application/json' if name.endswith('.json') else 'application/octet-stream',
                IfNoneMatch='*', ChecksumAlgorithm='SHA256', ChecksumSHA256=checksum,
                ServerSideEncryption='aws:kms', SSEKMSKeyId=policy.kms_key_arn,
                ObjectLockMode='COMPLIANCE', ObjectLockRetainUntilDate=until, Metadata=metadata)
            request_id = _response(result)
            version, etag = result.get('VersionId'), result.get('ETag')
            if (not _identity(version) or version == 'null' or not _identity(etag)
                    or result.get('ChecksumSHA256') != checksum
                    or result.get('ServerSideEncryption') != 'aws:kms'
                    or result.get('SSEKMSKeyId') != policy.kms_key_arn):
                raise ContractError('versioned KMS checksum write result differs')
            progress['objects'].append(dict(name=name, key=key, version_id=version, etag=etag,
                sha256=sha256(raw).hexdigest(), put_request_id=request_id, status='WRITE_OBSERVED_NOT_VERIFIED'))
            save_progress()
            observed = s3.get_object(**params, Key=key, VersionId=version, IfMatch=etag, ChecksumMode='ENABLED')
            # Always consume/close the body before accepting/rejecting its metadata.
            data = read_object_body(observed, MAX_MEMBER)
            get_id = _response(observed)
            if (type(observed.get('ContentLength')) is not int or observed['ContentLength'] != len(raw)
                    or observed.get('VersionId') != version or observed.get('ETag') != etag
                    or observed.get('ChecksumSHA256') != checksum or observed.get('Metadata') != metadata
                    or observed.get('ServerSideEncryption') != 'aws:kms'
                    or observed.get('SSEKMSKeyId') != policy.kms_key_arn
                    or observed.get('ObjectLockMode') != 'COMPLIANCE'
                    or type(observed.get('ObjectLockRetainUntilDate')) is not datetime
                    or observed['ObjectLockRetainUntilDate'] != until or data != raw):
                raise ContractError('exact retained S3 version/bytes/metadata/COMPLIANCE observation differs')
            progress['objects'][-1].update(status='RETAINED_VERSION_CONTENT_VERIFIED', get_request_id=get_id)
            progress['planned_key'] = None
            save_progress()

        for name in FILES:
            put(name, contents[name])
        receipt = dict(scope=progress['scope'], binding_sha256=binding.digest, release_sha256=release.digest,
            parent_run_id=parent_run_id, task_run_id=task_run_id, task_key=record['task_key'],
            download_status=record['status'], objects=deepcopy(progress['objects']),
            retained_until=until.isoformat(), status='RETAINED_CONTENT_NOT_PUBLISHED')
        put('receipt.json', (json.dumps(receipt, ensure_ascii=False, indent=2) + '\n').encode())
        progress['status'] = 'RETAINED_CONTENT_NOT_PUBLISHED'
        save_progress()
    except BaseException as error:
        progress['status'] = 'RETENTION_FAILED_OR_UNCERTAIN_NOT_PUBLISHED'
        try:
            save_progress()
        except Exception:
            pass  # primary interruption/error remains; absent journal is not recovery proof
        if isinstance(error, Exception):
            raise ContractError('regional artifact retention failed or uncertain; preserve private journal/objects, no publish') from None
        raise
    return deepcopy(dict(progress, private_journal=str(journal)))
