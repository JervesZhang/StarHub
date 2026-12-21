"""Explicit original-task dbt artifact retrieval candidate, NOT publication.

The deployment must independently fix the REST client, release, binding, egress
origins/header policy and private retention root. No default runtime calls this.
Presigned links/headers are capabilities: never log/store them or attach workspace
OAuth to their GET. Official API documents compression but not an archive format;
ZIP or TAR.GZ must be explicitly selected and proved against the actual Cloud BOM.
Local retention is diagnostic content, not authenticated immutable regional storage,
physical commit proof, approval, lease release, fencing or business publication.
"""
from copy import deepcopy
from dataclasses import dataclass
from hashlib import sha256
from io import BytesIO
from pathlib import Path, PurePosixPath
import gzip
import json
import re
import stat
import tarfile
from urllib.error import HTTPError
from urllib.parse import urlsplit, unquote
from urllib.request import Request, build_opener
from uuid import uuid4
import zipfile

from overseas_cdc.contracts import ContractError
from overseas_cdc.databricks_rest import NoRedirect, read_http_body, close_http_response
from overseas_cdc.remote_jobs import canonical
from .cloud import WorkflowReadClient
from .read_context import inspect_workflow_run_content, _terminal_content

MAX_MEMBERS = 512
MAX_EXPANDED = 64 * 1024 * 1024
MAX_MEMBER = 16 * 1024 * 1024


@dataclass(frozen=True)
class ArtifactPolicy:
    # Each origin/path prefix is independently approved, never learned from output.
    endpoints: tuple[tuple[str, str], ...]
    allowed_headers: tuple[str, ...]
    archive_format: str
    retention_root: Path

    def __post_init__(self):
        if (type(self.endpoints) is not tuple or not self.endpoints
                or any(type(e) is not tuple or len(e) != 2
                       or any(type(v) is not str for v in e) for e in self.endpoints)
                or len(set(self.endpoints)) != len(self.endpoints)):
            raise ContractError('fixed unique artifact endpoints required')
        for endpoint in self.endpoints:
            if type(endpoint) is not tuple or len(endpoint) != 2:
                raise ContractError('exact artifact origin/path-prefix pair required')
            origin, prefix = endpoint
            parts = _url(origin)
            if parts.path not in ('', '/') or parts.query or origin != 'https://' + parts.hostname:
                raise ContractError('canonical fixed artifact HTTPS origin required')
            _path(prefix, directory=True)
        forbidden = {'cookie', 'proxy-authorization', 'host',
                     'connection', 'transfer-encoding', 'content-length'}
        if (type(self.allowed_headers) is not tuple
                or any(type(h) is not str or not re.fullmatch(r'[a-z0-9-]+', h)
                       or h in forbidden for h in self.allowed_headers)
                or len(set(self.allowed_headers)) != len(self.allowed_headers)):
            raise ContractError('fixed lowercase artifact capability header names required')
        if self.archive_format not in ('zip', 'tar.gz'):
            raise ContractError('actual approved artifact archive format required; no guessing')
        root = self.retention_root
        if not isinstance(root, Path) or not root.is_absolute() or not root.is_dir():
            raise ContractError('existing fixed private absolute retention root required')
        for ancestor in (root, *root.parents):
            if ancestor.is_symlink() or getattr(ancestor, 'is_junction', lambda: False)():
                raise ContractError('retention path cannot use symlink/junction aliases')


def _url(value):
    if (type(value) is not str or not value or len(value) > 16384
            or any(ord(c) <= 32 or ord(c) == 127 for c in value)):
        raise ContractError('bounded artifact HTTPS URL required')
    try:
        p = urlsplit(value)
        port = p.port
    except ValueError:
        raise ContractError('invalid artifact URL') from None
    if (p.scheme != 'https' or not p.hostname or p.username or p.password
            or port is not None or p.fragment
            or not re.fullmatch(r'[a-z0-9.-]+', p.hostname)
            or p.hostname in ('localhost',) or re.fullmatch(r'[0-9.]+', p.hostname)):
        raise ContractError('approved artifact HTTPS DNS endpoint required')
    return p


def _path(value, *, directory=False):
    if (type(value) is not str or not value.startswith('/') or '\\' in value
            or unquote(value) != value or any(ord(c) <= 32 for c in value)
            or any(part in ('.', '..', '') for part in value.split('/')[1:-1])
            or (directory and not value.endswith('/'))):
        raise ContractError('canonical literal artifact path required')
    if not directory and (not value or value.endswith('/') or value.split('/')[-1] in ('.', '..')):
        raise ContractError('canonical artifact file path required')


def artifact_request(output, policy):
    if not isinstance(policy, ArtifactPolicy) or not isinstance(output, dict):
        raise ContractError('fixed artifact policy and task output required')
    value = output.get('dbt_output')
    if not isinstance(value, dict) or set(value) - {'artifacts_link', 'artifacts_headers'}:
        raise ContractError('exact available dbt output capability required')
    url = value.get('artifacts_link')
    p = _url(url)
    _path(p.path)
    if not any('https://' + p.hostname == origin and p.path.startswith(prefix)
               for origin, prefix in policy.endpoints):
        raise ContractError('artifact endpoint outside fixed deployment policy')
    headers = value.get('artifacts_headers', {})
    if not isinstance(headers, dict) or len(headers) > 32:
        raise ContractError('bounded artifact header map required')
    seen = set()
    for key, item in headers.items():
        if (type(key) is not str or key.lower() not in policy.allowed_headers
                or key.lower() in seen or type(item) is not str or len(item) > 8192
                or any(ord(c) < 32 or ord(c) == 127 for c in item)):
            raise ContractError('artifact headers differ from fixed artifact capability policy')
        seen.add(key.lower())
    return Request(url, headers=dict(headers), method='GET')


def download_archive(request, *, transport=None):
    response = None
    primary = None
    try:
        # Separate opener, NO Databricks authenticate() headers and NO redirects.
        response = (transport(request) if transport else
                    build_opener(NoRedirect()).open(request, timeout=60))
        if type(response.getcode()) is not int or response.getcode() != 200:
            raise ContractError('artifact response is not HTTP 200')
        if response.getheader('Content-Encoding', 'identity').lower() != 'identity':
            raise ContractError('unexpected artifact HTTP content encoding')
        return read_http_body(response)
    except BaseException as error:
        primary = error
        if isinstance(error, HTTPError):
            close_http_response(error, primary=error)
        if isinstance(error, Exception):
            raise ContractError('artifact download failed; capability and backend details redacted') from None
        raise
    finally:
        close_http_response(response, primary=primary)


def unpack_artifacts(raw, archive_format):
    """Read bounded entries in memory; never extract paths or execute archive data."""
    if type(raw) is not bytes or not raw or len(raw) > MAX_MEMBER:
        raise ContractError('bounded compressed artifact bytes required')
    found = {}
    parents = set()
    names = set()
    total = 0
    count = 0

    def member(name, size, stream, directory=False):
        nonlocal total, count
        count += 1
        path = PurePosixPath(name)
        normalized = name.rstrip('/') if directory else name
        if (count > MAX_MEMBERS or type(name) is not str or not normalized
                or path.is_absolute() or path.as_posix() != name.rstrip('/')
                or any(part in ('.', '..') for part in path.parts)
                or '\\' in name or ':' in name or any(ord(c) < 32 or ord(c) == 127 for c in name)
                or normalized in names):
            raise ContractError('unsafe/duplicate artifact archive member')
        names.add(normalized)
        if type(size) is not int or not 0 <= size <= MAX_MEMBER:
            raise ContractError('artifact member size limit')
        total += size
        if total > MAX_EXPANDED or (directory and size):
            raise ContractError('artifact expanded size limit')
        if directory:
            return
        data = stream.read(size + 1)
        if len(data) != size:
            raise ContractError('incomplete artifact archive member')
        if path.name in ('manifest.json', 'run_results.json'):
            if path.name in found:
                raise ContractError('ambiguous dbt artifact basename')
            found[path.name] = data
            parents.add(path.parent)

    try:
        if archive_format == 'zip':
            with zipfile.ZipFile(BytesIO(raw)) as archive:
                for info in archive.infolist():
                    mode = info.external_attr >> 16
                    if (info.flag_bits & 1 or stat.S_ISLNK(mode)
                            or stat.S_IFMT(mode) not in (0, stat.S_IFREG, stat.S_IFDIR)):
                        raise ContractError('special/encrypted artifact archive member refused')
                    with archive.open(info) as stream:
                        member(info.filename, info.file_size, stream, info.is_dir())
        elif archive_format == 'tar.gz':
            with gzip.GzipFile(fileobj=BytesIO(raw)) as compressed:
                expanded = compressed.read(MAX_EXPANDED + 1)
            if len(expanded) > MAX_EXPANDED:
                raise ContractError('artifact TAR expanded size limit')
            with tarfile.open(fileobj=BytesIO(expanded), mode='r:') as archive:
                for info in archive:
                    if not (info.isfile() or info.isdir()):
                        raise ContractError('special artifact TAR member refused')
                    stream = archive.extractfile(info) if info.isfile() else None
                    try:
                        member(info.name, info.size, stream, info.isdir())
                    finally:
                        if stream is not None:
                            stream.close()
        else:
            raise ContractError('explicit artifact archive format required')
    except Exception:
        raise ContractError('invalid/unsafe artifact archive; no partial artifact success') from None
    if set(found) != {'manifest.json', 'run_results.json'} or len(parents) != 1:
        raise ContractError('complete unique dbt artifact pair required')
    return found['manifest.json'], found['run_results.json']


def _output_identity(output, binding, parent_run_id, task):
    metadata = output.get('metadata')
    if not isinstance(metadata, dict):
        raise ContractError('individual task output metadata required')
    expected = {'run_id': task['run_id'], 'job_id': binding.job_id,
                'job_run_id': parent_run_id, 'attempt_number': 0,
                'original_attempt_run_id': task['run_id']}
    if any(type(metadata.get(k)) is not int or metadata[k] != v for k, v in expected.items()):
        raise ContractError('output metadata differs from original individual task identity')
    if (metadata.get('repair_history', []) != [] or metadata.get('has_more')
            or metadata.get('next_page_token')):
        raise ContractError('repaired/partial task output refused')
    _terminal_content(metadata)
    for field in ('state', 'status'):
        if canonical(metadata.get(field)) != canonical(task.get(field)):
            raise ContractError('task output state differs from complete parent observation')


def retrieve_task_artifacts(*, client, release, binding, parent_run_id, task_run_id,
                            policy, transport=None):
    """Explicit GET/read/retain only. Failed original runs retain diagnostics, not PASS.

    Whole original terminal graph before and after download, plus exact output task
    identity, exclude caller-selected task keys. Fresh retry refetches GetRunOutput;
    never invent links or reuse expired capabilities. No submit/cancel/repair/SQL.
    """
    if (any(type(v) is not int or not 1 <= v <= 2**63-1 for v in (parent_run_id, task_run_id))
            or parent_run_id == task_run_id or not isinstance(policy, ArtifactPolicy)):
        raise ContractError('fixed original parent/task identities and artifact policy required')
    policy.__post_init__()  # recheck the fixed root before a new network/retention attempt
    bridge = WorkflowReadClient(client=client, release=release, binding=binding)
    remote = bridge.inspect(parent_run_id, include_history=True, include_resolved_values=True)
    proof = inspect_workflow_run_content(release=release, binding=binding,
                                       parent_run_id=parent_run_id, remote=remote)
    if proof['outcome'] not in ('REMOTE_SUCCEEDED', 'FAILED'):
        raise ContractError('terminal original workflow required; no premature artifact lookup')
    task = next((t for t in remote['tasks'] if t.get('run_id') == task_run_id), None)
    if task is None or task['task_key'] == 'schema_evolve':
        raise ContractError('actual dbt task run id required')
    # Failure/skipped tasks without dbt output fail retrieval; never infer success.
    _terminal_content(task)
    attempt = policy.retention_root / ('dbt-artifacts-' + uuid4().hex)
    attempt.mkdir(mode=0o700)
    record = dict(scope='LOCAL_RETRIEVED_ARTIFACT_CONTENT_NOT_COMMIT_OR_PUBLICATION',
                  binding_sha256=binding.digest, release_sha256=release.digest,
                  parent_run_id=parent_run_id, task_run_id=task_run_id, task_key=task['task_key'],
                  workflow_outcome=proof['outcome'], status='FAILED', files={})

    def save(name, data):
        with (attempt / name).open('xb') as handle:
            handle.write(data)
        if name != 'receipt.json':
            record['files'][name] = sha256(data).hexdigest()

    try:
        output = client._call('GET', '/api/2.2/jobs/runs/get-output', {'run_id': task_run_id})
        _output_identity(output, binding, parent_run_id, task)
        if proof['outcome'] == 'REMOTE_SUCCEEDED' and (output.get('error') or output.get('error_trace')):
            raise ContractError('successful workflow has contradictory task output error')
        request = artifact_request(output, policy)
        archive = download_archive(request, transport=transport)
        save('artifacts.archive', archive)
        manifest, results = unpack_artifacts(archive, policy.archive_format)
        save('manifest.json', manifest)
        save('run_results.json', results)
        later = bridge.inspect(parent_run_id, include_history=True, include_resolved_values=True)
        if canonical(later) != canonical(remote):
            raise ContractError('terminal original workflow changed during artifact retrieval')
        # Failed run evidence must be retained, never weakened into build success.
        if proof['outcome'] == 'REMOTE_SUCCEEDED':
            record['build_content'] = release.verify_task_artifacts(binding, parent_run_id,
                task_run_id, task['task_key'], manifest, results)
            record['status'] = 'CONTENT_VERIFIED_NOT_PUBLISHED'
        else:
            record['status'] = 'FAILED_WORKFLOW_DIAGNOSTICS_ONLY'
        save('receipt.json', (json.dumps(record, ensure_ascii=False, indent=2) + '\n').encode())
    except BaseException as error:
        # No URL/header/backend exception text in retention or outward diagnostics.
        record['status'] = 'RETRIEVAL_FAILED_NOT_PUBLISHED'
        try:
            if not (attempt / 'receipt.json').exists():
                save('receipt.json', (json.dumps(record, ensure_ascii=False, indent=2) + '\n').encode())
        except Exception:
            pass  # retain primary failure; missing receipt is never successful retention
        if isinstance(error, Exception):
            raise ContractError('task artifact retrieval failed; private diagnostic attempt retained, no publication') from None
        raise
    return deepcopy(dict(record, retention_directory=str(attempt)))
