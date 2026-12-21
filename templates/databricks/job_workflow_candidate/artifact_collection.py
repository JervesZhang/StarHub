"""Explicit entire-original-workflow artifact download/retention candidate.

Consumes a separately persisted terminal RunRecord. No store mutation, submit,
repair, cancel, SQL, lease release or business publication. Actual GET content
selects tasks, never caller task keys. Successful aggregate requires every dbt
artifact, blocking quality and distinct invocations. Failed runs retain available
started-task diagnostics; missing/skipped artifacts stay explicit incomplete.
Default runtime remains UNWIRED. Bootstrap identity/real services are not proven
by local records, hashes or repeated observations. WORM approval is independent.
"""
from copy import deepcopy
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from uuid import uuid4

from overseas_cdc.contracts import ContractError
from overseas_cdc.remote_jobs import JobBinding, RunRecord, canonical
from .artifact_download import ArtifactPolicy, MAX_MEMBER, retrieve_task_artifacts
from .artifact_retention import RetentionPolicy, retain_task_artifacts, FILES
from .cloud import WorkflowReadClient
from .read_context import inspect_workflow_run_content


def collect_workflow_artifacts(*, record, client, release, download_policy,
                               retention_policy, s3, now, transport=None):
    """Explicit collection from a fixed terminal record, never completion/unlock.

    Every eligible actual dbt task is attempted, even if another task fails.
    A failed retrieval/retention is recorded without backend text/capabilities;
    primary interrupts propagate. Successful parent with any missing evidence or
    cross-task quality mismatch fails, preserving private journals and objects.
    Each repeat gets new local/remote keys, never overwrites prior evidence.
    """
    if (not isinstance(record, RunRecord) or not isinstance(record.binding, JobBinding) or record.status not in ('REMOTE_SUCCEEDED', 'FAILED')
            or type(record.run_id) is not int or not 1 <= record.run_id <= 2**63-1):
        raise ContractError('independently persisted terminal original run required')
    if not isinstance(download_policy, ArtifactPolicy) or not isinstance(retention_policy, RetentionPolicy):
        raise ContractError('independent fixed download/regional retention policies required')
    download_policy.__post_init__()
    retention_policy.__post_init__()
    if (download_policy != retention_policy.download_policy or record.binding.region != retention_policy.region
            or getattr(getattr(s3, 'meta', None), 'region_name', None) != retention_policy.region):
        raise ContractError('same private download policy and approved regional S3 client required')
    if type(now) is not datetime or now.tzinfo != timezone.utc or now.microsecond != 0:
        raise ContractError('fixed independently supplied UTC-second clock required')
    bridge = WorkflowReadClient(client=client, release=release, binding=record.binding)
    remote = bridge.inspect(record.run_id, include_history=True, include_resolved_values=True)
    observed = inspect_workflow_run_content(release=release, binding=record.binding,
        parent_run_id=record.run_id, remote=remote)
    if observed['outcome'] != record.status:
        raise ContractError('persisted terminal record differs from actual original workflow')
    directory = download_policy.retention_root / ('workflow-artifacts-' + uuid4().hex)
    directory.mkdir(mode=0o700)
    journal = directory / 'collection.json'
    result = dict(scope='ENTIRE_WORKFLOW_ARTIFACT_CONTENT_NOT_COMMIT_OR_PUBLICATION',
        binding_sha256=record.binding.digest, release_sha256=release.digest,
        parent_run_id=record.run_id, workflow_outcome=observed['outcome'],
        remote_sha256=sha256(canonical(remote).encode()).hexdigest(),
        status='COLLECTION_IN_PROGRESS_NOT_PUBLISHED', tasks=[])

    def save():
        temp = directory / ('collection-' + uuid4().hex + '.tmp')
        with temp.open('xb') as handle:
            handle.write((json.dumps(result, ensure_ascii=False, indent=2) + '\n').encode())
        temp.replace(journal)  # private current attempt, never sealed/remote evidence

    pairs = {}
    try:
        save()
        for task in remote['tasks']:
            if task['task_key'] == 'schema_evolve':
                continue
            row = dict(task_key=task['task_key'], task_run_id=task.get('run_id'),
                       status='NOT_RETRIEVED_NOT_PUBLISHED')
            result['tasks'].append(row)
            save()  # exact actual task planned before lookup/retention
            if task.get('run_id') is None:
                row['status'] = 'UNSTARTED_TASK_NO_ARTIFACT_ID'
                save()
                continue
            try:
                downloaded = retrieve_task_artifacts(client=client, release=release, binding=record.binding,
                    parent_run_id=record.run_id, task_run_id=task['run_id'], policy=download_policy,
                    transport=transport)
                retained = retain_task_artifacts(s3=s3, policy=retention_policy, record=downloaded,
                    binding=record.binding, release=release, parent_run_id=record.run_id,
                    task_run_id=task['run_id'], now=now)
                row.update(status='TASK_RETAINED_AGGREGATE_PENDING', download_status=downloaded['status'],
                    retained_objects=deepcopy(retained['objects']), retained_until=retained['retained_until'])
                save()
                # Re-read exact local content, not a caller-provided aggregate pair.
                contents = {}
                for name in FILES:
                    path = Path(downloaded['retention_directory']) / name
                    if not path.is_file() or path.is_symlink() or path.stat().st_size > MAX_MEMBER:
                        raise ContractError('retained local artifact differs before aggregate quality')
                    with path.open('rb') as handle:
                        raw = handle.read(MAX_MEMBER + 1)
                    if not raw or len(raw) > MAX_MEMBER or sha256(raw).hexdigest() != downloaded['files'][name]:
                        raise ContractError('retained local content hashes differ before aggregate quality')
                    contents[name] = raw
                pairs[task['task_key']] = (contents['manifest.json'], contents['run_results.json'])
                row.update(status='TASK_CONTENT_RETAINED_NOT_PUBLISHED', download_status=downloaded['status'],
                    retained_objects=deepcopy(retained['objects']), retained_until=retained['retained_until'])
            except Exception:
                row['status'] = 'TASK_RETRIEVAL_OR_RETENTION_FAILED_OR_UNCERTAIN'
            save()
        later = bridge.inspect(record.run_id, include_history=True, include_resolved_values=True)
        if canonical(later) != canonical(remote):
            raise ContractError('entire terminal workflow drift during collection')
        complete = all(row['status'] == 'TASK_CONTENT_RETAINED_NOT_PUBLISHED' for row in result['tasks'])
        if record.status == 'REMOTE_SUCCEEDED':
            if not complete:
                raise ContractError('successful workflow missing full retained task evidence')
            result['workflow_content'] = release.verify_completed_content(later, record.binding, record.run_id, pairs)
            result['status'] = 'RETAINED_WORKFLOW_CONTENT_NOT_PUBLISHED'
        else:
            result['status'] = 'FAILED_WORKFLOW_DIAGNOSTICS_RETAINED' if complete else 'FAILED_WORKFLOW_DIAGNOSTICS_INCOMPLETE'
        save()
    except BaseException as error:
        result['status'] = 'COLLECTION_FAILED_OR_UNCERTAIN_NOT_PUBLISHED'
        result.pop('workflow_content', None)
        try:
            save()
        except Exception:
            pass  # never replace primary error/interrupt; missing journal isn't PASS
        if isinstance(error, Exception):
            raise ContractError('workflow artifact collection failed or uncertain; preserve journals/objects and leases, no publication') from None
        raise
    return deepcopy(dict(result, private_directory=str(directory)))