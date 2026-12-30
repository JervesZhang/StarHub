"""Historical marker loss, damaged JSON, and acquisition fencing regressions."""
import json
from datetime import timedelta

import pytest

from fixtures import configs
from fakes import StorageError
from test_runtime import clients, context
from starhub_runtime.contracts import RuntimeFailure, canonical, digest
from starhub_runtime.execution import execute
from starhub_runtime.recovery import release_unsubmitted


def setup_execution():
    config = configs()[-2]
    spec, storage, jobs, kms = clients(config)
    jobs.commit_id_for_run = lambda run_id: str(run_id)
    target = ".".join((spec["catalog"], spec["schema"], config["target"]["ods_table"]))
    publication = "publications/" + digest(target) + "/"
    lease_key = "leases/" + digest(target) + ".json"

    def run(offset=0):
        ctx = {key: value + timedelta(hours=offset) for key, value in context().items()}
        return execute(config, ctx, spec, storage=storage, jobs=jobs, kms=kms)

    return config, storage, jobs, publication, lease_key, run


def snapshot(storage, jobs):
    return dict(storage.client.objects), len(storage.client.calls), list(jobs.calls)


def assert_read_only(storage, jobs, before):
    objects, call_count, remote_calls = before
    assert storage.client.objects == objects
    assert all(call[0] != "put" for call in storage.client.calls[call_count:])
    assert jobs.calls == remote_calls


@pytest.mark.parametrize("remove_index", [False, True])
@pytest.mark.parametrize("new_owner_state", ["completed", "running", "finalizing", "missing"])
def test_missing_both_markers_preserves_newer_latest_and_lease(remove_index, new_owner_state):
    _, storage, jobs, publication, lease_key, run = setup_execution()
    assert run()["commit_id"] == "100"
    index, _ = storage.get(publication + "2026122908.json")
    base = index["base"]
    assert run(1)["commit_id"] == "101"
    for suffix in ("completed.json", "receipt.json"):
        del storage.client.objects[storage.bucket, storage.root + f"runs/{base}/{suffix}"]
    if remove_index:
        del storage.client.objects[storage.bucket, storage.root + publication + "2026122908.json"]
    lease, _ = storage.get(lease_key)
    if new_owner_state == "missing":
        del storage.client.objects[storage.bucket, storage.root + lease_key]
    else:
        lease["status"] = new_owner_state
        storage.client.objects[storage.bucket, storage.root + lease_key] = canonical(lease)
    before = snapshot(storage, jobs)
    if remove_index:
        with pytest.raises(RuntimeFailure, match="HistoricalExecutionUnconfirmed.*latest unchanged.*recovery required") as raised:
            run()
        assert base in str(raised.value)
        assert publication + "2026122908.json" in str(raised.value)
    else:
        result = run()
        assert result["historical"] and not result["current"]
        assert result["run_id"] == 100 and result["commit_id"] == "100"
    assert_read_only(storage, jobs, before)
    assert len(jobs.tokens) == 2


@pytest.mark.parametrize("survivor", ["request", "submission", "submit-intent", "inputs", "publication"])
def test_single_surviving_durable_attempt_cannot_be_reacquired(survivor):
    _, storage, jobs, publication, _, run = setup_execution()
    run()
    index, _ = storage.get(publication + "2026122908.json")
    base = index["base"]
    run(1)
    for bucket, key in list(storage.client.objects):
        if f"runs/{base}/" in key and key != storage.root + f"runs/{base}/{survivor}.json":
            del storage.client.objects[bucket, key]
    del storage.client.objects[storage.bucket, storage.root + publication + "2026122908.json"]
    before = snapshot(storage, jobs)
    with pytest.raises(RuntimeFailure, match="HistoricalExecutionUnconfirmed.*recovery required"):
        run()
    assert_read_only(storage, jobs, before)


@pytest.mark.parametrize("suffix", ["completed.json", "receipt.json"])
@pytest.mark.parametrize("raw,cause", [
    (b"{broken", json.JSONDecodeError), (b"\xff", UnicodeDecodeError),
    (b"null", ValueError), (b"[]", ValueError), (b'"wrong"', ValueError),
    (b"1", ValueError), (b"false", ValueError), (b"{}", ValueError),
    (b'{"unexpected":true}', (RuntimeFailure, ValueError)),
])
def test_damaged_initial_evidence_has_exact_path_and_cause_with_zero_writes(suffix, raw, cause):
    _, storage, jobs, publication, _, run = setup_execution()
    run()
    index, _ = storage.get(publication + "2026122908.json")
    base = index["base"]
    key = storage.root + f"runs/{base}/{suffix}"
    storage.client.objects[storage.bucket, key] = raw
    before = snapshot(storage, jobs)
    with pytest.raises(RuntimeFailure, match="HistoricalExecutionUnconfirmed.*latest unchanged.*recovery required") as raised:
        run()
    assert base in str(raised.value) and f"s3://{storage.bucket}/{key}" in str(raised.value)
    assert isinstance(raised.value.__cause__, cause)
    assert_read_only(storage, jobs, before)


@pytest.mark.parametrize("prior_exists", [False, True])
def test_acquisition_uses_lease_snapshot_from_before_history_probes(prior_exists):
    _, storage, jobs, publication, lease_key, run = setup_execution()
    if prior_exists:
        run(-1)
    original = storage.client.get_object
    injected = False
    after_interleave = None

    def raced(**kwargs):
        nonlocal injected, after_interleave
        if not injected and kwargs["Key"].endswith("/publication.json"):
            injected = True
            # The last probe observes absence, then another attempt completes
            # this run and the next hour before this attempt takes its lease.
            with pytest.raises(StorageError) as missing:
                original(**kwargs)
            run()
            run(1)
            after_interleave = snapshot(storage, jobs)
            raise missing.value
        return original(**kwargs)

    storage.client.get_object = raced
    with pytest.raises(RuntimeFailure, match="ExecutionAcquisitionConflict.*latest unchanged.*recovery required") as raised:
        run()
    assert isinstance(raised.value.__cause__, StorageError)
    assert injected and storage.client.objects == after_interleave[0]
    assert jobs.calls == after_interleave[2]
    attempted_puts = [call for call in storage.client.calls[after_interleave[1]:] if call[0] == "put"]
    assert len(attempted_puts) == 1 and attempted_puts[0][2] == storage.root + lease_key
    latest, _ = storage.get(publication + "latest.json")
    assert latest["interval"]["partition_key"] == "2026122909"


@pytest.mark.parametrize("status", ["running", "finalizing"])
def test_original_unfinished_lease_still_resumes_without_completion_markers(status):
    _, storage, jobs, _, lease_key, run = setup_execution()
    if status == "running":
        jobs.failure = "FAILED"
    else:
        storage.client.fail_put = lambda key: key.endswith("/latest.json")
    with pytest.raises((RuntimeFailure, StorageError)):
        run()
    lease, _ = storage.get(lease_key)
    assert lease["status"] == status
    storage.client.objects.pop((storage.bucket, storage.root + f"runs/{lease['owner']}/receipt.json"), None)
    jobs.failure = None
    storage.client.fail_put = None
    result = run()
    assert result["published"] and result["run_id"] == 100 and not result["historical"]
    assert len(jobs.tokens) == 1 and storage.get(lease_key)[0]["status"] == "completed"


def test_explicit_unsubmitted_abort_can_retry_original_request():
    _, storage, jobs, _, lease_key, run = setup_execution()
    jobs.drift = True
    with pytest.raises(RuntimeFailure, match="drift"):
        run()
    lease, _ = storage.get(lease_key)
    release_unsubmitted(storage, lease_key=lease_key, owner=lease["owner"])
    jobs.drift = False
    assert run()["published"] and len(jobs.tokens) == 1


def test_fresh_config_for_same_partition_can_acquire_completed_target():
    config, _, jobs, _, _, run = setup_execution()
    run()
    config["target"]["ods_table_comment"] = "new reviewed config"
    assert run()["published"] and len(jobs.tokens) == 2


@pytest.mark.parametrize("probe", ["lease", "index", "request", "submission", "submit-intent", "inputs", "publication"])
def test_fresh_extended_probe_infrastructure_error_keeps_original_type(probe):
    _, storage, jobs, publication, lease_key, run = setup_execution()
    original = storage.client.get_object
    needle = {"lease": lease_key, "index": publication + "2026122908.json"}.get(probe, "/" + probe + ".json")

    def unavailable(**kwargs):
        if kwargs["Key"].endswith(needle):
            raise StorageError("ServiceUnavailable")
        return original(**kwargs)

    storage.client.get_object = unavailable
    before = snapshot(storage, jobs)
    with pytest.raises(StorageError, match="ServiceUnavailable"):
        run()
    assert_read_only(storage, jobs, before)
