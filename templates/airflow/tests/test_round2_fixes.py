"""Cross-attempt publication and historical evidence recovery regressions."""
import io
import json
import zipfile
from datetime import timedelta

import pytest

from fixtures import configs, deployment
from fakes import StorageError
from test_runtime import clients, context
from starhub_runtime.contracts import RuntimeFailure, canonical, digest
from starhub_runtime.execution import execute


@pytest.mark.parametrize("interleave", ["before_claim", "before_latest_write"])
def test_overlapping_completion_cannot_overwrite_a_newer_publication(interleave):
    config = configs()[-2]
    spec, storage, jobs, kms = clients(config)
    jobs.commit_id_for_run = lambda run_id: str(run_id)
    original = getattr(storage.client, "get_object" if interleave == "before_claim" else "put_object")
    injected = False

    def run(ctx):
        return execute(config, ctx, spec, storage=storage, jobs=jobs, kms=kms)

    def raced(**kwargs):
        nonlocal injected
        if not injected and kwargs["Key"].endswith("/latest.json"):
            injected = True
            assert run(context())["commit_id"] == "100"
            assert run({key: value + timedelta(hours=1) for key, value in context().items()})["commit_id"] == "101"
        return original(**kwargs)

    setattr(storage.client, "get_object" if interleave == "before_claim" else "put_object", raced)
    with pytest.raises((RuntimeFailure, StorageError)):
        run(context())
    target = ".".join((spec["catalog"], spec["schema"], config["target"]["ods_table"]))
    latest, _ = storage.get("publications/" + digest(target) + "/latest.json")
    lease, _ = storage.get("leases/" + digest(target) + ".json")
    assert latest["interval"]["partition_key"] == "2026122909" and latest["base"] == lease["owner"]
    before = dict(storage.client.objects)
    assert run(context())["historical"]
    assert storage.client.objects == before and len(jobs.tokens) == 2


def test_interrupted_finalization_resumes_with_original_cas_and_run():
    config = configs()[-2]
    spec, storage, jobs, kms = clients(config)
    storage.client.fail_put = lambda key: key.endswith("/latest.json")
    with pytest.raises(StorageError):
        execute(config, context(), spec, storage=storage, jobs=jobs, kms=kms)
    lease = next(json.loads(raw) for (bucket, key), raw in storage.client.objects.items() if "/leases/" in key)
    assert lease["status"] == "finalizing" and lease["finalization"]["latest_etag"] is None
    storage.client.fail_put = None
    assert execute(config, context(), spec, storage=storage, jobs=jobs, kms=kms)["published"]
    assert len(jobs.tokens) == 1
    lease = next(json.loads(raw) for (bucket, key), raw in storage.client.objects.items() if "/leases/" in key)
    assert lease["status"] == "completed"


@pytest.mark.parametrize("damage", ["missing_field", "missing_artifact", "bad_signature", "digest_mismatch"])
def test_unverifiable_history_has_clear_exception_and_zero_writes(damage):
    config = configs()[-2]
    spec, storage, jobs, kms = clients(config)
    execute(config, context(), spec, storage=storage, jobs=jobs, kms=kms)
    completion_key = next(key for bucket, key in storage.client.objects if key.endswith("/completed.json"))
    completion = json.loads(storage.client.objects[storage.bucket, completion_key])
    if damage == "missing_field":
        del completion["receipt_key"]
    elif damage == "digest_mismatch":
        completion["receipt_sha256"] = "0" * 64
    elif damage == "missing_artifact":
        key = next(key for bucket, key in storage.client.objects if key.endswith("/publication.json"))
        del storage.client.objects[storage.bucket, key]
    else:
        key = storage.root + completion["receipt_key"]
        envelope = json.loads(storage.client.objects[storage.bucket, key])
        envelope["signature"] = "invalid"
        storage.client.objects[storage.bucket, key] = canonical(envelope)
    storage.client.objects[storage.bucket, completion_key] = canonical(completion)
    before = dict(storage.client.objects)
    with pytest.raises(RuntimeFailure, match="HistoricalExecutionUnconfirmed.*base=.*latest unchanged.*recovery required") as raised:
        execute(config, context(), spec, storage=storage, jobs=jobs, kms=kms)
    if damage == "missing_artifact":
        assert f"s3://{storage.bucket}/{key}" in str(raised.value)
    assert storage.client.objects == before


@pytest.mark.parametrize("probe", ["completed.json", "receipt.json"])
def test_fresh_execution_probe_failure_preserves_infrastructure_error(probe):
    config = configs()[-2]
    spec, storage, jobs, kms = clients(config)
    before = dict(storage.client.objects)
    original = storage.client.get_object

    def unavailable(**kwargs):
        if kwargs["Key"].endswith("/" + probe):
            raise StorageError("ServiceUnavailable")
        return original(**kwargs)

    storage.client.get_object = unavailable
    with pytest.raises(StorageError, match="ServiceUnavailable"):
        execute(config, context(), spec, storage=storage, jobs=jobs, kms=kms)
    assert storage.client.objects == before and not jobs.calls


def test_plugin_is_verified_and_versioned_in_publish_plan(tmp_path):
    from release_code import artifact_files, build
    manifest = build(deployment(), tmp_path, "b" * 40)
    _, files, _ = artifact_files(tmp_path)
    key = "starhub/dags/_code/" + manifest["namespace"] + "/plugins.zip"
    assert key in files
    with zipfile.ZipFile(io.BytesIO(files[key])) as archive:
        assert archive.namelist() == ["starhub_monthly_timetable.py"]
    with zipfile.ZipFile(tmp_path / "plugins.zip", "w") as archive:
        archive.writestr("starhub_monthly_timetable.py", b"tampered")
    with pytest.raises(ValueError, match="plugin artifact mismatch"):
        artifact_files(tmp_path)
