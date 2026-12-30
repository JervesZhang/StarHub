import json

import pytest

from fixtures import configs, deployment
from test_runtime import clients, run
from starhub_runtime.contracts import RuntimeFailure
from starhub_runtime.execution import acquire
from starhub_runtime.recovery import release_unsubmitted, repair


def test_unsubmitted_input_failure_can_be_released_but_ambiguous_submission_cannot():
    values = clients(configs()[-1])
    storage = values[1]
    key, _ = acquire(storage, "starhub.ods.table", "a" * 64)
    assert release_unsubmitted(storage, lease_key=key, owner="a" * 64)["status"] == "aborted_unsubmitted"
    acquire(storage, "starhub.ods.table", "b" * 64)
    c = configs()[-1]
    values = clients(c)
    values[2].ambiguous = True
    with pytest.raises(TimeoutError):
        run(c, values)
    lease_key = next(k[len(values[1].root):] for (_, k) in values[1].client.objects if "/leases/" in k)
    owner = json.loads(values[1].client.objects[values[1].bucket, values[1].root + lease_key])["owner"]
    with pytest.raises(RuntimeFailure, match="submission may exist"):
        release_unsubmitted(values[1], lease_key=lease_key, owner=owner)


def test_repair_reuses_original_run_and_requires_observed_history():
    c = configs()[-1]
    values = clients(c)
    values[2].failure = "FAILED"
    with pytest.raises(RuntimeFailure):
        run(c, values)
    storage, jobs = values[1:3]
    base = next(k.split("/runs/", 1)[1].split("/", 1)[0] for (_, k) in storage.client.objects if k.endswith("submission.json"))
    original = jobs.call
    calls = []
    def api(method, path, **kwargs):
        if path == "runs/repair":
            calls.append(kwargs)
            return {"repair_id": 7}
        result = original(method, path, **kwargs)
        if path == "runs/get":
            assert kwargs.get("include_history") is True
            result["repair_history"] = [{"id": 5}]
        return result
    jobs.call = api
    with pytest.raises(RuntimeFailure, match="history changed"):
        repair(storage, jobs, deployment(), base=base, expected_repair_id=0)
    assert not calls
    result = repair(storage, jobs, deployment(), base=base, expected_repair_id=5)
    assert result["scope"] == "REPAIR_SUBMITTED_NOT_PUBLISHED"
    assert calls[0]["run_id"] == result["run_id"] and calls[0]["latest_repair_id"] == 5


def test_recovery_intent_race_restores_ownership_without_releasing_target():
    c = configs()[-1]
    storage = clients(c)[1]
    owner = "a" * 64
    key, _ = acquire(storage, "starhub.ods.table", owner)
    original = storage.get
    def raced(path):
        if path == "runs/" + owner + "/submit-intent.json":
            storage.immutable(path, {"binding_sha256": "in-flight"})
        return original(path)
    storage.get = raced
    with pytest.raises(RuntimeFailure, match="submission may exist"):
        release_unsubmitted(storage, lease_key=key, owner=owner)
    assert original(key)[0]["status"] == "running"
