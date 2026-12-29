"""Explicit recovery operations. No expired lock takeover or unverified success override."""
from .contracts import RuntimeFailure, digest
from .execution import assert_owner, verify_job


def inspect(storage, jobs, base):
    request, _ = storage.get("runs/" + base + "/request.json")
    submission, _ = storage.get("runs/" + base + "/submission.json")
    intent, _ = storage.get("runs/" + base + "/submit-intent.json")
    run = jobs.call("GET", "runs/get", run_id=submission["run_id"], include_history=True) if submission else None
    return {"base": base, "request_present": request is not None, "submission_present": submission is not None,
            "intent_present": intent is not None, "run_id": submission["run_id"] if submission else None,
            "state": run.get("state") if run else None, "repair_ids": [r["id"] for r in run.get("repair_history", [])] if run else []}


def release_unsubmitted(storage, *, lease_key, owner):
    lease, etag = assert_owner(storage, lease_key, owner)
    recovering_etag = storage.put(lease_key, {**lease, "status": "recovering_unsubmitted"}, etag=etag)
    for suffix in ("submit-intent.json", "submission.json"):
        value, _ = storage.get("runs/" + owner + "/" + suffix)
        if value is not None:
            storage.put(lease_key, lease, etag=recovering_etag)
            raise RuntimeFailure("remote submission may exist; unsubmitted release forbidden")
    storage.put(lease_key, {**lease, "status": "aborted_unsubmitted"}, etag=recovering_etag)
    return {"owner": owner, "status": "aborted_unsubmitted"}


def repair(storage, jobs, spec, *, base, expected_repair_id):
    request, _ = storage.get("runs/" + base + "/request.json")
    submission, _ = storage.get("runs/" + base + "/submission.json")
    if not request or not submission or submission.get("binding_sha256") != digest(request) or request["deployment_sha256"] != digest(spec):
        raise RuntimeFailure("repair requires the original durable request/deployment/submission")
    lease_key = request["lease_key"][len(storage.root):]
    assert_owner(storage, lease_key, base)
    verify_job(jobs, request["job"])
    run = jobs.call("GET", "runs/get", run_id=submission["run_id"], include_history=True)
    if run.get("job_id") != request["job"]["job_id"] or run.get("run_id") != submission["run_id"]:
        raise RuntimeFailure("repair run identity differs")
    if run.get("state", {}).get("life_cycle_state") != "TERMINATED" or run.get("state", {}).get("result_state") == "SUCCESS":
        raise RuntimeFailure("repair requires an observed terminal failed run")
    history = run.get("repair_history", [])
    latest = history[-1]["id"] if history else 0
    if latest != expected_repair_id:
        raise RuntimeFailure("repair history changed; inspect before requesting another repair")
    storage.immutable(f"runs/{base}/repair-intents/{latest}.json", {"run_id": submission["run_id"], "expected_repair_id": latest})
    result = jobs.call("POST", "runs/repair", run_id=submission["run_id"], rerun_all_failed_tasks=True,
                       **({"latest_repair_id": latest} if latest else {}))
    return {"run_id": submission["run_id"], "repair_id": result.get("repair_id"), "scope": "REPAIR_SUBMITTED_NOT_PUBLISHED"}
