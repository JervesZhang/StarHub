"""Third delivery review: deterministic defect assertions, no vendor writes.

Historical pre-fix reproduction, archived on 2026-12-29. Current acceptance is
templates/airflow/tests/test_round3_fixes.py; preserve the original evidence JSON.
PASS means the defect is reproduced, not that delivery is accepted.
Only in-memory S3/Jobs/KMS fixtures are used; all network connections are blocked.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
from pathlib import Path
import socket
import sys
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "templates/airflow"), str(ROOT / "templates/airflow/tests")]

from fixtures import configs
from test_runtime import clients, context
from starhub_runtime.contracts import digest
from starhub_runtime.execution import execute


def missing_completion_markers(*, remove_partition_index):
    config = configs()[-2]
    spec, storage, jobs, kms = clients(config)
    jobs.commit_id_for_run = lambda run_id: str(run_id)

    def run(ctx):
        return execute(config, ctx, spec, storage=storage, jobs=jobs, kms=kms)

    assert run(context())["commit_id"] == "100"
    newer = {key: value + timedelta(hours=1) for key, value in context().items()}
    assert run(newer)["commit_id"] == "101"
    target = ".".join((spec["catalog"], spec["schema"], config["target"]["ods_table"]))
    publication = "publications/" + digest(target) + "/"
    index, _ = storage.get(publication + "2026122908.json")
    base = index["base"]
    before, _ = storage.get(publication + "latest.json")
    for suffix in ("completed.json", "receipt.json"):
        del storage.client.objects[storage.bucket, storage.root + "runs/" + base + "/" + suffix]
    if remove_partition_index:
        del storage.client.objects[storage.bucket, storage.root + publication + "2026122908.json"]
    result = run(context())
    after, _ = storage.get(publication + "latest.json")
    lease, _ = storage.get("leases/" + digest(target) + ".json")
    assert before["interval"]["partition_key"] == "2026122909"
    assert after["interval"]["partition_key"] == "2026122908" and after["base"] == base
    assert result["historical"] is False and result["current"] is True
    assert result["run_id"] == 100 and result["commit_id"] == "100"
    assert lease["owner"] == base and len(jobs.tokens) == 2
    return {"finding": 1, "status": "DEFECT_REPRODUCED", "base": base,
            "partition_index_preserved": not remove_partition_index,
            "removed_markers": ["completed.json", "receipt.json"],
            "latest_before": before["interval"]["partition_key"],
            "latest_after": after["interval"]["partition_key"],
            "retry": result, "target_owner_after": lease["owner"],
            "remote_submissions": len(jobs.tokens)}


def malformed_completion_json(suffix):
    config = configs()[-2]
    spec, storage, jobs, kms = clients(config)
    execute(config, context(), spec, storage=storage, jobs=jobs, kms=kms)
    key = next(key for bucket, key in storage.client.objects if key.endswith("/" + suffix))
    storage.client.objects[storage.bucket, key] = b"{broken"
    before = dict(storage.client.objects)
    try:
        execute(config, context(), spec, storage=storage, jobs=jobs, kms=kms)
    except Exception as error:
        assert isinstance(error, json.JSONDecodeError), (type(error).__name__, str(error))
        assert "HistoricalExecutionUnconfirmed" not in str(error)
        assert "recovery required" not in str(error) and "latest unchanged" not in str(error)
        assert storage.client.objects == before
        return {"finding": 2, "status": "DEFECT_REPRODUCED", "damaged_key": key,
                "exception": type(error).__name__, "message": str(error), "zero_writes": True}
    raise AssertionError("malformed historical evidence unexpectedly succeeded")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    logging.disable(logging.CRITICAL)
    attempts = []

    def denied(*args, **kwargs):
        attempts.append(True)
        raise RuntimeError("review network forbidden")

    with patch.object(socket.socket, "connect", denied), patch.object(socket.socket, "connect_ex", denied), patch("socket.create_connection", denied):
        cases = [missing_completion_markers(remove_partition_index=False),
                 missing_completion_markers(remove_partition_index=True),
                 malformed_completion_json("completed.json"),
                 malformed_completion_json("receipt.json")]
    assert not attempts
    sources = ["templates/airflow/starhub_runtime/execution.py", "templates/airflow/tests/fakes.py",
               "templates/airflow/tests/test_runtime.py", "templates/airflow/tests/test_round2_fixes.py"]
    result = {"round": 3, "recorded_at_utc": datetime.now(timezone.utc).isoformat(),
              "scope": "LOCAL_DETERMINISTIC_DEFECT_REPRODUCTION_NOT_DEPLOYED",
              "delivery_status": "BLOCKED", "confirmed_findings": 2,
              "severity_counts": {"P1": 1, "P2": 1},
              "assertion_meaning": "Passing assertions mean the defects were reproduced",
              "network_attempts": len(attempts), "cases": cases,
              "source_sha256": {name: hashlib.sha256((ROOT / name).read_bytes()).hexdigest() for name in sources}}
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
