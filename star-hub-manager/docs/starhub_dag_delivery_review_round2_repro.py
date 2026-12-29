"""Historical second-review defect reproductions, no vendor writes.

PASS means the asserted defect was reproduced, not that delivery is accepted.
The defects are now fixed; these assertions intentionally describe old behavior.
Use tests/test_round2_fixes.py and templates/airflow/tests/test_round2_fixes.py
for current regressions; see starhub_dag_round2_fixes.md for final evidence.
Run from the repository root with the Manager Python environment and the local
Airflow 3.1.8 dependency directory; all connections are blocked during review.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
import socket
import sys
from unittest.mock import patch
import warnings

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "templates/airflow"), str(ROOT / "templates/airflow/tests"),
               str(ROOT / "star-hub-manager"), str(ROOT / "star-hub-manager/tests")]

from fixtures import configs, deployment
from test_runtime import clients, context
from starhub_runtime.contracts import canonical, digest, interval_for, validate_runtime_config
from starhub_runtime.execution import execute


def overlapping_old_retry():
    config = configs()[-2]
    spec, storage, jobs, kms = clients(config)
    jobs.commit_id_for_run = lambda run_id: str(run_id)
    original_get = storage.client.get_object
    injected = False
    completed = []

    def run(ctx):
        return execute(config, ctx, spec, storage=storage, jobs=jobs, kms=kms)

    def interleaved_get(**kwargs):
        nonlocal injected
        # A stops after capturing its running lease and writing its hour index.
        # B is a concurrent retry of A: it completes the same run. Then C completes
        # the next hour. A resumes, reads C's latest ETag, and overwrites latest.
        if not injected and kwargs["Key"].endswith("/latest.json"):
            injected = True
            completed.append(run(context()))
            completed.append(run({key: value + timedelta(hours=1) for key, value in context().items()}))
        return original_get(**kwargs)

    storage.client.get_object = interleaved_get
    try:
        run(context())
    except Exception as error:
        outer = {"code": type(error).__name__, "message": str(error)}
    else:
        raise AssertionError("expected stale lease CAS failure")
    target = ".".join((spec["catalog"], spec["schema"], config["target"]["ods_table"]))
    latest, _ = storage.get("publications/" + digest(target) + "/latest.json")
    lease, _ = storage.get("leases/" + digest(target) + ".json")
    envelope, _ = storage.get(latest["receipt_key"])
    assert completed[-1]["commit_id"] == "101"
    assert latest["interval"]["partition_key"] == "2026122908"
    assert latest["base"] != lease["owner"] and lease["status"] == "completed"
    assert envelope["receipt"]["publication"]["commit_id"] == "100"
    assert outer["message"] == "PreconditionFailed"
    return {"outer_error": outer, "newer_successful_commit": completed[-1]["commit_id"],
            "latest_partition": latest["interval"]["partition_key"],
            "latest_receipt_commit": envelope["receipt"]["publication"]["commit_id"],
            "latest_matches_completed_lease": latest["base"] == lease["owner"],
            "remote_submissions": len(jobs.tokens)}


def running_dag_wrong_cron():
    import pytest
    from sqlalchemy import BigInteger, create_engine
    from sqlalchemy.dialects.mysql import TINYINT
    from sqlalchemy.ext.compiler import compiles
    from sqlalchemy.orm import sessionmaker
    from app.models import HubJob, HubDag, HubJobDag, HubReleaseTask, HubDagPublishLog, HubJobSchemaLatest
    from app.services import dag_release, dag_release_tasks as queue
    from app.tz import now_utc_naive
    from test_dag_release import seed, mock_airflow

    @compiles(TINYINT, "sqlite")
    def tinyint_sqlite(*args, **kwargs):
        return "INTEGER"

    @compiles(BigInteger, "sqlite")
    def bigint_sqlite(*args, **kwargs):
        return "INTEGER"

    engine = create_engine("sqlite://")
    try:
        for model in (HubJob, HubDag, HubJobDag, HubReleaseTask, HubDagPublishLog, HubJobSchemaLatest):
            model.__table__.create(engine)
        with sessionmaker(bind=engine, autoflush=False)() as db, pytest.MonkeyPatch.context() as monkeypatch:
            monkeypatch.setattr("app.services.audit.write_event", lambda *args, **kwargs: None)
            job, dag = seed(db, version=1)
            dag.actual_paused = dag.desired_paused = 0
            dag.airflow_seen = 1
            dag.last_parsed_at = now_utc_naive()
            job.actual_enabled, job.release_status = 1, "active"
            writes, pauses = mock_airflow(monkeypatch, db)
            observed = {"is_active": True, "is_paused": False, "timetable_summary": "55 * * * *"}
            monkeypatch.setattr(dag_release.airflow_client, "get_dag", lambda *args, **kwargs:
                                {**observed, "tags": [f"starhub_publish_version:{dag.config_version}"]})
            task, _ = queue.enqueue_task(db, task_type="update_schedule", job_id=job.job_id)
            try:
                dag_release.process_task(db, task.id)
            except dag_release.DagScheduleMismatch as error:
                message = str(error)
            else:
                raise AssertionError("expected cron mismatch")
            assert not pauses and observed["is_paused"] is False
            assert writes[0]["enabled"] is True and job.actual_enabled == 1
            assert task.status == "retry_wait" and job.release_status == "sync_failed"
            return {"error": "DagScheduleMismatch", "message": message,
                    "task_status": task.status, "job_status": job.release_status,
                    "job_actual_enabled": job.actual_enabled, "airflow_paused": observed["is_paused"],
                    "pause_calls": pauses, "uploaded_enabled": writes[0]["enabled"]}
    finally:
        engine.dispose()


def historical_missing_evidence():
    results = []
    for missing in ("completion_receipt_key", "artifact"):
        config = configs()[-2]
        spec, storage, jobs, kms = clients(config)
        execute(config, context(), spec, storage=storage, jobs=jobs, kms=kms)
        if missing == "completion_receipt_key":
            key = next(key for bucket, key in storage.client.objects if key.endswith("/completed.json"))
            evidence = json.loads(storage.client.objects[storage.bucket, key])
            del evidence["receipt_key"]
            storage.client.objects[storage.bucket, key] = canonical(evidence)
        else:
            key = next(key for bucket, key in storage.client.objects if key.endswith("/publication.json"))
            del storage.client.objects[storage.bucket, key]
        before = dict(storage.client.objects)
        try:
            execute(config, context(), spec, storage=storage, jobs=jobs, kms=kms)
        except Exception as error:
            code, message = type(error).__name__, str(error)
        else:
            raise AssertionError("expected missing evidence to fail")
        assert before == storage.client.objects
        assert "HistoricalExecutionUnconfirmed" not in message
        assert code == ("KeyError" if missing == "completion_receipt_key" else "StorageError")
        results.append({"missing": missing, "error": code, "message": message, "zero_writes": True})
    return results


def cron_sync_normalization():
    import pytest
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker
    from app.models import HubJob, HubDag, HubJobDag, HubReleaseTask, HubDagPublishLog, HubJobSchemaLatest
    from app.services import dag_release, dag_release_tasks as queue, dag_status_sync
    from test_dag_release import seed, mock_airflow

    # running_dag_wrong_cron() has registered the same SQLite type compilers
    # as the Manager test suite, before this independent in-memory fixture.
    engine = create_engine("sqlite://")
    try:
        for model in (HubJob, HubDag, HubJobDag, HubReleaseTask, HubDagPublishLog, HubJobSchemaLatest):
            model.__table__.create(engine)
        with sessionmaker(bind=engine, autoflush=False)() as db, pytest.MonkeyPatch.context() as monkeypatch:
            monkeypatch.setattr("app.services.audit.write_event", lambda *args, **kwargs: None)
            job, dag = seed(db)
            mock_airflow(monkeypatch, db)
            monkeypatch.setattr(dag_release.airflow_client, "get_dag", lambda *args, **kwargs:
                                {"is_active": True, "is_paused": False, "timetable_summary": "5  * * * *",
                                 "tags": [f"starhub_publish_version:{dag.config_version}"]})
            task, _ = queue.enqueue_task(db, task_type="publish_job", job_id=job.job_id)
            result = dag_release.process_task(db, task.id)
            before = job.release_status
            dag_status_sync.sync_job(db, job)
            assert result["status"] == "succeeded" and before == "active"
            assert job.release_status == "sync_failed" and dag.last_error_code == "ScheduleDrift"
            return {"task_status": result["status"], "before_sync": before,
                    "after_sync": job.release_status, "error_code": dag.last_error_code,
                    "observed_cron": dag.actual_schedule_json["cron"], "expected_cron": "5 * * * *"}
    finally:
        engine.dispose()


def monthly_short_months(dependency_dir):
    if dependency_dir:
        sys.path[:0] = [str(dependency_dir / "provider-deps"), str(dependency_dir)]
    home = ROOT / ".cdc-review-tests/review-round2-airflow-home"
    os.environ.update(AIRFLOW_HOME=str(home), AIRFLOW__CORE__LOAD_EXAMPLES="False",
                      AIRFLOW__CORE__UNIT_TEST_MODE="True")
    warnings.filterwarnings("ignore", message="Airflow currently can be run.*", category=RuntimeWarning)
    import airflow
    import pendulum
    from airflow.timetables.base import TimeRestriction
    from airflow.timetables.interval import CronDataIntervalTimetable

    assert airflow.__version__ == "3.1.8"
    config = configs()[-2]
    config["schedule"].update(frequency="monthly", cron="0 1 31 * *", run_at="31 01:00")
    config["source"]["extract"].update(load_mode="incr", incremental_column="updated_at")
    validate_runtime_config(config, deployment())
    timetable = CronDataIntervalTimetable(config["schedule"]["cron"], timezone=config["schedule"]["timezone"])
    restriction = TimeRestriction(earliest=pendulum.datetime(2026, 1, 1, tz="Asia/Singapore"),
                                  latest=None, catchup=True)
    last, cases = None, []
    for _ in range(3):
        info = timetable.next_dagrun_info(last_automated_data_interval=last, restriction=restriction)
        last = info.data_interval
        cases.append({"airflow_start": str(last.start), "airflow_end": str(last.end),
                      "business_interval": interval_for(config, {"data_interval_start": last.start,
                                                                 "data_interval_end": last.end})})
    assert [case["business_interval"]["partition_key"] for case in cases] == ["202601", "202603", "202605"]
    return {"airflow_version": airflow.__version__, "accepted_cron": config["schedule"]["cron"],
            "cases": cases, "missing_months": ["202602", "202604", "202606"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--airflow-dependency-dir", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    logging.disable(logging.CRITICAL)
    attempts = []

    def denied(*args, **kwargs):
        attempts.append(True)
        raise RuntimeError("review network blocked")

    with patch.object(socket.socket, "connect", denied), patch.object(socket.socket, "connect_ex", denied), \
         patch("socket.create_connection", denied):
        results = {"overlapping_retry": overlapping_old_retry(),
                   "running_wrong_cron": running_dag_wrong_cron(),
                   "historical_missing_evidence": historical_missing_evidence(),
                   "cron_sync_normalization": cron_sync_normalization(),
                   "monthly_short_months": monthly_short_months(
                       args.airflow_dependency_dir.resolve() if args.airflow_dependency_dir else None)}
    assert not attempts
    sources = ("templates/airflow/starhub_runtime/execution.py", "templates/airflow/starhub_runtime/contracts.py",
               "star-hub-manager/app/services/dag_release.py", "star-hub-manager/app/services/dag_config_renderer.py",
               "star-hub-manager/app/services/dag_status_sync.py", ".github/workflows/starhub-code-release.yml",
               "star-hub-front/src/utils/release.ts", "star-hub-front/src/components/JobReleaseStatus.vue")
    evidence = {"recorded_at_utc": datetime.now(timezone.utc).isoformat(),
                "scope": "LOCAL_SECOND_REVIEW_NO_VENDOR_WRITES", "delivery_status": "BLOCKED",
                "assertion_meaning": "PASS means an observed defect was reproduced",
                "confirmed_findings": 5, "network_attempts": len(attempts), "reproductions": results,
                "source_sha256": {path: hashlib.sha256((ROOT / path).read_bytes()).hexdigest() for path in sources}}
    raw = json.dumps(evidence, ensure_ascii=False, indent=2)
    if args.output:
        args.output.write_text(raw + "\n", encoding="utf-8")
    print(raw)


if __name__ == "__main__":
    main()
