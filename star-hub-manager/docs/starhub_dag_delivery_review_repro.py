"""Historical pre-fix delivery review reproductions; retained for audit.

These assertions describe the old defects and intentionally fail after repair.
Use templates/airflow/tests/test_delivery_fixes.py for current regressions.
No vendor services or business writes.

Run from the repository root with the Manager Python environment. The optional
Airflow dependency directory contains the already installed local test baseline.
Assertions describe observed defects, so PASS means the defect was reproduced.
"""
from __future__ import annotations

import argparse
import base64
from contextlib import nullcontext
from datetime import timedelta
import hashlib
import importlib.util
import json
import logging
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "templates/airflow"), str(ROOT / "templates/airflow/tests"),
               str(ROOT / "star-hub-manager")]

from fixtures import configs, deployment
from fakes import FakeJobs, FakeKMS
from test_runtime import clients, context
from release_code import artifact_files, build
from starhub_runtime.contracts import canonical, digest
from starhub_runtime.execution import execute
from starhub_runtime.recovery import release_unsubmitted
from starhub_runtime.remote import RemoteRunner


def rollback_missing_ignore():
    # Model the official upload-artifact v4 default: exclude hidden files.
    with tempfile.TemporaryDirectory(prefix="starhub-review-", dir=ROOT) as scratch:
        bundle = Path(scratch)
        build(deployment(), bundle, "b" * 40)
        artifact_files(bundle)
        (bundle / ".airflowignore").unlink()
        try:
            artifact_files(bundle)
        except FileNotFoundError as error:
            assert Path(error.filename).name == ".airflowignore"
            return {"missing": ".airflowignore", "error": type(error).__name__}
    raise AssertionError("expected incomplete rollback artifact to fail")


class HistoricalJobs(FakeJobs):
    """Keep distinct run/task outputs and Delta commit versions across intervals."""
    def __init__(self, *args):
        super().__init__(*args)
        self.by_run = {}

    def call(self, method, path, **kwargs):
        if path == "runs/get":
            self.parameters = self.by_run[kwargs["run_id"]]
            result = super().call(method, path, **kwargs)
            result["tasks"][0]["run_id"] = 10000 + kwargs["run_id"]
            return result
        if path == "runs/get-output":
            self.calls.append((method, path, kwargs))
            run_id = kwargs["run_id"] - 10000
            parameters = self.by_run[run_id]
            uri = parameters["job_parameters"]["starhub_request_uri"]
            key = uri.split(self.storage.bucket + "/", 1)[1]
            request = json.loads(self.storage.client.objects[self.storage.bucket, key])
            publication = {"committed": True, "commit_id": str(run_id), "kind": "delta"}
            quality = {"schema_verified": True, "checks_passed": True, "row_count": 0}
            artifact = {"binding_sha256": digest(request), "publication": publication, "quality": quality}
            artifact_key = "runs/" + request["base"] + "/publication.json"
            self.storage.immutable(artifact_key, artifact)
            receipt = {"binding_sha256": digest(request), "config_sha256": digest(request["config"]),
                       "run_id": run_id, "task_run_id": kwargs["run_id"],
                       "task_key": request["job"]["task_key"], "git_commit": request["job"]["git_commit"],
                       "target": request["target"], "interval": request["interval"],
                       "publication": publication, "quality": quality,
                       "artifacts": [{"uri": f"s3://{self.storage.bucket}/{self.storage.root}{artifact_key}",
                                      "sha256": hashlib.sha256(canonical(artifact)).hexdigest()}]}
            signature = FakeKMS().sign(Message=hashlib.sha256(canonical(receipt)).digest())["Signature"]
            return {"notebook_output": {"result": json.dumps({"receipt": receipt,
                    "signature": base64.b64encode(signature).decode()})}}
        result = super().call(method, path, **kwargs)
        if path == "run-now":
            self.by_run[result["run_id"]] = kwargs.copy()
        return result


def old_retry_rewinds_latest():
    config = configs()[-2]
    spec, storage, _, kms = clients(config)
    jobs = HistoricalJobs(storage, spec)
    first = context()
    second = {key: value + timedelta(hours=1) for key, value in first.items()}
    def run(ctx):
        return execute(config, ctx, spec, storage=storage, jobs=jobs, kms=kms, sleep=lambda _: None)
    run(first)
    run(second)
    target = ".".join((spec["catalog"], spec["schema"], config["target"]["ods_table"]))
    latest_key = "publications/" + digest(target) + "/latest.json"
    before, _ = storage.get(latest_key)
    run(first)
    after, _ = storage.get(latest_key)
    assert before["interval"]["partition_key"] == "2026122909"
    assert after["interval"]["partition_key"] == "2026122908"
    assert len([call for call in jobs.calls if call[1] == "run-now"]) == 2
    spark = SimpleNamespace(sql=lambda _: SimpleNamespace(first=lambda: {"version": 101}))
    runner = RemoteRunner(spec=spec, storage=storage, jobs=jobs, kms=kms, spark=spark,
                          secret=None, metadata_connection=None)
    runner.request = {"base": "read-only-history-review"}
    try:
        runner.source_history(target, {"baseline_hour": "2026122908"}, "2026122909")
    except Exception as error:
        assert str(error) == "source Delta contains unverified commits"
        return {"before": before["interval"]["partition_key"],
                "after": after["interval"]["partition_key"], "new_submissions_on_retry": 0,
                "actual_delta_version": 101, "latest_receipt_commit": 100,
                "downstream_error": str(error)}
    raise AssertionError("expected latest proof to disagree with physical Delta")


def daily_mode_blocks_day_end(mode):
    config = configs()[2]
    config["target"]["warehouse_mode"] = mode
    spec, storage, _, kms = clients(config)
    failures = []
    class WarehouseJobs(FakeJobs):
        def call(self, method, path, **kwargs):
            if path == "runs/get":
                uri = self.parameters["job_parameters"]["starhub_request_uri"]
                key = uri.split(storage.bucket + "/", 1)[1]
                request = json.loads(storage.client.objects[storage.bucket, key])
                runner = RemoteRunner(spec=spec, storage=storage, jobs=self, kms=kms, spark=None,
                                      secret=None, metadata_connection=None)
                runner.request = request
                # Isolate schedule behavior; metadata and source proofs are valid.
                runner.metadata = lambda _: nullcontext((None, spec["cdc_sources"]["source"]))
                runner.source_history = lambda *args: (1, "verified-proof")
                snapshot = SimpleNamespace(version=1, history=[], source={"evolved_version": 1,
                                           "primary_keys": ["id"], "table_comment": ""})
                columns = [{"column_name": "id", "target_type": "BIGINT", "column_comment": ""}]
                with patch("starhub_runtime.remote.source_lock", lambda *args: nullcontext()), \
                     patch("starhub_runtime.remote.capture", lambda *args: snapshot), \
                     patch("starhub_runtime.remote.desired_columns", lambda *args: columns), \
                     patch("starhub_runtime.remote.DeltaTarget.verify", lambda *args: columns):
                    try:
                        runner.cdc_ods(config)
                    except ValueError as error:
                        failures.append(str(error))
                        self.failure = "FAILED"
            return super().call(method, path, **kwargs)
    jobs = WarehouseJobs(storage, spec)
    errors = []
    for hours in (0, 15):  # fixture local hour 08, followed by day-end hour 23
        ctx = {key: value + timedelta(hours=hours) for key, value in context().items()}
        try:
            execute(config, ctx, spec, storage=storage, jobs=jobs, kms=kms, sleep=lambda _: None)
        except Exception as error:
            errors.append(str(error))
    assert failures == ["daily warehouse mode requires the complete day-end hour"]
    assert errors == ["remote execution failed; ownership retained for recovery",
                      "target owned by unfinished execution; recovery required"]
    key = next(key for _, key in storage.client.objects if "/leases/" in key)
    lease = json.loads(storage.client.objects[storage.bucket, key])
    assert lease["status"] == "running"
    try:
        release_unsubmitted(storage, lease_key=key[len(storage.root):], owner=lease["owner"])
    except Exception as error:
        assert str(error) == "remote submission may exist; unsubmitted release forbidden"
        return {"mode": mode, "remote_error": failures[0], "airflow_errors": errors,
                "retained_lease": lease["status"], "release_error": str(error)}
    raise AssertionError("expected submitted execution to prohibit release")


def manager_accepts_wrong_cron():
    # Load existing SQLite compiler adaptations, without running pytest fixtures.
    loader = importlib.util.spec_from_file_location("_review_manager_compilers",
                    ROOT / "star-hub-manager/tests/conftest.py")
    loader.loader.exec_module(importlib.util.module_from_spec(loader))
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker
    from app.models import HubDag, HubDagPublishLog, HubJob, HubJobDag, HubJobSchemaLatest, HubReleaseTask
    from app.services import dag_release, dag_release_tasks as queue
    from app.tz import now_utc_naive
    engine = create_engine("sqlite:///:memory:")
    for model in (HubJob, HubDag, HubJobDag, HubReleaseTask, HubDagPublishLog, HubJobSchemaLatest):
        model.__table__.create(engine)
    try:
        with sessionmaker(bind=engine, autoflush=False)() as db:
            now = now_utc_naive()
            schedule = {"frequency": "hourly", "run_at": "05"}
            job = HubJob(job_id="review-job", job_name="review_job", ingest_type="jdbc", lifecycle="enabled",
                         enabled=1, source_ref="source", schema_name="sales", table_name="orders",
                         schedule_json=schedule, landing_json={"path": "landing/", "bucket": "bucket"},
                         created_at=now, updated_at=now)
            dag = HubDag(dag_id="review_dag", job_id=job.job_id, ingest_type="jdbc", run_kind="ods_load",
                         template_name="jdbc_ods_load", template_version="v1", config_version=0,
                         ods_table="review_dag", desired_schedule_json=schedule, created_at=now, updated_at=now)
            db.add_all([job, dag, HubJobDag(job_id=job.job_id, dag_id=dag.dag_id, required_for_enable=1,
                            created_at=now, updated_at=now),
                        HubJobSchemaLatest(job_id=job.job_id, version=3,
                            columns_json=[{"name": "id", "type": "BIGINT"}], registered_at=now)])
            db.commit()
            pauses = []
            def get(dag_id, **kwargs):
                return {"is_active": True, "is_paused": True, "timetable_summary": "55 * * * *",
                        "tags": [{"name": f"starhub_publish_version:{dag.config_version}"}]}
            def upload(**kwargs):
                return {"bucket": "bucket", "version_key": f"versions/{kwargs['publish_version']}",
                        "current_key": "current/review_dag.json", "current_etag": "etag", "sha256": "digest", "size": 123}
            with patch.object(dag_release.airflow_client, "configured", lambda: True), \
                 patch.object(dag_release.airflow_client, "get_dag", get), \
                 patch.object(dag_release.airflow_client, "set_paused", lambda name, paused:
                              pauses.append((name, paused)) or {"is_paused": paused}), \
                 patch.object(dag_release, "upload_config", upload):
                task, _ = queue.enqueue_task(db, task_type="publish_job", job_id=job.job_id)
                out = dag_release.process_task(db, task.id)
            assert out["status"] == "succeeded" and job.actual_enabled == 1
            assert dag.actual_schedule_json["cron"] == "55 * * * *" and pauses == [(dag.dag_id, False)]
            return {"expected_cron": "5 * * * *", "observed_cron": dag.actual_schedule_json["cron"],
                    "task_status": out["status"], "job_status": job.release_status,
                    "actual_enabled": job.actual_enabled, "resume_requested": True}
    finally:
        engine.dispose()


def frontend_error_contract():
    from app.models import HubJob
    from app.services.jobs import job_out
    from app.tz import now_utc_naive
    now = now_utc_naive()
    job = HubJob(job_id="source.sales", job_name="source.sales", ingest_type="cdc", source_ref="source",
                 schema_name="sales", lifecycle="enabled", enabled=1, release_status="sync_failed",
                 release_error_code="S3Error", release_error_message="publication failed",
                 created_at=now, updated_at=now)
    payload = job_out(job)
    assert payload["last_release_error"] == {"code": "S3Error", "message": "publication failed"}
    assert "release_error_code" not in payload and "release_error_message" not in payload
    component = (ROOT / "star-hub-front/src/components/JobReleaseStatus.vue").read_text(encoding="utf-8")
    assert "job.release_error_code" in component and "job.release_error_message" in component
    return {"api_error": payload["last_release_error"], "component_fields_present_in_api": False}


def cron_window_offset(dependency_dir):
    from starhub_runtime.contracts import interval_for
    from starhub_runtime.sql import jdbc_query
    if dependency_dir:
        sys.path[:0] = [str(dependency_dir / "provider-deps"), str(dependency_dir)]
    with tempfile.TemporaryDirectory(prefix="starhub-timetable-review-", dir=ROOT) as scratch:
        os.environ.update(AIRFLOW_HOME=str(Path(scratch) / "home"), AIRFLOW__CORE__LOAD_EXAMPLES="False",
                          AIRFLOW__CORE__UNIT_TEST_MODE="True")
        import airflow
        import pendulum
        from airflow.timetables.base import TimeRestriction
        from airflow.timetables.interval import CronDataIntervalTimetable
        assert airflow.__version__ == "3.1.8"
        config = configs()[-2]
        config["source"]["extract"].update(load_mode="incr", incremental_column="updated_at")
        results = []
        for frequency, cron in (("hourly", "5 * * * *"), ("daily", "0 1 * * *"), ("monthly", "0 1 1 * *")):
            config["schedule"].update(frequency=frequency, cron=cron)
            info = CronDataIntervalTimetable(cron, timezone="Asia/Singapore").next_dagrun_info(
                last_automated_data_interval=None, restriction=TimeRestriction(
                    earliest=pendulum.datetime(2026, 12, 29, tz="Asia/Singapore"), latest=None, catchup=True))
            interval = interval_for(config, {"data_interval_start": info.data_interval.start,
                                            "data_interval_end": info.data_interval.end})
            query = jdbc_query(config, interval, deployment()["jdbc_sources"]["source"])
            assert ("00:05:00" if frequency == "hourly" else "01:00:00") in query
            results.append({"frequency": frequency, "cron": cron, "interval": interval, "query": query})
        return {"airflow_version": airflow.__version__, "windows": results}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--airflow-dependency-dir", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    logging.getLogger("starhub.runtime").setLevel(logging.CRITICAL)
    result = {"scope": "LOCAL_REVIEW_REPRODUCTIONS_NO_VENDOR_WRITES",
              "assertion_meaning": "PASS means an observed defect was reproduced",
              "rollback": rollback_missing_ignore(), "old_retry": old_retry_rewinds_latest(),
              "daily_modes": [daily_mode_blocks_day_end(mode) for mode in ("di", "df")],
              "manager_cron": manager_accepts_wrong_cron(), "frontend_error": frontend_error_contract()}
    if args.airflow_dependency_dir:
        result["cron_windows"] = cron_window_offset(args.airflow_dependency_dir.resolve())
    raw = json.dumps(result, ensure_ascii=False, indent=2)
    if args.output:
        args.output.write_text(raw + "\n", encoding="utf-8")
    print(raw)


if __name__ == "__main__":
    main()
