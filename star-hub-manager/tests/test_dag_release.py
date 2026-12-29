from __future__ import annotations

from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from app.audit_context import audit_scope
from app.exceptions import AirflowError, ConflictError, S3Error
from app.models import HubDag, HubDagPublishLog, HubJob, HubJobDag, HubReleaseTask, HubJobSchemaLatest
from app.services import dag_release, dag_release_tasks as queue, dag_release_worker as worker
from app.tz import now_utc_naive


@pytest.fixture
def factory(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'release.db'}", connect_args={"check_same_thread": False})
    for model in (HubJob, HubDag, HubJobDag, HubReleaseTask, HubDagPublishLog, HubJobSchemaLatest):
        model.__table__.create(engine)
    yield sessionmaker(bind=engine, autoflush=False)
    engine.dispose()


def seed(db, *, enabled=1, kind="jdbc", job_id="job1", dag_id="dag1", version=0):
    now = now_utc_naive()
    job = HubJob(job_id=job_id, job_name=job_id, ingest_type=kind, lifecycle="enabled" if enabled else "disabled",
                 enabled=enabled, source_ref="source", schema_name="sales", table_name="orders",
                 payload_json={"tables": ["orders"]}, schedule_json={"frequency": "hourly", "run_at": "05"},
                 landing_json={"path": "landing/", "bucket": "bucket"},
                 created_at=now, updated_at=now)
    dag = HubDag(dag_id=dag_id, job_id=job_id, ingest_type=kind,
                 run_kind="schema_load" if kind == "cdc" else "ods_load",
                 template_name="cdc_schema_load" if kind == "cdc" else "jdbc_ods_load",
                 template_version="v1", config_version=version, ods_table=dag_id,
                 desired_schedule_json=job.schedule_json, created_at=now, updated_at=now)
    db.add_all([job, dag, HubJobDag(job_id=job_id, dag_id=dag_id, required_for_enable=1,
                                     created_at=now, updated_at=now)])
    if kind in ("jdbc", "api"):
        db.add(HubJobSchemaLatest(job_id=job_id, version=3, columns_json=[{"name": "id", "type": "BIGINT"}], registered_at=now))
    db.commit()
    return job, dag


def test_release_embeds_authoritative_schema_before_external_write(factory, monkeypatch):
    with factory() as db:
        job, dag = seed(db)
        writes, _ = mock_airflow(monkeypatch, db)
        task, _ = queue.enqueue_task(db, task_type="publish_job", job_id=job.job_id)
        assert dag_release.process_task(db, task.id)["status"] == "succeeded"
        assert writes[0]["source"]["schema_version"] == 3
        assert writes[0]["source"]["registered_schema"] == [{"name": "id", "type": "BIGINT"}]
        assert "environment" in writes[0]["extras"] and "datacenter" in writes[0]["extras"]


def test_missing_registered_schema_fails_before_external_write(factory, monkeypatch):
    with factory() as db:
        job, _ = seed(db)
        db.delete(db.scalar(select(HubJobSchemaLatest)))
        db.commit()
        writes, _ = mock_airflow(monkeypatch, db)
        task, _ = queue.enqueue_task(db, task_type="publish_job", job_id=job.job_id)
        with pytest.raises(ValueError, match="registered source schema"):
            dag_release.process_task(db, task.id)
        assert not writes


def mock_airflow(monkeypatch, db):
    monkeypatch.setattr(dag_release.airflow_client, "configured", lambda: True)
    writes, pauses = [], []

    def upload(**kw):
        writes.append(kw["payload"])
        return {"bucket": "bucket", "version_key": f"versions/{kw['publish_version']}",
                "current_key": f"current/{kw['dag'].dag_id}.json", "current_etag": "etag",
                "sha256": "digest", "size": 123}

    def get(dag_id, **kw):
        version = db.scalar(select(HubDag.config_version).where(HubDag.dag_id == dag_id))
        return {"is_active": True, "is_paused": True, "timetable_summary": "5 * * * *",
                "tags": [{"name": f"starhub_publish_version:{version}"}]}

    monkeypatch.setattr(dag_release, "upload_config", upload)
    monkeypatch.setattr(dag_release.airflow_client, "get_dag", get)
    monkeypatch.setattr(dag_release.airflow_client, "set_paused",
                         lambda dag_id, paused: pauses.append((dag_id, paused)) or {"is_paused": paused})
    return writes, pauses


def test_completed_dedupe_can_be_reused_and_conflicts_are_serialized(factory):
    with factory() as db:
        seed(db)
        with audit_scope(trace_id="trace", request_id="request", approval_id=17):
            task, _ = queue.enqueue_task(db, task_type="publish_job", job_id="job1", payload={"v": 1})
        assert task.trace_id == "trace" and task.approval_id == 17
        again, created = queue.enqueue_task(db, task_type="publish_job", job_id="job1", payload={"v": 2})
        assert again.id == task.id and not created
        with pytest.raises(ConflictError):
            queue.enqueue_task(db, task_type="disable_job", job_id="job1")
        task.status = "running"
        db.flush()
        with pytest.raises(ConflictError):
            queue.enqueue_task(db, task_type="publish_job", job_id="job1", payload={"v": 3})
        queue.succeed_task(db, task)
        new, created = queue.enqueue_task(db, task_type="publish_job", job_id="job1")
        assert created and new.id != task.id and task.dedupe_key is None


def test_claim_honors_priority_backoff_and_lease_fencing(factory):
    with factory() as db:
        seed(db)
        task, _ = queue.enqueue_task(db, task_type="publish_job", job_id="job1")
        task.next_run_at = now_utc_naive() + timedelta(hours=1)
        db.commit()
        assert queue.claim_next_task(db, worker_id="old") is None
        task.next_run_at = now_utc_naive() - timedelta(seconds=1)
        db.commit()
        claimed = queue.claim_next_task(db, worker_id="old", lease_seconds=120)
        assert claimed.id == task.id and claimed.attempt_count == 1
        db.commit()
        assert not queue.renew_lease(db, claimed, worker_id="wrong")
        assert queue.renew_lease(db, claimed, worker_id="old")
        db.commit()
        db.info["release_lease_owner"] = "wrong"
        with pytest.raises(queue.LeaseLost):
            queue.succeed_task(db, claimed)
        db.rollback()
        db.info.clear()
        claimed.lease_expires_at = now_utc_naive() - timedelta(seconds=1)
        db.commit()
        assert queue.recover_expired_tasks(db) == 1
        assert claimed.status == "retry_wait" and claimed.error_code == "LeaseExpired"
        assert claimed.next_run_at > now_utc_naive()


def test_worker_commits_failure_and_continues_unrelated_tasks(factory, monkeypatch):
    with factory() as db:
        seed(db)
        task, _ = queue.enqueue_task(db, task_type="publish_job", job_id="job1")
        bad, _ = queue.enqueue_task(db, task_type="unknown", job_id="absent")
        ids = task.id, bad.id
        db.commit()
    monkeypatch.setattr(worker, "session_factory", lambda: factory)
    monkeypatch.setattr(dag_release.airflow_client, "configured", lambda: True)
    monkeypatch.setattr(dag_release.airflow_client, "get_dag", lambda *args, **kwargs: None)
    monkeypatch.setattr(dag_release, "upload_config", Mock(side_effect=S3Error("temporary outage")))
    assert worker.process_pending_tasks_once(limit=20) == 2
    with factory() as db:
        task, bad = [db.get(HubReleaseTask, i) for i in ids]
        assert task.status == "retry_wait" and task.attempt_count == 1
        assert bad.status == "failed" and bad.error_code == "KeyError"
        dag = db.scalar(select(HubDag))
        assert dag.config_version == 1  # Reservation survives failed external upload.
        assert db.scalar(select(HubDagPublishLog)).status == "failed"


def test_worker_restores_persisted_request_and_approval_identity(factory, monkeypatch):
    from app.audit_context import context
    with factory() as db, audit_scope(trace_id="trace", request_id="request", operator_role="governance",
                                     requester="alice", reviewer="admin", parent_request_id="parent", approval_id=9):
        seed(db)
        task, _ = queue.enqueue_task(db, task_type="publish_job", job_id="job1", operator="admin")
        db.commit()
        task_id = task.id
    observed = []
    def process(db, task_id, *, check_lease):
        check_lease()
        observed.append(context())
        queue.succeed_task(db, queue.get_task(db, task_id))
    monkeypatch.setattr(worker, "session_factory", lambda: factory)
    monkeypatch.setattr(dag_release, "process_task", process)
    assert worker.process_pending_tasks_once(limit=1) == 1
    assert observed[0]["requester"] == "alice" and observed[0]["reviewer"] == "admin"
    assert observed[0]["operator_role"] == "governance" and observed[0]["approval_id"] == 9
    assert observed[0]["trace_id"] == "trace" and observed[0]["parent_request_id"] == "parent"
    with factory() as db:
        assert db.get(HubReleaseTask, task_id).status == "succeeded"


def test_disabled_schedule_publish_never_resumes(factory, monkeypatch):
    with factory() as db:
        job, dag = seed(db, enabled=0)
        task, _ = queue.enqueue_task(db, task_type="update_schedule", job_id=job.job_id)
        db.commit()
        writes, pauses = mock_airflow(monkeypatch, db)
        assert dag_release.process_task(db, task.id)["status"] == "succeeded"
        assert writes[0]["enabled"] is False
        assert pauses == [(dag.dag_id, True)]
        assert job.release_status == "disabled" and job.actual_enabled == 0


def test_shared_schema_disable_does_not_pause_other_job(factory, monkeypatch):
    with factory() as db:
        job, dag = seed(db, enabled=0, kind="cdc", dag_id="source.schema")
        now = now_utc_naive()
        other = HubJob(job_id="job2", job_name="job2", ingest_type="cdc", enabled=1,
                       source_ref="source", created_at=now, updated_at=now)
        db.add_all([other, HubJobDag(job_id="job2", dag_id=dag.dag_id,
                                     created_at=now, updated_at=now)])
        task, _ = queue.enqueue_task(db, task_type="disable_job", job_id=job.job_id)
        db.commit()
        _, pauses = mock_airflow(monkeypatch, db)
        monkeypatch.setattr("app.services.catalog.disable_schema", lambda *a, **kw: None)
        dag_release.process_task(db, task.id)
        assert pauses == [] and dag.config_version == 0 and dag.desired_paused == 0
        assert job.release_status == "disabled"


def test_parse_old_version_and_inactive_dag_are_not_acknowledgements(monkeypatch):
    monkeypatch.setattr(dag_release, "get_settings", lambda: SimpleNamespace(
        airflow_dag_parse_timeout_sec=1, airflow_dag_sync_interval_sec=1))
    monkeypatch.setattr(dag_release.time, "sleep", lambda _: None)
    states = iter([
        {"is_active": True, "tags": ["starhub_publish_version:1"]},
        {"is_active": False, "tags": ["starhub_publish_version:2"]},
        {"is_active": True, "tags": ["starhub_publish_version:2"]},
    ])
    monkeypatch.setattr(dag_release.airflow_client, "get_dag", lambda *a, **kw: next(states))
    assert dag_release._wait_until_airflow_sees_dag("dag", 2, lambda: None)["is_active"]


def test_no_dag_resumes_until_every_new_version_is_parsed(factory, monkeypatch):
    with factory() as db:
        job, dag = seed(db)
        now = now_utc_naive()
        second = HubDag(dag_id="dag2", job_id=job.job_id, ingest_type="jdbc", run_kind="ods_load",
                        template_name="jdbc_ods_load", template_version="v1", ods_table="dag2",
                        desired_schedule_json=job.schedule_json, created_at=now, updated_at=now)
        db.add_all([second, HubJobDag(job_id=job.job_id, dag_id=second.dag_id, created_at=now, updated_at=now)])
        task, _ = queue.enqueue_task(db, task_type="publish_job", job_id=job.job_id)
        db.commit()
        _, pauses = mock_airflow(monkeypatch, db)
        def wait(dag_id, version, check, *, expected_cron=None):
            if dag_id == "dag2":
                raise dag_release.DagParseTimeout("still old")
            return {"is_active": True, "is_paused": True, "tags": ["starhub_publish_version:1"]}
        monkeypatch.setattr(dag_release, "_wait_until_airflow_sees_dag", wait)
        with pytest.raises(dag_release.DagParseTimeout):
            dag_release.process_task(db, task.id)
        db.commit()
        assert pauses == []
        assert db.get(HubReleaseTask, task.id).status == "retry_wait"


def test_pause_acknowledgement_must_match_requested_state(factory, monkeypatch):
    with factory() as db:
        job, dag = seed(db)
        task, _ = queue.enqueue_task(db, task_type="publish_job", job_id=job.job_id)
        db.commit()
        mock_airflow(monkeypatch, db)
        monkeypatch.setattr(dag_release.airflow_client, "set_paused", lambda *a: {"is_paused": True})
        with pytest.raises(AirflowError):
            dag_release.process_task(db, task.id)
        assert job.release_status == "sync_failed" and job.actual_enabled == 0


def test_status_sync_reports_version_drift_instead_of_inventing_success(factory, monkeypatch):
    from app.services.dag_status_sync import sync_dag
    with factory() as db:
        job, dag = seed(db, version=3)
        monkeypatch.setattr(dag_release.airflow_client, "get_dag", lambda *a, **kw: {
            "is_active": True, "is_paused": False, "tags": ["starhub_publish_version:2"],
            "schedule_interval": {"__type": "CronExpression", "value": "5 * * * *"}})
        sync_dag(db, dag)
        assert dag.last_error_code == "ConfigVersionMismatch"
        assert dag.actual_schedule_json["publish_version"] == 2
        assert dag.last_parsed_at is None


def test_cdc_table_projection_keeps_authoritative_relations_and_enqueues(factory, monkeypatch):
    # Call the original implementation rather than the minimal CDC tests' autouse stub.
    from importlib import reload
    from app.services import cdc_job_config, dag_registry
    from app.models import CdcDwdTable, CdcTable
    reload(cdc_job_config)
    reload(dag_registry)
    with factory() as db:
        for model in (CdcDwdTable, CdcTable):
            model.__table__.create(db.get_bind())
        job, dag = seed(db, kind="cdc", job_id="source.sales", dag_id="source.schema")
        now = now_utc_naive()
        db.add(CdcTable(instance_name="source", schema_name="sales", table_name="orders",
                        enabled=1, created_at=now, updated_at=now))
        db.add(CdcDwdTable(src_instance="source", src_schema="sales", src_table="orders",
                           table_mode="hi", business_db="biz", pk_columns=["id"], enabled=1,
                           created_at=now, updated_at=now))
        db.commit()
        task_id = cdc_job_config.refresh_cdc_job(db, "source", "sales")
        assert task_id and job.last_release_task_id == task_id
        assert job.payload_json["tables"] == ["orders"]
        assert job.payload_json["ods_tables"][0]["table_mode"] == "hi"
        ids = list(db.scalars(select(HubJobDag.dag_id).where(HubJobDag.job_id == job.job_id)))
        assert set(ids) == {"source.schema", "ods_sales__orders_source_hi", "ods_cdc_sales__orders_source_hi"}
        db.commit()
        with pytest.raises(ConflictError):
            cdc_job_config.lock_cdc_job_for_edit(db, "source", "sales")


def test_shared_schema_allows_equivalent_schedule_defaults_and_rejects_conflict(factory):
    from importlib import reload
    from app.services import dag_registry
    reload(dag_registry)
    with factory() as db:
        first, dag = seed(db, kind="cdc", dag_id="source.schema")
        now = now_utc_naive()
        second = HubJob(job_id="job2", job_name="job2", ingest_type="cdc", enabled=1,
                        source_ref="source", created_at=now, updated_at=now)
        db.add(second)
        db.commit()
        spec = [{"dag_id": dag.dag_id, "run_kind": "schema_load"}]
        dag_registry.register_dags(db, second.job_id, spec, {"frequency": "hourly"}, ingest_type="cdc")
        assert db.scalar(select(HubJobDag).where(HubJobDag.job_id == "job2"))
        with pytest.raises(ConflictError):
            dag_registry.update_schedule(db, "job2", {"frequency": "hourly", "run_at": "25"})


def test_detached_dag_tombstone_uses_retained_payload_not_new_job_selection(factory, monkeypatch):
    from app.services.dag_config_renderer import render_dag_config
    with factory() as db:
        job, dag = seed(db, version=1)
        previous = render_dag_config(job, dag, publish_version=1, enabled=True)
        relation = db.scalar(select(HubJobDag))
        db.delete(relation)
        job.table_name = "different_table"
        task, _ = queue.enqueue_task(db, task_type="reconcile_dag", dag_id=dag.dag_id, payload={"paused": True})
        db.commit()
        writes, pauses = mock_airflow(monkeypatch, db)
        monkeypatch.setattr(dag_release, "retained_config", lambda d: previous)
        assert dag_release.process_task(db, task.id)["status"] == "succeeded"
        assert writes[0]["source"]["table"] == "orders"
        assert writes[0]["enabled"] is False and writes[0]["publish_version"] == 2
        assert previous["enabled"] is True and previous["publish_version"] == 1
        assert all(paused for _, paused in pauses)


@pytest.mark.parametrize("cron", ["55 * * * *", None])
def test_same_version_wrong_or_missing_cron_blocks_release_and_resume(factory, monkeypatch, cron):
    with factory() as db:
        job, dag = seed(db)
        writes, pauses = mock_airflow(monkeypatch, db)
        monkeypatch.setattr(dag_release.airflow_client, "get_dag", lambda *args, **kwargs: {
            "is_active": True, "is_paused": True, "timetable_summary": cron,
            "tags": [f"starhub_publish_version:{dag.config_version}"]})
        task, _ = queue.enqueue_task(db, task_type="publish_job", job_id=job.job_id)
        with pytest.raises(dag_release.DagScheduleMismatch, match="expected=.*observed=.*publication blocked"):
            dag_release.process_task(db, task.id)
        assert not pauses
        assert not writes and dag.config_version == 0
        assert job.actual_enabled == 0 and job.release_error_code == "DagScheduleMismatch"
        assert task.status == "retry_wait"


def test_cron_confirmation_accepts_whitespace_and_schedule_interval_shape(monkeypatch):
    monkeypatch.setattr(dag_release.airflow_client, "get_dag", lambda *args, **kwargs: {
        "is_active": True, "schedule_interval": {"value": "5  * * * *"},
        "tags": ["starhub_publish_version:2"]})
    assert dag_release._wait_until_airflow_sees_dag("dag1", 2, lambda: None,
        expected_cron="5 * * * *")["is_active"]


def test_daily_cdc_registration_render_and_schedule_update_match(factory):
    from importlib import reload
    from app.services import dag_registry, ods_names
    from app.services.dag_config_renderer import render_dag_config
    reload(dag_registry)  # Restore implementation hidden by the legacy CDC autouse stub.
    with factory() as db:
        job, _ = seed(db, kind="cdc", job_id="source.sales", dag_id="source.schema")
        job.payload_json = {"tables": ["orders"], "ods_tables": [
            {"src_table": "orders", "table_mode": mode} for mode in ("di", "df", "cur")]}
        specs = ods_names.cdc_dags("source", "sales", ["orders"], [("orders", mode) for mode in ("di", "df", "cur")])
        dags = dag_registry.register_dags(db, job.job_id, specs, job.schedule_json, ingest_type="cdc")
        for dag in dags:
            config = render_dag_config(job, dag, publish_version=1, enabled=True)
            daily = dag.run_kind == "ods_load" and dag.dag_id.endswith(("_di", "_df"))
            assert config["schedule"]["cron"] == ("5 0 * * *" if daily else "5 * * * *")
            assert dag.desired_schedule_json["frequency"] == ("daily" if daily else "hourly")
        dag_registry.update_schedule(db, job.job_id, {"frequency": "hourly", "run_at": "12"})
        for dag in dags:
            config = render_dag_config(job, dag, publish_version=2, enabled=True)
            daily = dag.run_kind == "ods_load" and dag.dag_id.endswith(("_di", "_df"))
            assert config["schedule"]["cron"] == ("12 0 * * *" if daily else "12 * * * *")
        assert job.schedule_json["frequency"] == "hourly"
