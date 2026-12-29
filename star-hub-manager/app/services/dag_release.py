from __future__ import annotations

import time
from typing import Any, Callable

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.audit_context import bind, context
from app.config import get_settings
from app.exceptions import AirflowError, DependencyNotConfigured
from app.dag_config_contract import normalize_cron, validate_schedule
from app.models import HubDag, HubDagPublishLog, HubJob, HubJobSchemaLatest
from app.services import airflow_client
from app.services.dag_config_renderer import render_dag_config, schedule_for_dag, schedule_to_cron
from app.services.dag_publish_s3 import retained_config, upload_config
from app.services.dag_relations import aggregate_job, desired_enabled, job_dags
from app.services.dag_release_tasks import (
    LeaseLost, fail_task, get_task, is_retryable, retry_task, succeed_task, task_out,
)
from app.tz import now_utc_naive


class DagParseTimeout(AirflowError):
    """The requested config version was not parsed before the deadline."""


class DagScheduleMismatch(AirflowError):
    """The parsed version has a different actual schedule; never resume it."""


def _dag_cron(dag):
    return schedule_to_cron(schedule_for_dag(dag.desired_schedule_json or dag.schedule_json,
        ingest_type=dag.ingest_type, run_kind=dag.run_kind, ods_table=dag.ods_table or dag.dag_id))


def _render(db, job, dag, *, publish_version, enabled):
    latest = (db.scalar(select(HubJobSchemaLatest).where(HubJobSchemaLatest.job_id == job.job_id))
              if job.ingest_type in ("jdbc", "api") else None)
    if job.ingest_type in ("jdbc", "api") and (latest is None or not latest.columns_json):
        raise ValueError("registered source schema is required before DAG publication")
    return render_dag_config(job, dag, publish_version=publish_version, enabled=enabled,
                             registered_schema=latest.columns_json if latest else None,
                             schema_version=latest.version if latest else None)


def parsed_version(data: dict[str, Any]) -> int | None:
    for tag in data.get("tags") or []:
        name = tag.get("name", "") if isinstance(tag, dict) else str(tag)
        if name.startswith("starhub_publish_version:"):
            try:
                return int(name.split(":", 1)[1])
            except ValueError:
                return None
    return None


def actual_schedule_snapshot(data: dict[str, Any]) -> dict[str, Any]:
    cron = data.get("schedule_interval")
    if isinstance(cron, dict):
        cron = cron.get("value")
    cron = cron or data.get("timetable_summary")
    return {"cron": cron, "is_paused": data.get("is_paused"),
            "is_active": data.get("is_active"), "publish_version": parsed_version(data)}


def _wait_until_airflow_sees_dag(dag_id: str, version: int,
                                check_lease: Callable[[], None], *, expected_cron: str | None = None) -> dict[str, Any]:
    settings = get_settings()
    deadline = time.monotonic() + settings.airflow_dag_parse_timeout_sec
    poll = max(1.0, min(5.0, settings.airflow_dag_sync_interval_sec / 2))
    while True:
        check_lease()
        data = airflow_client.get_dag(dag_id, missing_ok=True)
        if data is not None and data.get("is_active") is True and parsed_version(data) == version:
            actual_cron = actual_schedule_snapshot(data)["cron"]
            if expected_cron is not None and normalize_cron(actual_cron) != normalize_cron(expected_cron):
                raise DagScheduleMismatch(f"DAG {dag_id} version {version} schedule mismatch: expected={expected_cron!r}, observed={actual_cron!r}; resume blocked")
            return data
        if time.monotonic() >= deadline:
            raise DagParseTimeout(f"Airflow did not parse version {version} of DAG: {dag_id}")
        time.sleep(poll)


def _set_paused(dag: HubDag, paused: bool, check_lease: Callable[[], None], *, preserve_desired=False) -> None:
    check_lease()
    data = airflow_client.set_paused(dag.dag_id, paused)
    if data.get("is_paused") is not paused:
        raise AirflowError(f"Airflow did not confirm pause state for DAG: {dag.dag_id}")
    dag.actual_paused = int(paused)
    dag.paused = int(paused)
    if not preserve_desired:
        dag.desired_paused = int(paused)
    dag.publish_status = "paused" if paused else "active"
    dag.last_synced_at = now_utc_naive()
    dag.updated_at = now_utc_naive()
    dag.last_error_code = None
    dag.last_error_message = None
    if dag.actual_schedule_json:
        dag.actual_schedule_json = {**dag.actual_schedule_json, "is_paused": paused}


def _upload(db: Session, task, job: HubJob, dag: HubDag,
            check_lease: Callable[[], None], *, retained: dict | None = None) -> HubDagPublishLog:
    check_lease()
    version = int(dag.config_version or 0) + 1
    enabled = desired_enabled(db, dag)
    if retained is None:
        config = _render(db, job, dag, publish_version=version, enabled=enabled)
    else:
        from copy import deepcopy
        config = deepcopy(retained)
        config["publish_version"], config["enabled"] = version, enabled
        config["runtime"]["tags"] = [tag for tag in config["runtime"]["tags"]
                                      if not tag.startswith("starhub_publish_version:")]
        config["runtime"]["tags"].append(f"starhub_publish_version:{version}")
        schedule = schedule_for_dag(config["schedule"], ingest_type=dag.ingest_type,
                                    run_kind=dag.run_kind, ods_table=dag.ods_table or dag.dag_id)
        config["schedule"] = {**schedule, "cron": schedule_to_cron(schedule)}
    validate_schedule(config["schedule"])
    ctx = context()
    log = HubDagPublishLog(
        dag_id=dag.dag_id, publish_version=version, attempt_no=task.attempt_count,
        action="publish", trace_id=task.trace_id, request_id=task.request_id,
        release_task_id=task.id, approval_id=task.approval_id,
        operator=ctx.get("operator") or task.operator, status="prepared", created_at=now_utc_naive(),
    )
    dag.config_version = version
    dag.desired_schedule_json = dict(config["schedule"])
    dag.schedule_json = dict(config["schedule"])
    dag.last_publish_task_id = task.id
    dag.publish_status = "publishing"
    dag.desired_paused = int(not enabled)
    dag.last_error_code = None
    dag.last_error_message = None
    # Persist the reservation BEFORE S3. A crash must never reuse an immutable version key.
    db.add(log)
    db.commit()
    check_lease()
    with_dag = {**context(), "dag_id": dag.dag_id}
    from app.audit_context import audit_scope
    with audit_scope(**with_dag):
        artifact = upload_config(dag=dag, publish_version=version, payload=config)
    check_lease()
    dag.config_bucket = artifact["bucket"]
    dag.config_current_key = artifact["current_key"]
    dag.config_etag = artifact["current_etag"]
    dag.config_sha256 = artifact["sha256"]
    dag.last_published_at = now_utc_naive()
    dag.publish_status = "uploaded"
    log.config_bucket = artifact["bucket"]
    log.config_key = artifact["current_key"]
    log.config_etag = artifact["current_etag"]
    log.config_sha256 = artifact["sha256"]
    log.detail_json = {"version_key": artifact["version_key"], "size": artifact["size"]}
    log.status = "uploaded"
    db.commit()
    return log


def _refresh_cdc(db: Session, task, job: HubJob) -> None:
    if not (task.payload_json or {}).get("enable_cdc"):
        return
    from app.schemas import SchemaEnable
    from app.services import catalog, dag_registry, ods_names
    payload = job.payload_json or {}
    body = SchemaEnable(
        tables=payload.get("tables", []), skip_init_tables=payload.get("skip_init_tables", []),
        source_connector_mode=payload.get("source_connector_mode") or "schema",
        ods_tables=payload.get("ods_tables") or payload.get("dwd_tables") or [],
        s3_source=job.s3_source, create_lake=True,
    )
    # Retrying after S3/parse failure must not rebuild connectors a second time.
    if not (task.result_json or {}).get("cdc_enabled"):
        catalog.enable_schema(db, job.source_ref, job.schema_name, body)
        task.result_json = {**(task.result_json or {}), "cdc_enabled": True}
        db.commit()
    targets = [(i.get("src_table") or i.get("table"), i.get("table_mode") or i.get("mode"))
               for i in payload.get("ods_tables") or payload.get("dwd_tables") or []]
    specs = ods_names.cdc_dags(job.source_ref, job.schema_name or "", body.tables,
                               [(t, m) for t, m in targets if t and m])
    dag_registry.replace_job_dags(db, job.job_id, specs, job.schedule_json, ingest_type="cdc")


def _publish_job(db: Session, task, job: HubJob, check_lease: Callable[[], None]) -> dict:
    if not airflow_client.configured():
        raise DependencyNotConfigured("Airflow is not configured; release cannot be confirmed")
    check_lease()
    schedule_to_cron(job.schedule_json)
    _refresh_cdc(db, task, job)
    dags = job_dags(db, job.job_id)
    if not dags:
        raise ValueError(f"job has no registered DAG relations: {job.job_id}")
    # Validate every config before the first external write.
    prepared = {dag.dag_id: _render(db, job, dag, publish_version=int(dag.config_version or 0) + 1,
                          enabled=desired_enabled(db, dag)) for dag in dags}
    expected_crons = {dag_id: validate_schedule(config["schedule"]) for dag_id, config in prepared.items()}
    observed = []
    for dag in dags:
        check_lease()
        data = airflow_client.get_dag(dag.dag_id, missing_ok=True)
        if data is None:
            continue
        # Compare an existing DAG with its published config, not a requested
        # schedule change. The latter is validated locally before any upload.
        previous = retained_config(dag) if dag.config_current_key else None
        expected = (previous["schedule"]["cron"] if previous else
                    (dag.actual_schedule_json or {}).get("cron") or _dag_cron(dag))
        matches_version = previous is None or parsed_version(data) == previous["publish_version"]
        if matches_version and normalize_cron(actual_schedule_snapshot(data)["cron"]) != normalize_cron(expected):
            if data.get("is_paused") is False:
                _set_paused(dag, True, check_lease, preserve_desired=True)
            dag.last_error_code = "DagScheduleMismatch"
            dag.last_error_message = f"pre-publication cron mismatch: expected={expected!r}, observed={actual_schedule_snapshot(data)['cron']!r}"
            dag.publish_status = "sync_failed"
            raise DagScheduleMismatch(f"DAG {dag.dag_id} {dag.last_error_message}; publication blocked")
        observed.append((dag, data))
    # Existing running DAGs are held before enabled JSON changes become visible.
    for dag, data in observed:
        if data.get("is_paused") is False:
            _set_paused(dag, True, check_lease, preserve_desired=True)
    job.release_status = "publishing"
    logs = [_upload(db, task, job, dag, check_lease) for dag in dags]
    # No required DAG is resumed until ALL new versions have been parsed.
    for dag in dags:
        dag.publish_status = "parse_confirming"
        data = _wait_until_airflow_sees_dag(dag.dag_id, dag.config_version, check_lease,
                                          expected_cron=expected_crons[dag.dag_id])
        dag.airflow_seen = 1
        dag.last_seen_at = dag.last_parsed_at = now_utc_naive()
        dag.actual_schedule_json = actual_schedule_snapshot(data)
        dag.actual_paused = int(data["is_paused"]) if isinstance(data.get("is_paused"), bool) else None
        dag.publish_status = "published"
    for dag, log in zip(dags, logs):
        _set_paused(dag, not desired_enabled(db, dag), check_lease)
        log.status = "succeeded"
    aggregate_job(db, job)
    job.last_released_at = job.updated_at = now_utc_naive()
    job.release_error_code = job.release_error_message = None
    return {"job_id": job.job_id, "dag_count": len(dags), "release_status": job.release_status}


def _disable_job(db: Session, task, job: HubJob, check_lease: Callable[[], None]) -> dict:
    if not airflow_client.configured():
        raise DependencyNotConfigured("Airflow is not configured; pause cannot be confirmed")
    dags = job_dags(db, job.job_id)
    for dag in dags:
        # A schema DAG can be shared by all databases on one source instance.
        if desired_enabled(db, dag):
            dag.desired_paused = 0
            continue
        _set_paused(dag, True, check_lease)
        # Keep current JSON disabled too; Factory reloads must not resurrect it.
        if dag.config_version:
            log = _upload(db, task, job, dag, check_lease)
            data = _wait_until_airflow_sees_dag(dag.dag_id, dag.config_version, check_lease,
                                              expected_cron=_dag_cron(dag))
            dag.actual_schedule_json = actual_schedule_snapshot(data)
            dag.last_parsed_at = now_utc_naive()
            dag.airflow_seen = 1
            _set_paused(dag, True, check_lease)
            log.status = "succeeded"
    if job.ingest_type == "cdc":
        check_lease()
        from app.services import catalog
        if not (task.result_json or {}).get("cdc_disabled"):
            catalog.disable_schema(db, job.source_ref, job.schema_name)
            task.result_json = {**(task.result_json or {}), "cdc_disabled": True}
        # Legacy catalog helper sets all desired flags; restore shared DAG semantics.
        for dag in dags:
            dag.desired_paused = int(not desired_enabled(db, dag))
    aggregate_job(db, job)
    job.last_synced_at = job.updated_at = now_utc_naive()
    job.release_error_code = job.release_error_message = None
    return {"job_id": job.job_id, "dag_count": len(dags), "release_status": job.release_status}


def _reconcile_dag(db: Session, task, check_lease: Callable[[], None]) -> dict:
    if not airflow_client.configured():
        raise DependencyNotConfigured("Airflow is not configured")
    dag = db.scalar(select(HubDag).where(HubDag.dag_id == task.dag_id))
    if dag is None:
        raise KeyError(f"dag not found: {task.dag_id}")
    paused = bool((task.payload_json or {}).get("paused", dag.desired_paused))
    if paused and desired_enabled(db, dag):
        raise ValueError("cannot pause a DAG required by an enabled job")
    if not paused:
        if not dag.config_version:
            raise ValueError("cannot resume an unpublished DAG")
        _wait_until_airflow_sees_dag(dag.dag_id, dag.config_version, check_lease,
                                    expected_cron=_dag_cron(dag))
    _set_paused(dag, paused, check_lease)
    if paused and dag.config_version:
        # Detached per-table DAGs still need a disabled current config.
        owner = db.scalar(select(HubJob).where(HubJob.job_id == dag.job_id))
        if owner is None:
            raise ValueError("cannot render disabled config without retained job metadata")
        log = _upload(db, task, owner, dag, check_lease, retained=retained_config(dag))
        data = _wait_until_airflow_sees_dag(dag.dag_id, dag.config_version, check_lease,
                                          expected_cron=_dag_cron(dag))
        dag.airflow_seen = 1
        dag.last_parsed_at = now_utc_naive()
        dag.actual_schedule_json = actual_schedule_snapshot(data)
        _set_paused(dag, True, check_lease)
        log.status = "succeeded"
    return {"dag_id": dag.dag_id, "paused": paused}


def process_task(db: Session, task_id: int, *, check_lease: Callable[[], None] = lambda: None) -> dict[str, Any]:
    task = get_task(db, task_id)
    if task.status in ("succeeded", "failed", "cancelled"):
        return task_out(task)
    job = None
    try:
        check_lease()
        if task.task_type == "reconcile_dag":
            result = _reconcile_dag(db, task, check_lease)
        else:
            job = db.scalar(select(HubJob).where(HubJob.job_id == task.job_id, HubJob.deleted_at.is_(None)))
            if job is None:
                raise KeyError(f"job not found: {task.job_id}")
            bind(job_id=job.job_id)
            if task.task_type in ("publish_job", "enable_job", "update_schedule"):
                result = _publish_job(db, task, job, check_lease)
            elif task.task_type == "disable_job":
                result = _disable_job(db, task, job, check_lease)
            elif task.task_type == "sync_job":
                from app.services.dag_status_sync import sync_job
                result = sync_job(db, job)
            else:
                raise ValueError(f"unsupported release task type: {task.task_type}")
        check_lease()
        succeed_task(db, task, result)
        return task_out(task)
    except LeaseLost:
        raise
    except Exception as exc:
        check_lease()
        code, message = type(exc).__name__, str(exc)[:2048]
        if job is not None:
            job.release_error_code, job.release_error_message = code, message
            job.release_status = "parse_failed" if isinstance(exc, DagParseTimeout) else "sync_failed"
            for dag in job_dags(db, job.job_id):
                if dag.last_publish_task_id != task.id:
                    continue
                dag.last_error_code, dag.last_error_message = code, message
                dag.publish_status = job.release_status
            aggregate_job(db, job)
            job.release_status = "parse_failed" if isinstance(exc, DagParseTimeout) else "sync_failed"
        logs = db.scalars(select(HubDagPublishLog).where(
            HubDagPublishLog.release_task_id == task.id,
            HubDagPublishLog.status.in_(("prepared", "uploaded")))).all()
        for log in logs:
            log.status, log.error_code, log.error_message = "failed", code[:64], message
        if task.dag_id:
            dag = db.scalar(select(HubDag).where(HubDag.dag_id == task.dag_id))
            if dag is not None:
                dag.last_error_code, dag.last_error_message = code, message
                dag.publish_status = "parse_failed" if isinstance(exc, DagParseTimeout) else "sync_failed"
        if is_retryable(task, exc):
            retry_task(db, task, error_code=code, error_message=message)
        else:
            fail_task(db, task, error_code=code, error_message=message)
        db.flush()
        raise
