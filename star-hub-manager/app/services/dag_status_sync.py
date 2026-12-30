"""Read-only Airflow reconciliation; never converts desired state into observed state."""
from __future__ import annotations

from sqlalchemy import case, select
from sqlalchemy.orm import Session

from app.audit_context import audit_scope
from app.config import get_settings
from app.dag_config_contract import normalize_cron
from app.models import HubDag, HubJob, HubJobDag, HubReleaseTask
from app.services import airflow_client
from app.services.dag_config_renderer import schedule_for_dag, schedule_to_cron
from app.services.dag_relations import aggregate_job, job_dags
from app.services.dag_release import actual_schedule_snapshot, parsed_version
from app.tz import now_utc_naive


def sync_dag(db: Session, dag: HubDag) -> None:
    now = now_utc_naive()
    dag.last_synced_at = now
    try:
        data = airflow_client.get_dag(dag.dag_id, missing_ok=True)
        if data is None:
            dag.airflow_seen = 0
            dag.actual_paused = None
            dag.last_error_code = "DagMissing"
            dag.last_error_message = "DAG not found in Airflow"
            dag.publish_status = "sync_failed"
            return
        dag.airflow_seen = 1
        dag.last_seen_at = now
        dag.actual_schedule_json = actual_schedule_snapshot(data)
        dag.actual_paused = int(data["is_paused"]) if isinstance(data.get("is_paused"), bool) else None
        if not dag.config_version or parsed_version(data) != dag.config_version:
            code = "ConfigVersionMismatch"
        elif data.get("is_active") is not True:
            code = "DagInactive"
        elif normalize_cron(dag.actual_schedule_json["cron"]) != normalize_cron(schedule_to_cron(schedule_for_dag(
                dag.desired_schedule_json or dag.schedule_json, ingest_type=dag.ingest_type,
                run_kind=dag.run_kind, ods_table=dag.ods_table or dag.dag_id))):
            code = "ScheduleDrift"
        elif dag.actual_paused != dag.desired_paused:
            code = "PauseStateDrift"
        else:
            code = None
        dag.last_error_code = code
        dag.last_error_message = "Airflow observed state differs from requested config" if code else None
        if code:
            dag.publish_status = "sync_failed"
        else:
            dag.last_parsed_at = now
            dag.publish_status = "paused" if dag.actual_paused else "active"
    except Exception as exc:
        dag.last_error_code = type(exc).__name__[:64]
        dag.last_error_message = "Airflow state query failed"
        dag.publish_status = "sync_failed"


def sync_job(db: Session, job: HubJob) -> dict:
    airflow_client.require_configured()
    for dag in job_dags(db, job.job_id):
        sync_dag(db, dag)
    aggregate_job(db, job)
    return {"job_id": job.job_id, "release_status": job.release_status}


def sync_once() -> int:
    if not airflow_client.configured():
        return 0
    from app.db import session_factory
    from app.services.dag_release_worker import release_lock
    factory = session_factory()
    with release_lock(factory) as acquired:
        if not acquired:
            return 0
        return _sync_batch(factory)


def _sync_batch(factory) -> int:
    with factory() as db, audit_scope(caller_type="scheduler", operator="system"):
        # Oldest-first selection prevents later DAGs from starving behind a fixed first page.
        busy_jobs = select(HubReleaseTask.job_id).where(
            HubReleaseTask.status.in_(("pending", "running", "retry_wait")),
            HubReleaseTask.job_id.is_not(None))
        busy_dags = select(HubJobDag.dag_id).where(HubJobDag.job_id.in_(busy_jobs))
        direct_busy = select(HubReleaseTask.dag_id).where(
            HubReleaseTask.status.in_(("pending", "running", "retry_wait")),
            HubReleaseTask.dag_id.is_not(None))
        rows = db.scalars(select(HubDag).where(
            HubDag.dag_id.not_in(busy_dags), HubDag.dag_id.not_in(direct_busy),
        ).order_by(case((HubDag.last_synced_at.is_(None), 0), else_=1),
                   HubDag.last_synced_at, HubDag.dag_id)
          .limit(get_settings().airflow_dag_sync_batch_size)).all()
        affected = set()
        for dag in rows:
            sync_dag(db, dag)
            affected.update(db.scalars(select(HubJobDag.job_id).where(HubJobDag.dag_id == dag.dag_id)))
        for job in db.scalars(select(HubJob).where(HubJob.job_id.in_(affected), HubJob.deleted_at.is_(None))):
            aggregate_job(db, job, preserve_pending=True)
        db.commit()
        return len(rows)
