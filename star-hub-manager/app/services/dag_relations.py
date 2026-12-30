"""Job/DAG association is authoritative; DAGs can serve multiple jobs."""
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models import HubDag, HubJob, HubJobDag
from app.tz import now_utc_naive


def job_dags(db: Session, job_id: str) -> list[HubDag]:
    return list(db.scalars(select(HubDag).join(HubJobDag, HubJobDag.dag_id == HubDag.dag_id)
                           .where(HubJobDag.job_id == job_id).order_by(HubDag.dag_id)).all())


def desired_enabled(db: Session, dag: HubDag) -> bool:
    return db.scalar(select(HubJob.id).join(HubJobDag, HubJobDag.job_id == HubJob.job_id).where(
        HubJobDag.dag_id == dag.dag_id, HubJob.enabled == 1, HubJob.deleted_at.is_(None),
    ).limit(1)) is not None


def aggregate_job(db: Session, job: HubJob, *, preserve_pending: bool = False) -> None:
    required = list(db.scalars(select(HubDag).join(HubJobDag, HubJobDag.dag_id == HubDag.dag_id).where(
        HubJobDag.job_id == job.job_id, HubJobDag.required_for_enable == 1)).all())
    ready = bool(required) and all(d.airflow_seen and d.last_parsed_at and not d.last_error_code for d in required)
    active = ready and all(d.actual_paused == 0 for d in required)
    job.airflow_ready = int(ready)
    job.actual_enabled = int(active and bool(job.enabled))
    if preserve_pending and job.release_status in ("pending_publish", "publishing", "disable_pending"):
        return
    if not job.enabled:
        # A shared DAG may remain active for another job.
        job.release_status = "disabled" if all(
            d.actual_paused == 1 or desired_enabled(db, d) for d in required
        ) else "disable_pending"
    elif active:
        job.release_status = "active"
    elif any(d.publish_status == "parse_failed" for d in required):
        job.release_status = "parse_failed"
    elif any(d.last_error_code for d in required):
        job.release_status = "sync_failed"
    elif any(d.actual_paused == 0 and d.airflow_seen for d in required):
        job.release_status = "partially_active"
    else:
        job.release_status = "published" if ready else "pending_publish"
    job.last_synced_at = now_utc_naive()
