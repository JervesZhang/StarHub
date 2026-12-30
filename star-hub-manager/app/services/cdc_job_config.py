"""Project CDC table edits into the authoritative job config and durable release queue."""
from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.auth import current_operator
from app.exceptions import ConflictError
from app.models import CdcDwdTable, CdcTable, HubJob, HubReleaseTask
from app.services import dag_registry, ods_names
from app.services.dag_release_tasks import enqueue_task
from app.tz import now_utc_naive


def lock_cdc_job_for_edit(db: Session, instance: str, schema: str) -> None:
    job = db.scalar(select(HubJob).where(HubJob.job_id == f"{instance}.{schema}",
                                         HubJob.deleted_at.is_(None)).with_for_update())
    if not isinstance(job, HubJob):
        return
    active = db.scalar(select(HubReleaseTask.id).where(
        HubReleaseTask.job_id == job.job_id,
        HubReleaseTask.status.in_(("pending", "running", "retry_wait"))).with_for_update())
    if active is not None:
        raise ConflictError("wait for the current job release before editing CDC tables")


def refresh_cdc_job(db: Session, instance: str, schema: str, *, enqueue: bool = True) -> int | None:
    job = db.scalar(select(HubJob).where(HubJob.job_id == f"{instance}.{schema}",
                                         HubJob.deleted_at.is_(None)).with_for_update())
    if not isinstance(job, HubJob) or job.lifecycle not in ("enabled", "disabled"):
        return None
    db.flush()
    tables = list(db.scalars(select(CdcTable.table_name).where(
        CdcTable.instance_name == instance, CdcTable.schema_name == schema,
        CdcTable.enabled == 1, CdcTable.deleted_at.is_(None)).order_by(CdcTable.table_name)))
    targets = list(db.scalars(select(CdcDwdTable).where(
        CdcDwdTable.src_instance == instance, CdcDwdTable.src_schema == schema,
        CdcDwdTable.enabled == 1, CdcDwdTable.deleted_at.is_(None))))
    payload = dict(job.payload_json or {})
    payload["tables"] = tables
    payload["skip_init_tables"] = [t for t in payload.get("skip_init_tables", []) if t in tables]
    payload["ods_tables"] = [dict(src_table=t.src_table, table_mode=t.table_mode,
                                  business_db=t.business_db, pk_columns=t.pk_columns,
                                  track_columns=t.track_columns, partition_live_number=t.partition_live_number)
                              for t in targets]
    payload.pop("dwd_tables", None)
    job.payload_json = payload
    dag_registry.replace_job_dags(db, job.job_id,
        ods_names.cdc_dags(instance, schema, tables, [(t.src_table, t.table_mode) for t in targets]),
        job.schedule_json, ingest_type="cdc")
    if not enqueue:
        return None
    task, _ = enqueue_task(db, task_type="publish_job", job_id=job.job_id,
                            payload={"job_id": job.job_id, "ingest_type": "cdc"}, operator=current_operator())
    job.last_release_task_id = task.id
    job.last_release_requested_at = job.updated_at = now_utc_naive()
    job.release_status = "pending_publish"
    db.flush()
    return task.id
