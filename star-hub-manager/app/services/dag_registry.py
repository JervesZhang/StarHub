"""登记 Airflow DAG 到控制面。未配置 Airflow 时只写 hub_dag，不假装运行。"""

from __future__ import annotations

from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.auth import current_operator
from app.models import HubDag, HubDagPublishLog, HubJob, HubJobDag
from app.exceptions import ConflictError
from app.serialize import dt_iso
from app.services import airflow_client
from app.services.dag_config_renderer import retry_for, schedule_for_dag, schedule_to_cron, template_name_for
from app.services.dag_relations import job_dags
from app.tz import now_utc_naive


def _same_schedule(left: dict | None, right: dict | None, kind: str) -> bool:
    return (schedule_to_cron(left) == schedule_to_cron(right)
            and retry_for(kind, left) == retry_for(kind, right))


def dag_out(row: HubDag) -> dict[str, Any]:
    return {
        "dag_id": row.dag_id,
        "job_id": row.job_id,
        "ingest_type": row.ingest_type,
        "run_kind": row.run_kind,
        "template_name": row.template_name,
        "template_version": row.template_version,
        "ods_table": row.ods_table,
        "subtitle": row.subtitle,
        "paused": bool(row.paused),
        "desired_paused": bool(row.desired_paused),
        "actual_paused": None if row.actual_paused is None else bool(row.actual_paused),
        "publish_status": row.publish_status,
        "airflow_seen": bool(row.airflow_seen),
        "config_bucket": row.config_bucket,
        "config_current_key": row.config_current_key,
        "config_version": row.config_version,
        "publish_version": row.config_version,
        "config_key": row.config_current_key,
        "last_error": {"code": row.last_error_code, "message": row.last_error_message} if row.last_error_code else None,
        "schedule": row.schedule_json,
        "desired_schedule": row.desired_schedule_json,
        "actual_schedule": row.actual_schedule_json,
        "last_publish_task_id": row.last_publish_task_id,
        "last_published_at": dt_iso(row.last_published_at),
        "last_parsed_at": dt_iso(row.last_parsed_at),
        "last_synced_at": dt_iso(row.last_synced_at),
        "last_error_code": row.last_error_code,
        "last_error_message": row.last_error_message,
        "ops_url": airflow_client.ops_url(row.dag_id),
        "created_at": dt_iso(row.created_at),
        "updated_at": dt_iso(row.updated_at),
    }


def replace_job_dags(
    db: Session,
    job_id: str,
    specs: list[dict[str, str]],
    schedule: dict[str, Any] | None,
    *,
    ingest_type: str | None = None,
) -> list[HubDag]:
    """按最新模板登记 DAG，并暂停该任务已废弃的 DAG。"""
    rows = register_dags(db, job_id, specs, schedule, ingest_type=ingest_type)
    keep = {spec["dag_id"] for spec in specs}
    stale = job_dags(db, job_id)
    for row in stale:
        if row.dag_id in keep:
            continue
        relation = db.scalar(
            select(HubJobDag).where(HubJobDag.job_id == job_id, HubJobDag.dag_id == row.dag_id)
        )
        if relation is not None:
            db.delete(relation)
        db.flush()
        from app.services.dag_relations import desired_enabled
        if not desired_enabled(db, row):
            pause_dag(db, row.dag_id, True)
    db.flush()
    return rows


def register_dags(
    db: Session,
    job_id: str,
    specs: list[dict[str, str]],
    schedule: dict[str, Any] | None,
    *,
    ingest_type: str | None = None,
) -> list[HubDag]:
    now = now_utc_naive()
    operator = current_operator()
    if ingest_type is None:
        owner = db.scalar(select(HubJob).where(HubJob.job_id == job_id))
        if owner is not None:
            schedule = owner.schedule_json or schedule
    rows: list[HubDag] = []
    for spec in specs:
        dag_id = spec["dag_id"]
        row = db.scalar(select(HubDag).where(HubDag.dag_id == dag_id))
        dag_ingest_type = ingest_type or spec.get("ingest_type") or "cdc"
        dag_schedule = schedule_for_dag(schedule, ingest_type=dag_ingest_type,
                                        run_kind=spec["run_kind"], ods_table=spec.get("ods_table") or dag_id)
        shared = dag_ingest_type == "cdc" and spec["run_kind"] == "schema_load"
        template_name = spec.get("template_name") or template_name_for(
            ingest_type=dag_ingest_type,
            run_kind=spec["run_kind"],
        )
        if row is None:
            row = HubDag(
                dag_id=dag_id,
                job_id=job_id,
                ingest_type=dag_ingest_type,
                run_kind=spec["run_kind"],
                template_name=template_name,
                template_version=spec.get("template_version") or "v1",
                dag_scope="shared" if shared else "job",
                ods_table=spec.get("ods_table") or None,
                subtitle=spec.get("subtitle") or None,
                paused=0,
                schedule_json=dag_schedule,
                desired_schedule_json=dag_schedule,
                desired_paused=0,
                publish_status="pending",
                airflow_seen=0,
                last_error_code=None,
                last_error_message=None,
                created_by=operator,
                updated_by=operator,
                created_at=now,
                updated_at=now,
            )
            db.add(row)
        else:
            other = db.scalar(select(HubJobDag.id).join(HubJob, HubJob.job_id == HubJobDag.job_id).where(
                HubJobDag.dag_id == dag_id, HubJobDag.job_id != job_id, HubJob.enabled == 1,
                HubJob.deleted_at.is_(None)).limit(1))
            if other and not _same_schedule(row.desired_schedule_json, dag_schedule, row.run_kind):
                raise ConflictError(f"shared DAG schedule conflicts with another enabled job: {dag_id}")
            row.ingest_type = dag_ingest_type or row.ingest_type
            row.run_kind = spec["run_kind"]
            row.template_name = template_name
            row.template_version = spec.get("template_version") or row.template_version or "v1"
            row.dag_scope = "shared" if shared else (spec.get("dag_scope") or "job")
            row.ods_table = spec.get("ods_table") or None
            row.subtitle = spec.get("subtitle") or None
            row.schedule_json = dag_schedule
            row.desired_schedule_json = dag_schedule
            row.desired_paused = 0
            row.publish_status = "pending"
            row.last_error_code = None
            row.last_error_message = None
            row.updated_by = operator
            row.updated_at = now
        relation = db.scalar(
            select(HubJobDag).where(HubJobDag.job_id == job_id, HubJobDag.dag_id == dag_id)
        )
        if relation is None:
            db.add(
                HubJobDag(
                    job_id=job_id,
                    dag_id=dag_id,
                    relation_type="shared" if shared else "primary",
                    required_for_enable=1,
                    created_at=now,
                    updated_at=now,
                )
            )
        else:
            relation.relation_type = "shared" if shared else "primary"
            relation.required_for_enable = 1
            relation.updated_at = now
        rows.append(row)
    db.flush()
    return rows


def pause_dag(db: Session, dag_id: str, paused: bool) -> None:
    now = now_utc_naive()
    row = db.scalar(select(HubDag).where(HubDag.dag_id == dag_id))
    if row is None:
        return
    row.desired_paused = 1 if paused else 0
    row.updated_at = now
    from app.services.dag_release_tasks import enqueue_task
    enqueue_task(db, task_type="reconcile_dag", dag_id=dag_id,
                 payload={"paused": paused}, operator=current_operator())
    db.flush()


def pause_job_dags(db: Session, job_id: str, paused: bool) -> None:
    now = now_utc_naive()
    rows = job_dags(db, job_id)
    from app.services.dag_relations import desired_enabled
    for row in rows:
        effective_paused = paused and not desired_enabled(db, row)
        row.desired_paused = int(effective_paused)
        row.updated_at = now
    db.flush()


def list_dags(db: Session, job_id: str | None = None, *, dag_id: str | None = None,
              publish_status: str | None = None, run_kind: str | None = None,
              airflow_seen: bool | None = None) -> list[dict[str, Any]]:
    q = select(HubDag).order_by(HubDag.dag_id)
    if job_id:
        q = q.join(HubJobDag, HubJobDag.dag_id == HubDag.dag_id).where(HubJobDag.job_id == job_id)
    for column, value in ((HubDag.dag_id, dag_id), (HubDag.publish_status, publish_status),
                          (HubDag.run_kind, run_kind), (HubDag.airflow_seen, airflow_seen)):
        if value is not None:
            q = q.where(column == value)
    rows = list(db.scalars(q).all())
    relations = db.scalars(select(HubJobDag).where(HubJobDag.dag_id.in_([r.dag_id for r in rows]))).all() if rows else []
    out = []
    for row in rows:
        item = dag_out(row)
        refs = [r for r in relations if r.dag_id == row.dag_id]
        item["job_ids"] = sorted(r.job_id for r in refs)
        item["required_by_jobs"] = sorted(r.job_id for r in refs if r.required_for_enable)
        if job_id:
            item["required_for_enable"] = any(r.job_id == job_id and r.required_for_enable for r in refs)
        out.append(item)
    return out


def update_schedule(db: Session, job_id: str, schedule: dict[str, Any]) -> None:
    now = now_utc_naive()
    rows = job_dags(db, job_id)
    for row in rows:
        dag_schedule = schedule_for_dag(schedule, ingest_type=row.ingest_type,
                                        run_kind=row.run_kind, ods_table=row.ods_table or row.dag_id)
        other = db.scalar(select(HubJobDag.id).join(HubJob, HubJob.job_id == HubJobDag.job_id).where(
            HubJobDag.dag_id == row.dag_id, HubJobDag.job_id != job_id,
            HubJob.enabled == 1, HubJob.deleted_at.is_(None)).limit(1))
        if other and not _same_schedule(row.desired_schedule_json, dag_schedule, row.run_kind):
            raise ConflictError(f"shared DAG schedule conflicts: {row.dag_id}")
        row.schedule_json = dag_schedule
        row.desired_schedule_json = dag_schedule
        row.updated_at = now
    db.flush()


def publish_history(db: Session, dag_id: str, *, limit: int = 50, offset: int = 0) -> dict:
    if db.scalar(select(HubDag.id).where(HubDag.dag_id == dag_id)) is None:
        raise KeyError(f"dag not found: {dag_id}")
    q = select(HubDagPublishLog).where(HubDagPublishLog.dag_id == dag_id)
    rows = db.scalars(q.order_by(HubDagPublishLog.id.desc()).limit(limit).offset(offset)).all()
    fields = ("id", "publish_version", "attempt_no", "action", "status", "config_key", "config_etag",
              "operator", "release_task_id", "trace_id", "request_id", "error_code", "error_message")
    return {"count": db.scalar(select(func.count()).select_from(q.subquery())),
            "limit": limit, "offset": offset,
            "items": [{**{key: getattr(row, key) for key in fields}, "created_at": dt_iso(row.created_at)} for row in rows]}
