"""分级分类标注。完成后进入接入审批。"""

from __future__ import annotations

from typing import Any
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models import CdcApprovalRequest, HubClassifyTask, HubJob
from app.serialize import dt_iso
from app.soft_delete import not_deleted
from app.tz import now_utc_naive

LEVELS = frozenset({"L1", "L2", "L3", "L4", "L5"})


def task_out(row: HubClassifyTask, job: HubJob | None = None) -> dict[str, Any]:
    cols = list(row.columns_json or [])
    labeled = sum(1 for c in cols if c.get("level") in LEVELS)
    return {
        "task_id": row.task_id,
        "job_id": row.job_id,
        "job_name": job.job_name if job else row.job_id,
        "ingest_type": job.ingest_type if job else "",
        "table_name": row.table_name,
        "table_level": row.table_level,
        "columns": cols,
        "labeled_columns": labeled,
        "column_count": len(cols),
        "status": row.status,
        "lifecycle": job.lifecycle if job else "",
        "updated_at": dt_iso(row.updated_at),
    }


def create_tasks_for_job(db: Session, job: HubJob, tables: list[dict[str, Any]]) -> None:
    now = now_utc_naive()
    for item in tables:
        name = item.get("table_name") or item.get("name") or job.table_name or job.job_name
        cols = []
        for col in item.get("columns") or []:
            cols.append(
                {
                    "name": col.get("name") or col.get("out_name"),
                    "type": col.get("type") or col.get("out_type") or "",
                    "level": None,
                }
            )
        db.add(
            HubClassifyTask(
                task_id=uuid4().hex,
                job_id=job.job_id,
                table_name=str(name),
                table_level=None,
                columns_json=cols,
                status="pending",
                created_at=now,
                updated_at=now,
            )
        )
    db.flush()


def list_tasks(
    db: Session,
    *,
    job_id: str | None = None,
    ingest_type: str | None = None,
    status: str | None = None,
) -> list[dict[str, Any]]:
    jobs = {
        j.job_id: j
        for j in db.scalars(select(HubJob).where(not_deleted(HubJob))).all()
    }
    rows = db.scalars(select(HubClassifyTask).order_by(HubClassifyTask.updated_at.desc())).all()
    out = []
    for row in rows:
        job = jobs.get(row.job_id)
        if job_id and row.job_id != job_id:
            continue
        if ingest_type and (job is None or job.ingest_type != ingest_type):
            continue
        if status and row.status != status:
            continue
        if row.status == "done" and job and job.lifecycle not in ("pending_classify", "pending_approval"):
            continue
        out.append(task_out(row, job))
    return out


def get_task(db: Session, task_id: str) -> dict[str, Any]:
    row = db.scalar(select(HubClassifyTask).where(HubClassifyTask.task_id == task_id))
    if row is None:
        raise KeyError(f"classify task not found: {task_id}")
    job = db.scalar(select(HubJob).where(HubJob.job_id == row.job_id))
    return task_out(row, job)


def save_task(db: Session, task_id: str, body: dict[str, Any]) -> dict[str, Any]:
    row = db.scalar(select(HubClassifyTask).where(HubClassifyTask.task_id == task_id))
    if row is None:
        raise KeyError(f"classify task not found: {task_id}")
    if body.get("table_level"):
        level = str(body["table_level"]).upper()
        if level not in LEVELS:
            raise ValueError("table_level must be L1-L5")
        row.table_level = level
    if body.get("columns") is not None:
        cols = []
        for col in body["columns"]:
            level = col.get("level")
            if level:
                level = str(level).upper()
                if level not in LEVELS:
                    raise ValueError("column level must be L1-L5")
            cols.append({"name": col.get("name"), "type": col.get("type") or "", "level": level})
        row.columns_json = cols
    labeled = row.table_level in LEVELS and all(
        (c.get("level") in LEVELS) for c in (row.columns_json or [])
    )
    partial = row.table_level in LEVELS or any(
        c.get("level") in LEVELS for c in (row.columns_json or [])
    )
    row.status = "done" if labeled else ("partial" if partial else "pending")
    row.updated_at = now_utc_naive()
    db.flush()
    job = db.scalar(select(HubJob).where(HubJob.job_id == row.job_id))
    return task_out(row, job)


def submit_task(db: Session, task_id: str, requester: str, requester_display: str) -> dict[str, Any]:
    payload = save_task(db, task_id, {})
    row = db.scalar(select(HubClassifyTask).where(HubClassifyTask.task_id == task_id))
    if row is None:
        raise KeyError(f"classify task not found: {task_id}")
    if row.table_level not in LEVELS:
        raise ValueError("table_level required")
    for col in row.columns_json or []:
        if col.get("level") not in LEVELS:
            raise ValueError(f"column level required: {col.get('name')}")
    row.status = "done"
    row.updated_at = now_utc_naive()
    job = db.scalar(select(HubJob).where(HubJob.job_id == row.job_id, not_deleted(HubJob)))
    if job is None:
        raise KeyError(f"job not found: {row.job_id}")
    pending = db.scalars(
        select(HubClassifyTask).where(
            HubClassifyTask.job_id == job.job_id, HubClassifyTask.status != "done"
        )
    ).all()
    if not pending:
        job.lifecycle = "pending_approval"
        job.updated_at = now_utc_naive()
        _ensure_ingest_approval(db, job, requester, requester_display)
    db.flush()
    return task_out(row, job)


def _ensure_ingest_approval(
    db: Session, job: HubJob, requester: str, requester_display: str
) -> None:
    path = f"/api/v1/jobs/{job.job_id}/publish"
    existing = db.scalar(
        select(CdcApprovalRequest).where(
            CdcApprovalRequest.request_path == path,
            CdcApprovalRequest.status.in_(("pending", "executing")),
        )
    )
    if existing is not None:
        return
    now = now_utc_naive()
    db.add(
        CdcApprovalRequest(
            status="pending",
            operation="接入发布",
            resource_key="action.job.publish",
            target=job.job_id,
            requester=requester,
            requester_display=requester_display,
            request_method="POST",
            request_path=path,
            query_string="",
            fingerprint=f"ingest:{job.job_id}",
            pending_key=f"ingest:{job.job_id}",
            requested_at=now,
        )
    )


def reject_job(db: Session, job_id: str) -> None:
    """审批驳回：回到待标注，保留已填分级。"""
    job = db.scalar(select(HubJob).where(HubJob.job_id == job_id, not_deleted(HubJob)))
    if job is None:
        return
    job.lifecycle = "pending_classify"
    job.enabled = 0
    job.updated_at = now_utc_naive()
    for task in db.scalars(select(HubClassifyTask).where(HubClassifyTask.job_id == job_id)).all():
        if task.status == "done":
            task.status = "partial" if task.table_level else "pending"
            task.updated_at = now_utc_naive()
    db.flush()
