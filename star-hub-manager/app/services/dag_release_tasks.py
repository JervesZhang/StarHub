from __future__ import annotations

from datetime import timedelta
import hashlib
from typing import Any

from sqlalchemy import func, or_, select, update
from sqlalchemy.orm import Session
from sqlalchemy.exc import IntegrityError

from app.exceptions import AirflowError, ConflictError, DatabricksError, DependencyNotConfigured, S3Error
from app.audit_context import context
from app.config import get_settings
from app.connect_client import ConnectError
from app.models import HubJob, HubReleaseTask
from app.serialize import dt_iso
from app.tz import now_utc_naive

_ACTIVE_TASK_STATUSES = ("pending", "running", "retry_wait")
_RETRYABLE_EXCEPTIONS = (AirflowError, S3Error, DatabricksError, ConnectError, TimeoutError)
_NON_RETRYABLE_EXCEPTIONS = (DependencyNotConfigured, ValueError, KeyError)
_DEFAULT_PRIORITY = {
    "disable_job": 50,
    "publish_job": 100,
    "enable_job": 110,
    "update_schedule": 120,
    "sync_job": 200,
    "reconcile_dag": 220,
}


class LeaseLost(RuntimeError):
    """A stale worker must not acknowledge or mutate a new execution."""


def _assert_owner(db: Session, row: HubReleaseTask) -> None:
    owner = db.info.get("release_lease_owner")
    if owner is None:
        return
    current = db.execute(select(HubReleaseTask.status, HubReleaseTask.lease_owner,
                                HubReleaseTask.lease_expires_at)
                         .where(HubReleaseTask.id == row.id).with_for_update()).one_or_none()
    if (current is None or current.status != "running" or current.lease_owner != owner
            or current.lease_expires_at is None or current.lease_expires_at <= now_utc_naive()):
        raise LeaseLost("release task lease is no longer owned by this worker")


def task_out(row: HubReleaseTask) -> dict[str, Any]:
    return {
        "id": row.id,
        "trace_id": row.trace_id,
        "request_id": row.request_id,
        "task_type": row.task_type,
        "resource_type": row.resource_type,
        "job_id": row.job_id,
        "dag_id": row.dag_id,
        "status": row.status,
        "attempt_count": row.attempt_count,
        "max_attempts": row.max_attempts,
        "priority": row.priority,
        "operator": row.operator,
        "approval_id": row.approval_id,
        "payload": row.payload_json,
        "result": row.result_json,
        "error_code": row.error_code,
        "error_message": row.error_message,
        "next_run_at": dt_iso(row.next_run_at),
        "lease_owner": row.lease_owner,
        "lease_expires_at": dt_iso(row.lease_expires_at),
        "started_at": dt_iso(row.started_at),
        "finished_at": dt_iso(row.finished_at),
        "created_at": dt_iso(row.created_at),
        "updated_at": dt_iso(row.updated_at),
    }


def list_tasks(
    db: Session,
    *,
    job_id: str | None = None,
    dag_id: str | None = None,
    task_type: str | None = None,
    trace_id: str | None = None,
    status: str | None = None,
    limit: int = 50,
    offset: int = 0,
) -> dict[str, Any]:
    q = select(HubReleaseTask)
    count_q = select(func.count()).select_from(HubReleaseTask)
    for column, value in ((HubReleaseTask.dag_id, dag_id), (HubReleaseTask.task_type, task_type),
                          (HubReleaseTask.trace_id, trace_id)):
        if value:
            q = q.where(column == value)
            count_q = count_q.where(column == value)
    if job_id:
        q = q.where(HubReleaseTask.job_id == job_id)
        count_q = count_q.where(HubReleaseTask.job_id == job_id)
    if status:
        q = q.where(HubReleaseTask.status == status)
        count_q = count_q.where(HubReleaseTask.status == status)
    rows = db.scalars(
        q.order_by(HubReleaseTask.id.desc()).offset(offset).limit(limit)
    ).all()
    total = int(db.scalar(count_q) or 0)
    return {
        "count": total,
        "limit": limit,
        "offset": offset,
        "items": [task_out(row) for row in rows],
    }


def get_task(db: Session, task_id: int) -> HubReleaseTask:
    row = db.get(HubReleaseTask, task_id)
    if row is None:
        raise KeyError(f"release task not found: {task_id}")
    return row


def _default_dedupe_key(task_type: str, job_id: str | None, dag_id: str | None) -> str | None:
    key = f"{task_type}:job:{job_id}" if job_id else (f"{task_type}:dag:{dag_id}" if dag_id else None)
    if key and len(key) > 128:
        return f"{task_type}:{hashlib.sha256(key.encode()).hexdigest()}"
    return key


def enqueue_task(
    db: Session,
    *,
    task_type: str,
    job_id: str | None = None,
    dag_id: str | None = None,
    payload: dict[str, Any] | None = None,
    operator: str = "system",
    approval_id: int | None = None,
    dedupe_key: str | None = None,
    priority: int | None = None,
    max_attempts: int | None = None,
) -> tuple[HubReleaseTask, bool]:
    if job_id:
        # Serialize enqueue with concurrent mutations of the same desired job state.
        db.scalar(select(HubJob.id).where(HubJob.job_id == job_id).with_for_update())
    dedupe = dedupe_key or _default_dedupe_key(task_type, job_id, dag_id)
    if dedupe:
        existing = db.scalar(
            select(HubReleaseTask)
            .where(
                HubReleaseTask.dedupe_key == dedupe,
                HubReleaseTask.status.in_(_ACTIVE_TASK_STATUSES),
            )
            .order_by(HubReleaseTask.id.desc())
            .with_for_update()
        )
        if existing is not None:
            if existing.status == "running" and payload != existing.payload_json:
                raise ConflictError("release task is running; retry after it completes")
            if payload is not None:
                existing.payload_json = payload
                existing.updated_at = now_utc_naive()
                db.flush()
            return existing, False
        # Older terminal rows retained the unique key. Free it before a new attempt.
        db.execute(update(HubReleaseTask).where(
            HubReleaseTask.dedupe_key == dedupe,
            HubReleaseTask.status.not_in(_ACTIVE_TASK_STATUSES),
        ).values(dedupe_key=None))
    if job_id:
        active = db.scalar(select(HubReleaseTask.id).where(
            HubReleaseTask.job_id == job_id, HubReleaseTask.status.in_(_ACTIVE_TASK_STATUSES)).with_for_update())
        if active is not None:
            raise ConflictError(f"job already has an active release task: {active}")
    now = now_utc_naive()
    ctx = context()
    row = HubReleaseTask(
        task_type=task_type,
        resource_type="dag" if dag_id and not job_id else "job",
        job_id=job_id,
        dag_id=dag_id,
        trace_id=ctx.get("trace_id", ""),
        request_id=ctx.get("request_id", ""),
        approval_id=approval_id if approval_id is not None else ctx.get("approval_id"),
        operator=operator,
        audit_context_json={key: ctx[key] for key in (
            "operator_role", "requester", "reviewer", "parent_request_id", "caller_type"
        ) if ctx.get(key) is not None},
        dedupe_key=dedupe,
        payload_json=payload,
        status="pending",
        attempt_count=0,
        max_attempts=max_attempts or get_settings().release_worker_max_attempts,
        priority=priority if priority is not None else _DEFAULT_PRIORITY.get(task_type, 100),
        next_run_at=now,
        created_at=now,
        updated_at=now,
    )
    try:
        with db.begin_nested():
            db.add(row)
            db.flush()
    except IntegrityError as exc:
        # A concurrent caller may have won the unique dedupe key after our lookup.
        # Keep the outer business transaction usable, but do not overwrite its payload.
        raise ConflictError("a concurrent release request was accepted; refresh and retry") from exc
    return row, True


def claim_next_task(db: Session, *, worker_id: str, lease_seconds: int = 300) -> HubReleaseTask | None:
    now = now_utc_naive()
    row = db.scalar(
        select(HubReleaseTask)
        .where(
            HubReleaseTask.status.in_(("pending", "retry_wait")),
            HubReleaseTask.next_run_at <= now,
            or_(
                HubReleaseTask.lease_expires_at.is_(None),
                HubReleaseTask.lease_expires_at < now,
            ),
        )
        .order_by(
            HubReleaseTask.priority.asc(),
            HubReleaseTask.next_run_at.asc(),
            HubReleaseTask.id.asc(),
        )
        .limit(1)
        .with_for_update(skip_locked=True)
    )
    if row is None:
        return None
    row.status = "running"
    row.attempt_count = int(row.attempt_count or 0) + 1
    row.lease_owner = worker_id
    row.lease_expires_at = now + timedelta(seconds=max(1, lease_seconds))
    row.started_at = now
    row.updated_at = now
    db.flush()
    return row


def renew_lease(db: Session, row: HubReleaseTask, *, lease_seconds: int = 300,
                worker_id: str | None = None) -> bool:
    now = now_utc_naive()
    result = db.execute(update(HubReleaseTask).where(
        HubReleaseTask.id == row.id, HubReleaseTask.status == "running",
        HubReleaseTask.lease_owner == (worker_id or row.lease_owner),
        HubReleaseTask.lease_expires_at > now,
    ).values(lease_expires_at=now + timedelta(seconds=max(1, lease_seconds)), updated_at=now))
    return result.rowcount == 1


def succeed_task(db: Session, row: HubReleaseTask, result: dict[str, Any] | None = None) -> None:
    _assert_owner(db, row)
    now = now_utc_naive()
    row.status = "succeeded"
    row.dedupe_key = None
    row.result_json = result
    row.error_code = None
    row.error_message = None
    row.finished_at = now
    row.lease_owner = None
    row.lease_expires_at = None
    row.updated_at = now
    db.flush()


def fail_task(
    db: Session,
    row: HubReleaseTask,
    *,
    error_code: str,
    error_message: str,
    result: dict[str, Any] | None = None,
) -> None:
    _assert_owner(db, row)
    now = now_utc_naive()
    row.status = "failed"
    row.dedupe_key = None
    row.error_code = error_code[:64]
    row.error_message = error_message[:2048]
    if result is not None:
        row.result_json = result
    row.finished_at = now
    row.lease_owner = None
    row.lease_expires_at = None
    row.updated_at = now
    db.flush()


def retry_task(db: Session, row: HubReleaseTask, *, error_code: str, error_message: str) -> None:
    _assert_owner(db, row)
    now = now_utc_naive()
    row.status = "retry_wait"
    row.error_code = error_code[:64]
    row.error_message = error_message[:2048]
    row.next_run_at = now + timedelta(seconds=retry_delay_seconds(row.attempt_count))
    row.lease_owner = None
    row.lease_expires_at = None
    row.updated_at = now
    db.flush()


def retry_delay_seconds(attempt_count: int) -> int:
    attempt = max(1, int(attempt_count or 1))
    return min(30 * (2 ** (attempt - 1)), 900)


def is_retryable(row: HubReleaseTask, exc: Exception) -> bool:
    if isinstance(exc, _NON_RETRYABLE_EXCEPTIONS):
        return False
    if row.attempt_count >= row.max_attempts:
        return False
    return isinstance(exc, _RETRYABLE_EXCEPTIONS)


def recover_expired_tasks(db: Session) -> int:
    """Only reclaim expired executions, including older rows without a lease."""
    now = now_utc_naive()
    rows = db.scalars(select(HubReleaseTask).where(
        HubReleaseTask.status == "running",
        or_(HubReleaseTask.lease_expires_at <= now,
            (HubReleaseTask.lease_expires_at.is_(None)) &
            (HubReleaseTask.updated_at <= now - timedelta(seconds=get_settings().release_worker_lease_sec))),
    ).with_for_update(skip_locked=True)).all()
    for row in rows:
        if row.attempt_count >= row.max_attempts:
            fail_task(db, row, error_code="LeaseExpired", error_message="worker lease expired")
        else:
            retry_task(db, row, error_code="LeaseExpired", error_message="worker lease expired")
    db.flush()
    return len(rows)
