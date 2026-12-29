"""Durable queue consumer. All instances share one DB advisory release lock.

Serializing releases also protects instance-wide DAGs and their S3 current pointers.
The dedicated lock connection spans business commits; no process-local-only lock on MySQL.
"""
from __future__ import annotations

import hashlib
import logging
import threading
import uuid
from contextlib import contextmanager

from sqlalchemy import text

from app.audit_context import audit_scope
from app.config import get_settings
from app.db import session_factory
from app.services import dag_release
from app.services.dag_release_tasks import (
    LeaseLost, claim_next_task, fail_task, get_task, recover_expired_tasks, renew_lease,
)

LOG = logging.getLogger("star-hub-manager.release-worker")
_LOCAL_LOCK = threading.Lock()


@contextmanager
def release_lock(factory):
    engine = factory.kw["bind"]
    if engine.dialect.name == "sqlite":
        acquired = _LOCAL_LOCK.acquire(blocking=False)
        try:
            yield (lambda: True) if acquired else None
        finally:
            if acquired:
                _LOCAL_LOCK.release()
        return
    if engine.dialect.name != "mysql":
        raise RuntimeError("release worker requires MySQL advisory locking")
    key = "starhub-release:" + hashlib.sha256(str(engine.url.database).encode()).hexdigest()[:40]
    with engine.connect() as conn:
        acquired = conn.scalar(text("SELECT GET_LOCK(:key, 0)"), {"key": key}) == 1
        try:
            def owns_lock():
                # Connection loss releases GET_LOCK; a live task lease alone is insufficient.
                return conn.scalar(text("SELECT IS_USED_LOCK(:key) = CONNECTION_ID()"), {"key": key}) == 1
            yield owns_lock if acquired else None
        finally:
            if acquired:
                conn.execute(text("SELECT RELEASE_LOCK(:key)"), {"key": key})


def process_pending_tasks_once(limit: int | None = None) -> int:
    settings = get_settings()
    factory = session_factory()
    processed = 0
    with release_lock(factory) as acquired:
        if not acquired:
            return 0
        with factory() as db:
            recover_expired_tasks(db)
            db.commit()
        for _ in range(limit if limit is not None else settings.release_worker_batch_size):
            owner = uuid.uuid4().hex
            with factory() as db:
                task = claim_next_task(db, worker_id=owner, lease_seconds=settings.release_worker_lease_sec)
                if task is None:
                    break
                task_id = task.id
                ctx = dict(task.audit_context_json or {})
                ctx.update(trace_id=task.trace_id or uuid.uuid4().hex,
                           request_id=task.request_id or uuid.uuid4().hex,
                           release_task_id=task.id, approval_id=task.approval_id,
                           job_id=task.job_id, dag_id=task.dag_id,
                           operator=task.operator, caller_type="worker")
                db.commit()
            stop, lost = threading.Event(), threading.Event()

            def heartbeat(task_id=task_id, owner=owner, stop=stop, lost=lost):
                while not stop.wait(max(1, settings.release_worker_lease_sec / 3)):
                    try:
                        with factory() as hb:
                            row = get_task(hb, task_id)
                            if not renew_lease(hb, row, worker_id=owner,
                                               lease_seconds=settings.release_worker_lease_sec):
                                lost.set()
                                return
                            hb.commit()
                    except Exception:
                        LOG.exception("release lease renewal failed task=%s", task_id)
                        lost.set()
                        return

            def check_lease():
                if not acquired():
                    lost.set()
                if lost.is_set():
                    raise LeaseLost("release worker lost its lease")
                # Revalidate ownership before each external side effect, not just on heartbeat.
                with factory() as guard:
                    row = get_task(guard, task_id)
                    from app.tz import now_utc_naive
                    if (row.status != "running" or row.lease_owner != owner or
                            not row.lease_expires_at or row.lease_expires_at <= now_utc_naive()):
                        lost.set()
                        raise LeaseLost("release worker lost its lease")

            thread = threading.Thread(target=heartbeat, name=f"release-lease-{task_id}", daemon=True)
            thread.start()
            try:
                with audit_scope(**ctx), factory() as db:
                    db.info["release_lease_owner"] = owner
                    try:
                        dag_release.process_task(db, task_id, check_lease=check_lease)
                    except LeaseLost:
                        db.rollback()
                        LOG.warning("stopped stale release worker task=%s", task_id)
                        continue
                    except Exception:
                        # process_task records retry/failure state. Do NOT roll that state back.
                        if db.is_active:
                            db.commit()
                        else:
                            db.rollback()
                            with factory() as recovery:
                                row = get_task(recovery, task_id)
                                if row.status == "running" and row.lease_owner == owner:
                                    recovery.info["release_lease_owner"] = owner
                                    fail_task(recovery, row, error_code="DatabaseError",
                                              error_message="release transaction failed")
                                    recovery.commit()
                        LOG.exception("release task failed task=%s", task_id)
                    else:
                        db.commit()
                processed += 1
            finally:
                stop.set()
                thread.join(timeout=5)
    return processed
