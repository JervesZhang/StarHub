from __future__ import annotations

import hashlib
import json
import logging
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator

from fastapi import HTTPException, Request
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from starlette.concurrency import run_in_threadpool

from app.crypto import decrypt_secret, encrypt_secret
from app.models import CdcApprovalRequest
from app.redact import REDACTED_PLACEHOLDER, is_secret_key
from app.services.alert import LEVEL_INFO, notify
from app.services.resources import RESOURCE_BY_KEY, effective_permissions, match_action, match_read_access

_MUTATING_METHODS = {"POST", "PUT", "PATCH", "DELETE"}
_EXEMPT_PREFIXES = ("/api/v1/auth/",)
_EXEMPT_PATHS = {"/api/v1/permissions/me"}
_execution_actor: ContextVar[str | None] = ContextVar("approval_execution_actor", default=None)
LOG = logging.getLogger("star-hub-manager.approvals")


def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def approval_execution_actor() -> str | None:
    return _execution_actor.get()


@contextmanager
def approval_execution(actor: str) -> Iterator[None]:
    token = _execution_actor.set(actor)
    try:
        yield
    finally:
        _execution_actor.reset(token)


def operation_label(method: str, path: str) -> str:
    resource = match_action(method, path)
    return resource.name if resource is not None else f"{method.upper()} 变更操作"


def target_label(path: str) -> str:
    prefix = "/api/v1/"
    return path[len(prefix) :] if path.startswith(prefix) else path


def _notify_approval_requested(
    *,
    approval_id: int,
    requester: str,
    requester_display: str | None,
    operation: str,
    target: str,
    request_method: str,
    request_path: str,
    resource_key: str | None,
) -> None:
    """Notify administrators after a new approval request is committed."""
    try:
        display = (requester_display or "").strip()
        requester_label = (
            f"{display}（{requester}）" if display and display != requester else requester
        )
        notify(
            "新的操作审批申请",
            "\n".join(
                (
                    f"审批单：#{approval_id}",
                    f"申请人：{requester_label}",
                    f"操作：{operation}",
                    f"目标：{target}",
                )
            ),
            level=LEVEL_INFO,
            extra={
                "approval_id": approval_id,
                "request_method": request_method,
                "request_path": request_path,
                "requester": requester,
                "resource_key": resource_key,
            },
        )
    except Exception:  # noqa: BLE001 - 通知故障不得影响审批单创建
        LOG.exception("approval notification failed: approval_id=%s", approval_id)


def _redact(value: Any, key: str = "") -> Any:
    if key and is_secret_key(key):
        return REDACTED_PLACEHOLDER
    if isinstance(value, dict):
        return {str(k): _redact(v, str(k)) for k, v in value.items()}
    if isinstance(value, list):
        return [_redact(v) for v in value]
    return value


def decode_request_body(row: CdcApprovalRequest) -> bytes:
    if not row.request_body_encrypted:
        return b""
    raw = decrypt_secret(row.request_body_encrypted) or ""
    return raw.encode("utf-8")


def request_body_preview(row: CdcApprovalRequest) -> Any:
    raw = decode_request_body(row)
    if not raw:
        return None
    try:
        return _redact(json.loads(raw.decode("utf-8")))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return "<非 JSON 请求体>"


def approval_payload(row: CdcApprovalRequest) -> dict[str, Any]:
    return {
        "id": row.id,
        "status": row.status,
        "operation": row.operation,
        "resource_key": row.resource_key,
        "target": row.target,
        "requester": row.requester,
        "requester_display": row.requester_display,
        "reviewer": row.reviewer,
        "review_comment": row.review_comment,
        "request_method": row.request_method,
        "request_path": row.request_path,
        "query_string": row.query_string or "",
        "request_body": request_body_preview(row),
        "result": row.result_json,
        "error_message": row.error_message,
        "requested_at": row.requested_at.isoformat() + "Z" if row.requested_at else None,
        "reviewed_at": row.reviewed_at.isoformat() + "Z" if row.reviewed_at else None,
        "executed_at": row.executed_at.isoformat() + "Z" if row.executed_at else None,
    }


def _fingerprint(username: str, method: str, path: str, query: str, body: bytes) -> str:
    raw = b"\0".join(
        [username.encode(), method.encode(), path.encode(), query.encode(), body]
    )
    return hashlib.sha256(raw).hexdigest()


_COMPOSITE_ODS_ACTIONS = {
    "action.onboard.create",
    "action.onboard.enable",
    "action.onboard.tables",
}


def request_action_resources(resource: Any, body: bytes) -> list[Any]:
    resources = [resource]
    if resource.key not in _COMPOSITE_ODS_ACTIONS or not body:
        return resources
    try:
        payload = json.loads(body)
    except (TypeError, ValueError):
        return resources
    if isinstance(payload, dict) and payload.get("ods_tables"):
        resources.append(RESOURCE_BY_KEY["action.dwd.create"])
    return resources


def _persist_approval_request(
    db: Session,
    *,
    user: Any,
    method: str,
    path: str,
    query: str,
    body: bytes,
    fingerprint: str,
    resource: Any,
    action_resources: list[Any],
) -> tuple[int, bool, dict[str, Any] | None]:
    try:
        existing = db.scalar(
            select(CdcApprovalRequest)
            .where(
                CdcApprovalRequest.pending_key == fingerprint,
                CdcApprovalRequest.status.in_(("pending", "executing")),
            )
            .order_by(CdcApprovalRequest.id.desc())
            .limit(1)
        )
        if existing is not None:
            approval_id = existing.id
            db.commit()
            return approval_id, True, None

        row = CdcApprovalRequest(
            status="pending",
            operation=" + ".join(item.name for item in action_resources),
            resource_key=resource.key if resource is not None else None,
            target=target_label(path),
            requester=user.username,
            requester_display=user.display_name,
            request_method=method,
            request_path=path,
            query_string=query,
            request_body_encrypted=encrypt_secret(body.decode("utf-8")) if body else None,
            fingerprint=fingerprint,
            pending_key=fingerprint,
            requested_at=utcnow(),
        )
        db.add(row)
        try:
            db.flush()
            notification = {
                "approval_id": row.id,
                "requester": row.requester,
                "requester_display": row.requester_display,
                "operation": row.operation,
                "target": row.target,
                "request_method": row.request_method,
                "request_path": row.request_path,
                "resource_key": row.resource_key,
            }
            approval_id = row.id
            db.commit()
            return approval_id, False, notification
        except IntegrityError:
            # The unique pending_key closes the race between the lookup above and
            # concurrent inserts of the same request.
            db.rollback()
            existing = db.scalar(
                select(CdcApprovalRequest).where(
                    CdcApprovalRequest.pending_key == fingerprint,
                    CdcApprovalRequest.status.in_(("pending", "executing")),
                )
            )
            if existing is None:
                raise
            approval_id = existing.id
            db.commit()
            return approval_id, True, None
    except Exception:
        db.rollback()
        raise


def _load_permissions(db: Session, role: str) -> dict[str, dict[str, Any]]:
    try:
        return effective_permissions(db, role)
    finally:
        # Keep checkout and release on the same worker; the request Session is
        # reused later, but no live DBAPI connection crosses worker threads.
        db.rollback()


async def submit_if_required(request: Request, db: Session, user: Any) -> None:
    method = request.method.upper()
    path = request.url.path
    if (
        user.is_admin
        or path in _EXEMPT_PATHS
        or any(path.startswith(prefix) for prefix in _EXEMPT_PREFIXES)
    ):
        return

    replaying_approval = approval_execution_actor() is not None
    permissions = await run_in_threadpool(
        _load_permissions, db, getattr(user, "role", "user")
    )
    access_keys = match_read_access(method, path)
    if access_keys and not any(permissions.get(key, {}).get("visible", False) for key in access_keys):
        raise HTTPException(status_code=403, detail="resource is not visible for current role")

    resource = match_action(method, path)
    body = b""
    action_resources: list[Any] = []
    if resource is not None:
        if method in _MUTATING_METHODS:
            body = await request.body()
        action_resources = request_action_resources(resource, body)
        action_permissions = [permissions.get(item.key) for item in action_resources]
        if any(permission is None or not permission["visible"] for permission in action_permissions):
            raise HTTPException(status_code=403, detail="resource is not visible for current role")
        if (
            method not in _MUTATING_METHODS
            or replaying_approval
            or not any(permission and permission["requires_approval"] for permission in action_permissions)
        ):
            return
    elif method in _MUTATING_METHODS:
        raise HTTPException(
            status_code=403,
            detail="operation is not registered as an approval resource",
        )
    else:
        return

    query = request.url.query or ""
    fingerprint = _fingerprint(user.username, method, path, query, body)
    approval_id, duplicated, notification = await run_in_threadpool(
        _persist_approval_request,
        db,
        user=user,
        method=method,
        path=path,
        query=query,
        body=body,
        fingerprint=fingerprint,
        resource=resource,
        action_resources=action_resources,
    )
    if notification is not None:
        await run_in_threadpool(_notify_approval_requested, **notification)

    raise HTTPException(
        status_code=202,
        detail={
            "code": "approval_required",
            "message": "变更申请已提交，待系统管理员审批后执行",
            "approval_id": approval_id,
            "duplicated": duplicated,
        },
    )


def refresh_approval_execution_lease(
    db: Session, approval_id: int, execution_token: str
) -> bool:
    """Refresh the lease only for the worker that owns this execution token."""
    result = db.execute(
        update(CdcApprovalRequest)
        .where(
            CdcApprovalRequest.id == approval_id,
            CdcApprovalRequest.status == "executing",
            CdcApprovalRequest.execution_token == execution_token,
        )
        .values(execution_heartbeat_at=utcnow())
        .execution_options(synchronize_session=False)
    )
    if result.rowcount == 1:
        db.commit()
        return True
    db.rollback()
    return False


def recover_stale_approval_executions(
    db: Session,
    timeout_seconds: int,
    approval_id: int | None = None,
) -> int:
    cutoff = utcnow() - timedelta(seconds=max(1, timeout_seconds))
    lease_activity_at = func.coalesce(
        CdcApprovalRequest.execution_heartbeat_at,
        CdcApprovalRequest.reviewed_at,
    )
    conditions = [
        CdcApprovalRequest.status == "executing",
        CdcApprovalRequest.reviewed_at.is_not(None),
        lease_activity_at <= cutoff,
    ]
    if approval_id is not None:
        conditions.append(CdcApprovalRequest.id == approval_id)
    result = db.execute(
        update(CdcApprovalRequest)
        .where(*conditions)
        .values(
            status="failed",
            execution_token=None,
            execution_heartbeat_at=None,
            executed_at=utcnow(),
            pending_key=None,
            error_message=(
                "execution lease expired; verify downstream state before retry"
            ),
        )
        .execution_options(synchronize_session=False)
    )
    if result.rowcount:
        db.commit()
    else:
        db.rollback()
    return int(result.rowcount or 0)
