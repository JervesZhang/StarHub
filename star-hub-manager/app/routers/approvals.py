from __future__ import annotations

import asyncio
import logging
from contextlib import suppress
from dataclasses import dataclass
from typing import Any, Literal
from uuid import uuid4

import httpx
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from starlette.concurrency import run_in_threadpool

from app.queries import get_by_business_key
from app.auth import (
    CurrentUser,
    create_token,
    current_operator,
    require_admin,
    require_user,
    set_operator,
)
from app.config import get_settings
from app.db import get_db
from app.models import CdcApprovalRequest, CdcUser
from app.services import catalog
from app.services.approvals import (
    approval_execution,
    approval_payload,
    request_action_resources,
    decode_request_body,
    recover_stale_approval_executions,
    refresh_approval_execution_lease,
    utcnow,
)
from app.services.resources import effective_permissions, match_action
from app.services.user_display import attach_user_display_names

router = APIRouter(prefix="/api/v1/approvals", tags=["approvals"])
LOG = logging.getLogger("star-hub-manager.approvals")


class ReviewBody(BaseModel):
    comment: str = Field(default="", max_length=512)


def _get_request(db: Session, approval_id: int) -> CdcApprovalRequest:
    row = db.get(CdcApprovalRequest, approval_id)
    if row is None:
        raise HTTPException(status_code=404, detail="approval request not found")
    return row


def _approval_payload(db: Session, row: CdcApprovalRequest) -> dict[str, Any]:
    payload = approval_payload(row)
    return attach_user_display_names(db, [payload], ("reviewer",))[0]


def _approval_payloads(
    db: Session, rows: list[CdcApprovalRequest]
) -> list[dict[str, Any]]:
    items = [approval_payload(row) for row in rows]
    attach_user_display_names(db, items, ("reviewer",))
    return items


async def _keep_execution_lease_alive(
    bind: Any, approval_id: int, execution_token: str, timeout_seconds: int
) -> None:
    # A lease expires only after heartbeat inactivity, not after total execution
    # time. This prevents list polling from reclaiming a legitimately long-running
    # composite operation while still recovering a crashed worker.
    interval = max(0.25, min(30.0, max(1, timeout_seconds) / 3))
    while True:
        await asyncio.sleep(interval)

        def refresh() -> bool:
            with Session(bind=bind) as heartbeat_db:
                return refresh_approval_execution_lease(
                    heartbeat_db, approval_id, execution_token
                )

        try:
            active = await asyncio.to_thread(refresh)
        except Exception:
            # A transient database failure must not permanently stop the lease
            # renewer while the downstream operation is still running. Keep
            # retrying; cancellation from the outer request still propagates.
            LOG.exception("approval execution heartbeat failed: approval_id=%s", approval_id)
            continue
        if not active:
            return


def _validate_replay_authorization(db: Session, row: CdcApprovalRequest) -> None:
    resource = match_action(row.request_method, row.request_path)
    if resource is None or resource.key != row.resource_key:
        raise HTTPException(
            status_code=409,
            detail="approval resource registration has changed",
        )
    requester = get_by_business_key(db, CdcUser, row.requester)
    if requester is None or not requester.enabled:
        raise HTTPException(
            status_code=409,
            detail="approval requester is missing or disabled",
        )
    permissions = effective_permissions(db, requester.role or "user")
    action_resources = request_action_resources(resource, decode_request_body(row))
    unavailable = [
        item.key
        for item in action_resources
        if not permissions.get(item.key, {}).get("visible", False)
    ]
    if unavailable:
        if len(action_resources) == 1:
            raise HTTPException(
                status_code=409,
                detail="approval requester no longer has access to this operation",
            )
        raise HTTPException(
            status_code=409,
            detail={
                "code": "approval_requester_permission_revoked",
                "message": "approval requester no longer has access to every operation",
                "resource_keys": unavailable,
            },
        )


@router.get("")
def list_approvals(
    status: Literal["pending", "executing", "approved", "rejected", "failed"] | None = Query(None),
    requester: str | None = Query(None, max_length=64),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
    user: CurrentUser = Depends(require_user),
):
    # Make abandoned execution leases visible as retryable failures during normal
    # page refreshes. Previously recovery only ran at startup or on another approve
    # request, while the UI deliberately hides approve actions for ``executing``
    # rows, so an interrupted request could remain stuck indefinitely.
    recover_stale_approval_executions(
        db,
        get_settings().approval_execution_timeout_sec,
    )

    conditions = []
    if not user.is_admin:
        conditions.append(CdcApprovalRequest.requester == user.username)
    elif requester:
        conditions.append(CdcApprovalRequest.requester == requester.strip())
    if status:
        conditions.append(CdcApprovalRequest.status == status)
    base = select(CdcApprovalRequest).where(*conditions)
    total = db.scalar(select(func.count()).select_from(base.subquery())) or 0
    rows = db.scalars(
        base.order_by(CdcApprovalRequest.requested_at.desc(), CdcApprovalRequest.id.desc())
        .offset(offset)
        .limit(limit)
    ).all()
    return {
        "items": _approval_payloads(db, list(rows)),
        "count": len(rows),
        "total": total,
        "pending": db.scalar(
            select(func.count()).select_from(CdcApprovalRequest).where(
                CdcApprovalRequest.status == "pending",
                *( [] if user.is_admin else [CdcApprovalRequest.requester == user.username] ),
            )
        ) or 0,
    }


@router.get("/{approval_id}")
def get_approval(
    approval_id: int,
    db: Session = Depends(get_db),
    user: CurrentUser = Depends(require_user),
):
    row = _get_request(db, approval_id)
    if not user.is_admin and row.requester != user.username:
        raise HTTPException(status_code=403, detail="approval request access denied")
    return _approval_payload(db, row)


@dataclass(frozen=True)
class _ApprovalReplay:
    approval_id: int
    requester: str
    request_method: str
    url: str
    payload: bytes


def _claim_approval_execution(
    db: Session,
    approval_id: int,
    review_comment: str,
    reviewer: str,
    execution_token: str,
    timeout_seconds: int,
) -> dict[str, Any] | _ApprovalReplay:
    """Validate and claim an approval while keeping all DB work in one worker."""
    try:
        row = _get_request(db, approval_id)
        if row.status == "approved":
            return _approval_payload(db, row)
        if row.status == "executing":
            recovered = recover_stale_approval_executions(
                db,
                timeout_seconds,
                approval_id=approval_id,
            )
            if recovered:
                raise HTTPException(
                    status_code=409,
                    detail={
                        "code": "approval_execution_recovered",
                        "message": "执行租约已超时，审批单已转为执行失败；请核对下游状态后重试",
                        "approval_id": approval_id,
                        "status": "failed",
                    },
                )
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "approval_already_executing",
                    "message": "审批操作正在执行，请勿重复提交，页面将自动刷新状态",
                    "approval_id": approval_id,
                    "status": "executing",
                },
            )
        if row.status not in {"pending", "failed"}:
            raise HTTPException(status_code=409, detail=f"approval request is {row.status}")
        _validate_replay_authorization(db, row)

        reviewed_at = utcnow()
        fingerprint = row.fingerprint
        try:
            claimed = db.execute(
                update(CdcApprovalRequest)
                .where(
                    CdcApprovalRequest.id == approval_id,
                    CdcApprovalRequest.status.in_(("pending", "failed")),
                )
                .values(
                    status="executing",
                    reviewer=reviewer,
                    review_comment=review_comment or None,
                    reviewed_at=reviewed_at,
                    execution_token=execution_token,
                    execution_heartbeat_at=reviewed_at,
                    executed_at=None,
                    result_json=None,
                    pending_key=fingerprint,
                    error_message=None,
                )
                .execution_options(synchronize_session=False)
            )
        except IntegrityError as exc:
            # A failed request can be retried, but not while an equivalent request is
            # already pending or executing under the unique active fingerprint.
            db.rollback()
            active = db.scalar(
                select(CdcApprovalRequest).where(
                    CdcApprovalRequest.pending_key == fingerprint,
                    CdcApprovalRequest.status.in_(("pending", "executing")),
                    CdcApprovalRequest.id != approval_id,
                )
            )
            if active is not None:
                raise HTTPException(
                    status_code=409,
                    detail={
                        "code": "equivalent_approval_active",
                        "approval_id": active.id,
                        "status": active.status,
                    },
                ) from exc
            raise
        if claimed.rowcount != 1:
            db.rollback()
            row = _get_request(db, approval_id)
            if row.status == "approved":
                return _approval_payload(db, row)
            raise HTTPException(status_code=409, detail=f"approval request is {row.status}")
        db.commit()

        row = _get_request(db, approval_id)
        url = row.request_path
        if row.query_string:
            url = f"{url}?{row.query_string}"
        return _ApprovalReplay(
            approval_id=row.id,
            requester=row.requester,
            request_method=row.request_method,
            url=url,
            payload=decode_request_body(row),
        )
    finally:
        # The downstream ASGI call may be long-running. Never retain a checkout
        # while waiting for it, and do not move an active DBAPI connection across
        # thread-pool workers.
        if db.in_transaction():
            db.rollback()


def _complete_approval_execution(
    db: Session,
    *,
    approval_id: int,
    execution_token: str,
    reviewer: str,
    succeeded: bool,
    status_code: int,
    result: Any,
) -> dict[str, Any] | None:
    try:
        result_json = {"status_code": status_code, "body": result}
        completion = db.execute(
            update(CdcApprovalRequest)
            .where(
                CdcApprovalRequest.id == approval_id,
                CdcApprovalRequest.status == "executing",
                CdcApprovalRequest.execution_token == execution_token,
            )
            .values(
                status="approved" if succeeded else "failed",
                execution_token=None,
                execution_heartbeat_at=None,
                executed_at=utcnow(),
                result_json=result_json,
                pending_key=None,
                error_message=(
                    None if succeeded else f"HTTP {status_code}: {str(result)[:1800]}"
                ),
            )
            .execution_options(synchronize_session=False)
        )
        if completion.rowcount != 1:
            db.rollback()
            raise HTTPException(
                status_code=409,
                detail=(
                    "approval execution lease is no longer active; "
                    "verify downstream state before retrying"
                ),
            )
        db.commit()
        if not succeeded:
            return None

        # The downstream mutation has already committed in its own request.
        # Persist the terminal approval status first so an audit-log failure
        # cannot roll it back to "executing" and invite an unsafe retry.
        row = _get_request(db, approval_id)
        try:
            catalog.audit(
                db,
                "approve_operation",
                f"approval:{row.id}",
                {
                    "requester": row.requester,
                    "operation": row.operation,
                    "reviewer": reviewer,
                },
            )
            db.commit()
        except Exception:
            db.rollback()
            LOG.exception("approval audit write failed: approval_id=%s", approval_id)
        return _approval_payload(db, _get_request(db, approval_id))
    finally:
        if db.in_transaction():
            db.rollback()


def _fail_approval_execution(
    db: Session,
    *,
    approval_id: int,
    execution_token: str,
    error_message: str,
) -> bool:
    try:
        completion = db.execute(
            update(CdcApprovalRequest)
            .where(
                CdcApprovalRequest.id == approval_id,
                CdcApprovalRequest.status == "executing",
                CdcApprovalRequest.execution_token == execution_token,
            )
            .values(
                status="failed",
                execution_token=None,
                execution_heartbeat_at=None,
                executed_at=utcnow(),
                pending_key=None,
                error_message=error_message[:2048],
            )
            .execution_options(synchronize_session=False)
        )
        if completion.rowcount != 1:
            db.rollback()
            return False
        db.commit()
        return True
    finally:
        if db.in_transaction():
            db.rollback()


@router.post("/{approval_id}/approve")
async def approve_request(
    approval_id: int,
    request: Request,
    body: ReviewBody,
    db: Session = Depends(get_db),
    admin: CurrentUser = Depends(require_admin),
):
    execution_token = uuid4().hex
    timeout_seconds = get_settings().approval_execution_timeout_sec
    claimed = await run_in_threadpool(
        _claim_approval_execution,
        db,
        approval_id,
        body.comment.strip(),
        admin.username,
        execution_token,
        timeout_seconds,
    )
    if isinstance(claimed, dict):
        return claimed

    heartbeat: asyncio.Task[None] | None = None
    try:
        headers: dict[str, str] = {
            "authorization": f"Bearer {create_token(claimed.requester)}",
        }
        if claimed.payload:
            headers["content-type"] = "application/json"

        heartbeat = asyncio.create_task(
            _keep_execution_lease_alive(
                db.get_bind(),
                approval_id,
                execution_token,
                timeout_seconds,
            )
        )
        transport = httpx.ASGITransport(app=request.app)
        reviewer_operator = current_operator()
        try:
            async with httpx.AsyncClient(
                transport=transport, base_url="http://approval.local"
            ) as client:
                from app.audit_context import audit_scope, context
                with approval_execution(claimed.requester), audit_scope(
                    **{**context(), "approval_id": approval_id, "caller_type": "approval",
                       "requester": claimed.requester, "reviewer": admin.username}
                ):
                    response = await client.request(
                        claimed.request_method,
                        claimed.url,
                        content=claimed.payload or None,
                        headers=headers,
                    )
        finally:
            # The nested ASGI request runs in the same context and binds the
            # requester as operator. Restore the reviewer for the outer audit.
            set_operator(reviewer_operator)
        try:
            result: Any = response.json()
        except ValueError:
            result = response.text[:4000] if response.text else None
        awaiting_approval = isinstance(result, dict) and isinstance(result.get("detail"), dict) and result["detail"].get("code") == "approval_required"
        succeeded = 200 <= response.status_code < 300 and not awaiting_approval
        payload = await run_in_threadpool(
            _complete_approval_execution,
            db,
            approval_id=approval_id,
            execution_token=execution_token,
            reviewer=admin.username,
            succeeded=succeeded,
            status_code=response.status_code,
            result=result,
        )
        if succeeded:
            return payload
        raise HTTPException(
            status_code=502,
            detail={
                "code": "approval_execution_failed",
                "message": "审批已通过，但操作执行失败",
                "approval_id": approval_id,
                "upstream_status": response.status_code,
                "upstream_detail": result,
            },
        )
    except HTTPException:
        raise
    except asyncio.CancelledError:
        # Persist a safe terminal state instead of leaving the approval stuck in
        # ``executing`` when the client disconnects or the worker shuts down.
        await run_in_threadpool(
            _fail_approval_execution,
            db,
            approval_id=approval_id,
            execution_token=execution_token,
            error_message=(
                "approval execution was interrupted; verify downstream state before retry"
            ),
        )
        raise
    except Exception as exc:
        marked_failed = await run_in_threadpool(
            _fail_approval_execution,
            db,
            approval_id=approval_id,
            execution_token=execution_token,
            error_message=str(exc),
        )
        if not marked_failed:
            raise HTTPException(
                status_code=409,
                detail=(
                    "approval execution lease is no longer active; "
                    "verify downstream state before retrying"
                ),
            ) from exc
        raise HTTPException(
            status_code=502,
            detail={
                "code": "approval_execution_failed",
                "message": f"审批已通过，但操作执行失败：{exc}",
                "approval_id": approval_id,
            },
        ) from exc
    finally:
        if heartbeat is not None:
            heartbeat.cancel()
            with suppress(asyncio.CancelledError):
                await heartbeat


@router.post("/{approval_id}/reject")
def reject_request(
    approval_id: int,
    body: ReviewBody,
    db: Session = Depends(get_db),
    admin: CurrentUser = Depends(require_admin),
):
    row = _get_request(db, approval_id)
    if row.status != "pending":
        raise HTTPException(status_code=409, detail=f"approval request is {row.status}")

    claimed = db.execute(
        update(CdcApprovalRequest)
        .where(
            CdcApprovalRequest.id == approval_id,
            CdcApprovalRequest.status == "pending",
        )
        .values(
            status="rejected",
            reviewer=admin.username,
            review_comment=body.comment.strip() or None,
            reviewed_at=utcnow(),
            pending_key=None,
        )
        .execution_options(synchronize_session=False)
    )
    if claimed.rowcount != 1:
        db.rollback()
        row = _get_request(db, approval_id)
        raise HTTPException(status_code=409, detail=f"approval request is {row.status}")

    catalog.audit(
        db,
        "reject_operation",
        f"approval:{approval_id}",
        {"requester": row.requester, "operation": row.operation, "reviewer": admin.username},
    )
    if row.resource_key == "action.job.publish" and row.target:
        from app.services.jobs import reject_job

        reject_job(db, row.target)
    db.commit()
    return _approval_payload(db, _get_request(db, approval_id))
