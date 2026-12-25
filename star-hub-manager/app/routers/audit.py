from fastapi import APIRouter, Depends, Query
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.auth import CurrentUser, require_user
from app.db import get_db
from app.http_errors import http_from_exc
from app.models import CdcAuditLog
from app.serialize import dt_iso, parse_utc_naive
from app.services.user_display import attach_user_display_names

router = APIRouter(prefix="/api/v1/audit", tags=["audit"])


@router.get("")
def list_audit(
    action: str | None = Query(None),
    target: str | None = Query(None),
    operator: str | None = Query(None),
    from_ts: str | None = Query(None, alias="from"),
    to_ts: str | None = Query(None, alias="to"),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        start = parse_utc_naive(from_ts)
        end = parse_utc_naive(to_ts)
        q = select(CdcAuditLog)
        count_q = select(func.count()).select_from(CdcAuditLog)
        if action:
            q = q.where(CdcAuditLog.action == action)
            count_q = count_q.where(CdcAuditLog.action == action)
        if target:
            q = q.where(CdcAuditLog.target.contains(target))
            count_q = count_q.where(CdcAuditLog.target.contains(target))
        if operator:
            q = q.where(CdcAuditLog.operator == operator)
            count_q = count_q.where(CdcAuditLog.operator == operator)
        if start:
            q = q.where(CdcAuditLog.created_at >= start)
            count_q = count_q.where(CdcAuditLog.created_at >= start)
        if end:
            q = q.where(CdcAuditLog.created_at <= end)
            count_q = count_q.where(CdcAuditLog.created_at <= end)
        total = int(db.scalar(count_q) or 0)
        q = q.order_by(CdcAuditLog.id.desc()).offset(offset).limit(limit)
        rows = db.scalars(q).all()
    except Exception as exc:
        raise http_from_exc(exc) from exc
    items = [
        {
            "id": r.id,
            "action": r.action,
            "target": r.target,
            "operator": r.operator,
            "detail": r.detail_json,
            "created_at": dt_iso(r.created_at),
        }
        for r in rows
    ]
    attach_user_display_names(db, items, ("operator",))
    return {
        "count": total,
        "limit": limit,
        "offset": offset,
        "items": items,
    }
