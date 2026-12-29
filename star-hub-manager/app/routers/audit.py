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


def _unified_audit(db, model, filters, from_ts, to_ts, limit, offset):
    start, end = parse_utc_naive(from_ts), parse_utc_naive(to_ts)
    query = select(model)
    for field, value in filters.items():
        if value is not None:
            query = query.where(getattr(model, field) == value)
    if start:
        query = query.where(model.created_at >= start)
    if end:
        query = query.where(model.created_at <= end)
    count = int(db.scalar(select(func.count()).select_from(query.subquery())) or 0)
    rows = db.scalars(query.order_by(model.id.desc()).limit(limit).offset(offset)).all()
    from datetime import datetime
    return {"count": count, "limit": limit, "offset": offset, "items": [
        {column.name: dt_iso(value) if isinstance(value := getattr(row, column.name), datetime) else value
         for column in model.__table__.columns} for row in rows]}


@router.get("/api")
def list_api_audit(trace_id: str | None = None, request_id: str | None = None,
                   operator: str | None = None, job_id: str | None = None,
                   approval_id: int | None = None, result: str | None = None,
                   from_ts: str | None = Query(None, alias="from"),
                   to_ts: str | None = Query(None, alias="to"),
                   limit: int = Query(100, ge=1, le=1000), offset: int = Query(0, ge=0),
                   db: Session = Depends(get_db), _user: CurrentUser = Depends(require_user)):
    from app.models import HubApiAuditLog
    try:
        return _unified_audit(db, HubApiAuditLog, dict(trace_id=trace_id, request_id=request_id,
                              operator=operator, job_id=job_id, approval_id=approval_id, result=result),
                              from_ts, to_ts, limit, offset)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/component-calls")
def list_component_calls(trace_id: str | None = None, request_id: str | None = None,
                          release_task_id: int | None = None, component_type: str | None = None,
                          job_id: str | None = None, dag_id: str | None = None,
                          success: bool | None = None, external_request_id: str | None = None,
                          from_ts: str | None = Query(None, alias="from"),
                          to_ts: str | None = Query(None, alias="to"),
                          limit: int = Query(100, ge=1, le=1000), offset: int = Query(0, ge=0),
                          db: Session = Depends(get_db), _user: CurrentUser = Depends(require_user)):
    from app.models import HubComponentCallLog
    try:
        return _unified_audit(db, HubComponentCallLog, dict(trace_id=trace_id, request_id=request_id,
            release_task_id=release_task_id, component_type=component_type, job_id=job_id,
            dag_id=dag_id, success=success, external_request_id=external_request_id),
            from_ts, to_ts, limit, offset)
    except Exception as exc:
        raise http_from_exc(exc) from exc
