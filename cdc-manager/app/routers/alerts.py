from __future__ import annotations

from typing import Literal

from fastapi import APIRouter, Depends, Query
from sqlalchemy import String, cast, func, or_, select
from sqlalchemy.orm import Session

from app.auth import CurrentUser, require_user
from app.db import get_db
from app.http_errors import http_from_exc
from app.models import CdcAlert
from app.serialize import dt_iso, parse_utc_naive, require_ts_order

router = APIRouter(prefix="/api/v1/alerts", tags=["alerts"])

AlertLevel = Literal["info", "warning", "critical"]
AlertDeliveryStatus = Literal["pending", "sent", "skipped", "failed"]


def _alert_out(row: CdcAlert) -> dict[str, object]:
    return {
        "id": row.id,
        "source": row.source,
        "level": row.level,
        "title": row.title,
        "message": row.message,
        "extra_json": row.extra_json,
        "delivery_status": row.delivery_status,
        "delivery_error": row.delivery_error,
        "created_at": dt_iso(row.created_at),
        "delivered_at": dt_iso(row.delivered_at),
    }


@router.get("")
def list_alerts(
    keyword: str | None = Query(None, max_length=256),
    level: AlertLevel | None = Query(None),
    delivery_status: AlertDeliveryStatus | None = Query(None),
    start_at: str | None = Query(None),
    end_at: str | None = Query(None),
    limit: int = Query(20, ge=1, le=200),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        start = parse_utc_naive(start_at)
        end = parse_utc_naive(end_at)
        require_ts_order(start, end)

        filters = []
        normalized_keyword = (keyword or "").strip()
        if normalized_keyword:
            pattern = f"%{normalized_keyword}%"
            filters.append(
                or_(
                    CdcAlert.title.ilike(pattern),
                    CdcAlert.message.ilike(pattern),
                    CdcAlert.source.ilike(pattern),
                    cast(CdcAlert.extra_json, String).ilike(pattern),
                )
            )
        if level:
            filters.append(CdcAlert.level == level)
        if delivery_status:
            filters.append(CdcAlert.delivery_status == delivery_status)
        if start:
            filters.append(CdcAlert.created_at >= start)
        if end:
            filters.append(CdcAlert.created_at <= end)

        data_query = select(CdcAlert)
        count_query = select(func.count()).select_from(CdcAlert)
        if filters:
            data_query = data_query.where(*filters)
            count_query = count_query.where(*filters)

        total = int(db.scalar(count_query) or 0)
        rows = db.scalars(
            data_query.order_by(CdcAlert.created_at.desc(), CdcAlert.id.desc())
            .offset(offset)
            .limit(limit)
        ).all()
    except Exception as exc:
        raise http_from_exc(exc) from exc

    items = [_alert_out(row) for row in rows]
    return {
        "count": len(items),
        "total": total,
        "limit": limit,
        "offset": offset,
        "items": items,
    }


@router.get("/{alert_id}")
def get_alert(
    alert_id: int,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        row = db.get(CdcAlert, alert_id)
        if row is None:
            raise KeyError(f"alert not found: {alert_id}")
        return _alert_out(row)
    except Exception as exc:
        raise http_from_exc(exc) from exc
