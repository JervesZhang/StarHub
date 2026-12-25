"""湖仓引擎配置读写。Token 只写不读。"""

from __future__ import annotations

from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.auth import current_operator
from app.exceptions import DependencyNotConfigured
from app.models import HubSqlEngine
from app.serialize import dt_iso
from app.services import databricks_client
from app.tz import now_utc_naive

ENGINE_TYPE = "databricks_warehouse"


def _row(db: Session) -> HubSqlEngine | None:
    return db.scalar(select(HubSqlEngine).order_by(HubSqlEngine.id.asc()).limit(1))


def engine_dict(db: Session) -> dict[str, Any] | None:
    row = _row(db)
    if row is None or not row.workspace_url or not row.warehouse_id or not row.token:
        return None
    return {
        "engine_type": row.engine_type,
        "workspace_url": row.workspace_url,
        "warehouse_id": row.warehouse_id,
        "token": row.token,
    }


def get_engine(db: Session) -> dict[str, Any]:
    row = _row(db)
    if row is None:
        return {
            "engine_type": ENGINE_TYPE,
            "workspace_url": "",
            "warehouse_id": "",
            "token": "",
            "configured": False,
            "updated_at": None,
        }
    return {
        "engine_type": row.engine_type,
        "workspace_url": row.workspace_url,
        "warehouse_id": row.warehouse_id,
        "token": "***" if row.token else "",
        "configured": bool(row.workspace_url and row.warehouse_id and row.token),
        "updated_by": row.updated_by,
        "updated_at": dt_iso(row.updated_at),
    }


def save_engine(db: Session, body: dict[str, Any]) -> dict[str, Any]:
    engine_type = (body.get("engine_type") or ENGINE_TYPE).strip()
    if engine_type != ENGINE_TYPE:
        raise ValueError("engine_type must be databricks_warehouse")
    workspace_url = (body.get("workspace_url") or "").strip()
    warehouse_id = (body.get("warehouse_id") or "").strip()
    if not workspace_url or not warehouse_id:
        raise ValueError("workspace_url and warehouse_id required")
    token = body.get("token")
    now = now_utc_naive()
    row = _row(db)
    if row is None:
        if not token or token == "***":
            raise ValueError("token required")
        row = HubSqlEngine(
            engine_type=engine_type,
            workspace_url=workspace_url,
            warehouse_id=warehouse_id,
            token=token,
            updated_by=current_operator(),
            updated_at=now,
        )
        db.add(row)
    else:
        row.engine_type = engine_type
        row.workspace_url = workspace_url
        row.warehouse_id = warehouse_id
        if token and token != "***":
            row.token = token
        row.updated_by = current_operator()
        row.updated_at = now
    db.flush()
    return get_engine(db)


def require_engine(db: Session) -> dict[str, Any]:
    cfg = engine_dict(db)
    if cfg is None:
        raise DependencyNotConfigured("SQL engine is not configured")
    return cfg


def probe_engine(db: Session) -> dict[str, Any]:
    cfg = require_engine(db)
    return databricks_client.probe(cfg)
