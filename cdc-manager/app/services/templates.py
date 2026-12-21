"""Connector 配置模板：SoR 为 cdc_connector_template（SQL 种子初始化）。"""

from __future__ import annotations

from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.queries import get_by_business_key
from app.auth import current_operator
from app.exceptions import ConflictError
from app.models import CdcConnectorTemplate
from app.soft_delete import is_alive, mark_deleted, not_deleted, require_alive, revive
from app.templating import SYSTEM_TEMPLATE_NAMES, validate_role_placeholders
from app.redact import require_placeholder_secrets
from app.tz import now_utc_naive
from app.validate import require_ident

ALLOWED_ROLES = frozenset({"source", "source_instance", "source_init", "sink", "schema_sink"})


def _audit(db: Session, action: str, target: str, detail: dict | None = None) -> None:
    from app.services.catalog import audit

    audit(db, action, target, detail)


def list_templates(db: Session) -> list[CdcConnectorTemplate]:
    rows = list(db.scalars(select(CdcConnectorTemplate).where(not_deleted(CdcConnectorTemplate))).all())
    rows.sort(key=lambda r: (r.role, r.name))
    return rows


def get_template(db: Session, name: str) -> CdcConnectorTemplate:
    name = require_ident(name, "template")
    return require_alive(get_by_business_key(db, CdcConnectorTemplate, name), f"template not found: {name}")


def _require_role(role: str) -> str:
    role = (role or "").strip()
    if role not in ALLOWED_ROLES:
        raise ValueError(f"invalid template role: {role}")
    return role


def _require_config(config: Any, role: str) -> dict[str, Any]:
    if not isinstance(config, dict) or not config:
        raise ValueError("config is empty")
    if not str(config.get("connector.class") or "").strip():
        raise ValueError("config.connector.class required")
    cfg = dict(config)
    validate_role_placeholders(role, cfg)
    require_placeholder_secrets(cfg)
    return cfg


def create_template(db: Session, body) -> CdcConnectorTemplate:
    name = require_ident(body.name, "template")
    existing = get_by_business_key(db, CdcConnectorTemplate, name)
    if is_alive(existing):
        raise ConflictError(f"template already exists: {name}")
    role = _require_role(body.role)
    now = now_utc_naive()
    cfg = _require_config(body.config, role)
    if existing is not None:
        existing.role = role
        existing.name_pattern = (body.name_pattern or "").strip()
        existing.config_json = cfg
        existing.remark = (body.remark or "").strip()
        revive(existing, now)
        _audit(db, "create_template", name, {"role": existing.role, "restored": True})
        return existing
    row = CdcConnectorTemplate(
        name=name,
        role=role,
        name_pattern=(body.name_pattern or "").strip(),
        config_json=cfg,
        remark=(body.remark or "").strip(),
        created_by=current_operator(),
        updated_by=current_operator(),
        created_at=now,
        updated_at=now,
    )
    db.add(row)
    _audit(db, "create_template", name, {"role": row.role})
    return row


def update_template(db: Session, name: str, body) -> CdcConnectorTemplate:
    row = get_template(db, name)
    if body.role is not None:
        role = _require_role(body.role)
        if row.name in SYSTEM_TEMPLATE_NAMES and role != row.name:
            raise ValueError(f"system template role is fixed: {row.name}")
        row.role = role
    if body.name_pattern is not None:
        row.name_pattern = body.name_pattern.strip()
    if body.config is not None:
        row.config_json = _require_config(body.config, row.role)
    elif body.role is not None:
        validate_role_placeholders(row.role, dict(row.config_json or {}))
    if body.remark is not None:
        row.remark = body.remark.strip()
    row.updated_at = now_utc_naive()
    row.updated_by = current_operator()
    _audit(db, "update_template", name, {"role": row.role})
    return row


def delete_template(db: Session, name: str) -> None:
    row = get_template(db, name)
    if row.name in SYSTEM_TEMPLATE_NAMES:
        raise ValueError(f"refuse to delete system template: {name}")
    mark_deleted(row, now_utc_naive())
    _audit(db, "delete_template", name, {"role": row.role})
