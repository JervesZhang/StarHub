from __future__ import annotations

import re
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import delete, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.auth import CurrentUser, require_admin
from app.db import get_db
from app.models import CdcRole, CdcRolePermission, CdcUser
from app.services import catalog

router = APIRouter(prefix="/api/v1/roles", tags=["roles"])
_ROLE_KEY_RE = re.compile(r"^[a-z][a-z0-9_-]{1,63}$")


class RoleCreate(BaseModel):
    role_key: str = Field(min_length=2, max_length=64)
    name: str = Field(min_length=1, max_length=128)
    description: str = Field(default="", max_length=512)


class RoleUpdate(BaseModel):
    name: str = Field(min_length=1, max_length=128)
    description: str = Field(default="", max_length=512)


def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _normalize_key(value: str) -> str:
    role_key = value.strip()
    if not _ROLE_KEY_RE.fullmatch(role_key):
        raise HTTPException(
            status_code=422,
            detail="role_key must match ^[a-z][a-z0-9_-]{1,63}$",
        )
    return role_key


def _normalize_name(value: str) -> str:
    name = value.strip()
    if not name:
        raise HTTPException(status_code=422, detail="role name is required")
    return name


def _user_counts(db: Session) -> dict[str, int]:
    return {
        role: int(count)
        for role, count in db.execute(
            select(CdcUser.role, func.count()).group_by(CdcUser.role)
        ).all()
    }


def _payload(row: CdcRole, user_count: int = 0) -> dict:
    return {
        "id": row.id,
        "role_key": row.role_key,
        "name": row.name,
        "description": row.description or "",
        "builtin": bool(row.builtin),
        "user_count": user_count,
        "created_at": row.created_at.isoformat() + "Z" if row.created_at else None,
        "updated_at": row.updated_at.isoformat() + "Z" if row.updated_at else None,
    }


@router.get("")
def list_roles(
    db: Session = Depends(get_db),
    _admin: CurrentUser = Depends(require_admin),
):
    counts = _user_counts(db)
    rows = db.scalars(
        select(CdcRole).order_by(CdcRole.builtin.desc(), CdcRole.role_key)
    ).all()
    return [_payload(row, counts.get(row.role_key, 0)) for row in rows]


@router.post("", status_code=201)
def create_role(
    body: RoleCreate,
    db: Session = Depends(get_db),
    admin: CurrentUser = Depends(require_admin),
):
    role_key = _normalize_key(body.role_key)
    if db.scalar(select(CdcRole).where(CdcRole.role_key == role_key)) is not None:
        raise HTTPException(status_code=409, detail="role already exists")
    now = utcnow()
    row = CdcRole(
        role_key=role_key,
        name=_normalize_name(body.name),
        description=body.description.strip(),
        builtin=0,
        created_by=admin.username,
        updated_by=admin.username,
        created_at=now,
        updated_at=now,
    )
    db.add(row)
    catalog.audit(
        db,
        "create_role",
        f"role:{role_key}",
        {"name": row.name, "operator": admin.username},
    )
    try:
        db.commit()
    except IntegrityError as exc:
        db.rollback()
        raise HTTPException(status_code=409, detail="role already exists") from exc
    return _payload(row)


@router.put("/{role_key}")
def update_role(
    role_key: str,
    body: RoleUpdate,
    db: Session = Depends(get_db),
    admin: CurrentUser = Depends(require_admin),
):
    role_key = _normalize_key(role_key)
    row = db.scalar(
        select(CdcRole).where(CdcRole.role_key == role_key).with_for_update()
    )
    if row is None:
        raise HTTPException(status_code=404, detail="role not found")
    old_name = row.name
    row.name = _normalize_name(body.name)
    row.description = body.description.strip()
    row.updated_by = admin.username
    row.updated_at = utcnow()
    catalog.audit(
        db,
        "update_role",
        f"role:{role_key}",
        {"from": old_name, "to": row.name, "operator": admin.username},
    )
    db.commit()
    return _payload(row, _user_counts(db).get(role_key, 0))


@router.delete("/{role_key}")
def delete_role(
    role_key: str,
    db: Session = Depends(get_db),
    admin: CurrentUser = Depends(require_admin),
):
    role_key = _normalize_key(role_key)
    row = db.scalar(
        select(CdcRole).where(CdcRole.role_key == role_key).with_for_update()
    )
    if row is None:
        raise HTTPException(status_code=404, detail="role not found")
    if row.builtin:
        raise HTTPException(status_code=409, detail="built-in roles cannot be deleted")
    user_count = db.scalar(
        select(func.count()).select_from(CdcUser).where(CdcUser.role == role_key)
    ) or 0
    if user_count:
        raise HTTPException(status_code=409, detail="role is assigned to users")
    db.execute(delete(CdcRolePermission).where(CdcRolePermission.role == role_key))
    db.delete(row)
    catalog.audit(
        db,
        "delete_role",
        f"role:{role_key}",
        {"name": row.name, "operator": admin.username},
    )
    db.commit()
    return {"ok": True, "role_key": role_key}
