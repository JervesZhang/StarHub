from __future__ import annotations

from datetime import datetime, timezone
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.queries import get_by_business_key
from app.auth import CurrentUser, require_admin
from app.db import get_db
from app.models import CdcRole, CdcUser
from app.services import catalog

router = APIRouter(prefix="/api/v1/users", tags=["users"])


class RoleUpdate(BaseModel):
    role: str = Field(min_length=2, max_length=64)


def _payload(row: CdcUser) -> dict:
    return {
        "username": row.username,
        "display_name": row.display_name,
        "email": row.email or "",
        "member_code": row.member_code or "",
        "role": row.role or "user",
        "enabled": bool(row.enabled),
        "created_at": row.created_at.isoformat() + "Z" if row.created_at else None,
        "updated_at": row.updated_at.isoformat() + "Z" if row.updated_at else None,
    }


@router.get("")
def list_users(
    db: Session = Depends(get_db),
    _admin: CurrentUser = Depends(require_admin),
):
    rows = db.scalars(select(CdcUser).order_by(CdcUser.username)).all()
    return [_payload(row) for row in rows]


@router.patch("/{username}/role")
def update_user_role(
    username: str,
    body: RoleUpdate,
    db: Session = Depends(get_db),
    admin: CurrentUser = Depends(require_admin),
):
    role = body.role.strip()
    # Serialize role assignments and administrator demotions. Locking the stable
    # admin role first gives concurrent requests a consistent lock order.
    db.scalar(
        select(CdcRole).where(CdcRole.role_key == "admin").with_for_update()
    )
    if db.scalar(
        select(CdcRole).where(CdcRole.role_key == role).with_for_update()
    ) is None:
        raise HTTPException(status_code=404, detail="role not found")
    row = get_by_business_key(db, CdcUser, username, with_for_update=True)
    if row is None:
        raise HTTPException(status_code=404, detail="user not found")
    if row.enabled and row.role == "admin" and role != "admin":
        administrators = db.scalars(
            select(CdcUser.username)
            .where(CdcUser.enabled == 1, CdcUser.role == "admin")
            .with_for_update()
        ).all()
        if len(administrators) <= 1:
            raise HTTPException(
                status_code=409,
                detail="at least one enabled administrator is required",
            )
    old_role = row.role or "user"
    row.role = role
    row.updated_at = datetime.now(timezone.utc).replace(tzinfo=None)
    catalog.audit(
        db,
        "update_user_role",
        username,
        {"from": old_role, "to": role, "operator": admin.username},
    )
    db.commit()
    return _payload(row)
