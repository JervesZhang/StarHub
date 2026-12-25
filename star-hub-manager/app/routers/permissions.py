from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.auth import CurrentUser, require_admin, require_user
from app.db import get_db
from app.models import CdcRole
from app.services import catalog
from app.services.resources import replace_role_permissions, resource_payloads

router = APIRouter(prefix="/api/v1/permissions", tags=["permissions"])


class PermissionUpdate(BaseModel):
    resource_key: str
    visible: bool
    requires_approval: bool = False


class RolePermissionsUpdate(BaseModel):
    permissions: list[PermissionUpdate]


def _configurable_role(
    db: Session, role: str, *, with_for_update: bool = False
) -> CdcRole:
    role = role.strip()
    statement = select(CdcRole).where(CdcRole.role_key == role)
    if with_for_update:
        statement = statement.with_for_update()
    row = db.scalar(statement)
    if row is None:
        raise HTTPException(status_code=404, detail="role not found")
    if role == "admin":
        raise HTTPException(status_code=400, detail="the admin role is not configurable")
    return row


@router.get("/me")
def my_permissions(
    db: Session = Depends(get_db),
    user: CurrentUser = Depends(require_user),
):
    return {"role": user.role, "resources": resource_payloads(db, user.role)}


@router.get("/resources")
def permission_resources(
    role: str = Query(default="user", min_length=2, max_length=64),
    db: Session = Depends(get_db),
    _admin: CurrentUser = Depends(require_admin),
):
    row = _configurable_role(db, role)
    return {"role": row.role_key, "resources": resource_payloads(db, row.role_key)}


@router.put("/roles/{role}")
def update_role_permissions(
    role: str,
    body: RolePermissionsUpdate,
    db: Session = Depends(get_db),
    admin: CurrentUser = Depends(require_admin),
):
    row = _configurable_role(db, role, with_for_update=True)
    try:
        replace_role_permissions(
            db,
            row.role_key,
            [item.model_dump() for item in body.permissions],
            admin.username,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    catalog.audit(
        db,
        "update_role_permissions",
        f"role:{row.role_key}",
        {"resource_count": len(body.permissions), "operator": admin.username},
    )
    db.commit()
    return {"role": row.role_key, "resources": resource_payloads(db, row.role_key)}
