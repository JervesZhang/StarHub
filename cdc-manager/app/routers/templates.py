from fastapi import APIRouter, Depends
from sqlalchemy.orm import Session

from app.auth import CurrentUser, require_user
from app.db import get_db
from app.http_errors import http_from_exc
from app.schemas import TemplateCreate, TemplateUpdate
from app.serialize import template_out
from app.services import templates as template_svc
from app.services.user_display import attach_user_display_names

router = APIRouter(
    prefix="/api/v1/templates",
    tags=["templates"],
    dependencies=[Depends(require_user)],
)


@router.get("")
def list_templates(db: Session = Depends(get_db)):
    items = [template_out(r) for r in template_svc.list_templates(db)]
    return attach_user_display_names(db, items, ("created_by", "updated_by"))


@router.post("", status_code=201)
def create_template(
    body: TemplateCreate,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        row = template_svc.create_template(db, body)
        db.flush()
        payload = template_out(row)
        return attach_user_display_names(db, [payload], ("created_by", "updated_by"))[0]
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/{name}")
def get_template(name: str, db: Session = Depends(get_db)):
    try:
        payload = template_out(template_svc.get_template(db, name))
        return attach_user_display_names(db, [payload], ("created_by", "updated_by"))[0]
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.put("/{name}")
def update_template(
    name: str,
    body: TemplateUpdate,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        row = template_svc.update_template(db, name, body)
        db.flush()
        payload = template_out(row)
        return attach_user_display_names(db, [payload], ("created_by", "updated_by"))[0]
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.delete("/{name}")
def delete_template(
    name: str,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        template_svc.delete_template(db, name)
        return {"deleted": name}
    except Exception as exc:
        raise http_from_exc(exc) from exc
