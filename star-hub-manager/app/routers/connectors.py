from fastapi import APIRouter, Depends, Query
from sqlalchemy.orm import Session

from app.auth import CurrentUser, require_user
from app.db import get_db
from app.http_errors import http_from_exc
from app.schemas import ConnectorConfigPut, ConnectorCreate
from app.serialize import cached_connector_out, connector_out
from app.services import catalog
from app.services.cache import cache
from app.services.monitor import refresh_one

router = APIRouter(
    prefix="/api/v1/connectors",
    tags=["connectors"],
    dependencies=[Depends(require_user)],
)


def _connector_payload(db: Session, name: str):
    snap = cache.get_catalog(db)
    row = snap.connectors.get(name)
    if row is None:
        raise KeyError(f"connector not found: {name}")
    st = cache.get_status_map(db).get(name)
    return cached_connector_out(row, st)


@router.get("")
def list_connectors(
    instance: str | None = Query(None),
    schema: str | None = Query(None),
    role: str | None = Query(None),
    db: Session = Depends(get_db),
):
    snap = cache.get_catalog(db)
    statuses = cache.get_status_map(db)
    rows = list(snap.connectors.values())
    if instance:
        rows = [
            r
            for r in rows
            if r.instance_name == instance
            or (r.role == "schema_sink" and instance in snap.instances)
        ]
    if schema:
        rows = [r for r in rows if r.schema_name == schema]
    if role:
        rows = [r for r in rows if r.role == role]
    rows.sort(key=lambda r: r.name)
    return [
        cached_connector_out(
            r, statuses.get(r.name), include_config=False, include_status_tasks=False
        )
        for r in rows
    ]


@router.post("", status_code=201)
def create_connector(
    body: ConnectorCreate,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        row = catalog.create_connector(db, body)
        db.flush()
        return connector_out(row)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/{name}")
def get_connector(name: str, db: Session = Depends(get_db)):
    try:
        return _connector_payload(db, name)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.put("/{name}/config")
def put_config(
    name: str,
    body: ConnectorConfigPut,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        row = catalog.put_connector_config(db, name, body.config)
        db.flush()
        return connector_out(row)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.delete("/{name}")
def delete_connector(
    name: str,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        catalog.delete_connector(db, name)
        return {"deleted": name}
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/{name}/pause")
def pause_connector(
    name: str,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        catalog.set_desired_state(db, name, "PAUSED")
        refresh_one(db, name)
        return _connector_payload(db, name)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/{name}/resume")
def resume_connector(
    name: str,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        catalog.set_desired_state(db, name, "RUNNING")
        refresh_one(db, name)
        return _connector_payload(db, name)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/{name}/stop")
def stop_connector(
    name: str,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        catalog.set_desired_state(db, name, "STOPPED")
        refresh_one(db, name)
        return _connector_payload(db, name)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/{name}/restart")
def restart_connector(
    name: str,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        catalog.restart_connector(db, name)
        refresh_one(db, name)
        return _connector_payload(db, name)
    except Exception as exc:
        raise http_from_exc(exc) from exc
