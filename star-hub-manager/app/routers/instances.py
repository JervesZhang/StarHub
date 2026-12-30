from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.auth import CurrentUser, require_user
from app.db import get_db
from app.http_errors import http_from_exc
from app.models import CdcTable, HubJob
from app.schemas import (
    DwdTableBatchCreate,
    DwdTableCreate,
    DwdTableUpdate,
    InstanceCreate,
    InstanceUpdate,
    SchemaCreate,
    SchemaEnable,
    SnapshotRequest,
    TablesPatch,
)
from app.serialize import dwd_table_out, instance_out, schema_out, table_out
from app.services import catalog, dwd_tables, onboard_tasks
from app.services.cache import cache
from app.services.user_display import attach_user_display_names
from app.soft_delete import is_alive, not_deleted

router = APIRouter(
    prefix="/api/v1/instances",
    tags=["instances"],
    dependencies=[Depends(require_user)],
)


def _require_published_cdc_job(db: Session, name: str, schema: str) -> None:
    """若存在 HubJob，须已发布启用后才允许改表 / 快照 / 登记 ODS DAG。"""
    job = db.scalar(select(HubJob).where(HubJob.job_id == f"{name}.{schema}", not_deleted(HubJob)))
    if isinstance(job, HubJob) and is_alive(job) and (
        job.lifecycle in ("pending_approval", "rejected") or not job.enabled
    ):
        raise ValueError("job is not enabled")
    if isinstance(job, HubJob):
        from app.services.cdc_job_config import lock_cdc_job_for_edit
        lock_cdc_job_for_edit(db, name, schema)


@router.get("")
def list_instances(db: Session = Depends(get_db)):
    snap = cache.get_catalog(db)
    rows = sorted(snap.instances.values(), key=lambda i: i.name)
    items = [instance_out(r) for r in rows]
    return attach_user_display_names(db, items, ("created_by", "updated_by"))


@router.post("", status_code=201)
def create_instance(
    body: InstanceCreate,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        row = catalog.create_instance(db, body)
        db.flush()
        payload = instance_out(row)
        return attach_user_display_names(db, [payload], ("created_by", "updated_by"))[0]
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/{name}")
def get_instance(name: str, db: Session = Depends(get_db)):
    snap = cache.get_catalog(db)
    inst = snap.instances.get(name)
    if inst is None:
        raise http_from_exc(KeyError(f"instance not found: {name}"))
    schemas = [
        s for s in snap.schemas if s.instance_name == name
    ]
    tables = [t for t in snap.tables if t.instance_name == name]
    schemas.sort(key=lambda s: s.schema_name)
    tables.sort(key=lambda t: (t.schema_name, t.table_name))
    payload = instance_out(inst)
    attach_user_display_names(db, [payload], ("created_by", "updated_by"))
    schema_items = [schema_out(s) for s in schemas]
    attach_user_display_names(db, schema_items, ("created_by", "updated_by"))
    return {
        **payload,
        "schemas": schema_items,
        "tables": [table_out(t) for t in tables],
    }


@router.put("/{name}")
def update_instance(
    name: str,
    body: InstanceUpdate,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        row = catalog.update_instance(db, name, body)
        db.flush()
        payload = instance_out(row)
        return attach_user_display_names(db, [payload], ("created_by", "updated_by"))[0]
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.delete("/{name}")
def delete_instance(
    name: str,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        catalog.delete_instance(db, name)
        return {"deleted": name}
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/{name}/schemas")
def list_schemas(name: str, db: Session = Depends(get_db)):
    snap = cache.get_catalog(db)
    if name not in snap.instances:
        raise http_from_exc(KeyError(f"instance not found: {name}"))
    rows = [s for s in snap.schemas if s.instance_name == name]
    rows.sort(key=lambda s: s.schema_name)
    items = [schema_out(r) for r in rows]
    return attach_user_display_names(db, items, ("created_by", "updated_by"))


def _enabled_table_names(db: Session, instance: str, schema: str) -> set[str]:
    return set(
        db.scalars(
            select(CdcTable.table_name).where(
                CdcTable.instance_name == instance,
                CdcTable.schema_name == schema,
                CdcTable.enabled == 1,
                not_deleted(CdcTable),
            )
        ).all()
    )


def _preflight_ods_tables(
    db: Session, name: str, schema: str, bodies: list, allowed_tables: set[str]
) -> None:
    if bodies:
        dwd_tables.validate_dwd_table_batch(
            db, name, schema, bodies, allowed_tables=allowed_tables
        )


def _create_ods_tables(db: Session, name: str, schema: str, bodies: list) -> list[dict]:
    if not bodies:
        return []
    rows = dwd_tables.create_dwd_table_batch(db, name, schema, bodies)
    for body in bodies:
        catalog.audit(
            db,
            "create_dwd_table",
            f"{name}.{schema}.{body.src_table}.{body.table_mode}",
            {"business_db": body.business_db, "pk_columns": body.pk_columns},
        )
    db.flush()
    return [dwd_table_out(row) for row in rows]


def _with_ods_result(result: dict, rows: list[dict]) -> dict:
    if rows:
        result = dict(result)
        result["ods_created"] = len(rows)
        result["ods_tables"] = rows
    return result


@router.post("/{name}/schemas", status_code=201)
def create_schema(
    name: str,
    body: SchemaCreate,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        raise ValueError("CDC 接入请使用 POST /api/v1/jobs，审批通过后发布")
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.delete("/{name}/schemas/{schema}", status_code=202)
def disable_schema(
    name: str, schema: str, db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        from app.services.jobs import disable_job
        return disable_job(db, f"{name}.{schema}")
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/{name}/schemas/{schema}/enable")
def enable_schema(
    name: str, schema: str, body: SchemaEnable, db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        raise ValueError("CDC 启用请使用 POST /api/v1/jobs/{job_id}/enable")
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.patch("/{name}/schemas/{schema}/tables")
def patch_tables(
    name: str, schema: str, body: TablesPatch, db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        _require_published_cdc_job(db, name, schema)
        current_tables = _enabled_table_names(db, name, schema)
        resulting_tables = (current_tables | set(body.add)) - set(body.remove)
        _preflight_ods_tables(db, name, schema, body.ods_tables, resulting_tables)
        if body.add or body.remove:
            result = catalog.patch_tables(
                db, name, schema, body.add, body.remove, skip_init_tables=body.skip_init_tables
            )
        elif body.ods_tables:
            result = {"tables": sorted(current_tables), "queued": False}
        else:
            raise ValueError("add, remove and ods_tables are all empty")
        rows = _create_ods_tables(db, name, schema, body.ods_tables)
        if body.remove or body.ods_tables:
            from app.services.cdc_job_config import refresh_cdc_job
            release_id = refresh_cdc_job(db, name, schema)
            if release_id:
                result["release_task_id"] = release_id
        return _with_ods_result(result, rows)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/{name}/schemas/{schema}/onboard-tasks")
def list_onboard_tasks(
    name: str,
    schema: str,
    status: str | None = Query(None),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
):
    try:
        return onboard_tasks.list_tasks(
            db, name, schema, status=status, limit=limit, offset=offset
        )
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/{name}/schemas/{schema}/onboard-tasks/{task_id}/cancel")
def cancel_onboard_task(
    name: str,
    schema: str,
    task_id: int,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        row = onboard_tasks.cancel_pending_task(db, name, schema, task_id)
        payload = onboard_tasks.task_out(row)
        return attach_user_display_names(db, [payload], ("operator",))[0]
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/{name}/schemas/{schema}/snapshot")
def trigger_snapshot(
    name: str, schema: str, body: SnapshotRequest, db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        _require_published_cdc_job(db, name, schema)
        return catalog.trigger_snapshot(db, name, schema, body.tables)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/{name}/schemas/{schema}/dwd-tables")
def list_dwd_tables(
    name: str,
    schema: str,
    table: str | None = Query(None),
    db: Session = Depends(get_db),
):
    try:
        rows = dwd_tables.list_dwd_tables(db, name, schema, table=table)
        items = [dwd_table_out(r) for r in rows]
        return attach_user_display_names(db, items, ("created_by", "updated_by"))
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/{name}/schemas/{schema}/dwd-tables", status_code=201)
def create_dwd_table(
    name: str,
    schema: str,
    body: DwdTableCreate,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        _require_published_cdc_job(db, name, schema)
        row = dwd_tables.create_dwd_table(db, name, schema, body)
        from app.services.cdc_job_config import refresh_cdc_job
        refresh_cdc_job(db, name, schema)
        catalog.audit(
            db,
            "create_dwd_table",
            f"{name}.{schema}.{body.src_table}.{body.table_mode}",
            {"business_db": body.business_db, "pk_columns": body.pk_columns},
        )
        db.flush()
        payload = dwd_table_out(row)
        return attach_user_display_names(db, [payload], ("created_by", "updated_by"))[0]
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/{name}/schemas/{schema}/dwd-tables/batch", status_code=201)
def create_dwd_table_batch(
    name: str,
    schema: str,
    body: DwdTableBatchCreate,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        _require_published_cdc_job(db, name, schema)
        allowed_tables = _enabled_table_names(db, name, schema)
        _preflight_ods_tables(db, name, schema, body.tables, allowed_tables)
        items = _create_ods_tables(db, name, schema, body.tables)
        from app.services.cdc_job_config import refresh_cdc_job
        refresh_cdc_job(db, name, schema)
        attach_user_display_names(db, items, ("created_by", "updated_by"))
        return {"created": len(items), "items": items}
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.put("/{name}/schemas/{schema}/dwd-tables/{table}/{mode}")
def update_dwd_table(
    name: str,
    schema: str,
    table: str,
    mode: str,
    body: DwdTableUpdate,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        _require_published_cdc_job(db, name, schema)
        row = dwd_tables.update_dwd_table(db, name, schema, table, mode, body)
        from app.services.cdc_job_config import refresh_cdc_job
        refresh_cdc_job(db, name, schema)
        catalog.audit(db, "update_dwd_table", f"{name}.{schema}.{table}.{mode}", None)
        db.flush()
        payload = dwd_table_out(row)
        return attach_user_display_names(db, [payload], ("created_by", "updated_by"))[0]
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.delete("/{name}/schemas/{schema}/dwd-tables/{table}/{mode}")
def delete_dwd_table(
    name: str,
    schema: str,
    table: str,
    mode: str,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        _require_published_cdc_job(db, name, schema)
        dwd_tables.delete_dwd_table(db, name, schema, table, mode)
        from app.services.cdc_job_config import refresh_cdc_job
        refresh_cdc_job(db, name, schema)
        catalog.audit(db, "delete_dwd_table", f"{name}.{schema}.{table}.{mode}", None)
        return {"deleted": f"{name}.{schema}.{table}.{mode}"}
    except Exception as exc:
        raise http_from_exc(exc) from exc
