from fastapi import APIRouter, Depends, Query
from sqlalchemy.orm import Session

from app.auth import CurrentUser, require_user
from app.db import get_db
from app.http_errors import http_from_exc
from app.schemas import (
    DataphinReadinessBody,
    DataphinReadinessSyncBody,
    DataphinSchemaSyncBody,
    DataphinSyncBody,
)
from app.services import catalog, dataphin_tasks
from app.services.dataphin import dataphin_create_ready, dataphin_ready, missing_template_ids

router = APIRouter(prefix="/api/v1/dataphin", tags=["dataphin"])


@router.get("/tasks")
def list_dataphin_tasks(
    instance: str | None = Query(None),
    schema: str | None = Query(None),
    status: str | None = Query(None),
    ops_status: str | None = Query(None),
    kind: str | None = Query(None),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
):
    """Dataphin 任务队列（入队创建 / 同步结果）。列表加载不打 Dataphin。"""
    try:
        out = dataphin_tasks.list_tasks(
            db,
            instance=instance,
            schema=schema,
            status=status,
            ops_status=ops_status,
            kind=kind,
            limit=limit,
            offset=offset,
        )
        out["enabled"] = dataphin_ready()
        out["create_enabled"] = dataphin_create_ready()
        out["missing_templates"] = missing_template_ids()
        out["console"] = dataphin_tasks.console_out()
        return out
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/create-url")
def dataphin_create_url(
    directory: str = Query(..., min_length=1, max_length=256),
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    """返回控制台落地 URL。有已同步任务则用其 file_id，不打 Dataphin。"""
    try:
        return dataphin_tasks.resolve_create_url(directory, db=db)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/tasks/sync")
def sync_dataphin_tasks(
    body: DataphinSyncBody,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    """按控制面已接入库 / DWD 反查已有节点写入队列。enqueue_missing 时缺失任务入队由后台创建。"""
    try:
        out = dataphin_tasks.sync_catalog_tasks(
            db,
            instance=body.instance,
            schema=body.schema_name,
            dry_run=body.dry_run,
            include_readiness=body.include_readiness,
            enqueue_missing=body.enqueue_missing,
        )
        if not body.dry_run:
            catalog.audit(
                db,
                "dataphin_sync",
                body.instance or "*",
                {
                    "schema": body.schema_name,
                    "enqueue_missing": body.enqueue_missing,
                    "expected": out["expected"],
                    "imported": out["imported"],
                    "updated": out["updated"],
                    "skipped": out["skipped"],
                    "missing": out["missing"],
                    "enqueued": out["enqueued"],
                },
            )
        return out
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/tasks/sync-ops")
def sync_dataphin_pipeline_ops(
    body: DataphinSchemaSyncBody,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    """刷新当前库接入链路 5 个任务的运维状态。不含就绪检测。"""
    try:
        out = dataphin_tasks.sync_pipeline_ops(
            db, instance=body.instance, schema=body.schema_name
        )
        catalog.audit(
            db,
            "dataphin_pipeline_sync_ops",
            f"{body.instance}.{body.schema_name}",
            out,
        )
        db.flush()
        return out
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/tasks/{task_id}/sync-ops")
def sync_dataphin_task_ops(
    task_id: int,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    """刷新单条任务运维状态。"""
    try:
        row = dataphin_tasks.sync_task_ops(db, task_id)
        catalog.audit(
            db,
            "dataphin_task_sync_ops",
            row.task_name,
            {"task_id": row.id, "ops_status": row.ops_status},
        )
        db.flush()
        return dataphin_tasks.task_out(row)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/tasks/{task_id}/publish")
def publish_dataphin_task(
    task_id: int,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    """BASIC 任务统一入队，复用首次发布路径重新提交配置。"""
    try:
        row = dataphin_tasks.publish_task(db, task_id)
        catalog.audit(
            db,
            "dataphin_publish",
            row.task_name,
            {"task_id": row.id, "submit_id": row.submit_id, "status": row.status},
        )
        db.flush()
        return dataphin_tasks.task_out(row)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/tasks/{task_id}/retry")
def retry_dataphin_task(
    task_id: int,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    """failed / cancelled 任务复位为 pending，等待后台按计算模板创建-提交-发布。"""
    try:
        row = dataphin_tasks.retry_task(db, task_id)
        catalog.audit(
            db,
            "dataphin_retry",
            row.task_name,
            {"task_id": row.id},
        )
        db.flush()
        return dataphin_tasks.task_out(row)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/tasks/{task_id}/offline")
def offline_dataphin_task(
    task_id: int,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    """下线生产调度（保留代码节点）。"""
    try:
        row = dataphin_tasks.offline_task(db, task_id)
        catalog.audit(
            db,
            "dataphin_offline",
            row.task_name,
            {"task_id": row.id, "file_id": row.file_id},
        )
        db.flush()
        return dataphin_tasks.task_out(row)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/readiness/create")
def create_dataphin_readiness(
    body: DataphinReadinessBody,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    """入队创建或重新发布 DWD 就绪任务（复用 FileId，不删节点）。"""
    try:
        row = dataphin_tasks.ensure_dwd_readiness_task(
            db, body.instance, body.schema_name, body.table, body.mode
        )
        catalog.audit(
            db,
            "dataphin_readiness_create",
            f"{body.instance}.{body.schema_name}.{body.table}.{body.mode}",
            {"task_id": row.id, "task_name": row.task_name},
        )
        db.flush()
        return dataphin_tasks.task_out(row)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/readiness/offline")
def offline_dataphin_readiness(
    body: DataphinReadinessBody,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    """下线 DWD 就绪任务生产调度（保留代码节点）。"""
    try:
        row = dataphin_tasks.offline_dwd_readiness_task(
            db, body.instance, body.schema_name, body.table, body.mode
        )
        catalog.audit(
            db,
            "dataphin_readiness_offline",
            f"{body.instance}.{body.schema_name}.{body.table}.{body.mode}",
            {"task_id": row.id if row else None, "task_name": row.task_name if row else None},
        )
        db.flush()
        if row is None:
            return {"ok": True, "offline": False}
        return dataphin_tasks.task_out(row)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/readiness/publish")
def publish_dataphin_readiness(
    body: DataphinReadinessBody,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    """发布 DWD 就绪任务。"""
    try:
        row = dataphin_tasks.publish_dwd_readiness_for_table(
            db, body.instance, body.schema_name, body.table, body.mode
        )
        catalog.audit(
            db,
            "dataphin_readiness_publish",
            f"{body.instance}.{body.schema_name}.{body.table}.{body.mode}",
            {"task_id": row.id, "task_name": row.task_name, "submit_id": row.submit_id},
        )
        db.flush()
        return dataphin_tasks.task_out(row)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/readiness/sync-ops")
def sync_dataphin_readiness_ops(
    body: DataphinReadinessSyncBody,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    """按当前页任务名反查 Dataphin 手动创建的就绪任务并写回，再刷新运维状态。tables=None 刷该库 ODS 配置；[] 不打 Dataphin。"""
    try:
        out = dataphin_tasks.sync_readiness_ops(
            db,
            instance=body.instance,
            schema=body.schema_name,
            tables=(
                [(item.table, item.mode) for item in body.tables]
                if body.tables is not None
                else None
            ),
        )
        catalog.audit(
            db,
            "dataphin_readiness_sync_ops",
            f"{body.instance}.{body.schema_name}",
            out,
        )
        db.flush()
        return out
    except Exception as exc:
        raise http_from_exc(exc) from exc
