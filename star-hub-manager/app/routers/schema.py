from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Path, Query
from sqlalchemy.orm import Session

from app.auth import require_user
from app.db import get_db
from app.http_errors import http_from_exc
from app.serialize import parse_utc_naive, require_ts_order
from app.services.schema_query import (
    WarehouseLayer,
    mysql_databases,
    mysql_history_page,
    mysql_latest,
    warehouse_database_options,
    warehouse_history,
    warehouse_latest,
    warehouse_schema_tables,
    warehouse_schemas,
)

router = APIRouter(
    prefix="/api/v1/schema",
    tags=["schema"],
    dependencies=[Depends(require_user)],
)


@router.get("/mysql/databases")
def get_mysql_databases(
    instance: str = Query(...),
    db: Session = Depends(get_db),
):
    """源实例 SHOW DATABASES；排除 information_schema / mysql / performance_schema / sys。"""
    try:
        items = mysql_databases(instance, db=db)
    except Exception as exc:
        raise http_from_exc(exc) from exc
    return {
        "instance": instance,
        "count": len(items),
        "items": items,
    }


@router.get("/mysql/latest")
def get_mysql_latest(
    instance: str = Query(...),
    schema: str | None = Query(None),
    table: str | None = Query(None),
    include_columns: bool | None = Query(None),
    onboarded_only: bool = Query(False),
    db: Session = Depends(get_db),
):
    """MySQL 实例.库.源表 最新 Schema。
    仅查询控制面 cdc_schema_latest 及接入状态；库级默认不返回 columns，单表默认带 columns。
    onboarded_only=true 仅返回 cdc_table.enabled 行（新建 DWD / 已接入表下拉）。
    不依赖 history、旧仓库或源库回退；库级清单不拉大 JSON。"""
    try:
        items = mysql_latest(
            instance,
            schema,
            table,
            db=db,
            include_columns=include_columns,
            onboarded_only=onboarded_only,
        )
    except Exception as exc:
        raise http_from_exc(exc) from exc
    if table and not items:
        raise HTTPException(
            status_code=404,
            detail=f"mysql schema latest not found: {instance}.{schema}.{table}",
        )
    return {
        "instance": instance,
        "schema": schema,
        "table": table,
        "count": len(items),
        "onboarded_count": sum(1 for x in items if x.get("onboarded")),
        "items": items,
    }


@router.get("/mysql/history")
def get_mysql_history(
    instance: str = Query(...),
    schema: str | None = Query(None),
    table: str | None = Query(None),
    ddl_type: str | None = Query(None),
    evolved: bool | None = Query(None),
    from_ts: str | None = Query(None, alias="from"),
    to_ts: str | None = Query(None, alias="to"),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
):
    """MySQL 实例.库.源表 Schema 变更历史（控制面 MySQL cdc_schema_history）。"""
    try:
        start = parse_utc_naive(from_ts)
        end = parse_utc_naive(to_ts)
        require_ts_order(start, end)
        total, items = mysql_history_page(
            instance,
            schema,
            table,
            db=db,
            ddl_type=ddl_type,
            evolved=evolved,
            from_ts=start,
            to_ts=end,
            limit=limit,
            offset=offset,
        )
    except Exception as exc:
        raise http_from_exc(exc) from exc
    return {
        "instance": instance,
        "schema": schema,
        "table": table,
        "count": total,
        "limit": limit,
        "offset": offset,
        "items": items,
    }


@router.get("/warehouse/databases")
def get_warehouse_databases():
    """DWD 目标库（business_db）下拉候选；默认库（starrocks_db）置顶。"""
    try:
        return warehouse_database_options()
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/warehouse/catalog")
def get_warehouse_catalog():
    """固化 catalog 与 CDC binlog schema。"""
    from app.config import get_settings

    s = get_settings()
    return {
        "catalog": s.databricks_catalog,
        "schema": s.databricks_ods_schema,
        "ods_schema": s.databricks_ods_schema,
        "cdc_binlog_schema": s.databricks_binlog_schema or s.databricks_ods_schema,
        "binlog_schema": s.databricks_binlog_schema or s.databricks_ods_schema,
    }


@router.get("/warehouse/schemas")
def get_warehouse_schemas(
    instance: str | None = Query(None),
    db: Session = Depends(get_db),
):
    """仓 schema 下拉。无 instance 时返回配置的 warehouse_schemas；有 instance 时兼容 CDC 已接入库。"""
    from app.config import get_settings

    try:
        if not instance:
            names = [x.strip() for x in get_settings().warehouse_schemas.split(",") if x.strip()]
            if not names:
                names = [get_settings().databricks_ods_schema]
            return {
                "count": len(names),
                "default": names[0],
                "items": [{"schema": n, "is_default": i == 0} for i, n in enumerate(names)],
            }
        items = warehouse_schemas(instance, db=db)
    except Exception as exc:
        raise http_from_exc(exc) from exc
    return {
        "instance": instance,
        "count": len(items),
        "items": items,
    }


def _job_schema_columns(db: Session, job_id: str) -> list[dict[str, Any]]:
    """读取 S3/JDBC/API 已注册 Schema 列。"""
    from sqlalchemy import select

    from app.models import HubJobSchemaLatest

    row = db.scalar(select(HubJobSchemaLatest).where(HubJobSchemaLatest.job_id == job_id))
    if row is None or not row.columns_json:
        return []
    return list(row.columns_json)


def _warehouse_table_columns(catalog: str, schema: str, table: str) -> list[dict[str, Any]]:
    """读取仓内实际列；DESCRIBE 附加行忽略。"""
    from app.services.databricks_client import describe_table

    items: list[dict[str, Any]] = []
    for row in describe_table(catalog, schema, table):
        name = str(row.get("col_name") or row.get("name") or "").strip()
        if not name or name.startswith("#"):
            continue
        items.append(
            {
                "name": name,
                "type": str(row.get("data_type") or row.get("type") or ""),
                "nullable": row.get("nullable"),
                "comment": row.get("comment") or "",
            }
        )
    return items


def _compare_job_columns(
    registered: list[dict[str, Any]],
    warehouse: list[dict[str, Any]],
    modeled: bool,
) -> list[dict[str, Any]]:
    """对照已注册 Schema 与仓内实际列。"""
    warehouse_by_name = {str(col.get("name") or ""): col for col in warehouse if col.get("name")}
    seen: set[str] = set()
    items: list[dict[str, Any]] = []
    for col in registered:
        name = str(col.get("name") or col.get("out_name") or "").strip()
        if not name:
            continue
        seen.add(name)
        warehouse_col = warehouse_by_name.get(name) or {}
        warehouse_type = "—"
        if modeled:
            warehouse_type = str(warehouse_col.get("type") or "—")
        items.append(
            {
                "name": name,
                "registered_type": str(col.get("type") or col.get("out_type") or ""),
                "warehouse_type": warehouse_type,
                "nullable": col.get("nullable"),
                "comment": col.get("comment") or warehouse_col.get("comment") or "",
            }
        )
    if modeled:
        for name, warehouse_col in warehouse_by_name.items():
            if name in seen:
                continue
            items.append(
                {
                    "name": name,
                    "registered_type": "—",
                    "warehouse_type": str(warehouse_col.get("type") or "—"),
                    "nullable": warehouse_col.get("nullable"),
                    "comment": warehouse_col.get("comment") or "",
                }
            )
    return items


@router.get("/warehouse/jobs")
def get_warehouse_jobs(
    ingest_type: str | None = Query(None),
    job_id: str | None = Query(None),
    include_columns: bool = Query(False),
    db: Session = Depends(get_db),
):
    """仓内 ODS 表：CDC 数仓 + S3/JDBC/API。建模状态在 Databricks 已配置时查询。"""
    from sqlalchemy import select

    from app.config import get_settings
    from app.models import CdcDwdTable, HubJob
    from app.services.databricks_client import table_exists, warehouse_configured
    from app.services.ods_names import cdc_warehouse_ods
    from app.soft_delete import not_deleted

    s = get_settings()
    items = []
    if ingest_type in (None, "cdc"):
        rows = db.scalars(select(CdcDwdTable).where(not_deleted(CdcDwdTable))).all()
        for row in rows:
            jid = f"{row.src_instance}.{row.src_schema}"
            if job_id and jid != job_id:
                continue
            table = cdc_warehouse_ods(row.src_schema, row.src_table, row.src_instance, row.table_mode)
            modeled = False
            if warehouse_configured():
                try:
                    modeled = table_exists(s.databricks_catalog, row.business_db, table)
                except Exception as exc:
                    raise http_from_exc(exc) from exc
            items.append(
                {
                    "job_id": jid,
                    "ingest_type": "cdc",
                    "src_table": row.src_table,
                    "table_mode": row.table_mode,
                    "catalog": s.databricks_catalog,
                    "schema": row.business_db,
                    "table": table,
                    "qualified_name": f"{s.databricks_catalog}.{row.business_db}.{table}",
                    "modeled": modeled,
                    "enabled": bool(row.enabled),
                }
            )
    jobs = db.scalars(select(HubJob).where(not_deleted(HubJob))).all()
    for job in jobs:
        if job.ingest_type == "cdc":
            continue
        if ingest_type and job.ingest_type != ingest_type:
            continue
        if job_id and job.job_id != job_id:
            continue
        target = job.ods_target_json or {}
        table = target.get("table") or job.job_name
        schema = target.get("schema") or s.databricks_ods_schema
        modeled = False
        if warehouse_configured() and job.enabled:
            try:
                modeled = table_exists(s.databricks_catalog, schema, table)
            except Exception as exc:
                raise http_from_exc(exc) from exc
        item = {
            "job_id": job.job_id,
            "job_name": job.job_name,
            "ingest_type": job.ingest_type,
            "catalog": s.databricks_catalog,
            "schema": schema,
            "table": table,
            "qualified_name": f"{s.databricks_catalog}.{schema}.{table}",
            "modeled": modeled,
            "pk_columns": target.get("pk_columns"),
            "partition_live_number": target.get("partition_live_number"),
        }
        if include_columns:
            registered = _job_schema_columns(db, job.job_id)
            warehouse_cols: list[dict[str, Any]] = []
            if modeled:
                try:
                    warehouse_cols = _warehouse_table_columns(s.databricks_catalog, schema, table)
                except Exception as exc:
                    raise http_from_exc(exc) from exc
            item["columns"] = _compare_job_columns(registered, warehouse_cols, modeled)
        items.append(item)
    return {"count": len(items), "items": items}


@router.get("/warehouse/tables")
def get_warehouse_tables(
    instance: str = Query(...),
    schema: str = Query(...),
    layer: str | None = Query(None, pattern=r"^(stg|ods|dwd)$"),
    db: Session = Depends(get_db),
):
    """仓内表下拉：按实例+库读控制面 cdc_table；layer=dwd 时读 cdc_dwd_table。"""
    try:
        items = warehouse_schema_tables(instance, schema, layer=layer, db=db)
    except Exception as exc:
        raise http_from_exc(exc) from exc
    return {
        "instance": instance,
        "schema": schema,
        "layer": layer,
        "count": len(items),
        "items": items,
    }


@router.get("/warehouse/{layer}/latest")
def get_warehouse_latest(
    layer: str = Path(..., pattern=r"^(stg|ods|dwd)$"),
    instance: str = Query(...),
    schema: str = Query(...),
    table: str | None = Query(None),
    mode: str | None = Query(None),
    include_columns: bool | None = Query(None),
    db: Session = Depends(get_db),
):
    """stg/ods/dwd 最新仓内 Schema（控制面 MySQL 权威）。
    ODS 以 cdc_table、DWD 以 cdc_dwd_table 列出行；exists/columns 取自本层完整成功快照（target_columns_json），不读 StarRocks。
    DWD 表名 ods_cdc_{schema}__{table}_{instance}_{mode}，单表默认 mode=hi；库级含 enabled。
    layer=stg 仅存量占位（exists=false），新链路不再演进。
    不带 table 时默认不回 columns / registry（仓内结构列表）；带 table 时默认带列（列详情 / 对照）。
    单表仅在控制面无配置行时 404；exists=false（未建表）仍返回项，供抽屉空态。"""
    try:
        items = warehouse_latest(
            layer,
            instance,
            schema,
            table,
            mode=mode,
            include_columns=include_columns,
            db=db,
        )
    except Exception as exc:
        raise http_from_exc(exc) from exc
    resolved_mode = None
    if layer == "dwd":
        resolved_mode = (items[0].get("table_mode") if items else None) or (mode or "hi")
    if table and not items:
        suffix = f".{resolved_mode}" if layer == "dwd" else ""
        raise HTTPException(
            status_code=404,
            detail=f"{layer} table not found: {instance}.{schema}.{table}{suffix}",
        )
    return {
        "layer": layer,
        "instance": instance,
        "schema": schema,
        "table": table,
        "mode": resolved_mode if layer == "dwd" else mode,
        "count": len(items),
        "items": items,
    }


@router.get("/warehouse/{layer}/history")
def get_warehouse_history(
    layer: WarehouseLayer,
    instance: str = Query(...),
    schema: str = Query(...),
    table: str | None = Query(None),
    evolved_only: bool = Query(True),
    from_ts: str | None = Query(None, alias="from"),
    to_ts: str | None = Query(None, alias="to"),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
):
    """stg/ods/dwd 表演进历史（cdc_schema_history）。
    DWD 按 cdc_dwd_table.mode 拆行；MySQL 模式用 applied_version 与模式成功版本判断审计覆盖，不比较时间。
    evolved_only 仍滤 schema_evolved（ODS 已 evolve；stg 仅存量），不改语义。"""
    try:
        start = parse_utc_naive(from_ts)
        end = parse_utc_naive(to_ts)
        require_ts_order(start, end)
        total, items = warehouse_history(
            layer,
            instance,
            schema,
            table,
            evolved_only=evolved_only,
            from_ts=start,
            to_ts=end,
            limit=limit,
            offset=offset,
            db=db,
        )
    except Exception as exc:
        raise http_from_exc(exc) from exc
    return {
        "layer": layer,
        "instance": instance,
        "schema": schema,
        "table": table,
        "count": total,
        "limit": limit,
        "offset": offset,
        "items": items,
    }
