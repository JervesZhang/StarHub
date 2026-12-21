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


@router.get("/warehouse/schemas")
def get_warehouse_schemas(
    instance: str = Query(...),
    db: Session = Depends(get_db),
):
    """仓内库下拉：按实例读控制面 cdc_schema（已接入库）。"""
    try:
        items = warehouse_schemas(instance, db=db)
    except Exception as exc:
        raise http_from_exc(exc) from exc
    return {
        "instance": instance,
        "count": len(items),
        "items": items,
    }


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
