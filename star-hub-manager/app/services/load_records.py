from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.queries import get_by_business_key
from app.models import CdcDwdTable, CdcLoadRecord, CdcPartitionReadiness, HubJob, HubLoadRecord
from app.services.cache import cache
from app.soft_delete import not_deleted
from app.tz import hour_key_range, partition_hour_key, partition_tz_name
from app.validate import require_hour_key, require_ident

INGEST_VOLUME_LAYER = "ods"
INGEST_VOLUME_OK_STATUS = "ok"
# 最长一个月（31 个自然日，闭区间小时）。
MAX_INGEST_VOLUME_DAYS = 31
MAX_INGEST_VOLUME_HOURS = MAX_INGEST_VOLUME_DAYS * 24
# 不超过一周用小时粒度，超过则按日聚合。
INGEST_VOLUME_HOUR_GRAIN_MAX = 168

_VALID_STATUS = frozenset({"ok", "failed", "skipped"})
_VALID_LAYER = frozenset(
    {"stg", "ods", "binlog", "dwd_cur", "dwd_chain", "dwd_hi", "dwd_di", "dwd_hf", "dwd_df"}
)
_STARHUB_LAYER = frozenset({"binlog", "ods"})
_INGEST_TYPES = frozenset({"cdc", "jdbc", "api"})


def _require_layer(layer: str) -> str:
    value = (layer or "").strip().lower()
    if value not in _VALID_LAYER:
        raise ValueError(f"illegal layer: {layer!r}")
    return value


def query_load_records(
    db: Session,
    *,
    instance: str | None = None,
    schema: str | None = None,
    table: str | None = None,
    layer: str | None = None,
    biz_hour_key: str | None = None,
    hour_keys: list[str] | None = None,
    status: str | None = None,
    limit: int = 200,
    offset: int = 0,
) -> tuple[list[CdcLoadRecord], int]:
    q = select(CdcLoadRecord)
    filters = []
    if instance:
        require_ident(instance, "instance")
        filters.append(CdcLoadRecord.src_instance == instance)
    if schema:
        require_ident(schema, "schema")
        filters.append(CdcLoadRecord.src_schema == schema)
    if table:
        require_ident(table, "table")
        filters.append(CdcLoadRecord.src_table == table)
    if layer:
        filters.append(CdcLoadRecord.layer == _require_layer(layer))
    keys = [require_hour_key(k) for k in (hour_keys or [])]
    if not keys and biz_hour_key:
        keys = [require_hour_key(biz_hour_key)]
    if len(keys) == 1:
        filters.append(CdcLoadRecord.biz_hour_key == keys[0])
    elif keys:
        filters.append(CdcLoadRecord.biz_hour_key.in_(keys))
    if status:
        status = status.strip().lower()
        if status not in _VALID_STATUS:
            raise ValueError(f"illegal status: {status!r}")
        filters.append(CdcLoadRecord.status == status)
    for f in filters:
        q = q.where(f)
    total = db.scalar(select(func.count()).select_from(q.subquery())) or 0
    rows = db.scalars(
        q.order_by(CdcLoadRecord.loaded_at.desc()).limit(limit).offset(offset)
    ).all()
    return list(rows), total


def _map_cdc_layer(layer: str) -> str | None:
    """CDC 加载层映射：ods→binlog，dwd_*→ods；stg 不进入只读账本。"""
    value = (layer or "").strip().lower()
    if value == "ods":
        return "binlog"
    if value.startswith("dwd_"):
        return "ods"
    return None


def _cdc_record_out(row: CdcLoadRecord) -> dict[str, Any] | None:
    mapped = _map_cdc_layer(row.layer)
    if mapped is None:
        return None
    job_id = f"{row.src_instance}.{row.src_schema}"
    return {
        "ingest_type": "cdc",
        "job_id": job_id,
        "job_name": job_id,
        "object": row.src_table,
        "src_instance": row.src_instance,
        "src_schema": row.src_schema,
        "src_table": row.src_table,
        "layer": mapped,
        "partition_key": row.biz_hour_key,
        "biz_hour_key": row.biz_hour_key,
        "status": row.status,
        "clear_mode": row.clear_mode,
        "rows_hint": row.rows_hint if row.status == "ok" else None,
        "message": row.message,
        "dag_id": None,
        "run_id": None,
        "loaded_at": row.loaded_at,
    }


def _hub_record_out(row: HubLoadRecord, job: HubJob | None) -> dict[str, Any]:
    job_name = job.job_name if job is not None else row.job_id
    return {
        "ingest_type": row.ingest_type,
        "job_id": row.job_id,
        "job_name": job_name,
        "object": job_name,
        "src_instance": job.source_ref if job is not None else None,
        "src_schema": job.schema_name if job is not None else None,
        "src_table": job.table_name if job is not None else row.ods_table,
        "layer": row.layer or "ods",
        "partition_key": row.partition_key,
        "biz_hour_key": row.partition_key,
        "status": row.status,
        "clear_mode": None,
        "rows_hint": row.rows_hint if row.status == "ok" else None,
        "message": None,
        "dag_id": row.dag_id,
        "run_id": row.run_id,
        "loaded_at": row.loaded_at,
    }


def query_starhub_load_records(
    db: Session,
    *,
    ingest_type: str | None = None,
    job_id: str | None = None,
    instance: str | None = None,
    schema: str | None = None,
    table: str | None = None,
    layer: str | None = None,
    from_partition: str | None = None,
    to_partition: str | None = None,
    status: str | None = None,
    limit: int = 200,
    offset: int = 0,
) -> tuple[list[dict[str, Any]], int]:
    """只读加载账本：CDC 映射 binlog/ods，湖仓同步 / 二三方采集读 hub_load_record。"""
    if ingest_type:
        ingest_type = ingest_type.strip().lower()
        if ingest_type not in _INGEST_TYPES:
            raise ValueError(f"illegal ingest_type: {ingest_type!r}")
    if layer:
        layer = layer.strip().lower()
        if layer not in _STARHUB_LAYER:
            raise ValueError(f"illegal layer: {layer!r}")
    if status:
        status = status.strip().lower()
        if status not in _VALID_STATUS:
            raise ValueError(f"illegal status: {status!r}")
    if instance:
        require_ident(instance, "instance")
    if schema:
        require_ident(schema, "schema")
    if table:
        require_ident(table, "table")

    items: list[dict[str, Any]] = []
    include_cdc = ingest_type in (None, "cdc")
    include_hub = ingest_type in (None, "jdbc", "api")
    if include_cdc:
        q = select(CdcLoadRecord)
        if instance:
            q = q.where(CdcLoadRecord.src_instance == instance)
        if schema:
            q = q.where(CdcLoadRecord.src_schema == schema)
        if table:
            q = q.where(CdcLoadRecord.src_table == table)
        if job_id:
            if "." not in job_id:
                include_cdc = False
            else:
                inst, sch = job_id.split(".", 1)
                q = q.where(CdcLoadRecord.src_instance == inst, CdcLoadRecord.src_schema == sch)
        if from_partition:
            q = q.where(CdcLoadRecord.biz_hour_key >= from_partition)
        if to_partition:
            q = q.where(CdcLoadRecord.biz_hour_key <= to_partition)
        if status:
            q = q.where(CdcLoadRecord.status == status)
        if include_cdc:
            for row in db.scalars(q).all():
                item = _cdc_record_out(row)
                if item is None:
                    continue
                if layer and item["layer"] != layer:
                    continue
                items.append(item)
    if include_hub:
        q = select(HubLoadRecord)
        if ingest_type in ("jdbc", "api"):
            q = q.where(HubLoadRecord.ingest_type == ingest_type)
        if job_id:
            q = q.where(HubLoadRecord.job_id == job_id)
        if from_partition:
            q = q.where(HubLoadRecord.partition_key >= from_partition)
        if to_partition:
            q = q.where(HubLoadRecord.partition_key <= to_partition)
        if status:
            q = q.where(HubLoadRecord.status == status)
        if layer:
            q = q.where(HubLoadRecord.layer == layer)
        jobs = {
            row.job_id: row
            for row in db.scalars(select(HubJob).where(not_deleted(HubJob))).all()
        }
        for row in db.scalars(q).all():
            job = jobs.get(row.job_id)
            if instance and (job is None or job.source_ref != instance):
                continue
            if schema and (job is None or job.schema_name != schema):
                continue
            if table and (job is None or job.table_name != table):
                continue
            items.append(_hub_record_out(row, job))
    items.sort(key=lambda x: (str(x.get("loaded_at") or ""), str(x.get("partition_key") or "")), reverse=True)
    total = len(items)
    return items[offset : offset + limit], total


def summarize_load_records(
    db: Session,
    *,
    biz_hour_key: str,
    instance: str | None = None,
    schema: str | None = None,
) -> dict:
    """上一小时 ODS/DWD 加载就绪：ok 数 / 对该小时有责任的启用表（或 DWD 配置）数。

    源表责任口径与 ODS 任务、落地闸门一致：first_hour_key 为空或 <= biz_hour_key。
    DWD 配置还必须在目标小时结束前已创建；当前小时新增配置不计入上一小时分母。
    layers.stg / stg_ok 仍返回，仅给存量加载记录。
    接入更晚的表（含当前小时新接入）不计入分母。
    """
    require_hour_key(biz_hour_key)
    if instance:
        require_ident(instance, "instance")
    if schema:
        require_ident(schema, "schema")

    enabled_tables = [
        t
        for t in cache.enabled_tables(db, instance=instance, schema=schema)
        if not t.first_hour_key or t.first_hour_key <= biz_hour_key
    ]
    enabled_keys = {
        (t.instance_name, t.schema_name, t.table_name) for t in enabled_tables
    }
    enabled_n = len(enabled_tables)

    rec_q = select(CdcLoadRecord).where(CdcLoadRecord.biz_hour_key == biz_hour_key)
    if instance:
        rec_q = rec_q.where(CdcLoadRecord.src_instance == instance)
    if schema:
        rec_q = rec_q.where(CdcLoadRecord.src_schema == schema)
    records = [
        r
        for r in db.scalars(rec_q).all()
        if (r.src_instance, r.src_schema, r.src_table) in enabled_keys
    ]

    def _bucket(rows: list[CdcLoadRecord]) -> dict[str, int]:
        ok = sum(1 for r in rows if r.status == "ok")
        failed = sum(1 for r in rows if r.status == "failed")
        skipped = sum(1 for r in rows if r.status == "skipped")
        return {"ok": ok, "failed": failed, "skipped": skipped, "total": len(rows)}

    stg = _bucket([r for r in records if r.layer == "stg"])
    ods = _bucket([r for r in records if r.layer == "ods"])
    stg["enabled"] = enabled_n
    ods["enabled"] = enabled_n

    dwd_q = select(CdcDwdTable).where(not_deleted(CdcDwdTable), CdcDwdTable.enabled == 1)
    if instance:
        dwd_q = dwd_q.where(CdcDwdTable.src_instance == instance)
    if schema:
        dwd_q = dwd_q.where(CdcDwdTable.src_schema == schema)
    dwd_enabled_keys = {
        (r.src_instance, r.src_schema, r.src_table, r.table_mode)
        for r in db.scalars(dwd_q).all()
        if (r.src_instance, r.src_schema, r.src_table) in enabled_keys
        and partition_hour_key(r.created_at) <= biz_hour_key
        and (not r.first_hour_key or r.first_hour_key <= biz_hour_key)
    }

    def _dwd_key(row: CdcLoadRecord) -> tuple[str, str, str, str] | None:
        layer = str(row.layer or "")
        if not layer.startswith("dwd_"):
            return None
        return (row.src_instance, row.src_schema, row.src_table, layer[4:])

    dwd_rows = [r for r in records if _dwd_key(r) in dwd_enabled_keys]
    dwd = _bucket(dwd_rows)
    dwd["enabled"] = len(dwd_enabled_keys)

    by_schema: dict[tuple[str, str], dict] = {}
    for t in enabled_tables:
        key = (t.instance_name, t.schema_name)
        item = by_schema.setdefault(
            key,
            {
                "instance": t.instance_name,
                "schema": t.schema_name,
                "enabled_tables": 0,
                "stg_ok": 0,
                "stg_failed": 0,
                "stg_skipped": 0,
                "stg_total": 0,
                "ods_ok": 0,
                "ods_failed": 0,
                "ods_skipped": 0,
                "ods_total": 0,
                "binlog_ok": 0,
                "binlog_failed": 0,
                "binlog_skipped": 0,
                "binlog_total": 0,
                "dwd_ok": 0,
                "dwd_failed": 0,
                "dwd_skipped": 0,
                "dwd_total": 0,
                "dwd_enabled": 0,
            },
        )
        item["enabled_tables"] += 1
    for inst, sch, _table, _mode in dwd_enabled_keys:
        item = by_schema.get((inst, sch))
        if item is not None:
            item["dwd_enabled"] += 1
    for r in records:
        key = (r.src_instance, r.src_schema)
        item = by_schema.get(key)
        if item is None:
            continue
        layer = str(r.layer or "")
        if layer in ("stg", "ods"):
            item[f"{layer}_{r.status}"] += 1
            item[f"{layer}_total"] += 1
        elif layer.startswith("dwd_") and _dwd_key(r) in dwd_enabled_keys:
            item[f"dwd_{r.status}"] += 1
            item["dwd_total"] += 1
    for item in by_schema.values():
        item["binlog_ok"] = item["ods_ok"]
        item["binlog_failed"] = item["ods_failed"]
        item["binlog_skipped"] = item["ods_skipped"]
        item["binlog_total"] = item["ods_total"]
        item["warehouse_ok"] = item["dwd_ok"]
        item["warehouse_failed"] = item["dwd_failed"]
        item["warehouse_skipped"] = item["dwd_skipped"]
        item["warehouse_total"] = item["dwd_total"]
        item["warehouse_enabled"] = item["dwd_enabled"]

    return {
        "biz_hour_key": biz_hour_key,
        "partition_timezone": partition_tz_name(),
        "enabled_tables": enabled_n,
        "layers": {"stg": stg, "ods": ods, "dwd": dwd, "binlog": ods, "warehouse": dwd},
        "by_schema": [by_schema[k] for k in sorted(by_schema)],
    }


def ingest_volume_grain(hour_count: int) -> str:
    """小时跨度 ≤ 7 天用 hour，否则 day。"""
    if hour_count < 1:
        raise ValueError("hour range is empty")
    if hour_count <= INGEST_VOLUME_HOUR_GRAIN_MAX:
        return "hour"
    return "day"


def ingest_volume_hour_count(from_hour: str, to_hour: str) -> int:
    """闭区间小时数；超过 31 天则拒绝。不展开小时列表。"""
    from_hour = require_hour_key(from_hour)
    to_hour = require_hour_key(to_hour)
    start = datetime(
        int(from_hour[0:4]),
        int(from_hour[4:6]),
        int(from_hour[6:8]),
        int(from_hour[8:10]),
    )
    end = datetime(
        int(to_hour[0:4]),
        int(to_hour[4:6]),
        int(to_hour[6:8]),
        int(to_hour[8:10]),
    )
    if start > end:
        raise ValueError("from_hour must be <= to_hour")
    count = int((end - start).total_seconds() // 3600) + 1
    if count > MAX_INGEST_VOLUME_HOURS:
        raise ValueError(f"hour range exceeds {MAX_INGEST_VOLUME_HOURS} hours")
    return count


def ingest_volume_buckets(from_hour: str, to_hour: str, grain: str) -> list[str]:
    """生成闭区间 bucket 列表（hour=yyyyMMddHH，day=yyyyMMdd）。"""
    from_hour = require_hour_key(from_hour)
    to_hour = require_hour_key(to_hour)
    ingest_volume_hour_count(from_hour, to_hour)
    if grain == "hour":
        return hour_key_range(from_hour, to_hour, max_hours=MAX_INGEST_VOLUME_HOURS)
    if grain != "day":
        raise ValueError(f"illegal grain: {grain!r}")
    start = datetime.strptime(from_hour[:8], "%Y%m%d")
    end = datetime.strptime(to_hour[:8], "%Y%m%d")
    out: list[str] = []
    cur = start
    while cur <= end:
        out.append(cur.strftime("%Y%m%d"))
        cur += timedelta(days=1)
        if len(out) > MAX_INGEST_VOLUME_DAYS:
            raise ValueError(f"hour range exceeds {MAX_INGEST_VOLUME_DAYS} days")
    return out


def fill_ingest_volume_points(
    buckets: list[str], rows_by_bucket: dict[str, int]
) -> list[dict]:
    """按 bucket 补零，保持曲线连续。"""
    return [{"bucket": key, "rows": int(rows_by_bucket.get(key, 0))} for key in buckets]


def _hub_partition_in_range(partition_key: str, start: str, end: str) -> bool:
    key = (partition_key or "").strip()
    if len(key) == 10:
        return start <= key <= end
    if len(key) == 8:
        return start[:8] <= key <= end[:8]
    if len(key) == 6:
        return start[:6] <= key <= end[:6]
    return False


def _hub_bucket(partition_key: str, grain: str) -> str:
    key = (partition_key or "").strip()
    if grain == "day":
        return key[:8] if len(key) >= 8 else key
    if len(key) == 10:
        return key
    if len(key) == 8:
        return f"{key}00"
    if len(key) == 6:
        return f"{key}0100"
    return key


def query_ingest_volume(
    db: Session,
    *,
    from_hour: str,
    to_hour: str,
    instance: str | None = None,
    schema: str | None = None,
    table: str | None = None,
    ingest_type: str | None = None,
    job_id: str | None = None,
) -> dict:
    """接入数据量：CDC 计 ODS（Binlog）成功行数；湖仓同步 / 二三方采集计 ODS 成功行数。"""
    start = require_hour_key(from_hour)
    end = require_hour_key(to_hour)
    grain = ingest_volume_grain(ingest_volume_hour_count(start, end))
    if ingest_type:
        ingest_type = ingest_type.strip().lower()
        if ingest_type not in _INGEST_TYPES:
            raise ValueError(f"illegal ingest_type: {ingest_type!r}")
    if instance:
        require_ident(instance, "instance")
    if schema:
        require_ident(schema, "schema")
    if table:
        require_ident(table, "table")
    if schema and not instance:
        raise ValueError("schema requires instance")
    if table and not schema:
        raise ValueError("table requires schema")

    raw: dict[str, int] = {}
    include_cdc = ingest_type in (None, "cdc")
    include_hub = ingest_type in (None, "jdbc", "api")
    if include_cdc:
        if grain == "day":
            bucket_expr = func.substr(CdcLoadRecord.biz_hour_key, 1, 8)
        else:
            bucket_expr = CdcLoadRecord.biz_hour_key
        stmt = (
            select(
                bucket_expr.label("bucket"),
                func.coalesce(func.sum(func.coalesce(CdcLoadRecord.rows_hint, 0)), 0).label(
                    "rows"
                ),
            )
            .where(CdcLoadRecord.layer == INGEST_VOLUME_LAYER)
            .where(CdcLoadRecord.status == INGEST_VOLUME_OK_STATUS)
            .where(CdcLoadRecord.biz_hour_key >= start)
            .where(CdcLoadRecord.biz_hour_key <= end)
        )
        if instance:
            stmt = stmt.where(CdcLoadRecord.src_instance == instance)
        if schema:
            stmt = stmt.where(CdcLoadRecord.src_schema == schema)
        if table:
            stmt = stmt.where(CdcLoadRecord.src_table == table)
        if job_id and "." in job_id:
            inst, sch = job_id.split(".", 1)
            stmt = stmt.where(CdcLoadRecord.src_instance == inst, CdcLoadRecord.src_schema == sch)
        stmt = stmt.group_by(bucket_expr)
        for row in db.execute(stmt):
            raw[str(row.bucket)] = raw.get(str(row.bucket), 0) + int(row.rows or 0)
    if include_hub:
        q = select(HubLoadRecord).where(
            HubLoadRecord.layer == "ods",
            HubLoadRecord.status == INGEST_VOLUME_OK_STATUS,
        )
        if ingest_type in ("jdbc", "api"):
            q = q.where(HubLoadRecord.ingest_type == ingest_type)
        if job_id:
            q = q.where(HubLoadRecord.job_id == job_id)
        jobs = {
            row.job_id: row
            for row in db.scalars(select(HubJob).where(not_deleted(HubJob))).all()
        }
        for row in db.scalars(q).all():
            if not _hub_partition_in_range(row.partition_key, start, end):
                continue
            job = jobs.get(row.job_id)
            if instance and (job is None or job.source_ref != instance):
                continue
            if schema and (job is None or job.schema_name != schema):
                continue
            if table and (job is None or job.table_name != table):
                continue
            bucket = _hub_bucket(row.partition_key, grain)
            raw[bucket] = raw.get(bucket, 0) + int(row.rows_hint or 0)
    buckets = ingest_volume_buckets(start, end, grain)
    points = fill_ingest_volume_points(buckets, raw)
    total_rows = sum(p["rows"] for p in points)
    return {
        "from_hour": start,
        "to_hour": end,
        "grain": grain,
        "unit": "rows",
        "layer": INGEST_VOLUME_LAYER,
        "partition_timezone": partition_tz_name(),
        "total_rows": total_rows,
        "has_rows": total_rows > 0 or any(
            (p.get("rows") or 0) > 0 for p in points
        ),
        "points": points,
    }


def delete_load_record(
    db: Session,
    *,
    instance: str,
    schema: str,
    table: str,
    layer: str,
    biz_hour_key: str,
) -> str:
    """删除一条加载记录，解除 Dataphin 重跑 skip。不删仓内数据。

    删 layer=ods 时同时解开该小时 Signal③（ods_consumed / is_ready），
    landing_ready 保留，避免强制重跑窗口下游仍视为分区就绪。
    """
    from app.serialize import dt_iso
    from app.services.catalog import audit

    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    table = require_ident(table, "table")
    layer = _require_layer(layer)
    require_hour_key(biz_hour_key)
    row = get_by_business_key(db, CdcLoadRecord, (instance, schema, table, layer, biz_hour_key))
    if row is None:
        raise KeyError(
            f"load record not found: {instance}.{schema}.{table}.{layer}.{biz_hour_key}"
        )
    target = f"{instance}.{schema}.{table}.{layer}.{biz_hour_key}"
    audit(
        db,
        "delete_load_record",
        target,
        {
            "status": row.status,
            "clear_mode": row.clear_mode,
            "rows_hint": row.rows_hint,
            "message": row.message,
            "loaded_at": dt_iso(row.loaded_at),
        },
    )
    db.delete(row)
    if layer == "ods":
        from app.services.readiness import reset_ods_signal3
        from app.services.starrocks_sync import sync_readiness_batch

        ready = get_by_business_key(db, CdcPartitionReadiness, (instance, schema, table, biz_hour_key))
        if ready is not None:
            reset_ods_signal3(ready)
            db.flush()
            sync_readiness_batch([ready])
    return target
