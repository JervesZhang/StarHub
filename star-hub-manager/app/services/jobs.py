"""统一接入任务：CDC / S3 / JDBC / API。提交后待标注，审批通过才创建 Connector 与 DAG。"""

from __future__ import annotations

from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.auth import current_operator
from app.config import get_settings
from app.exceptions import ConflictError, DependencyNotConfigured
from app.models import (
    CdcDwdTable,
    CdcSchema,
    CdcTable,
    HubDoneObservation,
    HubJob,
    HubJobSchemaHistory,
    HubJobSchemaLatest,
)
from app.schemas import SchemaCreate, SchemaEnable
from app.serialize import dt_iso
from app.services import catalog, classify, dag_registry, ods_names, s3_path
from app.services.s3_sources import resolve_cdc_source
from app.soft_delete import is_alive, mark_deleted, not_deleted
from app.tz import now_utc_naive, partition_tz_name

INGEST_TYPES = frozenset({"cdc", "s3", "jdbc", "api"})
DEFAULT_RETRIES = {
    "done_ready": {"retries": 3, "retry_delay_sec": 60},
    "schema_load": {"retries": 3, "retry_delay_sec": 60},
    "binlog_load": {"retries": 3, "retry_delay_sec": 60},
    "ods_load": {"retries": 3, "retry_delay_sec": 60},
}


def _default_retries(ingest_type: str, create_lake: bool) -> dict[str, dict[str, int]]:
    return {kind: dict(DEFAULT_RETRIES[kind]) for kind in ods_names.job_run_kinds(ingest_type, create_lake)}


def _schedule(body: dict[str, Any], *, ingest_type: str, create_lake: bool) -> dict[str, Any]:
    cdc = ingest_type == "cdc"
    freq = "hourly" if cdc else (body.get("frequency") or body.get("schedule", {}).get("frequency") or "hourly")
    run_at = body.get("run_at") or (body.get("schedule") or {}).get("run_at") or ("05" if freq == "hourly" else "01:00")
    retries = (
        body.get("retries_by_kind")
        or (body.get("schedule") or {}).get("retries_by_kind")
        or _default_retries(ingest_type, create_lake)
    )
    fmt = {"hourly": "yyyyMMddHH", "daily": "yyyyMMdd", "weekly": "yyyyMMdd", "monthly": "yyyyMM"}[freq]
    return {
        "frequency": freq,
        "run_at": run_at,
        "partition_key_fmt": fmt,
        "retries_by_kind": retries,
    }


def _last_done_status(db: Session, job_id: str) -> str | None:
    row = db.scalar(
        select(HubDoneObservation)
        .where(HubDoneObservation.job_id == job_id, HubDoneObservation.kind == "data")
        .order_by(HubDoneObservation.partition_key.desc())
    )
    return row.status if row is not None else None


def _ods_count(
    db: Session,
    *,
    ingest_type: str,
    create_lake: bool,
    instance: str | None,
    schema: str | None,
    ods_target: dict[str, Any] | None,
) -> int | None:
    if not create_lake:
        return None
    if ingest_type == "cdc" and instance and schema:
        n = db.scalar(
            select(func.count())
            .select_from(CdcDwdTable)
            .where(
                CdcDwdTable.src_instance == instance,
                CdcDwdTable.src_schema == schema,
                not_deleted(CdcDwdTable),
            )
        )
        return int(n or 0)
    return 1 if ods_target else 1


def _overview(create_lake: bool) -> dict[str, Any]:
    return {
        "extract_status": "未开始",
        "done_ready": "未开始",
        "ods_status": "未开始" if create_lake else "不入湖",
    }


def job_out(row: HubJob, db: Session | None = None) -> dict[str, Any]:
    landing = row.landing_json or {}
    payload = {
        "job_id": row.job_id,
        "job_name": row.job_name,
        "ingest_type": row.ingest_type,
        "source_type": row.source_type,
        "lifecycle": row.lifecycle,
        "enabled": bool(row.enabled),
        "source_ref": row.source_ref,
        "instance": row.source_ref if row.ingest_type == "cdc" else None,
        "s3_source": row.s3_source,
        "create_lake": bool(row.create_lake),
        "schema_name": row.schema_name,
        "table": row.table_name,
        "landing": landing,
        "schedule": row.schedule_json,
        "ods_target": row.ods_target_json,
        "extract": row.extract_json,
        "producer": row.producer_json,
        "classify_deferred": bool(row.classify_deferred),
        "created_by": row.created_by,
        "updated_by": row.updated_by,
        "created_at": dt_iso(row.created_at),
        "updated_at": dt_iso(row.updated_at),
        "object": _object_label(row),
        "run_status": _run_status(row),
        "last_done_status": None,
        "ods_count": None if not row.create_lake else 1,
        "overview": _overview(bool(row.create_lake)),
    }
    if db is not None:
        payload["last_done_status"] = _last_done_status(db, row.job_id)
        payload["ods_count"] = _ods_count(
            db,
            ingest_type=row.ingest_type,
            create_lake=bool(row.create_lake),
            instance=row.source_ref if row.ingest_type == "cdc" else None,
            schema=row.schema_name,
            ods_target=row.ods_target_json,
        )
        latest = db.scalar(select(HubJobSchemaLatest).where(HubJobSchemaLatest.job_id == row.job_id))
        payload["registered_schema"] = list(latest.columns_json or []) if latest is not None else []
    return payload


def _object_label(row: HubJob) -> str:
    if row.ingest_type == "cdc":
        return f"{row.source_ref}.{row.schema_name}"
    if row.ingest_type == "jdbc":
        extract = row.extract_json or {}
        return f"{row.source_ref}.{extract.get('schema') or row.schema_name}.{extract.get('source_table') or row.table_name}"
    if row.ingest_type == "api":
        p = row.producer_json or {}
        return f"{p.get('source_type')}.{p.get('source_name')}.{p.get('module')}.{p.get('table')}"
    landing = row.landing_json or {}
    return landing.get("path") or row.job_name


def _cdc_schema_to_job(sch: CdcSchema) -> dict[str, Any]:
    jid = ods_names.cdc_job_id(sch.instance_name, sch.schema_name)
    return {
        "job_id": jid,
        "job_name": jid,
        "ingest_type": "cdc",
        "source_type": None,
        "lifecycle": "enabled" if sch.enabled else "disabled",
        "enabled": bool(sch.enabled),
        "source_ref": sch.instance_name,
        "instance": sch.instance_name,
        "s3_source": "",
        "create_lake": True,
        "schema_name": sch.schema_name,
        "table": None,
        "landing": {},
        "schedule": {"frequency": "hourly"},
        "ods_target": None,
        "extract": None,
        "producer": None,
        "classify_deferred": False,
        "created_by": sch.created_by,
        "updated_by": sch.updated_by,
        "created_at": dt_iso(sch.created_at),
        "updated_at": dt_iso(sch.updated_at),
        "object": jid,
        "run_status": "running" if sch.enabled else "disabled",
        "last_done_status": None,
        "ods_count": None,
        "overview": _overview(True),
    }


def _mapped_cdc_job(db: Session, job_id: str) -> dict[str, Any] | None:
    if "." not in job_id:
        return None
    instance, schema = job_id.split(".", 1)
    sch = db.scalar(
        select(CdcSchema).where(
            CdcSchema.instance_name == instance,
            CdcSchema.schema_name == schema,
            not_deleted(CdcSchema),
        )
    )
    if not is_alive(sch):
        return None
    return _cdc_schema_to_job(sch)


def _run_status(row: HubJob) -> str:
    if row.lifecycle == "pending_classify":
        return "pending_classify"
    if row.lifecycle == "pending_approval":
        return "pending_approval"
    if not row.enabled:
        return "disabled"
    if row.ingest_type in ("s3", "api"):
        return "registered"
    return "running"


def get_job(db: Session, job_id: str) -> HubJob:
    row = db.scalar(select(HubJob).where(HubJob.job_id == job_id, not_deleted(HubJob)))
    if not is_alive(row):
        raise KeyError(f"job not found: {job_id}")
    return row


def job_detail(db: Session, job_id: str) -> dict[str, Any]:
    """详情优先读 hub_job；仅 CDC 实例 API 创建的库回退映射为 Job。"""
    row = db.scalar(select(HubJob).where(HubJob.job_id == job_id, not_deleted(HubJob)))
    if is_alive(row):
        return job_out(row, db)
    mapped = _mapped_cdc_job(db, job_id)
    if mapped is None:
        raise KeyError(f"job not found: {job_id}")
    mapped["last_done_status"] = _last_done_status(db, job_id)
    mapped["ods_count"] = _ods_count(
        db,
        ingest_type="cdc",
        create_lake=True,
        instance=mapped.get("instance"),
        schema=mapped.get("schema_name"),
        ods_target=None,
    )
    return mapped


def list_jobs(
    db: Session,
    *,
    keyword: str | None = None,
    ingest_type: str | None = None,
    source: str | None = None,
    run_status: str | None = None,
    missing_done: bool = False,
) -> list[dict[str, Any]]:
    rows = db.scalars(
        select(HubJob).where(not_deleted(HubJob)).order_by(HubJob.updated_at.desc())
    ).all()
    # 兼容仅走 CDC 实例 API 创建、尚未写入 hub_job 的库
    existing_ids = {r.job_id for r in rows}
    schemas = db.scalars(select(CdcSchema).where(not_deleted(CdcSchema))).all()
    mapped = [job_out(r, db) for r in rows]
    for sch in schemas:
        item = _cdc_schema_to_job(sch)
        if item["job_id"] in existing_ids:
            continue
        item["last_done_status"] = _last_done_status(db, item["job_id"])
        item["ods_count"] = _ods_count(
            db,
            ingest_type="cdc",
            create_lake=True,
            instance=item.get("instance"),
            schema=item.get("schema_name"),
            ods_target=None,
        )
        mapped.append(item)
    out = []
    for item in mapped:
        if ingest_type and item["ingest_type"] != ingest_type:
            continue
        if source and item.get("source_ref") != source and item.get("s3_source") != source:
            continue
        if run_status and item.get("run_status") != run_status and item.get("lifecycle") != run_status:
            continue
        if keyword:
            blob = " ".join(
                str(item.get(k) or "")
                for k in ("job_name", "job_id", "schema_name", "table", "source_ref", "object")
            ).lower()
            if keyword.lower() not in blob:
                continue
        if missing_done and item.get("last_done_status") != "missing":
            continue
        out.append(item)
    return out


def _register_schema(db: Session, job_id: str, columns: list[dict[str, Any]]) -> None:
    now = now_utc_naive()
    latest = db.scalar(select(HubJobSchemaLatest).where(HubJobSchemaLatest.job_id == job_id))
    version = 1
    if latest is None:
        db.add(
            HubJobSchemaLatest(
                job_id=job_id, version=1, columns_json=columns, registered_at=now
            )
        )
    else:
        version = int(latest.version) + 1
        latest.version = version
        latest.columns_json = columns
        latest.registered_at = now
    db.add(
        HubJobSchemaHistory(
            job_id=job_id, version=version, columns_json=columns, registered_at=now
        )
    )


def _cdc_tables_for_classify(
    db: Session, instance: str, schema: str, body: dict[str, Any]
) -> list[dict[str, Any]]:
    tables = body.get("tables") or []
    latest: dict[str, list[dict[str, Any]]] = {}
    try:
        from app.services.schema_query import mysql_latest

        for item in mysql_latest(instance, schema, db=db, include_columns=True) or []:
            cols = []
            for col in item.get("columns") or []:
                cols.append(
                    {
                        "name": col.get("name") or col.get("column_name"),
                        "type": col.get("type") or col.get("data_type") or col.get("column_type") or "",
                    }
                )
            latest[str(item.get("table_name") or "")] = cols
    except Exception:
        latest = {}
    return [{"table_name": t, "columns": latest.get(t) or body.get("registered_schema") or []} for t in tables]


def create_job(db: Session, body: dict[str, Any]) -> dict[str, Any]:
    ingest_type = (body.get("ingest_type") or "").strip().lower()
    if ingest_type not in INGEST_TYPES:
        raise ValueError("ingest_type must be cdc|s3|jdbc|api")
    create_lake = bool(body.get("create_lake", True))
    s3_name = body.get("s3_source")
    s3_row = resolve_cdc_source(db, s3_name, create_lake=create_lake)
    now = now_utc_naive()
    operator = current_operator()
    schedule = _schedule(body, ingest_type=ingest_type, create_lake=create_lake)
    payload = dict(body)
    if ingest_type == "cdc":
        instance = body.get("instance") or body.get("source_ref")
        schema = body.get("schema_name")
        if not instance or not schema:
            raise ValueError("instance and schema_name required")
        job_id = ods_names.cdc_job_id(instance, schema)
        job_name = job_id
        source_ref = instance
        table_name = None
        landing = {
            "s3_source": s3_row.name,
            "bucket": s3_row.bucket,
            "path": f"{get_settings().workspace_name}/data_integration/cdc/{instance}/{schema}/",
            "format": "parquet",
            "timezone": partition_tz_name(),
        }
        producer = None
        extract = None
        ods_target = body.get("ods_target")
        tables = body.get("tables") or []
        if not tables:
            raise ValueError("tables required")
        classify_tables = _cdc_tables_for_classify(db, instance, schema, body)
        source_type = None
    else:
        source_type = body.get("source_type")
        extract = body.get("extract")
        producer = body.get("producer")
        path = (body.get("path") or (body.get("landing") or {}).get("path") or "").strip()
        parsed = None
        if ingest_type in ("s3", "api"):
            if not path:
                raise ValueError("path required")
            parsed = s3_path.parse_s3_path(path)
            source_type = parsed.get("source_type") if ingest_type == "api" else parsed.get("source_type")
        if ingest_type == "jdbc":
            extract = extract or {}
            src_schema = extract.get("schema") or body.get("schema_name")
            src_table = extract.get("source_table") or extract.get("table")
            source_ref = body.get("jdbc_source") or body.get("source_ref")
            src_instance = body.get("jdbc_instance") or ""
            if source_ref:
                from app.services.jdbc_sources import get_source as get_jdbc_source

                src_instance = get_jdbc_source(db, str(source_ref)).instance_name
            load_mode = extract.get("load_mode") or body.get("load_mode") or "incr"
            if load_mode == "inc":
                load_mode = "incr"
            freq = schedule["frequency"]
            ods_table = ods_names.jdbc_ods(src_schema, src_table, src_instance or body.get("source_ref"), load_mode, freq)
            job_id = ods_table
            job_name = ods_table
            table_name = src_table
            schema_name = src_schema
            landing = {
                "s3_source": s3_row.name,
                "bucket": s3_row.bucket,
                "path": (
                    f"{get_settings().workspace_name}/data_integration/jdbc/"
                    f"{src_instance or source_ref}/{src_schema}/{src_table}/{load_mode}/"
                ),
                "format": "parquet",
                "timezone": partition_tz_name(),
                "load_mode": load_mode,
            }
        else:
            parsed = parsed or s3_path.parse_s3_path(path)
            freq = schedule["frequency"]
            load_mode = parsed.get("load_mode") or "incr"
            if parsed["ingest_type"] == "cdc" or parsed.get("source_type") == "cdc":
                ods_table = ods_names.s3_cdc_ods(parsed["schema"], parsed["table"], parsed["instance"])
            elif parsed.get("source_type") == "jdbc" or parsed["ingest_type"] == "jdbc":
                ods_table = ods_names.jdbc_ods(
                    parsed["schema"], parsed["table"], parsed["instance"], load_mode, freq
                )
            else:
                ods_table = ods_names.api_ods(
                    parsed["source_type"],
                    parsed["source_name"],
                    parsed["table"],
                    parsed["module"],
                    load_mode,
                    freq,
                )
            job_id = ods_table
            job_name = ods_table
            source_ref = s3_row.name
            table_name = parsed.get("table")
            schema_name = parsed.get("schema")
            landing = {
                "s3_source": s3_row.name,
                "bucket": s3_row.bucket,
                "path": parsed["path"],
                "format": "parquet",
                "timezone": partition_tz_name(),
                "load_mode": parsed.get("load_mode"),
            }
            producer = producer or {
                k: parsed.get(k)
                for k in (
                    "source_type",
                    "collect_method",
                    "source_name",
                    "module",
                    "table",
                    "load_mode",
                    "instance",
                    "schema",
                    "topic",
                )
            }
        ods_target = body.get("ods_target")
        if create_lake:
            if not ods_target:
                ods_target = {}
            ods_target["catalog"] = get_settings().databricks_catalog
            ods_target["table"] = job_name
            if not ods_target.get("schema"):
                schemas = [x.strip() for x in get_settings().warehouse_schemas.split(",") if x.strip()]
                ods_target["schema"] = schemas[0] if schemas else get_settings().databricks_ods_schema
            if ingest_type != "cdc" and ods_target.get("partition_live_number") is None:
                ods_target["partition_live_number"] = 720 if schedule["frequency"] == "hourly" else 90
        else:
            ods_target = None
        classify_tables = [
            {
                "table_name": table_name or job_name,
                "columns": body.get("registered_schema") or [],
            }
        ]
        if ingest_type in ("s3", "api") and not (body.get("registered_schema") or []):
            raise ValueError("registered_schema required")
        if ingest_type == "api" and len(body.get("registered_schema") or []) < 1:
            raise ValueError("API schema requires at least 1 column")
        schema = schema_name

    existing = db.scalar(select(HubJob).where(HubJob.job_id == job_id))
    if is_alive(existing):
        raise ConflictError(f"job already exists: {job_id}")
    row = existing or HubJob(job_id=job_id, created_at=now, created_by=operator)
    row.job_name = job_name
    row.ingest_type = ingest_type
    row.source_type = source_type if ingest_type != "cdc" else None
    row.lifecycle = "pending_classify"
    row.enabled = 0
    row.source_ref = source_ref
    row.s3_source = s3_row.name
    row.create_lake = 1 if create_lake else 0
    if ingest_type == "cdc":
        row.schema_name = body.get("schema_name")
        row.table_name = None
    else:
        row.schema_name = schema_name
        row.table_name = table_name
    row.landing_json = landing
    row.schedule_json = schedule
    row.ods_target_json = ods_target if ingest_type != "cdc" else body.get("ods_target")
    row.extract_json = extract if ingest_type == "jdbc" else None
    row.producer_json = producer if ingest_type != "cdc" else None
    row.payload_json = payload
    row.classify_deferred = 1 if body.get("classify_deferred") else 0
    row.updated_by = operator
    row.updated_at = now
    row.deleted_at = None
    if existing is None:
        db.add(row)
    db.flush()
    if ingest_type != "cdc":
        _register_schema(db, job_id, list(body.get("registered_schema") or []))
    classify.create_tasks_for_job(db, row, classify_tables)
    return job_out(row, db)


def publish_job(db: Session, job_id: str) -> dict[str, Any]:
    """接入审批通过后创建 Connector / 登记 DAG，任务置为启用。"""
    job = get_job(db, job_id)
    if job.lifecycle not in ("pending_approval", "disabled"):
        if job.lifecycle == "pending_classify":
            raise ValueError("classify is not complete")
    payload = job.payload_json or {}
    if job.ingest_type == "cdc":
        body = SchemaCreate(
            schema_name=job.schema_name,
            tables=list(payload.get("tables") or []),
            source_connector_mode=payload.get("source_connector_mode") or "schema",
            ods_tables=payload.get("ods_tables") or payload.get("dwd_tables") or [],
            s3_source=job.s3_source,
            create_lake=bool(job.create_lake),
        )
        catalog.create_schema(db, job.source_ref, body)
        tables = list(payload.get("tables") or [])
        dwd = []
        for item in payload.get("dwd_tables") or payload.get("ods_tables") or []:
            mode = item.get("table_mode") or item.get("mode")
            src = item.get("src_table") or item.get("table")
            if src and mode:
                dwd.append((src, mode))
        specs = ods_names.cdc_dags(
            job.source_ref, job.schema_name or "", tables, dwd, create_lake=bool(job.create_lake)
        )
    elif job.ingest_type == "jdbc":
        specs = ods_names.jdbc_dags(job.job_name, create_lake=bool(job.create_lake))
    else:
        specs = ods_names.s3_api_dags(job.job_name, create_lake=bool(job.create_lake))
    dag_registry.replace_job_dags(db, job.job_id, specs, job.schedule_json)
    job.lifecycle = "enabled"
    job.enabled = 1
    job.updated_at = now_utc_naive()
    job.updated_by = current_operator()
    db.flush()
    return job_out(job, db)


def disable_job(db: Session, job_id: str) -> dict[str, Any]:
    job = get_job(db, job_id)
    if job.ingest_type == "cdc" and job.enabled:
        catalog.disable_schema(db, job.source_ref, job.schema_name or "")
    dag_registry.pause_job_dags(db, job.job_id, True)
    job.enabled = 0
    job.lifecycle = "disabled"
    job.updated_at = now_utc_naive()
    job.updated_by = current_operator()
    db.flush()
    return job_out(job, db)


def enable_job(db: Session, job_id: str, body: dict[str, Any]) -> dict[str, Any]:
    job = get_job(db, job_id)
    if job.lifecycle in ("pending_classify", "pending_approval"):
        raise ValueError("job is not approved")
    if job.ingest_type == "cdc":
        enable_body = SchemaEnable(
            tables=list(body.get("tables") or []),
            source_connector_mode=body.get("source_connector_mode") or "schema",
            ods_tables=body.get("ods_targets") or body.get("ods_tables") or [],
            s3_source=job.s3_source,
            create_lake=bool(job.create_lake),
        )
        catalog.enable_schema(db, job.source_ref, job.schema_name or "", enable_body)
    dag_registry.pause_job_dags(db, job.job_id, False)
    job.enabled = 1
    job.lifecycle = "enabled"
    job.updated_at = now_utc_naive()
    db.flush()
    return job_out(job, db)


def update_schedule(db: Session, job_id: str, body: dict[str, Any]) -> dict[str, Any]:
    job = get_job(db, job_id)
    schedule = dict(job.schedule_json or {})
    if body.get("frequency") and body.get("frequency") != schedule.get("frequency"):
        raise ValueError("frequency cannot be changed after create")
    if body.get("run_at"):
        schedule["run_at"] = body["run_at"]
    if body.get("retries_by_kind"):
        schedule["retries_by_kind"] = body["retries_by_kind"]
    job.schedule_json = schedule
    job.updated_at = now_utc_naive()
    dag_registry.update_schedule(db, job.job_id, schedule)
    db.flush()
    return job_out(job, db)


def update_ods_target(db: Session, job_id: str, body: dict[str, Any]) -> dict[str, Any]:
    job = get_job(db, job_id)
    if job.ingest_type == "cdc":
        raise ValueError("CDC ODS target is managed by dwd-tables APIs")
    if not job.create_lake:
        raise ValueError("create_lake=false jobs have no ODS target")
    target = dict(job.ods_target_json or {})
    allowed = [x.strip() for x in get_settings().warehouse_schemas.split(",") if x.strip()]
    if body.get("schema"):
        if allowed and body["schema"] not in allowed:
            raise ValueError("schema is not in warehouse schema list")
        target["schema"] = body["schema"]
    if "pk_columns" in body:
        target["pk_columns"] = body.get("pk_columns") or ""
    if body.get("partition_live_number") is not None:
        n = int(body["partition_live_number"])
        if n <= 0:
            raise ValueError("partition_live_number must be positive")
        target["partition_live_number"] = n
    target["catalog"] = get_settings().databricks_catalog
    target["table"] = job.job_name
    job.ods_target_json = target
    job.updated_at = now_utc_naive()
    db.flush()
    return job_out(job, db)


def job_schema(db: Session, job_id: str) -> dict[str, Any]:
    get_job(db, job_id)
    row = db.scalar(select(HubJobSchemaLatest).where(HubJobSchemaLatest.job_id == job_id))
    if row is None:
        return {"job_id": job_id, "version": 0, "columns": []}
    return {
        "job_id": job_id,
        "version": row.version,
        "columns": row.columns_json,
        "registered_at": dt_iso(row.registered_at),
    }


def job_schema_history(db: Session, job_id: str) -> dict[str, Any]:
    get_job(db, job_id)
    rows = db.scalars(
        select(HubJobSchemaHistory)
        .where(HubJobSchemaHistory.job_id == job_id)
        .order_by(HubJobSchemaHistory.version.desc())
    ).all()
    return {
        "job_id": job_id,
        "count": len(rows),
        "items": [
            {
                "version": r.version,
                "columns": r.columns_json,
                "registered_at": dt_iso(r.registered_at),
            }
            for r in rows
        ],
    }


def extract_now(db: Session, job_id: str, partition_key: str) -> dict[str, Any]:
    from app.services import airflow_client

    job = get_job(db, job_id)
    if job.ingest_type != "jdbc":
        raise ValueError("extract is only for JDBC jobs")
    if not partition_key:
        raise ValueError("partition_key required")
    dag_id = ods_names.jdbc_dag_id(job.job_name, create_lake=bool(job.create_lake))
    if not airflow_client.configured():
        raise DependencyNotConfigured("Airflow is not configured")
    return airflow_client.trigger_dag(dag_id, {"partition_key": partition_key, "job_id": job_id})
