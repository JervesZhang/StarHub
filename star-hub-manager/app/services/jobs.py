"""统一接入任务：CDC 同步 / 湖仓同步 / 二三方采集。提交后进入接入审批，通过后才创建 Connector 与 DAG。"""

from __future__ import annotations

from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.auth import current_operator
from app.config import get_settings
from app.exceptions import ConflictError, DependencyNotConfigured
from app.models import (
    CdcApprovalRequest,
    CdcDwdTable,
    CdcSchema,
    HubDag,
    HubDoneObservation,
    HubJob,
    HubJobSchemaHistory,
    HubJobSchemaLatest,
)
from app.schemas import SchemaCreate, SchemaEnable
from app.serialize import dt_iso
from app.services import catalog, dag_registry, ods_names
from app.services.jdbc_sources import get_source as get_jdbc_source
from app.services.jdbc_sources import require_remote_region
from app.services.s3_sources import resolve_unique_source
from app.soft_delete import is_alive, not_deleted
from app.tz import now_utc_naive, partition_tz_name

INGEST_TYPES = frozenset({"cdc", "jdbc", "api"})
CONSOLE_INGEST_TYPES = frozenset({"cdc", "jdbc"})
DEFAULT_RETRIES = {
    "schema_load": {"retries": 3, "retry_delay_sec": 60},
    "binlog_load": {"retries": 3, "retry_delay_sec": 60},
    "ods_load": {"retries": 3, "retry_delay_sec": 60},
}


def _default_retries(ingest_type: str) -> dict[str, dict[str, int]]:
    return {kind: dict(DEFAULT_RETRIES[kind]) for kind in ods_names.job_run_kinds(ingest_type)}


def _schedule(body: dict[str, Any], *, ingest_type: str) -> dict[str, Any]:
    cdc = ingest_type == "cdc"
    freq = "hourly" if cdc else (body.get("frequency") or body.get("schedule", {}).get("frequency") or "hourly")
    default_run_at = "05" if freq == "hourly" else ("1 01:00" if freq in ("weekly", "monthly") else "01:00")
    run_at = body.get("run_at") or (body.get("schedule") or {}).get("run_at") or default_run_at
    retries = (
        body.get("retries_by_kind")
        or (body.get("schedule") or {}).get("retries_by_kind")
        or _default_retries(ingest_type)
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
    instance: str | None,
    schema: str | None,
    ods_target: dict[str, Any] | None,
) -> int | None:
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


def _overview() -> dict[str, Any]:
    return {
        "extract_status": "未开始",
        "ods_status": "未开始",
        "modeled": False,
    }


def _run_label(state: str | None) -> str:
    value = (state or "").strip().lower()
    if value == "success":
        return "成功"
    if value == "failed":
        return "失败"
    if value in ("running", "queued"):
        return "运行中"
    return "未开始"


def _latest_kind_status(db: Session, job_id: str, kinds: tuple[str, ...]) -> str:
    """按已登记 DAG 最近一次运行汇总状态。"""
    from app.services.airflow_client import configured, list_dag_runs

    rows = db.scalars(select(HubDag).where(HubDag.job_id == job_id, HubDag.run_kind.in_(kinds))).all()
    if not rows or not configured():
        return "未开始"
    rank = {"未开始": 0, "成功": 1, "运行中": 2, "失败": 3}
    latest = "未开始"
    for dag in rows:
        try:
            runs = list_dag_runs(dag.dag_id, limit=1)
        except Exception:
            continue
        label = _run_label((runs[0] or {}).get("state") if runs else None)
        if rank[label] > rank[latest]:
            latest = label
    return latest


def _modeled(row: HubJob) -> bool:
    target = row.ods_target_json or {}
    catalog = str(target.get("catalog") or "")
    schema = str(target.get("schema") or "")
    table = str(target.get("table") or "")
    if not catalog or not schema or not table:
        return False
    try:
        from app.services.databricks_client import table_exists

        return table_exists(catalog, schema, table)
    except Exception:
        return False


def _overview_for(db: Session | None, row: HubJob) -> dict[str, Any]:
    overview = _overview()
    if db is None or row.ingest_type == "cdc":
        return overview
    overview["ods_status"] = _latest_kind_status(db, row.job_id, ("ods_load",))
    if row.ingest_type == "jdbc":
        overview["extract_status"] = overview["ods_status"]
    overview["modeled"] = _modeled(row)
    return overview


def _fixed_ods_target(body_target: dict[str, Any] | None, table: str, schedule: dict[str, Any], ingest_type: str) -> dict[str, Any]:
    settings = get_settings()
    target = dict(body_target or {})
    target["catalog"] = settings.databricks_catalog
    target["schema"] = settings.databricks_ods_schema
    target["table"] = table
    if ingest_type != "cdc" and target.get("partition_live_number") is None:
        target["partition_live_number"] = 720 if schedule["frequency"] == "hourly" else 90
    if "pk_columns" not in target:
        target["pk_columns"] = ""
    return target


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
        "source_region": row.source_ref if row.ingest_type == "jdbc" else None,
        "instance": row.source_ref if row.ingest_type == "cdc" else None,
        "s3_source": row.s3_source,
        "schema_name": row.schema_name,
        "table": row.table_name,
        "landing": landing,
        "schedule": row.schedule_json,
        "ods_target": row.ods_target_json,
        "extract": row.extract_json,
        "producer": row.producer_json,
        "created_by": row.created_by,
        "updated_by": row.updated_by,
        "created_at": dt_iso(row.created_at),
        "updated_at": dt_iso(row.updated_at),
        "object": _object_label(row),
        "run_status": _run_status(row),
        "last_done_status": None,
        "ods_count": 1,
        "overview": _overview_for(db, row),
    }
    if db is not None:
        payload["last_done_status"] = _last_done_status(db, row.job_id)
        payload["ods_count"] = _ods_count(
            db,
            ingest_type=row.ingest_type,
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
        "schema_name": sch.schema_name,
        "table": None,
        "landing": {},
        "schedule": {"frequency": "hourly"},
        "ods_target": None,
        "extract": None,
        "producer": None,
        "created_by": sch.created_by,
        "updated_by": sch.updated_by,
        "created_at": dt_iso(sch.created_at),
        "updated_at": dt_iso(sch.updated_at),
        "object": jid,
        "run_status": "running" if sch.enabled else "disabled",
        "last_done_status": None,
        "ods_count": None,
        "overview": _overview(),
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
    if row.lifecycle == "pending_approval":
        return "pending_approval"
    if row.lifecycle == "rejected":
        return "rejected"
    if not row.enabled:
        return "disabled"
    if row.ingest_type == "api":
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
            instance=item.get("instance"),
            schema=item.get("schema_name"),
            ods_target=None,
        )
        mapped.append(item)
    out = []
    for item in mapped:
        if ingest_type and item["ingest_type"] != ingest_type:
            continue
        if source and item.get("source_ref") != source:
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


def ensure_ingest_approval(db: Session, job: HubJob, requester: str, requester_display: str) -> None:
    """提交接入后生成接入审批单。"""
    path = f"/api/v1/jobs/{job.job_id}/publish"
    existing = db.scalar(
        select(CdcApprovalRequest).where(
            CdcApprovalRequest.request_path == path,
            CdcApprovalRequest.status.in_(("pending", "executing")),
        )
    )
    if existing is not None:
        return
    now = now_utc_naive()
    db.add(
        CdcApprovalRequest(
            status="pending",
            operation="接入发布",
            resource_key="action.job.publish",
            target=job.job_id,
            requester=requester,
            requester_display=requester_display,
            request_method="POST",
            request_path=path,
            query_string="",
            fingerprint=f"ingest:{job.job_id}",
            pending_key=f"ingest:{job.job_id}",
            requested_at=now,
        )
    )


def reject_job(db: Session, job_id: str) -> None:
    """审批驳回：任务保持未启用，运行状态为已驳回。"""
    job = db.scalar(select(HubJob).where(HubJob.job_id == job_id, not_deleted(HubJob)))
    if job is None:
        return
    job.lifecycle = "rejected"
    job.enabled = 0
    job.updated_at = now_utc_naive()
    db.flush()


def _persist_job(
    db: Session,
    *,
    job_id: str,
    job_name: str,
    ingest_type: str,
    source_type: str | None,
    source_ref: str,
    s3_name: str,
    schema_name: str | None,
    table_name: str | None,
    landing: dict[str, Any],
    schedule: dict[str, Any],
    ods_target: dict[str, Any] | None,
    extract: dict[str, Any] | None,
    producer: dict[str, Any] | None,
    payload: dict[str, Any],
    registered_schema: list[dict[str, Any]] | None,
) -> dict[str, Any]:
    now = now_utc_naive()
    operator = current_operator()
    existing = db.scalar(select(HubJob).where(HubJob.job_id == job_id))
    if is_alive(existing) and existing.lifecycle not in ("rejected",):
        raise ConflictError(f"job already exists: {job_id}")
    row = existing or HubJob(job_id=job_id, created_at=now, created_by=operator)
    row.job_name = job_name
    row.ingest_type = ingest_type
    row.source_type = source_type
    row.lifecycle = "pending_approval"
    row.enabled = 0
    row.source_ref = source_ref
    row.s3_source = s3_name
    row.create_lake = 1
    row.schema_name = schema_name
    row.table_name = table_name
    row.landing_json = landing
    row.schedule_json = schedule
    row.ods_target_json = ods_target
    row.extract_json = extract
    row.producer_json = producer
    row.payload_json = payload
    row.classify_deferred = 0
    row.updated_by = operator
    row.updated_at = now
    row.deleted_at = None
    if existing is None:
        db.add(row)
    db.flush()
    if ingest_type != "cdc" and registered_schema is not None:
        _register_schema(db, job_id, registered_schema)
    ensure_ingest_approval(db, row, operator, operator)
    return job_out(row, db)


def create_job(db: Session, body: dict[str, Any]) -> dict[str, Any]:
    ingest_type = (body.get("ingest_type") or "").strip().lower()
    if ingest_type == "api":
        raise ValueError("二三方采集由采集系统调用 POST /api/v1/collect/jobs 创建")
    if ingest_type not in CONSOLE_INGEST_TYPES:
        raise ValueError("ingest_type must be cdc|jdbc")
    s3_row = resolve_unique_source(db)
    schedule = _schedule(body, ingest_type=ingest_type)
    payload = dict(body)
    if ingest_type == "cdc":
        instance = body.get("instance") or body.get("source_ref")
        schema = body.get("schema_name")
        if not instance or not schema:
            raise ValueError("instance and schema_name required")
        tables = body.get("tables") or []
        if not tables:
            raise ValueError("tables required")
        job_id = ods_names.cdc_job_id(instance, schema)
        landing = {
            "s3_source": s3_row.name,
            "bucket": s3_row.bucket,
            "path": f"{get_settings().workspace_name}/data_integration/cdc/{instance}/{schema}/",
            "schema_path": f"{get_settings().workspace_name}/data_integration/cdc/schema_changes/cdc.{instance}/",
            "format": "parquet",
            "timezone": partition_tz_name(),
        }
        ods_target = _fixed_ods_target(body.get("ods_target"), job_id, schedule, "cdc")
        return _persist_job(
            db,
            job_id=job_id,
            job_name=job_id,
            ingest_type="cdc",
            source_type=None,
            source_ref=instance,
            s3_name=s3_row.name,
            schema_name=schema,
            table_name=None,
            landing=landing,
            schedule=schedule,
            ods_target=ods_target,
            extract=None,
            producer=None,
            payload=payload,
            registered_schema=None,
        )

    extract = dict(body.get("extract") or {})
    source_region = (
        body.get("source_region")
        or extract.get("source_region")
        or body.get("source_ref")
        or ""
    )
    source_region = require_remote_region(str(source_region).strip())
    jdbc = get_jdbc_source(db, source_region)
    src_schema = extract.get("schema") or jdbc.database_name
    src_table = extract.get("source_table") or extract.get("table")
    if not src_table and extract.get("mode") != "sql":
        raise ValueError("source table required")
    src_table = src_table or "query"
    load_mode = extract.get("load_mode") or body.get("load_mode") or "incr"
    if load_mode == "inc":
        load_mode = "incr"
    extract["schema"] = src_schema
    extract["source_table"] = src_table
    extract["source_region"] = source_region
    extract["load_mode"] = load_mode
    freq = schedule["frequency"]
    ods_table = ods_names.jdbc_ods(src_schema, src_table, source_region, load_mode, freq)
    registered = list(body.get("registered_schema") or [])
    if not registered:
        registered = [
            {"name": c.get("out_name") or c.get("name"), "type": c.get("out_type") or c.get("type") or ""}
            for c in (extract.get("columns") or [])
            if c.get("selected") is not False
        ]
    if not registered:
        raise ValueError("registered_schema required")
    landing = {
        "s3_source": s3_row.name,
        "bucket": s3_row.bucket,
        "path": (
            f"{get_settings().workspace_name}/data_integration/jdbc/"
            f"{source_region}/{src_schema}/{src_table}/{load_mode}/"
        ),
        "format": "parquet",
        "timezone": partition_tz_name(),
        "load_mode": load_mode,
    }
    ods_target = _fixed_ods_target(body.get("ods_target"), ods_table, schedule, "jdbc")
    return _persist_job(
        db,
        job_id=ods_table,
        job_name=ods_table,
        ingest_type="jdbc",
        source_type=None,
        source_ref=source_region,
        s3_name=s3_row.name,
        schema_name=src_schema,
        table_name=src_table,
        landing=landing,
        schedule=schedule,
        ods_target=ods_target,
        extract=extract,
        producer=None,
        payload=payload,
        registered_schema=registered,
    )


def create_collect_job(db: Session, body: dict[str, Any]) -> dict[str, Any]:
    """采集系统创建二三方入湖任务。绑定本区唯一 S3。"""
    source_type = (body.get("source_type") or "").strip().lower()
    if source_type not in ("api", "crawler"):
        raise ValueError("source_type must be api|crawler")
    collect_method = (body.get("collect_method") or "").strip()
    source_name = (body.get("source_name") or "").strip()
    module = (body.get("module") or "").strip()
    table = (body.get("table") or "").strip()
    if not all((collect_method, source_name, module, table)):
        raise ValueError("collect_method, source_name, module and table required")
    load_mode = (body.get("load_mode") or "incr").strip().lower()
    if load_mode == "inc":
        load_mode = "incr"
    if load_mode not in ("incr", "full"):
        raise ValueError("load_mode must be incr|full")
    registered = list(body.get("registered_schema") or [])
    if len(registered) < 1:
        raise ValueError("registered_schema requires at least 1 column")
    s3_row = resolve_unique_source(db)
    schedule = _schedule(body, ingest_type="api")
    ods_table = ods_names.api_ods(source_type, source_name, table, module, load_mode, schedule["frequency"])
    producer = {
        "source_type": source_type,
        "collect_method": collect_method,
        "source_name": source_name,
        "module": module,
        "table": table,
        "load_mode": load_mode,
    }
    landing = {
        "s3_source": s3_row.name,
        "bucket": s3_row.bucket,
        "path": (
            f"{get_settings().workspace_name}/data_integration/{source_type}/"
            f"{collect_method}/{source_name}/{module}/{table}/{load_mode}/"
        ),
        "format": "parquet",
        "timezone": partition_tz_name(),
        "load_mode": load_mode,
    }
    ods_target = _fixed_ods_target(body.get("ods_target"), ods_table, schedule, "api")
    if body.get("ods_target"):
        if body["ods_target"].get("pk_columns") is not None:
            ods_target["pk_columns"] = body["ods_target"].get("pk_columns") or ""
        if body["ods_target"].get("partition_live_number") is not None:
            ods_target["partition_live_number"] = int(body["ods_target"]["partition_live_number"])
    return _persist_job(
        db,
        job_id=ods_table,
        job_name=ods_table,
        ingest_type="api",
        source_type=source_type,
        source_ref=source_name,
        s3_name=s3_row.name,
        schema_name=module,
        table_name=table,
        landing=landing,
        schedule=schedule,
        ods_target=ods_target,
        extract=None,
        producer=producer,
        payload=dict(body),
        registered_schema=registered,
    )


def publish_job(db: Session, job_id: str) -> dict[str, Any]:
    """接入审批通过后创建 Connector / 登记 DAG，任务置为启用。"""
    from app.services.approvals import approval_execution_actor

    job = get_job(db, job_id)
    if job.lifecycle == "enabled":
        return job_out(job, db)
    if job.lifecycle != "pending_approval":
        raise ValueError("仅待审批任务可发布；已驳回须重新提交")
    if approval_execution_actor() is None:
        raise ValueError("接入发布须经审批通过")
    payload = job.payload_json or {}
    if job.ingest_type == "cdc":
        body = SchemaCreate(
            schema_name=job.schema_name,
            tables=list(payload.get("tables") or []),
            source_connector_mode=payload.get("source_connector_mode") or "schema",
            ods_tables=payload.get("ods_tables") or payload.get("dwd_tables") or [],
            s3_source=job.s3_source,
            create_lake=True,
        )
        catalog.create_schema(db, job.source_ref, body)
        tables = list(payload.get("tables") or [])
        dwd = []
        for item in payload.get("dwd_tables") or payload.get("ods_tables") or []:
            mode = item.get("table_mode") or item.get("mode")
            src = item.get("src_table") or item.get("table")
            if src and mode:
                dwd.append((src, mode))
        specs = ods_names.cdc_dags(job.source_ref, job.schema_name or "", tables, dwd)
    elif job.ingest_type == "jdbc":
        specs = ods_names.jdbc_dags(job.job_name)
    else:
        specs = ods_names.api_dags(job.job_name)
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
    if job.lifecycle in ("pending_approval", "rejected"):
        raise ValueError("job is not approved")
    if job.ingest_type == "cdc":
        enable_body = SchemaEnable(
            tables=list(body.get("tables") or []),
            source_connector_mode=body.get("source_connector_mode") or "schema",
            ods_tables=body.get("ods_targets") or body.get("ods_tables") or [],
            s3_source=job.s3_source,
            create_lake=True,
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
    target = dict(job.ods_target_json or {})
    if "pk_columns" in body:
        target["pk_columns"] = body.get("pk_columns") or ""
    if body.get("partition_live_number") is not None:
        n = int(body["partition_live_number"])
        if n <= 0:
            raise ValueError("partition_live_number must be positive")
        target["partition_live_number"] = n
    target["catalog"] = get_settings().databricks_catalog
    target["schema"] = get_settings().databricks_ods_schema
    target["table"] = job.job_name
    job.ods_target_json = target
    job.updated_at = now_utc_naive()
    db.flush()
    return job_out(job, db)


def resubmit_job(db: Session, job_id: str, body: dict[str, Any]) -> dict[str, Any]:
    """已驳回任务修改后重新提交，再次进入待审批。"""
    job = get_job(db, job_id)
    if job.lifecycle != "rejected":
        raise ValueError("only rejected jobs can be resubmitted")
    payload = dict(job.payload_json or {})
    payload.update(body)
    job.payload_json = payload
    if body.get("schedule"):
        job.schedule_json = _schedule(body, ingest_type=job.ingest_type)
    if body.get("ods_target") and job.ingest_type != "cdc":
        job.ods_target_json = _fixed_ods_target(
            body.get("ods_target"), job.job_name, job.schedule_json or {}, job.ingest_type
        )
    if body.get("registered_schema") and job.ingest_type != "cdc":
        _register_schema(db, job.job_id, list(body.get("registered_schema") or []))
    job.lifecycle = "pending_approval"
    job.enabled = 0
    job.updated_at = now_utc_naive()
    job.updated_by = current_operator()
    ensure_ingest_approval(db, job, current_operator(), current_operator())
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
    if job.lifecycle in ("pending_approval", "rejected") or not job.enabled:
        raise ValueError("job is not enabled")
    if not partition_key:
        raise ValueError("partition_key required")
    dag_id = ods_names.jdbc_dag_id(job.job_name)
    if not airflow_client.configured():
        raise DependencyNotConfigured("Airflow is not configured")
    return airflow_client.trigger_dag(dag_id, {"partition_key": partition_key, "job_id": job_id})
