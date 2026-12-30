"""统一接入任务：CDC 同步 / 湖仓同步 / 二三方采集。提交后进入接入审批，通过后才创建 Connector 与 DAG。"""

from __future__ import annotations

from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.auth import current_operator
from app.config import get_settings
from app.exceptions import ConflictError
from app.models import (
    CdcApprovalRequest,
    CdcDwdTable,
    CdcSchema,
    HubDag,
    HubDoneObservation,
    HubJob,
    HubJobDag,
    HubJobSchemaHistory,
    HubJobSchemaLatest,
    HubReleaseTask,
)
from app.schemas import CdcTableSelection, SchemaCreate, SchemaEnable
from app.serialize import dt_iso
from app.services import catalog, dag_registry, ods_names
from app.services import dag_release_tasks
from app.services.dag_relations import job_dags
from app.services.dag_config_renderer import schedule_to_cron, retry_for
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
    if freq not in ("hourly", "daily", "weekly", "monthly"):
        raise ValueError("unsupported frequency")
    fmt = {"hourly": "yyyyMMddHH", "daily": "yyyyMMdd", "weekly": "yyyyMMdd", "monthly": "yyyyMM"}[freq]
    month_day_mode = body.get("month_day_mode", (body.get("schedule") or {}).get("month_day_mode", "day"))
    schedule_to_cron({"frequency": freq, "run_at": run_at, "month_day_mode": month_day_mode})
    for kind in ods_names.job_run_kinds(ingest_type):
        retry_for(kind, {"retries_by_kind": retries})
    return {
        "frequency": freq,
        "run_at": run_at,
        **({"month_day_mode": month_day_mode} if freq == "monthly" else {}),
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

    rows = [dag for dag in job_dags(db, job_id) if dag.run_kind in kinds]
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


def _release_summary(db: Session | None, row: HubJob) -> dict[str, Any]:
    error = None
    if row.release_error_code or row.release_error_message:
        error = {
            "code": row.release_error_code,
            "message": row.release_error_message,
        }
    summary: dict[str, Any] = {
        "release_status": row.release_status,
        "airflow_ready": bool(row.airflow_ready),
        "actual_enabled": bool(row.actual_enabled),
        "release_task_id": row.last_release_task_id,
        "last_release_requested_at": dt_iso(row.last_release_requested_at),
        "last_released_at": dt_iso(row.last_released_at),
        "last_synced_at": dt_iso(row.last_synced_at),
        "last_release_error": error,
    }
    if db is not None:
        total = int(db.scalar(select(func.count()).select_from(HubJobDag).where(HubJobDag.job_id == row.job_id)) or 0)
        required = int(db.scalar(select(func.count()).select_from(HubJobDag).where(HubJobDag.job_id == row.job_id, HubJobDag.required_for_enable == 1)) or 0)
        active = int(
            db.scalar(
                select(func.count())
                .select_from(HubDag)
                .join(HubJobDag, HubJobDag.dag_id == HubDag.dag_id)
                .where(
                    HubJobDag.job_id == row.job_id,
                    HubDag.publish_status == "active",
                )
            )
            or 0
        )
        summary.update(
            {
                "dag_count": total,
                "required_dag_count": required,
                "active_dag_count": active,
            }
        )
    return summary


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
        "release_status": row.release_status,
        "airflow_ready": bool(row.airflow_ready),
        "actual_enabled": bool(row.actual_enabled),
        "release_task_id": row.last_release_task_id,
        "last_release_requested_at": dt_iso(row.last_release_requested_at),
        "last_released_at": dt_iso(row.last_released_at),
        "last_synced_at": dt_iso(row.last_synced_at),
        "last_release_error": None,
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
    release_summary = _release_summary(db, row)
    payload["release_status"] = release_summary["release_status"]
    payload["airflow_ready"] = release_summary["airflow_ready"]
    payload["actual_enabled"] = release_summary["actual_enabled"]
    payload["release_task_id"] = release_summary["release_task_id"]
    payload["last_release_requested_at"] = release_summary["last_release_requested_at"]
    payload["last_released_at"] = release_summary["last_released_at"]
    payload["last_synced_at"] = release_summary["last_synced_at"]
    payload["last_release_error"] = release_summary["last_release_error"]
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
        "run_status": "registered" if sch.enabled else "disabled",
        "release_status": "pending_publish" if sch.enabled else "disabled",
        "airflow_ready": False, "actual_enabled": False, "release_task_id": None,
        "last_release_error": None,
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
    if not row.enabled and row.release_status in ("disabled", "disable_pending"):
        return "disabled"
    if row.release_status in ("pending_publish", "publishing", "published", "partially_active"):
        return "publishing"
    if row.release_status == "parse_failed":
        return "parse_failed"
    if row.release_status == "sync_failed":
        return "sync_failed"
    if row.release_status == "active":
        return "running"
    if not row.enabled:
        return "disabled"
    return "registered"


def get_job(db: Session, job_id: str) -> HubJob:
    row = db.scalar(select(HubJob).where(HubJob.job_id == job_id, not_deleted(HubJob)))
    if not is_alive(row):
        raise KeyError(f"job not found: {job_id}")
    return row


def _lock_job_for_release(db: Session, job: HubJob) -> None:
    if isinstance(job, HubJob):
        # Re-read desired fields after acquiring the row lock; do not use a stale
        # pre-enqueue snapshot when two API requests arrive together.
        db.refresh(job, with_for_update=True)


def job_detail(db: Session, job_id: str) -> dict[str, Any]:
    """详情优先读 hub_job；仅 CDC 实例 API 创建的库回退映射为 Job。"""
    row = db.scalar(select(HubJob).where(HubJob.job_id == job_id, not_deleted(HubJob)))
    if is_alive(row):
        payload = job_out(row, db)
        release_summary = _release_summary(db, row)
        payload["dag_count"] = release_summary.get("dag_count", 0)
        payload["required_dag_count"] = release_summary.get("required_dag_count", 0)
        payload["active_dag_count"] = release_summary.get("active_dag_count", 0)
        payload["release_summary"] = {
            key: value
            for key, value in release_summary.items()
            if key not in ("dag_count", "required_dag_count", "active_dag_count")
        }
        payload["dags"] = dag_registry.list_dags(db, row.job_id)
        return payload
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
    release_status: str | None = None,
    airflow_ready: bool | None = None,
    actual_enabled: bool | None = None,
    has_release_error: bool | None = None,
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
        if release_status and item.get("release_status") != release_status:
            continue
        if airflow_ready is not None and item.get("airflow_ready") is not airflow_ready:
            continue
        if actual_enabled is not None and item.get("actual_enabled") is not actual_enabled:
            continue
        if has_release_error is not None:
            has_error = bool((item.get("last_release_error") or {}).get("code") or (item.get("last_release_error") or {}).get("message"))
            if has_error is not has_release_error:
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
    row.release_status = "pending_publish"
    row.release_error_code = None
    row.release_error_message = None
    row.actual_enabled = 0
    row.airflow_ready = 0
    row.last_release_task_id = None
    row.last_release_requested_at = None
    row.last_released_at = None
    row.last_synced_at = None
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
        payload.update(CdcTableSelection.model_validate(body).model_dump())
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
    """接入审批通过后登记 DAG 期望状态，并异步发布到 Airflow。"""
    from app.services.approvals import approval_execution_actor

    job = get_job(db, job_id)
    _lock_job_for_release(db, job)
    if job.lifecycle == "rejected":
        raise ValueError("已驳回须重新提交")
    initial = job.lifecycle == "pending_approval"
    if initial and approval_execution_actor() is None:
        raise ValueError("接入发布须经审批通过")
    if not initial and job.lifecycle not in ("enabled", "disabled"):
        raise ValueError("job is not approved")
    if not initial:
        release_payload = {"job_id": job.job_id, "ingest_type": job.ingest_type}
        previous = db.get(HubReleaseTask, job.last_release_task_id) if job.last_release_task_id else None
        if (previous is not None and previous.status == "failed"
                and (previous.payload_json or {}).get("enable_cdc")
                and not (previous.result_json or {}).get("cdc_enabled")):
            # A failed CDC enable can be retried by publish without silently leaving
            # its connectors disabled or asking the user to reset desired state.
            release_payload.update(enable_cdc=True, selection=(previous.payload_json or {}).get("selection", {}))
        task, _ = dag_release_tasks.enqueue_task(
            db, task_type="publish_job", job_id=job.job_id,
            payload=release_payload, operator=current_operator())
        job.last_release_task_id = task.id
        job.last_release_requested_at = now_utc_naive()
        job.release_status = "pending_publish"
        job.release_error_code = None
        job.release_error_message = None
        db.flush()
        return {"accepted": True, "job_id": job.job_id, "action": "publish_job",
                "release_task_id": task.id, "release_status": job.release_status, "message": "publish accepted"}
    payload = job.payload_json or {}
    if job.ingest_type == "cdc":
        body = SchemaCreate(
            schema_name=job.schema_name,
            tables=payload.get("tables", []),
            skip_init_tables=payload.get("skip_init_tables", []),
            source_connector_mode=payload.get("source_connector_mode") or "schema",
            ods_tables=payload.get("ods_tables") or payload.get("dwd_tables") or [],
            s3_source=job.s3_source,
            create_lake=True,
        )
        catalog.create_schema(db, job.source_ref, body)
        tables = body.tables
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
    dag_registry.replace_job_dags(
        db,
        job.job_id,
        specs,
        job.schedule_json,
        ingest_type=job.ingest_type,
    )
    task, _created = dag_release_tasks.enqueue_task(
        db,
        task_type="publish_job",
        job_id=job.job_id,
        payload={"job_id": job.job_id, "ingest_type": job.ingest_type},
        operator=current_operator(),
    )
    now = now_utc_naive()
    job.lifecycle = "enabled"
    job.enabled = 1
    job.release_status = "pending_publish"
    job.release_error_code = None
    job.release_error_message = None
    job.actual_enabled = 0
    job.airflow_ready = 0
    job.last_release_task_id = task.id
    job.last_release_requested_at = now
    job.updated_at = now
    job.updated_by = current_operator()
    for dag in job_dags(db, job.job_id):
        dag.publish_status = "pending"
        dag.desired_paused = 0
        dag.paused = 0
        dag.last_publish_task_id = task.id
        dag.last_error_code = None
        dag.last_error_message = None
        dag.updated_at = now
        dag.updated_by = current_operator()
    db.flush()
    return {
        "accepted": True,
        "job_id": job.job_id,
        "action": "publish_job",
        "release_task_id": task.id,
        "release_status": job.release_status,
        "message": "publish accepted",
    }


def disable_job(db: Session, job_id: str) -> dict[str, Any]:
    job = get_job(db, job_id)
    _lock_job_for_release(db, job)
    if job.lifecycle in ("pending_approval", "rejected"):
        raise ValueError("job is not approved")
    if job.ingest_type == "cdc":
        # Reject dependency violations BEFORE pausing DAGs in the background.
        catalog.raise_if_downstream("停用库", [("dwd", "DWD 配置",
            catalog.list_alive_dwd_keys(db, job.source_ref, job.schema_name, enabled_only=True))])
    task, _created = dag_release_tasks.enqueue_task(
        db,
        task_type="disable_job",
        job_id=job.job_id,
        payload={"job_id": job.job_id},
        operator=current_operator(),
    )
    now = now_utc_naive()
    job.enabled = 0
    job.lifecycle = "disabled"
    job.release_status = "disable_pending"
    job.release_error_code = None
    job.release_error_message = None
    job.last_release_task_id = task.id
    job.last_release_requested_at = now
    job.updated_at = now
    job.updated_by = current_operator()
    for dag in job_dags(db, job.job_id):
        dag.desired_paused = 1
        dag.last_publish_task_id = task.id
        dag.updated_at = now
        dag.updated_by = current_operator()
    db.flush()
    return {
        "accepted": True,
        "job_id": job.job_id,
        "action": "disable_job",
        "release_task_id": task.id,
        "release_status": job.release_status,
        "message": "disable accepted",
    }


def enable_job(db: Session, job_id: str, body: dict[str, Any]) -> dict[str, Any]:
    job = get_job(db, job_id)
    _lock_job_for_release(db, job)
    if job.lifecycle in ("pending_approval", "rejected"):
        raise ValueError("job is not approved")
    if job.enabled:
        # Idempotent enable must never recreate live CDC connectors/reset offsets.
        return publish_job(db, job_id)
    if job.ingest_type == "cdc":
        enable_body = SchemaEnable(
            tables=body.get("tables", []),
            skip_init_tables=body.get("skip_init_tables", []),
            source_connector_mode=body.get("source_connector_mode") or "schema",
            ods_tables=body.get("ods_targets") or body.get("ods_tables") or [],
            s3_source=job.s3_source,
            create_lake=True,
        )
        payload = dict(job.payload_json or {})
        payload.update(enable_body.model_dump())
        job.payload_json = payload
    task_type = "enable_job"
    if job.release_status in ("pending_publish", "failed", "parse_failed", "sync_failed") or not job_dags(db, job.job_id):
        task_type = "publish_job"
    task, _created = dag_release_tasks.enqueue_task(
        db,
        task_type=task_type,
        job_id=job.job_id,
        payload={"job_id": job.job_id, "enable_cdc": job.ingest_type == "cdc", "selection": body},
        operator=current_operator(),
    )
    now = now_utc_naive()
    job.enabled = 1
    job.lifecycle = "enabled"
    job.release_status = "pending_publish"
    job.release_error_code = None
    job.release_error_message = None
    job.last_release_task_id = task.id
    job.last_release_requested_at = now
    job.updated_at = now
    job.updated_by = current_operator()
    for dag in job_dags(db, job.job_id):
        dag.desired_paused = 0
        dag.last_publish_task_id = task.id
        dag.updated_at = now
        dag.updated_by = current_operator()
    db.flush()
    return {
        "accepted": True,
        "job_id": job.job_id,
        "action": "enable_job",
        "release_task_id": task.id,
        "release_status": job.release_status,
        "message": "enable accepted",
    }


def update_schedule(db: Session, job_id: str, body: dict[str, Any]) -> dict[str, Any]:
    job = get_job(db, job_id)
    _lock_job_for_release(db, job)
    schedule = dict(job.schedule_json or {})
    if body.get("frequency") and body.get("frequency") != schedule.get("frequency"):
        raise ValueError("frequency cannot be changed after create")
    if body.get("run_at"):
        schedule["run_at"] = body["run_at"]
    if "month_day_mode" in body:
        schedule["month_day_mode"] = body["month_day_mode"]
    if body.get("retries_by_kind"):
        schedule["retries_by_kind"] = body["retries_by_kind"]
    if job.lifecycle in ("pending_approval", "rejected"):
        raise ValueError("job is not approved")
    schedule_to_cron(schedule)
    for kind in ods_names.job_run_kinds(job.ingest_type):
        retry_for(kind, schedule)
    task, _created = dag_release_tasks.enqueue_task(
        db,
        task_type="update_schedule",
        job_id=job.job_id,
        payload={"job_id": job.job_id, "schedule": schedule},
        operator=current_operator(),
    )
    now = now_utc_naive()
    job.schedule_json = schedule
    job.release_status = "pending_publish"
    job.release_error_code = None
    job.release_error_message = None
    job.last_release_task_id = task.id
    job.last_release_requested_at = now
    job.updated_at = now
    dag_registry.update_schedule(db, job.job_id, schedule)
    for dag in job_dags(db, job.job_id):
        dag.publish_status = "pending"
        dag.last_publish_task_id = task.id
        dag.updated_at = now
    db.flush()
    return {
        "accepted": True,
        "job_id": job.job_id,
        "action": "update_schedule",
        "release_task_id": task.id,
        "release_status": job.release_status,
        "message": "schedule update accepted",
    }


def update_ods_target(db: Session, job_id: str, body: dict[str, Any]) -> dict[str, Any]:
    job = get_job(db, job_id)
    _lock_job_for_release(db, job)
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
    if job.lifecycle in ("enabled", "disabled"):
        return publish_job(db, job_id)
    return job_out(job, db)


def resubmit_job(db: Session, job_id: str, body: dict[str, Any]) -> dict[str, Any]:
    """已驳回任务修改后重新提交，再次进入待审批。"""
    job = get_job(db, job_id)
    if job.lifecycle != "rejected":
        raise ValueError("only rejected jobs can be resubmitted")
    payload = dict(job.payload_json or {})
    payload.update(body)
    if job.ingest_type == "cdc":
        payload.update(CdcTableSelection.model_validate(payload).model_dump())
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
