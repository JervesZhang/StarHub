"""S3 done.json 观测与 CDC 就绪通过后推送。"""

from __future__ import annotations

import logging
import hashlib
import re
import json

from app.exceptions import ConflictError, S3Error
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.config import get_settings
from app.models import CdcPartitionReadiness, CdcSchema, CdcSchemaReadiness, CdcTable, HubDoneObservation, HubJob
from app.serialize import dt_iso
from app.services.s3_client import get_json, list_keys, put_json
from app.services.s3_path import cdc_data_prefix, cdc_schema_prefix, done_key
from app.services.s3_sources import default_landing, get_source
from app.soft_delete import not_deleted
from app.templating import topic_name
from app.services.responsibility import job_frequency, partition_range, previous_partition
from app.tz import partition_tz, to_utc_naive, hour_end_utc_naive, now_utc_naive, partition_tz_name, previous_partition_hour_key

LOG = logging.getLogger("star-hub-manager.done")


def _job_source(db: Session, job: HubJob | None):
    if job and job.s3_source:
        return get_source(db, job.s3_source)
    landing = default_landing(db)
    if landing is None:
        raise ValueError("no default landing S3 source")
    return landing


def _status_for_missing(partition_key: str, hourly: bool, frequency="daily") -> str:
    timeout = get_settings().done_wait_timeout_sec
    now = now_utc_naive()
    if hourly and len(partition_key) == 10:
        end = hour_end_utc_naive(partition_key)
    else:
        fmt = "%Y%m" if len(partition_key) == 6 else "%Y%m%d"
        start = datetime.strptime(partition_key, fmt).replace(tzinfo=partition_tz())
        if len(partition_key) == 6:
            boundary = start.replace(year=start.year + (start.month == 12), month=start.month % 12 + 1)
        else:
            boundary = start + timedelta(days=7 if frequency == "weekly" else 1)
        end = to_utc_naive(boundary)
    if now < end:
        return "not_applicable"
    if now <= end + timedelta(seconds=timeout):
        return "waiting"
    return "missing"


def _validate_done(payload: dict[str, Any], partition_key: str) -> tuple[str, str]:
    if (not isinstance(payload, dict) or payload.get("partition_key", payload.get("hour")) != partition_key
            or payload.get("timezone") != partition_tz_name() or not payload.get("producer")):
        return "invalid", "done identity mismatch"
    if not re.fullmatch("[a-f0-9]{64}", str(payload.get("inventory_sha256", ""))):
        return "invalid", "missing or invalid inventory_sha256"
    for field in ("revision", "file_count", "total_bytes"):
        if type(payload.get(field)) is not int or not 0 <= payload[field] < 2**63:
            return "invalid", f"invalid {field}"
    if payload["revision"] != 1 or payload["file_count"] > 1000:
        return "invalid", "unsupported revision or file count"
    if bool(payload["file_count"]) != bool(payload["total_bytes"]):
        return "invalid", "done statistics mismatch"
    return ("valid", "ok") if payload["file_count"] else ("empty_valid", "empty partition")


def inventory(objects, directory, suffix):
    files = []
    for obj in objects:
        if obj["Key"] == directory + "done.json":
            continue
        name = obj["Key"].removeprefix(directory)
        if "/" in name or not name.endswith(suffix) or not 0 < obj["Size"] <= 128 * 1024 * 1024:
            raise ConflictError("unexpected Landing object")
        files.append([name, obj["Size"], obj["ETag"]])
    if len(files) > 1000:
        raise ConflictError("too many Landing files")
    raw = json.dumps(sorted(files), separators=(",", ":")).encode()
    return dict(file_count=len(files), total_bytes=sum(f[1] for f in files),
                inventory_sha256=hashlib.sha256(raw).hexdigest())


def close_partition(source, directory, part, suffix=".parquet"):
    key = directory + "done.json"
    existing, _ = get_json(source, key)
    expected = dict(partition_key=part, timezone=partition_tz_name(), revision=1,
                    producer="star-hub-manager", **inventory(list_keys(source, directory), directory, suffix))
    if existing is None:
        candidate = dict(expected, completed_at=now_utc_naive().isoformat() + "Z")
        try:
            put_json(source, key, candidate)
            return candidate
        except S3Error:
            existing, _ = get_json(source, key)
            if existing is None:
                raise
    if (_validate_done(existing, part)[0] == "invalid"
            or any(existing.get(k) != v for k, v in expected.items())):
        raise ConflictError("closed partition changed or requires legacy marker review")
    return existing


def observe_key(
    db: Session,
    *,
    job: HubJob | None,
    job_id: str,
    kind: str,
    ingest_type: str,
    instance: str | None,
    schema: str | None,
    table: str,
    partition_key: str,
    prefix: str,
    hourly: bool = True,
) -> dict[str, Any]:
    source = None
    key = done_key(prefix, partition_key, hourly=ingest_type == "cdc")
    now = now_utc_naive()
    payload = None
    etag = None
    status = "waiting"
    message = ""
    try:
        source = _job_source(db, job)
        payload, etag = get_json(source, key)
    except Exception as exc:
        status = "invalid"
        message = str(exc)
        payload = None
    if payload is None and status != "invalid":
        status = _status_for_missing(partition_key, hourly, job_frequency(job))
        message = "done.json not found"
    elif payload is not None:
        status, message = _validate_done(payload, partition_key)
        if status != "invalid" and ingest_type in {"jdbc", "cdc"}:
            expected = "starhub-jdbc" if ingest_type == "jdbc" else "star-hub-manager"
            if payload["producer"] != expected:
                status, message = "invalid", "unexpected Landing producer"
        if status != "invalid":
            directory = key.removesuffix("done.json")
            try:
                actual = inventory(list_keys(source, directory), directory, ".json" if kind == "schema" else ".parquet")
                if any(payload.get(k) != v for k, v in actual.items()):
                    status, message = "invalid", "Landing inventory changed after done"
            except Exception as exc:
                status, message = "invalid", str(exc)
        if status == "invalid":
            payload = None
    row = db.scalar(
        select(HubDoneObservation).where(
            HubDoneObservation.job_id == job_id,
            HubDoneObservation.kind == kind,
            HubDoneObservation.partition_key == partition_key,
            HubDoneObservation.table_name == (table or ""),
        )
    )
    before = row.status if row else None
    values = dict(
        ingest_type=ingest_type,
        instance_name=instance,
        schema_name=schema,
        status=status,
        bucket=source.bucket if source else (row.bucket if row else None),
        object_key=key,
        revision=int(payload.get("revision") or 1) if payload else None,
        file_count=int(payload["file_count"]) if payload and payload.get("file_count") is not None else None,
        total_bytes=int(payload["total_bytes"]) if payload and payload.get("total_bytes") is not None else None,
        timezone=str(payload.get("timezone") or partition_tz_name()) if payload else partition_tz_name(),
        etag=etag,
        message=message,
        observed_at=now,
    )
    if row is None:
        row = HubDoneObservation(
            job_id=job_id,
            kind=kind,
            table_name=table or "",
            partition_key=partition_key,
            **values,
        )
        db.add(row)
    else:
        if row.etag and not etag:
            values["etag"] = row.etag
            if status != "invalid":
                values.update(status="invalid", message="published done disappeared")
        if row.etag and etag and row.etag != etag:
            values["etag"] = row.etag
            values["status"] = "invalid"
            values["message"] = "etag changed after observation"
        for k, v in values.items():
            setattr(row, k, v)
    row.message = (row.message or "")[:1024]
    db.flush()
    if row.status in ("missing", "invalid") and before != row.status:
        db.info.setdefault("landing_alerts", []).append((job_id, partition_key, key, row.status))
    return observation_out(row)


def observation_out(row: HubDoneObservation) -> dict[str, Any]:
    return {
        "job_id": row.job_id,
        "kind": row.kind,
        "ingest_type": row.ingest_type,
        "instance": row.instance_name,
        "schema": row.schema_name,
        "table": row.table_name,
        "partition_key": row.partition_key,
        "status": row.status,
        "bucket": row.bucket,
        "key": row.object_key,
        "revision": row.revision,
        "file_count": row.file_count,
        "total_bytes": row.total_bytes,
        "completed_at": dt_iso(row.completed_at),
        "timezone": row.timezone,
        "etag": row.etag,
        "message": row.message,
        "dag_id": row.dag_id,
        "run_id": row.run_id,
        "observed_at": dt_iso(row.observed_at),
    }


def publish_cdc_table_done(db: Session, instance: str, schema: str, table: str, hour: str) -> None:
    """原 Signal 判定通过后写业务目录 done.json。失败只记日志，不伪造落地。"""
    job_id = f"{instance}.{schema}"
    job = db.scalar(select(HubJob).where(HubJob.job_id == job_id, not_deleted(HubJob)))
    try:
        source = _job_source(db, job)
        topic = topic_name(instance, schema, table)
        prefix = cdc_data_prefix(get_settings().workspace_name, instance, schema, topic)
        close_partition(source, prefix + f"hr={hour}/", hour, ".parquet")
        observe_key(
            db,
            job=job,
            job_id=job_id,
            kind="data",
            ingest_type="cdc",
            instance=instance,
            schema=schema,
            table=table,
            partition_key=hour,
            prefix=prefix,
            hourly=True,
        )
    except Exception:
        LOG.exception("publish CDC table done failed %s.%s.%s %s", instance, schema, table, hour)


def publish_cdc_schema_done(db: Session, instance: str, hour: str) -> None:
    try:
        job = None
        source = _job_source(db, job)
        prefix = cdc_schema_prefix(get_settings().workspace_name, instance)
        close_partition(source, prefix + f"hr={hour}/", hour, ".json")
        observe_key(
            db,
            job=job,
            job_id=f"{instance}.schema",
            kind="schema",
            ingest_type="cdc",
            instance=instance,
            schema=None,
            table="",
            partition_key=hour,
            prefix=prefix,
            hourly=True,
        )
    except Exception:
        LOG.exception("publish CDC schema done failed %s %s", instance, hour)


def after_table_eval(db: Session, payloads: list[dict[str, Any]]) -> None:
    for row in payloads:
        if int(row.get("landing_ready") or 0) != 1:
            continue
        publish_cdc_table_done(
            db,
            row["src_instance"],
            row["src_schema"],
            row["src_table"],
            row["biz_hour_key"],
        )


def after_schema_eval(db: Session, instance: str, hour: str, is_ready: int) -> None:
    if int(is_ready) == 1:
        publish_cdc_schema_done(db, instance, hour)


def query_done(
    db: Session,
    *,
    from_partition: str | None,
    to_partition: str | None,
    kind: str | None,
    job_id: str | None,
    instance: str | None,
    schema: str | None,
    table: str | None,
    status: str | None,
) -> list[dict[str, Any]]:
    q = select(HubDoneObservation)
    q = partition_range(q, HubDoneObservation.partition_key, from_partition, to_partition)
    if kind:
        q = q.where(HubDoneObservation.kind == kind)
    if job_id:
        q = q.where(HubDoneObservation.job_id == job_id)
    if instance:
        q = q.where(HubDoneObservation.instance_name == instance)
    if schema:
        q = q.where(HubDoneObservation.schema_name == schema)
    if table:
        q = q.where(HubDoneObservation.table_name == table)
    if status:
        q = q.where(HubDoneObservation.status == status)
    rows = db.scalars(q.order_by(HubDoneObservation.partition_key.desc())).all()
    return [observation_out(r) for r in rows]


def refresh_done(db: Session, job_id: str | None = None) -> int:
    """只读 S3 并校验，不写 done。"""
    jobs = db.scalars(select(HubJob).where(not_deleted(HubJob), HubJob.enabled == 1)).all()
    n = 0
    hour = previous_partition_hour_key()
    seen = set()
    for job in jobs:
        if job_id and job.job_id != job_id:
            continue
        if job.ingest_type == "cdc":
            instance = job.source_ref
            workspace = get_settings().workspace_name
            if instance not in seen:
                observe_key(db, job=None, job_id=f"{instance}.schema", kind="schema", ingest_type="cdc",
                            instance=instance, schema=None, table="", partition_key=hour,
                            prefix=cdc_schema_prefix(workspace, instance))
                seen.add(instance)
                n += 1
            tables = db.scalars(select(CdcTable).where(
                not_deleted(CdcTable), CdcTable.enabled == 1, CdcTable.instance_name == instance,
                CdcTable.schema_name == job.schema_name))
            for table in tables:
                if table.first_hour_key and table.first_hour_key > hour:
                    continue
                topic = topic_name(instance, job.schema_name, table.table_name)
                observe_key(db, job=job, job_id=job.job_id, kind="data", ingest_type="cdc", instance=instance,
                            schema=job.schema_name, table=table.table_name, partition_key=hour,
                            prefix=cdc_data_prefix(workspace, instance, job.schema_name, topic))
                n += 1
            continue
        landing = job.landing_json or {}
        path = landing.get("path") or ""
        hourly = (job.schedule_json or {}).get("frequency", "hourly") == "hourly"
        part = previous_partition(job, hour)
        observe_key(
            db,
            job=job,
            job_id=job.job_id,
            kind="data",
            ingest_type=job.ingest_type,
            instance=job.source_ref if job.ingest_type == "cdc" else None,
            schema=job.schema_name,
            table=job.table_name or "",
            partition_key=part,
            prefix=path or "",
            hourly=hourly,
        )
        n += 1
    return n


def recheck_history(db: Session, limit: int) -> int:
    """Rotate oldest observed partitions first. Never republish or change the baseline."""
    jobs = {j.job_id: j for j in db.scalars(select(HubJob).where(not_deleted(HubJob))).all()}
    rows = db.scalars(select(HubDoneObservation).where(
        HubDoneObservation.observed_at < now_utc_naive() - timedelta(seconds=get_settings().done_scan_interval_sec),
        HubDoneObservation.object_key.is_not(None),
    ).order_by(HubDoneObservation.observed_at, HubDoneObservation.id).limit(limit)).all()
    for row in rows:
        job = jobs.get(row.job_id) if row.kind != "schema" else None
        if row.kind != "schema" and not job:
            row.observed_at = now_utc_naive()
            continue
        try:
            source = _job_source(db, job)
            if row.bucket and source.bucket != row.bucket:
                raise ValueError("original Landing bucket differs from configured bucket")
            directory = row.object_key.rsplit("/", 2)[0] + "/"
            if done_key(directory, row.partition_key, hourly=row.ingest_type == "cdc") != row.object_key:
                raise ValueError("unexpected historical Landing path")
            observe_key(db, job=job, job_id=row.job_id, kind=row.kind, ingest_type=row.ingest_type,
                        instance=row.instance_name, schema=row.schema_name, table=row.table_name,
                        prefix=directory, partition_key=row.partition_key, hourly=len(row.partition_key) == 10)
        except (ValueError, KeyError) as exc:
            if row.status != "invalid":
                db.info.setdefault("landing_alerts", []).append((row.job_id, row.partition_key, row.object_key, "invalid"))
            row.status, row.message, row.observed_at = "invalid", str(exc)[:1024], now_utc_naive()
    return len(rows)


def monitor_landing(factory):
    from sqlalchemy import text
    from app.services.alert import notify
    from app.services.cache import cache

    settings = get_settings()
    alerts = []
    engine = factory.kw["bind"]
    with engine.connect() as conn:
        mysql = engine.dialect.name == "mysql"
        lock = "starhub-done:" + hashlib.sha256(str(engine.url.database).encode()).hexdigest()[:40]
        if mysql and conn.scalar(text("SELECT GET_LOCK(:key, 0)"), {"key": lock}) != 1:
            return
        try:
            with factory(bind=conn) as db:
                if mysql:
                    conn.commit()
                refresh_done(db)
                recheck_history(db, settings.done_history_batch)
                db.commit()
                alerts = db.info.get("landing_alerts", [])
        finally:
            if mysql:
                conn.execute(text("SELECT RELEASE_LOCK(:key)"), {"key": lock})
    cache.invalidate_status()
    for job_id, part, key, status in alerts:
        notify("Landing 分区异常", f"{job_id} {part} {status}", extra={"key": key})


def overlay_cdc_readiness(db: Session, items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """CDC 落地就绪展示改为目录 done 状态。"""
    for item in items:
        job_id = f"{item.get('src_instance')}.{item.get('src_schema')}"
        row = db.scalar(
            select(HubDoneObservation).where(
                HubDoneObservation.job_id == job_id,
                HubDoneObservation.kind == "data",
                HubDoneObservation.table_name == (item.get("src_table") or ""),
                HubDoneObservation.partition_key == item.get("biz_hour_key"),
            )
        )
        item["done_status"] = row.status if row else "waiting"
        item["landing_ready"] = 1 if row and row.status in ("valid", "empty_valid") else 0
    return items


def overlay_cdc_schema_readiness(db: Session, items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """CDC Schema 落地就绪展示改为 Schema 目录 done 状态。"""
    for item in items:
        instance = item.get("src_instance") or ""
        row = db.scalar(
            select(HubDoneObservation).where(
                HubDoneObservation.job_id == f"{instance}.schema",
                HubDoneObservation.kind == "schema",
                HubDoneObservation.table_name == "",
                HubDoneObservation.partition_key == item.get("biz_hour_key"),
            )
        )
        item["done_status"] = row.status if row else "waiting"
        item["landing_ready"] = 1 if row and row.status in ("valid", "empty_valid") else 0
    return items
