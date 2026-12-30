"""二三方采集：创建入湖任务、push 数据写本区 S3，分区完成后发布 done.json。"""

from __future__ import annotations

import io
from typing import Any

from sqlalchemy.orm import Session

from app.exceptions import ConflictError, S3Error
from app.services import jobs
from app.services.s3_client import get_json, put_bytes, same_bytes
from app.services.done_obs import close_partition
from app.services.s3_sources import get_source


def create_job(db: Session, body: dict[str, Any]) -> dict[str, Any]:
    return jobs.create_collect_job(db, body)


def _require_partition_key(job_schedule: dict[str, Any] | None, partition_key: str) -> str:
    key = (partition_key or "").strip()
    freq = str((job_schedule or {}).get("frequency") or "hourly")
    if freq == "hourly" and len(key) == 10 and key.isdigit():
        return key
    if freq == "weekly" and len(key) == 8 and key.isdigit():
        from datetime import datetime
        if datetime.strptime(key, "%Y%m%d").weekday() != 0:
            raise ValueError("weekly partition_key must be Monday")
        return key
    if freq == "daily" and len(key) == 8 and key.isdigit():
        return key
    if freq == "monthly" and len(key) == 6 and key.isdigit():
        return key
    raise ValueError(f"invalid partition_key: {partition_key!r}")


def arrow_type(pa, name):
    name = name.upper().replace(" ", "")
    if name.startswith("DECIMAL(") and name.endswith(")"):
        return pa.decimal128(*map(int, name[8:-1].split(",")))
    if name.startswith("VARCHAR("):
        return pa.string()
    types = {"BOOLEAN": pa.bool_(), "INT": pa.int32(), "INTEGER": pa.int32(), "BIGINT": pa.int64(),
             "TINYINT": pa.int8(), "SMALLINT": pa.int16(), "FLOAT": pa.float32(), "DOUBLE": pa.float64(),
             "STRING": pa.string(), "TEXT": pa.string(), "VARCHAR": pa.string(), "DATE": pa.date32(),
             "DATETIME": pa.timestamp("us"), "TIMESTAMP": pa.timestamp("us"), "BINARY": pa.binary()}
    if name not in types:
        raise ValueError(f"unsupported Parquet type: {name}")
    return types[name]


def _validated_parquet(rows, columns, encoded):
    import base64
    import pyarrow as pa
    import pyarrow.parquet as pq

    schema = pa.schema([pa.field(c.get("name") or c["out_name"], arrow_type(pa, c.get("type") or c["out_type"]),
                                 nullable=c.get("nullable", True)) for c in columns])
    if not schema or len(set(schema.names)) != len(schema):
        raise ValueError("invalid registered schema")
    if encoded is not None:
        raw = base64.b64decode(encoded, validate=True)
        if rows or not 0 < len(raw) <= 128 * 1024 * 1024:
            raise ValueError("invalid Parquet payload")
        table = pq.read_table(io.BytesIO(raw))
        if not schema.equals(table.schema) and (table.column_names != schema.names or
                any(c.type != field.type for c, field in zip(table.columns, schema))):
            raise ValueError("Parquet schema mismatch")
    else:
        if any(set(row) - set(schema.names) for row in rows):
            raise ValueError("unregistered column")
        table = pa.Table.from_pylist(rows, schema=schema)
    if any(not field.nullable and col.null_count for field, col in zip(schema, table.columns)):
        raise ValueError("required column contains NULL")
    if not table.num_rows:
        return None
    if encoded is None:
        buf = io.BytesIO()
        pq.write_table(table, buf)
        raw = buf.getvalue()
    if len(raw) > 128 * 1024 * 1024:
        raise ValueError("Landing file exceeds 128 MiB")
    return raw


def push_partition(
    db: Session,
    job_id: str,
    partition_key: str,
    body: dict[str, Any],
) -> dict[str, Any]:
    job = jobs.get_job(db, job_id)
    db.refresh(job, with_for_update=True)
    if job.ingest_type != "api":
        raise ValueError("push is only for collect jobs")
    if not job.enabled:
        raise ValueError("job is not enabled")
    partition_key = _require_partition_key(job.schedule_json, partition_key)
    source = get_source(db, job.s3_source)
    landing = job.landing_json or {}
    prefix = str(landing.get("path") or "").rstrip("/") + f"/{partition_key}/"
    table = job.table_name or "table"
    offset = int(body.get("offset") or 0)
    rows = list(body.get("rows") or [])
    schema = jobs.job_schema(db, job_id).get("columns") or []
    payload = _validated_parquet(rows, schema, body.get("parquet_base64"))
    key = f"{prefix}{table}+0+{offset}.parquet" if payload else None
    complete = body.get("complete") is True
    if not payload and not complete:
        raise ValueError("empty push requires complete=true")
    existing, _ = get_json(source, prefix + "done.json")
    if existing is not None:
        if not complete or (payload and not same_bytes(source, key, payload)):
            raise ConflictError("partition already closed")
    elif payload:
        try:
            put_bytes(source, key, payload, if_none_match="*")
        except S3Error:
            if not same_bytes(source, key, payload):
                raise
    done = None
    if complete:
        done = close_partition(source, prefix, partition_key)
        from app.services.done_obs import observe_key

        freq = str((job.schedule_json or {}).get("frequency") or "hourly")
        observe_key(
            db,
            job=job,
            job_id=job.job_id,
            kind="data",
            ingest_type="api",
            instance=None,
            schema=job.schema_name,
            table=job.table_name or "",
            partition_key=partition_key,
            prefix=str(landing.get("path") or ""),
            hourly=freq == "hourly",
        )
    return {
        "job_id": job.job_id,
        "partition_key": partition_key,
        "key": key,
        "rows": len(rows),
        "complete": complete,
        "done": done,
    }
