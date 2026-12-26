"""二三方采集：创建入湖任务、push 数据写本区 S3，分区完成后发布 done.json。"""

from __future__ import annotations

import io
from typing import Any

from sqlalchemy.orm import Session

from app.exceptions import DependencyNotConfigured
from app.services import jobs
from app.services.s3_client import list_keys, put_bytes, put_json
from app.services.s3_sources import get_source
from app.tz import now_utc_naive, partition_tz_name


def create_job(db: Session, body: dict[str, Any]) -> dict[str, Any]:
    return jobs.create_collect_job(db, body)


def _require_partition_key(job_schedule: dict[str, Any] | None, partition_key: str) -> str:
    key = (partition_key or "").strip()
    freq = str((job_schedule or {}).get("frequency") or "hourly")
    if freq == "hourly" and len(key) == 10 and key.isdigit():
        return key
    if freq in ("daily", "weekly") and len(key) == 8 and key.isdigit():
        return key
    if freq == "monthly" and len(key) == 6 and key.isdigit():
        return key
    raise ValueError(f"invalid partition_key: {partition_key!r}")


def _rows_to_parquet(rows: list[dict[str, Any]], columns: list[dict[str, Any]]) -> bytes:
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise DependencyNotConfigured("pyarrow is not installed") from exc
    names = [str(c.get("name") or c.get("out_name") or "") for c in columns if c.get("name") or c.get("out_name")]
    if not names and rows:
        names = list(rows[0].keys())
    arrays = []
    for name in names:
        arrays.append(pa.array([row.get(name) for row in rows]))
    table = pa.Table.from_arrays(arrays, names=names) if names else pa.table({})
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def push_partition(
    db: Session,
    job_id: str,
    partition_key: str,
    body: dict[str, Any],
) -> dict[str, Any]:
    job = jobs.get_job(db, job_id)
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
    parquet = body.get("parquet_base64")
    if parquet:
        import base64

        payload = base64.b64decode(str(parquet))
    else:
        payload = _rows_to_parquet(rows, schema)
    key = f"{prefix}{table}+0+{offset}.parquet"
    put_bytes(source, key, payload, content_type="application/octet-stream")
    complete = bool(body.get("complete"))
    done = None
    if complete:
        objects = list_keys(source, prefix)
        files = [o for o in objects if not str(o.get("Key", "")).endswith("done.json")]
        done = {
            "partition_key": partition_key,
            "timezone": partition_tz_name(),
            "revision": 1,
            "file_count": len(files),
            "total_bytes": sum(int(o.get("Size") or 0) for o in files),
            "completed_at": now_utc_naive().isoformat() + "Z",
            "producer": "star-hub-manager",
        }
        put_json(source, f"{prefix}done.json", done)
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
