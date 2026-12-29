from __future__ import annotations

from typing import Any
import re

from app.models import HubDag, HubJob
from app.config import get_settings
from app.dag_config_contract import validate_config, cron_for_schedule
from app.services import ods_names
from app.tz import partition_tz_name

_CONFIG_VERSION = 1
_DEFAULT_TEMPLATE_VERSION = "v1"


def template_name_for(*, ingest_type: str, run_kind: str) -> str:
    if ingest_type == "cdc" and run_kind == "schema_load":
        return "cdc_schema_load"
    if ingest_type == "cdc" and run_kind == "binlog_load":
        return "cdc_binlog_load"
    if ingest_type == "cdc" and run_kind == "ods_load":
        return "cdc_ods_load"
    if ingest_type == "jdbc" and run_kind == "ods_load":
        return "jdbc_ods_load"
    if ingest_type == "api" and run_kind == "ods_load":
        return "collect_ods_load"
    raise ValueError(f"unsupported ingest_type/run_kind: {ingest_type}/{run_kind}")


def _schedule_parts(schedule: dict[str, Any] | None) -> tuple[str, str]:
    data = dict(schedule or {})
    frequency = str(data.get("frequency") or "hourly").strip().lower()
    default_run_at = "05" if frequency == "hourly" else ("1 01:00" if frequency in ("weekly", "monthly") else "01:00")
    run_at = str(data.get("run_at") or default_run_at).strip()
    return frequency, run_at


def schedule_for_dag(schedule: dict[str, Any] | None, *, ingest_type: str,
                     run_kind: str, ods_table: str | None) -> dict[str, Any]:
    """Daily CDC warehouse runs follow the last binlog hour, at midnight + delay."""
    result = dict(schedule or {})
    if ingest_type == "cdc" and run_kind == "ods_load" and (ods_table or "").rsplit("_", 1)[-1] in {"di", "df"}:
        frequency, run_at = _schedule_parts(result)
        if frequency == "hourly":
            minute = int(run_at)
            if not 0 <= minute <= 59:
                raise ValueError("invalid CDC hourly delay")
            result.update(frequency="daily", run_at=f"00:{minute:02d}", partition_key_fmt="yyyyMMdd")
        elif frequency != "daily":
            raise ValueError("daily CDC warehouse requires a daily schedule")
    return result


def schedule_to_cron(schedule: dict[str, Any] | None) -> str:
    return cron_for_schedule(schedule)


def _validate_clock(hour: str, minute: str) -> None:
    if not 0 <= int(hour) <= 23 or not 0 <= int(minute) <= 59:
        raise ValueError("run_at must be a valid HH:mm")


def retry_for(run_kind: str, schedule: dict[str, Any] | None) -> dict[str, int]:
    retries = ((schedule or {}).get("retries_by_kind") or {}).get(run_kind) or {}
    result = {
        "retries": int(retries.get("retries", 3) or 0),
        "retry_delay_sec": int(retries.get("retry_delay_sec", 60) or 0),
    }
    if result["retries"] < 0 or result["retry_delay_sec"] < 0:
        raise ValueError("retry settings must be non-negative")
    return result


def _cdc_table_for(job: HubJob, dag: HubDag) -> str | None:
    payload = dict(job.payload_json or {})
    for table in list(payload.get("tables") or []):
        if dag.run_kind == "binlog_load" and ods_names.cdc_binlog_ods(job.schema_name or "", table, job.source_ref) == dag.dag_id:
            return table
    for item in list(payload.get("dwd_tables") or payload.get("ods_tables") or []):
        src = item.get("src_table") or item.get("table")
        mode = item.get("table_mode") or item.get("mode")
        if src and mode and dag.run_kind == "ods_load":
            if ods_names.cdc_warehouse_ods(job.schema_name or "", str(src), job.source_ref, str(mode)) == dag.dag_id:
                return str(src)
    tables = list(payload.get("tables") or [])
    if len(tables) == 1 and dag.run_kind != "schema_load":
        return str(tables[0])
    return None


def render_dag_config(job: HubJob, dag: HubDag, *, publish_version: int, enabled: bool,
                      registered_schema: list | None = None, schema_version: int | None = None) -> dict[str, Any]:
    if not re.fullmatch(r"[A-Za-z0-9_.-]{1,250}", dag.dag_id) or publish_version < 1:
        raise ValueError("invalid DAG id or publish version")
    template_name = dag.template_name or template_name_for(
        ingest_type=job.ingest_type,
        run_kind=dag.run_kind,
    )
    schedule = schedule_for_dag(dag.desired_schedule_json or job.schedule_json,
                                ingest_type=job.ingest_type, run_kind=dag.run_kind,
                                ods_table=dag.ods_table or dag.dag_id)
    frequency, run_at = _schedule_parts(schedule)
    source: dict[str, Any] = {
        "source_ref": job.source_ref,
        "source_type": job.source_type or job.ingest_type,
        "landing": job.landing_json or {},
    }
    if job.ingest_type == "cdc":
        payload = dict(job.payload_json or {})
        source.update(
            {
                "instance": job.source_ref,
                "schema": job.schema_name,
                "tables": list(payload.get("tables") or []),
                "skip_init_tables": list(payload.get("skip_init_tables") or []),
            }
        )
        table_name = _cdc_table_for(job, dag)
        if table_name:
            source["table"] = table_name
    elif job.ingest_type == "jdbc":
        source.update(dict(job.extract_json or {}))
        if job.table_name:
            source.setdefault("table", job.table_name)
    elif job.ingest_type == "api":
        source.update(dict(job.producer_json or {}))
        if job.table_name:
            source.setdefault("table", job.table_name)
    target = dict(job.ods_target_json or {})
    target["ods_table"] = dag.ods_table or target.get("table") or job.job_name
    source["landing_path"] = (job.landing_json or {}).get("path", "")
    if job.ingest_type == "cdc" and dag.run_kind == "schema_load":
        # Instance-wide schema ingestion must not depend on whichever schema published last.
        source = {"instance": job.source_ref, "source_ref": job.source_ref, "source_type": "cdc",
                  "landing_path": (job.landing_json or {}).get("schema_path", ""),
                  "landing": {key: value for key, value in (job.landing_json or {}).items()
                              if key in ("bucket", "s3_source", "timezone", "format", "schema_path")}}
        target.pop("table", None)
        target.pop("ods_table", None)
    elif job.ingest_type == "cdc":
        table = source.get("table")
        if not table:
            raise ValueError(f"cannot resolve source table for DAG: {dag.dag_id}")
        if dag.run_kind == "ods_load":
            source["binlog_ods_table"] = ods_names.cdc_binlog_ods(job.schema_name or "", table, job.source_ref)
            target["warehouse_mode"] = dag.dag_id.rsplit("_", 1)[-1]
            for item in (job.payload_json or {}).get("ods_tables") or (job.payload_json or {}).get("dwd_tables") or []:
                if ((item.get("src_table") or item.get("table")) == table
                        and (item.get("table_mode") or item.get("mode")) == target["warehouse_mode"]):
                    for field in ("business_db", "pk_columns", "track_columns", "partition_live_number"):
                        if field in item:
                            target[field] = item[field]
        target["table"] = dag.ods_table
    if job.ingest_type == "jdbc":
        source["extract"] = dict(job.extract_json or {})
    if job.ingest_type in ("jdbc", "api") and registered_schema is not None:
        source["registered_schema"] = registered_schema
        source["schema_version"] = schema_version
    runtime = {
        "owner": "starhub",
        "tags": ["starhub", job.ingest_type, dag.run_kind, f"starhub_publish_version:{publish_version}"],
        "max_active_runs": 1,
        "catchup": False,
        "pool": "starhub_default",
    }
    return validate_config({
        "config_version": _CONFIG_VERSION,
        "publish_version": int(publish_version),
        "dag_id": dag.dag_id,
        "job_id": f"instance:{job.source_ref}" if dag.run_kind == "schema_load" else job.job_id,
        "ingest_type": job.ingest_type,
        "run_kind": dag.run_kind,
        "template_name": template_name,
        "template_version": dag.template_version or _DEFAULT_TEMPLATE_VERSION,
        "enabled": bool(enabled),
        "schedule": {
            "cron": schedule_to_cron(schedule),
            "timezone": partition_tz_name(),
            "frequency": frequency,
            "run_at": run_at,
            **({"month_day_mode": schedule.get("month_day_mode", "day")} if frequency == "monthly" else {}),
        },
        "retry": retry_for(dag.run_kind, schedule),
        "source": source,
        "target": target,
        "runtime": runtime,
        "extras": {
            "environment": get_settings().starhub_env,
            "datacenter": get_settings().starhub_region,
            "job_name": job.source_ref if dag.run_kind == "schema_load" else job.job_name,
            "subtitle": dag.subtitle,
            "s3_source": job.s3_source,
        },
    })
