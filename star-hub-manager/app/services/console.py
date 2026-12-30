"""控制台汇总：接入任务分类、上一周期落地 / ODS / DAG、失败告警。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.config import get_settings
from app.models import CdcConnector, CdcConnectorStatus, HubDoneObservation, HubJob, HubLoadRecord
from app.services.airflow_client import configured, list_dag_runs, schema_run_hour
from app.services.connector_ops import (
    STATE_FAILED,
    STATE_PAUSED,
    STATE_STOPPED,
    operational_state,
)
from app.services.dag_registry import list_dags
from app.services.responsibility import job_frequency as _job_frequency, previous_partition as _job_previous_partition
from app.soft_delete import not_deleted
from app.tz import now_partition, partition_tz, previous_partition_hour_key

_UTC = timezone.utc
_DAG_RUN_LOOKBACK = 20
_CONNECTOR_ALERT_STATES = frozenset({STATE_FAILED, STATE_PAUSED, STATE_STOPPED})
_ROLE_SOURCE_INIT = "source_init"
_ODS_RUN_KINDS = frozenset({"binlog_load", "ods_load"})


def _empty_run_bucket() -> dict[str, int]:
    return {"success": 0, "failed": 0, "running": 0, "not_run": 0}


def _map_run_state(state: str | None) -> str:
    value = (state or "").strip().lower()
    if value == "success":
        return "success"
    if value == "failed":
        return "failed"
    if value in ("running", "queued"):
        return "running"
    return "not_run"


def _previous_window(hour_key: str) -> str:
    start = now_partition().replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)
    end = start + timedelta(hours=1)
    return f"{start.strftime('%Y-%m-%d %H:00')}–{end.strftime('%H:00')}"


def _in_done_alert_grace(job: HubJob, now: datetime) -> bool:
    """分区窗口结束后未满宽限时，done 缺失 / 异常不进入失败告警。"""
    grace = int(get_settings().done_alert_grace_minutes)
    if grace <= 0:
        return False
    freq = _job_frequency(job)
    if freq == "hourly":
        return now.minute < grace
    if now.hour > 0 or now.minute >= grace:
        return False
    if freq == "weekly":
        return now.weekday() == 0
    if freq == "monthly":
        return now.day == 1
    return True


def _parse_run_dt(run: dict[str, Any]) -> datetime | None:
    raw = run.get("logical_date") or run.get("execution_date") or run.get("data_interval_start")
    if not raw:
        return None
    text = str(raw).strip().replace("Z", "+00:00")
    try:
        value = datetime.fromisoformat(text)
    except ValueError:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=_UTC)
    return value


def _partition_from_dt(dt: datetime, job: HubJob | None) -> str:
    local = dt.astimezone(partition_tz())
    freq = _job_frequency(job)
    if freq == "hourly":
        return local.strftime("%Y%m%d%H")
    if freq == "monthly":
        return local.strftime("%Y%m")
    if freq == "weekly":
        monday = local - timedelta(days=local.weekday())
        return monday.strftime("%Y%m%d")
    return local.strftime("%Y%m%d")


def _run_partition_keys(run: dict[str, Any], job: HubJob | None) -> set[str]:
    conf = run.get("conf") or {}
    keys: set[str] = set()
    for field in ("partition_key", "hour", "schema_hour"):
        value = str(conf.get(field) or "").strip()
        if value:
            keys.add(value)
    if keys:
        return keys
    logical = _parse_run_dt(run)
    if logical is None:
        return keys
    keys.add(_partition_from_dt(logical, job))
    return keys


def _run_for_partition(
    runs: list[dict[str, Any]],
    partition_key: str,
    job: HubJob | None,
    run_kind: str | None = None,
) -> dict[str, Any] | None:
    for run in runs:
        if run_kind == "schema_load":
            if schema_run_hour(run) == partition_key:
                return run
        elif len(partition_key) == 8 and job and job.ingest_type == "cdc":
            if any(key[:8] == partition_key for key in _run_partition_keys(run, job)):
                return run
        elif partition_key in _run_partition_keys(run, job):
            return run
    return None


def _append_connector_failures(db: Session, failures: list[dict[str, Any]]) -> None:
    connectors = db.scalars(select(CdcConnector).where(not_deleted(CdcConnector))).all()
    if not connectors:
        return
    statuses = {
        row.connector_name: row
        for row in db.scalars(select(CdcConnectorStatus)).all()
    }
    reason_by_state = {
        STATE_FAILED: "Connector 失败",
        STATE_PAUSED: "Connector 已暂停",
        STATE_STOPPED: "Connector 已停止",
    }
    for connector in connectors:
        status = statuses.get(connector.name)
        state = operational_state(
            status.connector_state if status is not None else None,
            bool(status.healthy) if status is not None else None,
            status.tasks_json if status is not None else None,
        )
        if state not in _CONNECTOR_ALERT_STATES:
            continue
        if connector.role == _ROLE_SOURCE_INIT and state == STATE_STOPPED:
            continue
        failures.append(
            {
                "object": connector.name,
                "reason": reason_by_state[state],
                "kind": "connector",
                "connector": connector.name,
            }
        )


def console_summary(db: Session) -> dict[str, Any]:
    jobs = db.scalars(select(HubJob).where(not_deleted(HubJob))).all()
    jobs_by_id = {job.job_id: job for job in jobs}
    by_type = {"cdc": 0, "jdbc": 0, "api": 0}
    for job in jobs:
        if job.ingest_type in by_type:
            by_type[job.ingest_type] += 1
    previous_hour = previous_partition_hour_key()
    now = now_partition()
    landing = {"ready": 0, "empty": 0, "missing": 0, "invalid": 0, "waiting": 0}
    failures: list[dict[str, Any]] = []
    done_rows = db.scalars(
        select(HubDoneObservation).where(HubDoneObservation.kind == "data",
            HubDoneObservation.partition_key.in_({_job_previous_partition(job, previous_hour) for job in jobs}))
    ).all()
    done_by_job = {}
    for row in done_rows:
        done_by_job.setdefault((row.job_id, row.partition_key), set()).add(row.status)
    for job in jobs:
        part = _job_previous_partition(job, previous_hour)
        states = done_by_job.get((job.job_id, part), {"waiting"})
        # A valid table must never hide another table's invalid or missing marker.
        status = next((state for state in ("invalid", "missing", "waiting", "valid", "empty_valid")
                       if state in states), "not_applicable")
        if status == "not_applicable":
            continue
        if status == "valid":
            landing["ready"] += 1
        elif status == "empty_valid":
            landing["empty"] += 1
        elif status == "invalid":
            landing["invalid"] += 1
            if not _in_done_alert_grace(job, now):
                failures.append(
                    {
                        "object": job.job_name,
                        "reason": "上一分区 done 异常",
                        "kind": "done",
                        "job_id": job.job_id,
                    }
                )
        elif status == "missing":
            landing["missing"] += 1
            if not _in_done_alert_grace(job, now):
                failures.append(
                    {
                        "object": job.job_name,
                        "reason": "上一分区 done 缺失",
                        "kind": "done",
                        "job_id": job.job_id,
                    }
                )
        else:
            landing["waiting"] += 1

    def daily_cdc(dag):
        return (dag.get("ingest_type") == "cdc" and dag.get("run_kind") == "ods_load"
                and (dag.get("schedule") or {}).get("frequency") == "daily")

    daily_runs = _empty_run_bucket()
    ods_load = _empty_run_bucket()
    dag_summary = _empty_run_bucket()
    dags = list_dags(db)
    if configured():
        for dag in dags:
            job = jobs_by_id.get(str(dag.get("job_id") or ""))
            partition_key = (
                _job_previous_partition(job, previous_hour) if job is not None else previous_hour
            )
            if (job and job.ingest_type == "cdc" and dag.get("run_kind") == "ods_load"
                    and (dag.get("schedule") or {}).get("frequency") == "daily"):
                partition_key = (now - timedelta(days=1)).strftime("%Y%m%d")
            try:
                runs = list_dag_runs(dag["dag_id"], limit=_DAG_RUN_LOOKBACK)
            except Exception:
                runs = []
            latest = runs[0] if runs else None
            previous_run = _run_for_partition(runs, partition_key, job, dag.get("run_kind"))
            mapped = _map_run_state((previous_run or {}).get("state") if previous_run else None)
            if daily_cdc(dag):
                daily_runs[mapped] += 1
            else:
                dag_summary[mapped] += 1
                if dag.get("run_kind") in _ODS_RUN_KINDS:
                    ods_load[mapped] += 1
            latest_state = _map_run_state((latest or {}).get("state") if latest else None)
            if latest_state == "failed":
                failures.append(
                    {
                        "object": dag["dag_id"],
                        "reason": "最近 DagRun 失败",
                        "kind": "run",
                        "job_id": dag.get("job_id"),
                    }
                )
    else:
        daily_runs["not_run"] = sum(daily_cdc(d) for d in dags)
        dags = [d for d in dags if not daily_cdc(d)]
        dag_summary["not_run"] = len(dags)
        ods_load["not_run"] = sum(1 for d in dags if d.get("run_kind") in _ODS_RUN_KINDS)

    _append_connector_failures(db, failures)

    expected = {j.job_id: _job_previous_partition(j, previous_hour) for j in jobs if j.ingest_type != "cdc"}
    load_ok = db.scalars(
        select(HubLoadRecord).where(
            HubLoadRecord.partition_key.in_(set(expected.values())),
            HubLoadRecord.status == "ok",
        )
    ).all()
    return {
        "jobs": by_type,
        "job_counts": by_type,
        "job_count": len(jobs),
        "job_total": len(jobs),
        "previous_hour": previous_hour,
        "previous_partition": previous_hour,
        "previous_window": _previous_window(previous_hour),
        "landing": landing,
        "ods_load": ods_load,
        "cdc_daily_runs": daily_runs,
        "dag_summary": dag_summary,
        "done_valid": landing["ready"] + landing["empty"],
        "done_expected": sum(landing.values()),
        "failed_dags": dag_summary["failed"],
        "ods_success": ods_load["success"],
        "hub_load_ok": sum(expected.get(row.job_id) == row.partition_key for row in load_ok),
        "failures": failures,
    }
