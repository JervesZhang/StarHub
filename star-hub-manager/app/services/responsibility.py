"""Shared partition boundaries for Landing observations and dashboard queries."""
from datetime import timedelta

from sqlalchemy import func

from app.models import HubJob
from app.tz import now_partition


def partition_range(query, column, lower, upper):
    # Compare on the common precision (month, day or hour).
    if lower:
        query = query.where(column >= func.substr(lower, 1, func.length(column)))
    if upper:
        query = query.where(column <= upper.ljust(10, "9"))
    return query


def job_frequency(job: HubJob | None) -> str:
    if job is None:
        return "hourly"
    if job.ingest_type == "cdc":
        return "hourly"
    return str((job.schedule_json or {}).get("frequency") or "hourly")


def previous_partition(job: HubJob, previous_hour: str) -> str:
    freq = job_frequency(job)
    if freq == "hourly":
        return previous_hour
    now = now_partition()
    if freq == "monthly":
        first = now.replace(day=1)
        prev = first - timedelta(days=1)
        return prev.strftime("%Y%m")
    if freq == "weekly":
        monday = now - timedelta(days=now.weekday() + 7)
        return monday.strftime("%Y%m%d")
    return (now - timedelta(days=1)).strftime("%Y%m%d")
