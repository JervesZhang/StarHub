"""登记 Airflow DAG 到控制面。未配置 Airflow 时只写 hub_dag，不假装运行。"""

from __future__ import annotations

from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models import HubDag
from app.serialize import dt_iso
from app.services import airflow_client
from app.tz import now_utc_naive


def dag_out(row: HubDag) -> dict[str, Any]:
    return {
        "dag_id": row.dag_id,
        "job_id": row.job_id,
        "run_kind": row.run_kind,
        "ods_table": row.ods_table,
        "subtitle": row.subtitle,
        "paused": bool(row.paused),
        "schedule": row.schedule_json,
        "ops_url": airflow_client.ops_url(row.dag_id),
        "created_at": dt_iso(row.created_at),
        "updated_at": dt_iso(row.updated_at),
    }


def replace_job_dags(
    db: Session,
    job_id: str,
    specs: list[dict[str, str]],
    schedule: dict[str, Any] | None,
) -> list[HubDag]:
    """按最新模板登记 DAG，并暂停该任务已废弃的 DAG。"""
    rows = register_dags(db, job_id, specs, schedule)
    keep = {spec["dag_id"] for spec in specs}
    stale = db.scalars(select(HubDag).where(HubDag.job_id == job_id)).all()
    for row in stale:
        if row.dag_id in keep:
            continue
        pause_dag(db, row.dag_id, True)
        db.delete(row)
    db.flush()
    return rows


def register_dags(
    db: Session,
    job_id: str,
    specs: list[dict[str, str]],
    schedule: dict[str, Any] | None,
) -> list[HubDag]:
    now = now_utc_naive()
    rows: list[HubDag] = []
    for spec in specs:
        dag_id = spec["dag_id"]
        row = db.scalar(select(HubDag).where(HubDag.dag_id == dag_id))
        if row is None:
            row = HubDag(
                dag_id=dag_id,
                job_id=job_id,
                run_kind=spec["run_kind"],
                ods_table=spec.get("ods_table") or None,
                subtitle=spec.get("subtitle") or None,
                paused=0,
                schedule_json=schedule,
                created_at=now,
                updated_at=now,
            )
            db.add(row)
        else:
            row.job_id = job_id
            row.run_kind = spec["run_kind"]
            row.ods_table = spec.get("ods_table") or None
            row.subtitle = spec.get("subtitle") or None
            row.paused = 0
            row.schedule_json = schedule
            row.updated_at = now
        rows.append(row)
        if airflow_client.configured():
            try:
                airflow_client.set_paused(dag_id, False)
            except Exception:
                # 登记以控制面为准；Airflow 侧 DAG 由部署流水线发布，此处失败不假装已调度。
                pass
    db.flush()
    return rows


def pause_dag(db: Session, dag_id: str, paused: bool) -> None:
    now = now_utc_naive()
    row = db.scalar(select(HubDag).where(HubDag.dag_id == dag_id))
    if row is None:
        return
    row.paused = 1 if paused else 0
    row.updated_at = now
    if airflow_client.configured():
        airflow_client.set_paused(row.dag_id, paused)
    db.flush()


def pause_job_dags(db: Session, job_id: str, paused: bool) -> None:
    now = now_utc_naive()
    rows = db.scalars(select(HubDag).where(HubDag.job_id == job_id)).all()
    for row in rows:
        row.paused = 1 if paused else 0
        row.updated_at = now
        if airflow_client.configured():
            airflow_client.set_paused(row.dag_id, paused)
    db.flush()


def list_dags(db: Session, job_id: str | None = None) -> list[dict[str, Any]]:
    q = select(HubDag).order_by(HubDag.dag_id)
    if job_id:
        q = q.where(HubDag.job_id == job_id)
    return [dag_out(r) for r in db.scalars(q).all()]


def update_schedule(db: Session, job_id: str, schedule: dict[str, Any]) -> None:
    now = now_utc_naive()
    rows = db.scalars(select(HubDag).where(HubDag.job_id == job_id)).all()
    for row in rows:
        row.schedule_json = schedule
        row.updated_at = now
    db.flush()
