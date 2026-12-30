"""StarHub 海外接入 API：jobs / 数据源 / 湖仓引擎 / DAG / 运行 / 二三方采集。"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Query, Response
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.auth import CurrentUser, require_admin, require_user
from app.db import get_db
from app.http_errors import http_from_exc
from app.models import HubDag
from app.schemas import SnapshotRequest, TablesPatch
from app.services import (
    airflow_client,
    collect,
    dag_registry,
    dag_release_tasks,
    jdbc_sources,
    jobs,
    s3_sources,
    sql_engine,
)

router = APIRouter(prefix="/api/v1", tags=["starhub"], dependencies=[Depends(require_user)])


@router.get("/jobs")
def list_jobs(
    keyword: str | None = Query(None),
    q: str | None = Query(None),
    ingest_type: str | None = Query(None),
    source: str | None = Query(None),
    source_ref: str | None = Query(None),
    run_status: str | None = Query(None),
    release_status: str | None = Query(None),
    airflow_ready: bool | None = Query(None),
    actual_enabled: bool | None = Query(None),
    has_release_error: bool | None = Query(None),
    missing_done: bool = Query(False),
    db: Session = Depends(get_db),
):
    items = jobs.list_jobs(
        db,
        keyword=keyword or q,
        ingest_type=ingest_type,
        source=source or source_ref,
        run_status=run_status,
        release_status=release_status,
        airflow_ready=airflow_ready,
        actual_enabled=actual_enabled,
        has_release_error=has_release_error,
        missing_done=missing_done,
    )
    return {"count": len(items), "items": items}


@router.post("/jobs", status_code=201)
def create_job(body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        return jobs.create_job(db, body)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/jobs/{job_id}")
def get_job(job_id: str, db: Session = Depends(get_db)):
    try:
        return jobs.job_detail(db, job_id)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.put("/jobs/{job_id}")
def update_job(job_id: str, body: dict[str, Any], db: Session = Depends(get_db), response: Response = None):
    try:
        row = jobs.get_job(db, job_id)
        if body.get("schedule") and not body.get("resubmit"):
            if response is not None:
                response.status_code = 202
            return jobs.update_schedule(db, job_id, body["schedule"])
        if row.lifecycle == "rejected" or body.get("resubmit"):
            return jobs.resubmit_job(db, job_id, body)
        return jobs.job_out(row, db)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/jobs/{job_id}/disable", status_code=202)
def disable_job(job_id: str, db: Session = Depends(get_db)):
    try:
        return jobs.disable_job(db, job_id)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/jobs/{job_id}/enable", status_code=202)
def enable_job(job_id: str, body: dict[str, Any] | None = None, db: Session = Depends(get_db)):
    try:
        return jobs.enable_job(db, job_id, body or {})
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/jobs/{job_id}/publish", status_code=202)
def publish_job(job_id: str, db: Session = Depends(get_db)):
    try:
        return jobs.publish_job(db, job_id)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.patch("/jobs/{job_id}/tables")
def patch_job_tables(job_id: str, body: TablesPatch, db: Session = Depends(get_db)):
    from app.routers.instances import patch_tables

    job = jobs.get_job(db, job_id)
    if job.ingest_type != "cdc":
        raise http_from_exc(ValueError("tables patch is CDC only"))
    if job.lifecycle in ("pending_approval", "rejected") or not job.enabled:
        raise http_from_exc(ValueError("job is not enabled"))
    return patch_tables(job.source_ref, job.schema_name or "", body, db)


@router.post("/jobs/{job_id}/snapshot")
def snapshot_job(job_id: str, body: SnapshotRequest, db: Session = Depends(get_db)):
    from app.routers.instances import trigger_snapshot

    job = jobs.get_job(db, job_id)
    if job.ingest_type != "cdc":
        raise http_from_exc(ValueError("snapshot is CDC only"))
    if job.lifecycle in ("pending_approval", "rejected") or not job.enabled:
        raise http_from_exc(ValueError("job is not enabled"))
    return trigger_snapshot(job.source_ref, job.schema_name or "", body, db)


@router.get("/jobs/{job_id}/onboard-tasks")
def job_onboard_tasks(
    job_id: str,
    status: str | None = Query(None),
    limit: int = Query(50),
    offset: int = Query(0),
    db: Session = Depends(get_db),
):
    from app.routers.instances import list_onboard_tasks

    job = jobs.get_job(db, job_id)
    return list_onboard_tasks(job.source_ref, job.schema_name or "", status, limit, offset, db)


@router.post("/jobs/{job_id}/onboard-tasks/{task_id}/cancel")
def cancel_job_onboard(job_id: str, task_id: int, db: Session = Depends(get_db)):
    from app.routers.instances import cancel_onboard_task

    job = jobs.get_job(db, job_id)
    return cancel_onboard_task(job.source_ref, job.schema_name or "", task_id, db)


@router.put("/jobs/{job_id}/schedule", status_code=202)
def put_schedule(job_id: str, body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        return jobs.update_schedule(db, job_id, body)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.put("/jobs/{job_id}/ods-target")
def put_ods_target(job_id: str, body: dict[str, Any], db: Session = Depends(get_db), response: Response = None):
    try:
        result = jobs.update_ods_target(db, job_id, body)
        if result.get("accepted") and response is not None:
            response.status_code = 202
        return result
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/jobs/{job_id}/schema")
def get_job_schema(job_id: str, db: Session = Depends(get_db)):
    try:
        return jobs.job_schema(db, job_id)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/jobs/{job_id}/schema/history")
def get_job_schema_history(job_id: str, db: Session = Depends(get_db)):
    try:
        return jobs.job_schema_history(db, job_id)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/s3-sources")
def list_s3(db: Session = Depends(get_db)):
    return {"items": s3_sources.list_sources(db)}


@router.post("/s3-sources", status_code=201)
def create_s3(body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        return s3_sources.create_source(db, body)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/s3-sources/{name}")
def get_s3(name: str, db: Session = Depends(get_db)):
    try:
        return s3_sources.source_out(s3_sources.get_source(db, name))
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.put("/s3-sources/{name}")
def put_s3(name: str, body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        return s3_sources.update_source(db, name, body)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.delete("/s3-sources/{name}")
def delete_s3(name: str, db: Session = Depends(get_db)):
    try:
        s3_sources.delete_source(db, name)
        return {"deleted": name}
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/s3-sources/{name}/probe")
def probe_s3(name: str, db: Session = Depends(get_db)):
    try:
        return s3_sources.probe(db, name)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/jdbc-sources")
def list_jdbc_sources(db: Session = Depends(get_db)):
    return {"items": jdbc_sources.list_sources(db)}


@router.post("/jdbc-sources", status_code=201)
def create_jdbc_source(body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        return jdbc_sources.create_source_row(db, body)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/jdbc-sources/{region}")
def get_jdbc_source(region: str, db: Session = Depends(get_db)):
    try:
        src = jdbc_sources.get_source(db, region)
        return jdbc_sources.source_out(src)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.put("/jdbc-sources/{region}")
def put_jdbc_source(region: str, body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        return jdbc_sources.update_source_row(db, region, body)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.delete("/jdbc-sources/{region}")
def delete_jdbc_source(region: str, db: Session = Depends(get_db)):
    try:
        jdbc_sources.delete_source_row(db, region)
        return {"deleted": region}
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/jdbc-sources/{region}/probe")
def probe_jdbc(region: str, db: Session = Depends(get_db)):
    try:
        return jdbc_sources.probe_source(db, region)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/jdbc-sources/{region}/tables")
def jdbc_tables(region: str, schema: str | None = Query(None), db: Session = Depends(get_db)):
    try:
        src = jdbc_sources.get_source(db, region)
        items = jdbc_sources.list_tables(db, region, schema or src.database_name)
        return {"schema": schema or src.database_name, "count": len(items), "items": items}
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/jdbc-sources/{region}/validate")
def jdbc_validate(region: str, body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        return jdbc_sources.validate_sql(db, region, body)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/jdbc-sources/{region}/describe")
def jdbc_describe(region: str, body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        return jdbc_sources.describe_source(db, region, body)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/collect/jobs", status_code=201)
def create_collect_job(body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        return collect.create_job(db, body)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/collect/jobs/{job_id}/partitions/{partition_key}/push")
def push_collect_partition(
    job_id: str,
    partition_key: str,
    body: dict[str, Any],
    db: Session = Depends(get_db),
):
    try:
        return collect.push_partition(db, job_id, partition_key, body)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/sql-engine")
def get_sql_engine(db: Session = Depends(get_db), _admin: CurrentUser = Depends(require_admin)):
    return sql_engine.get_engine(db)


@router.put("/sql-engine")
def put_sql_engine(
    body: dict[str, Any],
    db: Session = Depends(get_db),
    _admin: CurrentUser = Depends(require_admin),
):
    try:
        return sql_engine.save_engine(db, body)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/sql-engine/probe")
def probe_sql_engine(db: Session = Depends(get_db), _admin: CurrentUser = Depends(require_admin)):
    try:
        return sql_engine.probe_engine(db)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/dags")
def list_dags(job_id: str | None = None, dag_id: str | None = None,
              publish_status: str | None = None, run_kind: str | None = None,
              airflow_seen: bool | None = None, db: Session = Depends(get_db)):
    return {"items": dag_registry.list_dags(db, job_id, dag_id=dag_id,
            publish_status=publish_status, run_kind=run_kind, airflow_seen=airflow_seen)}


@router.get("/jobs/{job_id}/dags")
def job_dags(job_id: str, db: Session = Depends(get_db)):
    jobs.get_job(db, job_id)
    return {"items": dag_registry.list_dags(db, job_id)}


@router.get("/jobs/{job_id}/release-tasks")
def job_release_tasks(job_id: str, status: str | None = None,
                      limit: int = Query(50, ge=1, le=500), offset: int = Query(0, ge=0),
                      db: Session = Depends(get_db)):
    jobs.get_job(db, job_id)
    return dag_release_tasks.list_tasks(db, job_id=job_id, status=status, limit=limit, offset=offset)


@router.get("/dags/{dag_id}/publish-history")
def dag_publish_history(dag_id: str, limit: int = Query(50, ge=1, le=500),
                        offset: int = Query(0, ge=0), db: Session = Depends(get_db)):
    try:
        return dag_registry.publish_history(db, dag_id, limit=limit, offset=offset)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/release-tasks")
def list_release_tasks(
    job_id: str | None = Query(None),
    status: str | None = Query(None),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
    dag_id: str | None = None,
    task_type: str | None = None,
    trace_id: str | None = None,
):
    return dag_release_tasks.list_tasks(
        db,
        job_id=job_id,
        dag_id=dag_id,
        task_type=task_type,
        trace_id=trace_id,
        status=status,
        limit=limit,
        offset=offset,
    )


@router.get("/release-tasks/{task_id}")
def get_release_task(task_id: int, db: Session = Depends(get_db)):
    try:
        return dag_release_tasks.task_out(dag_release_tasks.get_task(db, task_id))
    except Exception as exc:
        raise http_from_exc(exc) from exc


def _run_partition(run: dict[str, Any], kind: str | None) -> dict[str, Any]:
    conf = run.get("conf") or {}
    schema_hour = airflow_client.schema_run_hour(run) if kind == "schema_load" else conf.get("schema_hour")
    return {
        "partition_key": schema_hour if kind == "schema_load" else conf.get("partition_key") or conf.get("hour"),
        "hour": conf.get("hour"),
        "schema_hour": schema_hour,
    }


@router.get("/runs")
def list_runs(
    job_id: str | None = Query(None),
    dag_id: str | None = Query(None),
    run_kind: str | None = Query(None),
    state: str | None = Query(None),
    db: Session = Depends(get_db),
):
    try:
        airflow_client.require_configured()
        dags = dag_registry.list_dags(db, job_id)
        items = []
        for dag in dags:
            if dag_id and dag["dag_id"] != dag_id:
                continue
            if run_kind and dag["run_kind"] != run_kind:
                continue
            for run in airflow_client.list_dag_runs(dag["dag_id"]):
                st = (run.get("state") or "").lower()
                mapped = {"success": "success", "failed": "failed", "running": "running", "queued": "queued"}.get(st, st)
                if state and mapped != state:
                    continue
                items.append(
                    {
                        "dag_id": dag["dag_id"],
                        "run_id": run.get("dag_run_id") or run.get("run_id"),
                        "job_id": dag["job_id"],
                        "run_kind": dag["run_kind"],
                        "task_name": dag["dag_id"],
                        "subtitle": dag.get("subtitle"),
                        **_run_partition(run, dag["run_kind"]),
                        "state": mapped,
                        "ops_url": airflow_client.ops_url(
                            dag["dag_id"], run.get("dag_run_id") or run.get("run_id")
                        ),
                        "started_at": run.get("start_date"),
                        "ended_at": run.get("end_date"),
                    }
                )
        return {"count": len(items), "items": items}
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/runs/{dag_id}/{run_id}")
def get_run(dag_id: str, run_id: str, db: Session = Depends(get_db)):
    try:
        airflow_client.require_configured()
        run = airflow_client.get_dag_run(dag_id, run_id)
        tasks = airflow_client.list_task_instances(dag_id, run_id)
        kind = db.scalar(select(HubDag.run_kind).where(HubDag.dag_id == dag_id))
        return {
            "dag_id": dag_id,
            "run_id": run_id,
            "run_kind": kind,
            "state": run.get("state"),
            **_run_partition(run, kind),
            "ops_url": airflow_client.ops_url(dag_id, run_id),
            "tasks": tasks,
            "started_at": run.get("start_date"),
            "ended_at": run.get("end_date"),
        }
    except Exception as exc:
        raise http_from_exc(exc) from exc
