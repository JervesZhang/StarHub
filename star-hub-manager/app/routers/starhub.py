"""StarHub 海外接入 API：jobs / 数据源 / 分级分类 / 湖仓引擎 / DAG / 运行。"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Query
from sqlalchemy.orm import Session

from app.auth import CurrentUser, require_admin, require_user
from app.db import get_db
from app.http_errors import http_from_exc
from app.services import (
    airflow_client,
    classify,
    dag_registry,
    jdbc_sources,
    jobs,
    s3_path,
    s3_sources,
    sql_engine,
)
from app.services.s3_client import list_keys
from app.services.databricks_client import execute_sql
from app.services.sql_engine import require_engine

router = APIRouter(prefix="/api/v1", tags=["starhub"], dependencies=[Depends(require_user)])


@router.get("/jobs")
def list_jobs(
    keyword: str | None = Query(None),
    q: str | None = Query(None),
    ingest_type: str | None = Query(None),
    source: str | None = Query(None),
    source_ref: str | None = Query(None),
    run_status: str | None = Query(None),
    missing_done: bool = Query(False),
    db: Session = Depends(get_db),
):
    items = jobs.list_jobs(
        db,
        keyword=keyword or q,
        ingest_type=ingest_type,
        source=source or source_ref,
        run_status=run_status,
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
def update_job(job_id: str, body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        row = jobs.get_job(db, job_id)
        if body.get("schedule"):
            return jobs.update_schedule(db, job_id, body["schedule"])
        return jobs.job_out(row, db)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/jobs/{job_id}/disable")
def disable_job(job_id: str, db: Session = Depends(get_db)):
    try:
        return jobs.disable_job(db, job_id)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/jobs/{job_id}/enable")
def enable_job(job_id: str, body: dict[str, Any] | None = None, db: Session = Depends(get_db)):
    try:
        return jobs.enable_job(db, job_id, body or {})
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/jobs/{job_id}/publish")
def publish_job(job_id: str, db: Session = Depends(get_db)):
    try:
        return jobs.publish_job(db, job_id)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.patch("/jobs/{job_id}/tables")
def patch_job_tables(job_id: str, body: dict[str, Any], db: Session = Depends(get_db)):
    from app.routers.instances import patch_tables
    from app.schemas import TablesPatch

    job = jobs.get_job(db, job_id)
    if job.ingest_type != "cdc":
        raise http_from_exc(ValueError("tables patch is CDC only"))
    return patch_tables(job.source_ref, job.schema_name or "", TablesPatch(**body), db)


@router.post("/jobs/{job_id}/snapshot")
def snapshot_job(job_id: str, body: dict[str, Any], db: Session = Depends(get_db)):
    from app.routers.instances import trigger_snapshot
    from app.schemas import SnapshotRequest

    job = jobs.get_job(db, job_id)
    return trigger_snapshot(job.source_ref, job.schema_name or "", SnapshotRequest(**body), db)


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


@router.post("/jobs/{job_id}/extract")
def extract_job(job_id: str, body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        return jobs.extract_now(db, job_id, str(body.get("partition_key") or ""))
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.put("/jobs/{job_id}/schedule")
def put_schedule(job_id: str, body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        return jobs.update_schedule(db, job_id, body)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.put("/jobs/{job_id}/ods-target")
def put_ods_target(job_id: str, body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        return jobs.update_ods_target(db, job_id, body)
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


@router.post("/s3-sources/{name}/parse-path")
def parse_path(name: str, body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        s3_sources.get_source(db, name)
        return s3_path.parse_s3_path(str(body.get("path") or ""))
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/s3-sources/{name}/parquet-schema")
def parquet_schema(name: str, body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        source = s3_sources.get_source(db, name)
        path = str(body.get("path") or "").strip().strip("/")
        engine = require_engine(db)
        keys = list_keys(source, path + "/", max_keys=50)
        parquet = next((k["Key"] for k in keys if str(k.get("Key", "")).endswith(".parquet")), None)
        if not parquet:
            raise ValueError("no parquet file found under path")
        desc = execute_sql(
            f"DESCRIBE QUERY SELECT * FROM parquet.`s3://{source.bucket}/{parquet}`",
            engine=engine,
        )
        rows: list[dict[str, Any]] = []
        columns = []
        for row in desc:
            columns.append(
                {
                    "name": row.get("col_name") or row.get("column_name") or row.get("name"),
                    "type": row.get("data_type") or row.get("type"),
                    "nullable": True,
                    "comment": row.get("comment") or "",
                }
            )
        if not columns:
            raise ValueError("parquet schema is empty")
        return {"path": path, "file": parquet, "columns": columns, "sample_rows": rows}
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/jdbc-instances")
def list_jdbc_instances(db: Session = Depends(get_db)):
    return {"items": jdbc_sources.list_instances(db)}


@router.post("/jdbc-instances", status_code=201)
def create_jdbc_instance(body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        return jdbc_sources.create_instance(db, body)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/jdbc-instances/{name}")
def get_jdbc_instance(name: str, db: Session = Depends(get_db)):
    try:
        return jdbc_sources.instance_out(jdbc_sources.get_instance(db, name))
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.put("/jdbc-instances/{name}")
def put_jdbc_instance(name: str, body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        return jdbc_sources.update_instance(db, name, body)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.delete("/jdbc-instances/{name}")
def delete_jdbc_instance(name: str, db: Session = Depends(get_db)):
    try:
        jdbc_sources.delete_instance(db, name)
        return {"deleted": name}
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


@router.get("/jdbc-sources/{name}")
def get_jdbc_source(name: str, db: Session = Depends(get_db)):
    try:
        src = jdbc_sources.get_source(db, name)
        inst = jdbc_sources.get_instance(db, src.instance_name)
        return jdbc_sources.source_out(src, inst)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.put("/jdbc-sources/{name}")
def put_jdbc_source(name: str, body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        return jdbc_sources.update_source_row(db, name, body)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.delete("/jdbc-sources/{name}")
def delete_jdbc_source(name: str, db: Session = Depends(get_db)):
    try:
        jdbc_sources.delete_source_row(db, name)
        return {"deleted": name}
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/jdbc-sources/{name}/probe")
def probe_jdbc(name: str, db: Session = Depends(get_db)):
    try:
        return jdbc_sources.probe_source(db, name)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/jdbc-sources/{name}/tables")
def jdbc_tables(name: str, schema: str = Query(...), db: Session = Depends(get_db)):
    try:
        items = jdbc_sources.list_tables(db, name, schema)
        return {"schema": schema, "count": len(items), "items": items}
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/jdbc-sources/{name}/validate")
def jdbc_validate(name: str, body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        return jdbc_sources.validate_sql(db, name, body)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/jdbc-sources/{name}/describe")
def jdbc_describe(name: str, body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        return jdbc_sources.describe_source(db, name, body)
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


@router.get("/classify/tasks")
def classify_list(
    job_id: str | None = Query(None),
    ingest_type: str | None = Query(None),
    status: str | None = Query(None),
    db: Session = Depends(get_db),
):
    items = classify.list_tasks(db, job_id=job_id, ingest_type=ingest_type, status=status)
    return {"count": len(items), "items": items}


@router.get("/classify/tasks/{task_id}")
def classify_get(task_id: str, db: Session = Depends(get_db)):
    try:
        return classify.get_task(db, task_id)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.put("/classify/tasks/{task_id}")
def classify_put(task_id: str, body: dict[str, Any], db: Session = Depends(get_db)):
    try:
        return classify.save_task(db, task_id, body)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/classify/tasks/{task_id}/submit")
def classify_submit(
    task_id: str,
    db: Session = Depends(get_db),
    user: CurrentUser = Depends(require_user),
):
    try:
        return classify.submit_task(db, task_id, user.username, user.display_name)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/classify/tasks/{task_id}/auto")
def classify_auto(task_id: str):
    raise http_from_exc(ValueError("auto classify is not enabled in this release"))


@router.get("/dags")
def list_dags(job_id: str | None = Query(None), db: Session = Depends(get_db)):
    return {"items": dag_registry.list_dags(db, job_id)}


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
                conf = run.get("conf") or {}
                items.append(
                    {
                        "dag_id": dag["dag_id"],
                        "run_id": run.get("dag_run_id") or run.get("run_id"),
                        "job_id": dag["job_id"],
                        "run_kind": dag["run_kind"],
                        "task_name": dag["dag_id"],
                        "subtitle": dag.get("subtitle"),
                        "partition_key": conf.get("partition_key") or conf.get("hour"),
                        "hour": conf.get("hour"),
                        "schema_hour": conf.get("schema_hour"),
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
        conf = run.get("conf") or {}
        return {
            "dag_id": dag_id,
            "run_id": run_id,
            "state": run.get("state"),
            "partition_key": conf.get("partition_key") or conf.get("hour"),
            "hour": conf.get("hour"),
            "schema_hour": conf.get("schema_hour"),
            "ops_url": airflow_client.ops_url(dag_id, run_id),
            "tasks": tasks,
            "started_at": run.get("start_date"),
            "ended_at": run.get("end_date"),
        }
    except Exception as exc:
        raise http_from_exc(exc) from exc
