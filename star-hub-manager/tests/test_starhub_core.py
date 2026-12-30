from types import SimpleNamespace
from unittest.mock import patch

from app.main import _health_payload
from app.services.ods_names import (
    api_dags,
    api_ods,
    cdc_binlog_ods,
    cdc_dags,
    cdc_warehouse_ods,
    jdbc_dags,
    jdbc_ods,
)
from app.routers.schema import _compare_job_columns
from app.services.s3_path import infer_frequency, parse_s3_path
from app.tz import partition_tz_name


def test_parse_crawler_daily_path():
    parsed = parse_s3_path(
        "cn/data_integration/crawler/collect_method/source_name/module/table/incr/20261222/"
    )
    assert parsed["source_type"] == "crawler"
    assert parsed["load_mode"] == "incr"
    assert parsed["suggested_frequency"] == "daily"
    assert parsed["table"] == "table"
    assert parsed["path"].endswith("/incr/")


def test_parse_cdc_and_inc_alias():
    parsed = parse_s3_path("starhub/data_integration/cdc/mysql_sg_a/orders/cdc.mysql_sg_a.orders.order_item/hr=2026121409/")
    assert parsed["ingest_type"] == "cdc"
    assert parsed["instance"] == "mysql_sg_a"
    assert parsed["schema"] == "orders"
    jdbc = parse_s3_path("starhub/data_integration/jdbc/sr_a/dw/fact/inc/20261222/")
    assert jdbc["load_mode"] == "incr"
    assert jdbc["suggested_frequency"] == "daily"


def test_infer_frequency_samples():
    assert infer_frequency("hr=2026121409") == "hourly"
    assert infer_frequency("2026121409") == "hourly"
    assert infer_frequency("20261222") == "daily"
    assert infer_frequency("202612") == "monthly"


def test_ods_name_generation():
    assert cdc_binlog_ods("orders", "order_item", "mysql_sg_a") == "ods_orders__order_item_mysql_sg_a_hi"
    assert (
        cdc_warehouse_ods("orders", "order_item", "mysql_sg_a", "di")
        == "ods_cdc_orders__order_item_mysql_sg_a_di"
    )
    assert jdbc_ods("dw", "fact", "sr_a", "incr", "hourly") == "ods_jdbc_dw__fact_sr_a_hi"
    assert jdbc_ods("dw", "fact", "sr_a", "full", "daily") == "ods_jdbc_dw__fact_sr_a_df"
    assert api_ods("crawler", "shop", "sku", "goods", "incr", "weekly") == "ods_crawler_shop__sku_goods_wi"


def test_cdc_dag_ids_always_lake():
    rows = cdc_dags("mysql_sg_a", "orders", ["order_item"], [("order_item", "di")])
    ids = [r["dag_id"] for r in rows]
    assert ids == [
        "mysql_sg_a.schema",
        "ods_orders__order_item_mysql_sg_a_hi",
        "ods_cdc_orders__order_item_mysql_sg_a_di",
    ]
    assert [r["run_kind"] for r in rows] == ["schema_load", "binlog_load", "ods_load"]
    jdbc = jdbc_dags("ods_jdbc_dw__fact_sr_a_hi")
    assert [r["dag_id"] for r in jdbc] == ["ods_jdbc_dw__fact_sr_a_hi"]
    assert jdbc[0]["run_kind"] == "ods_load"
    api = api_dags("ods_api_shop__sku_goods_di")
    assert [r["dag_id"] for r in api] == ["ods_api_shop__sku_goods_di"]
    assert [r["run_kind"] for r in api] == ["ods_load"]


def test_jobs_list_mapping_object_label():
    from app.services.jobs import _object_label

    cdc = SimpleNamespace(
        ingest_type="cdc",
        source_ref="mysql_sg_a",
        schema_name="orders",
        extract_json=None,
        producer_json=None,
        landing_json={},
        table_name=None,
        job_name="mysql_sg_a.orders",
    )
    assert _object_label(cdc) == "mysql_sg_a.orders"
    jdbc = SimpleNamespace(
        ingest_type="jdbc",
        source_ref="jdbc_a",
        schema_name="dw",
        extract_json={"schema": "dw", "source_table": "fact"},
        producer_json=None,
        landing_json={},
        table_name="fact",
        job_name="ods_jdbc_dw__fact_sr_a_hi",
    )
    assert _object_label(jdbc) == "jdbc_a.dw.fact"


def test_health_payload_required_fields(monkeypatch):
    monkeypatch.setattr("app.main.get_settings", lambda: SimpleNamespace(
        starhub_region="singapore",
        starhub_env="dev",
        airflow_base_url="",
        databricks_host="",
        databricks_token="",
        databricks_http_path="",
        databricks_catalog="starhub",
    ))
    monkeypatch.setattr("app.services.airflow_client.configured", lambda: False)
    monkeypatch.setattr("app.services.databricks_client.warehouse_configured", lambda engine=None: False)
    monkeypatch.setattr("app.db.session_factory", lambda: (_ for _ in ()).throw(RuntimeError("no db")))
    payload = _health_payload()
    assert payload["status"] in ("ok", "degraded")
    assert payload["timezone"] == partition_tz_name()
    assert payload["region"] == "singapore"
    assert payload["env"] == "dev"
    assert "airflow" not in payload
    assert "databricks" not in payload


def test_compare_job_columns_unmodeled_warehouse_dash():
    items = _compare_job_columns(
        [{"name": "id", "type": "bigint", "nullable": False, "comment": "pk"}],
        [],
        False,
    )
    assert items == [
        {
            "name": "id",
            "registered_type": "bigint",
            "warehouse_type": "—",
            "nullable": False,
            "comment": "pk",
        }
    ]


def test_publish_job_requires_approval_and_pending_lifecycle():
    from datetime import datetime

    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    from app.models import HubJob
    from app.services.approvals import approval_execution
    from app.services.jobs import publish_job

    engine = create_engine("sqlite:///:memory:")
    HubJob.__table__.create(engine)
    db = Session(engine)
    now = datetime(2026, 12, 26, 1, 0, 0)
    db.add(
        HubJob(
            job_id="mysql_a.sales",
            job_name="mysql_a.sales",
            ingest_type="cdc",
            lifecycle="pending_approval",
            enabled=0,
            source_ref="mysql_a",
            s3_source="landing",
            schema_name="sales",
            created_at=now,
            updated_at=now,
        )
    )
    db.commit()
    try:
        publish_job(db, "mysql_a.sales")
        raise AssertionError("direct publish should fail")
    except ValueError as exc:
        assert "审批" in str(exc)
    row = db.query(HubJob).one()
    row.lifecycle = "rejected"
    db.commit()
    try:
        with approval_execution("reviewer"):
            publish_job(db, "mysql_a.sales")
        raise AssertionError("rejected publish should fail")
    except ValueError as exc:
        assert "重新提交" in str(exc)
    db.close()
    engine.dispose()


def test_cdc_publish_keeps_init_selection_and_registers_all_tables():
    from unittest.mock import MagicMock, patch

    from app.services import jobs
    from app.services.approvals import approval_execution

    db = MagicMock()
    body = {
        "ingest_type": "cdc",
        "instance": "mysql_a",
        "schema_name": "sales",
        "tables": ["orders", "logs"],
        "skip_init_tables": ["logs"],
    }
    with (
        patch.object(jobs, "resolve_unique_source", return_value=SimpleNamespace(name="landing", bucket="bucket")),
        patch.object(jobs, "_persist_job") as persist,
    ):
        jobs.create_job(db, body)
    job = SimpleNamespace(
        job_id="mysql_a.sales", lifecycle="pending_approval", ingest_type="cdc",
        source_ref="mysql_a", schema_name="sales", s3_source="landing", schedule_json={},
        payload_json=persist.call_args.kwargs["payload"],
    )
    with (
        approval_execution("reviewer"),
        patch.object(jobs, "get_job", return_value=job),
        patch.object(jobs, "job_out"),
        patch.object(jobs.catalog, "create_schema") as create,
        patch.object(jobs.dag_registry, "replace_job_dags") as register,
    ):
        jobs.publish_job(db, job.job_id)
    selection = create.call_args.args[2]
    assert selection.tables == ["orders", "logs"]
    assert selection.skip_init_tables == ["logs"]
    assert [row["dag_id"] for row in register.call_args.args[2]] == [
        "mysql_a.schema", "ods_sales__orders_mysql_a_hi", "ods_sales__logs_mysql_a_hi",
    ]


def test_cdc_snapshot_requires_explicit_tables_on_both_routes():
    from unittest.mock import MagicMock, patch

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.routers import instances, starhub

    app = FastAPI()
    app.include_router(starhub.router)
    app.include_router(instances.router)
    db = MagicMock()
    app.dependency_overrides[starhub.require_user] = lambda: SimpleNamespace(username="tester")
    app.dependency_overrides[starhub.get_db] = lambda: db
    job = SimpleNamespace(ingest_type="cdc", enabled=True, lifecycle="enabled", source_ref="mysql_a", schema_name="sales")
    with (
        TestClient(app) as client,
        patch.object(starhub.jobs, "get_job", return_value=job),
        patch.object(instances.catalog, "trigger_snapshot", return_value={"queued": True}) as trigger,
    ):
        for path in (
            "/api/v1/jobs/mysql_a.sales/snapshot",
            "/api/v1/instances/mysql_a/schemas/sales/snapshot",
        ):
            for body in ({}, {"tables": []}, {"tables": [""]}):
                assert client.post(path, json=body).status_code == 422
            trigger.assert_not_called()
            for tables in (["orders"], ["orders", "items"]):
                assert client.post(path, json={"tables": tables}).status_code == 200
                trigger.assert_called_once_with(db, "mysql_a", "sales", tables)
                trigger.reset_mock()


def test_scheduled_schema_run_uses_same_partition_in_list_detail_and_console(monkeypatch):
    from unittest.mock import Mock
    from zoneinfo import ZoneInfo
    from app.routers import starhub
    from app.services.console import _run_for_partition

    monkeypatch.setattr("app.tz.partition_tz", lambda: ZoneInfo("Asia/Singapore"))
    dag = {"job_id": "mysql_a.orders", "dag_id": "mysql_a.schema", "run_kind": "schema_load"}
    run = {
        "dag_run_id": "scheduled_1", "state": "success", "conf": {},
        "data_interval_start": "2026-12-29T16:05:00Z",
        "logical_date": "2026-12-29T17:05:00Z",
    }
    client = starhub.airflow_client
    monkeypatch.setattr(client, "require_configured", lambda: None)
    monkeypatch.setattr(client, "list_dag_runs", lambda dag_id: [run])
    monkeypatch.setattr(client, "get_dag_run", lambda dag_id, run_id: run)
    monkeypatch.setattr(client, "list_task_instances", lambda dag_id, run_id: [])
    monkeypatch.setattr(client, "ops_url", lambda *args: None)
    monkeypatch.setattr(starhub.dag_registry, "list_dags", lambda db, job_id: [dag])
    db = Mock()
    db.scalar.return_value = "schema_load"
    row = starhub.list_runs(dag["job_id"], None, "schema_load", None, db)["items"][0]
    detail = starhub.get_run(dag["dag_id"], run["dag_run_id"], db)
    for item in (row, detail):
        assert item["schema_hour"] == item["partition_key"] == "2026123000"
    assert _run_for_partition([run], "2026123000", None, "schema_load") is run


def test_schema_backfill_and_missing_run_intervals():
    from app.routers.starhub import _run_partition
    from app.services.console import _run_for_partition

    run = {"conf": {"schema_hour": "2026122901", "hour": "2026122902"}}
    assert _run_partition(run, "schema_load")["partition_key"] == "2026122901"
    assert _run_partition(run, "binlog_load")["partition_key"] == "2026122902"
    assert _run_for_partition([run], "2026122902", None, "schema_load") is None
    assert _run_partition({"data_interval_start": "invalid"}, "schema_load")["schema_hour"] is None


def test_cdc_readiness_and_loads_exclude_retired_operations():
    from app.db import Base
    from app.main import app

    paths = app.openapi()["paths"]
    assert "post" in paths["/api/v1/status/readiness/evaluate"]
    assert "get" in paths["/api/v1/status/load-records"]
    assert "cdc_dataphin_task" not in Base.metadata.tables
    for path, operations in paths.items():
        assert not path.startswith("/api/v1/dataphin/")
        if path.startswith("/api/v1/status/readiness/"):
            assert not path.endswith("/finalize")
        if path.startswith("/api/v1/status/load-records"):
            assert "delete" not in operations


def test_jdbc_manual_extraction_route_is_removed():
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.routers.starhub import router

    app = FastAPI()
    app.include_router(router)
    with TestClient(app) as client:
        response = client.post(
            "/api/v1/jobs/ods_jdbc_dw__fact_sr_a_hi/extract",
            json={"partition_key": "2026122601"},
        )
    assert response.status_code == 404



def test_release_task_enqueue_deduplicates_active_task():
    from datetime import datetime

    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    from app.models import HubJob, HubReleaseTask
    from app.services.dag_release_tasks import enqueue_task

    engine = create_engine("sqlite:///:memory:")
    HubReleaseTask.__table__.create(engine)
    HubJob.__table__.create(engine)
    db = Session(engine)
    now = datetime(2026, 12, 29, 1, 0, 0)
    db.add(
        HubReleaseTask(
            task_type="publish_job",
            resource_type="job",
            job_id="mysql_a.sales",
            trace_id="",
            request_id="",
            operator="reviewer",
            dedupe_key="publish_job:job:mysql_a.sales",
            status="pending",
            attempt_count=0,
            max_attempts=10,
            priority=100,
            next_run_at=now,
            created_at=now,
            updated_at=now,
        )
    )
    db.commit()
    row, created = enqueue_task(
        db,
        task_type="publish_job",
        job_id="mysql_a.sales",
        payload={"job_id": "mysql_a.sales"},
        operator="reviewer",
    )
    assert created is False
    assert row.id == 1
    assert db.query(HubReleaseTask).count() == 1
    db.close()
    engine.dispose()



def test_publish_job_returns_async_acceptance_and_updates_release_state():
    from datetime import datetime
    from unittest.mock import patch

    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    from app.models import HubDag, HubDagPublishLog, HubJob, HubJobDag, HubReleaseTask
    from app.services.approvals import approval_execution
    from app.services.jobs import publish_job

    engine = create_engine("sqlite:///:memory:")
    for table in (HubJob.__table__, HubDag.__table__, HubJobDag.__table__, HubReleaseTask.__table__, HubDagPublishLog.__table__):
        table.create(engine)
    db = Session(engine)
    now = datetime(2026, 12, 29, 1, 0, 0)
    db.add(
        HubJob(
            job_id="mysql_a.sales",
            job_name="mysql_a.sales",
            ingest_type="cdc",
            lifecycle="pending_approval",
            enabled=0,
            source_ref="mysql_a",
            s3_source="landing",
            schema_name="sales",
            schedule_json={"frequency": "hourly", "run_at": "05", "retries_by_kind": {"schema_load": {"retries": 3, "retry_delay_sec": 60}, "binlog_load": {"retries": 3, "retry_delay_sec": 60}, "ods_load": {"retries": 3, "retry_delay_sec": 60}}},
            payload_json={"tables": ["orders"], "skip_init_tables": []},
            created_at=now,
            updated_at=now,
        )
    )
    db.commit()
    def fake_replace_job_dags(db_session, job_id, specs, schedule, *, ingest_type=None):
        rows = []
        for spec in specs:
            row = HubDag(
                dag_id=spec["dag_id"],
                job_id=job_id,
                ingest_type=ingest_type or "cdc",
                run_kind=spec["run_kind"],
                template_name="cdc_schema_load" if spec["run_kind"] == "schema_load" else ("cdc_binlog_load" if spec["run_kind"] == "binlog_load" else "cdc_ods_load"),
                template_version="v1",
                schedule_json=schedule,
                desired_schedule_json=schedule,
                publish_status="pending",
                created_at=now,
                updated_at=now,
            )
            db_session.add(row)
            db_session.add(
                HubJobDag(
                    job_id=job_id,
                    dag_id=spec["dag_id"],
                    relation_type="primary",
                    required_for_enable=1,
                    created_at=now,
                    updated_at=now,
                )
            )
            rows.append(row)
        db_session.flush()
        return rows

    with (
        approval_execution("reviewer"),
        patch("app.services.jobs.catalog.create_schema"),
        patch("app.services.jobs.dag_registry.replace_job_dags", side_effect=fake_replace_job_dags),
    ):
        result = publish_job(db, "mysql_a.sales")
    assert result["accepted"] is True
    assert result["action"] == "publish_job"
    row = db.query(HubJob).one()
    assert row.release_status == "pending_publish"
    assert row.enabled == 1
    assert row.last_release_task_id is not None
    task = db.query(HubReleaseTask).one()
    assert task.task_type == "publish_job"
    assert db.query(HubDag).count() == 2
    assert db.query(HubJobDag).count() == 2
    db.close()
    engine.dispose()



def test_dag_release_worker_does_not_report_success_without_airflow(monkeypatch):
    from datetime import datetime

    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    from app.models import HubDag, HubDagPublishLog, HubJob, HubJobDag, HubReleaseTask
    from app.services import dag_release

    engine = create_engine("sqlite:///:memory:")
    for table in (HubJob.__table__, HubDag.__table__, HubJobDag.__table__, HubReleaseTask.__table__, HubDagPublishLog.__table__):
        table.create(engine)
    db = Session(engine)
    now = datetime(2026, 12, 29, 1, 0, 0)
    db.add(
        HubJob(
            job_id="mysql_a.sales",
            job_name="mysql_a.sales",
            ingest_type="cdc",
            lifecycle="enabled",
            enabled=1,
            release_status="pending_publish",
            source_ref="mysql_a",
            s3_source="landing",
            schema_name="sales",
            schedule_json={"frequency": "hourly", "run_at": "05", "retries_by_kind": {"schema_load": {"retries": 3, "retry_delay_sec": 60}, "binlog_load": {"retries": 3, "retry_delay_sec": 60}, "ods_load": {"retries": 3, "retry_delay_sec": 60}}},
            payload_json={"tables": ["orders"], "skip_init_tables": []},
            created_at=now,
            updated_at=now,
        )
    )
    db.add(
        HubDag(
            dag_id="mysql_a.schema",
            job_id="mysql_a.sales",
            ingest_type="cdc",
            run_kind="schema_load",
            template_name="cdc_schema_load",
            template_version="v1",
            schedule_json={"frequency": "hourly", "run_at": "05", "retries_by_kind": {"schema_load": {"retries": 3, "retry_delay_sec": 60}}},
            desired_schedule_json={"frequency": "hourly", "run_at": "05", "retries_by_kind": {"schema_load": {"retries": 3, "retry_delay_sec": 60}}},
            publish_status="pending",
            created_at=now,
            updated_at=now,
        )
    )
    db.add(
        HubReleaseTask(
            task_type="publish_job",
            resource_type="job",
            job_id="mysql_a.sales",
            trace_id="",
            request_id="",
            operator="reviewer",
            dedupe_key="publish_job:job:mysql_a.sales",
            status="running",
            attempt_count=1,
            max_attempts=10,
            priority=100,
            next_run_at=now,
            started_at=now,
            created_at=now,
            updated_at=now,
        )
    )
    db.commit()
    job = db.query(HubJob).one()
    job.last_release_task_id = 1
    db.add(HubJobDag(job_id=job.job_id, dag_id="mysql_a.schema", required_for_enable=1, created_at=now, updated_at=now))
    db.commit()
    monkeypatch.setattr("app.services.dag_release.airflow_client.configured", lambda: False)
    monkeypatch.setattr(
        "app.services.dag_release.upload_config",
        lambda **kwargs: {
            "bucket": "bucket",
            "version_key": "starhub/dags/configs/dev/versions/mysql_a.schema/00000001.json",
            "current_key": "starhub/dags/configs/dev/current/mysql_a.schema.json",
            "version_etag": "etag-v",
            "current_etag": "etag-c",
            "sha256": "abc",
            "size": 123,
        },
    )
    import pytest
    from app.exceptions import DependencyNotConfigured
    with pytest.raises(DependencyNotConfigured):
        dag_release.process_task(db, 1)
    db.commit()
    assert db.query(HubReleaseTask).one().status == "failed"
    assert db.query(HubJob).one().actual_enabled == 0
    assert db.query(HubDag).one().config_version == 0
    assert db.query(HubDagPublishLog).count() == 0
    db.close()
    engine.dispose()



def test_release_task_routes_and_job_filters():
    from app.routers import starhub

    db = object()
    captured: dict[str, object] = {}

    def fake_list_jobs(*args, **kwargs):
        captured.update(kwargs)
        return []

    with (
        patch.object(starhub.jobs, "list_jobs", side_effect=fake_list_jobs),
        patch.object(starhub.dag_release_tasks, "list_tasks", return_value={"count": 1, "items": [{"id": 7}]}) as list_tasks,
        patch.object(starhub.dag_release_tasks, "get_task", return_value=SimpleNamespace(id=7, task_type="publish_job", status="pending")),
        patch.object(starhub.dag_release_tasks, "task_out", return_value={"id": 7, "status": "pending"}),
    ):
        response = starhub.list_jobs(
            release_status="pending_publish",
            airflow_ready=True,
            actual_enabled=False,
            has_release_error=False,
            db=db,
        )
        assert response == {"count": 0, "items": []}
        assert captured["release_status"] == "pending_publish"
        assert captured["airflow_ready"] is True
        assert captured["actual_enabled"] is False
        assert captured["has_release_error"] is False

        tasks = starhub.list_release_tasks(job_id="mysql_a.sales", db=db)
        assert tasks["count"] == 1
        list_tasks.assert_called_once()

        detail = starhub.get_release_task(7, db=db)
        assert detail["id"] == 7



def test_dag_release_worker_waits_for_airflow_parse_before_activate(monkeypatch):
    from datetime import datetime

    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    from app.models import HubDag, HubDagPublishLog, HubJob, HubJobDag, HubReleaseTask
    from app.services import dag_release

    engine = create_engine("sqlite:///:memory:")
    for table in (
        HubJob.__table__,
        HubDag.__table__,
        HubJobDag.__table__,
        HubReleaseTask.__table__,
        HubDagPublishLog.__table__,
    ):
        table.create(engine)
    db = Session(engine)
    now = datetime(2026, 12, 29, 1, 0, 0)
    db.add(
        HubJob(
            job_id="mysql_a.sales",
            job_name="mysql_a.sales",
            ingest_type="cdc",
            lifecycle="enabled",
            enabled=1,
            release_status="pending_publish",
            source_ref="mysql_a",
            s3_source="landing",
            schema_name="sales",
            schedule_json={"frequency": "hourly", "run_at": "05", "retries_by_kind": {"schema_load": {"retries": 3, "retry_delay_sec": 60}, "binlog_load": {"retries": 3, "retry_delay_sec": 60}, "ods_load": {"retries": 3, "retry_delay_sec": 60}}},
            payload_json={"tables": ["orders"], "skip_init_tables": []},
            created_at=now,
            updated_at=now,
        )
    )
    db.add(
        HubDag(
            dag_id="mysql_a.schema",
            job_id="mysql_a.sales",
            ingest_type="cdc",
            run_kind="schema_load",
            template_name="cdc_schema_load",
            template_version="v1",
            schedule_json={"frequency": "hourly", "run_at": "05", "retries_by_kind": {"schema_load": {"retries": 3, "retry_delay_sec": 60}}},
            desired_schedule_json={"frequency": "hourly", "run_at": "05", "retries_by_kind": {"schema_load": {"retries": 3, "retry_delay_sec": 60}}},
            publish_status="pending",
            created_at=now,
            updated_at=now,
        )
    )
    db.add(
        HubReleaseTask(
            task_type="publish_job",
            resource_type="job",
            job_id="mysql_a.sales",
            trace_id="",
            request_id="",
            operator="reviewer",
            dedupe_key="publish_job:job:mysql_a.sales",
            status="running",
            attempt_count=1,
            max_attempts=10,
            priority=100,
            next_run_at=now,
            started_at=now,
            created_at=now,
            updated_at=now,
        )
    )
    db.commit()
    job = db.query(HubJob).one()
    job.last_release_task_id = 1
    db.add(HubJobDag(job_id=job.job_id, dag_id="mysql_a.schema", required_for_enable=1, created_at=now, updated_at=now))
    db.commit()

    monkeypatch.setattr("app.services.dag_release.airflow_client.configured", lambda: True)
    monkeypatch.setattr(
        "app.services.dag_release.upload_config",
        lambda **kwargs: {
            "bucket": "bucket",
            "version_key": "starhub/dags/configs/dev/versions/mysql_a.schema/00000001.json",
            "current_key": "starhub/dags/configs/dev/current/mysql_a.schema.json",
            "version_etag": "etag-v",
            "current_etag": "etag-c",
            "sha256": "abc",
            "size": 123,
        },
    )
    seen = {"n": 0}

    def fake_get_dag(dag_id: str, *, missing_ok: bool = False):
        seen["n"] += 1
        if seen["n"] == 1:
            return None
        return {"dag_id": dag_id, "is_paused": True, "timetable_summary": "5 * * * *", "is_active": True, "tags": [{"name": "starhub_publish_version:1"}]}

    paused_calls: list[tuple[str, bool]] = []

    def fake_set_paused(dag_id: str, paused: bool):
        paused_calls.append((dag_id, paused))
        return {"dag_id": dag_id, "is_paused": paused}

    monkeypatch.setattr("app.services.dag_release.airflow_client.get_dag", fake_get_dag)
    monkeypatch.setattr("app.services.dag_release.airflow_client.set_paused", fake_set_paused)
    monkeypatch.setattr("app.services.dag_release.time.sleep", lambda _: None)
    monkeypatch.setattr("app.services.dag_release.get_settings", lambda: SimpleNamespace(airflow_dag_parse_timeout_sec=5, airflow_dag_sync_interval_sec=1))

    payload = dag_release.process_task(db, 1)
    assert payload["status"] == "succeeded"
    assert paused_calls == [("mysql_a.schema", False)]
    row = db.query(HubJob).one()
    assert row.release_status == "active"
    assert row.airflow_ready == 1
    dag = db.query(HubDag).one()
    assert dag.publish_status == "active"
    assert dag.airflow_seen == 1
    assert dag.actual_paused == 0
    assert dag.actual_schedule_json["cron"] == "5 * * * *"
    db.close()
    engine.dispose()



def test_dag_release_worker_marks_parse_failed_on_timeout(monkeypatch):
    from datetime import datetime

    import pytest
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    from app.models import HubDag, HubDagPublishLog, HubJob, HubJobDag, HubReleaseTask
    from app.services import dag_release

    engine = create_engine("sqlite:///:memory:")
    for table in (
        HubJob.__table__,
        HubDag.__table__,
        HubJobDag.__table__,
        HubReleaseTask.__table__,
        HubDagPublishLog.__table__,
    ):
        table.create(engine)
    db = Session(engine)
    now = datetime(2026, 12, 29, 1, 0, 0)
    db.add(
        HubJob(
            job_id="mysql_a.sales",
            job_name="mysql_a.sales",
            ingest_type="cdc",
            lifecycle="enabled",
            enabled=1,
            release_status="pending_publish",
            source_ref="mysql_a",
            s3_source="landing",
            schema_name="sales",
            schedule_json={"frequency": "hourly", "run_at": "05", "retries_by_kind": {"schema_load": {"retries": 3, "retry_delay_sec": 60}, "binlog_load": {"retries": 3, "retry_delay_sec": 60}, "ods_load": {"retries": 3, "retry_delay_sec": 60}}},
            payload_json={"tables": ["orders"], "skip_init_tables": []},
            created_at=now,
            updated_at=now,
        )
    )
    db.add(
        HubDag(
            dag_id="mysql_a.schema",
            job_id="mysql_a.sales",
            ingest_type="cdc",
            run_kind="schema_load",
            template_name="cdc_schema_load",
            template_version="v1",
            schedule_json={"frequency": "hourly", "run_at": "05", "retries_by_kind": {"schema_load": {"retries": 3, "retry_delay_sec": 60}}},
            desired_schedule_json={"frequency": "hourly", "run_at": "05", "retries_by_kind": {"schema_load": {"retries": 3, "retry_delay_sec": 60}}},
            publish_status="pending",
            created_at=now,
            updated_at=now,
        )
    )
    db.add(
        HubReleaseTask(
            task_type="publish_job",
            resource_type="job",
            job_id="mysql_a.sales",
            trace_id="",
            request_id="",
            operator="reviewer",
            dedupe_key="publish_job:job:mysql_a.sales",
            status="running",
            attempt_count=10,
            max_attempts=10,
            priority=100,
            next_run_at=now,
            started_at=now,
            created_at=now,
            updated_at=now,
        )
    )
    db.commit()
    job = db.query(HubJob).one()
    job.last_release_task_id = 1
    db.add(HubJobDag(job_id=job.job_id, dag_id="mysql_a.schema", required_for_enable=1, created_at=now, updated_at=now))
    db.commit()

    monkeypatch.setattr("app.services.dag_release.airflow_client.configured", lambda: True)
    monkeypatch.setattr(
        "app.services.dag_release.upload_config",
        lambda **kwargs: {
            "bucket": "bucket",
            "version_key": "starhub/dags/configs/dev/versions/mysql_a.schema/00000001.json",
            "current_key": "starhub/dags/configs/dev/current/mysql_a.schema.json",
            "version_etag": "etag-v",
            "current_etag": "etag-c",
            "sha256": "abc",
            "size": 123,
        },
    )
    monkeypatch.setattr("app.services.dag_release.airflow_client.get_dag", lambda dag_id, *, missing_ok=False: None)
    monkeypatch.setattr("app.services.dag_release.time.sleep", lambda _: None)

    timeline = iter([0.0, 10.0])
    monkeypatch.setattr("app.services.dag_release.time.monotonic", lambda: next(timeline))
    monkeypatch.setattr("app.services.dag_release.get_settings", lambda: SimpleNamespace(airflow_dag_parse_timeout_sec=5, airflow_dag_sync_interval_sec=1))

    with pytest.raises(dag_release.DagParseTimeout):
        dag_release.process_task(db, 1)
    row = db.query(HubJob).one()
    assert row.release_status == "parse_failed"
    dag = db.query(HubDag).one()
    assert dag.publish_status == "parse_failed"
    task = db.query(HubReleaseTask).one()
    assert task.status == "failed"
    db.close()
    engine.dispose()
