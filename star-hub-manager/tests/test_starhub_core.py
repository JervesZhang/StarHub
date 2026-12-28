from types import SimpleNamespace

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
