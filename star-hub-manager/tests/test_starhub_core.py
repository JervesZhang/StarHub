from types import SimpleNamespace

from app.main import _health_payload
from app.services.ods_names import (
    api_ods,
    cdc_binlog_ods,
    cdc_dags,
    cdc_warehouse_ods,
    jdbc_dags,
    jdbc_ods,
    s3_api_dags,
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


def test_cdc_dag_ids_create_lake_false():
    rows = cdc_dags("mysql_sg_a", "orders", ["order_item"], [("order_item", "di")], create_lake=False)
    ids = [r["dag_id"] for r in rows]
    assert "mysql_sg_a.schema.ready" in ids
    assert "ods_orders__order_item_mysql_sg_a_hi.binlog.ready" in ids
    assert "mysql_sg_a.schema" not in ids
    assert "ods_cdc_orders__order_item_mysql_sg_a_di" not in ids
    jdbc = jdbc_dags("ods_jdbc_dw__fact_sr_a_hi", create_lake=False)
    assert [r["dag_id"] for r in jdbc] == ["ods_jdbc_dw__fact_sr_a_hi.ready"]
    assert jdbc[0]["run_kind"] == "done_ready"
    s3 = s3_api_dags("ods_api_shop__sku_goods_di", create_lake=True)
    assert [r["dag_id"] for r in s3] == ["ods_api_shop__sku_goods_di"]
    assert [r["run_kind"] for r in s3] == ["ods_load"]


def test_cdc_dag_ids_create_lake_true():
    rows = cdc_dags("mysql_sg_a", "orders", ["order_item"], [("order_item", "di")], create_lake=True)
    ids = [r["dag_id"] for r in rows]
    assert ids == [
        "mysql_sg_a.schema",
        "ods_orders__order_item_mysql_sg_a_hi",
        "ods_cdc_orders__order_item_mysql_sg_a_di",
    ]
    assert [r["run_kind"] for r in rows] == ["schema_load", "binlog_load", "ods_load"]
    jdbc = jdbc_dags("ods_jdbc_dw__fact_sr_a_hi", create_lake=True)
    assert [r["dag_id"] for r in jdbc] == ["ods_jdbc_dw__fact_sr_a_hi"]
    s3 = s3_api_dags("ods_api_shop__sku_goods_di", create_lake=False)
    assert [r["dag_id"] for r in s3] == ["ods_api_shop__sku_goods_di.ready"]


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
