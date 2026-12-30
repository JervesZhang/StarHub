"""控制台汇总、二三方采集与只读加载记录。"""

from __future__ import annotations

from datetime import datetime
from types import SimpleNamespace
from unittest.mock import patch

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.models import (
    CdcApprovalRequest,
    CdcConnector,
    CdcConnectorStatus,
    CdcLoadRecord,
    HubDag,
    HubDoneObservation,
    HubJob,
    HubJobDag,
    HubJobSchemaHistory,
    HubJobSchemaLatest,
    HubLoadRecord,
    HubS3Source,
)
from app.services.collect import create_job, push_partition
from app.services.console import console_summary
from app.services.load_records import query_starhub_load_records
from app.tz import previous_partition_hour_key


def _engine():
    engine = create_engine("sqlite:///:memory:")
    for table in (
        HubJob.__table__,
        HubS3Source.__table__,
        HubJobSchemaLatest.__table__,
        HubJobSchemaHistory.__table__,
        HubDag.__table__,
        HubJobDag.__table__,
        HubDoneObservation.__table__,
        HubLoadRecord.__table__,
        CdcApprovalRequest.__table__,
        CdcConnector.__table__,
        CdcConnectorStatus.__table__,
        CdcLoadRecord.__table__,
    ):
        table.create(engine)
    return engine


def _now() -> datetime:
    return datetime(2026, 12, 26, 3, 0, 0)


def _job(**kwargs) -> HubJob:
    now = _now()
    payload = dict(
        job_id="mysql_a.sales",
        job_name="mysql_a.sales",
        ingest_type="cdc",
        lifecycle="enabled",
        enabled=1,
        source_ref="mysql_a",
        s3_source="landing",
        schema_name="sales",
        schedule_json={"frequency": "hourly"},
        created_at=now,
        updated_at=now,
    )
    payload.update(kwargs)
    return HubJob(**payload)


def test_console_summary_counts_previous_partition_and_connector_alerts():
    engine = _engine()
    db = Session(engine)
    previous = previous_partition_hour_key()
    db.add(_job())
    db.add(
        HubDoneObservation(
            job_id="mysql_a.sales",
            kind="data",
            ingest_type="cdc",
            instance_name="mysql_a",
            schema_name="sales",
            table_name="order_item",
            partition_key=previous,
            status="missing",
            observed_at=_now(),
        )
    )
    db.add(
        HubDag(
            dag_id="ods_sales__order_item_mysql_a_hi",
            job_id="mysql_a.sales",
            run_kind="binlog_load",
            paused=0,
            created_at=_now(),
            updated_at=_now(),
        )
    )
    db.add(
        CdcConnector(
            name="cdc.mysql_a.sales.source",
            role="source",
            instance_name="mysql_a",
            schema_name="sales",
            desired_state="RUNNING",
            config_json={},
            created_at=_now(),
            updated_at=_now(),
        )
    )
    db.add(
        CdcConnectorStatus(
            connector_name="cdc.mysql_a.sales.source",
            connector_state="FAILED",
            healthy=0,
            tasks_json=[],
            checked_at=_now(),
        )
    )
    db.add(
        CdcConnector(
            name="cdc.mysql_a.sales.init",
            role="source_init",
            instance_name="mysql_a",
            schema_name="sales",
            desired_state="STOPPED",
            config_json={},
            created_at=_now(),
            updated_at=_now(),
        )
    )
    db.add(
        CdcConnectorStatus(
            connector_name="cdc.mysql_a.sales.init",
            connector_state="STOPPED",
            healthy=1,
            tasks_json=[],
            checked_at=_now(),
        )
    )
    db.commit()

    runs = [
        {"state": "failed", "conf": {"partition_key": previous}},
        {"state": "success", "conf": {"partition_key": "2099010101"}},
    ]
    with (
        patch("app.services.console.configured", return_value=True),
        patch("app.services.console.list_dag_runs", return_value=runs),
        patch("app.services.console._in_done_alert_grace", return_value=False),
    ):
        summary = console_summary(db)

    assert summary["job_total"] == 1
    assert summary["landing"]["missing"] == 1
    assert summary["ods_load"]["failed"] == 1
    assert summary["dag_summary"]["failed"] == 1
    reasons = {row["reason"] for row in summary["failures"]}
    assert "上一分区 done 缺失" in reasons
    assert "最近 DagRun 失败" in reasons
    assert "Connector 失败" in reasons
    assert all(row.get("connector") != "cdc.mysql_a.sales.init" for row in summary["failures"])
    db.close()
    engine.dispose()


def test_console_summary_hides_done_alert_during_grace():
    engine = _engine()
    db = Session(engine)
    previous = previous_partition_hour_key()
    db.add(_job())
    db.add(
        HubDoneObservation(
            job_id="mysql_a.sales",
            kind="data",
            ingest_type="cdc",
            table_name="order_item",
            partition_key=previous,
            status="missing",
            observed_at=_now(),
        )
    )
    db.commit()
    with (
        patch("app.services.console.configured", return_value=False),
        patch("app.services.console._in_done_alert_grace", return_value=True),
    ):
        summary = console_summary(db)
    assert summary["landing"]["missing"] == 1
    assert summary["failures"] == []
    db.close()
    engine.dispose()


def test_create_collect_job_and_reject_console_api_type():
    engine = _engine()
    db = Session(engine)
    db.add(
        HubS3Source(
            name="landing",
            region="ap-southeast-1",
            bucket="starhub-sg",
            auth_mode="iam_role",
            role_arn="arn:aws:iam::1:role/starhub",
            created_at=_now(),
            updated_at=_now(),
        )
    )
    db.commit()
    created = create_job(
        db,
        {
            "source_type": "api",
            "collect_method": "push",
            "source_name": "shop",
            "module": "goods",
            "table": "sku",
            "load_mode": "incr",
            "registered_schema": [{"name": "id", "type": "bigint"}],
            "ods_target": {"pk_columns": "id", "partition_live_number": 720},
            "schedule": {"frequency": "hourly", "run_at": "05"},
        },
    )
    db.commit()
    assert created["ingest_type"] == "api"
    assert created["lifecycle"] == "pending_approval"
    assert created["job_id"].startswith("ods_api_shop__sku_goods_")
    try:
        from app.services.jobs import create_job as create_console_job

        create_console_job(db, {"ingest_type": "api"})
        raise AssertionError("console must reject api jobs")
    except ValueError as exc:
        assert "collect/jobs" in str(exc)
    db.close()
    engine.dispose()


def test_push_partition_writes_parquet_and_done():
    engine = _engine()
    db = Session(engine)
    db.add(
        HubS3Source(
            name="landing",
            region="ap-southeast-1",
            bucket="starhub-sg",
            auth_mode="iam_role",
            role_arn="arn:aws:iam::1:role/starhub",
            created_at=_now(),
            updated_at=_now(),
        )
    )
    db.add(
        _job(
            job_id="ods_api_shop__sku_goods_hi",
            job_name="ods_api_shop__sku_goods_hi",
            ingest_type="api",
            source_type="api",
            source_ref="shop",
            schema_name="goods",
            table_name="sku",
            landing_json={"path": "starhub/data_integration/api/push/shop/goods/sku/incr/"},
        )
    )
    db.add(
        HubJobSchemaLatest(
            job_id="ods_api_shop__sku_goods_hi",
            version=1,
            columns_json=[{"name": "id", "type": "bigint"}],
            registered_at=_now(),
        )
    )
    db.commit()
    written: dict[str, bytes | dict] = {}

    def fake_put_bytes(_source, key, payload, *, if_none_match):
        assert if_none_match == "*"
        written[key] = payload
        return key

    def fake_put_json(_source, key, payload):
        written[key] = payload
        return key

    with (
        patch("app.services.collect.put_bytes", side_effect=fake_put_bytes),
        patch("app.services.collect.get_json", return_value=(None, None)),
        patch("app.services.done_obs.get_json", return_value=(None, None)),
        patch("app.services.done_obs.put_json", side_effect=fake_put_json),
        patch(
            "app.services.done_obs.list_keys",
            return_value=[{"Key": "starhub/data_integration/api/push/shop/goods/sku/incr/2026122609/sku+0+0.parquet", "Size": 12, "ETag": "a"}],
        ),
        patch("app.services.done_obs.observe_key", return_value={}),
        patch(
            "app.services.collect.get_source",
            return_value=SimpleNamespace(name="landing", bucket="starhub-sg"),
        ),
    ):
        result = push_partition(
            db,
            "ods_api_shop__sku_goods_hi",
            "2026122609",
            {"rows": [{"id": 1}], "complete": True},
        )
    assert result["complete"] is True
    assert result["done"]["file_count"] == 1
    assert any(str(key).endswith(".parquet") for key in written)
    assert any(str(key).endswith("done.json") for key in written)
    db.close()
    engine.dispose()


def test_push_partition_rejects_invalid_partition_key():
    engine = _engine()
    db = Session(engine)
    db.add(
        _job(
            job_id="ods_api_shop__sku_goods_hi",
            job_name="ods_api_shop__sku_goods_hi",
            ingest_type="api",
            table_name="sku",
        )
    )
    db.commit()
    try:
        push_partition(db, "ods_api_shop__sku_goods_hi", "2026-12-26", {"rows": []})
        raise AssertionError("invalid partition_key should fail")
    except ValueError as exc:
        assert "partition_key" in str(exc)
    db.close()
    engine.dispose()


def test_load_records_maps_cdc_layers_and_hub_rows():
    engine = _engine()
    db = Session(engine)
    db.add(
        _job(
            job_id="ods_jdbc_dw__fact_jakarta_hi",
            job_name="ods_jdbc_dw__fact_jakarta_hi",
            ingest_type="jdbc",
            source_ref="jakarta",
            schema_name="dw",
            table_name="fact",
        )
    )
    db.add(
        CdcLoadRecord(
            src_instance="mysql_a",
            src_schema="sales",
            src_table="order_item",
            layer="ods",
            biz_hour_key="2026122609",
            status="ok",
            rows_hint=12,
            loaded_at=_now(),
        )
    )
    db.add(
        CdcLoadRecord(
            src_instance="mysql_a",
            src_schema="sales",
            src_table="order_item",
            layer="dwd_di",
            biz_hour_key="2026122609",
            status="failed",
            rows_hint=3,
            loaded_at=_now(),
        )
    )
    db.add(
        HubLoadRecord(
            job_id="ods_jdbc_dw__fact_jakarta_hi",
            ingest_type="jdbc",
            ods_table="ods_jdbc_dw__fact_jakarta_hi",
            layer="ods",
            partition_key="2026122609",
            status="ok",
            rows_hint=8,
            loaded_at=_now(),
        )
    )
    db.commit()
    rows, total = query_starhub_load_records(db, ingest_type="cdc", layer="binlog")
    assert total == 1
    assert rows[0]["layer"] == "binlog"
    assert rows[0]["rows_hint"] == 12
    failed, failed_total = query_starhub_load_records(db, ingest_type="cdc", layer="ods")
    assert failed_total == 1
    assert failed[0]["status"] == "failed"
    assert failed[0]["rows_hint"] is None
    hub, hub_total = query_starhub_load_records(db, ingest_type="jdbc")
    assert hub_total == 1
    assert hub[0]["job_name"] == "ods_jdbc_dw__fact_jakarta_hi"
    db.close()
    engine.dispose()


def test_close_once_and_detect_same_size_replacement(monkeypatch):
    import pytest
    from app.services import done_obs as done
    from app.exceptions import ConflictError, S3Error

    files = [{"Key": "p/a.parquet", "Size": 8, "ETag": "original"}]
    writes = []
    monkeypatch.setattr(done, "list_keys", lambda *_: files)
    monkeypatch.setattr(done, "get_json", lambda *_: (writes[0] if writes else None, None))

    def race(source, key, body):
        writes.append(body)
        raise S3Error("lost response")

    monkeypatch.setattr(done, "put_json", race)
    assert done.close_partition(None, "p/", "2026122609") == writes[0]
    assert done.close_partition(None, "p/", "2026122609") == writes[0]
    files[0]["ETag"] = "late"
    with pytest.raises(ConflictError):
        done.close_partition(None, "p/", "2026122609")
    assert len(writes) == 1


def test_validate_before_immutable_push():
    import pytest
    from app.services.collect import _validated_parquet
    from app.services.done_obs import _validate_done, partition_tz_name
    columns = [dict(name="id", type="BIGINT", nullable=False)]
    assert _validated_parquet([], columns, None) is None
    with pytest.raises(ValueError):
        _validated_parquet([], columns, "bm90IHBhcnF1ZXQ=")
    with pytest.raises(ValueError):
        _validated_parquet([{"id": None}], columns, None)
    assert _validate_done(dict(partition_key="202701", producer="p", timezone=partition_tz_name(),
                               revision=1, file_count=0, total_bytes=0), "202701")[0] == "invalid"
