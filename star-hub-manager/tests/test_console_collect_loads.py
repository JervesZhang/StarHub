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


def test_internal_report_projections_and_replay(monkeypatch):
    from app.models import HubLoadEvidence
    from app.services import load_report
    from app.routers.load_reports import LoadReport, write_result

    engine = _engine()
    HubLoadEvidence.__table__.create(engine)
    with Session(engine) as db:
        for i, (ingest, kind, target, part) in enumerate([
            ("cdc", "binlog_load", "ods_sales__orders_mysql_a_hi", "2026122609"),
            ("cdc", "ods_load", "ods_cdc_sales__orders_mysql_a_di", "20261226"),
            ("jdbc", "ods_load", "jdbc_orders", "202612"),
            ("api", "ods_load", "api_orders", "20261226"),
        ]):
            job_id = f"job_{i}"
            db.add(_job(job_id=job_id, ingest_type=ingest))
            db.add(HubDag(dag_id=target, run_kind=kind, ods_table=target, created_at=_now(), updated_at=_now()))
            db.add(HubJobDag(dag_id=target, job_id=job_id, created_at=_now(), updated_at=_now()))
            db.commit()
            cfg = {"job_id": job_id, "ingest_type": ingest, "run_kind": kind,
                   "source": {"instance": "mysql_a", "source_ref": "mysql_a", "schema": "sales", "table": "orders"},
                   "target": {"ods_table": target, "warehouse_mode": "di"}}
            monkeypatch.setattr(load_report, "verified_execution", lambda *_: (cfg, part, 1, "a"*64, "9", 25, lambda: True))
            report = LoadReport(execution_id=str(i)*64, status="ok", dag_id=target, airflow_run_id="example")
            assert write_result(report, db)["persisted"]
            assert write_result(report, db)["persisted"]
            assert write_result(report.model_copy(update={"status": "failed", "execution_id": str(i+4)*64}), db)["persisted"]
        assert db.query(HubLoadEvidence).count() == 8
        page, total = query_starhub_load_records(db, from_partition="2026122609", to_partition="2026122609")
        assert total == 4
        assert all(row["run_id"] == "example" and row["commit_id"] == "9" for row in page)
        assert any(row.get("warehouse_mode") == "di" for row in page)
        assert query_starhub_load_records(db, from_partition="2027010100")[1] == 0
        assert {r.layer for r in db.query(CdcLoadRecord)} == {"ods", "dwd_di"}
        assert db.query(HubLoadRecord).count() == 2
        assert all(r.status == "ok" and r.rows_hint == 25 for m in (CdcLoadRecord, HubLoadRecord) for r in db.query(m))


def test_internal_report_requires_service_identity(monkeypatch):
    import pytest
    from fastapi import HTTPException
    from app.routers import load_reports
    cfg = SimpleNamespace(load_report_token="x"*32, load_execution_bucket="bucket",
                          load_execution_prefix="prefix/", load_receipt_key_arn="key")
    monkeypatch.setattr(load_reports, "get_settings", lambda: cfg)
    with pytest.raises(HTTPException) as err:
        load_reports.authenticate("Bearer user")
    assert err.value.status_code == 403
    load_reports.authenticate("Bearer " + cfg.load_report_token)
    cfg.load_report_token = ""
    with pytest.raises(HTTPException) as err:
        load_reports.authenticate("Bearer ")
    assert err.value.status_code == 503


def test_report_verifies_scoped_signed_publication(monkeypatch):
    import pytest
    import sys
    from app.exceptions import ConflictError
    from app.services import load_report as service
    digest = service.digest
    cfg = dict(dag_id="test", run_kind="ods_load", extras={"datacenter": "sg", "environment": "test"},
               target={"catalog": "cat", "schema": "ods", "ods_table": "test"})
    base = "a"*64
    settings = SimpleNamespace(load_execution_bucket="exec", load_execution_prefix="dev", starhub_env="test",
                               starhub_region="sg", aws_region="test", load_receipt_key_arn="key")
    report = SimpleNamespace(execution_id=base, dag_id="test", status="ok")
    interval = {"partition_key": "202612"}
    target = "cat.ods.test"
    request = dict(config=cfg, base=base, execution_bucket="exec", execution_prefix="dev/",
                   interval=interval, target=target)
    receipt = dict(config_sha256=digest(cfg), binding_sha256=digest(request), interval=interval, target=target,
                   run_id=17, publication=dict(committed=True, kind="delta", commit_id="2"),
                   quality=dict(schema_verified=True, checks_passed=True, row_count=13))
    run = f"runs/{base}/"
    objects = {
        run + "request.json": request,
        run + "submission.json": dict(binding_sha256=digest(request), run_id=17),
        f"publications/{digest(target)}/202612.json": dict(base=base, target=target, interval=interval,
            receipt_key=run+"receipts/5.json", receipt_sha256=digest(receipt)),
        run + "receipts/5.json": dict(receipt=receipt, signature="AAAA"),
    }
    monkeypatch.setattr(service.s3_client, "get_json", lambda src, key: (objects[key.removeprefix("dev/")], ""))
    kms = SimpleNamespace(verify=lambda **kw: {"SignatureValid": kw["Message"] == bytes.fromhex(digest(receipt))})
    monkeypatch.setitem(sys.modules, "boto3", SimpleNamespace(client=lambda *a, **kw: kms))
    objects[run + "completed.json"] = {}
    with pytest.raises(ConflictError, match="missing"):
        service.verified_execution(report, settings)
    objects[run + "completed.json"] = objects[f"publications/{digest(target)}/202612.json"]
    assert service.verified_execution(report, settings)[-3:-1] == ("2", 13)
    kms.verify = lambda **kw: {"SignatureValid": False}
    with pytest.raises(ConflictError, match="signature"):
        service.verified_execution(report, settings)
    receipt["quality"]["row_count"] = 42
    with pytest.raises(ConflictError, match="business receipt"):
        service.verified_execution(report, settings)


def test_refresh_observes_schema_once_and_detects_late_objects(monkeypatch):
    from app.models import CdcTable
    from app.services import done_obs as obs
    engine = _engine()
    CdcTable.__table__.create(engine)
    hour = previous_partition_hour_key()
    monkeypatch.setattr(obs, "_job_source", lambda *_: SimpleNamespace(bucket="landing"))
    marker = dict(partition_key=hour, producer="star-hub-manager", timezone=obs.partition_tz_name(),
                  revision=1, **obs.inventory([], "", ".parquet"))
    monkeypatch.setattr(obs, "get_json", lambda *_: (marker, "etag"))
    monkeypatch.setattr(obs, "list_keys", lambda _, prefix: [
        dict(Key=prefix+"late.parquet", Size=5, ETag="late")] if "orders/" in prefix else [])
    with Session(engine) as db:
        db.add(_job())
        db.add(_job(job_id="mysql_a.shop", schema_name="shop"))
        for schema, name in [("sales", "orders"), ("sales", "books"), ("shop", "books")]:
            db.add(CdcTable(instance_name="mysql_a", schema_name=schema, table_name=name,
                            created_at=_now(), updated_at=_now()))
        db.commit()
        assert obs.refresh_done(db) == 4
        rows = db.query(HubDoneObservation).all()
        assert all(f"/hr={hour}/done.json" in row.object_key for row in rows)
        assert [r.table_name for r in rows if r.status == "invalid"] == ["orders"]
        with patch("app.services.console.configured", return_value=False):
            assert console_summary(db)["landing"]["invalid"] == 1


def test_previous_period_and_missing_timeout(monkeypatch):
    from app.services import responsibility, done_obs
    fixed = datetime(2027, 1, 1, 12)
    monkeypatch.setattr(responsibility, "now_partition", lambda: fixed)
    monkeypatch.setattr(done_obs, "now_utc_naive", lambda: datetime(2027, 1, 10))
    for freq, expected in [("weekly", "20261221"), ("monthly", "202612"), ("daily", "20261231")]:
        job = _job(ingest_type="jdbc", schedule_json={"frequency": freq})
        assert responsibility.previous_partition(job, "2027010111") == expected
        assert done_obs._status_for_missing(expected, False, freq) == "missing"


def test_runtime_evidence_is_accepted_by_manager(monkeypatch):
    import json
    import runpy
    import sys
    from pathlib import Path
    from app.services import load_report as service
    from app.routers.load_reports import LoadReport
    runtime = Path(__file__).resolve().parents[2] / "templates" / "airflow"
    monkeypatch.syspath_prepend(str(runtime))
    monkeypatch.syspath_prepend(str(runtime / "tests"))
    suite = runpy.run_path(str(runtime / "tests" / "test_runtime.py"))
    for config in suite["configs"]()[1:]:
        clients = suite["clients"](config)
        spec, storage, jobs, kms = clients
        result = suite["run"](config, clients)
        settings = SimpleNamespace(load_execution_bucket=storage.bucket, load_execution_prefix=storage.root,
                                   starhub_env=spec["environment"], starhub_region=spec["datacenter"],
                                   aws_region=spec["aws_region"], load_receipt_key_arn=spec["receipt_key_arn"])
        monkeypatch.setattr(service.s3_client, "get_json",
                            lambda src, key: (json.loads(storage.client.objects[src.bucket, key]), ""))
        monkeypatch.setitem(sys.modules, "boto3", SimpleNamespace(client=lambda *a, **kw: kms))
        base = next(json.loads(value)["base"] for (_, key), value in storage.client.objects.items()
                    if key.endswith("/request.json") and json.loads(value)["config"] == config)
        report = LoadReport(execution_id=base, dag_id=config["dag_id"], status="ok", airflow_run_id="test")
        assert service.verified_execution(report, settings)[-3] == str(result["commit_id"])


def test_push_uses_week_start_even_if_scheduled_on_tuesday():
    import pytest
    from app.services.collect import _require_partition_key
    schedule = {"frequency": "weekly", "run_at": "2 01:00"}
    assert _require_partition_key(schedule, "20261228") == "20261228"
    with pytest.raises(ValueError, match="Monday"):
        _require_partition_key(schedule, "20261229")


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


def test_periodic_monitor_preserves_baseline_and_alerts_on_transition(monkeypatch):
    from sqlalchemy.orm import sessionmaker
    from app.services import done_obs as obs, alert
    factory = sessionmaker(bind=_engine())
    alerts = []
    monkeypatch.setattr(alert, "notify", lambda *args, **kw: alerts.append(args))
    monkeypatch.setattr(obs, "_job_source", lambda *_: SimpleNamespace(bucket="landing"))
    monkeypatch.setattr(obs, "previous_partition_hour_key", lambda: "2026122609")
    monkeypatch.setattr(obs, "now_utc_naive", lambda: datetime(2026, 12, 27))
    monkeypatch.setattr(obs, "list_keys", lambda *_: [])
    state = {"etag": "first"}
    def read_marker(source, key):
        if "2026122608" in key and not state["etag"]:
            return None, None
        part = key.split("/")[-2]
        return dict(partition_key=part, producer="starhub-jdbc", timezone=obs.partition_tz_name(),
                    revision=1, **obs.inventory([], "", ".parquet")), state["etag"] if part.endswith("08") else "new"
    monkeypatch.setattr(obs, "get_json", read_marker)
    with factory() as db:
        job = _job(ingest_type="jdbc", landing_json={"path": "jdbc/"})
        db.add(job)
        obs.observe_key(db, job=job, job_id=job.job_id, kind="data", ingest_type="jdbc", instance=None,
                        schema="sales", table="", prefix="jdbc/", partition_key="2026122608")
        db.commit()
    for etag in (None, "replacement"):
        with factory() as db:
            db.query(HubDoneObservation).update({"observed_at": _now()})
            db.commit()
        state["etag"] = etag
        obs.monitor_landing(factory)
    with factory() as db:
        rows = {r.partition_key: r for r in db.query(HubDoneObservation)}
        assert rows["2026122609"].status == "empty_valid"
        assert rows["2026122608"].status == "invalid" and rows["2026122608"].etag == "first"
        assert len(alerts) == 1
