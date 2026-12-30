from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest
from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker

from app.audit_context import audit_scope, bind, context
from app.audit_middleware import AuditMiddleware
from app.models import HubApiAuditLog, HubComponentCallLog
from app.services import audit, databricks_client


def test_api_audit_identity_trace_redaction_and_replay_context(monkeypatch):
    records = []
    monkeypatch.setattr("app.audit_middleware.write_event", lambda model, values: records.append(values))
    app = FastAPI()
    app.add_middleware(AuditMiddleware)

    @app.post("/api/v1/jobs/{job_id}/publish", status_code=202)
    def publish(job_id: str, body: dict):
        bind(operator="alice", operator_role="user")
        return {"accepted": True, "release_task_id": 12}

    with TestClient(app) as client, audit_scope(trace_id="trace", request_id="parent",
                                               approval_id=9, requester="alice", reviewer="admin",
                                               caller_type="approval"):
        response = client.post("/api/v1/jobs/job1/publish", json={"password": "secret", "sql": "SELECT private"})
    assert response.status_code == 202
    row = records[0]
    assert row["operator"] == "alice" and row["operator_role"] == "user"
    assert row["trace_id"] == "trace" and row["parent_request_id"] == "parent"
    assert row["approval_id"] == 9 and row["reviewer"] == "admin" and row["caller_type"] == "approval"
    assert row["job_id"] == "job1" and row["result"] == "accepted"
    assert row["resource_type"] == "job" and row["resource_key"] == "job1"
    assert row["request_id"] != "parent" and response.headers["x-request-id"] == row["request_id"]
    assert "secret" not in json.dumps(row) and "SELECT private" not in json.dumps(row)
    assert row["request_summary_json"]["body_fields"] == ["password", "sql"]


def test_audit_failure_does_not_change_http_response(monkeypatch):
    monkeypatch.setattr("app.audit_middleware.write_event", Mock(side_effect=RuntimeError("db down")))
    app = FastAPI()
    app.add_middleware(AuditMiddleware)

    @app.get("/api/v1/fail")
    def fail():
        raise HTTPException(403, "denied")

    with TestClient(app) as client:
        response = client.get("/api/v1/fail", headers={"x-trace-id": "invalid value"})
    assert response.status_code == 403 and response.json() == {"detail": "denied"}
    assert response.headers["x-trace-id"] != "invalid value"


def test_component_failure_redacts_message_and_keeps_statement_id(monkeypatch):
    records = []
    monkeypatch.setattr(audit, "write_event", lambda model, values: records.append(values.copy()))
    monkeypatch.setattr(databricks_client, "_host_token", lambda engine=None: ("https://db.example", "SECRET", "w1"))
    original = httpx.Client
    transport = httpx.MockTransport(lambda req: httpx.Response(200, json={
        "statement_id": "stmt123", "status": {"state": "FAILED", "error": {"message": "secret SQL"}}}))
    monkeypatch.setattr(databricks_client.httpx, "Client", lambda **kw: original(transport=transport))
    with audit_scope(trace_id="trace", request_id="req", release_task_id=17):
        with pytest.raises(Exception):
            databricks_client.execute_sql("SELECT sensitive FROM private")
    row = records[-1]
    assert row["success"] == 0 and row["external_request_id"] == "stmt123"
    assert row["release_task_id"] == 17 and row["trace_id"] == "trace"
    assert row["request_summary_json"]["sql_length"] == 29
    assert "sensitive" not in json.dumps(row) and "SECRET" not in json.dumps(row)
    assert "secret SQL" not in json.dumps(row)


def test_write_event_is_independent_of_business_rollback(monkeypatch, tmp_path):
    # Explicitly restore the real writer hidden by the no-environment-I/O autouse fixture.
    from importlib import reload
    reload(audit)
    engine = create_engine(f"sqlite:///{tmp_path / 'audit.db'}")
    for model in (HubApiAuditLog, HubComponentCallLog):
        model.__table__.create(engine)
    monkeypatch.setattr(audit, "session_factory", lambda: sessionmaker(bind=engine))
    monkeypatch.setattr(audit, "get_settings", lambda: SimpleNamespace(audit_enabled=True))
    with Session(engine) as business:
        business.add(HubApiAuditLog(trace_id="trace", request_id="uncommitted", created_at=__import__('datetime').datetime.now()))
        audit.write_event(HubComponentCallLog, {"trace_id": "trace", "request_id": "independent", "success": 1})
        business.rollback()
    with Session(engine) as db:
        assert db.scalar(select(HubComponentCallLog)).request_id == "independent"
        assert db.scalar(select(HubApiAuditLog)) is None
    engine.dispose()


def test_s3_audits_each_sdk_operation_with_request_retry_role_and_closed_body(monkeypatch):
    from io import BytesIO
    from botocore.exceptions import ClientError
    from app.services import s3_client
    records = []
    monkeypatch.setattr(audit, "write_event", lambda model, values: records.append(values.copy()))
    source = SimpleNamespace(name="landing", bucket="bucket", region="ap-southeast-1",
        auth_mode="iam_role", role_arn="arn:aws:iam::123456789012:role/landing",
        expected_bucket_owner="123456789012", kms_key_arn=None)
    metadata = {"RequestId": "aws-request", "HTTPStatusCode": 200, "RetryAttempts": 2}
    stream = BytesIO(b'{"ok":true}')
    client = SimpleNamespace(
        head_bucket=Mock(return_value={"ResponseMetadata": metadata}),
        list_objects_v2=Mock(return_value={"ResponseMetadata": metadata}),
        get_object=Mock(return_value={"Body": stream, "ETag": '"etag"', "ResponseMetadata": metadata}),
        put_object=Mock(return_value={"ETag": '"etag"', "ResponseMetadata": metadata}))
    monkeypatch.setattr(s3_client, "client_for", lambda _: client)
    with audit_scope(trace_id="trace", request_id="request", operator="alice", reviewer="admin", approval_id=9):
        assert s3_client.get_json(source=source, key="done.json") == ({"ok": True}, "etag")
        assert s3_client.probe_source(source)["ok"]
        assert s3_client.put_bytes(source, "config.json", b"{}", if_none_match="*") == "etag"
        client.put_object.side_effect = ClientError({"Error": {"Code": "AccessDenied", "Message": "SECRET"},
            "ResponseMetadata": {"RequestId": "failed-request", "HTTPStatusCode": 403, "RetryAttempts": 1}}, "PutObject")
        with pytest.raises(Exception):
            s3_client.put_bytes(source, "config.json", b"{}")
    assert stream.closed
    assert [r["action"] for r in records] == ["get_object", "head_bucket", "list_objects_v2", "put_object", "put_object"]
    assert all(r["component_detail_json"]["role_arn"] == source.role_arn for r in records)
    assert records[0]["retry_count"] == 2 and records[0]["external_request_id"] == "aws-request"
    assert records[-1]["success"] == 0 and records[-1]["status_code"] == "403"
    assert records[-1]["retry_count"] == 1 and records[-1]["external_request_id"] == "failed-request"
    assert records[0]["component_detail_json"]["reviewer"] == "admin"
    assert "SECRET" not in json.dumps(records)


def test_component_keyword_arguments_and_nested_details_keep_identity(monkeypatch):
    records = []
    monkeypatch.setattr(audit, "write_event", lambda model, values: records.append(values.copy()))

    @audit.audited("jdbc", "validate_sql")
    def query(db, region, body):
        audit.component_details(database="sales", principal="reader")
        with audit.component_call("nested", "probe", "target"):
            audit.component_details(stage="nested")
        audit.component_details(table="orders")
        return True

    with audit_scope(operator="alice", operator_role="developer"):
        assert query(db=None, region="jakarta", body={"sql": "SELECT private"})
    outer = records[-1]
    assert outer["component_instance"] == "jakarta"
    assert outer["component_detail_json"]["database"] == "sales"
    assert outer["component_detail_json"]["table"] == "orders"
    assert "stage" not in outer["component_detail_json"]
    assert outer["request_summary_json"]["sql_length"] == 14
    assert "SELECT private" not in json.dumps(records)
