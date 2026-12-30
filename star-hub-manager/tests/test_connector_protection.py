from datetime import datetime
from types import SimpleNamespace
from unittest.mock import patch

import httpx
import pytest
from pydantic import ValidationError

from app import connect_client
from app.config import Settings
from app.crypto import decrypt_config, encrypt_config
from app.http_errors import http_from_exc
from app.redact import DB_PASSWORD_REF, merge_connector_config, redact_config, require_placeholder_secrets
from app.serialize import connector_status_out
from app.services.cache import _copy_instance, copy_connector
from app.services.monitor import _status_from_payload
from app.services.schema_query import _connect_source
from app.templating import validate_role_placeholders


def test_nested_config_and_cache():
    config = {"database.password": DB_PASSWORD_REF, "options": [
        {"apiKey": "test-private", "access.token": "test-private", "password": ["test-private"]},
        {"enabled": True, "name": "public"},
    ]}
    encrypted = encrypt_config(config)
    assert "test-private" not in str(encrypted)
    assert encrypted["database.password"] == DB_PASSWORD_REF
    assert decrypt_config(encrypted) == config
    row = SimpleNamespace(name="n", role="source", instance_name="i", schema_name="s",
                          desired_state="RUNNING", created_at=None, updated_at=None, config_json=config)
    cached = copy_connector(row)
    assert "test-private" not in repr(cached)
    assert cached.config_json["options"][1] == config["options"][1]
    assert cached.config_json["database.password"] == DB_PASSWORD_REF
    with pytest.raises(ValueError, match="redacted"):
        merge_connector_config(config, cached.config_json)
    assert config["options"][0]["password"] == ["test-private"]


def test_cached_source_credentials():
    row = SimpleNamespace(name="i", db_host="db", db_user="u", db_password="test-private",
                          db_port=3306, instance_source_server_id=1, created_at=None, updated_at=None)
    inst = _copy_instance(row)
    assert inst.db_password.startswith("enc:v1:")
    assert "test-private" not in repr(inst)
    with patch("pymysql.connect") as connect:
        _connect_source(inst)
        assert connect.call_args.kwargs["password"] == "test-private"


@pytest.mark.parametrize("role", ["source", "source_init", "source_instance"])
def test_source_template_requires_instance_password(role):
    valid = {"database.password": DB_PASSWORD_REF}
    validate_role_placeholders(role, valid)
    for config in ({}, {"database.password": "${db_user}"}, {"database.password": "custom"},
                   {**valid, "extra": DB_PASSWORD_REF}, {**valid, "options": {"a": 1}}):
        with pytest.raises(ValueError):
            validate_role_placeholders(role, config)


def test_template_references():
    require_placeholder_secrets({"database.password": DB_PASSWORD_REF})
    validate_role_placeholders("source", {"database.password": DB_PASSWORD_REF})
    with pytest.raises(ValueError):
        validate_role_placeholders("source", {"name": DB_PASSWORD_REF})
    malformed = {"nested": [{"password": DB_PASSWORD_REF + "test-private}"}]}
    assert "test-private" not in str(redact_config(malformed))
    with pytest.raises(ValueError):
        require_placeholder_secrets(malformed)


def test_audit_keeps_endpoint_and_config_fields_only():
    settings = SimpleNamespace(kafka_connect_url="https://user:test-private@example.org:8083/path")
    with patch.object(connect_client, "get_settings", return_value=settings), \
            patch.object(connect_client, "component_call") as audit, \
            patch.object(connect_client, "_request_audited"):
        event = {"component_detail_json": {}}
        audit.return_value.__enter__.return_value = event
        connect_client._request("PUT", "/connectors/c/config", "update", json={"password": "test-private"})
    assert audit.call_args.kwargs["instance"] == "https://example.org:8083"
    assert event["request_summary_json"] == {"config_fields": ["password"]}
    assert "test-private" not in str(event)


def test_connect_errors_and_status():
    with pytest.raises(connect_client.ConnectError) as exc:
        connect_client._raise_for_status(httpx.Response(400, text="test-private"), "put config")
    assert "test-private" not in http_from_exc(exc.value).detail
    assert not exc.value.body
    tasks = [{"state": "FAILED", "id": 0, "worker_id": "w", "trace": "test-private", "extra": "test-private"}]
    status = _status_from_payload("c", {"connector": {"state": "RUNNING"}, "tasks": tasks}, datetime.now())
    assert "test-private" not in repr(status)
    assert status.tasks_json[0]["worker_id"] == "w"
    assert status.http_error == "task 0=FAILED"
    legacy = SimpleNamespace(**{**vars(status), "tasks_json": tasks, "error_trace": "test-private",
                                "http_error": "test-private"})
    assert "test-private" not in str(connector_status_out(legacy))


@pytest.mark.parametrize("override", [
    {"credential_secret": ""}, {"auth_secret": "change-me-in-prod"},
    {"credential_secret": "auth-private"}, {"auth_bootstrap_password": "admin"},
])
def test_production_settings(override):
    valid = dict(starhub_env="production", auth_secret="auth-private",
                 credential_secret="credential-private", auth_bootstrap_user="admin",
                 auth_bootstrap_password="bootstrap-private")
    Settings(_env_file=None, **valid)
    with pytest.raises(ValidationError) as exc:
        Settings(_env_file=None, **{**valid, **override})
    assert "-private" not in str(exc.value)
