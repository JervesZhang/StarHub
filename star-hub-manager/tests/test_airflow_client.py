from __future__ import annotations

import base64
import json
import time
from types import SimpleNamespace
from urllib.parse import parse_qs, urlparse

import httpx
import pytest

from app.exceptions import AirflowError, DependencyNotConfigured
from app.services import airflow_client


def _jwt(exp: float) -> str:
    header = base64.urlsafe_b64encode(b'{"alg":"none"}').decode().rstrip("=")
    payload = base64.urlsafe_b64encode(json.dumps({"exp": int(exp)}).encode()).decode().rstrip("=")
    return f"{header}.{payload}.sig"


def _settings(**overrides):
    data = {
        "airflow_base_url": "https://airflow.example",
        "airflow_auth": "",
        "airflow_mwaa_env_name": "",
        "airflow_username": "starhub",
        "airflow_password": "secret",
        "airflow_timeout_sec": 5.0,
        "aws_region": "ap-southeast-1",
    }
    data.update(overrides)
    return SimpleNamespace(**data)


class _Recorder:
    def __init__(self, handler):
        self.handler = handler
        self.calls: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        return self.handler(request)


@pytest.fixture(autouse=True)
def _reset_airflow_client(monkeypatch):
    airflow_client.reset_token_cache()
    monkeypatch.setattr(airflow_client, "get_settings", lambda: _settings())
    yield
    airflow_client.reset_token_cache()


def _install(monkeypatch, handler):
    recorder = _Recorder(handler)

    def factory(*, follow_redirects: bool = False):
        return httpx.Client(
            transport=httpx.MockTransport(recorder),
            timeout=5.0,
            follow_redirects=follow_redirects,
        )

    monkeypatch.setattr(airflow_client, "_client", factory)
    return recorder


def test_configured_requires_url_and_credentials(monkeypatch):
    monkeypatch.setattr(airflow_client, "get_settings", lambda: _settings(airflow_password=""))
    assert airflow_client.configured() is False
    with pytest.raises(DependencyNotConfigured):
        airflow_client.require_configured()


def test_probe_uses_v2_health_and_jwt(monkeypatch):
    token = _jwt(time.time() + 3600)

    def handler(request: httpx.Request) -> httpx.Response:
        path = urlparse(str(request.url)).path
        if path == "/auth/token":
            assert request.method == "POST"
            assert json.loads(request.content) == {"username": "starhub", "password": "secret"}
            return httpx.Response(200, json={"access_token": token})
        if path == "/api/v2/monitor/health":
            assert "Authorization" not in request.headers
            return httpx.Response(200, json={"metadatabase": {"status": "healthy"}})
        if path == "/api/v2/version":
            return httpx.Response(200, json={"version": "3.3.1"})
        return httpx.Response(404, json={"detail": path})

    recorder = _install(monkeypatch, handler)
    payload = airflow_client.probe()
    assert payload["ok"] is True
    assert payload["version"]["version"] == "3.3.1"
    paths = [urlparse(str(call.url)).path for call in recorder.calls]
    assert paths == ["/api/v2/monitor/health", "/api/v2/version", "/auth/token"]


def test_list_dag_runs_uses_v2_logical_date_order(monkeypatch):
    token = _jwt(time.time() + 3600)

    def handler(request: httpx.Request) -> httpx.Response:
        path = urlparse(str(request.url)).path
        if path == "/auth/token":
            return httpx.Response(200, json={"access_token": token})
        if path == "/api/v2/dags/ods_jdbc_demo/dagRuns":
            assert request.method == "GET"
            assert request.headers["Authorization"] == f"Bearer {token}"
            query = parse_qs(urlparse(str(request.url)).query)
            assert query["order_by"] == ["-logical_date"]
            assert query["limit"] == ["1"]
            return httpx.Response(
                200,
                json={"dag_runs": [{"dag_run_id": "manual__1", "state": "success"}], "total_entries": 1},
            )
        return httpx.Response(404, json={"detail": path})

    _install(monkeypatch, handler)
    runs = airflow_client.list_dag_runs("ods_jdbc_demo", limit=1)
    assert runs[0]["dag_run_id"] == "manual__1"


def test_get_dag_reads_v2_dag_detail(monkeypatch):
    token = _jwt(time.time() + 3600)

    def handler(request: httpx.Request) -> httpx.Response:
        path = urlparse(str(request.url)).path
        if path == "/auth/token":
            return httpx.Response(200, json={"access_token": token})
        if path == "/api/v2/dags/ods_jdbc_demo":
            assert request.method == "GET"
            return httpx.Response(200, json={"dag_id": "ods_jdbc_demo", "is_paused": False, "timetable_summary": "5 * * * *"})
        return httpx.Response(404, json={"detail": path})

    _install(monkeypatch, handler)
    data = airflow_client.get_dag("ods_jdbc_demo")
    assert data["dag_id"] == "ods_jdbc_demo"
    assert data["is_paused"] is False



def test_get_dag_missing_ok_returns_none(monkeypatch):
    token = _jwt(time.time() + 3600)

    def handler(request: httpx.Request) -> httpx.Response:
        path = urlparse(str(request.url)).path
        if path == "/auth/token":
            return httpx.Response(200, json={"access_token": token})
        return httpx.Response(404, json={"detail": path})

    _install(monkeypatch, handler)
    assert airflow_client.get_dag("missing_dag", missing_ok=True) is None


def test_set_paused_patches_v2_dag(monkeypatch):
    token = _jwt(time.time() + 3600)

    def handler(request: httpx.Request) -> httpx.Response:
        path = urlparse(str(request.url)).path
        if path == "/auth/token":
            return httpx.Response(200, json={"access_token": token})
        if path == "/api/v2/dags/ods_jdbc_demo" and request.method == "PATCH":
            query = parse_qs(urlparse(str(request.url)).query)
            assert query["update_mask"] == ["is_paused"]
            assert json.loads(request.content) == {"is_paused": True}
            return httpx.Response(200, json={"dag_id": "ods_jdbc_demo", "is_paused": True})
        return httpx.Response(404, json={"detail": path})

    _install(monkeypatch, handler)
    data = airflow_client.set_paused("ods_jdbc_demo", True)
    assert data["is_paused"] is True


def test_unauthorized_refreshes_token_once(monkeypatch):
    tokens = [_jwt(time.time() + 3600), _jwt(time.time() + 7200)]
    issued = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        path = urlparse(str(request.url)).path
        if path == "/auth/token":
            token = tokens[issued["n"]]
            issued["n"] += 1
            return httpx.Response(200, json={"access_token": token})
        if path == "/api/v2/dags/ods_jdbc_demo/dagRuns/run-1":
            auth = request.headers.get("Authorization")
            if auth == f"Bearer {tokens[0]}":
                return httpx.Response(401, json={"detail": "Not authenticated"})
            assert auth == f"Bearer {tokens[1]}"
            return httpx.Response(200, json={"dag_run_id": "run-1", "state": "success"})
        return httpx.Response(404, json={"detail": path})

    _install(monkeypatch, handler)
    data = airflow_client.get_dag_run("ods_jdbc_demo", "run-1")
    assert data["state"] == "success"
    assert issued["n"] == 2


def test_ops_url_uses_airflow3_routes():
    assert airflow_client.ops_url("ods jdbc") == "https://airflow.example/dags/ods%20jdbc"
    assert (
        airflow_client.ops_url("ods_jdbc_demo", "manual__2026-12-27T00:00:00+00:00")
        == "https://airflow.example/dags/ods_jdbc_demo/runs/manual__2026-12-27T00%3A00%3A00%2B00%3A00"
    )


def test_mwaa_mode_configured_without_password(monkeypatch):
    monkeypatch.setattr(
        airflow_client,
        "get_settings",
        lambda: _settings(
            airflow_mwaa_env_name="MyAirflowEnvironment-bigdata-test",
            airflow_username="",
            airflow_password="",
        ),
    )
    assert airflow_client.configured() is True


def test_mwaa_login_exchanges_web_token_for_jwt(monkeypatch):
    token = _jwt(time.time() + 3600)
    monkeypatch.setattr(
        airflow_client,
        "get_settings",
        lambda: _settings(
            airflow_mwaa_env_name="MyAirflowEnvironment-bigdata-test",
            airflow_username="",
            airflow_password="",
        ),
    )

    class _Mwaa:
        def create_web_login_token(self, Name):
            assert Name == "MyAirflowEnvironment-bigdata-test"
            return {"WebToken": "web-login-token", "WebServerHostname": "airflow.example"}

    monkeypatch.setattr(airflow_client, "_mwaa_client", lambda: _Mwaa())

    def handler(request: httpx.Request) -> httpx.Response:
        path = urlparse(str(request.url)).path
        if path == "/pluginsv2/aws_mwaa/login":
            assert request.method == "POST"
            assert b"web-login-token" in request.content
            return httpx.Response(
                200,
                headers={"set-cookie": f"_token={token}; Path=/"},
                json={"ok": True},
            )
        if path == "/api/v2/dags/ods_jdbc_demo/dagRuns":
            assert request.headers["Authorization"] == f"Bearer {token}"
            return httpx.Response(200, json={"dag_runs": [{"dag_run_id": "manual__1"}], "total_entries": 1})
        return httpx.Response(404, json={"detail": path})

    recorder = _install(monkeypatch, handler)
    runs = airflow_client.list_dag_runs("ods_jdbc_demo")
    assert runs[0]["dag_run_id"] == "manual__1"
    paths = [urlparse(str(call.url)).path for call in recorder.calls]
    assert paths[0] == "/pluginsv2/aws_mwaa/login"
    assert "/auth/token" not in paths


def test_http_error_raises_airflow_error(monkeypatch):
    token = _jwt(time.time() + 3600)

    def handler(request: httpx.Request) -> httpx.Response:
        path = urlparse(str(request.url)).path
        if path == "/auth/token":
            return httpx.Response(200, json={"access_token": token})
        return httpx.Response(500, text="boom")

    _install(monkeypatch, handler)
    with pytest.raises(AirflowError, match="Airflow HTTP 500"):
        airflow_client.list_task_instances("ods_jdbc_demo", "run-1")
