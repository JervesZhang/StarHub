"""Airflow 3 Public API 客户端。未配置时查询运行返回 503。"""

from __future__ import annotations

import base64
import json
import logging
import threading
import time
from datetime import datetime
from typing import Any
from urllib.parse import quote

import httpx

from app.config import get_settings
from app.exceptions import AirflowError, DependencyNotConfigured
from app.services.audit import audited, component_call
from app.tz import partition_hour_key

LOG = logging.getLogger("star-hub-manager.airflow")

_API_PREFIX = "/api/v2"
_TOKEN_PATH = "/auth/token"
_MWAA_LOGIN_PATH = "/pluginsv2/aws_mwaa/login"
_TOKEN_REFRESH_SKEW_SEC = 60.0
_TOKEN_FALLBACK_TTL_SEC = 3000.0
_MWAA_SESSION_TTL_SEC = 12 * 3600.0
_DAG_RUN_ORDER = "-logical_date"
_AUTH_MWAA = "mwaa"
_AUTH_PASSWORD = "password"

_TOKEN_LOCK = threading.Lock()
_TOKEN: str | None = None
_TOKEN_EXP = 0.0
_TOKEN_KEY: tuple[str, ...] | None = None


def _auth_mode() -> str:
    s = get_settings()
    explicit = (getattr(s, "airflow_auth", "") or "").strip().lower()
    if explicit in (_AUTH_MWAA, _AUTH_PASSWORD):
        return explicit
    if (getattr(s, "airflow_mwaa_env_name", "") or "").strip():
        return _AUTH_MWAA
    return _AUTH_PASSWORD


def configured() -> bool:
    s = get_settings()
    if not (s.airflow_base_url or "").strip():
        return False
    if _auth_mode() == _AUTH_MWAA:
        return bool((getattr(s, "airflow_mwaa_env_name", "") or "").strip())
    return bool((s.airflow_username or "").strip() and (s.airflow_password or "").strip())


def require_configured() -> None:
    if not configured():
        raise DependencyNotConfigured("Airflow is not configured")


def reset_token_cache() -> None:
    global _TOKEN, _TOKEN_EXP, _TOKEN_KEY
    with _TOKEN_LOCK:
        _TOKEN = None
        _TOKEN_EXP = 0.0
        _TOKEN_KEY = None


def _url(path: str) -> str:
    base = get_settings().airflow_base_url.rstrip("/")
    return f"{base}{path}"


def _client(*, follow_redirects: bool = False) -> httpx.Client:
    return httpx.Client(
        timeout=get_settings().airflow_timeout_sec,
        follow_redirects=follow_redirects,
    )


def _jwt_exp(token: str) -> float | None:
    parts = token.split(".")
    if len(parts) < 2:
        return None
    payload = parts[1]
    pad = "=" * (-len(payload) % 4)
    try:
        data = json.loads(base64.urlsafe_b64decode(payload + pad))
    except (ValueError, json.JSONDecodeError):
        return None
    exp = data.get("exp")
    if exp is None:
        return None
    try:
        return float(exp)
    except (TypeError, ValueError):
        return None


def _token_key() -> tuple[str, ...]:
    s = get_settings()
    mode = _auth_mode()
    if mode == _AUTH_MWAA:
        return (
            mode,
            (s.airflow_base_url or "").rstrip("/"),
            (getattr(s, "airflow_mwaa_env_name", "") or "").strip(),
            (s.aws_region or "").strip(),
        )
    return (
        mode,
        (s.airflow_base_url or "").rstrip("/"),
        s.airflow_username or "",
        s.airflow_password or "",
    )


def _mwaa_client():
    try:
        import boto3
    except ImportError as exc:
        raise AirflowError("boto3 is not installed") from exc
    region = (get_settings().aws_region or "").strip() or None
    return boto3.client("mwaa", region_name=region)


@audited("airflow", "password_login")
def _fetch_password_token() -> tuple[str, float]:
    s = get_settings()
    try:
        with _client() as client:
            resp = client.post(
                _url(_TOKEN_PATH),
                json={"username": s.airflow_username, "password": s.airflow_password},
            )
    except httpx.TimeoutException as exc:
        raise AirflowError("Airflow timeout") from exc
    except httpx.HTTPError as exc:
        raise AirflowError(f"Airflow unreachable: {exc}") from exc
    if resp.status_code >= 400:
        raise AirflowError(f"Airflow HTTP {resp.status_code}: {resp.text[:500]}")
    try:
        data = resp.json()
    except ValueError as exc:
        raise AirflowError("Airflow token response is not JSON") from exc
    token = str((data or {}).get("access_token") or "").strip()
    if not token:
        raise AirflowError("Airflow token response missing access_token")
    exp = _jwt_exp(token)
    if exp is None:
        exp = time.time() + _TOKEN_FALLBACK_TTL_SEC
    return token, exp


@audited("airflow", "mwaa_login")
def _fetch_mwaa_token() -> tuple[str, float]:
    env_name = (get_settings().airflow_mwaa_env_name or "").strip()
    try:
        login_token = _mwaa_client().create_web_login_token(Name=env_name)
    except Exception as exc:
        raise AirflowError(f"MWAA create_web_login_token failed: {exc}") from exc
    web_token = str((login_token or {}).get("WebToken") or "").strip()
    if not web_token:
        raise AirflowError("MWAA create_web_login_token missing WebToken")
    try:
        with _client(follow_redirects=True) as client:
            resp = client.post(_url(_MWAA_LOGIN_PATH), data={"token": web_token})
    except httpx.TimeoutException as exc:
        raise AirflowError("Airflow timeout") from exc
    except httpx.HTTPError as exc:
        raise AirflowError(f"Airflow unreachable: {exc}") from exc
    if resp.status_code >= 400:
        raise AirflowError(f"Airflow HTTP {resp.status_code}: {resp.text[:500]}")
    token = str(resp.cookies.get("_token") or "").strip()
    if not token:
        raise AirflowError("MWAA login response missing _token cookie")
    exp = _jwt_exp(token)
    if exp is None:
        exp = time.time() + _MWAA_SESSION_TTL_SEC
    return token, exp


def _fetch_token() -> tuple[str, float]:
    if _auth_mode() == _AUTH_MWAA:
        return _fetch_mwaa_token()
    return _fetch_password_token()


def _ensure_token(*, force: bool = False) -> str:
    global _TOKEN, _TOKEN_EXP, _TOKEN_KEY
    key = _token_key()
    now = time.time()
    with _TOKEN_LOCK:
        if (
            not force
            and _TOKEN
            and _TOKEN_KEY == key
            and now < (_TOKEN_EXP - _TOKEN_REFRESH_SKEW_SEC)
        ):
            return _TOKEN
        token, exp = _fetch_token()
        _TOKEN = token
        _TOKEN_EXP = exp
        _TOKEN_KEY = key
        return token


def _parse_body(resp: httpx.Response) -> Any:
    if not resp.content:
        return {}
    try:
        return resp.json()
    except ValueError:
        return {"raw": resp.text}


def request(method: str, path: str, *, auth: bool = True, **kwargs) -> Any:
    settings = get_settings()
    with component_call("airflow", method, path,
                        instance=settings.airflow_mwaa_env_name or settings.airflow_base_url) as event:
        event["component_detail_json"].update(
            environment_name=settings.airflow_mwaa_env_name or None,
            auth_mode=settings.airflow_auth or ("mwaa" if settings.airflow_mwaa_env_name else "password"),
            aws_region=settings.aws_region,
        )
        parts = path.split("/")
        from urllib.parse import unquote
        for key, marker in (("dag_id", "dags"), ("run_id", "dagRuns"), ("task_id", "taskInstances")):
            if marker in parts and parts.index(marker) + 1 < len(parts):
                event[key] = unquote(parts[parts.index(marker) + 1])
        if isinstance(kwargs.get("json"), dict) and "is_paused" in kwargs["json"]:
            event["request_summary_json"] = {"is_paused": kwargs["json"]["is_paused"]}
        return _request(method, path, auth=auth, audit_event=event, **kwargs)


def _request(method: str, path: str, *, auth: bool = True, audit_event: dict, **kwargs) -> Any:
    require_configured()
    headers = dict(kwargs.pop("headers", None) or {})
    retried = False
    while True:
        if auth:
            headers["Authorization"] = f"Bearer {_ensure_token(force=retried)}"
        try:
            with _client() as client:
                resp = client.request(method, _url(path), headers=headers, **kwargs)
        except httpx.TimeoutException as exc:
            raise AirflowError("Airflow timeout") from exc
        except httpx.HTTPError as exc:
            raise AirflowError(f"Airflow unreachable: {exc}") from exc
        if auth and resp.status_code == 401 and not retried:
            retried = True
            audit_event["retry_count"] = 1
            continue
        audit_event["status_code"] = str(resp.status_code)
        audit_event["external_request_id"] = resp.headers.get("x-request-id")
        if resp.status_code >= 400:
            raise AirflowError(f"Airflow HTTP {resp.status_code}: {resp.text[:500]}")
        result = _parse_body(resp)
        if isinstance(result, dict) and "is_paused" in result:
            audit_event["response_summary_json"] = {"is_paused": result["is_paused"]}
        return result


def probe() -> dict[str, Any]:
    health = request("GET", f"{_API_PREFIX}/monitor/health", auth=False)
    version = request("GET", f"{_API_PREFIX}/version", auth=False)
    _ensure_token()
    return {"ok": True, "health": health, "version": version}


def schema_run_hour(run: dict[str, Any]) -> str | None:
    """补跑优先用指定小时。定时运行按 StarHub interval_for 的分区时区取区间起点。"""
    conf = run.get("conf") or {}
    explicit = conf.get("schema_hour") or conf.get("partition_key") or conf.get("hour")
    if explicit:
        return str(explicit)
    for field in ("data_interval_start", "logical_date", "execution_date"):
        raw = run.get(field)
        if raw:
            try:
                start = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
            except ValueError:
                continue
            return partition_hour_key(start)
    return None


def list_dag_runs(dag_id: str, *, limit: int = 50) -> list[dict[str, Any]]:
    data = request(
        "GET",
        f"{_API_PREFIX}/dags/{quote(dag_id, safe='')}/dagRuns",
        params={"limit": limit, "order_by": _DAG_RUN_ORDER},
    )
    return list(data.get("dag_runs") or [])


def get_dag(dag_id: str, *, missing_ok: bool = False) -> dict[str, Any] | None:
    require_configured()
    try:
        return request(
            "GET",
            f"{_API_PREFIX}/dags/{quote(dag_id, safe='')}",
        )
    except AirflowError as exc:
        if missing_ok and "Airflow HTTP 404" in str(exc):
            return None
        raise


def get_dag_run(dag_id: str, run_id: str) -> dict[str, Any]:
    return request(
        "GET",
        f"{_API_PREFIX}/dags/{quote(dag_id, safe='')}/dagRuns/{quote(run_id, safe='')}",
    )


def list_task_instances(dag_id: str, run_id: str) -> list[dict[str, Any]]:
    data = request(
        "GET",
        f"{_API_PREFIX}/dags/{quote(dag_id, safe='')}/dagRuns/{quote(run_id, safe='')}/taskInstances",
    )
    return list(data.get("task_instances") or [])


def set_paused(dag_id: str, paused: bool) -> dict[str, Any]:
    return request(
        "PATCH",
        f"{_API_PREFIX}/dags/{quote(dag_id, safe='')}",
        params={"update_mask": ["is_paused"]},
        json={"is_paused": paused},
    )


def ops_url(dag_id: str, run_id: str | None = None) -> str | None:
    base = (get_settings().airflow_base_url or "").rstrip("/")
    if not base:
        return None
    dag_path = f"{base}/dags/{quote(dag_id, safe='')}"
    if run_id:
        return f"{dag_path}/runs/{quote(run_id, safe='')}"
    return dag_path
