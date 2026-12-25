"""Airflow REST 客户端。未配置时查询运行返回 503。"""

from __future__ import annotations

import logging
from typing import Any
from urllib.parse import quote

import httpx

from app.config import get_settings
from app.exceptions import AirflowError, DependencyNotConfigured

LOG = logging.getLogger("star-hub-manager.airflow")


def configured() -> bool:
    return bool((get_settings().airflow_base_url or "").strip())


def require_configured() -> None:
    if not configured():
        raise DependencyNotConfigured("Airflow is not configured")


def _auth() -> tuple[str, str] | None:
    s = get_settings()
    if s.airflow_username:
        return (s.airflow_username, s.airflow_password)
    return None


def _url(path: str) -> str:
    base = get_settings().airflow_base_url.rstrip("/")
    return f"{base}{path}"


def request(method: str, path: str, **kwargs) -> Any:
    require_configured()
    timeout = get_settings().airflow_timeout_sec
    try:
        with httpx.Client(timeout=timeout, auth=_auth()) as client:
            resp = client.request(method, _url(path), **kwargs)
    except httpx.TimeoutException as exc:
        raise AirflowError("Airflow timeout") from exc
    except httpx.HTTPError as exc:
        raise AirflowError(f"Airflow unreachable: {exc}") from exc
    if resp.status_code >= 400:
        raise AirflowError(f"Airflow HTTP {resp.status_code}: {resp.text[:500]}")
    if not resp.content:
        return {}
    try:
        return resp.json()
    except ValueError:
        return {"raw": resp.text}


def probe() -> dict[str, Any]:
    data = request("GET", "/api/v1/health")
    return {"ok": True, "health": data}


def list_dag_runs(dag_id: str, *, limit: int = 50) -> list[dict[str, Any]]:
    data = request(
        "GET",
        f"/api/v1/dags/{quote(dag_id, safe='')}/dagRuns",
        params={"limit": limit, "order_by": "-execution_date"},
    )
    return list(data.get("dag_runs") or [])


def get_dag_run(dag_id: str, run_id: str) -> dict[str, Any]:
    return request(
        "GET",
        f"/api/v1/dags/{quote(dag_id, safe='')}/dagRuns/{quote(run_id, safe='')}",
    )


def list_task_instances(dag_id: str, run_id: str) -> list[dict[str, Any]]:
    data = request(
        "GET",
        f"/api/v1/dags/{quote(dag_id, safe='')}/dagRuns/{quote(run_id, safe='')}/taskInstances",
    )
    return list(data.get("task_instances") or [])


def trigger_dag(dag_id: str, conf: dict[str, Any] | None = None) -> dict[str, Any]:
    return request(
        "POST",
        f"/api/v1/dags/{quote(dag_id, safe='')}/dagRuns",
        json={"conf": conf or {}},
    )


def set_paused(dag_id: str, paused: bool) -> dict[str, Any]:
    return request(
        "PATCH",
        f"/api/v1/dags/{quote(dag_id, safe='')}",
        json={"is_paused": paused},
    )


def ops_url(dag_id: str, run_id: str | None = None) -> str | None:
    base = (get_settings().airflow_base_url or "").rstrip("/")
    if not base:
        return None
    if run_id:
        return f"{base}/dags/{quote(dag_id, safe='')}/grid?dag_run_id={quote(run_id, safe='')}"
    return f"{base}/dags/{quote(dag_id, safe='')}/grid"
