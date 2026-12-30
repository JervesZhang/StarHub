"""Kafka Connect REST 客户端。

官方：https://docs.confluent.io/platform/current/connect/references/restapi.html
"""

from __future__ import annotations

import threading
from typing import Any
from urllib.parse import quote, urlsplit

import httpx

from app.config import get_settings
from app.services.audit import component_call


class ConnectError(RuntimeError):
    def __init__(self, message: str, status_code: int | None = None, body: str = ""):
        super().__init__(message)
        self.status_code = status_code
        self.body = body


_client_lock = threading.Lock()
_http_client: httpx.Client | None = None
_client_base: str | None = None


def _client() -> httpx.Client:
    global _http_client, _client_base
    s = get_settings()
    base = s.kafka_connect_url.rstrip("/")
    with _client_lock:
        if _http_client is None or _client_base != base:
            if _http_client is not None:
                _http_client.close()
            _http_client = httpx.Client(base_url=base, timeout=s.connect_timeout_sec)
            _client_base = base
        return _http_client


def close_client() -> None:
    global _http_client, _client_base
    with _client_lock:
        if _http_client is not None:
            _http_client.close()
            _http_client = None
            _client_base = None


def _raise_for_status(resp: httpx.Response, action: str) -> None:
    if resp.is_success:
        return
    # 上游响应可包含配置值，禁止传入异常、审计或 HTTP 响应。
    raise ConnectError(f"{action} failed HTTP {resp.status_code}", status_code=resp.status_code)


def _request(method: str, url: str, action: str, **kwargs: Any) -> httpx.Response:
    from urllib.parse import unquote
    base = get_settings().kafka_connect_url.rstrip("/")
    endpoint = urlsplit(base)
    base = f"{endpoint.scheme}://{endpoint.netloc.rsplit('@', 1)[-1]}"
    with component_call("kafka_connect", method, url, instance=base) as event:
        parts = url.split("/")
        detail = {"cluster": base, "operation": action}
        if "connectors" in parts and parts.index("connectors") + 1 < len(parts):
            detail["connector_name"] = unquote(parts[parts.index("connectors") + 1])
        body = kwargs.get("json")
        if isinstance(body, dict):
            event["request_summary_json"] = {"config_fields": sorted(str(k) for k in body)}
        event["component_detail_json"].update(detail)
        return _request_audited(method, url, action, event, **kwargs)


def _request_audited(method: str, url: str, action: str, event: dict, **kwargs: Any) -> httpx.Response:
    missing_ok = kwargs.pop("_missing_ok", False)
    try:
        resp = _client().request(method, url, **kwargs)
    except httpx.TimeoutException:
        raise ConnectError(f"{action} timed out", status_code=504) from None
    except httpx.HTTPError:
        raise ConnectError(f"{action} transport failed", status_code=502) from None
    event["status_code"] = str(resp.status_code)
    event["external_request_id"] = resp.headers.get("x-request-id")
    if not (missing_ok and resp.status_code == 404):
        _raise_for_status(resp, action)
    return resp


def list_connectors() -> list[str]:
    resp = _request("GET", "/connectors", "list connectors")
    try:
        data = resp.json()
    except Exception:
        raise ConnectError("list connectors invalid JSON", status_code=502) from None
    return [str(x) for x in data] if isinstance(data, list) else []


def _mapping(value: Any) -> dict[str, Any]:
    return dict(value) if isinstance(value, dict) else {}


def _json_object(resp: httpx.Response, action: str) -> dict[str, Any]:
    try:
        data = resp.json()
    except Exception:
        raise ConnectError(f"{action} invalid JSON", status_code=502) from None
    if not isinstance(data, dict):
        raise ConnectError(f"{action} unexpected payload", status_code=502)
    return dict(data)


def get_config(name: str) -> dict[str, Any]:
    encoded = quote(name, safe="")
    resp = _request("GET", f"/connectors/{encoded}/config", f"get config {name}")
    return _json_object(resp, f"get config {name}")


def get_status(name: str) -> dict[str, Any]:
    encoded = quote(name, safe="")
    resp = _request("GET", f"/connectors/{encoded}/status", f"get status {name}")
    return _json_object(resp, f"get status {name}")


def get_offsets(name: str) -> dict[str, Any]:
    """Kafka 3.5.2+ / 3.6：GET /connectors/{name}/offsets，解码后的 Connect 位点。"""
    encoded = quote(name, safe="")
    resp = _request("GET", f"/connectors/{encoded}/offsets", f"get offsets {name}")
    return _json_object(resp, f"get offsets {name}")


def delete_offsets(name: str) -> None:
    """Kafka Connect 3.6+：DELETE /connectors/{name}/offsets，要求 connector 已 STOPPED。

    初始化轮次重建：stop → delete offsets → delete connector → create 冷启动快照。
    位点不清零则 initial_only 不会重新快照（等于把上一轮续跑下去）。
    """
    encoded = quote(name, safe="")
    _request("DELETE", f"/connectors/{encoded}/offsets", f"delete offsets {name}")


def create_connector(name: str, config: dict[str, Any]) -> dict[str, Any]:
    resp = _request(
        "POST",
        "/connectors",
        f"create {name}",
        json={"name": name, "config": stringify(config)},
    )
    return _json_object(resp, f"create {name}")


def put_config(name: str, config: dict[str, Any]) -> dict[str, Any]:
    encoded = quote(name, safe="")
    resp = _request(
        "PUT",
        f"/connectors/{encoded}/config",
        f"put config {name}",
        json=stringify(config),
    )
    return _json_object(resp, f"put config {name}")


def delete_connector(name: str) -> None:
    encoded = quote(name, safe="")
    _request("DELETE", f"/connectors/{encoded}", f"delete {name}", _missing_ok=True)


def pause(name: str) -> None:
    encoded = quote(name, safe="")
    _request("PUT", f"/connectors/{encoded}/pause", f"pause {name}")


def resume(name: str) -> None:
    encoded = quote(name, safe="")
    _request("PUT", f"/connectors/{encoded}/resume", f"resume {name}")


def stop(name: str) -> None:
    encoded = quote(name, safe="")
    timeout = max(get_settings().connect_timeout_sec, get_settings().connect_stop_timeout_sec)
    _request("PUT", f"/connectors/{encoded}/stop", f"stop {name}", timeout=timeout)


def restart(name: str, *, include_tasks: bool = True, only_failed: bool = False) -> None:
    encoded = quote(name, safe="")
    _request(
        "POST",
        f"/connectors/{encoded}/restart",
        f"restart {name}",
        params={
            "includeTasks": str(include_tasks).lower(),
            "onlyFailed": str(only_failed).lower(),
        },
    )


def stringify(config: dict[str, Any]) -> dict[str, str]:
    """Connect REST 要求 config 值为字符串。"""
    return {str(k): str(v) for k, v in config.items() if v is not None}


def _non_running_tasks(tasks: Any) -> list[str]:
    """非 RUNNING 的 task 描述（task 结构非法也计入，避免漏报）。"""
    if not isinstance(tasks, list):
        return []
    notes: list[str] = []
    for t in tasks:
        state = str(t.get("state") or "") if isinstance(t, dict) else ""
        if state.upper() == "RUNNING":
            continue
        tid = t.get("id") if isinstance(t, dict) else None
        notes.append(f"task {tid}={state or 'invalid'}")
    return notes


def is_healthy(status: dict[str, Any]) -> tuple[bool, str]:
    """connector.state=RUNNING 且全部 task RUNNING。"""
    connector = _mapping(status.get("connector"))
    state = str(connector.get("state") or "")
    if state.upper() != "RUNNING":
        return False, f"connector.state={state or 'missing'}"
    tasks = status.get("tasks")
    if not isinstance(tasks, list) or not tasks:
        return False, "no tasks"
    failed = _non_running_tasks(tasks)
    if failed:
        return False, "; ".join(failed)
    return True, "RUNNING"
