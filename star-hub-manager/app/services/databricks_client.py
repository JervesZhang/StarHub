"""Databricks Unity Catalog / SQL Warehouse 查询。"""

from __future__ import annotations

import logging
from typing import Any

import httpx

from app.config import get_settings
from app.exceptions import DatabricksError, DependencyNotConfigured
from app.services.audit import component_call, sql_summary

LOG = logging.getLogger("star-hub-manager.databricks")


def warehouse_configured(engine: dict[str, Any] | None = None) -> bool:
    s = get_settings()
    if engine and engine.get("workspace_url") and engine.get("warehouse_id") and engine.get("token"):
        return True
    return bool(s.databricks_host and s.databricks_token and (s.databricks_http_path or s.databricks_catalog))


def require_warehouse(engine: dict[str, Any] | None = None) -> None:
    if not warehouse_configured(engine):
        raise DependencyNotConfigured("Databricks / SQL engine is not configured")


def _host_token(engine: dict[str, Any] | None = None) -> tuple[str, str, str]:
    s = get_settings()
    if engine and engine.get("workspace_url") and engine.get("token"):
        host = str(engine["workspace_url"]).rstrip("/")
        token = str(engine["token"])
        warehouse = str(engine.get("warehouse_id") or "")
        return host, token, warehouse
    host = (s.databricks_host or "").rstrip("/")
    token = s.databricks_token or ""
    path = s.databricks_http_path or ""
    warehouse = path.rsplit("/", 1)[-1] if path else ""
    if not host or not token:
        raise DependencyNotConfigured("Databricks is not configured")
    return host, token, warehouse


def execute_sql(sql: str, engine: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    with component_call("databricks", "execute_sql", "sql/statements", summary=sql_summary(sql)) as event:
        return _execute_sql(sql, engine, event)


def _execute_sql(sql: str, engine: dict[str, Any] | None, event: dict) -> list[dict[str, Any]]:
    """通过 Databricks SQL Statement API 执行只读 SQL。"""
    host, token, warehouse = _host_token(engine)
    event["component_instance"] = host
    event["component_detail_json"].update(workspace=host, warehouse_id=warehouse,
                                         identity_type="configured_token")
    if not warehouse:
        raise DependencyNotConfigured("Databricks warehouse id is not configured")
    url = f"{host}/api/2.0/sql/statements"
    try:
        with httpx.Client(timeout=60.0) as client:
            resp = client.post(
                url,
                headers={"Authorization": f"Bearer {token}"},
                json={
                    "warehouse_id": warehouse,
                    "statement": sql,
                    "wait_timeout": "50s",
                    "on_wait_timeout": "CANCEL",
                },
            )
    except httpx.TimeoutException as exc:
        raise DatabricksError("Databricks timeout") from exc
    except httpx.HTTPError as exc:
        raise DatabricksError(f"Databricks unreachable: {exc}") from exc
    event["status_code"] = str(resp.status_code)
    if resp.status_code >= 400:
        raise DatabricksError(f"Databricks HTTP {resp.status_code}: {resp.text[:500]}")
    payload = resp.json()
    event["external_request_id"] = payload.get("statement_id")
    event["component_detail_json"]["statement_id"] = payload.get("statement_id")
    status = ((payload.get("status") or {}).get("state") or "").upper()
    if status not in ("SUCCEEDED", "SUCCESS"):
        raise DatabricksError(f"Databricks statement {status}: {payload.get('status')}")
    manifest = payload.get("manifest") or {}
    cols = [c.get("name") for c in (manifest.get("schema") or {}).get("columns") or []]
    data = ((payload.get("result") or {}).get("data_array")) or []
    rows: list[dict[str, Any]] = []
    for item in data:
        rows.append({cols[i]: item[i] if i < len(item) else None for i in range(len(cols))})
    return rows


def describe_table(catalog: str, schema: str, table: str, engine: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    ident = f"`{catalog}`.`{schema}`.`{table}`"
    return execute_sql(f"DESCRIBE TABLE {ident}", engine=engine)


def table_exists(catalog: str, schema: str, table: str, engine: dict[str, Any] | None = None) -> bool:
    rows = execute_sql(
        "SELECT table_name FROM system.information_schema.tables "
        f"WHERE table_catalog = '{catalog}' AND table_schema = '{schema}' "
        f"AND table_name = '{table}'",
        engine=engine,
    )
    return bool(rows)


def probe(engine: dict[str, Any] | None = None) -> dict[str, Any]:
    execute_sql("SELECT 1 AS ok", engine=engine)
    return {"ok": True}
