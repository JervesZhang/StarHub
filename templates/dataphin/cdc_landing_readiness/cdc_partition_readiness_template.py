#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Dataphin 代码任务：cdc_partition_readiness_{instance}_{schema}

ODS 加载后回写 Signal③：POST cdc-manager finalize。
ODS 行数与 loaded_at 由控制面读 MySQL cdc_load_record，不再 COUNT/MAX 仓内表。
不直连 Kafka Connect。小时键与 PARTITION_TIMEZONE 一致。
表清单以控制面 enabled 表为准；SRC_TABLES 若提供则必须与之一致。
"""

from __future__ import annotations

import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime

IDENT_RE = re.compile(r"^[A-Za-z0-9_]+$")
BIZDATE_RE = re.compile(r"^\d{8}$")


def _require_ident(value: str, name: str) -> str:
    if not IDENT_RE.match(value or ""):
        raise ValueError(f"invalid identifier {name}: {value!r}")
    return value


def _require_bizdate(value: str) -> str:
    if not BIZDATE_RE.match(value or ""):
        raise ValueError(f"illegal bizdate (expect yyyyMMdd): {value!r}")
    try:
        datetime.strptime(value, "%Y%m%d")
    except ValueError as exc:
        raise ValueError(f"illegal bizdate (invalid calendar day): {value!r}") from exc
    return value


def _is_unreplaced(value: str) -> bool:
    s = (value or "").strip()
    return len(s) >= 4 and s[:2] == "@@" and s[2] == "{" and s[-1] == "}"


def _env_fallback(name: str) -> str | None:
    for key in (name, name.upper(), name.lower()):
        env_v = os.environ.get(key)
        if env_v is not None and str(env_v).strip():
            return str(env_v).strip()
    return None


def _resolve(name: str, placeholder: str, *, required: bool = True, default: str = "") -> str:
    v = (placeholder or "").strip()
    if not _is_unreplaced(v):
        return v
    env_v = _env_fallback(name)
    if env_v is not None:
        return env_v
    if not required:
        return default
    raise ValueError(f"模板变量未替换: {name}")


def _parse_tables(raw: str) -> list[str]:
    if not raw:
        return []
    if raw.startswith("["):
        data = json.loads(raw)
        return [str(t).strip() for t in data if str(t).strip()]
    return [t.strip() for t in raw.split(",") if t.strip()]


def _http_json(url: str, payload: dict | None, timeout: int, method: str = "POST") -> dict:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8")
            return json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")[:500]
        raise RuntimeError(f"HTTP {exc.code} {url}: {detail}") from exc


def _http_get(url: str, timeout: int) -> dict:
    return _http_json(url, None, timeout, method="GET")


def main() -> int:
    base = _resolve("cdc_manager_url", """@@{cdc_manager_url}""").rstrip("/")
    instance = _require_ident(_resolve("src_instance", """@@{src_instance}"""), "src_instance")
    schema = _require_ident(_resolve("src_schema", """@@{src_schema}"""), "src_schema")
    tables = [
        _require_ident(t, "src_tables")
        for t in _parse_tables(_resolve("src_tables", """@@{src_tables}""", required=False, default=""))
    ]
    bizdate = _require_bizdate(_resolve("bizdate", """@@{bizdate}"""))
    bizhour = _resolve("bizhour", """@@{bizhour}""")
    timeout = int(_resolve("http_timeout_sec", """@@{http_timeout_sec}""", required=False, default="30"))
    hour = int(bizhour)
    if hour < 0 or hour > 23:
        raise ValueError(f"bizhour out of range: {bizhour!r}")
    biz_hour_key = f"{bizdate}{hour:02d}"

    qs = urllib.parse.urlencode(
        {
            "instance": instance,
            "schema": schema,
            "biz_hour_key": biz_hour_key,
        }
    )
    get_url = f"{base}/api/v1/status/readiness?{qs}"
    payload = _http_get(get_url, timeout)
    missing = payload.get("missing_tables") or []
    items = payload.get("items") or []
    enabled = sorted(
        {
            *(str(x.get("src_table") or "") for x in items if x.get("src_table")),
            *(str(m).rsplit(".", 1)[-1] for m in missing if str(m).strip()),
        }
    )
    enabled = [t for t in enabled if t]
    if tables:
        if sorted(tables) != enabled:
            raise RuntimeError(
                f"src_tables mismatch control plane enabled list: "
                f"param={tables} enabled={enabled}"
            )
        targets = tables
    else:
        targets = enabled
    if not targets:
        raise ValueError("no enabled tables to finalize")

    if missing:
        eval_qs = urllib.parse.urlencode(
            {
                "instance": instance,
                "schema": schema,
                "biz_hour_key": biz_hour_key,
            }
        )
        eval_url = f"{base}/api/v1/status/readiness/evaluate?{eval_qs}"
        print(f"[cdc_partition_readiness] POST {eval_url}")
        _http_json(eval_url, None, timeout, method="POST")

    failed = []
    for table in targets:
        url = (
            f"{base}/api/v1/status/readiness/"
            f"{instance}/{schema}/{table}/{biz_hour_key}/finalize"
        )
        print(f"[cdc_partition_readiness] POST {url}")
        try:
            resp = _http_json(url, {"ods_consumed": True}, timeout)
            print(json.dumps(resp, ensure_ascii=False)[:800])
            if not resp.get("is_ready"):
                failed.append(table)
        except Exception as exc:  # noqa: BLE001
            print(f"[cdc_partition_readiness] {table} failed: {exc}", file=sys.stderr)
            failed.append(table)
    if failed:
        print(f"[cdc_partition_readiness] not ready: {failed}", file=sys.stderr)
        return 1
    print("[cdc_partition_readiness] PARTITION_READY=1")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"[cdc_partition_readiness] failed: {exc}", file=sys.stderr)
        sys.exit(1)
