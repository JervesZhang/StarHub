#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Dataphin 代码任务：cdc_landing_readiness_{instance}_{schema}

只查询 cdc-manager 就绪 API，不直连 Kafka Connect。
默认仅确认 API 可达并打印各表 LANDING_READY 快照；未就绪表由 `cdc_ods_load`
按表轮询 `cdc_partition_readiness.landing_ready` 后落仓。
若仍要整库闸门（全表就绪才放行 ODS），设 `require_all_landing_ready=true`。

时区：bizdate+bizhour 与 cdc-manager PARTITION_TIMEZONE、OSS hr= 同一 IANA 时区。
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


def _http_get(url: str, timeout: int) -> dict:
    req = urllib.request.Request(url, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8")
            return json.loads(body)
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")[:500]
        raise RuntimeError(f"HTTP {exc.code} {url}: {detail}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"connect {url}: {exc}") from exc


def main() -> int:
    base = _resolve("cdc_manager_url", """@@{cdc_manager_url}""").rstrip("/")
    instance = _require_ident(_resolve("src_instance", """@@{src_instance}"""), "src_instance")
    schema = _require_ident(_resolve("src_schema", """@@{src_schema}"""), "src_schema")
    bizdate = _require_bizdate(_resolve("bizdate", """@@{bizdate}"""))
    bizhour = _resolve("bizhour", """@@{bizhour}""")
    timeout = int(_resolve("http_timeout_sec", """@@{http_timeout_sec}""", required=False, default="30"))
    require_all_raw = _resolve(
        "require_all_landing_ready",
        """@@{require_all_landing_ready}""",
        required=False,
        default="false",
    )
    require_all = require_all_raw.strip().lower() in ("true", "1", "yes", "y")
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
    url = f"{base}/api/v1/status/readiness?{qs}"
    payload = _http_get(url, timeout)
    print(
        f"[cdc_landing_readiness] GET {url} timezone={payload.get('partition_timezone')}"
    )
    items = payload.get("items") or []
    all_landing = bool(payload.get("all_landing_ready"))
    print(json.dumps(payload, ensure_ascii=False, indent=2)[:4000])
    missing = payload.get("missing_tables") or []
    not_ready = [x.get("src_table") for x in items if not x.get("landing_ready")]
    if missing:
        print(
            f"[cdc_landing_readiness] enabled tables without readiness rows={missing}",
            file=sys.stderr,
        )
    if not_ready:
        print(
            f"[cdc_landing_readiness] landing not ready tables={not_ready}",
            file=sys.stderr,
        )
    if require_all:
        if not items:
            print("[cdc_landing_readiness] no readiness rows; not ready", file=sys.stderr)
            return 1
        if missing or not all_landing:
            print(
                "[cdc_landing_readiness] require_all_landing_ready=true; gate failed",
                file=sys.stderr,
            )
            return 1
        print("[cdc_landing_readiness] LANDING_READY=1")
        return 0
    if all_landing and not missing:
        print("[cdc_landing_readiness] LANDING_READY=1")
    else:
        print(
            "[cdc_landing_readiness] partial/none ready; cdc_ods_load will poll landing_ready"
        )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"[cdc_landing_readiness] failed: {exc}", file=sys.stderr)
        sys.exit(1)
