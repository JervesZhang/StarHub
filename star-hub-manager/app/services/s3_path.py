"""S3 接入路径解析：CDC / JDBC / API / Crawler。"""

from __future__ import annotations

import re
from typing import Any

_HOUR = re.compile(r"^(?:hr=)?(\d{10})$")
_DAY = re.compile(r"^(\d{8})$")
_MONTH = re.compile(r"^(\d{6})$")
_LOAD = {"incr": "incr", "inc": "incr", "full": "full"}


def _parts(path: str) -> list[str]:
    raw = (path or "").strip().strip("/")
    if not raw:
        raise ValueError("path is empty")
    return [p for p in raw.split("/") if p]


def infer_frequency(sample: str | None) -> str | None:
    if not sample:
        return None
    token = sample.strip().strip("/")
    if token.startswith("hr="):
        token = token[3:]
    if _HOUR.match(token) or (token.isdigit() and len(token) == 10):
        return "hourly"
    if token.isdigit() and len(token) == 8:
        return "daily"
    if token.isdigit() and len(token) == 6:
        return "monthly"
    return None


def parse_s3_path(path: str) -> dict[str, Any]:
    """校验路径规范，返回源类型、维度、load_mode、建议频率与不含分区的保存路径。"""
    parts = _parts(path)
    if "data_integration" not in parts:
        raise ValueError("path must contain data_integration")
    idx = parts.index("data_integration")
    rest = parts[idx + 1 :]
    if not rest:
        raise ValueError("path missing source type")
    kind = rest[0]
    freq = None
    load_mode = None
    saved = parts[:]

    def _strip_partition(seq: list[str]) -> tuple[list[str], str | None]:
        if not seq:
            return seq, None
        last = seq[-1]
        inferred = infer_frequency(last)
        if inferred:
            return seq[:-1], inferred
        return seq, None

    if kind == "cdc":
        # workspace/data_integration/cdc/<instance>/<schema>/<topic>[/hr=...]
        body, freq = _strip_partition(rest)
        if len(body) < 4:
            raise ValueError("cdc path must be data_integration/cdc/<instance>/<schema>/<topic>")
        instance, schema, topic = body[1], body[2], body[3]
        table = topic.split(".")[-1]
        saved_body = body[:4]
        saved = parts[: idx + 1] + saved_body
        return {
            "ingest_type": "cdc",
            "source_type": "cdc",
            "instance": instance,
            "schema": schema,
            "topic": topic,
            "table": table,
            "load_mode": None,
            "suggested_frequency": freq or "hourly",
            "path": "/".join(saved) + "/",
        }

    if kind == "jdbc":
        body, freq = _strip_partition(rest)
        # jdbc/<instance>/<schema>/<table>/<incr|full>
        if len(body) < 5:
            raise ValueError("jdbc path must include instance/schema/table/incr|full")
        load_mode = _LOAD.get(body[4])
        if load_mode is None:
            raise ValueError("jdbc path load_mode must be incr|full")
        saved = parts[: idx + 1] + body[:5]
        return {
            "ingest_type": "jdbc",
            "source_type": "jdbc",
            "instance": body[1],
            "schema": body[2],
            "table": body[3],
            "load_mode": load_mode,
            "suggested_frequency": freq,
            "path": "/".join(saved) + "/",
        }

    if kind in ("api", "crawler"):
        body, freq = _strip_partition(rest)
        # api|crawler/<collect_method>/<source_name>/<module>/<table>/<incr|full>
        if len(body) < 6:
            raise ValueError("api/crawler path must include collect_method/source_name/module/table/incr|full")
        load_mode = _LOAD.get(body[5])
        if load_mode is None:
            raise ValueError("api/crawler path load_mode must be incr|full")
        saved = parts[: idx + 1] + body[:6]
        return {
            "ingest_type": "api",
            "source_type": kind,
            "collect_method": body[1],
            "source_name": body[2],
            "module": body[3],
            "table": body[4],
            "load_mode": load_mode,
            "suggested_frequency": freq,
            "path": "/".join(saved) + "/",
        }

    raise ValueError(f"unsupported path type: {kind}")


def cdc_data_prefix(workspace: str, instance: str, schema: str, topic: str) -> str:
    ws = (workspace or "").strip().strip("/")
    return f"{ws}/data_integration/cdc/{instance}/{schema}/{topic}/"


def cdc_schema_prefix(workspace: str, instance: str) -> str:
    ws = (workspace or "").strip().strip("/")
    return f"{ws}/data_integration/cdc/schema_changes/cdc.{instance}/"


def done_key(prefix: str, partition_key: str, *, hourly: bool = True) -> str:
    part = f"hr={partition_key}" if hourly and not str(partition_key).startswith("hr=") else partition_key
    base = prefix if prefix.endswith("/") else prefix + "/"
    return f"{base}{part}/done.json"
