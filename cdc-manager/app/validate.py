from __future__ import annotations

import re
from datetime import datetime

_IDENT_RE = re.compile(r"^[A-Za-z0-9_]+$")
_HOUR_KEY_RE = re.compile(r"^\d{10}$")
_MYSQL_NAME_MAX = 64


def require_ident(value: str, field: str) -> str:
    if not value or not _IDENT_RE.match(value):
        raise ValueError(f"invalid {field}: {value!r}")
    return value


def require_mysql_name(value: str, field: str) -> str:
    """源库表名（information_schema 绑定参数）。允许连字符，如 events_2024-11-28。"""
    name = (value or "").strip()
    if (
        not name
        or len(name) > _MYSQL_NAME_MAX
        or "\x00" in name
        or "`" in name
    ):
        raise ValueError(f"invalid {field}: {value!r}")
    return name


def require_hour_key(value: str) -> str:
    if not value or not _HOUR_KEY_RE.match(value):
        raise ValueError(f"invalid biz_hour_key: {value!r}")
    try:
        datetime(
            int(value[0:4]),
            int(value[4:6]),
            int(value[6:8]),
            int(value[8:10]),
        )
    except ValueError as exc:
        raise ValueError(f"invalid biz_hour_key: {value!r}") from exc
    return value


def resolve_hour_span(
    biz_hour_key: str | None,
    from_hour: str | None,
    to_hour: str | None,
    *,
    required: bool = False,
) -> list[str]:
    """biz_hour_key 与 from_hour/to_hour 互斥。返回闭区间小时 key 列表。"""
    from app.tz import hour_key_range

    has_span = bool(from_hour or to_hour)
    if biz_hour_key and has_span:
        raise ValueError("biz_hour_key cannot be combined with from_hour/to_hour")
    if has_span:
        start = from_hour or to_hour
        end = to_hour or from_hour
        return hour_key_range(start, end)
    if biz_hour_key:
        return [require_hour_key(biz_hour_key)]
    if required:
        raise ValueError("biz_hour_key or from_hour/to_hour is required")
    return []


def unique_idents(values: list[str], field: str) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for raw in values:
        name = require_ident(str(raw).strip(), field)
        if name in seen:
            continue
        seen.add(name)
        out.append(name)
    if not out:
        raise ValueError(f"{field} is empty")
    return out
