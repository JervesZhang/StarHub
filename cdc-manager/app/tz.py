from __future__ import annotations

from datetime import datetime, timedelta, timezone, tzinfo
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from app.config import get_settings

_UTC = timezone.utc


def partition_tz_name() -> str:
    raw = (get_settings().partition_timezone or "").strip()
    if not raw:
        raise ValueError("PARTITION_TIMEZONE is empty")
    return raw


def partition_tz() -> tzinfo:
    name = partition_tz_name()
    if name.upper() == "UTC":
        return _UTC
    try:
        return ZoneInfo(name)
    except ZoneInfoNotFoundError as exc:
        raise ValueError(f"invalid PARTITION_TIMEZONE: {name!r}") from exc


def require_partition_tz() -> str:
    """启动时校验 IANA 名，返回配置原值。"""
    tz = partition_tz()
    key = getattr(tz, "key", None)
    return str(key) if key else partition_tz_name()


def now_utc_naive() -> datetime:
    return datetime.now(_UTC).replace(tzinfo=None)


def now_partition() -> datetime:
    return datetime.now(partition_tz())


def to_utc_naive(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt
    return dt.astimezone(_UTC).replace(tzinfo=None)


def partition_hour_key(ts: datetime | None = None) -> str:
    if ts is None:
        local = now_partition()
    elif ts.tzinfo is None:
        local = ts.replace(tzinfo=_UTC).astimezone(partition_tz())
    else:
        local = ts.astimezone(partition_tz())
    return local.strftime("%Y%m%d%H")


def previous_partition_hour_key() -> str:
    return (now_partition() - timedelta(hours=1)).strftime("%Y%m%d%H")


MAX_HOUR_SPAN = 168


def hour_key_range(start_key: str, end_key: str, *, max_hours: int = MAX_HOUR_SPAN) -> list[str]:
    """闭区间 [start_key, end_key] 的 yyyyMMddHH 列表（按墙钟小时递增，不受 DST 影响）。"""
    from app.validate import require_hour_key

    start_key = require_hour_key(start_key)
    end_key = require_hour_key(end_key)
    if start_key > end_key:
        raise ValueError("from_hour must be <= to_hour")
    cur = datetime(
        int(start_key[0:4]),
        int(start_key[4:6]),
        int(start_key[6:8]),
        int(start_key[8:10]),
    )
    end = datetime(
        int(end_key[0:4]),
        int(end_key[4:6]),
        int(end_key[6:8]),
        int(end_key[8:10]),
    )
    keys: list[str] = []
    while cur <= end:
        keys.append(cur.strftime("%Y%m%d%H"))
        if len(keys) > max_hours:
            raise ValueError(f"hour range exceeds {max_hours} hours")
        cur += timedelta(hours=1)
    return keys


def hour_start(biz_hour_key: str) -> datetime:
    try:
        return datetime(
            int(biz_hour_key[0:4]),
            int(biz_hour_key[4:6]),
            int(biz_hour_key[6:8]),
            int(biz_hour_key[8:10]),
            tzinfo=partition_tz(),
        )
    except (ValueError, IndexError, TypeError) as exc:
        raise ValueError(f"invalid biz_hour_key: {biz_hour_key!r}") from exc


def hour_end_epoch_ms(biz_hour_key: str) -> int:
    return int((hour_start(biz_hour_key) + timedelta(hours=1)).timestamp() * 1000)


def hour_end_utc_naive(biz_hour_key: str) -> datetime:
    return to_utc_naive(hour_start(biz_hour_key) + timedelta(hours=1))
