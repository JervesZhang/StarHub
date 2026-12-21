from __future__ import annotations

from datetime import date
import logging
from typing import Any, Mapping, Sequence

from app.config import get_settings
from app.models import CdcPartitionReadiness
from app.services.starrocks import executemany, readiness_sync_enabled

LOG = logging.getLogger("cdc-manager.starrocks")

_READINESS_SQL = """
INSERT INTO ods_cdc_partition_readiness (
    src_instance, src_schema, src_table, biz_hour_key,
    partition_dt, partition_hr,
    connector_healthy, consumer_progressed, group_stable, watermark_passed,
    quiet_window_passed, quiet_window_sec,
    landing_ready, landing_ready_at,
    last_stg_ingest_ts, last_ods_ingest_ts,
    stg_row_count, ods_row_count,
    ods_consumed, is_ready, ready_at, check_ts, check_count, notes,
    last_oss_modified_ts, oss_object_count
) VALUES (
    %s,%s,%s,%s,
    %s, %s,
    %s,%s,%s,%s,
    %s,%s,
    %s,%s,
    %s,%s,
    %s,%s,
    %s,%s,%s,%s,%s,%s,
    %s,%s
)
"""


def _g(row: CdcPartitionReadiness | Mapping[str, Any], key: str) -> Any:
    if isinstance(row, Mapping):
        return row.get(key)
    return getattr(row, key, None)


def _readiness_params(row: CdcPartitionReadiness | Mapping[str, Any]) -> tuple:
    hour_key = str(_g(row, "biz_hour_key") or "")
    part_dt = _g(row, "partition_dt")
    part_hr = _g(row, "partition_hr")
    if part_dt is None and len(hour_key) >= 8:
        part_dt = date(int(hour_key[:4]), int(hour_key[4:6]), int(hour_key[6:8]))
    elif isinstance(part_dt, str):
        part_dt = date.fromisoformat(part_dt[:10])
    if not part_hr:
        part_hr = hour_key[8:10] if len(hour_key) >= 10 else None
    quiet_sec = _g(row, "quiet_window_sec")
    if quiet_sec is None:
        quiet_sec = get_settings().quiet_window_sec
    return (
        _g(row, "src_instance"),
        _g(row, "src_schema"),
        _g(row, "src_table"),
        hour_key,
        part_dt,
        part_hr,
        _g(row, "connector_healthy"),
        _g(row, "consumer_progressed"),
        _g(row, "group_stable"),
        _g(row, "watermark_passed"),
        _g(row, "quiet_window_passed"),
        quiet_sec,
        _g(row, "landing_ready"),
        _g(row, "landing_ready_at"),
        _g(row, "last_stg_ingest_ts"),
        _g(row, "last_ods_ingest_ts"),
        _g(row, "stg_row_count"),
        _g(row, "ods_row_count"),
        _g(row, "ods_consumed"),
        _g(row, "is_ready"),
        _g(row, "ready_at"),
        _g(row, "check_ts"),
        _g(row, "check_count"),
        _g(row, "notes"),
        _g(row, "last_oss_modified_ts"),
        _g(row, "oss_object_count"),
    )


def sync_readiness_batch(
    rows: Sequence[CdcPartitionReadiness | Mapping[str, Any]],
) -> None:
    if not rows or not readiness_sync_enabled():
        return
    params = [_readiness_params(r) for r in rows]
    try:
        executemany(_READINESS_SQL, params)
    except Exception:
        LOG.exception("starrocks sync readiness failed count=%s", len(rows))
