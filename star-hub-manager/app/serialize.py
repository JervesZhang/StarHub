from datetime import datetime, timezone
from typing import Any

from app.models import (
    CdcConnector,
    CdcConnectorStatus,
    CdcConnectorTemplate,
    CdcDwdTable,
    CdcInstance,
    CdcLoadRecord,
    CdcPartitionReadiness,
    CdcSchema,
    CdcTable,
)
from app.redact import redact_config
from app.services.cache import (
    CachedConnector,
    CachedInstance,
    CachedSchema,
    CachedStatus,
    CachedTable,
)
from app.services.connector_ops import actions_for, operational_state
from app.templating import SYSTEM_TEMPLATE_NAMES, topic_prefix
from app.tz import partition_tz, partition_tz_name

# 就绪 notes 标记（readiness 写入、此处解析；放本模块避免与 onboard_tasks 循环导入）。
# 初始化 connector 运行中且启动时间不晚于该小时结束：门闸挡住就绪。
INIT_HOLD_NOTE = "init_snapshot_in_progress"
# 增量 connector 尚未越过该小时 :05 源库 binlog 水位（Signal① 3.1 未成立）。
BINLOG_NOTE = "binlog_not_caught_up"


def parse_utc_naive(value: str | None) -> datetime | None:
    if not value:
        return None
    raw = value.replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise ValueError(f"invalid datetime: {value}") from exc
    if dt.tzinfo is None:
        raise ValueError(f"datetime must include timezone: {value}")
    return dt.astimezone(timezone.utc).replace(tzinfo=None)


def require_ts_order(start: datetime | None, end: datetime | None) -> None:
    if start is not None and end is not None and start > end:
        raise ValueError("from must be <= to")


def dt_iso(value: datetime | None) -> str | None:
    """库内 UTC 时间（naive 视为 UTC）→ PARTITION_TIMEZONE 分区时区的 ISO8601（带偏移量）。

    统一在出参处做时区转换，前端可直接展示，无需再按 UTC 重新对齐。
    """
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(partition_tz()).isoformat()


def instance_out(row: CdcInstance | CachedInstance) -> dict[str, Any]:
    return {
        "name": row.name,
        "topic_prefix": topic_prefix(row.name),
        "db_host": row.db_host,
        "db_port": row.db_port,
        "db_user": row.db_user,
        "instance_source_server_id": getattr(row, "instance_source_server_id", None),
        "created_by": getattr(row, "created_by", "") or "",
        "updated_by": getattr(row, "updated_by", "") or "",
        "created_at": dt_iso(row.created_at),
        "updated_at": dt_iso(row.updated_at),
    }


def schema_out(row: CdcSchema | CachedSchema) -> dict[str, Any]:
    return {
        "instance_name": row.instance_name,
        "schema_name": row.schema_name,
        "server_id": row.server_id,
        "init_server_id": getattr(row, "init_server_id", None),
        "source_connector_mode": getattr(row, "source_connector_mode", "schema") or "schema",
        "enabled": bool(row.enabled),
        "created_by": getattr(row, "created_by", "") or "",
        "updated_by": getattr(row, "updated_by", "") or "",
        "created_at": dt_iso(row.created_at),
        "updated_at": dt_iso(row.updated_at),
    }


def table_out(row: CdcTable | CachedTable) -> dict[str, Any]:
    return {
        "instance_name": row.instance_name,
        "schema_name": row.schema_name,
        "table_name": row.table_name,
        "enabled": bool(row.enabled),
        "created_at": dt_iso(row.created_at),
        "updated_at": dt_iso(row.updated_at),
    }


def dwd_table_out(row: CdcDwdTable) -> dict[str, Any]:
    return {
        "src_instance": row.src_instance,
        "src_schema": row.src_schema,
        "src_table": row.src_table,
        "table_mode": row.table_mode,
        "business_db": row.business_db,
        "pk_columns": list(row.pk_columns or []),
        "track_columns": list(row.track_columns or []),
        "partition_live_number": row.partition_live_number,
        "enabled": bool(row.enabled),
        "created_by": row.created_by or "",
        "updated_by": row.updated_by or "",
        "created_at": dt_iso(row.created_at),
        "updated_at": dt_iso(row.updated_at),
        "last_evolved_at": dt_iso(row.last_evolved_at),
    }


def connector_out(row: CdcConnector, status: CdcConnectorStatus | None = None) -> dict[str, Any]:
    out = {
        "name": row.name,
        "role": row.role,
        "instance_name": row.instance_name,
        "schema_name": row.schema_name,
        "desired_state": row.desired_state,
        "config": redact_config(row.config_json),
        "created_at": dt_iso(row.created_at),
        "updated_at": dt_iso(row.updated_at),
    }
    if status is not None:
        out["status"] = connector_status_out(status, role=row.role)
    return out


def template_out(row: CdcConnectorTemplate) -> dict[str, Any]:
    return {
        "name": row.name,
        "role": row.role,
        "name_pattern": row.name_pattern,
        "config": redact_config(row.config_json),
        "remark": row.remark or "",
        "system": row.name in SYSTEM_TEMPLATE_NAMES,
        "created_by": row.created_by or "",
        "updated_by": row.updated_by or "",
        "created_at": dt_iso(row.created_at),
        "updated_at": dt_iso(row.updated_at),
    }


def connector_status_out(row: CdcConnectorStatus, *, role: str | None = None) -> dict[str, Any]:
    state = operational_state(row.connector_state, bool(row.healthy), row.tasks_json)
    return {
        "connector_name": row.connector_name,
        "connector_state": row.connector_state,
        "healthy": bool(row.healthy),
        "tasks": row.tasks_json,
        "worker_id": row.worker_id,
        "error_trace": row.error_trace,
        "http_error": row.http_error,
        "checked_at": dt_iso(row.checked_at),
        "operational_state": state,
        "allowed_actions": actions_for(state, role),
    }


def cached_status_out(
    row: CachedStatus, *, include_tasks: bool = True, role: str | None = None
) -> dict[str, Any]:
    state = operational_state(row.connector_state, bool(row.healthy), row.tasks_json)
    out = {
        "connector_name": row.connector_name,
        "connector_state": row.connector_state,
        "healthy": bool(row.healthy),
        "worker_id": row.worker_id,
        "error_trace": row.error_trace,
        "http_error": row.http_error,
        "checked_at": dt_iso(row.checked_at),
        "operational_state": state,
        "allowed_actions": actions_for(state, role),
    }
    if include_tasks:
        out["tasks"] = row.tasks_json
    return out


def cached_connector_out(
    row: CachedConnector,
    status: CachedStatus | None = None,
    *,
    include_config: bool = True,
    include_status_tasks: bool = True,
) -> dict[str, Any]:
    out = {
        "name": row.name,
        "role": row.role,
        "instance_name": row.instance_name,
        "schema_name": row.schema_name,
        "desired_state": row.desired_state,
        "created_at": dt_iso(row.created_at),
        "updated_at": dt_iso(row.updated_at),
    }
    if include_config:
        out["config"] = redact_config(row.config_json)
    if status is not None:
        out["status"] = cached_status_out(
            status, include_tasks=include_status_tasks, role=row.role
        )
    return out


def _g(row: Any, key: str) -> Any:
    if isinstance(row, dict):
        return row.get(key)
    return getattr(row, key)


def load_record_out(row: CdcLoadRecord | dict[str, Any]) -> dict[str, Any]:
    layer = _g(row, "layer")
    partition_key = _g(row, "partition_key") or _g(row, "biz_hour_key")
    return {
        "ingest_type": _g(row, "ingest_type") or "cdc",
        "job_id": _g(row, "job_id"),
        "job_name": _g(row, "job_name"),
        "object": _g(row, "object"),
        "src_instance": _g(row, "src_instance"),
        "src_schema": _g(row, "src_schema"),
        "src_table": _g(row, "src_table"),
        "layer": layer,
        "partition_key": partition_key,
        "biz_hour_key": _g(row, "biz_hour_key") or partition_key,
        "partition_timezone": partition_tz_name(),
        "status": _g(row, "status"),
        "clear_mode": _g(row, "clear_mode"),
        "rows_hint": _g(row, "rows_hint"),
        "message": _g(row, "message"),
        "dag_id": _g(row, "dag_id"),
        "run_id": _g(row, "run_id"),
        "loaded_at": dt_iso(_g(row, "loaded_at")),
    }


def readiness_out(row: CdcPartitionReadiness | dict[str, Any]) -> dict[str, Any]:
    return {
        "src_instance": _g(row, "src_instance"),
        "src_schema": _g(row, "src_schema"),
        "src_table": _g(row, "src_table"),
        "biz_hour_key": _g(row, "biz_hour_key"),
        "partition_timezone": partition_tz_name(),
        "partition_dt": str(_g(row, "partition_dt") or "") or None,
        "partition_hr": _g(row, "partition_hr"),
        "connector_healthy": bool(_g(row, "connector_healthy")),
        "consumer_progressed": bool(_g(row, "consumer_progressed"))
        or bool(_g(row, "landing_ready")),
        "group_stable": bool(_g(row, "group_stable")) or bool(_g(row, "landing_ready")),
        "watermark_passed": bool(_g(row, "watermark_passed"))
        or bool(_g(row, "landing_ready")),
        "last_oss_modified_ts": dt_iso(_g(row, "last_oss_modified_ts")),
        "oss_object_count": _g(row, "oss_object_count"),
        "quiet_window_passed": bool(_g(row, "quiet_window_passed")),
        "quiet_window_sec": _g(row, "quiet_window_sec"),
        "landing_ready": bool(_g(row, "landing_ready")),
        "landing_ready_at": dt_iso(_g(row, "landing_ready_at")),
        "last_stg_ingest_ts": dt_iso(_g(row, "last_stg_ingest_ts")),
        "last_ods_ingest_ts": dt_iso(_g(row, "last_ods_ingest_ts")),
        "stg_row_count": _g(row, "stg_row_count"),
        "ods_row_count": _g(row, "ods_row_count"),
        "ods_consumed": bool(_g(row, "ods_consumed")),
        "is_ready": bool(_g(row, "is_ready")),
        "ready_at": dt_iso(_g(row, "ready_at")),
        "check_ts": dt_iso(_g(row, "check_ts")),
        "check_count": _g(row, "check_count"),
        "notes": _g(row, "notes"),
        # 默认按 notes 推断；API 应用 apply_snapshot_in_progress 按结束小时门闸覆写
        "snapshot_in_progress": (INIT_HOLD_NOTE in str(_g(row, "notes") or ""))
        and not bool(_g(row, "landing_ready")),
    }


def apply_snapshot_in_progress(
    out: dict[str, Any],
    *,
    blocked: bool,
) -> dict[str, Any]:
    """按 init 门闸覆写 snapshot_in_progress（与 GET /readiness 同口径）。"""
    out["snapshot_in_progress"] = bool(blocked) and not bool(out.get("landing_ready"))
    return out


def readiness_out_with_gate(
    row: CdcPartitionReadiness | dict[str, Any],
    *,
    blocked_keys: set[tuple[str, str, str]],
) -> dict[str, Any]:
    """序列化并按 blocked_keys（instance,schema,table）覆写 snapshot 标记。"""
    out = readiness_out(row)
    key = (
        str(out.get("src_instance") or ""),
        str(out.get("src_schema") or ""),
        str(out.get("src_table") or ""),
    )
    return apply_snapshot_in_progress(out, blocked=key in blocked_keys)


def schema_readiness_out(row: Any) -> dict[str, Any]:
    """实例级 Schema Change 就绪行序列化。"""
    return {
        "src_instance": _g(row, "src_instance"),
        "biz_hour_key": _g(row, "biz_hour_key"),
        "partition_timezone": partition_tz_name(),
        "partition_dt": str(_g(row, "partition_dt") or "") or None,
        "partition_hr": _g(row, "partition_hr"),
        "connector_healthy": bool(_g(row, "connector_healthy")),
        "consumer_progressed": bool(_g(row, "consumer_progressed"))
        or bool(_g(row, "is_ready")),
        "group_stable": bool(_g(row, "group_stable")) or bool(_g(row, "is_ready")),
        "watermark_passed": bool(_g(row, "watermark_passed"))
        or bool(_g(row, "is_ready")),
        "quiet_window_passed": bool(_g(row, "quiet_window_passed")),
        "quiet_window_sec": _g(row, "quiet_window_sec"),
        "is_ready": bool(_g(row, "is_ready")),
        "ready_at": dt_iso(_g(row, "ready_at")),
        "check_ts": dt_iso(_g(row, "check_ts")),
        "check_count": _g(row, "check_count"),
        "notes": _g(row, "notes"),
        # schema 旁路不受表级 init 门闸；字段保留兼容，恒为 false
        "snapshot_in_progress": False,
    }
