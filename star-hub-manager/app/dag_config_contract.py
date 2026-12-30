"""StarHub v1 config contract. Standard library only; shared with the DAG bundle."""
from __future__ import annotations

import re
from zoneinfo import ZoneInfo

TEMPLATES = {
    ("cdc", "schema_load"): "cdc_schema_load",
    ("cdc", "binlog_load"): "cdc_binlog_load",
    ("cdc", "ods_load"): "cdc_ods_load",
    ("jdbc", "ods_load"): "jdbc_ods_load",
    ("api", "ods_load"): "collect_ods_load",
}
_SECRET_KEYS = {"password", "passwd", "secret", "secret_access_key", "access_key_id", "token",
                "access_token", "refresh_token", "authorization", "credentials", "private_key",
                "aws_secret_access_key", "aws_access_key_id", "aws_session_token",
                "client_secret", "api_key", "connection_string"}


def normalize_cron(value):
    return " ".join(value.upper().split()) if isinstance(value, str) else None


def cron_for_schedule(schedule, *, allow_legacy_month_days=False):
    data = dict(schedule or {})
    frequency = str(data.get("frequency") or "hourly").strip().lower()
    default = "05" if frequency == "hourly" else ("1 01:00" if frequency in {"weekly", "monthly"} else "01:00")
    run_at = str(data.get("run_at") or default).strip()
    mode = data.get("month_day_mode", "day")
    if mode not in {"day", "from_end"} or (frequency != "monthly" and mode != "day"):
        raise ValueError("month_day_mode requires monthly scheduling and day/from_end")
    if frequency == "hourly":
        if not re.fullmatch(r"\d{1,2}", run_at) or not 0 <= int(run_at) <= 59:
            raise ValueError("invalid hourly run_at")
        return f"{int(run_at)} * * * *"
    match = re.fullmatch(r"(?:(\d{1,2})\s+)?(\d{1,2}):(\d{2})", run_at)
    if not match or not 0 <= int(match[2]) <= 23 or not 0 <= int(match[3]) <= 59:
        raise ValueError("run_at must be a valid HH:mm, with a day for weekly/monthly scheduling")
    day, hour, minute = match[1], int(match[2]), int(match[3])
    if frequency == "daily" and day is None:
        return f"{minute} {hour} * * *"
    if frequency == "weekly" and day is not None and 0 <= int(day) <= 6:
        return f"{minute} {hour} * * {int(day)}"
    maximum = 31 if allow_legacy_month_days and mode == "day" else 27
    if frequency == "monthly" and day is not None and 1 <= int(day) <= maximum:
        dom = str(int(day)) if mode == "day" else ("L" if int(day) == 1 else f"L-{int(day) - 1}")
        return f"{minute} {hour} {dom} * *"
    raise ValueError("monthly day/from-end N must be in 1..27; weekly weekday in 0..6")


def validate_schedule(schedule, *, allow_legacy_month_days=False):
    expected = cron_for_schedule(schedule, allow_legacy_month_days=allow_legacy_month_days)
    if normalize_cron(schedule.get("cron")) != normalize_cron(expected):
        raise ValueError(f"schedule cron disagrees with frequency/run_at: expected={expected!r}, observed={schedule.get('cron')!r}")
    return expected


def _no_secrets(value):
    if isinstance(value, dict):
        for key, item in value.items():
            normalized = re.sub(r"[^a-z0-9]", "", str(key).lower())
            if normalized in {re.sub(r"[^a-z0-9]", "", k) for k in _SECRET_KEYS}:
                raise ValueError("runtime config must reference connections, not embed credentials")
            _no_secrets(item)
    elif isinstance(value, list):
        for item in value:
            _no_secrets(item)


def validate_config(config: dict, *, allow_legacy_month_days=False) -> dict:
    if not isinstance(config, dict) or config.get("config_version") != 1:
        raise ValueError("unsupported config_version")
    if config.get("template_version") != "v1":
        raise ValueError("unsupported template_version")
    if not re.fullmatch(r"[A-Za-z0-9_.-]{1,250}", str(config.get("dag_id", ""))):
        raise ValueError("invalid dag_id")
    version = config.get("publish_version")
    if type(version) is not int or version < 1:
        raise ValueError("publish_version must be a positive integer")
    pair = (config.get("ingest_type"), config.get("run_kind"))
    if pair not in TEMPLATES or config.get("template_name") != TEMPLATES[pair]:
        raise ValueError("template does not match ingest_type/run_kind")
    if type(config.get("enabled")) is not bool:
        raise ValueError("enabled must be boolean")
    for key in ("schedule", "retry", "source", "target", "runtime"):
        if not isinstance(config.get(key), dict):
            raise ValueError(f"{key} must be an object")
    schedule, retry = config["schedule"], config["retry"]
    validate_schedule(schedule, allow_legacy_month_days=allow_legacy_month_days)
    ZoneInfo(schedule.get("timezone", ""))
    for key in ("retries", "retry_delay_sec"):
        if type(retry.get(key)) is not int or retry[key] < 0:
            raise ValueError(f"invalid {key}")
    runtime = config["runtime"]
    if runtime.get("catchup") is not False or runtime.get("max_active_runs") != 1:
        raise ValueError("v1 requires catchup=false and max_active_runs=1")
    if f"starhub_publish_version:{version}" not in runtime.get("tags", []):
        raise ValueError("exact publish version acknowledgement tag is required")
    if not config["source"].get("source_ref"):
        raise ValueError("source.source_ref is required")
    if pair != ("cdc", "schema_load") and not config["target"].get("ods_table"):
        raise ValueError("target.ods_table is required")
    _no_secrets(config)
    return config
