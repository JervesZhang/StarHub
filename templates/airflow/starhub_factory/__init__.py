"""JSON-driven StarHub DAG bundle. Parsing performs no network requests.

Built-in Job adapters are configured by the reviewed deployment manifest.
This module intentionally does not bypass overseas_cdc.cloud_runtime's UNWIRED gate.
"""
from __future__ import annotations

import json
from datetime import timedelta
from pathlib import Path

from .contract import TEMPLATES, validate_config


def load_configs(directory: str | Path) -> list[dict]:
    directory = Path(directory)
    if not directory.is_dir():
        raise ValueError("current config directory does not exist")
    configs, seen = [], set()
    for path in sorted(directory.glob("*.json")):
        if path.is_symlink():
            raise ValueError("config symlinks are not accepted")
        if path.stat().st_size > 1024 * 1024:
            raise ValueError("config exceeds 1 MiB")
        config = validate_config(json.loads(path.read_text(encoding="utf-8-sig")))
        if path.stem != config["dag_id"] or config["dag_id"] in seen:
            raise ValueError("config filename/identity collision")
        seen.add(config["dag_id"])
        configs.append(config)
    return configs


def build_dags(configs: list[dict], adapters: dict, *, runtime_module: str = "") -> dict:
    """Adapters are trusted deployed Python objects, NEVER import paths from config.

    validate_config must do local-only validation. execute must return only after
    done/schema/lease/idempotency/quality/artifact/business publication checks.
    A remote run's SUCCESS alone is not business publication evidence.
    """
    validated = [validate_config(config) for config in configs]
    if len({c["dag_id"] for c in validated}) != len(validated):
        raise ValueError("duplicate DAG IDs")
    for config in validated:
        adapter = adapters.get(config["template_name"])
        if (adapter is None or getattr(adapter, "accepted", False) is not True or
                not callable(getattr(adapter, "validate_config", None)) or
                not callable(getattr(adapter, "execute", None))):
            raise ValueError(f"runtime adapter is UNWIRED/NOT_ACCEPTED: {config['template_name']}")
        adapter.validate_config(config)  # Must not use network, secrets or DB during parse.
    # Keep Airflow/provider imports out of pure contract validation and CI.
    if not runtime_module or not all(part.isidentifier() for part in runtime_module.split(".")):
        raise ValueError("trusted deployed runtime_module is required")
    import pendulum
    from airflow.sdk import DAG
    from airflow.timetables.interval import CronDataIntervalTimetable

    from .operators import StarHubRuntimeOperator, SchemaReadySensor, schema_failed

    dags = {}
    for config in validated:
        runtime, retry = config["runtime"], config["retry"]
        schedule = config["schedule"]
        if schedule.get("month_day_mode") == "from_end":
            from airflow import plugins_manager
            registered = plugins_manager.get_timetables_plugins()
            import starhub_monthly_timetable
            expected_plugin = Path(__file__).parent.parent / "starhub_monthly_timetable.py"
            if Path(starhub_monthly_timetable.__file__).read_bytes() != expected_plugin.read_bytes():
                raise ValueError("monthly timetable plugin differs from the reviewed code release")
            from starhub_monthly_timetable import MonthlyFromEndTimetable
            day, clock = schedule["run_at"].split()
            hour, minute = clock.split(":")
            if MonthlyFromEndTimetable not in registered.values():
                raise ValueError("monthly timetable is not registered in Airflow")
            timetable = MonthlyFromEndTimetable(nth=int(day), hour=int(hour), minute=int(minute),
                                                timezone=schedule["timezone"])
        else:
            timetable = CronDataIntervalTimetable(schedule["cron"], timezone=schedule["timezone"])
        with DAG(
            dag_id=config["dag_id"],
            schedule=timetable,
            start_date=pendulum.datetime(2024, 1, 1, tz=config["schedule"]["timezone"]),
            catchup=False, max_active_runs=1, is_paused_upon_creation=True,
            tags=runtime["tags"],
            default_args={"owner": runtime.get("owner", "starhub"),
                          "retries": retry["retries"],
                          "retry_delay": timedelta(seconds=retry["retry_delay_sec"])},
        ) as dag:
            load = StarHubRuntimeOperator(task_id=config["run_kind"], config=config,
                            runtime_module=runtime_module,
                            pool=runtime.get("pool", "starhub_default"))
            if config["run_kind"] == "schema_load":
                load.on_failure_callback = schema_failed
            if config["run_kind"] == "binlog_load":
                wait = SchemaReadySensor(task_id="wait_schema", config=config, runtime_module=runtime_module,
                                         mode="reschedule", timeout=7200, poke_interval=60, retries=0)
                wait >> load
            if config["ingest_type"] == "jdbc":
                extract = StarHubRuntimeOperator(task_id="jdbc_extract", config=config, runtime_module=runtime_module,
                                                pool=runtime.get("pool", "starhub_default"))
                extract >> load
        dags[config["dag_id"]] = dag
    return dags
