"""Real Airflow 3.1.8 DagBag/serialization validation with all network calls blocked."""
import argparse
from copy import deepcopy
from datetime import timedelta
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
from unittest.mock import patch


def validate_fresh_deserialization(directory, dependency_dir, serialized_dags):
    """Load serialized DAGs using only installed plugins, in a new process."""
    payload = directory / "serialized-dags.json"
    payload.write_text(json.dumps(serialized_dags), encoding="utf-8")
    dependency_paths = []
    if dependency_dir:
        dependency_paths.append(str(dependency_dir.resolve()))
        provider_dir = dependency_dir.resolve() / "provider-deps"
        if provider_dir.is_dir():
            dependency_paths.insert(0, str(provider_dir))
    script = """
import json, socket, sys
from pathlib import Path
from unittest.mock import patch
sys.path[:0] = json.loads(sys.argv[2])
attempts = []
def denied(*args, **kwargs):
    attempts.append(True)
    raise RuntimeError('deserialization network forbidden')
with patch.object(socket.socket, 'connect', denied), patch.object(socket.socket, 'connect_ex', denied), patch('socket.create_connection', denied):
    from airflow.serialization.serialized_objects import SerializedDAG
    dags = json.loads(Path(sys.argv[1]).read_text(encoding='utf-8'))
    for item in dags:
        restored = SerializedDAG.from_dict(item['serialized'])
        assert restored.timetable.serialize() == item['timetable']
        assert restored.timetable.summary == item['summary']
    import starhub_monthly_timetable
    assert Path(starhub_monthly_timetable.__file__).resolve().parent == Path(sys.argv[3]).resolve()
    assert not attempts, 'deserialization attempted a network call'
print('FRESH_SERIALIZATION_RESULT=' + json.dumps({'dags': len(dags), 'network_attempts': len(attempts), 'installed_plugin_only': True, 'status': 'PASS'}))
"""
    env = {**os.environ, "PYTHONPATH": ""}
    result = subprocess.run([sys.executable, "-c", script, str(payload), json.dumps(dependency_paths),
                             str(directory / "home/plugins")], cwd=directory, env=env,
                            capture_output=True, text=True, timeout=60)
    if result.returncode:
        raise AssertionError(f"Fresh plugin deserialization failed: {result.stdout}\n{result.stderr}")
    return json.loads(next(line.split("=", 1)[1] for line in result.stdout.splitlines()
                           if line.startswith("FRESH_SERIALIZATION_RESULT=")))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dependency-dir", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    if args.dependency_dir:
        sys.path.insert(0, str(args.dependency_dir.resolve()))
        provider_dir = args.dependency_dir.resolve() / "provider-deps"
        if provider_dir.is_dir():
            sys.path.insert(0, str(provider_dir))
    sys.path.insert(0, str(Path(__file__).parent / "tests"))
    from fixtures import configs, deployment
    from release_code import build, artifact_files
    from starhub_runtime.contracts import interval_for
    from starhub_runtime.sql import jdbc_query
    variants = configs()
    for mode in ("di", "df"):
        config = deepcopy(configs()[2])
        config.update(dag_id="cdc_ods_load_" + mode)
        config["target"].update(warehouse_mode=mode, ods_table="ods_orders_" + mode)
        config["schedule"].update(frequency="daily", cron="5 0 * * *", run_at="00:05")
        variants.append(config)
    for nth in (1, 2, 27):
        config = deepcopy(configs()[-2])
        config.update(dag_id="jdbc_month_end_" + str(nth))
        config["schedule"].update(frequency="monthly", cron=f"0 1 {'L' if nth == 1 else 'L-' + str(nth - 1)} * *",
                                  run_at=f"{nth} 01:00", month_day_mode="from_end")
        config["source"]["extract"].update(load_mode="incr", incremental_column="updated_at")
        variants.append(config)
    for frequency, cron, run_at in (("hourly", "5 * * * *", "05"), ("daily", "0 1 * * *", "01:00"),
                                   ("weekly", "0 1 * * 1", "1 01:00"), ("monthly", "0 1 1 * *", "1 01:00")):
        config = deepcopy(configs()[-2])
        config.update(dag_id="jdbc_incremental_" + frequency)
        config["schedule"].update(frequency=frequency, cron=cron, run_at=run_at)
        config["source"]["extract"].update(load_mode="incr", incremental_column="updated_at")
        variants.append(config)
    with tempfile.TemporaryDirectory(prefix="starhub-airflow-", dir=root) as scratch:
        directory = Path(scratch)
        os.environ.update(AIRFLOW_HOME=str(directory / "home"), AIRFLOW__CORE__LOAD_EXAMPLES="False",
                          AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT="0", AIRFLOW__CORE__UNIT_TEST_MODE="True",
                          STARHUB_ENV="dev")
        os.environ.pop("STARHUB_FACTORY_RUNTIME_MODULE", None)
        plugins = directory / "home/plugins"
        plugins.mkdir(parents=True)
        (plugins / "starhub_monthly_timetable.py").write_bytes((root / "templates/airflow/starhub_monthly_timetable.py").read_bytes())
        build(deployment(), directory, "b" * 40)
        _, _, pointer = artifact_files(directory)
        (directory / "code-current.json").write_text(json.dumps(pointer), encoding="utf-8")
        current = directory / "configs/dev/current"
        current.mkdir(parents=True)
        for config in variants:
            (current / (config["dag_id"] + ".json")).write_text(json.dumps(config), encoding="utf-8")
        attempts = []
        def denied(*args, **kwargs):
            attempts.append(True)
            raise RuntimeError("parse-time network forbidden")
        with patch.object(socket.socket, "connect", denied), patch.object(socket.socket, "connect_ex", denied), patch("socket.create_connection", denied):
            import airflow
            from airflow.models.dagbag import DagBag
            from airflow.serialization.serialized_objects import SerializedDAG
            from airflow.timetables.base import TimeRestriction
            import pendulum
            if airflow.__version__ != "3.1.8":
                raise AssertionError("validator requires the pinned Airflow 3.1.8 test baseline")
            bag = DagBag(dag_folder=str(directory), include_examples=False, safe_mode=True)
            assert not bag.import_errors, bag.import_errors
            assert set(bag.dags) == {c["dag_id"] for c in variants}, set(bag.dags)
            results, serialized_dags = [], []
            for config in variants:
                dag = bag.dags[config["dag_id"]]
                assert dag.is_paused_upon_creation and not dag.catchup and dag.max_active_runs == 1
                if config["schedule"].get("month_day_mode") == "from_end":
                    assert dag.timetable.summary == config["schedule"]["cron"]
                    assert dag.timetable.serialize() == {"nth": int(config["schedule"]["run_at"].split()[0]),
                                                         "hour": 1, "minute": 0, "timezone": config["schedule"]["timezone"]}
                else:
                    assert dag.timetable.serialize() == {"expression": config["schedule"]["cron"], "timezone": config["schedule"]["timezone"]}
                task = dag.get_task(config["run_kind"])
                assert task.retries == 2 and task.retry_delay == timedelta(seconds=60)
                assert task.config == config and task.runtime_module.startswith(pointer["namespace"])
                serialized = SerializedDAG.to_dict(dag)
                serialized_dags.append({"serialized": serialized, "timetable": dag.timetable.serialize(),
                                        "summary": dag.timetable.summary})
                SerializedDAG.validate_schema(serialized)
                restored = SerializedDAG.from_dict(serialized)
                assert restored.timetable.serialize() == dag.timetable.serialize()
                assert restored.timetable.summary == dag.timetable.summary
                restored_task = restored.get_task(task.task_id)
                if config["ingest_type"] == "jdbc":
                    assert restored_task.upstream_task_ids == {"jdbc_extract"}
                if config["run_kind"] == "binlog_load":
                    assert restored_task.upstream_task_ids == {"wait_schema"}
                    assert restored.get_task("wait_schema").retries == 0
                assert restored_task.config == config and restored_task.runtime_module == task.runtime_module
                assert restored.tags == dag.tags and restored_task.retries == task.retries
                info = dag.timetable.next_dagrun_info(last_automated_data_interval=None, restriction=TimeRestriction(
                    earliest=pendulum.datetime(2026, 12, 29, tz=config["schedule"]["timezone"]), latest=None, catchup=True))
                frequency = config["schedule"]["frequency"]
                if frequency != "monthly":
                    assert (info.data_interval.end - info.data_interval.start).total_seconds() == {"hourly": 3600, "daily": 86400, "weekly": 604800}[frequency]
                interval = interval_for(config, {"data_interval_start": info.data_interval.start,
                                                 "data_interval_end": info.data_interval.end})
                if config["dag_id"].startswith("jdbc_incremental_"):
                    from datetime import datetime
                    from zoneinfo import ZoneInfo
                    local = datetime.fromisoformat(interval["start"]).astimezone(ZoneInfo(interval["timezone"]))
                    assert local.minute == 0 and (frequency == "hourly" or local.hour == 0)
                    if frequency == "weekly":
                        assert local.weekday() == 0
                    if frequency == "monthly":
                        assert local.day == 1
                    assert "{{" not in jdbc_query(config, interval, deployment()["jdbc_sources"]["source"])
                if config["target"].get("warehouse_mode") in {"di", "df"}:
                    assert interval["source_start_hour"] == interval["partition_key"] + "00"
                    assert interval["source_end_hour"] == interval["partition_key"] + "23"
                results.append({"dag_id": dag.dag_id, "serialized_sha256": hashlib.sha256(json.dumps(serialized, sort_keys=True).encode()).hexdigest(),
                                "operator_module": task.__class__.__module__, "responsibility_interval": interval, "status": "PASS"})
            # All supported offsets trigger every month, including leap February.
            from starhub_monthly_timetable import MonthlyFromEndTimetable
            month_end_checks = 0
            for nth in range(1, 28):
                for tz in ("UTC", "Asia/Singapore"):
                    timetable = MonthlyFromEndTimetable(nth=nth, hour=1, minute=0, timezone=tz)
                    restored = MonthlyFromEndTimetable.deserialize(timetable.serialize())
                    last = None
                    months = []
                    for _ in range(27):
                        info = restored.next_dagrun_info(last_automated_data_interval=last,
                            restriction=TimeRestriction(earliest=pendulum.datetime(2026, 1, 1, tz=tz), latest=None, catchup=True))
                        last = info.data_interval
                        local = last.start.in_timezone(tz)
                        import calendar
                        assert local.day == calendar.monthrange(local.year, local.month)[1] - nth + 1
                        months.append(local.year * 12 + local.month)
                        month_end_checks += 1
                    assert all(right - left == 1 for left, right in zip(months, months[1:]))
            assert not attempts, "parse attempted a network call"
            fresh_deserialization = validate_fresh_deserialization(directory, args.dependency_dir, serialized_dags)
            # Exercise the installed provider's public methods, with HTTP itself replaced.
            from airflow.providers.databricks.hooks.databricks import DatabricksHook
            from starhub_runtime.execution import Jobs
            hook = DatabricksHook()
            calls = []
            def observed(endpoint, body):
                calls.append(endpoint)
                return {"run_id": 100, "repair_id": 1}
            hook._do_api_call = observed
            jobs = Jobs(hook)
            for method, path, body in [("GET", "get", {"job_id": 1}), ("POST", "run-now", {"job_id": 1}),
                                       ("GET", "runs/get", {"run_id": 100}), ("GET", "runs/get-output", {"run_id": 200}),
                                       ("POST", "runs/repair", {"run_id": 100}), ("GET", "runs/get", {"run_id": 100, "include_history": True})]:
                jobs.call(method, path, **body)
            assert all(path.startswith("2.2/jobs/") for _, path in calls), calls
        result = {"scope": "REAL_AIRFLOW_LOCAL_DAGBAG_SERIALIZATION_NOT_DEPLOYED_PLATFORM", "airflow_version": airflow.__version__,
                  "network_attempts": len(attempts), "provider_endpoints": calls, "dags": results,
                  "month_end_checks": month_end_checks, "fresh_deserialization": fresh_deserialization}
        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps(result, indent=2), encoding="utf-8")
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
