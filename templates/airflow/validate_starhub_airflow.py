"""Real Airflow 3.3.1 DagBag/serialization validation with all network calls blocked."""
import argparse
from copy import deepcopy
from datetime import timedelta
import hashlib
from importlib.metadata import version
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
    from airflow.serialization.serialized_objects import DagSerialization
    dags = json.loads(Path(sys.argv[1]).read_text(encoding='utf-8'))
    for item in dags:
        restored = DagSerialization.from_dict(item['serialized'])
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


def verify_versions():
    if sys.version_info[:2] != (3, 12):
        raise RuntimeError("MWAA 3.3.1 validation requires Python 3.12")
    actual = {"python": sys.version.split()[0]}
    for line in Path(__file__).with_name("requirements-airflow-ci.txt").read_text().splitlines():
        if "==" not in line:
            continue
        name, expected = line.split("==")
        actual[name] = version(name)
        if actual[name] != expected:
            raise RuntimeError(f"{name} requires {expected}, found {actual[name]}")
    actual["pyarrow"] = version("pyarrow")
    return actual


def verify_worker(config, spec, interval):
    """Exercise a real JVM, driver, JDBC rowset and our Arrow conversion without a database."""
    import io
    from unittest.mock import MagicMock
    import jpype
    import pyarrow.parquet as pq
    from airflow.sdk import BaseHook
    from starhub_runtime.jdbc import parquet_batches

    jar = Path(os.environ["STARHUB_TEST_JDBC_JAR"]).resolve(strict=True)
    if not jpype.isJVMStarted():
        jpype.startJVM(classpath=[str(jar)])
    java = jpype.JClass("java.lang.System").getProperty("java.version")
    driver = jpype.JClass("com.mysql.cj.jdbc.Driver")()
    binding = spec["jdbc_sources"][config["source"]["source_ref"]]
    assert driver.acceptsURL(binding["url"])
    rowset = jpype.JClass("javax.sql.rowset.RowSetProvider").newFactory().createCachedRowSet()
    meta = jpype.JClass("javax.sql.rowset.RowSetMetaDataImpl")()
    meta.setColumnCount(1)
    meta.setColumnName(1, "id")
    meta.setColumnLabel(1, "id")
    meta.setColumnType(1, jpype.JClass("java.sql.Types").BIGINT)
    rowset.setMetaData(meta)
    rowset.moveToInsertRow()
    rowset.updateLong(1, 42)
    rowset.insertRow()
    rowset.moveToCurrentRow()
    rowset.beforeFirst()
    bridge = MagicMock()
    conn = bridge.connect.return_value
    conn.createStatement.return_value.executeQuery.return_value = rowset
    original = jpype.JClass
    with patch.object(BaseHook, "get_connection", return_value=MagicMock(login="test", password="offline")), \
            patch.object(jpype, "JClass", side_effect=lambda name: (lambda: bridge)
                         if name == "com.mysql.cj.jdbc.Driver" else original(name)):
        data, = parquet_batches(config, interval, binding)
    conn.close.assert_called_once()
    assert pq.read_table(io.BytesIO(data)).to_pylist() == [{"id": 42}]
    return {"java": str(java), "driver": str(driver.getClass().getName()), "jar_sha256": hashlib.sha256(
        jar.read_bytes()).hexdigest(), "jdbc_rowset_to_parquet": True, "live_connection": False}


def verify_sensor(dag, context):
    """Use real Airflow rescheduling/timeouts and replace only external evidence and alerts."""
    from datetime import datetime, timezone
    from importlib import import_module
    from unittest.mock import MagicMock
    from airflow.sdk.exceptions import AirflowRescheduleException, AirflowSensorTimeout
    from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
    from airflow.sdk import Variable

    sensor = dag.get_task("wait_schema")
    assert sensor.reschedule and sensor.timeout == 7200 and sensor.poke_interval == 60
    execution = import_module(sensor.runtime_module + ".execution")
    ti = MagicMock()
    ti.get_first_reschedule_date.return_value = None
    ctx = dict(context, ti=ti, task=sensor)
    with patch.object(execution, "evidence_clients", return_value=(MagicMock(), MagicMock())), \
            patch.object(execution, "schema_ready") as ready, \
            patch.object(Variable, "get", return_value="offline-topic"), \
            patch.object(AwsBaseHook, "get_conn", autospec=True) as aws:
        ready.return_value = False
        try:
            sensor.execute(context=ctx)
        except AirflowRescheduleException:
            pass
        else:
            raise AssertionError("pending Schema did not reschedule")
        ready.return_value = True
        sensor.execute(context=ctx)
        aws.assert_not_called()
        for error, expected in ((execution.RuntimeFailure("explicit failure"), execution.RuntimeFailure),
                                (None, AirflowSensorTimeout)):
            ready.side_effect = error
            ready.return_value = False
            if error is None:
                ti.get_first_reschedule_date.return_value = datetime.now(timezone.utc) - timedelta(hours=3)
            try:
                sensor.execute(context=ctx)
            except expected:
                pass
            else:
                raise AssertionError("Schema failure or timeout was swallowed")
        assert aws.return_value.publish.call_count == 2
        assert all(call.kwargs["TopicArn"] == "offline-topic" for call in aws.return_value.publish.call_args_list)
    return {"reschedule": True, "success": True, "failure": True, "timeout": True, "mock_alerts": 2}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dependency-dir", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--worker-preflight", action="store_true",
                        help="Check installed versions and the worker's own JVM/CLASSPATH without opening connections")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    if args.dependency_dir:
        sys.path.insert(0, str(args.dependency_dir.resolve()))
        provider_dir = args.dependency_dir.resolve() / "provider-deps"
        if provider_dir.is_dir():
            sys.path.insert(0, str(provider_dir))
    versions = verify_versions()
    if args.worker_preflight:
        import jpype
        import pyarrow.parquet
        from airflow.providers.databricks.hooks.databricks import DatabricksHook
        from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
        if not jpype.isJVMStarted():
            jpype.startJVM()
        driver = jpype.JClass("com.mysql.cj.jdbc.Driver")()
        assert driver.acceptsURL("jdbc:mysql://test.invalid:3306/test")
        print(json.dumps({"versions": versions, "java": str(jpype.JClass("java.lang.System").getProperty("java.version")),
                          "driver": str(driver.getClass().getName()), "live_connection": False}))
        return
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
            from airflow.dag_processing.dagbag import DagBag
            from airflow.serialization.serialized_objects import DagSerialization
            from airflow.timetables.base import TimeRestriction
            import pendulum
            assert airflow.__version__ == versions["apache-airflow"]
            bag = DagBag(dag_folder=str(directory), safe_mode=True)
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
                serialized = DagSerialization.to_dict(dag)
                serialized_dags.append({"serialized": serialized, "timetable": dag.timetable.serialize(),
                                        "summary": dag.timetable.summary})
                DagSerialization.validate_schema(serialized)
                restored = DagSerialization.from_dict(serialized)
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
            jdbc_config = configs()[3]
            start = pendulum.datetime(2026, 12, 29, tz="UTC")
            task_context = {"data_interval_start": start, "data_interval_end": start.add(hours=1), "run_id": "offline"}
            sensor = verify_sensor(bag.dags[configs()[1]["dag_id"]], task_context)
            worker = verify_worker(jdbc_config, deployment(), interval_for(jdbc_config, task_context))
            # Exercise the installed provider's public methods, with HTTP itself replaced.
            from airflow.providers.databricks.hooks.databricks import DatabricksHook
            from starhub_runtime.execution import Jobs, services
            from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
            from types import SimpleNamespace
            from unittest.mock import MagicMock
            spec = deployment()
            conn = SimpleNamespace(host="workspace.invalid", schema="https", port=443, extra_dejson={})
            aws_clients = {"s3": MagicMock(), "kms": MagicMock()}
            with patch.object(AwsBaseHook, "get_conn", autospec=True,
                              side_effect=lambda hook: aws_clients[hook.client_type]), \
                    patch.object(DatabricksHook, "get_connection", return_value=conn), \
                    patch.object(DatabricksHook, "_do_api_call", autospec=True,
                                 return_value={"metastore_id": spec["metastore_id"]}) as assignment:
                with services(spec) as clients:
                    assert clients["storage"].client is aws_clients["s3"]
                    assert clients["kms"] is aws_clients["kms"]
                    assignment.assert_called_once_with(clients["jobs"].client,
                        ("GET", "2.1/unity-catalog/current-metastore-assignment"), {})
            hook = DatabricksHook()
            calls = []
            def observed(endpoint, body):
                calls.append(endpoint)
                return {"run_id": 100, "repair_id": 1}
            from unittest.mock import create_autospec
            hook._do_api_call = create_autospec(hook._do_api_call, side_effect=observed)
            jobs = Jobs(hook)
            for method, path, body in [("GET", "get", {"job_id": 1}), ("POST", "run-now", {"job_id": 1}),
                                       ("GET", "runs/get", {"run_id": 100}), ("GET", "runs/get-output", {"run_id": 200}),
                                       ("POST", "runs/repair", {"run_id": 100}), ("GET", "runs/get", {"run_id": 100, "include_history": True})]:
                jobs.call(method, path, **body)
            assert calls == [
                ("GET", "2.2/jobs/get"), ("POST", "2.2/jobs/run-now"),
                ("GET", "2.2/jobs/runs/get"), ("GET", "2.2/jobs/runs/get-output"),
                ("POST", "2.2/jobs/runs/repair"), ("GET", "2.2/jobs/runs/get"),
            ], calls
            assert not attempts, "runtime compatibility checks attempted network access"
        result = {"scope": "REAL_AIRFLOW_LOCAL_DAGBAG_SERIALIZATION_NOT_DEPLOYED_PLATFORM", "airflow_version": airflow.__version__,
                  "platform": sys.platform, "provider_bindings": ["s3", "kms", "unity-catalog"],
                  "versions": versions, "worker": worker, "schema_sensor": sensor,
                  "network_attempts": len(attempts), "provider_endpoints": calls, "dags": results,
                  "month_end_checks": month_end_checks, "fresh_deserialization": fresh_deserialization}
        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps(result, indent=2), encoding="utf-8")
            # MWAA manages Airflow core. Keep its constraints and all worker dependencies.
            requirements = Path(__file__).with_name("requirements-airflow-ci.txt").read_text().splitlines()
            args.output.with_name("requirements-mwaa.txt").write_text(
                "".join(line + "\n" for line in requirements if not line.startswith("apache-airflow==")),
                encoding="utf-8")
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
