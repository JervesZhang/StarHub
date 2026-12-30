"""Contract and S3 publication tests; no AWS/Airflow installed or contacted."""
from __future__ import annotations

import copy
import importlib
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app.dag_config_contract import validate_config
from app.exceptions import S3Error
from app.models import HubDag, HubJob
from app.services import dag_publish_s3 as publisher
from app.services.dag_config_renderer import render_dag_config, schedule_to_cron


def config(ingest="jdbc", run="ods_load"):
    table = "ods_cdc_sales__orders_source_hi" if run == "ods_load" and ingest == "cdc" else "ods_sales__orders_source_hi"
    job = HubJob(job_id="job", job_name="job", ingest_type=ingest, source_ref="source", table_name="orders",
                 schema_name="sales", payload_json={"tables": ["orders"],
                 "ods_tables": [{"src_table": "orders", "table_mode": "hi"}]},
                 schedule_json={"frequency": "hourly", "run_at": "05"})
    dag = HubDag(dag_id="source.schema" if run == "schema_load" else table,
                 run_kind=run, ods_table=table, template_version="v1")
    return render_dag_config(job, dag, publish_version=2, enabled=True)


@pytest.mark.parametrize("ingest,run", [("cdc", "schema_load"), ("cdc", "binlog_load"),
                                        ("cdc", "ods_load"), ("jdbc", "ods_load"), ("api", "ods_load")])
def test_all_five_templates_share_same_contract(ingest, run):
    c = config(ingest, run)
    assert validate_config(c) is c
    assert "starhub_publish_version:2" in c["runtime"]["tags"]
    if ingest == "cdc" and run == "schema_load":
        assert "schema" not in c["source"] and c["job_id"] == "instance:source"
    if ingest == "cdc" and run == "ods_load":
        assert c["source"]["binlog_ods_table"] == "ods_sales__orders_source_hi"


@pytest.mark.parametrize("mutation", [
    lambda c: c.update(config_version=9),
    lambda c: c.update(template_name="wrong"),
    lambda c: c.update(enabled="true"),
    lambda c: c["source"].update(password="secret"),
    lambda c: c["source"].update(extract={"awsSecretAccessKey": "secret"}),
    lambda c: c["retry"].update(retries=-1),
    lambda c: c["runtime"].update(tags=[]),
])
def test_invalid_and_secret_configs_are_rejected(mutation):
    c = config()
    mutation(c)
    with pytest.raises(ValueError):
        validate_config(c)


@pytest.mark.parametrize("schedule", [
    {"frequency": "daily", "run_at": "25:00"},
    {"frequency": "hourly", "run_at": "60"},
    {"frequency": "weekly", "run_at": "7 00:00"},
    {"frequency": "monthly", "run_at": "0 00:00"},
])
def test_invalid_schedule_fails_before_publication(schedule):
    with pytest.raises(ValueError):
        schedule_to_cron(schedule)


def test_s3_version_is_immutable_and_current_is_cas(monkeypatch):
    monkeypatch.setattr(publisher, "_source_row", lambda: SimpleNamespace(bucket="bucket"))
    monkeypatch.setattr(publisher, "get_settings", lambda: SimpleNamespace(
        airflow_dag_prefix="starhub/dags", starhub_env="dev"))
    monkeypatch.setattr(publisher.s3_client, "get_json", lambda *a: ({"publish_version": 1}, "old-etag"))
    writes = []
    monkeypatch.setattr(publisher.s3_client, "put_bytes", lambda *a, **kw: writes.append((a, kw)) or "etag")
    payload = config()
    payload["dag_id"] = "dag"
    artifact = publisher.upload_config(dag=SimpleNamespace(dag_id="dag"), publish_version=2, payload=payload)
    assert len(writes) == 2 and writes[0][1]["if_none_match"] == "*"
    assert writes[1][1]["if_match"] == '"old-etag"'
    assert artifact["current_key"] == "starhub/dags/configs/dev/current/dag.json"
    monkeypatch.setattr(publisher.s3_client, "get_json", lambda *a: ({"publish_version": 3}, "new-etag"))
    with pytest.raises(S3Error):
        publisher.upload_config(dag=SimpleNamespace(dag_id="dag"), publish_version=2, payload=payload)
    assert len(writes) == 2


def test_factory_local_parse_and_fail_closed_adapter_gate(monkeypatch, tmp_path):
    root = Path(__file__).resolve().parents[2]
    monkeypatch.syspath_prepend(str(root / "templates" / "airflow"))
    factory = importlib.import_module("starhub_factory")
    assert (root / "star-hub-manager/app/dag_config_contract.py").read_bytes() == (root / "templates/airflow/starhub_factory/contract.py").read_bytes()
    c = config()
    path = tmp_path / (c["dag_id"] + ".json")
    path.write_text(json.dumps(c), encoding="utf-8")
    configs = factory.load_configs(tmp_path)
    assert configs[0]["publish_version"] == 2
    with pytest.raises(ValueError, match="UNWIRED"):
        factory.build_dags(configs, {})
    with pytest.raises(ValueError, match="duplicate"):
        factory.build_dags(configs + configs, {})
    path.rename(tmp_path / "wrong.json")
    with pytest.raises(ValueError, match="filename"):
        factory.load_configs(tmp_path)


def test_factory_builds_stable_paused_dags_with_importable_operator(monkeypatch, tmp_path):
    import runpy
    import types
    import sys
    from importlib import import_module
    root = Path(__file__).resolve().parents[2]
    entrypoint = root / "templates/airflow/starhub_dags.py"
    # Airflow's default discovery heuristic checks the entrypoint's own bytes.
    content = entrypoint.read_bytes().lower()
    assert b"airflow" in content and b"dag" in content
    monkeypatch.syspath_prepend(str(root / "templates/airflow"))
    built = []
    class Dag:
        def __init__(self, **kwargs):
            self.kwargs, self.tasks = kwargs, []
        def __enter__(self):
            built.append(self)
            return self
        def __exit__(self, *args):
            return False
    class Operator:
        def __init__(self, **kwargs):
            self.kwargs = kwargs
            self.task_id = kwargs["task_id"]
            self.upstream_task_ids = set()
            built[-1].tasks.append(self)
        def __rshift__(self, other):
            other.upstream_task_ids.add(self.task_id)
            return other
    modules = {name: types.ModuleType(name) for name in (
        "airflow", "airflow.sdk", "airflow.timetables", "airflow.timetables.interval", "pendulum")}
    modules["airflow.sdk"].DAG = Dag
    modules["airflow.sdk"].BaseOperator = Operator
    modules["airflow.sdk"].BaseSensorOperator = Operator
    modules["airflow.timetables.interval"].CronDataIntervalTimetable = lambda cron, **kw: (cron, kw)
    modules["pendulum"].datetime = lambda *args, **kw: (args, kw)
    for name, module in modules.items():
        monkeypatch.setitem(sys.modules, name, module)
    monkeypatch.delitem(sys.modules, "starhub_factory.operators", raising=False)
    import_module("starhub_factory")
    adapter = SimpleNamespace(accepted=True, validate_config=Mock(), execute=Mock(return_value={"published": True}))
    runtime = types.ModuleType("reviewed_runtime")
    runtime.ADAPTERS = {"jdbc_ods_load": adapter}
    monkeypatch.setitem(sys.modules, "reviewed_runtime", runtime)
    c = config()
    deployed = tmp_path / "starhub_dags.py"
    deployed.write_bytes(entrypoint.read_bytes())
    directory = tmp_path / "configs/dev/current"
    directory.mkdir(parents=True)
    (directory / f"{c['dag_id']}.json").write_text(json.dumps(c), encoding="utf-8")
    monkeypatch.setenv("STARHUB_ENV", "dev")
    monkeypatch.setenv("STARHUB_FACTORY_RUNTIME_MODULE", "reviewed_runtime")
    dags = runpy.run_path(str(deployed))
    dag = dags[c["dag_id"]]
    assert dag.kwargs["is_paused_upon_creation"] is True
    assert dag.kwargs["catchup"] is False and dag.kwargs["max_active_runs"] == 1
    assert {op.task_id for op in dag.tasks} == {"jdbc_extract", "ods_load"}
    operator = next(op for op in dag.tasks if op.task_id == "ods_load")
    assert operator.upstream_task_ids == {"jdbc_extract"}
    assert operator.__class__.__module__ == "starhub_factory.operators"
    assert operator.execute({}) == {"published": True}
    operator.config = copy.deepcopy(c)
    operator.config["enabled"] = False
    with pytest.raises(RuntimeError, match="disabled"):
        operator.execute({})
    monkeypatch.delitem(sys.modules, "starhub_factory.operators", raising=False)
