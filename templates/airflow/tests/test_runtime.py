from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace

import pytest

from fixtures import PAIRS, configs, deployment
from fakes import FakeJobs, FakeKMS, MemoryS3, StorageError
from starhub_runtime.contracts import (RuntimeFailure, InputPending, canonical, digest, interval_for,
                                      validate_deployment, validate_runtime_config)
from starhub_runtime.execution import Storage, acquire, execute
from starhub_runtime.remote import RemoteRunner
from starhub_runtime.sql import jdbc_query, registered_columns, warehouse_query


def context():
    start = datetime(2026, 12, 29, tzinfo=timezone.utc)
    return {"data_interval_start": start, "data_interval_end": start + timedelta(hours=1)}


def clients(config):
    spec = deployment()
    s3 = MemoryS3()
    storage = Storage(s3, spec["execution_bucket"], spec["execution_prefix"])
    if config["ingest_type"] == "jdbc":
        from starhub_runtime.jdbc import publish
        for offset in (0, 1, -1):
            ctx = {k: v + timedelta(hours=offset) for k, v in context().items()}
            publish(config, interval_for(config, ctx), spec, storage, lambda *_: [])
    elif not (config["ingest_type"] == "cdc" and config["run_kind"] == "ods_load"):
        path = config["source"]["landing_path"]
        if config["run_kind"] == "binlog_load":
            path += config["source"]["table"] + "/"
        part = interval_for(config, context())["partition_key"]
        marker = {"partition_key": part, "timezone": config["schedule"]["timezone"], "revision": 1,
                  "inventory_sha256": digest([]), "file_count": 0, "total_bytes": 0, "producer": "test-producer"}
        s3.objects["landing-test", path + part + "/done.json"] = canonical(marker)
    if config["run_kind"] == "binlog_load":
        schema = configs()[0]
        prior = clients(schema)
        run(schema, prior)
        s3.objects.update(prior[1].client.objects)
    jobs, kms = FakeJobs(storage, spec), FakeKMS()
    return spec, storage, jobs, kms


def run(c, values):
    spec, storage, jobs, kms = values
    return execute(c, context(), spec, storage=storage, jobs=jobs, kms=kms, sleep=lambda _: None)


@pytest.mark.parametrize("c", configs(), ids=[p[2] for p in PAIRS])
def test_all_five_jobs_require_signed_business_evidence_and_are_idempotent(c):
    values = clients(c)
    assert run(c, values)["published"] is True
    assert run(c, values)["commit_id"] == "42"
    spec, storage, jobs, _ = values
    assert len(jobs.tokens) == 1
    assert len([a for a in jobs.calls if a[1] == "run-now"]) == 1
    assert all(b.closed for b in storage.client.bodies)
    lease = [json.loads(v) for (b, k), v in storage.client.objects.items() if "/leases/" in k][0]
    assert lease["status"] == "completed"


@pytest.mark.parametrize("c", configs(), ids=[p[2] for p in PAIRS])
def test_ambiguous_remote_submission_reuses_same_token(c):
    values = clients(c)
    values[2].ambiguous = True
    with pytest.raises(TimeoutError):
        run(c, values)
    assert run(c, values)["published"] is True
    assert len(values[2].tokens) == 1


@pytest.mark.parametrize("mutation", [
    lambda r: r.update(config_sha256="wrong"), lambda r: r.update(target="wrong"),
    lambda r: r["quality"].update(schema_verified=False), lambda r: r["quality"].update(row_count=-1),
    lambda r: r["publication"].update(committed=False), lambda r: r["artifacts"][0].update(sha256="wrong"),
    lambda r: r["artifacts"][0].update(uri="s3://other/object"), lambda r: r.update(artifacts=[]),
    lambda r: r.update(git_commit="b" * 40), lambda r: r.update(task_run_id=999),
])
def test_unverified_remote_success_fails_and_does_not_release_target(mutation):
    c = configs()[-1]
    values = clients(c)
    values[2].mutate_receipt = mutation
    with pytest.raises(RuntimeFailure):
        run(c, values)
    lease = [json.loads(v) for (_, k), v in values[1].client.objects.items() if "/leases/" in k][0]
    assert lease["status"] == "running"


@pytest.mark.parametrize("c", configs(), ids=[p[2] for p in PAIRS])
def test_real_job_failure_never_looks_like_publication(c):
    values = clients(c)
    values[2].failure = "FAILED"
    with pytest.raises(RuntimeFailure, match="remote execution failed"):
        run(c, values)
    assert not any(a[1] == "runs/get-output" for a in values[2].calls)


def test_missing_receipt_signature_and_git_drift_fail():
    c = configs()[-1]
    values = clients(c)
    values[2].mutate_output = lambda o: o["notebook_output"].update(result='{"receipt":{},"signature":"bad"}')
    with pytest.raises(RuntimeFailure):
        run(c, values)
    values = clients(c)
    values[2].drift = True
    with pytest.raises(RuntimeFailure, match="drift"):
        run(c, values)
    assert not values[2].tokens


def test_input_is_frozen_across_retry_and_unknown_files_fail():
    c = configs()[-1]
    values = clients(c)
    path = c["source"]["landing_path"] + interval_for(c, context())["partition_key"] + "/"
    s3 = values[1].client
    raw = b"synthetic-parquet-bytes"
    s3.objects["landing-test", path + "orders+0+1.parquet"] = raw
    marker = json.loads(s3.objects["landing-test", path + "done.json"])
    etag = s3.get_object(Bucket="landing-test", Key=path + "orders+0+1.parquet")["ETag"]
    marker.update(file_count=1, total_bytes=len(raw), inventory_sha256=digest([["orders+0+1.parquet", len(raw), etag]]))
    s3.objects["landing-test", path + "done.json"] = canonical(marker)
    values[2].ambiguous = True
    with pytest.raises(TimeoutError):
        run(c, values)
    s3.objects["landing-test", path + "orders+0+1.parquet"] = b"changed-source"
    assert run(c, values)["published"]
    frozen = [v for (_, k), v in s3.objects.items() if "/objects/" in k]
    assert frozen == [raw]
    values = clients(c)
    values[1].client.objects["landing-test", path + "unrecognized.txt"] = b"unknown"
    with pytest.raises(RuntimeFailure, match="unknown"):
        run(c, values)


def test_missing_done_retries_but_permission_failure_is_not_pending():
    c = configs()[-1]
    values = clients(c)
    values[1].client.objects.clear()
    with pytest.raises(InputPending):
        run(c, values)
    values = clients(c)
    original = values[1].client.get_object
    def forbidden(Bucket, Key, **kw):
        if Bucket == "landing-test":
            raise StorageError("AccessDenied")
        return original(Bucket=Bucket, Key=Key, **kw)
    values[1].client.get_object = forbidden
    with pytest.raises(StorageError, match="AccessDenied"):
        run(c, values)


def test_unfinished_target_is_never_stolen_and_lost_owner_blocks_commit():
    storage = clients(configs()[-1])[1]
    key, _ = acquire(storage, "starhub.ods.orders", "first")
    with pytest.raises(RuntimeFailure, match="unfinished"):
        acquire(storage, "starhub.ods.orders", "second")
    runner = RemoteRunner(spec=deployment(), storage=storage, jobs=None, kms=None, spark=None, secret=None, metadata_connection=None)
    runner.request = {"base": "second", "lease_key": storage.root + key}
    with pytest.raises(RuntimeFailure, match="ownership"):
        runner.guard()


@pytest.mark.parametrize("frequency,expected", [("hourly", "2026122908"), ("daily", "20261229"),
                                                ("weekly", "20261228"), ("monthly", "202612")])
def test_partition_keys_respect_producer_contract(frequency, expected):
    c = configs()[-1]
    c["schedule"]["frequency"] = frequency
    assert interval_for(c, context())["partition_key"] == expected


@pytest.mark.parametrize("mutation", [lambda c: c["extras"].update(environment="prod"),
    lambda c: c["target"].update(catalog="other"), lambda c: c["source"].update(landing_path="outside/"),
    lambda c: c["source"].update(registered_schema=[]), lambda c: c["source"].update(password="hidden")])
def test_deployment_and_runtime_identity_are_checked_locally(mutation):
    c = configs()[-1]
    mutation(c)
    with pytest.raises(ValueError):
        validate_runtime_config(c, deployment())


def test_jdbc_windows_and_schema_types_are_validated():
    c = configs()[-2]
    binding = deployment()["jdbc_sources"]["source"]
    c["source"]["extract"].update(where="updated_at >= '{{ window_start }}' AND updated_at < '{{ window_end }}'")
    query = jdbc_query(c, interval_for(c, context()), binding)
    assert "{{" not in query and "2026-12-29 08:00:00" in query
    c["source"]["extract"]["where"] = "1=1; DROP TABLE orders"
    with pytest.raises(ValueError):
        jdbc_query(c, interval_for(c, context()), binding)
    c["source"]["registered_schema"][0]["type"] = "arbitrary_sql"
    with pytest.raises(ValueError):
        registered_columns(c)


@pytest.mark.parametrize("mode", ["cur", "chain", "hi", "di", "hf", "df"])
def test_warehouse_replays_only_complete_history_to_requested_boundary(mode):
    query, predicate, extensions = warehouse_query("starhub.ods.binlog", [{"column_name": "id", "target_type": "BIGINT"},
        {"column_name": "value", "target_type": "STRING"}], ["id"], mode=mode, baseline="2026122900", hour="2026122923", timezone="Asia/Singapore")
    assert "__landing_hour<='2026122923'" in query
    assert "__generation" in query and "__present_columns" in query
    if mode == "chain":
        assert "lead(" in query and "__valid_to" in query and len(extensions) == 3


def test_daily_warehouse_rejects_partial_day():
    with pytest.raises(ValueError, match="day-end"):
        warehouse_query("starhub.ods.binlog", [{"column_name": "id", "target_type": "BIGINT"}], ["id"],
                        mode="df", baseline="2026122900", hour="2026122915", timezone="UTC")


def test_jdbc_table_incremental_window_preserves_filter_and_mapping():
    c = configs()[-2]
    binding = deployment()["jdbc_sources"]["source"]
    c["source"]["extract"].update(load_mode="incr", incremental_column="updated_at", where="active=1 OR active=2",
        columns=[{"src_name": "order_id", "out_name": "id"}])
    query = jdbc_query(c, interval_for(c, context()), binding)
    assert "`order_id` AS `id`" in query
    assert "(active=1 OR active=2) AND (`updated_at`>='2026-12-29 08:00:00' AND `updated_at`<'2026-12-29 09:00:00')" in query
    c["source"]["extract"]["incremental_column"] = ""
    with pytest.raises(ValueError, match="identifier"):
        jdbc_query(c, interval_for(c, context()), binding)


def test_jdbc_incremental_sql_requires_both_windows_and_uses_fixed_source_timezone():
    c = configs()[-2]
    binding = deployment()["jdbc_sources"]["source"]
    c["source"]["extract"].update(mode="sql", load_mode="incr", sql="SELECT id FROM orders")
    with pytest.raises(ValueError, match="both explicit"):
        jdbc_query(c, interval_for(c, context()), binding)
    c["source"]["extract"]["sql"] = "SELECT id FROM orders WHERE ts>='{{window_start}}' AND ts<'{{window_end}}'"
    binding["timezone"] = "UTC"
    assert "2026-12-29 00:00:00" in jdbc_query(c, interval_for(c, context()), binding)


def test_jdbc_boolean_expression_flag_uses_the_source_expression_and_rejects_subqueries():
    c = configs()[-2]
    binding = deployment()["jdbc_sources"]["source"]
    c["source"]["extract"].update(columns=[{"src_name": "upper(name)", "out_name": "name", "expr": True}])
    assert "upper(name) AS `name`" in jdbc_query(c, interval_for(c, context()), binding)
    c["source"]["extract"]["columns"][0]["src_name"] = "(SELECT value FROM other.table)"
    with pytest.raises(ValueError, match="scalar read"):
        jdbc_query(c, interval_for(c, context()), binding)


@pytest.mark.parametrize("mutation", [lambda d: d.update(databricks_host="http://workspace.invalid"),
    lambda d: d.update(databricks_host="https://workspace.invalid/other"), lambda d: d.update(metastore_id=""),
    lambda d: d["jdbc_sources"]["source"].update(timezone="America/New_York")])
def test_deployment_rejects_ambiguous_workspace_metastore_and_source_timezone(mutation):
    spec = deployment()
    mutation(spec)
    with pytest.raises(ValueError):
        validate_deployment(spec)


@pytest.mark.parametrize("c", configs(), ids=[p[2] for p in PAIRS])
def test_remote_runner_dispatch_binds_publication_signature_and_reuses_receipt(c):
    values = clients(c)
    values[2].ambiguous = True
    with pytest.raises(TimeoutError):
        run(c, values)
    spec, storage, jobs, kms = values
    key = jobs.parameters["job_parameters"]["starhub_request_uri"].split(storage.bucket + "/", 1)[1]
    request = json.loads(storage.client.objects[storage.bucket, key])
    spark = SimpleNamespace(conf=SimpleNamespace(set=lambda *a: None),
                            sql=lambda text: SimpleNamespace(first=lambda: [spec["metastore_id"]]))
    runner = RemoteRunner(spec=spec, storage=storage, jobs=jobs, kms=kms, spark=spark,
                          secret=lambda r: None, metadata_connection=lambda b: None)
    calls = []
    def handler(config):
        calls.append(config["template_name"])
        return {"committed": True, "commit_id": "42"}, {"schema_verified": True, "checks_passed": True, "row_count": 0}
    runner.schema_load = runner.cdc_binlog = runner.cdc_ods = runner.collect_or_jdbc = handler
    args = dict(run_id=100, task_run_id=200, job_id=request["job"]["job_id"])
    result = runner.run(request, **args)
    assert result["receipt"]["binding_sha256"] == digest(request)
    assert runner.run(request, **args) == result
    assert calls == [c["template_name"]]
    spark.sql = lambda text: SimpleNamespace(first=lambda: ["different-metastore"])
    with pytest.raises(RuntimeFailure, match="metastore drift"):
        runner.run(request, **args)


@pytest.mark.parametrize("failure", ["signing", "quality", "commit"])
def test_remote_signing_or_quality_failure_cannot_produce_a_receipt(failure):
    c = configs()[-1]
    values = clients(c)
    values[2].ambiguous = True
    with pytest.raises(TimeoutError):
        run(c, values)
    spec, storage, jobs, kms = values
    request = json.loads(next(raw for (_, key), raw in storage.client.objects.items() if key.endswith("/request.json")))
    spark = SimpleNamespace(conf=SimpleNamespace(set=lambda *a: None), sql=lambda text: SimpleNamespace(first=lambda: [spec["metastore_id"]]))
    runner = RemoteRunner(spec=spec, storage=storage, jobs=jobs, kms=kms, spark=spark, secret=None, metadata_connection=None)
    runner.collect_or_jdbc = lambda config: ({"committed": failure != "commit", "commit_id": "42"}, {"schema_verified": True, "checks_passed": failure != "quality", "row_count": 0})
    def denied(**kwargs):
        raise RuntimeFailure("signing denied")
    kms.sign = denied
    with pytest.raises(RuntimeFailure, match="signing denied|evidence incomplete"):
        runner.run(request, run_id=100, task_run_id=200, job_id=request["job"]["job_id"])
    assert not any("/receipts/" in key for _, key in storage.client.objects)


@pytest.mark.parametrize("mutation", [{"revision": 2}, {"inventory_sha256": "changed"}])
def test_closed_partition_cannot_be_replaced(mutation):
    c = configs()[-1]
    values = clients(c)
    objects = values[1].client.objects
    key = next(iter(objects))
    objects[key] = canonical({**json.loads(objects[key]), **mutation})
    with pytest.raises(RuntimeFailure):
        run(c, values)
    assert not values[2].tokens


@pytest.mark.parametrize("empty", [True, False])
def test_airflow_jdbc_reuses_closed_partition_across_releases(empty):
    from starhub_runtime.jdbc import publish
    c = configs()[3]
    spec = deployment()
    storage = Storage(MemoryS3(), spec["execution_bucket"], spec["execution_prefix"])
    interval = interval_for(c, context())
    identity = publish(c, interval, spec, storage, lambda *_: [] if empty else [b"data"])
    spec["timeout_seconds"] += 1
    c["publish_version"] += 1
    fail = lambda *_: pytest.fail("must not extract again")
    assert publish(c, interval, spec, storage, fail) == identity
    from starhub_runtime.execution import freeze_inputs
    frozen = freeze_inputs(c, interval, spec, storage, "another")
    assert frozen["marker"]["file_count"] == (0 if empty else 1)
    c["source"]["extract"]["source_table"] = "other"
    with pytest.raises(RuntimeFailure, match="incompatible"):
        publish(c, interval, spec, storage, fail)


def test_missing_inventory_never_reaches_load():
    c = configs()[-1]
    values = clients(c)
    objects = values[1].client.objects
    key = next(iter(objects))
    marker = json.loads(objects[key])
    del marker["inventory_sha256"]
    objects[key] = canonical(marker)
    with pytest.raises(RuntimeFailure, match="inventory_sha256"):
        run(c, values)
    assert not values[2].tokens


def test_jdbc_ods_requires_landing_before_submit():
    c = configs()[3]
    values = clients(c)
    part = interval_for(c, context())["partition_key"]
    del values[1].client.objects["landing-test", c["source"]["landing_path"] + part + "/done.json"]
    with pytest.raises(InputPending):
        run(c, values)
    assert not values[2].tokens


@pytest.mark.parametrize("case", ["missing", "partial", "wrong_hour", "wrong_instance", "bad_signature"])
def test_binlog_blocked_before_submit_without_matching_schema(case):
    c = configs()[1]
    values = clients(c)
    objects = values[1].client.objects
    key = next(k for k in objects if "/publications/" in k[1] and not k[1].endswith("latest.json"))
    proof = json.loads(objects[key])
    if case == "missing":
        del objects[key]
    elif case == "partial":
        lease_key = next(k for k in objects if "/leases/" in k[1])
        objects[lease_key] = canonical({**json.loads(objects[lease_key]), "status": "finalizing"})
        del objects[next(k for k in objects if k[1].endswith("/completed.json"))]
    elif case == "bad_signature":
        obj = next(k for k in objects if k[1].endswith(proof["receipt_key"]))
        objects[obj] = canonical({**json.loads(objects[obj]), "signature": "AAAA"})
    else:
        obj = next(k for k in objects if k[1].endswith("/request.json"))
        request = json.loads(objects[obj])
        if case == "wrong_hour":
            request["interval"]["partition_key"] = "2026122808"
        else:
            request["config"]["source"]["instance"] = "other"
        objects[obj] = canonical(request)
    with pytest.raises((InputPending, RuntimeFailure)):
        run(c, values)
    assert not values[2].tokens


@pytest.mark.parametrize("c", configs())
def test_final_operator_retries_only_missing_ack(c, monkeypatch):
    from starhub_runtime import execution
    spec, storage, jobs, kms = clients(c)
    attempts = []

    def post(config, ctx, base, status):
        attempts.append((base, status))
        if len(attempts) == 1:
            raise TimeoutError("response lost")

    monkeypatch.setattr(execution, "report_load", post)

    def task():
        return execution.execute_and_report(c, context(), spec, storage=storage, jobs=jobs, kms=kms)

    if c["run_kind"] == "schema_load":
        assert task()["published"] and not attempts
        return
    with pytest.raises(TimeoutError):
        task()
    assert task()["historical"]
    assert len(attempts) == 2 and attempts[0] == attempts[1]
    assert len([call for call in jobs.calls if call[1] == "run-now"]) == 1


def test_failed_receipt_cannot_turn_task_green(monkeypatch):
    from starhub_runtime import execution
    c = configs()[-1]
    spec, storage, jobs, kms = clients(c)
    jobs.failure = "FAILED"
    statuses = []
    monkeypatch.setattr(execution, "report_load", lambda c, ctx, base, status: statuses.append(status))
    with pytest.raises(execution.RemoteFailed):
        execution.execute_and_report(c, context(), spec, storage=storage, jobs=jobs, kms=kms)
    assert statuses == ["failed"]


@pytest.mark.parametrize("code,persisted,identity", [(200, True, "a"), (200, False, "a"), (200, True, "b"), (302, True, "a")])
def test_report_requires_matching_ack(monkeypatch, code, persisted, identity):
    import sys
    from types import SimpleNamespace
    from starhub_runtime.execution import report_load, RuntimeFailure

    conn = SimpleNamespace(host="https://manager.example", password="x" * 32)
    hook = SimpleNamespace(get_connection=lambda name: conn)
    monkeypatch.setitem(sys.modules, "airflow.sdk", SimpleNamespace(BaseHook=hook))

    def post(url, **kwargs):
        assert url == conn.host + "/api/v1/internal/load-records"
        assert kwargs["allow_redirects"] is False and kwargs["json"]["airflow_run_id"] == "run"
        assert kwargs["headers"]["Authorization"] == "Bearer " + conn.password
        return SimpleNamespace(status_code=code, json=lambda: dict(
            persisted=persisted, execution_id=identity * 64, status="ok"))

    monkeypatch.setitem(sys.modules, "requests", SimpleNamespace(post=post))
    args = ({"dag_id": "dag"}, {"run_id": "run"}, "a" * 64, "ok")
    if code == 200 and persisted and identity == "a":
        report_load(*args)
    else:
        with pytest.raises(RuntimeFailure):
            report_load(*args)


@pytest.mark.parametrize("config", configs()[3:])
def test_weekly_landing_uses_monday_key(config):
    config["schedule"]["frequency"] = "weekly"
    assert interval_for(config, context())["partition_key"] == "20261228"


def test_schema_pending_failure_and_repaired_completion():
    from starhub_runtime.execution import schema_ready, schema_failure_key
    c = configs()[1]
    spec, storage, jobs, kms = clients(c)
    interval = interval_for(c, context())
    objects = storage.client.objects
    key = next(k for k in objects if "/publications/" in k[1] and not k[1].endswith("latest.json"))
    index = objects.pop(key)
    assert not schema_ready(storage, kms, spec, c, interval)
    storage.immutable(schema_failure_key(spec, c, interval), {"failed": True})
    with pytest.raises(RuntimeFailure, match="Schema task failed"):
        schema_ready(storage, kms, spec, c, interval)
    objects[key] = index
    ack = next(k for k in objects if k[1].endswith("/completed.json"))
    del objects[ack]
    assert schema_ready(storage, kms, spec, c, interval)
    assert objects[ack] == index
