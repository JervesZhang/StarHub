"""Delivery regressions: daily dependency, extraction boundaries and old retries."""
import base64
from datetime import timedelta
from contextlib import nullcontext
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from fixtures import configs, deployment
from fakes import FakeKMS
from test_runtime import clients, context
from starhub_runtime.contracts import InputPending, RuntimeFailure, canonical, digest, interval_for, validate_runtime_config
from starhub_runtime.execution import execute
from starhub_runtime.remote import RemoteRunner
from starhub_runtime.sql import jdbc_query


def daily_config(mode):
    config = configs()[2]
    config["target"]["warehouse_mode"] = mode
    config["schedule"].update(frequency="daily", cron="5 0 * * *", run_at="00:05")
    return config


def seed_day(storage, spec, config, *, missing=None):
    target = ".".join((spec["catalog"], spec["schema"], config["source"]["binlog_ods_table"]))
    for hour in range(24):
        if hour == missing:
            continue
        part = f"20261229{hour:02d}"
        request = {"schema_receipt_sha256": digest(part), "config": {"template_name": "cdc_binlog_load"}, "target": target,
                   "interval": {"partition_key": part}}
        base = digest(request)
        storage.immutable("runs/" + base + "/request.json", request)
        receipt = {"target": target, "interval": {"partition_key": part},
                   "binding_sha256": digest(request),
                   "publication": {"committed": True, "commit_id": str(hour + 1)},
                   "quality": {"schema_verified": True, "checks_passed": True, "row_count": 0}}
        signature = FakeKMS().sign(Message=hashlib.sha256(canonical(receipt)).digest())["Signature"]
        key = "test-binlog-receipts/" + part + ".json"
        storage.immutable(key, {"receipt": receipt, "signature": base64.b64encode(signature).decode()})
        storage.immutable("publications/" + digest(target) + "/" + part + ".json",
                          {"base": base, "target": target, "interval": {"partition_key": part},
                           "receipt_key": key, "receipt_sha256": digest(receipt)})
    return target


@pytest.mark.parametrize("mode", ["di", "df"])
@pytest.mark.parametrize("missing", [0, 7, 23])
def test_any_failed_or_missing_binlog_hour_blocks_daily_submission_without_target_lease(mode, missing):
    config = daily_config(mode)
    spec, storage, jobs, kms = clients(config)
    seed_day(storage, spec, config, missing=missing)
    with pytest.raises(InputPending, match=f"BinlogHourNotPublished.*20261229{missing:02d}"):
        execute(config, context(), spec, storage=storage, jobs=jobs, kms=kms)
    assert not jobs.tokens
    assert not any("/leases/" in key for _, key in storage.client.objects)


@pytest.mark.parametrize("mode", ["di", "df"])
def test_daily_run_requires_and_accepts_all_24_successful_empty_binlog_hours(mode):
    config = daily_config(mode)
    spec, storage, jobs, kms = clients(config)
    seed_day(storage, spec, config)
    result = execute(config, context(), spec, storage=storage, jobs=jobs, kms=kms)
    assert result["published"] is True
    request = next(json.loads(raw) for (_, key), raw in storage.client.objects.items()
                   if key.endswith("/request.json") and json.loads(raw).get("config", {}).get("template_name") == "cdc_ods_load")
    assert request["interval"] == {"start": "2026-12-28T16:00:00+00:00", "end": "2026-12-29T16:00:00+00:00",
        "partition_key": "20261229", "timezone": "Asia/Singapore", "source_start_hour": "2026122900", "source_end_hour": "2026122923"}
    assert len(jobs.tokens) == 1


def test_unfinished_binlog_retry_blocks_daily_run_even_when_older_hour_proofs_exist():
    config = daily_config("df")
    spec, storage, jobs, kms = clients(config)
    source = seed_day(storage, spec, config)
    storage.put("leases/" + digest(source) + ".json", {"target": source, "owner": "failed-binlog", "status": "running"})
    with pytest.raises(InputPending, match="BinlogExecutionUnfinished"):
        execute(config, context(), spec, storage=storage, jobs=jobs, kms=kms)
    assert not jobs.tokens


@pytest.mark.parametrize("mutation", ["failed_quality", "wrong_template"])
def test_failed_or_non_binlog_signed_publication_cannot_satisfy_daily_dependency(mutation):
    config = daily_config("df")
    spec, storage, jobs, kms = clients(config)
    source = seed_day(storage, spec, config)
    proof_key = "publications/" + digest(source) + "/2026122907.json"
    proof, _ = storage.get(proof_key)
    envelope, _ = storage.get(proof["receipt_key"])
    if mutation == "wrong_template":
        request, _ = storage.get("runs/" + proof["base"] + "/request.json")
        request["config"]["template_name"] = "jdbc_ods_load"
        storage.client.objects[storage.bucket, storage.root + "runs/" + proof["base"] + "/request.json"] = canonical(request)
        envelope["receipt"]["binding_sha256"] = digest(request)
    else:
        envelope["receipt"]["quality"]["checks_passed"] = False
    envelope["signature"] = base64.b64encode(kms.sign(Message=hashlib.sha256(canonical(envelope["receipt"])).digest())["Signature"]).decode()
    proof["receipt_sha256"] = digest(envelope["receipt"])
    storage.client.objects[storage.bucket, storage.root + proof["receipt_key"]] = canonical(envelope)
    storage.client.objects[storage.bucket, storage.root + proof_key] = canonical(proof)
    with pytest.raises(RuntimeFailure, match="BinlogHourProofInvalid.*2026122907"):
        execute(config, context(), spec, storage=storage, jobs=jobs, kms=kms)
    assert not jobs.tokens
    assert not any("/leases/" in key for _, key in storage.client.objects)


def test_daily_dependency_recovers_after_missing_hour_is_published():
    config = daily_config("di")
    spec, storage, jobs, kms = clients(config)
    seed_day(storage, spec, config, missing=7)
    with pytest.raises(InputPending):
        execute(config, context(), spec, storage=storage, jobs=jobs, kms=kms)
    seed_day(storage, spec, config)
    assert execute(config, context(), spec, storage=storage, jobs=jobs, kms=kms)["published"]


def test_remote_daily_handler_checks_dependency_before_metadata_or_ddl():
    config = daily_config("df")
    spec, storage, _, kms = clients(config)
    runner = RemoteRunner(spec=spec, storage=storage, jobs=None, kms=kms, spark=None, secret=None, metadata_connection=None)
    runner.request = {"target": "starhub.ods.daily", "interval": interval_for(config, context())}
    with pytest.raises(InputPending, match="BinlogHourNotPublished"):
        runner.cdc_ods(config)


def test_hourly_di_df_is_rejected_during_local_validation():
    config = configs()[2]
    config["target"]["warehouse_mode"] = "df"
    with pytest.raises(ValueError, match="daily scheduling"):
        validate_runtime_config(config, deployment())


@pytest.mark.parametrize("mode", ["di", "df"])
def test_daily_remote_warehouse_uses_day_end_source_and_daily_target_partition(mode, monkeypatch):
    config = daily_config(mode)
    spec, storage, _, kms = clients(config)
    seed_day(storage, spec, config)
    columns = [{"column_name": "id", "target_type": "BIGINT", "column_comment": ""}]
    snapshot = SimpleNamespace(version=1, history=[], source={"evolved_version": 1,
        "primary_keys": ["id"], "table_comment": ""})
    monkeypatch.setattr("starhub_runtime.remote.source_lock", lambda *args: nullcontext())
    snapshot.source["columns_json"] = columns
    monkeypatch.setattr("starhub_runtime.remote.converged_schema", lambda row, key: row)
    monkeypatch.setattr("starhub_runtime.remote.capture", lambda *args: snapshot)
    monkeypatch.setattr("starhub_runtime.remote.desired_columns", lambda *args: columns)
    target = SimpleNamespace(verify=lambda *args: columns, reconcile=lambda *args, **kwargs: columns)
    monkeypatch.setattr("starhub_runtime.remote.DeltaTarget", lambda *args: target)
    monkeypatch.setattr("starhub_runtime.remote.WarehouseTarget", lambda *args: target)
    spark = SimpleNamespace(table=lambda *args: SimpleNamespace(columns=["__partition_key"]),
        sql=lambda *args: SimpleNamespace(first=lambda: {"version": 24}, count=lambda: 0))
    runner = RemoteRunner(spec=spec, storage=storage, jobs=None, kms=kms, spark=spark, secret=None, metadata_connection=None)
    runner.request = {"target": "starhub.ods.daily", "interval": interval_for(config, context())}
    runner.metadata = lambda *args: nullcontext((None, spec["cdc_sources"]["source"]))
    calls = []
    runner.source_history = lambda fqn, binding, hour: calls.append(("source", hour)) or (24, "proof")
    runner.commit = lambda fqn, query, predicate: calls.append(("commit", query, predicate)) or 25
    runner.guard = lambda: None
    runner.assert_no_rows = lambda query: None
    publication, quality = runner.cdc_ods(config)
    assert calls[0] == ("source", "2026122923")
    assert calls[1][2] == "`__partition_key`='20261229'" and "VERSION AS OF 24" in calls[1][1]
    assert publication["committed"] and quality["checks_passed"] and publication["schema_version"] == 1
    newer = SimpleNamespace(version=2, history=[], source={**snapshot.source, "evolved_version": 2})
    snapshots = iter([snapshot, newer])
    monkeypatch.setattr("starhub_runtime.remote.capture", lambda *args: next(snapshots))
    with pytest.raises(RuntimeFailure, match="latest schema changed"):
        runner.cdc_ods(config)
    assert sum(call[0] == "commit" for call in calls) == 1


@pytest.mark.parametrize("frequency,start,end", [
    ("hourly", "2026-12-29 08:00:00", "2026-12-29 09:00:00"),
    ("daily", "2026-12-29 00:00:00", "2026-12-30 00:00:00"),
    ("weekly", "2026-12-28 00:00:00", "2027-01-04 00:00:00"),
    ("monthly", "2026-12-01 00:00:00", "2027-01-01 00:00:00")])
@pytest.mark.parametrize("mode", ["table", "sql"])
def test_incremental_jdbc_window_ignores_cron_delay(frequency, start, end, mode):
    config = configs()[-2]
    config["schedule"]["frequency"] = frequency
    config["source"]["extract"].update(mode=mode, load_mode="incr", incremental_column="updated_at",
        sql="SELECT id FROM orders WHERE updated_at>='{{ window_start }}' AND updated_at<'{{ window_end }}'")
    ctx = {key: value + timedelta(minutes=5) for key, value in context().items()}
    query = jdbc_query(config, interval_for(config, ctx), clients(config)[0]["jdbc_sources"]["source"])
    assert start in query and end in query


@pytest.mark.parametrize("mode", ["table", "sql"])
def test_full_jdbc_adds_no_time_predicate_and_is_independent_of_interval(mode):
    config = configs()[-2]
    config["source"]["extract"].update(mode=mode, load_mode="full", incremental_column="updated_at",
                                       where="active=1", sql="SELECT id FROM orders WHERE active=1")
    binding = clients(config)[0]["jdbc_sources"]["source"]
    first = jdbc_query(config, interval_for(config, context()), binding)
    later = {key: value + timedelta(days=10) for key, value in context().items()}
    assert jdbc_query(config, interval_for(config, later), binding) == first
    assert "updated_at" not in first and "active=1" in first


def test_completed_old_retry_never_moves_latest_or_takes_newer_execution_lease():
    config = configs()[-2]
    spec, storage, jobs, kms = clients(config)
    jobs.commit_id_for_run = lambda run_id: str(run_id)
    def run(ctx):
        return execute(config, ctx, spec, storage=storage, jobs=jobs, kms=kms)
    run(context())
    later = {key: value + timedelta(hours=1) for key, value in context().items()}
    run(later)
    before = dict(storage.client.objects)
    result = run(context())
    assert result["published"] and result["historical"] and not result["current"] and result["commit_id"] == "100"
    assert storage.client.objects == before
    assert len(jobs.tokens) == 2
    target = ".".join((spec["catalog"], spec["schema"], config["target"]["ods_table"]))
    lease_key = "leases/" + digest(target) + ".json"
    _, etag = storage.get(lease_key)
    storage.put(lease_key, {"target": target, "owner": "new-running-owner", "status": "running"}, etag=etag)
    before = dict(storage.client.objects)
    assert run(context())["historical"]
    assert storage.client.objects == before


def test_pre_upgrade_completed_execution_replays_existing_verified_index_without_writes():
    config = configs()[-2]
    spec, storage, jobs, kms = clients(config)
    execute(config, context(), spec, storage=storage, jobs=jobs, kms=kms)
    completion_key = next(key for _, key in storage.client.objects if key.endswith("/completed.json"))
    del storage.client.objects[storage.bucket, completion_key]
    before = dict(storage.client.objects)
    result = execute(config, context(), spec, storage=storage, jobs=jobs, kms=kms)
    assert result["historical"] and result["current"]
    assert storage.client.objects == before


def test_old_receipt_without_completion_proof_has_explicit_error_and_preserves_latest():
    config = configs()[-2]
    spec, storage, jobs, kms = clients(config)
    execute(config, context(), spec, storage=storage, jobs=jobs, kms=kms)
    for bucket, key in list(storage.client.objects):
        if key.endswith("/completed.json") or ("/publications/" in key and not key.endswith("/latest.json")):
            del storage.client.objects[bucket, key]
    before = dict(storage.client.objects)
    with pytest.raises(RuntimeFailure, match="HistoricalExecutionUnconfirmed.*latest unchanged.*recovery required"):
        execute(config, context(), spec, storage=storage, jobs=jobs, kms=kms)
    assert storage.client.objects == before


def test_rollback_artifact_upload_includes_required_hidden_ignore():
    import yaml
    # Assert the workflow setting that controls the actual artifact file selection.
    root = Path(__file__).resolve().parents[3]
    workflow = yaml.safe_load((root / ".github/workflows/starhub-code-release.yml").read_text(encoding="utf-8"))
    upload = next(step for step in workflow["jobs"]["release"]["steps"]
                  if step.get("uses") == "actions/upload-artifact@v4" and step.get("with", {}).get("path") == "bundle/")
    assert upload["with"]["include-hidden-files"] is True


def test_downloaded_complete_bundle_passes_rollback_validation(tmp_path):
    import shutil
    from release_code import artifact_files, build
    build(deployment(), tmp_path / "built", "b" * 40)
    shutil.copytree(tmp_path / "built", tmp_path / "downloaded")
    _, files, _ = artifact_files(tmp_path / "downloaded")
    assert files["starhub/dags/.airflowignore"] == b"_code\nconfigs\n"
