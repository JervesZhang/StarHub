"""Durable, fail-closed remote execution, immutable inputs and publication verification."""
from __future__ import annotations

import base64
from contextlib import contextmanager
import hashlib
import json
import logging
import re
import time
import uuid
from datetime import datetime, timedelta
from urllib.parse import urlsplit

from .contracts import (InputPending, RuntimeFailure, canonical, digest, interval_for,
                        prefix, validate_runtime_config, workspace_host)

LOG = logging.getLogger("starhub.runtime")
MAX_JSON = 2 * 1024 * 1024
MAX_OBJECT = 128 * 1024 * 1024


def error_code(error):
    return str(getattr(error, "response", {}).get("Error", {}).get("Code", ""))


class Storage:
    def __init__(self, client, bucket, root):
        self.client, self.bucket, self.root = client, bucket, prefix(root)

    def call(self, action, **kwargs):
        try:
            result = getattr(self.client, action)(**kwargs)
        except Exception as error:
            LOG.error("component=s3 action=%s code=%s", action, error_code(error) or type(error).__name__)
            raise
        metadata = result.get("ResponseMetadata", {})
        LOG.info("component=s3 action=%s request_id=%s retries=%s", action,
                 metadata.get("RequestId"), metadata.get("RetryAttempts", 0))
        return result

    def read(self, bucket, key, *, limit=MAX_JSON, version=None, etag=None):
        kwargs = {"Bucket": bucket, "Key": key}
        if version:
            kwargs["VersionId"] = version
        if etag:
            kwargs["IfMatch"] = etag
        response = self.call("get_object", **kwargs)
        body = response["Body"]
        try:
            raw = body.read(limit + 1)
        finally:
            body.close()
        if len(raw) > limit:
            raise RuntimeFailure("object exceeds execution bound")
        return raw, response

    def get(self, key):
        try:
            raw, response = self.read(self.bucket, self.root + key)
        except Exception as error:
            if error_code(error) in {"NoSuchKey", "404", "NotFound"}:
                return None, None
            raise
        return json.loads(raw), response["ETag"]

    def put(self, key, value, *, etag=None):
        return self.call("put_object", Bucket=self.bucket, Key=self.root + key,
                         Body=canonical(value), ContentType="application/json",
                         **({"IfMatch": etag} if etag else {"IfNoneMatch": "*"}))["ETag"]

    def immutable(self, key, value):
        try:
            self.put(key, value)
        except Exception as error:
            if error_code(error) not in {"PreconditionFailed", "412", "ConditionalRequestConflict", "409"}:
                raise
            existing, _ = self.get(key)
            if canonical(existing) != canonical(value):
                raise RuntimeFailure("immutable execution object collision") from None


class Jobs:
    def __init__(self, client):
        self.client = client

    def call(self, method, path, **kwargs):
        # Public provider methods preserve its endpoint construction and retries.
        if (method, path) == ("POST", "run-now"):
            result = {"run_id": self.client.run_now(kwargs)}
        elif (method, path) == ("POST", "runs/repair"):
            result = {"repair_id": self.client.repair_run(kwargs)}
        elif (method, path) == ("GET", "runs/get"):
            if kwargs.get("include_history"):
                # Provider get_run has no include_history argument; recovery needs repair history.
                result = self.client._do_api_call((method, "2.2/jobs/runs/get"), {**kwargs, "include_history": "true"})
            else:
                result = self.client.get_run(kwargs["run_id"])
        elif (method, path) == ("GET", "runs/get-output"):
            result = self.client.get_run_output(kwargs["run_id"])
        elif (method, path) == ("GET", "get"):
            # No public get_job in the pinned provider. It prepends api/ itself.
            result = self.client._do_api_call((method, "2.2/jobs/get"), kwargs)
        else:
            raise RuntimeFailure("unsupported remote Job operation")
        LOG.info("component=databricks action=%s run_id=%s", path, result.get("run_id"))
        return result


def evidence_clients(spec):
    from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
    def client(kind):
        return AwsBaseHook(aws_conn_id=spec["aws_connection_id"], client_type=kind,
                           region_name=spec["aws_region"]).get_conn()
    return Storage(client("s3"), spec["execution_bucket"], spec["execution_prefix"]), client("kms")


@contextmanager
def services(spec):
    from airflow.providers.databricks.hooks.databricks import DatabricksHook
    storage, kms = evidence_clients(spec)
    hook = DatabricksHook(databricks_conn_id=spec["databricks_connection_id"])
    conn = hook.databricks_conn
    if (conn.schema not in (None, "", "https") or conn.port not in (None, 443) or
            workspace_host("https://" + hook.host) != workspace_host(spec["databricks_host"])):
        raise RuntimeFailure("Airflow Databricks workspace host drift")
    assignment = hook._do_api_call(("GET", "2.1/unity-catalog/current-metastore-assignment"), {})
    if assignment.get("metastore_id") != spec["metastore_id"]:
        raise RuntimeFailure("Airflow Unity Catalog metastore drift")
    jobs = Jobs(hook)
    yield {"storage": storage,
           "jobs": jobs, "kms": kms}


def verify_job(jobs, binding):
    response = jobs.call("GET", "get", job_id=binding["job_id"])
    settings = response.get("settings", {})
    if (response.get("job_id") != binding["job_id"] or digest(settings) != binding["settings_sha256"] or
            settings.get("git_source", {}).get("git_commit") != binding["git_commit"]):
        raise RuntimeFailure("remote Job settings/Git identity drift")
    tasks = settings.get("tasks", [])
    if binding["task_key"] not in [t.get("task_key") for t in tasks]:
        raise RuntimeFailure("pinned remote task missing")


def freeze_inputs(config, interval, spec, storage, base):
    key = f"runs/{base}/inputs.json"
    existing, _ = storage.get(key)
    if existing is not None:
        if existing.get("config_sha256") != digest(config) or existing.get("interval") != interval:
            raise RuntimeFailure("frozen input identity mismatch")
        return existing
    # Warehouse jobs read immutable Delta versions, captured by the remote runner under the target lease.
    result = {"config_sha256": digest(config), "interval": interval, "files": [], "marker": None}
    if config["ingest_type"] == "cdc" and config["run_kind"] == "ods_load":
        storage.immutable(key, result)
        return result
    source = config["source"]
    landing = spec["landings"][config["extras"]["s3_source"]]
    path = prefix(source["landing_path"])
    if config["template_name"] == "cdc_binlog_load":
        path += ("cdc." + source["instance"] + "." + source["schema"] + "." + source["table"]
                 if landing.get("table_directory", "table") == "topic" else source["table"]) + "/"
    # CDC S3 Sink hourly partition syntax is explicit in the reviewed deployment.
    folder = landing.get("partition_prefix", "") if config["ingest_type"] == "cdc" else ""
    if folder not in {"", "hr="}:
        raise RuntimeFailure("invalid reviewed partition prefix")
    path += folder + interval["partition_key"] + "/"
    try:
        marker_raw, marker_response = storage.read(landing["bucket"], path + "done.json")
    except Exception as error:
        if error_code(error) in {"NoSuchKey", "404", "NotFound"}:
            raise InputPending("responsible partition done marker missing") from None
        raise
    marker = json.loads(marker_raw)
    if config["ingest_type"] == "jdbc":
        from .jdbc import publication_id
        if marker.get("producer") != "starhub-jdbc" or marker.get("publication_id") != publication_id(config, interval, spec):
            raise RuntimeFailure("incompatible JDBC publication")
    if (marker.get("partition_key", marker.get("hour")) != interval["partition_key"] or
            marker.get("timezone") != interval["timezone"] or
            marker.get("producer") not in landing.get("producers", [])):
        raise RuntimeFailure("done marker identity/producer mismatch")
    for name, minimum in (("revision", 1), ("file_count", 0), ("total_bytes", 0)):
        if type(marker.get(name)) is not int or marker[name] < minimum:
            raise RuntimeFailure("invalid done marker statistics")
    if marker["revision"] != 1:
        raise RuntimeFailure("only initial Landing publication is supported")
    if marker["file_count"] > 1000:
        raise RuntimeFailure("input file count exceeds execution bound")
    files, continuation, seen = [], None, set()
    while True:
        kwargs = {"Bucket": landing["bucket"], "Prefix": path}
        if continuation:
            kwargs["ContinuationToken"] = continuation
        page = storage.call("list_objects_v2", **kwargs)
        for item in page.get("Contents", []):
            name = item["Key"]
            if name == path + "done.json":
                continue
            suffix = ".json" if config["run_kind"] == "schema_load" else ".parquet"
            if name in seen or not name.startswith(path) or "/" in name[len(path):] or not name.endswith(suffix):
                raise RuntimeFailure("unknown/duplicate object in responsible directory")
            seen.add(name)
            if item["Size"] < 1 or item["Size"] > MAX_OBJECT or len(seen) > marker["file_count"]:
                raise RuntimeFailure("input size/count exceeds marker or execution bound")
            files.append(item)
        if not page.get("IsTruncated"):
            break
        token = page.get("NextContinuationToken")
        if not token or token == continuation:
            raise RuntimeFailure("invalid input listing continuation")
        continuation = token
    if len(files) != marker["file_count"] or sum(f["Size"] for f in files) != marker["total_bytes"]:
        raise RuntimeFailure("done marker count/bytes mismatch")
    inventory = sorted([f["Key"][len(path):], f["Size"], f["ETag"]] for f in files)
    if hashlib.sha256(json.dumps(inventory, separators=(",", ":")).encode()).hexdigest() != marker.get("inventory_sha256"):
        raise RuntimeFailure("missing or mismatched inventory_sha256")
    for item in sorted(files, key=lambda f: f["Key"]):
        raw, response = storage.read(landing["bucket"], item["Key"], limit=MAX_OBJECT, etag=item["ETag"])
        if len(raw) != item["Size"]:
            raise RuntimeFailure("source object size changed")
        sha = hashlib.sha256(raw).hexdigest()
        extension = item["Key"].rsplit(".", 1)[-1]
        frozen_key = f"objects/{sha}.{extension}"
        try:
            storage.call("put_object", Bucket=storage.bucket, Key=storage.root + frozen_key,
                         Body=raw, IfNoneMatch="*", Metadata={"sha256": sha})
        except Exception as error:
            if error_code(error) not in {"PreconditionFailed", "412"}:
                raise
            old, _ = storage.read(storage.bucket, storage.root + frozen_key, limit=MAX_OBJECT)
            if old != raw:
                raise RuntimeFailure("frozen content hash collision") from None
        result["files"].append({"uri": f"s3://{storage.bucket}/{storage.root}{frozen_key}", "sha256": sha,
                                "size": len(raw), "source_key": item["Key"], "source_etag": response["ETag"]})
    latest_raw, _ = storage.read(landing["bucket"], path + "done.json", etag=marker_response["ETag"])
    if latest_raw != marker_raw:
        raise RuntimeFailure("done marker changed while freezing inputs")
    result["marker"] = marker
    storage.immutable(key, result)
    return result


def acquire(storage, target, owner, *, observed=None):
    key = "leases/" + digest(target) + ".json"
    # Execution entry captures this before probing durable history. Never replace
    # that CAS expectation with a newer owner's ETag after the probes finish.
    prior, etag = storage.get(key) if observed is None else observed
    if prior is not None and prior.get("owner") == owner and prior.get("status") in {"running", "finalizing"}:
        return key, etag
    if prior is not None and prior.get("status") not in {"completed", "aborted_unsubmitted"}:
        raise RuntimeFailure("target owned by unfinished execution; recovery required")
    try:
        new_etag = storage.put(key, {"owner": owner, "target": target, "status": "running"}, etag=etag)
    except Exception as error:
        if observed is None or error_code(error) not in {"PreconditionFailed", "412", "ConditionalRequestConflict", "409"}:
            raise
        raise RuntimeFailure(f"ExecutionAcquisitionConflict: base={owner}; target lease changed after historical verification; "
                             "latest unchanged; recovery required") from error
    return key, new_etag


def assert_owner(storage, lease_key, owner, *, statuses=("running",)):
    lease, etag = storage.get(lease_key)
    if not lease or lease.get("owner") != owner or lease.get("status") not in statuses:
        raise RuntimeFailure("target ownership lost")
    return lease, etag


def verify_receipt(output, request, spec, storage, kms, run_id, task_run_id):
    try:
        envelope = json.loads(output["notebook_output"]["result"])
        receipt = envelope["receipt"]
        signature = base64.b64decode(envelope["signature"], validate=True)
    except (KeyError, ValueError, TypeError):
        raise RuntimeFailure("remote success has no valid signed publication receipt") from None
    expected = {"binding_sha256": digest(request), "config_sha256": digest(request["config"]),
                "run_id": run_id, "task_run_id": task_run_id,
                "task_key": request["job"]["task_key"], "git_commit": request["job"]["git_commit"],
                "interval": request["interval"], "target": request["target"]}
    if any(receipt.get(key) != value for key, value in expected.items()):
        raise RuntimeFailure("publication receipt identity mismatch")
    verified = kms.verify(KeyId=spec["receipt_key_arn"], Message=hashlib.sha256(canonical(receipt)).digest(),
                          MessageType="DIGEST", SigningAlgorithm="RSASSA_PSS_SHA_256", Signature=signature)
    if verified.get("SignatureValid") is not True:
        raise RuntimeFailure("publication receipt signature invalid")
    quality, publication = receipt.get("quality", {}), receipt.get("publication", {})
    if (quality.get("schema_verified") is not True or quality.get("checks_passed") is not True or
            type(quality.get("row_count")) is not int or quality["row_count"] < 0 or
            publication.get("committed") is not True or not publication.get("commit_id")):
        raise RuntimeFailure("business publication/quality evidence incomplete")
    if request["config"]["ingest_type"] == "jdbc" and publication.get("inputs_sha256") != digest(request["inputs"]):
        raise RuntimeFailure("JDBC receipt not bound to Landing")
    artifacts = receipt.get("artifacts")
    if not isinstance(artifacts, list) or not artifacts:
        raise RuntimeFailure("publication artifact evidence missing")
    for artifact in artifacts:
        uri = urlsplit(artifact.get("uri", ""))
        if uri.scheme != "s3" or uri.netloc != storage.bucket or not uri.path[1:].startswith(storage.root + "runs/" + request["base"] + "/"):
            raise RuntimeFailure("publication artifact outside execution binding")
        try:
            raw, _ = storage.read(uri.netloc, uri.path[1:])
        except Exception as error:
            if error_code(error) in {"NoSuchKey", "404", "NotFound"}:
                raise RuntimeFailure(f"publication artifact missing: {artifact['uri']}; recovery required") from error
            raise
        if hashlib.sha256(raw).hexdigest() != artifact.get("sha256"):
            raise RuntimeFailure("publication artifact hash mismatch")
        document = json.loads(raw)
        if document.get("publication") != publication or document.get("quality") != quality or document.get("binding_sha256") != digest(request):
            raise RuntimeFailure("artifact and signed receipt disagree")
    return receipt


def source_hour_receipt(storage, kms, spec, target, hour):
    """A successful signed binlog business publication, including empty hours."""
    proof, _ = storage.get("publications/" + digest(target) + "/" + hour + ".json")
    if not proof:
        raise InputPending(f"BinlogHourNotPublished: {target} hour={hour}; failed/missing hour blocks warehouse execution")
    if proof.get("target") != target or proof.get("interval", {}).get("partition_key") != hour:
        raise RuntimeFailure(f"BinlogHourProofInvalid: {target} hour={hour}")
    request, _ = storage.get("runs/" + str(proof.get("base", "")) + "/request.json")
    if (not request or request.get("config", {}).get("template_name") != "cdc_binlog_load" or
            not re.fullmatch("[a-f0-9]{64}", str(request.get("schema_receipt_sha256", ""))) or
            request.get("target") != target or request.get("interval", {}).get("partition_key") != hour):
        raise RuntimeFailure(f"BinlogHourProofInvalid: {target} hour={hour}; expected a completed cdc_binlog_load binding")
    envelope, _ = storage.get(proof["receipt_key"])
    if not envelope:
        raise RuntimeFailure(f"BinlogHourReceiptMissing: {target} hour={hour}")
    receipt = envelope["receipt"]
    checked = kms.verify(KeyId=spec["receipt_key_arn"], Message=hashlib.sha256(canonical(receipt)).digest(),
                         MessageType="DIGEST", SigningAlgorithm="RSASSA_PSS_SHA_256",
                         Signature=base64.b64decode(envelope["signature"], validate=True))
    if (checked.get("SignatureValid") is not True or digest(receipt) != proof["receipt_sha256"] or
            receipt.get("binding_sha256") != digest(request) or
            receipt.get("target") != target or receipt.get("interval", {}).get("partition_key") != hour or
            receipt.get("quality", {}).get("schema_verified") is not True or
            receipt.get("quality", {}).get("checks_passed") is not True or
            receipt.get("publication", {}).get("committed") is not True):
        raise RuntimeFailure(f"BinlogHourProofInvalid: {target} hour={hour}")
    return receipt


def schema_failure_key(spec, config, interval):
    return "schema-failures/" + digest([config["source"]["instance"], interval, spec]) + ".json"


def schema_ready(storage, kms, spec, config, interval):
    try:
        schema_proof(storage, kms, spec, config, interval)
    except InputPending:
        failed, _ = storage.get(schema_failure_key(spec, config, interval))
        if failed:
            raise RuntimeFailure("same-hour Schema task failed")
        return False
    return True


def schema_proof(storage, kms, spec, config, interval):
    """Verify the completed instance-hour, never the latest pointer or Schema done alone."""
    instance = config["source"]["instance"]
    target = "schema:" + instance
    hour = interval["partition_key"]
    proof, _ = storage.get(f"publications/{digest(target)}/{hour}.json")
    if not proof:
        raise InputPending(f"SchemaHourNotPublished: {target} hour={hour}")
    base = proof["base"]
    completed, _ = storage.get(f"runs/{base}/completed.json")
    if completed is None:
        # A schema retry may have lost just the final acknowledgement after the lease CAS.
        lease, _ = storage.get("leases/" + digest(target) + ".json")
        if (not lease or lease.get("owner") != base or lease.get("status") != "completed"
                or lease.get("receipt_sha256") != proof.get("receipt_sha256")):
            raise InputPending("Schema hour finalization incomplete")
    elif completed != proof:
        raise InputPending("Schema hour finalization incomplete")
    request, _ = storage.get(f"runs/{base}/request.json")
    schema = (request or {}).get("config", {})
    if (schema.get("template_name") != "cdc_schema_load"
            or schema.get("source", {}).get("instance") != instance
            or base != digest({"config": schema, "interval": interval, "deployment": spec})):
        raise RuntimeFailure("Schema hour binding mismatch")
    validate_runtime_config(schema, spec)
    receipt, _ = storage.get(f"runs/{base}/receipt.json")
    if not receipt or receipt["publication"].get("kind") != "mysql_schema_history":
        raise RuntimeFailure("Schema commit missing")
    _completed_execution(storage, kms, spec, schema, interval, target, base, proof, receipt)
    if completed is None:
        storage.immutable(f"runs/{base}/completed.json", proof)
    return proof["receipt_sha256"]


def require_daily_binlog(storage, kms, spec, config, interval):
    if "source_start_hour" not in interval:
        return
    source = ".".join((spec["catalog"], spec["schema"], config["source"]["binlog_ods_table"]))
    start = datetime.strptime(interval["source_start_hour"], "%Y%m%d%H")
    for offset in range(24):
        source_hour_receipt(storage, kms, spec, source, (start + timedelta(hours=offset)).strftime("%Y%m%d%H"))
    lease, _ = storage.get("leases/" + digest(source) + ".json")
    if lease and lease.get("status") not in {"completed", "aborted_unsubmitted"}:
        raise InputPending(f"BinlogExecutionUnfinished: {source}; daily warehouse waits for source recovery")


def historical_failure(storage, key, base, error):
    return RuntimeFailure(f"HistoricalExecutionUnconfirmed: base={base}; evidence=s3://{storage.bucket}/{storage.root}{key}; "
                          f"{type(error).__name__}: {error}; latest unchanged; recovery required")


def historical_object(storage, key, base):
    """Distinguish damaged durable JSON from an infrastructure read failure."""
    try:
        value, etag = storage.get(key)
    except (json.JSONDecodeError, UnicodeError) as error:
        raise historical_failure(storage, key, base, error) from error
    if etag is not None and (not isinstance(value, dict) or not value):
        error = ValueError("historical evidence must be a nonempty JSON object")
        raise historical_failure(storage, key, base, error) from error
    return value, etag


def _completed_execution(storage, kms, spec, config, interval, target, base, evidence, receipt):
    """Replay verified historical success without taking a lease or moving latest."""
    if not evidence or evidence.get("base") != base or evidence.get("target") != target or evidence.get("interval") != interval:
        raise RuntimeFailure("no matching completed publication")
    request, _ = historical_object(storage, f"runs/{base}/request.json", base)
    submission, _ = historical_object(storage, f"runs/{base}/submission.json", base)
    envelope, _ = historical_object(storage, evidence["receipt_key"], base)
    if (not request or request.get("config") != config or request.get("interval") != interval or
            request.get("target") != target or request.get("base") != base or
            request.get("deployment_sha256") != digest(spec) or
            request.get("job") != spec["jobs"][config["template_name"]] or not submission or
            submission.get("binding_sha256") != digest(request) or not envelope):
        raise RuntimeFailure("durable binding/receipt missing")
    if config["run_kind"] == "binlog_load" and not re.fullmatch(
            "[a-f0-9]{64}", str(request.get("schema_receipt_sha256", ""))):
        raise RuntimeFailure("missing signed Schema binding")
    verified = verify_receipt({"notebook_output": {"result": json.dumps(envelope)}}, request, spec, storage, kms,
                              submission["run_id"], envelope["receipt"]["task_run_id"])
    if digest(verified) != evidence.get("receipt_sha256"):
        raise RuntimeFailure("receipt digest mismatch")
    if receipt is not None and receipt != verified:
        error = ValueError("completion receipt differs from verified signed receipt")
        raise historical_failure(storage, f"runs/{base}/receipt.json", base, error) from error
    latest, _ = historical_object(storage, "publications/" + digest(target) + "/latest.json", base)
    return {"published": True, "historical": True, "current": bool(latest and latest.get("base") == base),
            "run_id": submission["run_id"], "binding_sha256": digest(request),
            "commit_id": verified["publication"]["commit_id"]}


def completed_execution(storage, kms, spec, config, interval, target, base, *, lease=None):
    # Until evidence establishes an old attempt, preserve infrastructure errors.
    # Parsing/structure failures identify the exact damaged object independently.
    completion, _ = historical_object(storage, f"runs/{base}/completed.json", base)
    receipt, _ = historical_object(storage, f"runs/{base}/receipt.json", base)
    if lease is None:
        lease = historical_object(storage, "leases/" + digest(target) + ".json", base)
    lease = lease[0]
    # An interrupted acknowledgement still owns the target and must finish it.
    if completion is None and lease and lease.get("owner") == base and lease.get("status") in {"running", "finalizing"}:
        return None
    index_key = "publications/" + digest(target) + "/" + interval["partition_key"] + ".json"
    index, _ = historical_object(storage, index_key, base)
    if (completion is None and receipt is None and not (index and index.get("base") == base) and
            not (lease and lease.get("owner") == base and lease.get("status") == "completed")):
        # A missing acknowledgement is not a fresh execution if any original
        # durable attempt survives. Only its unfinished lease permits resuming.
        durable = {name: historical_object(storage, f"runs/{base}/{name}.json", base)[0]
                   for name in ("request", "submission", "submit-intent", "inputs", "publication")}
        if all(value is None for value in durable.values()):
            return None
        if (lease and lease.get("owner") == base and lease.get("status") == "aborted_unsubmitted" and
                all(durable[name] is None for name in ("submission", "submit-intent", "publication"))):
            return None
        raise RuntimeFailure(f"HistoricalExecutionUnconfirmed: base={base}; evidence=s3://{storage.bucket}/{storage.root}{index_key}; "
                             "original execution no longer owns an unfinished lease and has no matching completed publication; "
                             "latest unchanged; recovery required")
    try:
        return _completed_execution(storage, kms, spec, config, interval, target, base,
                                    completion if completion is not None else index, receipt)
    except Exception as error:
        if str(error).startswith("HistoricalExecutionUnconfirmed:"):
            raise
        key = f"runs/{base}/completed.json" if completion is not None else index_key
        raise historical_failure(storage, key, base, error) from error


def finalize_publication(storage, target, base, interval, receipt, envelope):
    """Fence completion attempts and preserve the original index CAS expectations.

    A retry can resume an interrupted finalization, but can never read a newer
    execution's ETag and use it to overwrite that execution's publication.
    """
    lease_key = "leases/" + digest(target) + ".json"
    lease, lease_etag = assert_owner(storage, lease_key, base, statuses=("running", "finalizing"))
    task_run_id = receipt["task_run_id"]
    receipt_key = f"runs/{base}/receipts/{task_run_id}.json"
    index_key = "publications/" + digest(target) + "/" + interval["partition_key"] + ".json"
    latest_key = "publications/" + digest(target) + "/latest.json"
    index = {"base": base, "target": target, "interval": interval, "receipt_sha256": digest(receipt),
             "receipt_key": receipt_key}
    if lease["status"] == "running":
        _, index_etag = storage.get(index_key)
        _, latest_etag = storage.get(latest_key)
        finalization = {"index": index, "index_etag": index_etag, "latest_etag": latest_etag}
    else:
        finalization = lease.get("finalization")
        if not isinstance(finalization, dict) or finalization.get("index") != index:
            raise RuntimeFailure(f"PublicationFinalizationUnconfirmed: base={base}; recovery required")
    token = uuid.uuid4().hex
    owned = {**lease, "status": "finalizing", "finalizer": token, "finalization": finalization}
    try:
        owned_etag = storage.put(lease_key, owned, etag=lease_etag)
    except Exception as error:
        if error_code(error) not in {"PreconditionFailed", "412", "ConditionalRequestConflict", "409"}:
            raise
        raise RuntimeFailure(f"PublicationFinalizationConflict: base={base}; another attempt owns completion") from error

    def guard():
        current, _ = storage.get(lease_key)
        if not current or current.get("owner") != base or current.get("status") != "finalizing" or current.get("finalizer") != token:
            raise RuntimeFailure(f"PublicationFinalizationConflict: base={base}; completion ownership lost")

    guard()
    storage.immutable(f"runs/{base}/receipt.json", receipt)
    storage.immutable(receipt_key, envelope)
    for key, expected in ((index_key, finalization["index_etag"]), (latest_key, finalization["latest_etag"])):
        guard()
        current, _ = storage.get(key)
        if current != index:
            # Never replace this expectation with a newly observed ETag.
            storage.put(key, index, etag=expected)
    guard()
    storage.put(lease_key, {**owned, "status": "completed", "receipt_sha256": digest(receipt)}, etag=owned_etag)
    storage.immutable(f"runs/{base}/completed.json", index)


class RemoteFailed(RuntimeFailure):
    """Confirmed terminal failure. Submission timeouts remain ambiguous."""


def report_load(config, context, base, status):
    import requests
    from airflow.sdk import BaseHook

    conn = BaseHook.get_connection("starhub_load_report")
    host = workspace_host(conn.host)
    if not conn.password or len(conn.password) < 32:
        raise RuntimeFailure("missing load reporting credential")
    payload = {"dag_id": config["dag_id"], "airflow_run_id": context["run_id"],
               "execution_id": base, "status": status}
    response = requests.post(host + "/api/v1/internal/load-records", json=payload,
                             headers={"Authorization": "Bearer " + conn.password},
                             allow_redirects=False, timeout=(5, 30))
    if response.status_code != 200:
        raise RuntimeFailure(f"load result unconfirmed: HTTP {response.status_code}")
    ack = response.json()
    if (ack.get("persisted") is not True or ack.get("execution_id") != base or ack.get("status") != status):
        raise RuntimeFailure("load result acknowledgement mismatch")


def execute_and_report(config, context, spec, **clients):
    """Called by the final Operator, including retries of already completed runs."""
    if config["run_kind"] == "schema_load":
        return execute(config, context, spec, **clients)
    base = digest({"config": config, "interval": interval_for(config, context), "deployment": spec})
    try:
        result = execute(config, context, spec, **clients)
    except RemoteFailed:
        report_load(config, context, base, "failed")
        raise
    if result["historical"]:
        storage = clients["storage"]
        ack_key = f"runs/{base}/completed.json"
        ack, _ = storage.get(ack_key)
        if ack is None:
            # execute already verified the signed historical index. Recheck its
            # identity before repairing this run's ack, never update latest.
            request, _ = storage.get(f"runs/{base}/request.json")
            target = request["target"]
            part = request["interval"]["partition_key"]
            index, _ = storage.get(f"publications/{digest(target)}/{part}.json")
            lease, _ = storage.get(f"leases/{digest(target)}.json")
            if (not index or index.get("base") != base or not lease or
                    (lease["owner"] == base and lease["status"] != "completed")):
                raise RuntimeFailure("cannot restore unconfirmed completion")
            storage.immutable(ack_key, index)
    # Keep HTTP failures outside the data path. A retry verifies the original
    # completion and never submits the remote Job a second time.
    report_load(config, context, base, "ok")
    return result


def execute(config, context, spec, *, storage, jobs, kms, clock=time.monotonic, sleep=time.sleep):
    validate_runtime_config(config, spec)
    if not config["enabled"]:
        raise RuntimeFailure("disabled configuration cannot execute")
    interval = interval_for(config, context)
    job = spec["jobs"][config["template_name"]]
    target = (f"schema:{config['source']['instance']}" if config["run_kind"] == "schema_load" else
              ".".join((spec["catalog"], spec["schema"], config["target"]["ods_table"])))
    base = digest({"config": config, "interval": interval, "deployment": spec})
    observed = historical_object(storage, "leases/" + digest(target) + ".json", base)
    completed = completed_execution(storage, kms, spec, config, interval, target, base, lease=observed)
    if completed is not None:
        return completed
    require_daily_binlog(storage, kms, spec, config, interval)
    schema_digest = (schema_proof(storage, kms, spec, config, interval)
                     if config["template_name"] == "cdc_binlog_load" else None)
    lease_key, _ = acquire(storage, target, base, observed=observed)
    inputs = freeze_inputs(config, interval, spec, storage, base)
    request = {"version": 1, "base": base, "config": config, "interval": interval, "inputs": inputs,
               "job": job, "deployment_sha256": digest(spec), "target": target,
               "lease_key": storage.root + lease_key, "execution_bucket": storage.bucket,
               "execution_prefix": storage.root}
    if schema_digest:
        request["schema_receipt_sha256"] = schema_digest
    storage.immutable(f"runs/{base}/request.json", request)
    prior, _ = storage.get(f"runs/{base}/submission.json")
    verify_job(jobs, job)
    if prior is None:
        assert_owner(storage, lease_key, base)
        storage.immutable(f"runs/{base}/submit-intent.json", {"binding_sha256": digest(request), "job_id": job["job_id"]})
        assert_owner(storage, lease_key, base)
        result = jobs.call("POST", "run-now", job_id=job["job_id"], idempotency_token=digest(request),
                           job_parameters={"starhub_request_uri": f"s3://{storage.bucket}/{storage.root}runs/{base}/request.json",
                                           "starhub_binding_sha256": digest(request)})
        run_id = result.get("run_id")
        if type(run_id) is not int or run_id < 1:
            raise RuntimeFailure("remote submission returned no run ID")
        storage.immutable(f"runs/{base}/submission.json", {"run_id": run_id, "binding_sha256": digest(request)})
    else:
        if prior.get("binding_sha256") != digest(request):
            raise RuntimeFailure("durable submission binding mismatch")
        run_id = prior["run_id"]
    deadline = clock() + spec.get("timeout_seconds", 21600)
    while True:
        assert_owner(storage, lease_key, base, statuses=("running", "finalizing"))
        state = jobs.call("GET", "runs/get", run_id=run_id)
        if state.get("run_id") != run_id or state.get("job_id") != job["job_id"]:
            raise RuntimeFailure("remote run identity mismatch")
        lifecycle = state.get("state", {}).get("life_cycle_state")
        if lifecycle in {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}:
            break
        if clock() >= deadline:
            raise RuntimeFailure("remote execution timeout; ownership retained for recovery")
        sleep(10)
    if state.get("state", {}).get("result_state") != "SUCCESS":
        if config["run_kind"] == "schema_load":
            storage.immutable(schema_failure_key(spec, config, interval), {"failed": True})
        else:
            storage.immutable(f"runs/{base}/failed.json", {"run_id": run_id, "binding_sha256": digest(request)})
        raise RemoteFailed("remote execution failed; ownership retained for recovery")
    if state.get("git_source", {}).get("git_snapshot", {}).get("used_commit") != job["git_commit"]:
        raise RuntimeFailure("remote run used an unpinned Git commit")
    tasks = [t for t in state.get("tasks", []) if t.get("task_key") == job["task_key"]]
    if len(tasks) != 1 or type(tasks[0].get("run_id")) is not int:
        raise RuntimeFailure("remote task identity missing")
    task_run_id = tasks[0]["run_id"]
    output = jobs.call("GET", "runs/get-output", run_id=task_run_id)
    receipt = verify_receipt(output, request, spec, storage, kms, run_id, task_run_id)
    envelope = json.loads(output["notebook_output"]["result"])
    finalize_publication(storage, target, base, interval, receipt, envelope)
    return {"published": True, "historical": False, "current": True, "run_id": run_id, "binding_sha256": digest(request),
            "commit_id": receipt["publication"]["commit_id"]}
