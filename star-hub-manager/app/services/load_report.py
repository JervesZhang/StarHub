"""Project verified execution results into the existing read models."""
import base64
import hashlib
import json
import re
from types import SimpleNamespace

from sqlalchemy import select

from app.config import get_settings
from app.exceptions import ConflictError
from app.models import CdcLoadRecord, HubDag, HubJob, HubJobDag, HubLoadEvidence, HubLoadRecord
from app.services import ods_names, s3_client
from app.soft_delete import not_deleted
from app.tz import now_utc_naive


def digest(value):
    body = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return hashlib.sha256(body.encode()).hexdigest()


def verified_execution(report, settings):
    # The caller cannot provide arbitrary object keys, counts or a verification key.
    import boto3

    source = SimpleNamespace(name="load-evidence", bucket=settings.load_execution_bucket,
                             region=settings.aws_region, auth_mode="iam_role", role_arn="",
                             expected_bucket_owner=None, access_key_id=None, secret_access_key=None)
    root = settings.load_execution_prefix.strip("/") + "/"
    base = report.execution_id
    run = f"runs/{base}/"

    def read(key):
        obj, _ = s3_client.get_json(source, root + key)
        if not obj:
            raise ConflictError("execution evidence missing")
        return obj

    request = read(run + "request.json")
    submission = read(run + "submission.json")
    cfg = request["config"]
    interval = request["interval"]
    part = interval["partition_key"]
    target = request["target"]
    if (request["base"] != base or submission["binding_sha256"] != digest(request)
            or request["execution_bucket"] != source.bucket or request["execution_prefix"] != root
            or cfg["extras"]["datacenter"] != settings.starhub_region
            or cfg["extras"]["environment"] != settings.starhub_env
            or cfg["dag_id"] != report.dag_id or cfg["run_kind"] not in ("binlog_load", "ods_load")
            or target != ".".join(cfg["target"][k] for k in ("catalog", "schema", "ods_table"))
            or not part.isascii() or not part.isdigit() or len(part) not in (6, 8, 10)):
        raise ConflictError("execution binding mismatch")
    if report.status == "failed":
        failure = read(run + "failed.json")
        if failure != submission or s3_client.get_json(source, root + run + "completed.json")[0] is not None:
            raise ConflictError("failure is not current")
        return cfg, part, submission["run_id"], None, None, None, lambda: s3_client.get_json(source, root + run + "completed.json")[0] is None

    index_key = f"publications/{digest(target)}/{part}.json"
    index = read(index_key)
    if read(run + "completed.json") != index:
        raise ConflictError("partition finalization incomplete")
    if (index.get("base") != base or index.get("target") != target or index.get("interval") != interval
            or not index["receipt_key"].startswith(run + "receipts/")):
        raise ConflictError("stale partition publication")
    envelope = read(index["receipt_key"])
    receipt = envelope["receipt"]
    sha = digest(receipt)
    quality, pub = receipt["quality"], receipt["publication"]
    if (sha != index["receipt_sha256"] or receipt["binding_sha256"] != digest(request)
            or receipt["config_sha256"] != digest(cfg) or receipt["interval"] != interval
            or receipt["target"] != target or receipt["run_id"] != submission["run_id"]
            or pub.get("committed") is not True or pub.get("kind") != "delta" or not pub.get("commit_id")
            or quality.get("schema_verified") is not True or quality.get("checks_passed") is not True
            or type(quality.get("row_count")) is not int or quality["row_count"] < 0):
        raise ConflictError("invalid business receipt")
    if cfg["run_kind"] == "binlog_load" and not re.fullmatch(
            "[a-f0-9]{64}", str(request.get("schema_receipt_sha256", ""))):
        raise ConflictError("missing Schema binding")
    if cfg.get("ingest_type") == "jdbc":
        inputs = request.get("inputs") or {}
        marker = inputs.get("marker") or {}
        if (pub.get("inputs_sha256") != digest(inputs) or marker.get("producer") != "starhub-jdbc"
                or marker.get("partition_key") != part or marker.get("revision") != 1
                or not re.fullmatch("[a-f0-9]{64}", str(marker.get("publication_id", "")))
                or not re.fullmatch("[a-f0-9]{64}", str(marker.get("inventory_sha256", "")))):
            raise ConflictError("invalid JDBC Landing binding")
    result = boto3.client("kms", region_name=settings.aws_region).verify(
        KeyId=settings.load_receipt_key_arn, Message=bytes.fromhex(sha), MessageType="DIGEST",
        SigningAlgorithm="RSASSA_PSS_SHA_256", Signature=base64.b64decode(envelope["signature"], validate=True))
    if result.get("SignatureValid") is not True:
        raise ConflictError("invalid receipt signature")
    return cfg, part, receipt["run_id"], sha, str(pub["commit_id"]), quality["row_count"], lambda: read(index_key) == index


def record_result(db, report):
    identity = select(HubLoadEvidence).filter_by(execution_id=report.execution_id, status=report.status)
    prior = db.scalar(identity)
    if prior:
        if prior.dag_id != report.dag_id:
            raise ConflictError("execution identity mismatch")
        return
    cfg, part, remote_run, sha, version, count, still_current = verified_execution(report, get_settings())
    dag = db.scalar(select(HubDag).where(HubDag.dag_id == report.dag_id).with_for_update())
    if not dag:
        raise ConflictError("unregistered DAG")
    prior = db.scalar(identity.with_for_update())
    if prior:
        if prior.dag_id != report.dag_id:
            raise ConflictError("execution identity mismatch")
        return
    if not still_current():
        raise ConflictError("publication changed during verification")
    job = db.scalar(select(HubJob).join(HubJobDag, HubJob.job_id == HubJobDag.job_id).where(
        HubJobDag.dag_id == dag.dag_id, HubJob.job_id == cfg["job_id"], not_deleted(HubJob)).with_for_update())
    table = cfg["target"]["ods_table"]
    if (not job or job.ingest_type != cfg["ingest_type"] or dag.run_kind != cfg["run_kind"]
            or dag.ods_table != table or cfg["source"]["source_ref"] != job.source_ref):
        raise ConflictError("job target mismatch")
    now = now_utc_naive()
    if job.ingest_type == "cdc":
        src = cfg["source"]["table"]
        mode = cfg["target"].get("warehouse_mode")
        binlog = dag.run_kind == "binlog_load"
        expected = (ods_names.cdc_binlog_ods(job.schema_name, src, job.source_ref) if binlog else
                    ods_names.cdc_warehouse_ods(job.schema_name, src, job.source_ref, mode))
        if (table != expected or cfg["source"]["schema"] != job.schema_name
                or cfg["source"]["instance"] != job.source_ref
                or len(part) != (8 if not binlog and mode in ("di", "df") else 10)):
            raise ConflictError("invalid CDC target or partition")
        model = CdcLoadRecord
        key = dict(src_instance=job.source_ref, src_schema=job.schema_name, src_table=src,
                   layer="ods" if binlog else "dwd_" + mode, biz_hour_key=part)
    else:
        model = HubLoadRecord
        key = dict(job_id=job.job_id, layer="ods", partition_key=part)
    row = db.scalar(select(model).filter_by(**key).with_for_update())
    if not row:
        row = model(**key)
        db.add(row)
    if row.status != "ok" or report.status == "ok":
        row.status, row.rows_hint, row.loaded_at = report.status, count, now
        if model is HubLoadRecord:
            row.ingest_type, row.ods_table = job.ingest_type, table
            row.dag_id, row.run_id = dag.dag_id, report.airflow_run_id
        else:
            row.message = "execution=" + report.execution_id
    db.add(HubLoadEvidence(execution_id=report.execution_id, status=report.status, dag_id=dag.dag_id,
                           partition_key=part, airflow_run_id=report.airflow_run_id, remote_run_id=remote_run,
                           receipt_sha256=sha, commit_id=version, recorded_at=now))
    db.commit()
    from app.services.cache import cache
    cache.invalidate_status()
