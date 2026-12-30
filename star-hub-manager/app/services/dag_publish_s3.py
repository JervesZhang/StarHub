from __future__ import annotations

import hashlib
import json
from typing import Any

from app.config import get_settings
from app.exceptions import DependencyNotConfigured, S3Error
from app.models import HubDag
from app.dag_config_contract import validate_config
from app.services import s3_client


def _normalized_prefix() -> str:
    prefix = (get_settings().airflow_dag_prefix or "dags").strip().strip("/")
    return prefix if prefix == "starhub" or prefix.startswith("starhub/") else f"starhub/{prefix}"


def current_config_key(dag_id: str) -> str:
    env = (get_settings().starhub_env or "dev").strip()
    return f"{_normalized_prefix()}/configs/{env}/current/{dag_id}.json"


def version_config_key(dag_id: str, publish_version: int) -> str:
    env = (get_settings().starhub_env or "dev").strip()
    return f"{_normalized_prefix()}/configs/{env}/versions/{dag_id}/{int(publish_version):08d}.json"


def sha256_bytes(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


def _source_row():
    settings = get_settings()
    if not (settings.airflow_dag_bucket or "").strip():
        raise DependencyNotConfigured("AIRFLOW_DAG_BUCKET is not configured")

    class _Source:
        name = "airflow_dag_bucket"
        bucket = settings.airflow_dag_bucket
        region = settings.aws_region
        auth_mode = "iam_role"
        access_key_id = None
        secret_access_key = None
        role_arn = ""
        expected_bucket_owner = settings.airflow_dag_bucket_owner or None
        kms_key_arn = None

    return _Source()


def upload_config(*, dag: HubDag, publish_version: int, payload: dict[str, Any]) -> dict[str, Any]:
    validate_config(payload)
    if payload["dag_id"] != dag.dag_id or payload["publish_version"] != publish_version:
        raise ValueError("config identity does not match publication target")
    source = _source_row()
    body = json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    version_key = version_config_key(dag.dag_id, publish_version)
    current_key = current_config_key(dag.dag_id)
    # Compare-and-swap the pointer too. Even an in-flight stale worker must not
    # overwrite a newer version after losing its DB advisory lock/lease.
    previous, previous_etag = s3_client.get_json(source, current_key)
    if previous is not None and int(previous.get("publish_version", 0)) >= publish_version:
        raise S3Error("current DAG config already has this or a newer version")
    if previous is not None and not previous_etag:
        raise S3Error("current config has no ETag; cannot safely replace it")
    version_etag = s3_client.put_bytes(
        source,
        version_key,
        body,
        content_type="application/json",
        if_none_match="*",
    )
    current_etag = s3_client.put_bytes(
        source,
        current_key,
        body,
        content_type="application/json",
        if_match=f'"{previous_etag.strip(chr(34))}"' if previous is not None else None,
        if_none_match="*" if previous is None else None,
    )
    return {
        "bucket": source.bucket,
        "version_key": version_key,
        "current_key": current_key,
        "version_etag": version_etag,
        "current_etag": current_etag,
        "sha256": sha256_bytes(body),
        "size": len(body),
    }


def retained_config(dag: HubDag) -> dict[str, Any]:
    """Read the exact prior payload when its job/table association was detached."""
    payload, _ = s3_client.get_json(_source_row(), current_config_key(dag.dag_id))
    if payload is None or payload.get("dag_id") != dag.dag_id:
        raise S3Error("retained current config is missing or has another DAG identity")
    # Read a previously supported day 28..31 so a corrected schedule can pass
    # preflight. All rendering and uploading still use the strict new contract.
    return validate_config(payload, allow_legacy_month_days=True)
