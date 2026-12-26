"""S3 客户端：按已登记源构造 boto3 client，探测、读写 done.json。"""

from __future__ import annotations

import json
import logging
from typing import Any

from app.exceptions import DependencyNotConfigured, S3Error
from app.models import HubS3Source

LOG = logging.getLogger("star-hub-manager.s3")


def _boto3():
    try:
        import boto3
        from botocore.exceptions import BotoCoreError, ClientError
    except ImportError as exc:
        raise DependencyNotConfigured("boto3 is not installed") from exc
    return boto3, BotoCoreError, ClientError


def client_for(source: HubS3Source):
    boto3, _, _ = _boto3()
    kwargs: dict[str, Any] = {"region_name": source.region}
    if source.auth_mode == "access_key":
        if not source.access_key_id or not source.secret_access_key:
            raise DependencyNotConfigured(f"S3 source {source.name} missing access key")
        kwargs["aws_access_key_id"] = source.access_key_id
        kwargs["aws_secret_access_key"] = source.secret_access_key
    elif source.auth_mode == "iam_role":
        if source.role_arn:
            sts = boto3.client("sts", region_name=source.region)
            assumed = sts.assume_role(
                RoleArn=source.role_arn,
                RoleSessionName=f"starhub-{source.name}"[:64],
            )
            creds = assumed["Credentials"]
            kwargs["aws_access_key_id"] = creds["AccessKeyId"]
            kwargs["aws_secret_access_key"] = creds["SecretAccessKey"]
            kwargs["aws_session_token"] = creds["SessionToken"]
    else:
        raise ValueError(f"unsupported auth_mode: {source.auth_mode}")
    return boto3.client("s3", **kwargs)


def probe_source(source: HubS3Source) -> dict[str, Any]:
    """只读 Head/List 探测，不回传 secret。"""
    _, BotoCoreError, ClientError = _boto3()
    try:
        cli = client_for(source)
        extra = {}
        if source.expected_bucket_owner:
            extra["ExpectedBucketOwner"] = source.expected_bucket_owner
        cli.head_bucket(Bucket=source.bucket, **extra)
        cli.list_objects_v2(Bucket=source.bucket, MaxKeys=1, **extra)
    except (BotoCoreError, ClientError, Exception) as exc:
        raise S3Error(f"S3 probe failed: {exc}") from exc
    return {"ok": True, "bucket": source.bucket, "region": source.region}


def get_json(source: HubS3Source, key: str) -> tuple[dict[str, Any] | None, str | None]:
    """读取 JSON 对象。不存在返回 (None, None)。"""
    _, BotoCoreError, ClientError = _boto3()
    cli = client_for(source)
    extra = {}
    if source.expected_bucket_owner:
        extra["ExpectedBucketOwner"] = source.expected_bucket_owner
    try:
        resp = cli.get_object(Bucket=source.bucket, Key=key, **extra)
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in ("404", "NoSuchKey", "NotFound"):
            return None, None
        raise S3Error(f"S3 get failed: {exc}") from exc
    except BotoCoreError as exc:
        raise S3Error(f"S3 get failed: {exc}") from exc
    body = resp["Body"].read()
    etag = (resp.get("ETag") or "").strip('"')
    try:
        payload = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise S3Error(f"done.json is not valid JSON: {key}") from exc
    if not isinstance(payload, dict):
        raise S3Error(f"done.json must be an object: {key}")
    return payload, etag


def put_json(source: HubS3Source, key: str, payload: dict[str, Any]) -> str:
    _, BotoCoreError, ClientError = _boto3()
    cli = client_for(source)
    extra: dict[str, Any] = {}
    if source.expected_bucket_owner:
        extra["ExpectedBucketOwner"] = source.expected_bucket_owner
    if source.kms_key_arn:
        extra["ServerSideEncryption"] = "aws:kms"
        extra["SSEKMSKeyId"] = source.kms_key_arn
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    try:
        resp = cli.put_object(
            Bucket=source.bucket,
            Key=key,
            Body=body,
            ContentType="application/json",
            **extra,
        )
    except (BotoCoreError, ClientError) as exc:
        raise S3Error(f"S3 put failed: {exc}") from exc
    return (resp.get("ETag") or "").strip('"')


def put_bytes(
    source: HubS3Source,
    key: str,
    body: bytes,
    *,
    content_type: str = "application/octet-stream",
) -> str:
    _, BotoCoreError, ClientError = _boto3()
    cli = client_for(source)
    extra: dict[str, Any] = {}
    if source.expected_bucket_owner:
        extra["ExpectedBucketOwner"] = source.expected_bucket_owner
    if source.kms_key_arn:
        extra["ServerSideEncryption"] = "aws:kms"
        extra["SSEKMSKeyId"] = source.kms_key_arn
    try:
        resp = cli.put_object(
            Bucket=source.bucket,
            Key=key,
            Body=body,
            ContentType=content_type,
            **extra,
        )
    except (BotoCoreError, ClientError) as exc:
        raise S3Error(f"S3 put failed: {exc}") from exc
    return (resp.get("ETag") or "").strip('"')


def list_keys(source: HubS3Source, prefix: str, *, max_keys: int = 1000) -> list[dict[str, Any]]:
    _, BotoCoreError, ClientError = _boto3()
    cli = client_for(source)
    extra = {}
    if source.expected_bucket_owner:
        extra["ExpectedBucketOwner"] = source.expected_bucket_owner
    try:
        resp = cli.list_objects_v2(
            Bucket=source.bucket, Prefix=prefix, MaxKeys=max_keys, **extra
        )
    except (BotoCoreError, ClientError) as exc:
        raise S3Error(f"S3 list failed: {exc}") from exc
    return list(resp.get("Contents") or [])
