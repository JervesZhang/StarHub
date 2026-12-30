"""S3 客户端：按已登记源构造 boto3 client，探测、读写 done.json。"""

from __future__ import annotations

import json
import logging
from typing import Any

from app.exceptions import DependencyNotConfigured, S3Error
from app.models import HubS3Source
from app.services.audit import aws_response, component_call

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
            with component_call("sts", "assume_role", source.role_arn) as event:
                assumed = sts.assume_role(
                    RoleArn=source.role_arn,
                    RoleSessionName=f"starhub-{source.name}"[:64],
                )
                aws_response(event, assumed)
                event["component_detail_json"].update(region=source.region, role_arn=source.role_arn)
            creds = assumed["Credentials"]
            kwargs["aws_access_key_id"] = creds["AccessKeyId"]
            kwargs["aws_secret_access_key"] = creds["SecretAccessKey"]
            kwargs["aws_session_token"] = creds["SessionToken"]
    else:
        raise ValueError(f"unsupported auth_mode: {source.auth_mode}")
    return boto3.client("s3", **kwargs)


def _request(source: HubS3Source, action: str, *, key: str = "", **kwargs):
    """One audit record for each SDK operation, including SDK retries."""
    summary = {"bucket": source.bucket, "key": key}
    with component_call("s3", action, f"s3://{source.bucket}/{key}",
                        instance=source.name, summary=summary) as event:
        event["component_detail_json"].update(
            region=source.region, auth_mode=source.auth_mode,
            role_arn=source.role_arn or None, expected_bucket_owner=source.expected_bucket_owner,
        )
        extra = {"ExpectedBucketOwner": source.expected_bucket_owner} if source.expected_bucket_owner else {}
        response = getattr(client_for(source), action)(Bucket=source.bucket, **extra, **kwargs)
        aws_response(event, response)
        return response


def probe_source(source: HubS3Source) -> dict[str, Any]:
    """只读 Head/List 探测，不回传 secret。"""
    _, BotoCoreError, ClientError = _boto3()
    try:
        _request(source, "head_bucket")
        _request(source, "list_objects_v2", MaxKeys=1)
    except (BotoCoreError, ClientError, Exception) as exc:
        raise S3Error(f"S3 probe failed: {exc}") from exc
    return {"ok": True, "bucket": source.bucket, "region": source.region}


def get_json(source: HubS3Source, key: str) -> tuple[dict[str, Any] | None, str | None]:
    """读取 JSON 对象。不存在返回 (None, None)。"""
    _, BotoCoreError, ClientError = _boto3()
    try:
        resp = _request(source, "get_object", key=key, Key=key)
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in ("404", "NoSuchKey", "NotFound"):
            return None, None
        raise S3Error(f"S3 get failed: {exc}") from exc
    except BotoCoreError as exc:
        raise S3Error(f"S3 get failed: {exc}") from exc
    stream = resp["Body"]
    try:
        body = stream.read()
    finally:
        stream.close()
    etag = (resp.get("ETag") or "").strip('"')
    try:
        payload = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise S3Error(f"done.json is not valid JSON: {key}") from exc
    if not isinstance(payload, dict):
        raise S3Error(f"done.json must be an object: {key}")
    return payload, etag


def put_json(source: HubS3Source, key: str, payload: dict[str, Any]) -> str:
    """Publish a new marker. Existing partitions must never be overwritten."""
    return put_bytes(source, key, json.dumps(payload, sort_keys=True).encode(),
                     content_type="application/json", if_none_match="*")


def same_bytes(source, key, payload):
    _, _, ClientError = _boto3()
    try:
        response = _request(source, "get_object", key=key, Key=key)
    except ClientError as error:
        if str(error.response["Error"]["Code"]) in ("404", "NoSuchKey", "NotFound"):
            return False
        raise
    body = response["Body"]
    try:
        return body.read(len(payload) + 1) == payload
    finally:
        body.close()


def put_bytes(
    source: HubS3Source,
    key: str,
    body: bytes,
    *,
    content_type: str = "application/octet-stream",
    if_none_match: str | None = None,
    if_match: str | None = None,
) -> str:
    _, BotoCoreError, ClientError = _boto3()
    extra: dict[str, Any] = {}
    if if_none_match is not None:
        extra["IfNoneMatch"] = if_none_match
    if if_match is not None:
        extra["IfMatch"] = if_match
    if source.kms_key_arn:
        extra["ServerSideEncryption"] = "aws:kms"
        extra["SSEKMSKeyId"] = source.kms_key_arn
    try:
        resp = _request(
            source, "put_object", key=key,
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
    try:
        items = []
        params = {}
        while True:
            resp = _request(source, "list_objects_v2", key=prefix, Prefix=prefix, MaxKeys=max_keys, **params)
            items.extend(resp.get("Contents") or [])
            if len(items) > 1001:
                raise S3Error("partition exceeds runtime file limit")
            if not resp.get("IsTruncated"):
                return items
            token = resp.get("NextContinuationToken")
            if not token or token == params.get("ContinuationToken"):
                raise S3Error("invalid S3 continuation")
            params["ContinuationToken"] = token
    except (BotoCoreError, ClientError) as exc:
        raise S3Error(f"S3 list failed: {exc}") from exc
