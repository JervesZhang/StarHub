"""本区唯一 S3 源登记、探测。"""

from __future__ import annotations

from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.auth import current_operator
from app.config import get_settings
from app.exceptions import ConflictError, DownstreamRefError
from app.models import HubJob, HubS3Source
from app.serialize import dt_iso
from app.services.s3_client import probe_source
from app.soft_delete import is_alive, mark_deleted, not_deleted
from app.tz import now_utc_naive
from app.validate import require_ident

AUTH_MODES = frozenset({"iam_role", "access_key"})
MASK = "***"


def source_out(row: HubS3Source, job_count: int = 0) -> dict[str, Any]:
    return {
        "name": row.name,
        "region": row.region,
        "bucket": row.bucket,
        "auth_mode": row.auth_mode,
        "role_arn": row.role_arn,
        "access_key_id": row.access_key_id,
        "secret_access_key": MASK if row.secret_access_key else "",
        "expected_bucket_owner": row.expected_bucket_owner,
        "kms_key_arn": row.kms_key_arn,
        "job_count": job_count,
        "created_by": row.created_by,
        "updated_by": row.updated_by,
        "created_at": dt_iso(row.created_at),
        "updated_at": dt_iso(row.updated_at),
    }


def get_source(db: Session, name: str) -> HubS3Source:
    name = require_ident(name, "s3_source")
    row = db.scalar(
        select(HubS3Source).where(HubS3Source.name == name, not_deleted(HubS3Source))
    )
    if not is_alive(row):
        raise KeyError(f"s3 source not found: {name}")
    return row


def unique_source(db: Session) -> HubS3Source | None:
    """当前 Manager 至多一条有效 S3 源。"""
    return db.scalar(
        select(HubS3Source).where(not_deleted(HubS3Source)).order_by(HubS3Source.id)
    )


def default_landing(db: Session) -> HubS3Source | None:
    return unique_source(db)


def resolve_unique_source(db: Session) -> HubS3Source:
    """接入任务绑定本区唯一 S3；调用方不可指定 bucket。"""
    row = unique_source(db)
    if row is None:
        raise ValueError("本区 S3 未配置，请联系管理员 / 数据治理配置")
    return row


def resolve_cdc_source(db: Session, name: str | None = None, *, create_lake: bool = True) -> HubS3Source:
    """兼容旧调用：忽略可选源名，始终绑定本区唯一 S3。"""
    del name, create_lake
    return resolve_unique_source(db)


def _job_counts(db: Session) -> dict[str, int]:
    rows = db.execute(
        select(HubJob.s3_source, func.count())
        .where(HubJob.enabled == 1, not_deleted(HubJob))
        .group_by(HubJob.s3_source)
    ).all()
    return {name: int(cnt) for name, cnt in rows}


def list_sources(db: Session) -> list[dict[str, Any]]:
    counts = _job_counts(db)
    rows = db.scalars(
        select(HubS3Source).where(not_deleted(HubS3Source)).order_by(HubS3Source.name)
    ).all()
    return [source_out(r, counts.get(r.name, 0)) for r in rows]


def create_source(db: Session, body: dict[str, Any]) -> dict[str, Any]:
    existing_live = unique_source(db)
    if existing_live is not None:
        raise ConflictError("本区已配置唯一 S3 源，不可再建第二条")
    name = require_ident(body.get("name"), "name")
    existing = db.scalar(select(HubS3Source).where(HubS3Source.name == name))
    if is_alive(existing):
        raise ConflictError(f"s3 source already exists: {name}")
    region = (body.get("region") or "").strip()
    bucket = (body.get("bucket") or "").strip()
    if not region or not bucket:
        raise ValueError("region and bucket required")
    expected_region = (get_settings().aws_region or "").strip()
    if expected_region and region != expected_region:
        raise ValueError(f"region must equal current data center AWS region: {expected_region}")
    auth_mode = (body.get("auth_mode") or "iam_role").strip()
    if auth_mode not in AUTH_MODES:
        raise ValueError("auth_mode must be iam_role or access_key")
    if auth_mode == "iam_role" and not (body.get("role_arn") or "").strip():
        raise ValueError("role_arn required for iam_role")
    if auth_mode == "access_key" and (
        not (body.get("access_key_id") or "").strip()
        or not (body.get("secret_access_key") or "").strip()
    ):
        raise ValueError("access_key_id and secret_access_key required")
    now = now_utc_naive()
    row = existing or HubS3Source(name=name, created_at=now)
    row.region = region
    row.bucket = bucket
    row.auth_mode = auth_mode
    row.role_arn = (body.get("role_arn") or None)
    row.access_key_id = (body.get("access_key_id") or None)
    secret = body.get("secret_access_key")
    if secret and secret != MASK:
        row.secret_access_key = secret
    row.expected_bucket_owner = body.get("expected_bucket_owner") or None
    row.kms_key_arn = body.get("kms_key_arn") or None
    row.is_default_landing = 1
    row.created_by = row.created_by or current_operator()
    row.updated_by = current_operator()
    row.updated_at = now
    row.deleted_at = None
    if existing is None:
        db.add(row)
    db.flush()
    return source_out(row)


def update_source(db: Session, name: str, body: dict[str, Any]) -> dict[str, Any]:
    row = get_source(db, name)
    if body.get("region"):
        region = str(body["region"]).strip()
        expected_region = (get_settings().aws_region or "").strip()
        if expected_region and region != expected_region:
            raise ValueError(f"region must equal current data center AWS region: {expected_region}")
        row.region = region
    if body.get("bucket"):
        row.bucket = str(body["bucket"]).strip()
    if body.get("auth_mode"):
        auth_mode = str(body["auth_mode"]).strip()
        if auth_mode not in AUTH_MODES:
            raise ValueError("auth_mode must be iam_role or access_key")
        row.auth_mode = auth_mode
    if "role_arn" in body:
        row.role_arn = body.get("role_arn") or None
    if "access_key_id" in body:
        row.access_key_id = body.get("access_key_id") or None
    secret = body.get("secret_access_key")
    if secret and secret != MASK:
        row.secret_access_key = secret
    if "expected_bucket_owner" in body:
        row.expected_bucket_owner = body.get("expected_bucket_owner") or None
    if "kms_key_arn" in body:
        row.kms_key_arn = body.get("kms_key_arn") or None
    row.updated_by = current_operator()
    row.updated_at = now_utc_naive()
    db.flush()
    return source_out(row)


def delete_source(db: Session, name: str) -> None:
    row = get_source(db, name)
    refs = db.scalars(
        select(HubJob).where(
            HubJob.s3_source == name, HubJob.enabled == 1, not_deleted(HubJob)
        )
    ).all()
    if refs:
        raise DownstreamRefError(
            f"s3 source {name} is referenced by enabled jobs",
            refs=[{"type": "job", "id": j.job_id} for j in refs],
        )
    mark_deleted(row, now_utc_naive())
    row.updated_by = current_operator()


def probe(db: Session, name: str) -> dict[str, Any]:
    return probe_source(get_source(db, name))
