"""实例级 Schema Change 小时就绪：基于 source 水位 + schema_sink 消费进度。

就绪口径对齐表级 LANDING_READY（Signal⓪∧①∧②），无 Signal③：
  - watermark_passed：实例下全部增量 source 已越过目标小时水位
    （含 incremental 上 snapshot_in_progress；init connector 不挡 schema 旁路）
  - consumer_progressed / group_stable：schema_sink 对 cdc.{instance} 的消费进度
  - quiet_window_passed：hour_end + QUIET_WINDOW_SEC
  - connector_healthy：schema_sink + 实例下增量 source 均健康
锁存 is_ready 后不回退；schema_ingestion 轮询该状态后再入仓。
"""

from __future__ import annotations

import logging
from collections import defaultdict
from datetime import date, datetime, timedelta
from typing import Any

from sqlalchemy import select
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import Session

from app.config import get_settings
from app.models import CdcConsumerOffset, CdcSchemaReadiness
from app.queries import get_by_business_key
from app.serialize import BINLOG_NOTE, dt_iso
from app.services.binlog_progress import hour_source_progress, latest_binlog_offsets
from app.services.cache import cache
from app.services.monitor import schema_sink_and_sources_healthy
from app.services.readiness import (
    _keys_for_unready,
    _offset_cutoff,
    _signal_from_rows,
    previous_utc_hour_key,
)
from app.services.source_connectors import get_effective_source_scope
from app.templating import SCHEMA_SINK_OFFSET_SCHEMA, SCHEMA_SINK_OFFSET_TABLE
from app.tz import hour_end_utc_naive, now_utc_naive
from app.validate import require_hour_key, require_ident

LOG = logging.getLogger("star-hub-manager.schema-readiness")

_UPSERT_CHUNK = 50
_WM_NOTE_PREFIX = "binlog_not_caught_up:"


def _partition_parts(biz_hour_key: str) -> tuple[date, str]:
    require_hour_key(biz_hour_key)
    return (
        date(
            int(biz_hour_key[0:4]),
            int(biz_hour_key[4:6]),
            int(biz_hour_key[6:8]),
        ),
        biz_hour_key[8:10],
    )


def _enabled_instances(db: Session, instance: str | None = None) -> list[str]:
    snap = cache.get_catalog(db)
    names = sorted(
        {
            s.instance_name
            for s in snap.schemas
            if s.enabled and (instance is None or s.instance_name == instance)
        }
    )
    if instance:
        instance = require_ident(instance, "instance")
        return [instance] if instance in names else []
    return names


def _instance_schemas(db: Session, instance: str) -> list[str]:
    snap = cache.get_catalog(db)
    return sorted(
        s.schema_name
        for s in snap.schemas
        if s.enabled and s.instance_name == instance
    )


def _instance_source_scopes(
    db: Session, instance: str, schemas: list[str]
) -> list[tuple[str, str | None]]:
    """去重后的增量 source 范围（实例共享 source 只评一次）。"""
    seen: set[tuple[str, str | None]] = set()
    out: list[tuple[str, str | None]] = []
    for schema in schemas:
        scope = get_effective_source_scope(db, instance, schema)
        if scope in seen:
            continue
        seen.add(scope)
        out.append(scope)
    return out


def _instance_watermark(
    db: Session,
    instance: str,
    schemas: list[str],
    biz_hour_key: str,
    *,
    binlog_latest: dict[tuple[str, str | None], Any] | None = None,
    now: datetime | None = None,
) -> tuple[bool, datetime | None, str | None]:
    """实例下全部增量 source 小时水位是否已过；返回 (ok, earliest_since, note)。"""
    if not schemas:
        return True, None, "no_enabled_schema"
    if binlog_latest is None:
        binlog_latest = latest_binlog_offsets(db)
    check_ts = now if now is not None else now_utc_naive()
    hr_end = hour_end_utc_naive(biz_hour_key)
    watermark_at = hr_end + timedelta(seconds=get_settings().quiet_window_sec)
    lookback = _offset_cutoff(check_ts)
    earliest_since: datetime | None = None
    for connector_name, source_schema in _instance_source_scopes(db, instance, schemas):
        row = binlog_latest.get((instance, source_schema))
        ok, since = hour_source_progress(
            db,
            connector_name,
            watermark_at=watermark_at,
            hour_end=hr_end,
            latest=row,
            lookback_start=lookback,
        )
        if not ok:
            return False, watermark_at, f"{_WM_NOTE_PREFIX}{connector_name}"
        if since is not None and (earliest_since is None or since < earliest_since):
            earliest_since = since
    return True, earliest_since, None


def _compute_schema_row(
    *,
    instance: str,
    biz_hour_key: str,
    now: datetime,
    healthy: bool,
    health_notes: str,
    offset_rows: list[CdcConsumerOffset],
    existing: CdcSchemaReadiness | None,
    binlog_ok: bool,
    binlog_since: datetime | None,
    watermark_note: str | None,
) -> dict[str, Any]:
    settings = get_settings()
    grace = settings.quiet_window_sec
    hr_end = hour_end_utc_naive(biz_hour_key)
    # 仅用 source 水位通过后的 schema_sink 样本；init connector 不参与 schema 旁路。
    if binlog_since is not None:
        offset_rows = [r for r in offset_rows if r.collect_ts > binlog_since]
    sig1 = _signal_from_rows(offset_rows, allow_empty_lag_zero=True)
    sig1["watermark_passed"] = 1 if binlog_ok else 0
    landing_due = hr_end + timedelta(seconds=grace)
    quiet = 1 if now >= landing_due else 0
    if not quiet:
        due_note = f"landing_grace_until={dt_iso(landing_due)}"
        sig1["notes"] = "; ".join(x for x in [sig1["notes"], due_note] if x)

    ready_now = bool(
        healthy
        and sig1["consumer_progressed"]
        and sig1["group_stable"]
        and sig1["watermark_passed"]
        and quiet
    )
    already_ready = bool(existing and existing.is_ready)
    notes = "; ".join(
        x
        for x in [
            health_notes if not healthy else None,
            BINLOG_NOTE if not binlog_ok and not already_ready and not ready_now else None,
            (
                watermark_note
                if not binlog_ok and not already_ready and not ready_now
                else None
            ),
            sig1.get("notes") if not ready_now and not already_ready else None,
        ]
        if x
    ) or None

    is_ready = int(existing.is_ready) if existing else 0
    ready_at = existing.ready_at if existing else None
    check_count = ((existing.check_count or 0) + 1) if existing else 1
    part_dt, part_hr = _partition_parts(biz_hour_key)

    if ready_now:
        if not is_ready:
            ready_at = now
        is_ready = 1

    if is_ready:
        sig1["consumer_progressed"] = 1
        sig1["group_stable"] = 1
        sig1["watermark_passed"] = 1
        if notes:
            notes = (
                "; ".join(
                    x
                    for x in notes.split("; ")
                    if x
                    and x != BINLOG_NOTE
                    and not x.startswith(_WM_NOTE_PREFIX)
                )
                or None
            )

    return {
        "src_instance": instance,
        "biz_hour_key": biz_hour_key,
        "partition_dt": part_dt,
        "partition_hr": part_hr,
        "connector_healthy": 1 if healthy else 0,
        "consumer_progressed": sig1["consumer_progressed"],
        "group_stable": sig1["group_stable"],
        "watermark_passed": sig1["watermark_passed"],
        "quiet_window_passed": quiet,
        "quiet_window_sec": grace,
        "is_ready": is_ready,
        "ready_at": ready_at,
        "check_ts": now,
        "check_count": check_count,
        "notes": notes,
    }


def _upsert_schema_readiness(db: Session, values: list[dict[str, Any]]) -> None:
    if not values:
        return
    update_cols = [
        "partition_dt",
        "partition_hr",
        "connector_healthy",
        "consumer_progressed",
        "group_stable",
        "watermark_passed",
        "quiet_window_passed",
        "quiet_window_sec",
        "is_ready",
        "ready_at",
        "check_ts",
        "check_count",
        "notes",
    ]
    for i in range(0, len(values), _UPSERT_CHUNK):
        chunk = values[i : i + _UPSERT_CHUNK]
        stmt = mysql_insert(CdcSchemaReadiness).values(chunk)
        stmt = stmt.on_duplicate_key_update(
            **{c: getattr(stmt.inserted, c) for c in update_cols}
        )
        db.execute(stmt)


def _unready_hours_by_instance(
    db: Session,
    until_key: str,
    *,
    instance: str | None = None,
) -> dict[str, set[str]]:
    q = select(
        CdcSchemaReadiness.src_instance,
        CdcSchemaReadiness.biz_hour_key,
    ).where(
        CdcSchemaReadiness.is_ready == 0,
        CdcSchemaReadiness.biz_hour_key <= until_key,
    )
    if instance:
        q = q.where(CdcSchemaReadiness.src_instance == instance)
    out: dict[str, set[str]] = defaultdict(set)
    for inst, hour in db.execute(q):
        if hour:
            out[inst].add(hour)
    return out


def evaluate_schema_instance(
    db: Session, instance: str, biz_hour_key: str
) -> dict[str, Any]:
    """评估单个实例单小时 Schema 就绪并 upsert。"""
    instance = require_ident(instance, "instance")
    require_hour_key(biz_hour_key)
    schemas = _instance_schemas(db, instance)
    if not schemas:
        raise KeyError(f"no enabled schema for instance: {instance}")
    now = now_utc_naive()
    cutoff = _offset_cutoff(now)
    offset_rows = list(
        db.scalars(
            select(CdcConsumerOffset).where(
                CdcConsumerOffset.src_instance == instance,
                CdcConsumerOffset.src_schema == SCHEMA_SINK_OFFSET_SCHEMA,
                CdcConsumerOffset.src_table == SCHEMA_SINK_OFFSET_TABLE,
                CdcConsumerOffset.collect_ts >= cutoff,
            )
        ).all()
    )
    existing = get_by_business_key(db, CdcSchemaReadiness, (instance, biz_hour_key))
    healthy, health_notes = schema_sink_and_sources_healthy(db, instance, schemas)
    binlog_ok, binlog_since, wm_note = _instance_watermark(
        db, instance, schemas, biz_hour_key, now=now
    )
    payload = _compute_schema_row(
        instance=instance,
        biz_hour_key=biz_hour_key,
        now=now,
        healthy=healthy,
        health_notes=health_notes,
        offset_rows=offset_rows,
        existing=existing,
        binlog_ok=binlog_ok,
        binlog_since=binlog_since,
        watermark_note=wm_note,
    )
    _upsert_schema_readiness(db, [payload])
    return payload


def evaluate_schema_hour(
    db: Session,
    biz_hour_key: str | None = None,
    *,
    instance: str | None = None,
) -> int:
    """评估实例级 Schema 就绪。未指定小时时评上一小时并回扫未就绪历史。"""
    prev = previous_utc_hour_key()
    instances = _enabled_instances(db, instance)
    if not instances:
        return 0
    explicit = require_hour_key(biz_hour_key) if biz_hour_key else None
    unready_map: dict[str, set[str]] = {}
    if explicit is None:
        unready_map = _unready_hours_by_instance(db, prev, instance=instance)
    keys_by_instance: dict[str, list[str]] = {}
    all_keys: set[str] = set()
    for inst in instances:
        if explicit:
            hours = [explicit]
        else:
            hours = _keys_for_unready(unready_map.get(inst, set()), prev)
        keys_by_instance[inst] = hours
        all_keys.update(hours)
    if not all_keys:
        return 0

    now = now_utc_naive()
    cutoff = _offset_cutoff(now)
    offset_rows = db.scalars(
        select(CdcConsumerOffset).where(
            CdcConsumerOffset.src_schema == SCHEMA_SINK_OFFSET_SCHEMA,
            CdcConsumerOffset.src_table == SCHEMA_SINK_OFFSET_TABLE,
            CdcConsumerOffset.collect_ts >= cutoff,
            CdcConsumerOffset.src_instance.in_(instances),
        )
    ).all()
    by_instance: dict[str, list[CdcConsumerOffset]] = defaultdict(list)
    for r in offset_rows:
        by_instance[r.src_instance].append(r)
    existing_map = {
        (r.src_instance, r.biz_hour_key): r
        for r in db.scalars(
            select(CdcSchemaReadiness).where(
                CdcSchemaReadiness.biz_hour_key.in_(all_keys),
                CdcSchemaReadiness.src_instance.in_(instances),
            )
        )
    }
    binlog_latest = latest_binlog_offsets(db)
    health_cache: dict[str, tuple[bool, str]] = {}
    schema_cache: dict[str, list[str]] = {}
    payloads: list[dict[str, Any]] = []

    for inst in instances:
        schemas = schema_cache.setdefault(inst, _instance_schemas(db, inst))
        if not schemas:
            continue
        if inst not in health_cache:
            health_cache[inst] = schema_sink_and_sources_healthy(db, inst, schemas)
        healthy, health_notes = health_cache[inst]
        for key in keys_by_instance[inst]:
            binlog_ok, binlog_since, wm_note = _instance_watermark(
                db,
                inst,
                schemas,
                key,
                binlog_latest=binlog_latest,
                now=now,
            )
            payloads.append(
                _compute_schema_row(
                    instance=inst,
                    biz_hour_key=key,
                    now=now,
                    healthy=healthy,
                    health_notes=health_notes,
                    offset_rows=by_instance.get(inst, []),
                    existing=existing_map.get((inst, key)),
                    binlog_ok=binlog_ok,
                    binlog_since=binlog_since,
                    watermark_note=wm_note,
                )
            )
    _upsert_schema_readiness(db, payloads)
    from app.services.done_obs import after_schema_eval

    for payload in payloads:
        after_schema_eval(
            db,
            payload["src_instance"],
            payload["biz_hour_key"],
            int(payload.get("is_ready") or 0),
        )
    LOG.info("schema readiness evaluated=%s", len(payloads))
    return len(payloads)
