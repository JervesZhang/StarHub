"""MySQL Binlog 消费进度采集：增量 / 初始化 connector 位点对比源库位点。

最新进度写 cdc_binlog_offset（每 connector 一行 upsert；connector 停止/删除动作内清理），
历史进度追加 cdc_binlog_offset_history（天级作业按 OFFSET_HISTORY_RETENTION_DAYS 清理）。
增量 connector 始终采集；init connector 仅在运行中（快照/初始化阶段）采集，轮次收尾即
stop，此后不再进入采集目标。
就绪 Signal① 3.1：ts_sec 已过小时结束，或同文件 behind 小于同文件容差，或消费位点越过 :05 master。
每轮采集同时取回源库 max_binlog_size 与 binlog_expire_logs_seconds，前者用于跨文件估算
behind_bytes（各实例取值不同），后者为 binlog 保留窗口。
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterable
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import and_, delete, func, or_, select
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import Session

from app.config import get_settings
from app.models import CdcBinlogOffset, CdcBinlogOffsetHistory
from app.services.cache import cache
from app.services.connect_offsets import (
    _SAME_FILE_CATCHUP_BYTES,
    _same_binlog_file,
    binlog_bytes_behind,
    binlog_offset_reached,
    effective_binlog_file_bytes,
    fetch_connector_offsets,
    snapshot_in_progress,
    source_streaming_caught_up,
)
from app.services.connector_ops import STATE_RUNNING
from app.templating import init_source_name
from app.services.source_connectors import get_effective_source_name, source_name_for_schema
from app.tz import now_utc_naive

LOG = logging.getLogger("star-hub-manager.binlog-progress")

ROLE_SOURCE = "source"
ROLE_SOURCE_INIT = "source_init"
_BINLOG_HOUR_BUCKET_FMT = "%Y%m%d%H"

_UPSERT_COLS = (
    "instance_name",
    "schema_name",
    "connector_role",
    "binlog_file",
    "binlog_pos",
    "gtids",
    "ts_sec",
    "snapshot_in_progress",
    "master_file",
    "master_pos",
    "master_binlog_file_bytes",
    "master_binlog_expire_sec",
    "behind_bytes",
    "caught_up",
    "collect_ts",
)


def _as_int(value: Any) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _as_str(value: Any, limit: int) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    return text[:limit]


def _offset_row(
    *,
    name: str,
    instance: str,
    schema: str | None,
    role: str,
    payload: dict[str, Any],
    master: dict[str, Any] | None,
    now_ts: float,
    collect_ts: datetime,
) -> dict[str, Any]:
    settings = get_settings()
    in_progress = snapshot_in_progress(payload)
    if role == ROLE_SOURCE_INIT:
        # 初始化 connector 只以 snapshot 是否结束为准，不计算落后字节。
        caught_up = not in_progress
        behind: int | None = None
    else:
        caught_up, behind = source_streaming_caught_up(
            payload,
            master=master,
            now_ts=now_ts,
            max_behind_sec=settings.snapshot_source_catchup_sec,
            max_behind_bytes=settings.snapshot_source_catchup_bytes,
            assumed_file_bytes=effective_binlog_file_bytes(master),
        )
        if in_progress:
            caught_up = False
    return {
        "connector_name": name,
        "instance_name": instance,
        "schema_name": schema,
        "connector_role": role,
        "binlog_file": _as_str(payload.get("file"), 256),
        "binlog_pos": _as_int(payload.get("pos")),
        "gtids": _as_str(payload.get("gtids"), 1024),
        "ts_sec": _as_int(payload.get("ts_sec")),
        "snapshot_in_progress": 1 if in_progress else 0,
        "master_file": _as_str((master or {}).get("file"), 256),
        "master_pos": _as_int((master or {}).get("pos")),
        "master_binlog_file_bytes": _as_int((master or {}).get("max_binlog_size")),
        "master_binlog_expire_sec": _as_int(
            (master or {}).get("binlog_expire_logs_seconds")
        ),
        "behind_bytes": behind,
        "caught_up": 1 if caught_up else 0,
        "collect_ts": collect_ts,
    }


def _collection_targets(snap) -> list[tuple[str, str, str | None, str]]:
    """本轮采集目标：(connector_name, instance, schema, role)，只含目录中已存在的 connector。

    增量 connector 恒采集。init connector 仅在 desired_state=RUNNING（快照/初始化阶段）
    才采集：轮次收尾即 stop，其后位点不再推进，再采集只会把它以 caught_up=1 永远挂到
    前端（幽灵行）。只看目录、不探测 REST，避免对不存在者探测而触发整 topic 扫描。
    """
    targets: list[tuple[str, str, str | None, str]] = []
    seen_sources: set[str] = set()
    for s in snap.schemas:
        if not s.enabled:
            continue
        src_name = source_name_for_schema(s)
        if src_name in snap.connectors and src_name not in seen_sources:
            source_schema = None if s.source_connector_mode == "instance" else s.schema_name
            targets.append((src_name, s.instance_name, source_schema, ROLE_SOURCE))
            seen_sources.add(src_name)
        init_name = init_source_name(s.instance_name, s.schema_name)
        init_row = snap.connectors.get(init_name)
        if init_row is not None and init_row.desired_state == STATE_RUNNING:
            targets.append(
                (init_name, s.instance_name, s.schema_name, ROLE_SOURCE_INIT)
            )
    return targets


def _source_master_status(snap, instance: str) -> dict[str, Any] | None:
    """源库当前 binlog 位点与相关参数；实例不存在或读取失败返回 None（不阻断采集）。"""
    from app.services.schema_query import read_source_binlog_status

    inst = snap.instances.get(instance)
    if inst is None:
        return None
    try:
        return read_source_binlog_status(inst)
    except Exception:
        LOG.warning("read source binlog status failed instance=%s", instance, exc_info=True)
        return None


def collect_binlog_offsets(db: Session) -> int:
    """采集已启用库的增量 / 初始化 connector 位点并入库。返回写入行数。"""
    snap = cache.get_catalog(db)
    targets = _collection_targets(snap)
    if not targets:
        return 0
    wanted = {t[0] for t in targets}
    try:
        offsets = fetch_connector_offsets(wanted, force=True)
    except Exception:
        LOG.warning("fetch connector offsets failed, skip binlog progress", exc_info=True)
        return 0

    masters: dict[str, dict[str, Any] | None] = {}
    now_ts = time.time()
    collect_ts = now_utc_naive()
    rows: list[dict[str, Any]] = []
    for name, instance, schema, role in targets:
        payload = offsets.get(name)
        if payload is None:
            continue
        # 同一实例的源库位点与参数只读一次，同批 connector 复用（同一轮同一水位）。
        if instance not in masters:
            masters[instance] = _source_master_status(snap, instance)
        rows.append(
            _offset_row(
                name=name,
                instance=instance,
                schema=schema,
                role=role,
                payload=payload,
                master=masters[instance],
                now_ts=now_ts,
                collect_ts=collect_ts,
            )
        )
    if not rows:
        return 0
    stmt = mysql_insert(CdcBinlogOffset).values(rows)
    stmt = stmt.on_duplicate_key_update(
        **{c: getattr(stmt.inserted, c) for c in _UPSERT_COLS}
    )
    db.execute(stmt)
    db.add_all(CdcBinlogOffsetHistory(**row) for row in rows)
    db.flush()
    return len(rows)


def purge_binlog_offsets(db: Session, names: Iterable[str]) -> int:
    """删除指定 connector 的「最新位点」行；在 connector 停止/删除动作中调用。

    connector 停止或删除后不再进入采集目标，其 cdc_binlog_offset 行会长期停在旧值
    且 caught_up=1，前端将展示与连线状态不符的幽灵行。故在该动作内同步清理，
    不再每轮采集扫描目录做全表比对。历史表按 OFFSET_HISTORY_RETENTION_DAYS 保留。
    """
    targets = [n for n in names if n]
    if not targets:
        return 0
    removed = (
        db.execute(
            delete(CdcBinlogOffset).where(
                CdcBinlogOffset.connector_name.in_(targets)
            )
        ).rowcount
        or 0
    )
    if removed:
        LOG.info("purged binlog offsets connectors=%s removed=%s", targets, removed)
    return removed


def query_binlog_offsets(
    db: Session,
    *,
    instance: str,
    schema: str,
    role: str | None,
    start: datetime | None,
    end: datetime | None,
    limit: int,
) -> list[CdcBinlogOffsetHistory]:
    """按 instance/schema（可选 role、collect_ts 区间）查询 binlog 消费进度时序。

    每个 connector 每个 UTC 小时只保留该小时内最新一次采集，避免快照被
    limit 截成最近一两轮。role 可选 source/source_init，缺省返回全部角色。
    """
    conds = [CdcBinlogOffsetHistory.instance_name == instance]
    source_name = get_effective_source_name(db, instance, schema)
    source_scope = and_(
        CdcBinlogOffsetHistory.connector_role == ROLE_SOURCE,
        CdcBinlogOffsetHistory.connector_name == source_name,
    )
    init_scope = and_(
        CdcBinlogOffsetHistory.connector_role == ROLE_SOURCE_INIT,
        CdcBinlogOffsetHistory.schema_name == schema,
    )
    if role == ROLE_SOURCE:
        conds.append(source_scope)
    elif role == ROLE_SOURCE_INIT:
        conds.append(init_scope)
    else:
        conds.append(or_(source_scope, init_scope))
    if start is not None:
        conds.append(CdcBinlogOffsetHistory.collect_ts >= start)
    if end is not None:
        conds.append(CdcBinlogOffsetHistory.collect_ts <= end)
    q = select(CdcBinlogOffsetHistory).where(*conds)
    hour_bucket = func.date_format(
        CdcBinlogOffsetHistory.collect_ts, _BINLOG_HOUR_BUCKET_FMT
    )
    latest_ts = (
        select(func.max(CdcBinlogOffsetHistory.collect_ts))
        .where(*conds)
        .group_by(hour_bucket, CdcBinlogOffsetHistory.connector_name)
    )
    q = q.where(CdcBinlogOffsetHistory.collect_ts.in_(latest_ts))
    q = q.order_by(CdcBinlogOffsetHistory.collect_ts.desc()).limit(limit)
    return list(db.scalars(q).all())


def latest_binlog_offsets(
    db: Session,
    *,
    role: str = ROLE_SOURCE,
) -> dict[tuple[str, str | None], CdcBinlogOffset]:
    """各库指定角色 connector 的最新 binlog 进度。"""
    rows = db.scalars(
        select(CdcBinlogOffset).where(CdcBinlogOffset.connector_role == role)
    ).all()
    return {(r.instance_name, r.schema_name): r for r in rows}


def _naive_utc_epoch(ts: datetime) -> int:
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return int(ts.astimezone(timezone.utc).timestamp())


def _as_ts_sec(value: Any) -> int | None:
    try:
        n = int(value)
    except (TypeError, ValueError):
        return None
    if n <= 0:
        return None
    return n


def _row_hour_progress_ok(
    row: Any,
    *,
    wm_file: str | None,
    wm_pos: int | None,
    hour_end_epoch: int,
) -> bool:
    """3.1：ts_sec 已过小时结束，或同文件 behind 小于同文件容差，或消费位点越过 :05 master。"""
    if row is None:
        return False
    if int(getattr(row, "snapshot_in_progress", 0) or 0):
        return False
    consumed_file = getattr(row, "binlog_file", None)
    consumed_pos = getattr(row, "binlog_pos", None)
    ts_sec = _as_ts_sec(getattr(row, "ts_sec", None))
    if ts_sec is not None and ts_sec >= hour_end_epoch:
        return True
    master_file = getattr(row, "master_file", None)
    master_pos = getattr(row, "master_pos", None)
    if _same_binlog_file(consumed_file, master_file):
        behind = binlog_bytes_behind(
            consumed_file, consumed_pos, master_file, master_pos
        )
        if behind is not None and behind < _SAME_FILE_CATCHUP_BYTES:
            return True
    if wm_file and wm_pos is not None:
        return binlog_offset_reached(
            consumed_file, consumed_pos, wm_file, wm_pos
        )
    return False


def eval_hour_source_progress(
    *,
    watermark_at: datetime,
    hour_end: datetime,
    wm_file: str | None,
    wm_pos: int | None,
    latest: Any | None,
    samples: list[Any],
) -> tuple[bool, datetime | None]:
    """Signal① 3.1 是否已过。返回 (binlog_ok, 首次越过时刻)。

    三条任一即可：ts_sec ≥ 小时结束；与当前 master 同文件且 behind 小于同文件容差
    （_SAME_FILE_CATCHUP_BYTES）；消费 file/pos 已越过 :05 冻结的 master 水位。
    仍在 snapshot 则未过。
    :05 水位缺失时前两条仍可过。samples 按 collect_ts 升序，供 3.3 采样下界。
    """
    if latest is None:
        return False, watermark_at
    hour_end_epoch = _naive_utc_epoch(hour_end)
    if not _row_hour_progress_ok(
        latest,
        wm_file=wm_file,
        wm_pos=wm_pos,
        hour_end_epoch=hour_end_epoch,
    ):
        return False, watermark_at
    for row in samples:
        if _row_hour_progress_ok(
            row,
            wm_file=wm_file,
            wm_pos=wm_pos,
            hour_end_epoch=hour_end_epoch,
        ):
            since = row.collect_ts
            break
    else:
        latest_ts = getattr(latest, "collect_ts", None)
        since = (
            latest_ts
            if latest_ts is not None and latest_ts >= watermark_at
            else watermark_at
        )
    return True, since


def hour_source_progress(
    db: Session,
    connector_name: str,
    *,
    watermark_at: datetime,
    hour_end: datetime,
    latest: CdcBinlogOffset | None,
    lookback_start: datetime,
) -> tuple[bool, datetime | None]:
    """取 :05 及之后最早一条源库 master 作冻结水位，再按 3.1 三条规则判定。"""
    wm = db.scalars(
        select(CdcBinlogOffsetHistory)
        .where(
            CdcBinlogOffsetHistory.connector_name == connector_name,
            CdcBinlogOffsetHistory.collect_ts >= watermark_at,
            CdcBinlogOffsetHistory.master_file.is_not(None),
            CdcBinlogOffsetHistory.master_pos.is_not(None),
        )
        .order_by(CdcBinlogOffsetHistory.collect_ts.asc())
        .limit(1)
    ).first()
    floor = lookback_start if lookback_start > watermark_at else watermark_at
    samples = db.scalars(
        select(CdcBinlogOffsetHistory)
        .where(
            CdcBinlogOffsetHistory.connector_name == connector_name,
            CdcBinlogOffsetHistory.collect_ts >= floor,
        )
        .order_by(CdcBinlogOffsetHistory.collect_ts.asc())
    ).all()
    return eval_hour_source_progress(
        watermark_at=watermark_at,
        hour_end=hour_end,
        wm_file=wm.master_file if wm is not None else None,
        wm_pos=wm.master_pos if wm is not None else None,
        latest=latest,
        samples=list(samples),
    )
