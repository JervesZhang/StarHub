"""源连接器 binlog 停滞自愈：位点长时间不推进时只重启一次，无效则告警。

判据（唯一触发条件，其它异常场景后续按需追加）：

    在 cdc_binlog_offset_history 中，取「不晚于 now - SOURCE_STALL_MINUTES」的
    最新一条样本作基线，与最新样本比较 binlog file/pos；两者相同即判定停滞。

    另需满足：
        1. 最新样本足够新（采集循环自身未停摆，否则不判定）；
        2. offsets 不含 snapshot=true（快照/初始化阶段位点本就不推进）；
        3. connector 在控制面存活且 desired_state=RUNNING（停用库不重启）。

动作：

    每个停滞周期只重启一次（SOURCE_STALL_RESTART_MAX 默认 1，置 0 则只告警）：
    首次判定停滞立即 restart；此后进入观察窗 SOURCE_STALL_RESTART_GRACE_SEC（给连接器
    重新拉流的时间），窗内不动作也不告警；观察窗结束后位点仍未推进，即判定重启无效、
    只告警等人工介入（重启一次解决不了的问题，重启多次基本同样解决不了）。
    位点恢复推进并持续 SOURCE_STALL_RESET_AFTER_SEC 秒后复位计数，
    使下一次新停滞重新获得一次重启机会。

前提：源端须配置 heartbeat.interval.ms（仓库连接器模板已含）。空闲库依靠心跳事件推进
binlog pos，缺少该配置时"无 DML"与"连接卡死"无法区分，会产生误判。

注意：重启仅在位点未推进时触发。若连接器位点已滑出源库 binlog 保留窗口，
按该位点重启会因位点被 PURGE 触发 Error 1236 并导致全量重新初始化；该情形由
SOURCE_STALL_PURGE_GUARD 在重启前识别并拒绝（只告警），无需人工停用自动重启。
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import delete, select
from sqlalchemy.orm import Session

from app import connect_client
from app.connect_client import ConnectError
from app.config import get_settings
from app.models import CdcBinlogOffsetHistory, CdcSourceStallGuard
from app.services.alert import LEVEL_CRITICAL, LEVEL_INFO, LEVEL_WARNING, notify
from app.services.binlog_progress import ROLE_SOURCE, latest_binlog_offsets
from app.services.server_ids import ROLE_SOURCE_INSTANCE
from app.services.cache import cache
from app.services.connect_offsets import binlog_file_purged
from app.services.connector_ops import STATE_RUNNING
from app.tz import now_utc_naive

LOG = logging.getLogger("star-hub-manager.source-stall")


_ALERTED_CAP = "cap"
_ALERTED_PURGED = "purged"

# 审计动作名：区分实际发生的处置，便于事后按动作复盘完整时间线。
AUDIT_RESTARTED = "auto_restart_stalled_source"
AUDIT_RESTART_FAILED = "auto_restart_stalled_source_failed"
AUDIT_REFUSE_PURGED = "refuse_restart_stalled_source_purged"
AUDIT_ALERTED_NO_RECOVERY = "alert_stalled_source_no_recovery"
AUDIT_RECOVERED = "stalled_source_recovered"

# _decide_restart 的三个动作。
ACTION_RESTART = "restart"
ACTION_CAP = "cap"
ACTION_WAIT = "wait"

# 已提示过「缺 heartbeat 配置」的 connector，避免每轮重复刷日志。
_WARNED_NO_HEARTBEAT: set[str] = set()
# 已提示过「样本过期」的 connector。采集循环停摆时每轮都会过期，需去重以免刷屏
# 掩盖真正的停滞告警；样本恢复新鲜后移除，使下一次停摆能再次提示。
_WARNED_STALE: set[str] = set()


def _decide_restart(
    restart_count: int,
    next_restart_at: datetime | None,
    now: datetime,
    *,
    restart_max: int,
    grace_sec: int,
) -> tuple[str, datetime | None]:
    """按「重启只尝试一次」策略决定停滞处置动作。

    Args:
        restart_count: 本轮停滞周期内已自动重启次数。
        next_restart_at: 重启后观察窗截止时刻，早于该时刻不动作。
        now: 当前 UTC 时间。
        restart_max: 允许的最大自动重启次数（默认 1，置 0 表示只告警不重启）。
        grace_sec: 重启后观察窗长度（秒），给重启后的连接器重新拉流的时间。

    Returns:
        (action, next_restart_at)：restart=立即重启并返回观察窗截止时刻；
        wait=观察窗内等待，不重复动作；cap=已尝试重启仍不恢复，只告警。
    """
    if next_restart_at is not None and now < next_restart_at:
        return ACTION_WAIT, next_restart_at
    if restart_count >= restart_max:
        return ACTION_CAP, next_restart_at
    return ACTION_RESTART, now + timedelta(seconds=grace_sec)


def _scope_name(instance: str, schema: str | None) -> str:
    return f"{instance}.{schema}" if schema else instance


def position_advanced(
    baseline_file: str | None,
    baseline_pos: int | None,
    latest_file: str | None,
    latest_pos: int | None,
) -> bool:
    """基线样本到最新样本之间 binlog 位点是否推进（file/pos 均相同才算停滞）。"""
    return baseline_file != latest_file or baseline_pos != latest_pos


def monitor_source_stalls(db: Session) -> int:
    """检测源库 binlog 停滞，并按「只重启一次」策略处置。返回本轮实际重启次数。"""
    settings = get_settings()
    stall_sec = max(60, settings.source_stall_minutes * 60)
    freshness_sec = max(2 * settings.offset_interval_sec, 120)
    now = now_utc_naive()
    eligible, missing_heartbeat = _restartable_connectors(db)
    _warn_missing_heartbeat(missing_heartbeat)

    restarts = 0
    for (instance, schema), row in sorted(
        latest_binlog_offsets(db, role=ROLE_SOURCE).items(),
        key=lambda item: (item[0][0], item[0][1] or ""),
    ):
        if _check_connector(
            db, instance, schema, row, eligible, now, settings, stall_sec, freshness_sec
        ):
            restarts += 1
    db.commit()
    return restarts


def purge_stall_guards(db: Session, names: Iterable[str]) -> int:
    """删除指定 connector 的停滞自愈状态行；在 connector 停止/删除动作内调用。

    与 `purge_binlog_offsets` 同一时机：connector 移除后不会再进入停滞判定，
    其状态行只会永远停在旧位点与旧计数上。不清理则表随历史 connector 名无界增长，
    且同名 connector 重建时会继承上一轮的 `restart_count`/`alerted_stage`，
    导致新一轮停滞直接判为「已达上限」而不再自愈。
    停用库后重新启用视为新生命周期，故此处不复用旧状态。
    """
    targets = [n for n in names if n]
    if not targets:
        return 0
    removed = (
        db.execute(
            delete(CdcSourceStallGuard).where(
                CdcSourceStallGuard.connector_name.in_(targets)
            )
        ).rowcount
        or 0
    )
    if removed:
        LOG.info("purged stall guards connectors=%s removed=%s", targets, removed)
    return removed


def _check_connector(
    db: Session,
    instance: str,
    schema: str | None,
    row,
    eligible: set[str],
    now: datetime,
    settings,
    stall_sec: int,
    freshness_sec: int,
) -> bool:
    """单个 connector 的停滞判定与处置。返回是否已执行自动重启。"""
    name = row.connector_name
    if name not in eligible:
        return False
    # 快照/初始化阶段位点本就不推进；无位点不足以判定。
    if row.snapshot_in_progress or row.binlog_pos is None:
        _reset_guard(db, name)
        return False
    baseline = _baseline_sample(db, name, before=now - timedelta(seconds=stall_sec))
    latest = _latest_sample(db, name)
    if baseline is None or latest is None:
        # 历史样本不足（如采集刚启动、保留期刚清过），位点比对无从谈起。
        return False
    # 采集循环自身停摆时无法判断源库是否停滞。
    if latest.collect_ts < now - timedelta(seconds=freshness_sec):
        _warn_stale_sample(name, latest.collect_ts)
        return False
    _WARNED_STALE.discard(name)
    if not position_advanced(
        baseline.binlog_file, baseline.binlog_pos, latest.binlog_file, latest.binlog_pos
    ):
        return _restart_once(db, instance, schema, latest, now, settings, stall_sec)
    _mark_progress(db, name, latest, now, settings)
    return False


def _warn_stale_sample(name: str, collect_ts: datetime) -> None:
    """样本过期只提示一次：采集停摆时每轮都会过期，重复刷屏会掩盖停滞告警。"""
    if name in _WARNED_STALE:
        return
    _WARNED_STALE.add(name)
    LOG.warning(
        "stall check skipped: stale sample connector=%s collect_ts=%s"
        "（采集循环可能已停摆，恢复后会自动重新判定）",
        name,
        collect_ts,
    )


def _warn_missing_heartbeat(missing: set[str]) -> None:
    """缺 heartbeat 配置只提示一次，避免每轮重复刷日志。"""
    for name in sorted(missing):
        if name not in _WARNED_NO_HEARTBEAT:
            _WARNED_NO_HEARTBEAT.add(name)
            LOG.warning(
                "stall self-heal skipped: heartbeat.interval.ms 未配置 connector=%s"
                "（空闲库位点本就不推进，无法区分卡死）",
                name,
            )
    _WARNED_NO_HEARTBEAT.intersection_update(missing)


def _restartable_connectors(db: Session) -> tuple[set[str], set[str]]:
    """返回 (可自愈的增量 source connector 名, 缺 heartbeat 配置的 connector 名)。

    缺 heartbeat.interval.ms 时，空闲库位点本就不推进，停滞判据不成立，跳过自愈。
    """
    snap = cache.get_catalog(db)
    eligible: set[str] = set()
    missing: set[str] = set()
    for c in snap.connectors.values():
        if c.role not in (ROLE_SOURCE, ROLE_SOURCE_INSTANCE) or c.desired_state != STATE_RUNNING:
            continue
        if _heartbeat_ms(c.config_json) > 0:
            eligible.add(c.name)
        else:
            missing.add(c.name)
    return eligible, missing


def _heartbeat_ms(config: dict[str, Any] | None) -> int:
    """读连接器 heartbeat.interval.ms；缺失或非法返回 0。"""
    raw = (config or {}).get("heartbeat.interval.ms")
    try:
        return int(str(raw).strip())
    except (TypeError, ValueError):
        return 0


def _baseline_sample(
    db: Session, connector_name: str, *, before: datetime
) -> CdcBinlogOffsetHistory | None:
    """不晚于 before 的最新一条历史位点样本。"""
    return db.scalars(
        select(CdcBinlogOffsetHistory)
        .where(
            CdcBinlogOffsetHistory.connector_name == connector_name,
            CdcBinlogOffsetHistory.collect_ts <= before,
        )
        .order_by(CdcBinlogOffsetHistory.collect_ts.desc())
        .limit(1)
    ).first()


def _latest_sample(db: Session, connector_name: str) -> CdcBinlogOffsetHistory | None:
    return db.scalars(
        select(CdcBinlogOffsetHistory)
        .where(CdcBinlogOffsetHistory.connector_name == connector_name)
        .order_by(CdcBinlogOffsetHistory.collect_ts.desc())
        .limit(1)
    ).first()


def _guard_by_connector(db: Session, connector_name: str) -> CdcSourceStallGuard | None:
    """按 connector_name 取停滞状态行（走唯一键；主键是自增 id，不承载业务语义）。"""
    return db.scalars(
        select(CdcSourceStallGuard)
        .where(CdcSourceStallGuard.connector_name == connector_name)
        .limit(1)
    ).first()


def _get_or_create_guard(
    db: Session,
    connector_name: str,
    instance: str,
    schema: str | None,
    now: datetime,
) -> CdcSourceStallGuard:
    guard = _guard_by_connector(db, connector_name)
    if guard is None:
        guard = CdcSourceStallGuard(
            connector_name=connector_name,
            instance_name=instance,
            schema_name=schema,
            restart_count=0,
            updated_at=now,
        )
        db.add(guard)
    return guard


def _earliest_binlog_file(db: Session, instance: str) -> str | None:
    """源库保留的最早 binlog 文件名；实例不存在或查询失败返回 None（不阻断判断）。"""
    from app.services.schema_query import read_source_earliest_binlog_file

    inst = cache.get_catalog(db).instances.get(instance)
    if inst is None:
        return None
    return read_source_earliest_binlog_file(inst)


def _restart_once(
    db: Session,
    instance: str,
    schema: str | None,
    latest: CdcBinlogOffsetHistory,
    now: datetime,
    settings,
    stall_sec: int,
) -> bool:
    """停滞处理：只重启一次，观察窗内仍不推进则告警。返回是否已执行重启。"""
    name = latest.connector_name
    guard = _get_or_create_guard(db, name, instance, schema, now)
    if guard.stall_since is None or guard.recovered_at is not None:
        # 新一轮停滞：保留重启计数，使观察窗内反复停滞无法绕过「只重启一次」。
        guard.stall_since = now
        guard.recovered_at = None
    guard.binlog_file = latest.binlog_file
    guard.binlog_pos = latest.binlog_pos
    guard.updated_at = now

    action, next_gate = _decide_restart(
        guard.restart_count,
        guard.next_restart_at,
        now,
        restart_max=settings.source_stall_restart_max,
        grace_sec=settings.source_stall_restart_grace_sec,
    )
    if action == ACTION_WAIT:
        # 观察窗内：给重启后的连接器重新拉流的时间，不重复动作、不告警。
        return False
    if action == ACTION_CAP:
        # 只重启一次：重启后仍未推进即判定重启无效，只告警等人工介入。
        _alert_restart_useless(
            db, name, instance, schema, latest, guard, settings, stall_sec
        )
        return False

    if settings.source_stall_purge_guard:
        earliest = _earliest_binlog_file(db, instance)
        if earliest is not None and binlog_file_purged(latest.binlog_file, earliest):
            _refuse_purged_restart(
                db, name, instance, schema, latest, guard, earliest
            )
            return False

    try:
        connect_client.restart(name, include_tasks=True)
    except ConnectError as exc:
        # 重启调用失败同样消耗本次尝试：不重复重试，直接告警人工介入。
        LOG.warning("stall auto restart failed connector=%s: %s", name, exc)
        guard.restart_count += 1
        guard.last_restart_at = now
        guard.next_restart_at = next_gate
        _audit(db, name, guard, latest, action=AUDIT_RESTART_FAILED)
        notify(
            f"CDC 源连接器停滞，自动重启调用失败：{name}",
            (
                f"{_scope_name(instance, schema)} 的 binlog 位点已停滞超过 {stall_sec // 60} 分钟"
                f"（{latest.binlog_file}/{latest.binlog_pos}），自动重启调用失败：{exc}。"
                f"不再重试，请人工介入。"
            ),
            level=LEVEL_CRITICAL,
            extra={
                "connector": name,
                "instance": instance,
                "schema": schema,
                "binlog_file": latest.binlog_file,
                "binlog_pos": latest.binlog_pos,
                "restart_count": guard.restart_count,
                "restart_max": settings.source_stall_restart_max,
                "stage": "restart_failed",
            },
        )
        guard.alerted_stage = _ALERTED_CAP
        return False

    guard.restart_count += 1
    guard.last_restart_at = now
    guard.next_restart_at = next_gate
    LOG.warning(
        "source stall auto restart connector=%s instance=%s schema=%s count=%s pos=%s/%s",
        name,
        instance,
        schema,
        guard.restart_count,
        latest.binlog_file,
        latest.binlog_pos,
    )
    _audit(db, name, guard, latest, action=AUDIT_RESTARTED)
    notify(
        f"CDC 源连接器停滞，已自动重启：{name}",
        (
            f"{_scope_name(instance, schema)} 的 binlog 位点已停滞超过 {stall_sec // 60} 分钟"
            f"（{latest.binlog_file}/{latest.binlog_pos}），已执行第 {guard.restart_count} 次自动重启；"
            f"观察窗 {settings.source_stall_restart_grace_sec // 60} 分钟后仍未推进则只告警。"
        ),
        level=LEVEL_WARNING,
        extra={
            "connector": name,
            "instance": instance,
            "schema": schema,
            "binlog_file": latest.binlog_file,
            "binlog_pos": latest.binlog_pos,
            "restart_count": guard.restart_count,
            "restart_max": settings.source_stall_restart_max,
            "stage": "restart",
        },
    )
    return True


def _alert_restart_useless(
    db: Session,
    name: str,
    instance: str,
    schema: str | None,
    latest: CdcBinlogOffsetHistory,
    guard: CdcSourceStallGuard,
    settings,
    stall_sec: int,
) -> None:
    """重启一次后观察窗结束仍未推进：判定重启无效，只告警一次等人工介入。

    `SOURCE_STALL_RESTART_MAX=0` 时并未发生重启，标题与正文按「未自动重启」表述，
    避免输出「自动重启 0 次且观察窗结束」这类不成立的结论。
    """
    if guard.alerted_stage is not None:
        return
    guard.alerted_stage = _ALERTED_CAP
    _audit(db, name, guard, latest, action=AUDIT_ALERTED_NO_RECOVERY)
    if guard.restart_count <= 0:
        title = f"CDC 源连接器停滞（未自动重启）：{name}"
        reason = "自动重启已停用（SOURCE_STALL_RESTART_MAX=0）"
    else:
        title = f"CDC 源连接器停滞且自动重启无效：{name}"
        reason = (
            f"自动重启 {guard.restart_count} 次且观察窗"
            f"（{settings.source_stall_restart_grace_sec // 60} 分钟）结束仍未推进，重启无效"
        )
    notify(
        title,
        (
            f"{_scope_name(instance, schema)} 的 binlog 位点已停滞超过 {stall_sec // 60} 分钟，"
            f"{reason}，请人工介入（查 Connect task trace、源库 RDS 运维事件、"
            f"以及位点是否已滑出 binlog 保留窗口）。"
        ),
        level=LEVEL_CRITICAL,
        extra={
            "connector": name,
            "instance": instance,
            "schema": schema,
            "binlog_file": latest.binlog_file,
            "binlog_pos": latest.binlog_pos,
            "restart_count": guard.restart_count,
            "restart_max": settings.source_stall_restart_max,
            "stage": _ALERTED_CAP,
        },
    )


def _refuse_purged_restart(
    db: Session,
    name: str,
    instance: str,
    schema: str | None,
    latest: CdcBinlogOffsetHistory,
    guard: CdcSourceStallGuard,
    earliest_file: str,
) -> None:
    """位点已滑出源库保留窗口：拒绝自动重启，只告警。

    此时按该位点重启必然触发 `Error 1236`（binlog 已被 PURGE），只会把「停滞」
    升级为「全量重新初始化」，因此直接放弃重启并置为已达上限，等待人工介入。
    """
    guard.restart_count = max(1, guard.restart_count)
    guard.alerted_stage = _ALERTED_PURGED
    guard.next_restart_at = None
    guard.updated_at = now_utc_naive()
    LOG.error(
        "stall auto restart refused: binlog purged connector=%s pos=%s/%s earliest=%s",
        name,
        latest.binlog_file,
        latest.binlog_pos,
        earliest_file,
    )
    _audit(
        db,
        name,
        guard,
        latest,
        action=AUDIT_REFUSE_PURGED,
        extra={"earliest_binlog_file": earliest_file},
    )
    notify(
        f"CDC 源连接器位点已被 PURGE，已拒绝自动重启：{name}",
        (
            f"{_scope_name(instance, schema)} 的位点 {latest.binlog_file}/{latest.binlog_pos} 已早于源库"
            f"保留的最早 binlog（{earliest_file}），此时重启必然触发 Error 1236 并要求全量"
            f"重新初始化，故已拒绝自动重启，请人工介入。"
        ),
        level=LEVEL_CRITICAL,
        extra={
            "connector": name,
            "instance": instance,
            "schema": schema,
            "binlog_file": latest.binlog_file,
            "binlog_pos": latest.binlog_pos,
            "earliest_binlog_file": earliest_file,
            "stage": _ALERTED_PURGED,
        },
    )


def _mark_progress(
    db: Session,
    connector_name: str,
    latest: CdcBinlogOffsetHistory,
    now: datetime,
    settings,
) -> None:
    """位点已推进：记录恢复时间，持续一个冷却期后复位重启计数。"""
    guard = _guard_by_connector(db, connector_name)
    if guard is None or guard.stall_since is None:
        return
    if guard.recovered_at is None:
        guard.recovered_at = now
        guard.updated_at = now
        _audit(db, connector_name, guard, latest, action=AUDIT_RECOVERED)
        notify(
            f"CDC 源连接器停滞已恢复：{connector_name}",
            (
                f"{_scope_name(guard.instance_name, guard.schema_name)} 的 binlog 位点已恢复推进"
                f"（{latest.binlog_file}/{latest.binlog_pos}），"
                f"本轮停滞期间自动重启 {guard.restart_count} 次。"
            ),
            level=LEVEL_INFO,
            extra={
                "connector": connector_name,
                "instance": guard.instance_name,
                "schema": guard.schema_name,
                "binlog_file": latest.binlog_file,
                "binlog_pos": latest.binlog_pos,
                "restart_count": guard.restart_count,
                "stage": "recovered",
            },
        )
        return
    guard.updated_at = now
    if (now - guard.recovered_at).total_seconds() < settings.source_stall_reset_after_sec:
        return
    # 持续恢复：复位计数，允许下一次停滞重新自愈。
    guard.stall_since = None
    guard.recovered_at = None
    guard.restart_count = 0
    guard.next_restart_at = None
    guard.alerted_stage = None
    guard.binlog_file = latest.binlog_file
    guard.binlog_pos = latest.binlog_pos


def _reset_guard(db: Session, connector_name: str) -> None:
    """快照/初始化阶段或无可判定位点：清掉停滞标记，不影响重启计数冷却。"""
    guard = _guard_by_connector(db, connector_name)
    if guard is None:
        return
    if guard.stall_since is None and guard.recovered_at is None:
        return
    guard.stall_since = None
    guard.recovered_at = None
    guard.next_restart_at = None
    guard.alerted_stage = None
    guard.updated_at = now_utc_naive()


def _audit(
    db: Session,
    name: str,
    guard: CdcSourceStallGuard,
    latest: CdcBinlogOffsetHistory,
    *,
    action: str,
    extra: dict[str, Any] | None = None,
) -> None:
    """写审计日志，action 区分实际发生的处置。operator 由后台上下文解析为 system。"""
    from app.services.catalog import audit

    detail: dict[str, Any] = {
        "instance": guard.instance_name,
        "schema": guard.schema_name,
        "binlog_file": latest.binlog_file,
        "binlog_pos": latest.binlog_pos,
        "restart_count": guard.restart_count,
    }
    if extra:
        detail.update(extra)
    audit(db, action, name, detail)
