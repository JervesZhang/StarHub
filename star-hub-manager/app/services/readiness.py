from __future__ import annotations

import logging
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Any

from sqlalchemy import select
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import Session

from app.queries import get_by_business_key
from app.config import get_settings
from app.models import CdcConsumerOffset, CdcLoadRecord, CdcPartitionReadiness
from app.services.binlog_progress import hour_source_progress, latest_binlog_offsets
from app.services.cache import cache
from app.services.monitor import schema_connectors_healthy
from app.services.onboard_tasks import (
    last_init_finished_by_table,
    running_init_snapshot,
)
from app.services.starrocks_sync import sync_readiness_batch
from app.serialize import BINLOG_NOTE, INIT_HOLD_NOTE, dt_iso
from app.services.source_connectors import get_effective_source_scope
from app.validate import require_hour_key, require_ident
from app.tz import (
    hour_end_utc_naive,
    hour_start,
    now_partition,
    now_utc_naive,
    partition_tz,
    previous_partition_hour_key,
)

LOG = logging.getLogger("cdc-manager.readiness")

_UPSERT_CHUNK = 50
_LOAD_OK = frozenset({"ok", "skipped"})
_OFFSET_LOOKBACK_FLOOR_SEC = 900

_completed_eval_hour: str | None = None


def readiness_eval_start_minute() -> int:
    """起评闸（每小时内第几分钟），来自 READINESS_EVAL_START_MINUTE。"""
    return min(59, max(0, get_settings().readiness_eval_start_minute))


def readiness_eval_interval_min() -> int:
    """评估节流（分钟），来自 READINESS_EVAL_INTERVAL_MIN；0 表示每个采集节拍都评。"""
    return max(0, get_settings().readiness_eval_interval_min)


def previous_utc_hour_key() -> str:
    return previous_partition_hour_key()


def completed_eval_hour() -> str | None:
    return _completed_eval_hour


def set_completed_eval_hour(hour_key: str | None) -> None:
    global _completed_eval_hour
    _completed_eval_hour = hour_key


def _as_partition_local(now: datetime | None = None) -> datetime:
    if now is None:
        return now_partition()
    if now.tzinfo is None:
        return now.replace(tzinfo=partition_tz())
    return now.astimezone(partition_tz())


def target_eval_hour_key(now: datetime | None = None) -> str:
    local = _as_partition_local(now)
    return (local - timedelta(hours=1)).strftime("%Y%m%d%H")


def readiness_eval_gate(now: datetime | None = None) -> bool:
    """小时起评闸：分区时区墙钟分钟达到起评分才评上一小时。

    评估跟随位点采集节拍，故不再做整分钟槽位对齐；本闸等价于原先由槽位隐含表达的
    「上一小时 + QUIET_WINDOW_SEC 之后才评」，避免写入静默窗未过的中间态行。
    """
    return _as_partition_local(now).minute >= readiness_eval_start_minute()


def init_gate_blocked_tables(
    db: Session, biz_hour_key: str
) -> set[tuple[str, str, str]]:
    """初始化门闸：仅挡本轮 init 表清单（双 connector 下增量不停 streaming）。

    条件：存在 running init 轮次、started_at 不晚于该小时结束，且表在该轮 tables_json。
    """
    rounds, table_map = running_init_snapshot(db)
    if not rounds:
        return set()
    hr_end = hour_end_utc_naive(biz_hour_key)
    out: set[tuple[str, str, str]] = set()
    for key, started in rounds.items():
        if started is None or started > hr_end:
            continue
        for table in table_map.get(key, set()):
            out.add((key[0], key[1], table))
    return out


def _hour_all_ready(db: Session, biz_hour_key: str, *, ready_attr: str) -> bool:
    """整库小时闸：责任表均有行且 ready_attr 为真。

    init 只影响清单内表的逐表锁存，不再整库强制挡闸；未落地表自然使本函数为 false。
    """
    require_hour_key(biz_hour_key)
    enabled = cache.enabled_tables(db)
    if not enabled:
        return False
    responsible = [
        t for t in enabled if not t.first_hour_key or t.first_hour_key <= biz_hour_key
    ]
    if not responsible:
        return True
    rows = db.scalars(
        select(CdcPartitionReadiness).where(
            CdcPartitionReadiness.biz_hour_key == biz_hour_key
        )
    ).all()
    responsible_keys = {
        (t.instance_name, t.schema_name, t.table_name) for t in responsible
    }
    gate_rows = [
        r
        for r in rows
        if (r.src_instance, r.src_schema, r.src_table) in responsible_keys
    ]
    present = {(r.src_instance, r.src_schema, r.src_table) for r in gate_rows}
    if present != responsible_keys:
        return False
    return all(bool(getattr(r, ready_attr)) for r in gate_rows)


def hour_all_partition_ready(db: Session, biz_hour_key: str) -> bool:
    """整库分区就绪闸：责任表均有行且 is_ready（含 Signal③ ODS 消费）。

    init 只挡清单内表逐表锁存，本函数不再单独叠加整库初始化门闸。
    """
    return _hour_all_ready(db, biz_hour_key, ready_attr="is_ready")


def _offset_cutoff(now: datetime) -> datetime:
    lookback = max(
        _OFFSET_LOOKBACK_FLOOR_SEC, get_settings().offset_interval_sec * 2
    )
    return now - timedelta(seconds=lookback)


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


def _row_count(rec: CdcLoadRecord | None) -> int | None:
    if rec is None:
        return None
    if rec.status == "skipped":
        return 0
    if rec.rows_hint is None or rec.rows_hint < 0:
        return None
    return rec.rows_hint


def _ingest_ts(rec: CdcLoadRecord | None) -> datetime | None:
    if rec is None or rec.status not in _LOAD_OK:
        return None
    return rec.loaded_at


def _as_naive_utc(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        return ts
    return ts.astimezone(timezone.utc).replace(tzinfo=None)


def _signal3_ods_consumed(
    *,
    landing_ready: int,
    landing_ready_at: datetime | None,
    load_ods: CdcLoadRecord | None,
) -> int:
    """Signal③：landing 闭合后本小时 ODS 已成功从 OSS 加载。

    只认本小时 cdc_load_record layer=ods 的 loaded_at，不用缓存 last_ods_ingest_ts。
    landing_ready=1 但 landing_ready_at 为空时，只要求本小时已有 ok/skipped 记录。
    空小时靠 status=skipped 的记录。
    """
    if not landing_ready:
        return 0
    loaded_at = _ingest_ts(load_ods)
    if loaded_at is None:
        return 0
    if landing_ready_at is not None and _as_naive_utc(loaded_at) < _as_naive_utc(
        landing_ready_at
    ):
        return 0
    return 1


def reset_ods_signal3(row: CdcPartitionReadiness) -> None:
    """删 layer=ods 加载记录后解开 Signal③ 锁存；landing_ready 保持。"""
    row.ods_consumed = 0
    row.is_ready = 0
    row.ready_at = None
    row.last_ods_ingest_ts = None
    row.ods_row_count = None
    row.check_ts = now_utc_naive()


def _signal_from_rows(
    rows: list[CdcConsumerOffset],
    *,
    allow_empty_lag_zero: bool = True,
) -> dict[str, Any]:
    latest: dict[int, CdcConsumerOffset] = {}
    first: dict[int, CdcConsumerOffset] = {}
    ordered = sorted(rows, key=lambda r: (r.partition_id, r.collect_ts))
    for r in ordered:
        if r.partition_id not in first:
            first[r.partition_id] = r
        latest[r.partition_id] = r
    if not latest:
        return {
            "consumer_progressed": 0,
            "group_stable": 0,
            "notes": "offset_snapshots_insufficient",
        }
    # 3.3：lag==0 表示已追平（committed 顶到 high 或空分区无积压），单份样本即过，
    # 零流量新表（committed<0）仍需 allow_empty_lag_zero。仅 lag>0 时需第二份样本确认
    # committed 越过「3.1/3.2 成立后第一份 offset 的 high_watermark」——此刻小时数据已
    # 全部提交到 Kafka，该 high_watermark 即消费就绪门闸，不要求追上更晚样本的水位。
    progressed = True
    insufficient = False
    for p, cur in latest.items():
        if cur.lag == 0:
            if cur.committed_offset < 0 and not allow_empty_lag_zero:
                progressed = False
            continue
        gate = first.get(p)
        if gate is None or gate is cur:
            insufficient = True
            progressed = False
            continue
        if cur.committed_offset < gate.high_watermark:
            progressed = False
    stable = all(latest[p].group_state == "STABLE" for p in latest)
    return {
        "consumer_progressed": 1 if progressed else 0,
        "group_stable": 1 if stable else 0,
        "notes": "offset_snapshots_insufficient" if insufficient else None,
    }


def _hour_key_range(start_key: str, end_key: str) -> list[str]:
    cur = hour_start(start_key)
    end = hour_start(end_key)
    if cur > end:
        return []
    keys: list[str] = []
    while cur <= end:
        keys.append(cur.strftime("%Y%m%d%H"))
        cur += timedelta(hours=1)
    return keys


def _keys_for_unready(unready: set[str], until_key: str) -> list[str]:
    """上一小时 + 该表尚未 is_ready 的历史小时（含中间缺口）。"""
    cap = max(24, get_settings().offset_history_retention_days * 24)
    selected = {k for k in unready if k <= until_key} | {until_key}
    start = min(selected)
    span = _hour_key_range(start, until_key)
    if len(span) <= cap:
        return span
    recent = _hour_key_range(
        (hour_start(until_key) - timedelta(hours=cap - 1)).strftime("%Y%m%d%H"),
        until_key,
    )
    if not recent:
        return sorted(selected)[-cap:]
    extra = sorted(k for k in selected if k < recent[0])
    if len(extra) > cap:
        extra = extra[-cap:]
    return extra + recent


def _unready_hours_by_table(
    db: Session,
    until_key: str,
    *,
    instance: str | None = None,
    schema: str | None = None,
    table: str | None = None,
) -> dict[tuple[str, str, str], set[str]]:
    """尚未 PARTITION_READY（is_ready=0）的历史小时，含已落地待 Signal③ 的补跑场景。"""
    q = select(
        CdcPartitionReadiness.src_instance,
        CdcPartitionReadiness.src_schema,
        CdcPartitionReadiness.src_table,
        CdcPartitionReadiness.biz_hour_key,
    ).where(
        CdcPartitionReadiness.is_ready == 0,
        CdcPartitionReadiness.biz_hour_key <= until_key,
    )
    if instance:
        q = q.where(CdcPartitionReadiness.src_instance == instance)
    if schema:
        q = q.where(CdcPartitionReadiness.src_schema == schema)
    if table:
        q = q.where(CdcPartitionReadiness.src_table == table)
    out: dict[tuple[str, str, str], set[str]] = defaultdict(set)
    for inst, sch, tbl, hour in db.execute(q):
        if hour:
            out[(inst, sch, tbl)].add(hour)
    return out


def _load_records_map(
    db: Session,
    biz_hour_key: str | list[str],
    *,
    instance: str | None = None,
    schema: str | None = None,
    table: str | None = None,
) -> dict[tuple[str, str, str, str, str], CdcLoadRecord]:
    keys = [biz_hour_key] if isinstance(biz_hour_key, str) else list(biz_hour_key)
    if not keys:
        return {}
    q = select(CdcLoadRecord).where(CdcLoadRecord.biz_hour_key.in_(keys))
    if instance:
        q = q.where(CdcLoadRecord.src_instance == instance)
    if schema:
        q = q.where(CdcLoadRecord.src_schema == schema)
    if table:
        q = q.where(CdcLoadRecord.src_table == table)
    return {
        (r.src_instance, r.src_schema, r.src_table, r.layer, r.biz_hour_key): r
        for r in db.scalars(q)
    }


def _compute_row(
    *,
    instance: str,
    schema: str,
    table: str,
    biz_hour_key: str,
    now: datetime,
    healthy: bool,
    health_notes: str,
    offset_rows: list[CdcConsumerOffset],
    existing: CdcPartitionReadiness | None,
    load_stg: CdcLoadRecord | None,
    load_ods: CdcLoadRecord | None,
    first_hour_key: str | None = None,
    gate: dict[str, Any] | None = None,
) -> dict[str, Any]:
    settings = get_settings()
    gate = gate or {}
    grace = settings.quiet_window_sec
    hr_end = hour_end_utc_naive(biz_hour_key)
    # 接入起始小时之前属于「无责任小时」：该表尚未开始消费，无落地/ODS 责任，
    # 直接置就绪，避免闸门把接入前不存在的小时误判为未落地/未就绪而误告。
    before_first = bool(first_hour_key) and biz_hour_key < first_hour_key
    # Signal① 3.2：仅本轮 init 表清单挡新锁存（双 connector，不整库挡）。
    # init_table_blocked 已含 started_at <= hour_end（见 _table_gate）。
    init_blocked = bool(gate.get("init_table_blocked"))
    # Signal① 3.1：ts_sec 已过小时结束，或同文件 behind 小于同文件容差，或越过 :05 master。
    binlog_ok = bool(gate.get("binlog_ok"))
    # Signal① 3.3：lag 判定只用 3.1 / 本表相关 init 结束后采集的 offsets 样本。
    sample_floor = max(
        (
            ts
            for ts in (gate.get("binlog_since"), gate.get("init_finished_at"))
            if ts is not None
        ),
        default=None,
    )
    if sample_floor is not None:
        offset_rows = [r for r in offset_rows if r.collect_ts > sample_floor]
    sig1 = _signal_from_rows(
        offset_rows,
        allow_empty_lag_zero=not init_blocked,
    )
    # 3.1：见 hour_source_progress；不要求追上此刻最新 binlog。
    sig1["watermark_passed"] = 1 if binlog_ok else 0
    landing_due = hr_end + timedelta(seconds=grace)
    quiet = 1 if now >= landing_due else 0
    if not quiet:
        due_note = f"landing_grace_until={dt_iso(landing_due)}"
        sig1["notes"] = "; ".join(x for x in [sig1["notes"], due_note] if x)

    landing = 1 if (
        healthy
        and not init_blocked
        and sig1["consumer_progressed"]
        and sig1["group_stable"]
        and sig1["watermark_passed"]
        and quiet
    ) else 0
    already_landed = bool(existing and existing.landing_ready)
    notes = "; ".join(
        x
        for x in [
            health_notes if not healthy else None,
            INIT_HOLD_NOTE if init_blocked and not already_landed else None,
            BINLOG_NOTE if not binlog_ok and not already_landed else None,
            sig1.get("notes"),
        ]
        if x
    ) or None

    # 小时分区一旦落地即锁存：后续 connector 故障不应翻回历史小时的 landing_ready。
    landing_ready = int(existing.landing_ready) if existing else 0
    landing_ready_at = existing.landing_ready_at if existing else None
    ods_consumed = int(existing.ods_consumed) if existing else 0
    is_ready = int(existing.is_ready) if existing else 0
    ready_at = existing.ready_at if existing else None
    last_stg = _ingest_ts(load_stg)
    if last_stg is None and existing:
        last_stg = existing.last_stg_ingest_ts
    last_ods = _ingest_ts(load_ods)
    if last_ods is None and existing:
        last_ods = existing.last_ods_ingest_ts
    stg_rows = _row_count(load_stg)
    if stg_rows is None and existing:
        stg_rows = existing.stg_row_count
    ods_rows = _row_count(load_ods)
    if ods_rows is None and existing:
        ods_rows = existing.ods_row_count
    check_count = ((existing.check_count or 0) + 1) if existing else 1
    part_dt, part_hr = _partition_parts(biz_hour_key)

    if before_first:
        landing_ready = 1
        if landing_ready_at is None:
            landing_ready_at = now
        ods_consumed = 1
        is_ready = 1
        if ready_at is None:
            ready_at = now
        notes = (
            "; ".join(
                x for x in [notes, f"before_first_hour_key={first_hour_key}"] if x
            )
            or None
        )
    else:
        # 初始化门闸只阻止未落地表新锁存，已落地小时不解开，避免 Dataphin ODS 空等。
        if landing:
            if not landing_ready:
                landing_ready_at = now
            landing_ready = 1
        # Signal③：evaluate 与 finalize 共用；仅从 0→1 锁存，避免周期评估回退。
        if not ods_consumed:
            ods_consumed = _signal3_ods_consumed(
                landing_ready=landing_ready,
                landing_ready_at=landing_ready_at,
                load_ods=load_ods,
            )
        if landing_ready and ods_consumed and not is_ready:
            is_ready = 1
            ready_at = now

    # 已锁存落地（含接入前无责任小时）：① 保持通过，避免快照/瞬时 lag 把历史小时打成未过。
    if landing_ready:
        sig1["consumer_progressed"] = 1
        sig1["group_stable"] = 1
        sig1["watermark_passed"] = 1
        if notes:
            notes = (
                "; ".join(
                    x
                    for x in notes.split("; ")
                    if x and x not in (INIT_HOLD_NOTE, BINLOG_NOTE)
                )
                or None
            )

    return {
        "src_instance": instance,
        "src_schema": schema,
        "src_table": table,
        "biz_hour_key": biz_hour_key,
        "partition_dt": part_dt,
        "partition_hr": part_hr,
        "connector_healthy": 1 if healthy else 0,
        "consumer_progressed": sig1["consumer_progressed"],
        "group_stable": sig1["group_stable"],
        "watermark_passed": sig1["watermark_passed"],
        "quiet_window_passed": quiet,
        "quiet_window_sec": grace,
        "landing_ready": landing_ready,
        "landing_ready_at": landing_ready_at,
        "last_stg_ingest_ts": last_stg,
        "last_ods_ingest_ts": last_ods,
        "stg_row_count": stg_rows,
        "ods_row_count": ods_rows,
        "ods_consumed": ods_consumed,
        "is_ready": is_ready,
        "ready_at": ready_at,
        "check_ts": now,
        "check_count": check_count,
        "notes": notes,
    }


def _upsert_readiness(db: Session, values: list[dict[str, Any]]) -> None:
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
        "landing_ready",
        "landing_ready_at",
        "last_stg_ingest_ts",
        "last_ods_ingest_ts",
        "stg_row_count",
        "ods_row_count",
        "ods_consumed",
        "is_ready",
        "ready_at",
        "check_ts",
        "check_count",
        "notes",
    ]
    for i in range(0, len(values), _UPSERT_CHUNK):
        chunk = values[i : i + _UPSERT_CHUNK]
        stmt = mysql_insert(CdcPartitionReadiness).values(chunk)
        stmt = stmt.on_duplicate_key_update(
            **{c: getattr(stmt.inserted, c) for c in update_cols}
        )
        db.execute(stmt)


def _table_gate(
    db: Session,
    instance: str,
    schema: str,
    table: str,
    biz_hour_key: str,
    *,
    binlog_latest: dict[tuple[str, str], Any] | None = None,
    init_rounds: dict[tuple[str, str], Any] | None = None,
    init_tables: dict[tuple[str, str], set[str]] | None = None,
    init_finished_by_table: dict[tuple[str, str, str], Any] | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Signal① 门闸：3.1 源库进度 + 本表是否在 init 清单 + lag 采样下界。"""
    key = (instance, schema)
    if binlog_latest is None:
        binlog_latest = latest_binlog_offsets(db)
    if init_rounds is None or init_tables is None:
        snap_rounds, snap_tables = running_init_snapshot(db)
        if init_rounds is None:
            init_rounds = snap_rounds
        if init_tables is None:
            init_tables = snap_tables
    if init_finished_by_table is None:
        init_finished_by_table = last_init_finished_by_table(db)
    source, source_schema = get_effective_source_scope(db, instance, schema)
    row = binlog_latest.get((instance, source_schema))
    hr_end = hour_end_utc_naive(biz_hour_key)
    watermark_at = hr_end + timedelta(seconds=get_settings().quiet_window_sec)
    check_ts = now if now is not None else now_utc_naive()
    ok, since = hour_source_progress(
        db,
        source,
        watermark_at=watermark_at,
        hour_end=hr_end,
        latest=row,
        lookback_start=_offset_cutoff(check_ts),
    )
    in_running = table in init_tables.get(key, set())
    started = init_rounds.get(key) if in_running else None
    # 与 init_gate_blocked_tables 同口径：started 不晚于目标小时结束
    init_blocked = bool(in_running and started is not None and started <= hr_end)
    return {
        "binlog_ok": ok,
        "init_table_blocked": init_blocked,
        "init_started_at": started,
        "binlog_since": since,
        "init_finished_at": init_finished_by_table.get((instance, schema, table)),
    }


def evaluate_table(
    db: Session, instance: str, schema: str, table: str, biz_hour_key: str
) -> dict[str, Any]:
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    table = require_ident(table, "table")
    require_hour_key(biz_hour_key)
    enabled = cache.enabled_tables(db, instance=instance, schema=schema)
    target = next((t for t in enabled if t.table_name == table), None)
    if target is None:
        raise KeyError(f"table not found or disabled: {instance}.{schema}.{table}")
    now = now_utc_naive()
    cutoff = _offset_cutoff(now)
    offset_rows = db.scalars(
        select(CdcConsumerOffset).where(
            CdcConsumerOffset.src_instance == instance,
            CdcConsumerOffset.src_schema == schema,
            CdcConsumerOffset.src_table == table,
            CdcConsumerOffset.collect_ts >= cutoff,
        )
    ).all()
    existing = get_by_business_key(db, CdcPartitionReadiness, (instance, schema, table, biz_hour_key))
    healthy, health_notes = schema_connectors_healthy(db, instance, schema)
    recs = _load_records_map(
        db, biz_hour_key, instance=instance, schema=schema, table=table
    )
    gate = _table_gate(db, instance, schema, table, biz_hour_key, now=now)
    payload = _compute_row(
        instance=instance,
        schema=schema,
        table=table,
        biz_hour_key=biz_hour_key,
        now=now,
        healthy=healthy,
        health_notes=health_notes,
        offset_rows=list(offset_rows),
        existing=existing,
        load_stg=recs.get((instance, schema, table, "stg", biz_hour_key)),
        load_ods=recs.get((instance, schema, table, "ods", biz_hour_key)),
        first_hour_key=target.first_hour_key,
        gate=gate,
    )
    _upsert_readiness(db, [payload])
    sync_readiness_batch([payload])
    return payload


def evaluate_hour(
    db: Session,
    biz_hour_key: str | None = None,
    *,
    instance: str | None = None,
    schema: str | None = None,
    table: str | None = None,
) -> int:
    """评估分区就绪。指定小时只评该小时；否则评上一小时，并回扫 is_ready=0 的历史小时。

    周期调度：跟随位点采集节拍，每轮采集 commit 后立即评估；起评闸为分区时区分钟
    >= READINESS_EVAL_START_MINUTE（READINESS_EVAL_INTERVAL_MIN 可作进一步节流）；
    上一小时整库落地就绪后本小时不再重评（completed_eval_hour 锁存）。
    POST /readiness/evaluate 与快照完成后的评估仍即时执行。
    """
    prev = previous_utc_hour_key()
    if instance:
        instance = require_ident(instance, "instance")
    if schema:
        schema = require_ident(schema, "schema")
    if table:
        table = require_ident(table, "table")
    tables = cache.enabled_tables(db, instance=instance, schema=schema)
    if table:
        tables = [t for t in tables if t.table_name == table]
    if not tables:
        return 0
    explicit = require_hour_key(biz_hour_key) if biz_hour_key else None
    unready_map: dict[tuple[str, str, str], set[str]] = {}
    if explicit is None:
        unready_map = _unready_hours_by_table(
            db, prev, instance=instance, schema=schema, table=table
        )
    keys_by_table: dict[tuple[str, str, str], list[str]] = {}
    all_keys: set[str] = set()
    for t in tables:
        tk = (t.instance_name, t.schema_name, t.table_name)
        if explicit:
            hours = [explicit]
        else:
            hours = _keys_for_unready(unready_map.get(tk, set()), prev)
        keys_by_table[tk] = hours
        all_keys.update(hours)
    if not all_keys:
        return 0
    now = now_utc_naive()
    cutoff = _offset_cutoff(now)
    off_q = select(CdcConsumerOffset).where(
        CdcConsumerOffset.collect_ts >= cutoff
    )
    exist_q = select(CdcPartitionReadiness).where(
        CdcPartitionReadiness.biz_hour_key.in_(all_keys)
    )
    if instance:
        off_q = off_q.where(CdcConsumerOffset.src_instance == instance)
        exist_q = exist_q.where(CdcPartitionReadiness.src_instance == instance)
    if schema:
        off_q = off_q.where(CdcConsumerOffset.src_schema == schema)
        exist_q = exist_q.where(CdcPartitionReadiness.src_schema == schema)
    if table:
        off_q = off_q.where(CdcConsumerOffset.src_table == table)
        exist_q = exist_q.where(CdcPartitionReadiness.src_table == table)
    offset_rows = db.scalars(off_q).all()
    by_table: dict[tuple[str, str, str], list[CdcConsumerOffset]] = defaultdict(
        list
    )
    for r in offset_rows:
        by_table[(r.src_instance, r.src_schema, r.src_table)].append(r)
    existing_map = {
        (r.src_instance, r.src_schema, r.src_table, r.biz_hour_key): r
        for r in db.scalars(exist_q)
    }
    recs = _load_records_map(
        db, sorted(all_keys), instance=instance, schema=schema, table=table
    )

    health_by_schema: dict[tuple[str, str], tuple[bool, str]] = {}
    binlog_latest = latest_binlog_offsets(db)
    init_rounds, init_tables = running_init_snapshot(db)
    init_finished_by_table = last_init_finished_by_table(db)
    gate_by_table_hour: dict[tuple[str, str, str, str], dict[str, Any]] = {}
    payloads: list[dict[str, Any]] = []
    for t in tables:
        sk = (t.instance_name, t.schema_name)
        if sk not in health_by_schema:
            health_by_schema[sk] = schema_connectors_healthy(
                db, t.instance_name, t.schema_name
            )
        healthy, notes = health_by_schema[sk]
        tk = (t.instance_name, t.schema_name, t.table_name)
        for key in keys_by_table[tk]:
            gk = (t.instance_name, t.schema_name, t.table_name, key)
            if gk not in gate_by_table_hour:
                gate_by_table_hour[gk] = _table_gate(
                    db,
                    t.instance_name,
                    t.schema_name,
                    t.table_name,
                    key,
                    binlog_latest=binlog_latest,
                    init_rounds=init_rounds,
                    init_tables=init_tables,
                    init_finished_by_table=init_finished_by_table,
                    now=now,
                )
            payloads.append(
                _compute_row(
                    instance=t.instance_name,
                    schema=t.schema_name,
                    table=t.table_name,
                    biz_hour_key=key,
                    now=now,
                    healthy=healthy,
                    health_notes=notes,
                    offset_rows=by_table.get(tk, []),
                    existing=existing_map.get((*tk, key)),
                    load_stg=recs.get((*tk, "stg", key)),
                    load_ods=recs.get((*tk, "ods", key)),
                    first_hour_key=t.first_hour_key,
                    gate=gate_by_table_hour[gk],
                )
            )
    _upsert_readiness(db, payloads)
    sync_readiness_batch(payloads)
    from app.services.done_obs import after_table_eval

    after_table_eval(db, payloads)
    return len(payloads)


def finalize_ods(
    db: Session,
    instance: str,
    schema: str,
    table: str,
    biz_hour_key: str,
    *,
    last_stg_ingest_ts: datetime | None = None,
    last_ods_ingest_ts: datetime | None = None,
    ods_consumed: bool = True,
) -> CdcPartitionReadiness:
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    table = require_ident(table, "table")
    require_hour_key(biz_hour_key)
    row = get_by_business_key(db, CdcPartitionReadiness, (instance, schema, table, biz_hour_key))
    if row is None:
        evaluate_table(db, instance, schema, table, biz_hour_key)
        db.flush()
        row = get_by_business_key(db, CdcPartitionReadiness, (instance, schema, table, biz_hour_key))
    if row is None:
        raise KeyError("readiness row missing; evaluate failed")
    now = now_utc_naive()
    stg_rec = get_by_business_key(db, CdcLoadRecord, (instance, schema, table, "stg", biz_hour_key))
    ods_rec = get_by_business_key(db, CdcLoadRecord, (instance, schema, table, "ods", biz_hour_key))
    stg_ts = _ingest_ts(stg_rec) or last_stg_ingest_ts
    ods_ts = _ingest_ts(ods_rec)
    stg_rows = _row_count(stg_rec)
    ods_rows = _row_count(ods_rec)
    if stg_ts is not None:
        row.last_stg_ingest_ts = stg_ts
    if ods_ts is not None:
        row.last_ods_ingest_ts = ods_ts
    if stg_rows is not None:
        row.stg_row_count = stg_rows
    if ods_rows is not None:
        row.ods_row_count = ods_rows
    # Signal③：与 evaluate 共用；已消费则锁存，避免 finalize 重跑误清。
    if ods_consumed and not row.ods_consumed:
        row.ods_consumed = _signal3_ods_consumed(
            landing_ready=int(row.landing_ready or 0),
            landing_ready_at=row.landing_ready_at,
            load_ods=ods_rec,
        )
    if row.landing_ready and row.ods_consumed:
        if not row.is_ready:
            row.ready_at = now
        row.is_ready = 1
    row.check_ts = now
    db.flush()
    sync_readiness_batch([row])
    return row
