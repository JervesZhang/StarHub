from __future__ import annotations

import logging
import time
from datetime import datetime, timedelta
from typing import Any, NamedTuple

from sqlalchemy import delete, func, select
from sqlalchemy.orm import Session

from app.config import get_settings
from app.models import CdcBinlogOffsetHistory, CdcConsumerOffset
from app.services.cache import cache
from app.templating import (
    SCHEMA_SINK_OFFSET_SCHEMA,
    SCHEMA_SINK_OFFSET_TABLE,
    schema_sink_group_id,
    sink_group_id,
    topic_name,
    topic_prefix,
)
from app.tz import now_utc_naive

LOG = logging.getLogger("star-hub-manager.offsets")

OFFSET_QUERY_DEFAULT_LIMIT = 2000
OFFSET_QUERY_MAX_LIMIT = 10000
_HOUR_BUCKET_FMT = "%Y%m%d%H"
_GROUP_ADMIN_CHUNK = 50
_LIST_OFFSETS_CHUNK = 500


class _Part(NamedTuple):
    instance: str
    schema: str
    table: str
    topic: str
    partition_id: int
    group_id: str
    group_state: str
    committed_offset: int


def query_offsets(
    db: Session,
    *,
    instance: str,
    schema: str | None,
    table: str | None,
    start: datetime | None,
    end: datetime | None,
    limit: int,
    kind: str | None = None,
) -> list[CdcConsumerOffset]:
    """按 instance/schema（及可选 table、collect_ts 区间）查询消费位点时序。

    kind=schema_sink：查实例级 schema topic（哨兵库表 _schema_sink/_all），忽略业务 schema/table。
    未指定 table（含 schema_sink）时，每个 UTC 小时只保留该小时内最新一次采集，避免全表
    5 分钟快照被 limit 截成最近一两轮，看起来像时间筛选只命中一小时。
    """
    if kind == "schema_sink":
        conds = [
            CdcConsumerOffset.src_instance == instance,
            CdcConsumerOffset.src_schema == SCHEMA_SINK_OFFSET_SCHEMA,
            CdcConsumerOffset.src_table == SCHEMA_SINK_OFFSET_TABLE,
        ]
        bucket_by_hour = True
    else:
        if not schema:
            raise ValueError("schema is required when kind is not schema_sink")
        conds = [
            CdcConsumerOffset.src_instance == instance,
            CdcConsumerOffset.src_schema == schema,
        ]
        if table:
            conds.append(CdcConsumerOffset.src_table == table)
        bucket_by_hour = not table
    if start is not None:
        conds.append(CdcConsumerOffset.collect_ts >= start)
    if end is not None:
        conds.append(CdcConsumerOffset.collect_ts <= end)
    q = select(CdcConsumerOffset).where(*conds)
    if bucket_by_hour:
        hour_bucket = func.date_format(
            CdcConsumerOffset.collect_ts, _HOUR_BUCKET_FMT
        )
        latest_ts = (
            select(func.max(CdcConsumerOffset.collect_ts))
            .where(*conds)
            .group_by(hour_bucket)
        )
        q = q.where(CdcConsumerOffset.collect_ts.in_(latest_ts))
    q = q.order_by(CdcConsumerOffset.collect_ts.desc()).limit(limit)
    return list(db.scalars(q).all())


def collect_offsets(db: Session) -> int:
    settings = get_settings()
    if not settings.kafka_bootstrap:
        LOG.warning("KAFKA_BOOTSTRAP empty, skip offset collect")
        return 0
    try:
        from confluent_kafka.admin import AdminClient
    except ImportError as exc:
        LOG.warning("confluent-kafka not installed, skip offset collect: %s", exc)
        return 0

    t0 = time.monotonic()
    admin_timeout = max(5, int(settings.connect_timeout_sec))
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    collect_ts = now_utc_naive()

    snap = cache.get_catalog(db)
    schemas = [s for s in snap.schemas if s.enabled]
    topic_meta = _list_topic_meta(admin, timeout=admin_timeout)
    t_meta = time.monotonic()

    group_ids = list(
        dict.fromkeys(
            [sink_group_id(s.instance_name, s.schema_name) for s in schemas]
            + [schema_sink_group_id()]
        )
    )
    group_state = _describe_groups(admin, group_ids, timeout=admin_timeout)
    committed_by_group = _list_group_committed(
        admin, list(group_state), timeout=admin_timeout
    )
    parts, all_keys = _gather_parts(
        schemas, snap, group_state, committed_by_group, topic_meta
    )
    schema_parts, schema_keys = _gather_schema_sink_parts(
        schemas, group_state, committed_by_group, topic_meta
    )
    parts.extend(schema_parts)
    seen_all = set(all_keys)
    for key in schema_keys:
        if key not in seen_all:
            seen_all.add(key)
            all_keys.append(key)
    low_high = _list_low_high(admin, all_keys, timeout=admin_timeout)
    t_admin = time.monotonic()

    rows = _plan_rows(parts, low_high, collect_ts)
    if rows:
        _write_rows(db, rows)
    t_end = time.monotonic()
    LOG.info(
        "offsets collected=%s schema_sink=%s meta=%.2fs admin=%.2fs write=%.2fs",
        len(rows),
        len(schema_parts),
        t_meta - t0,
        t_admin - t_meta,
        t_end - t_admin,
    )
    return len(rows)


def _list_topic_meta(admin, *, timeout: int) -> dict | None:
    try:
        return dict(admin.list_topics(timeout=timeout).topics or {})
    except Exception as exc:  # noqa: BLE001
        LOG.warning("list cluster metadata failed, skip zero-traffic augment: %s", exc)
        return None


def _gather_parts(
    schemas,
    snap,
    group_state: dict[str, str],
    committed_by_group: dict[str, dict[tuple[str, int], int]],
    topic_meta: dict | None,
) -> tuple[list[_Part], list[tuple[str, int]]]:
    parts: list[_Part] = []
    all_keys: list[tuple[str, int]] = []
    seen_keys: set[tuple[str, int]] = set()
    for sch in schemas:
        group_id = sink_group_id(sch.instance_name, sch.schema_name)
        if group_id not in group_state or group_id not in committed_by_group:
            continue
        prefix = topic_prefix(sch.instance_name)
        expected_topics = [
            topic_name(sch.instance_name, sch.schema_name, t.table_name)
            for t in snap.tables
            if t.enabled
            and t.instance_name == sch.instance_name
            and t.schema_name == sch.schema_name
        ]
        committed = committed_by_group[group_id]
        partitions = set(committed)
        _augment_expected_partitions(partitions, expected_topics, topic_meta)
        table_prefix = f"{prefix}.{sch.schema_name}."
        for topic, pid in sorted(partitions):
            table = _table_from_topic(topic, table_prefix)
            if not table:
                continue
            key = (topic, pid)
            if key not in seen_keys:
                seen_keys.add(key)
                all_keys.append(key)
            parts.append(
                _Part(
                    sch.instance_name,
                    sch.schema_name,
                    table,
                    topic,
                    pid,
                    group_id,
                    group_state[group_id],
                    committed.get(key, -1001),
                )
            )
    return parts, all_keys


def _gather_schema_sink_parts(
    schemas,
    group_state: dict[str, str],
    committed_by_group: dict[str, dict[tuple[str, int], int]],
    topic_meta: dict | None,
) -> tuple[list[_Part], list[tuple[str, int]]]:
    """采集全局 schema_sink 对各实例 schema topic（cdc.{instance}）的消费位点。"""
    group_id = schema_sink_group_id()
    instances = sorted({s.instance_name for s in schemas})
    if not instances:
        return [], []
    if group_id not in group_state:
        LOG.warning(
            "schema_sink group %s missing from describe; skip schema offset collect",
            group_id,
        )
        return [], []
    if group_id not in committed_by_group:
        LOG.warning(
            "schema_sink group %s offsets unavailable; skip schema offset collect",
            group_id,
        )
        return [], []
    committed = committed_by_group[group_id]
    expected_topics = [topic_prefix(inst) for inst in instances]
    partitions = {
        (topic, pid)
        for (topic, pid) in committed
        if topic in expected_topics
    }
    _augment_expected_partitions(partitions, expected_topics, topic_meta)
    parts: list[_Part] = []
    all_keys: list[tuple[str, int]] = []
    seen_keys: set[tuple[str, int]] = set()
    topic_to_instance = {topic_prefix(inst): inst for inst in instances}
    for topic, pid in sorted(partitions):
        instance = topic_to_instance.get(topic)
        if not instance:
            continue
        key = (topic, pid)
        if key not in seen_keys:
            seen_keys.add(key)
            all_keys.append(key)
        parts.append(
            _Part(
                instance,
                SCHEMA_SINK_OFFSET_SCHEMA,
                SCHEMA_SINK_OFFSET_TABLE,
                topic,
                pid,
                group_id,
                group_state[group_id],
                committed.get(key, -1001),
            )
        )
    return parts, all_keys


def _plan_rows(
    parts: list[_Part],
    low_high: dict[tuple[str, int], tuple[int, int]],
    collect_ts: datetime,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for part in parts:
        hw = low_high.get((part.topic, part.partition_id))
        if hw is None:
            continue
        low, high = hw
        c_off = part.committed_offset
        lag = max(0, high - c_off) if c_off >= 0 else max(0, high - low)
        rows.append(
            {
                "src_instance": part.instance,
                "src_schema": part.schema,
                "src_table": part.table,
                "topic": part.topic,
                "partition_id": part.partition_id,
                "group_id": part.group_id,
                "group_state": part.group_state,
                "committed_offset": c_off,
                "high_watermark": high,
                "low_watermark": low,
                "lag": lag,
                "collect_ts": collect_ts,
            }
        )
    return rows


def _write_rows(db: Session, rows: list[dict[str, Any]]) -> None:
    """时序表整批追加。"""
    db.add_all(CdcConsumerOffset(**row) for row in rows)
    db.flush()


def cleanup_offset_history(db: Session) -> int:
    """天级清理：Kafka 位点时序表与 binlog 历史表，超过 OFFSET_HISTORY_RETENTION_DAYS 删除。

    覆盖 cdc_consumer_offset、cdc_binlog_offset_history；保留天数 <=0 表示不清理。
    返回删除总行数。
    """
    retention_days = get_settings().offset_history_retention_days
    if retention_days <= 0:
        return 0
    cutoff = now_utc_naive() - timedelta(days=retention_days)
    n = db.execute(
        delete(CdcConsumerOffset).where(CdcConsumerOffset.collect_ts < cutoff)
    ).rowcount or 0
    n += db.execute(
        delete(CdcBinlogOffsetHistory).where(
            CdcBinlogOffsetHistory.collect_ts < cutoff
        )
    ).rowcount or 0
    return n


def _chunks(items: list, size: int):
    if size <= 0:
        size = 1
    for i in range(0, len(items), size):
        yield items[i : i + size]


def _future_result(fut, timeout: int, what: str):
    try:
        return fut.result(timeout=timeout)
    except TypeError:
        return fut.result()
    except Exception as exc:  # noqa: BLE001
        LOG.warning("%s: %s", what, exc)
        raise


def _admin_futures(batch_fn, items: list, item_fn, *, what: str) -> dict:
    try:
        return dict(batch_fn(items) or {})
    except Exception as exc:  # noqa: BLE001
        LOG.warning("%s failed, fallback per-item: %s", what, exc)
    out: dict = {}
    for item in items:
        try:
            out.update(item_fn(item) or {})
        except Exception as one_exc:  # noqa: BLE001
            LOG.warning("%s %s: %s", what, item, one_exc)
    return out


def _describe_groups(
    admin, group_ids: list[str], *, timeout: int
) -> dict[str, str]:
    if not group_ids:
        return {}
    out: dict[str, str] = {}
    for chunk in _chunks(group_ids, _GROUP_ADMIN_CHUNK):
        futs = _admin_futures(
            admin.describe_consumer_groups,
            chunk,
            lambda gid: admin.describe_consumer_groups([gid]),
            what="describe groups",
        )
        for gid, fut in futs.items():
            try:
                desc = _future_result(fut, timeout, f"describe group {gid}")
            except Exception:  # noqa: BLE001
                continue
            out[gid] = getattr(desc.state, "name", None) or str(desc.state)
    return out


def _committed_from_offsets(offsets) -> dict[tuple[str, int], int]:
    committed: dict[tuple[str, int], int] = {}
    for tp in offsets.topic_partitions:
        if tp.error:
            continue
        committed[(tp.topic, tp.partition)] = tp.offset
    return committed


def _list_group_committed(
    admin, group_ids: list[str], *, timeout: int
) -> dict[str, dict[tuple[str, int], int]]:
    """按 group 拉取 committed offset。

    Kafka AdminClient 明确只支持一次查询一个 consumer group，不可批量。
    """
    if not group_ids:
        return {}
    from confluent_kafka import ConsumerGroupTopicPartitions

    out: dict[str, dict[tuple[str, int], int]] = {}
    for gid in group_ids:
        try:
            futs = admin.list_consumer_group_offsets(
                [ConsumerGroupTopicPartitions(gid)]
            ) or {}
            fut = futs.get(gid)
            if fut is None:
                continue
            offsets = _future_result(fut, timeout, f"list offsets {gid}")
        except Exception as exc:  # noqa: BLE001
            LOG.warning("list group offsets %s: %s", gid, exc)
            continue
        out[gid] = _committed_from_offsets(offsets)
    return out


def _list_low_high(
    admin, keys: list[tuple[str, int]], *, timeout: int
) -> dict[tuple[str, int], tuple[int, int]]:
    if not keys:
        return {}
    from confluent_kafka import TopicPartition
    from confluent_kafka.admin import OffsetSpec

    out: dict[tuple[str, int], tuple[int, int]] = {}
    for chunk in _chunks(keys, _LIST_OFFSETS_CHUNK):
        tps = [TopicPartition(t, p) for t, p in chunk]
        try:
            latest = admin.list_offsets({tp: OffsetSpec.latest() for tp in tps})
            earliest = admin.list_offsets({tp: OffsetSpec.earliest() for tp in tps})
        except Exception as exc:  # noqa: BLE001
            LOG.warning("list watermarks failed: %s", exc)
            continue
        for tp in tps:
            try:
                high = _future_result(
                    latest[tp], timeout, f"list latest {tp.topic}[{tp.partition}]"
                ).offset
                low = _future_result(
                    earliest[tp], timeout, f"list earliest {tp.topic}[{tp.partition}]"
                ).offset
            except Exception:  # noqa: BLE001
                continue
            out[(tp.topic, tp.partition)] = (low, high)
    return out


def _augment_expected_partitions(
    partitions: set[tuple[str, int]],
    expected_topics: list[str],
    topic_meta: dict | None,
) -> None:
    """
    零流量兜底：Sink 从未提交位点的分区（空表 / 空分区）不会出现在 group offsets 里，
    须按目录期望 Topic 补齐分区，否则该表永远无 offset 行、
    offset_snapshots_insufficient 会挡整库落地闸门。topic_meta 为 None（元数据获取失败）时跳过。
    """
    if topic_meta is None:
        return
    for topic in expected_topics:
        t_meta = topic_meta.get(topic)
        if t_meta is None or t_meta.error is not None:
            LOG.info("expected topic missing (no events yet?): %s", topic)
            continue
        for pid in t_meta.partitions:
            partitions.add((topic, pid))


def _table_from_topic(topic: str, table_prefix: str) -> str:
    if topic.startswith(table_prefix):
        return topic[len(table_prefix) :]
    parts = topic.split(".")
    return parts[-1] if parts else topic
