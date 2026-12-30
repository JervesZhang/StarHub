"""直读 Kafka Connect `connect-offsets`，判断 Debezium Source 是否仍在 snapshot。

Connect 内部 topic 固定 JSON（与业务 Avro converter 无关）。
Debezium MySQL 位点：`snapshot=true|last|incremental` 表示 Source 仍在快照；
去掉该字段或 false 表示已切到 streaming。blocking / initial 共用此标志。
"""

from __future__ import annotations

import json
import logging
import threading
import time
from typing import Any

from app.config import get_settings

LOG = logging.getLogger("star-hub-manager.connect-offsets")

# confluent_kafka 各客户端共用的 bootstrap 配置键。
_BOOTSTRAP_CONF = "bootstrap.servers"

_IN_PROGRESS_FLAGS = frozenset({"true", "last", "incremental", "1", "yes"})
_CACHE_TTL_SEC = 5.0
_cache_lock = threading.Lock()
_cache: tuple[float, dict[str, dict[str, Any]]] | None = None


class ConnectOffsetError(RuntimeError):
    pass


def _unwrap(value: Any) -> Any:
    """JsonConverter schemas.enable=true 时剥 payload。"""
    seen = 0
    while isinstance(value, dict) and "payload" in value and seen < 4:
        value = value.get("payload")
        seen += 1
    return value


def decode_json_bytes(raw: bytes | None) -> Any:
    if not raw:
        return None
    if raw[0:1] == b"\x00":
        raise ConnectOffsetError("connect-offsets looks Avro-framed, expect JSON")
    text = raw.decode("utf-8")
    return json.loads(text)


def connector_name_from_key(raw: bytes | None) -> str | None:
    """Connect offset key：`["connector-name", {partition}]`。"""
    try:
        data = _unwrap(decode_json_bytes(raw))
    except (ConnectOffsetError, UnicodeDecodeError, json.JSONDecodeError, TypeError):
        return None
    if isinstance(data, list) and data:
        name = data[0]
        if name is None:
            return None
        text = str(name).strip()
        return text or None
    return None


def decode_offset_value(raw: bytes | None) -> dict[str, Any] | None:
    try:
        data = _unwrap(decode_json_bytes(raw))
    except (ConnectOffsetError, UnicodeDecodeError, json.JSONDecodeError, TypeError):
        return None
    return extract_debezium_offset(data)


def extract_debezium_offset(data: Any) -> dict[str, Any] | None:
    """从 Connect REST offsets 或 topic JSON 取出 Debezium MySQL 位点对象。"""
    data = _unwrap(data)
    if not isinstance(data, dict):
        return None
    items = data.get("offsets")
    if isinstance(items, list):
        picked: dict[str, Any] | None = None
        for item in items:
            if not isinstance(item, dict):
                continue
            off = item.get("offset")
            if isinstance(off, dict) and off:
                picked = dict(off)
                break
        return picked
    if any(k in data for k in ("file", "pos", "gtids", "ts_sec", "snapshot")):
        return dict(data)
    nested = data.get("offset")
    if isinstance(nested, dict):
        return dict(nested)
    return None


def snapshot_in_progress(offset: dict[str, Any] | None) -> bool:
    """Debezium Source 位点是否仍处于 snapshot / incremental snapshot。"""
    if not offset:
        return False
    snap = offset.get("snapshot")
    if snap is True:
        return True
    # False/None 不视为进行中；其余类型按字符串归一后再比对标记集合。
    if str(snap).strip().lower() in _IN_PROGRESS_FLAGS:
        return True
    inc = offset.get("incremental_snapshot_collections")
    if isinstance(inc, str) and inc.strip():
        return True
    if isinstance(inc, (list, dict)) and inc:
        return True
    return False


def _as_int(value: Any) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def offset_ts_sec(offset: dict[str, Any] | None) -> int | None:
    """位点里的 binlog 事件时间（秒）。心跳推进 file/pos 但不刷新本字段。"""
    if not offset:
        return None
    ts = _as_int(offset.get("ts_sec"))
    if ts is None or ts <= 0:
        return None
    return ts


def ts_sec_caught_up(
    offset: dict[str, Any] | None,
    *,
    now_ts: float,
    max_behind_sec: int,
) -> bool:
    """connect-offsets.ts_sec 是 binlog 事件时间，不是 connector 墙上时钟。

    事件时间接近或超过当前时间（含 flush/处理落后的宽限）即视为已消费到最新 binlog。
    """
    ts = offset_ts_sec(offset)
    if ts is None:
        return False
    return (now_ts - ts) <= max(1, int(max_behind_sec))


# 跨文件估算中间完整 binlog 文件体积的兜底单文件体积（500MiB，MySQL 常见取值）。
# 正常路径每轮从源库取回 max_binlog_size 并按实例使用（见 effective_binlog_file_bytes），
# 仅当该次未读到（权限/版本差异）时才回退本值——此处无需再开放配置项。
_ASSUMED_BINLOG_FILE_BYTES = 524_288_000
# 同文件时视为「已追上」的缺口容差，取 MySQL 默认 max_binlog_size 上限 1GiB。
# max_binlog_size 是软上限、各实例可配置更大，容差取到该量级可避免把「同文件」误判为未追上。
_SAME_FILE_CATCHUP_BYTES = 1_073_741_824


def _binlog_index(file_name: str | None) -> tuple[str, int] | None:
    raw = str(file_name or "").strip()
    if not raw:
        return None
    base, sep, num = raw.rpartition(".")
    if not sep or not num.isdigit():
        return (raw, 0)
    return (base, int(num))


def binlog_bytes_behind(
    offset_file: Any,
    offset_pos: Any,
    master_file: Any,
    master_pos: Any,
    *,
    assumed_file_bytes: int = _ASSUMED_BINLOG_FILE_BYTES,
) -> int | None:
    """Source offset 落后源库当前 binlog 的大约字节数。

    同文件：master_pos - offset_pos。
    跨文件：delta_files * 假定文件大小 + master_pos - offset_pos。
    offset 文件序号已超过源库则视为 0（采集竞态）。
    """
    off = _binlog_index(str(offset_file) if offset_file else None)
    master = _binlog_index(str(master_file) if master_file else None)
    op = _as_int(offset_pos)
    mp = _as_int(master_pos)
    if off is None or master is None or op is None or mp is None:
        return None
    if off[0] != master[0]:
        return None
    if master[1] > off[1]:
        return max(
            0,
            (master[1] - off[1]) * max(1, int(assumed_file_bytes)) + mp - op,
        )
    if master[1] < off[1]:
        return 0
    return max(0, mp - op)


def _same_binlog_file(offset_file: Any, master_file: Any) -> bool:
    off = _binlog_index(str(offset_file) if offset_file else None)
    master = _binlog_index(str(master_file) if master_file else None)
    if off is None or master is None:
        return False
    return off == master


def effective_binlog_file_bytes(
    master: dict[str, Any] | None, default: int = _ASSUMED_BINLOG_FILE_BYTES
) -> int:
    """跨文件估算用的单文件体积：优先源库 max_binlog_size，缺失或非法回退默认值。

    max_binlog_size 是软上限（文件可能略超），但不影响跨文件累加估算的正确性；
    各实例取值不同，故须按实例采回而非全局写死。default 缺省即内置兜底值，
    仅调用方需要显式指定兜底值时才传。
    """
    raw = _as_int((master or {}).get("max_binlog_size"))
    if raw is None or raw <= 0:
        return max(1, int(default))
    return raw


def binlog_file_purged(offset_file: Any, earliest_file: Any) -> bool:
    """连接器位点文件是否已早于源库保留的最早 binlog（即位点已被 PURGE）。

    早于保留起点时按该位点重启必然触发 Error 1236 并要求全量重新初始化，
    调用方据此拒绝自动重启、直接告警。任一文件名不可解析或前缀不同
    （命名规则不一致）时返回 False，不阻断判断。
    """
    off = _binlog_index(str(offset_file) if offset_file else None)
    first = _binlog_index(str(earliest_file) if earliest_file else None)
    if off is None or first is None or off[0] != first[0]:
        return False
    return off[1] < first[1]


def binlog_offset_reached(
    consumed_file: Any,
    consumed_pos: Any,
    watermark_file: Any,
    watermark_pos: Any,
) -> bool:
    """消费 file/pos 是否已达到或超过水位（先比文件序号，同文件再比 pos）。

    高吞吐下消费文件与源库当前文件可以不同；小时就绪只要求越过 :05 快照，
    不要求追上此刻 SHOW MASTER STATUS。
    """
    off = _binlog_index(str(consumed_file) if consumed_file else None)
    wm = _binlog_index(str(watermark_file) if watermark_file else None)
    op = _as_int(consumed_pos)
    wp = _as_int(watermark_pos)
    if off is None or wm is None or op is None or wp is None:
        return False
    if off[0] != wm[0]:
        return False
    if off[1] > wm[1]:
        return True
    if off[1] < wm[1]:
        return False
    return op >= wp


def source_streaming_caught_up(
    offset: dict[str, Any] | None,
    *,
    master: dict[str, Any] | None,
    now_ts: float,
    max_behind_sec: int,
    max_behind_bytes: int,
    assumed_file_bytes: int = _ASSUMED_BINLOG_FILE_BYTES,
) -> tuple[bool, int | None]:
    """snapshot 结束后判定 Source 是否已追上源库增量。

    优先 ts_sec：已贴着当前时间则不必查源库。
    否则同文件且缺口小于同文件容差（_SAME_FILE_CATCHUP_BYTES）视为追上——心跳提交会
    推进 file/pos 但不刷新 ts_sec，空闲库 ts_sec 会停在最后一条真实 DML。
    跨文件仍可用 max_behind_bytes 兜底。主从复制延迟不在本判定范围内。
    """
    if not offset:
        return False, None
    master = master or {}
    behind = binlog_bytes_behind(
        offset.get("file"),
        offset.get("pos"),
        master.get("file"),
        master.get("pos"),
        assumed_file_bytes=assumed_file_bytes,
    )
    if ts_sec_caught_up(offset, now_ts=now_ts, max_behind_sec=max_behind_sec):
        return True, behind
    if behind is None:
        return False, behind
    if behind <= max(0, int(max_behind_bytes)):
        return True, behind
    if _same_binlog_file(offset.get("file"), master.get("file")):
        return behind < _SAME_FILE_CATCHUP_BYTES, behind
    return False, behind


def _fetch_via_rest(
    names: set[str],
) -> tuple[dict[str, dict[str, Any]], frozenset[str], bool]:
    """返回 (name→offset, 明确无位点的 name, REST 是否可用)。404 视为集群不支持 offsets API。

    REST 对每个 name 都是权威回答：请求成功但取不到位点（delete offsets 后 / 快照尚未
    落盘）必须记入 missing，交由调用方剔除缓存旧值，否则会把上一轮位点当现役位点。
    """
    from app.connect_client import ConnectError, get_offsets

    out: dict[str, dict[str, Any]] = {}
    missing: set[str] = set()
    for name in names:
        try:
            body = get_offsets(name)
        except ConnectError as exc:
            if exc.status_code == 404:
                LOG.info("GET /connectors/%s/offsets 404, fall back to topic", name)
                return {}, frozenset(), False
            LOG.warning("GET offsets failed connector=%s: %s", name, exc)
            continue
        payload = extract_debezium_offset(body)
        if payload:
            out[name] = payload
        else:
            missing.add(name)
    return out, frozenset(missing), True


def fetch_connector_offsets(
    names: set[str] | None = None,
    *,
    force: bool = False,
) -> dict[str, dict[str, Any]]:
    """读取 Source 位点：优先 Connect REST /offsets，失败再扫 connect-offsets topic。

    本轮扫描已明确判定「无位点」的名字会从缓存中剔除并返回缺席：调用方据「位点是否存在」
    判断状态（如初始化快照是否结束），沿用旧值会把上一轮位点当成现役位点。
    """
    global _cache
    wanted = {n for n in (names or set()) if n}
    now = time.monotonic()
    with _cache_lock:
        if (
            not force
            and _cache is not None
            and now - _cache[0] < _CACHE_TTL_SEC
        ):
            cached = _cache[1]
            if not wanted:
                return dict(cached)
            if all(n in cached for n in wanted):
                return {k: cached[k] for k in wanted}
    if wanted:
        scanned, stale = _scan_wanted(wanted)
    else:
        scanned, deleted, _ = _scan_connect_offsets_topic()
        stale = deleted
    with _cache_lock:
        prev = _cache[1] if _cache is not None else {}
        merged = dict(prev)
        for name in stale:
            merged.pop(name, None)
        merged.update(scanned)
        _cache = (time.monotonic(), merged)
    if not wanted:
        return dict(merged)
    return {k: merged[k] for k in wanted if k in merged}


def read_offsets_exact(name: str) -> tuple[bool, dict[str, Any] | None]:
    """单 connector 权威读取位点（不读缓存）：返回 (本次是否可判定, 位点)。

    与 fetch_connector_offsets 的唯一差别是「不接受上次已知值」：后者在 REST 瞬时失败
    （500/超时）时会沿用缓存旧值，供连续采样（binlog 进度）使用；而轮次收尾、位点存在性
    这类判定必须用现役位点——旧值（snapshot 标记早已摘掉）会被当成本轮产物，把没跑快照
    的轮次判成功，或让未落盘位点的增量 connector 通过前置校验。

    不可判定（REST 报错且无 topic 兜底结论）返回 (False, None)，由调用方按「读取失败」
    处理：读不到就等下一轮，不得据此判完成，也不得据此判失败。
    """
    from app.connect_client import ConnectError, get_offsets

    try:
        body = get_offsets(name)
    except ConnectError as exc:
        if exc.status_code != 404:
            LOG.warning("GET offsets failed connector=%s: %s", name, exc)
            return False, None
        # 404：集群可能不支持 offsets API（旧版 Connect），也可能是 connector 不存在，
        # 两种都退化为 topic 扫描——tombstone 与「读完整」都能给出确定结论。
    else:
        return True, extract_debezium_offset(body)
    scanned, deleted, complete = _scan_connect_offsets_topic()
    if name in scanned:
        return True, scanned[name]
    if name in deleted or complete:
        return True, None
    return False, None


def _scan_wanted(
    wanted: set[str],
) -> tuple[dict[str, dict[str, Any]], frozenset[str]]:
    """按 wanted 读取位点，返回 (name→位点, 本轮明确无位点的 name)。

    REST 可用时以 REST 为准（每个 name 都有权威回答）；否则退化为整 topic 扫描：
    读完整才能把「未出现」当「无位点」，未读完只认 tombstone。
    """
    rest_map, rest_missing, rest_ok = _fetch_via_rest(wanted)
    if rest_ok:
        return rest_map, rest_missing
    scanned, deleted, complete = _scan_connect_offsets_topic()
    absent = frozenset(wanted - set(scanned)) if complete else frozenset()
    return scanned, deleted | absent


def _record_offset_message(
    msg: Any,
    out: dict[str, dict[str, Any]],
    deleted: set[str],
    raw_keys: dict[str, set[tuple[bytes, int]]] | None = None,
) -> None:
    """把一条 connect-offsets 记录写入结果。

    value=null 是 delete offsets 写入的 tombstone：按「已删除」处理，并丢弃同一 key
    先前读到的历史值（否则会把早先的位点当作现役位点）。

    raw_keys 非空时同时收集「当前仍带值」的**原始 key 字节与所在分区**：解析后的位点对象
    无法还原字节，而按字节原样重放 tombstone 必须与旧记录落在同一分区（见
    purge_offsets_topic_tombstones）。同一 key 若在本轮扫描里被 tombstone 覆盖，则随之剔除。
    """
    key = msg.key()
    name = connector_name_from_key(key)
    if not name:
        return
    payload = decode_offset_value(msg.value())
    if payload is None:
        out.pop(name, None)
        deleted.add(name)
        if raw_keys is not None and key is not None:
            raw_keys.get(name, set()).discard((key, msg.partition()))
        return
    out[name] = payload
    deleted.discard(name)
    if raw_keys is not None and key is not None:
        raw_keys.setdefault(name, set()).add((key, msg.partition()))


def _scan_connect_offsets_topic(
    raw_keys_out: dict[str, set[tuple[bytes, int]]] | None = None,
) -> tuple[dict[str, dict[str, Any]], frozenset[str], bool]:
    """扫描 connect-offsets topic，返回 (name→位点, 已删除的 name, 是否读完整)。

    每次从 earliest 读起，同一 key 以最后一条为准：value=null 是 delete offsets 写入
    的 tombstone，必须按「已删除」处理并丢弃此前读到的历史值，否则会把早先的位点
    （snapshot 标记已消失）当作现役位点返回。

    raw_keys_out 非空时额外收集各 connector 现役记录的原始 key 字节与分区，供
    purge_offsets_topic_tombstones 按字节重放 tombstone。
    """
    settings = get_settings()
    if not settings.kafka_bootstrap:
        raise ConnectOffsetError("KAFKA_BOOTSTRAP empty")
    topic = (settings.connect_offsets_topic or "").strip()
    if not topic:
        raise ConnectOffsetError("CONNECT_OFFSETS_TOPIC empty")
    try:
        from confluent_kafka import Consumer, KafkaError, TopicPartition
        from confluent_kafka.admin import AdminClient, OffsetSpec
    except ImportError as exc:
        raise ConnectOffsetError("confluent-kafka not installed") from exc

    timeout = max(5, int(settings.connect_offsets_timeout_sec))
    admin = AdminClient({_BOOTSTRAP_CONF: settings.kafka_bootstrap})
    try:
        meta = admin.list_topics(topic, timeout=timeout)
    except Exception as exc:
        raise ConnectOffsetError(f"list {topic} failed: {exc}") from exc
    t_meta = (meta.topics or {}).get(topic)
    if t_meta is None or t_meta.error is not None:
        raise ConnectOffsetError(f"topic missing: {topic}")
    tps = [TopicPartition(topic, pid) for pid in t_meta.partitions]
    if not tps:
        return {}, frozenset(), True
    try:
        latest = admin.list_offsets({tp: OffsetSpec.latest() for tp in tps})
        earliest = admin.list_offsets({tp: OffsetSpec.earliest() for tp in tps})
        high = {tp.partition: latest[tp].result().offset for tp in tps}
        low = {tp.partition: earliest[tp].result().offset for tp in tps}
    except Exception as exc:
        raise ConnectOffsetError(f"list watermarks {topic} failed: {exc}") from exc

    consumer = Consumer(
        {
            _BOOTSTRAP_CONF: settings.kafka_bootstrap,
            "group.id": "__starhub_manager_connect_offsets",
            "enable.auto.commit": False,
        }
    )
    out: dict[str, dict[str, Any]] = {}
    deleted: set[str] = set()
    # 只有读完（remaining 清空）才算「完整」：未读完时「未出现」不等于「无位点」，
    # 调用方据此决定是否剔除缓存旧值。异常中断时保持 False，不放大成「已删除」。
    complete = False
    remaining: set[int] = set()
    try:
        assigned = [
            TopicPartition(topic, tp.partition, low[tp.partition]) for tp in tps
        ]
        consumer.assign(assigned)
        remaining = {p for p, h in high.items() if h > low.get(p, 0)}
        deadline = time.monotonic() + timeout
        idle = 0
        while remaining and time.monotonic() < deadline:
            msg = consumer.poll(1.0)
            if msg is None:
                idle += 1
                if idle >= 3:
                    for tp in consumer.position(assigned):
                        pid = tp.partition
                        if tp.offset >= high.get(pid, 0):
                            remaining.discard(pid)
                    if idle >= 8:
                        break
                continue
            idle = 0
            err = msg.error()
            if err:
                if err.code() == KafkaError._PARTITION_EOF:
                    remaining.discard(msg.partition())
                continue
            _record_offset_message(msg, out, deleted, raw_keys_out)
            if msg.offset() + 1 >= high.get(msg.partition(), 0):
                remaining.discard(msg.partition())
        complete = not remaining
    finally:
        consumer.close()
    LOG.debug("connect-offsets connectors=%s topic=%s", len(out), topic)
    return out, frozenset(deleted), complete


def purge_offsets_topic_tombstones(name: str) -> int:
    """直接向 connect-offsets 写 tombstone，清掉 connector 的残留位点；返回写入条数。

    只在官方 `DELETE /connectors/{name}/offsets` 不可用时使用：该接口以 connector 为操作
    对象，connector 已不存在就只剩 404，条目无人清理（`DELETE /connectors/{name}` 只删
    config），此时按字节重放 tombstone 是唯一手段。

    为什么复用扫描读到的 key 字节与分区，而不是自己拼 key：
    - key 由 Connect 的 internal key converter 序列化（JSON 带 schema 信封），字段顺序与
      schema 描述都由它决定，手工拼装无法保证字节一致；
    - `KafkaOffsetBackingStore` 加载位点时从 earliest 读到末尾、同 key 以最后一条为准，
      因此「字节一致 + 落在同一分区」的 tombstone 必然覆盖旧值；
    - 分区直接取自扫描时读到的 `msg.partition()`，不依赖 librdkafka 的默认分区器与 Java
      默认分区器（murmur2）是否一致——分区给错会写到一个没人读的分区，tombstone 静默失效。

    本函数只负责「把写发出去并确认送达」（acks=all + flush + delivery report）；是否真的
    生效仍由调用方随后重新读取裁定。
    """
    settings = get_settings()
    if not settings.kafka_bootstrap:
        raise ConnectOffsetError("KAFKA_BOOTSTRAP empty")
    topic = (settings.connect_offsets_topic or "").strip()
    if not topic:
        raise ConnectOffsetError("CONNECT_OFFSETS_TOPIC empty")
    raw_keys: dict[str, set[tuple[bytes, int]]] = {}
    _scan_connect_offsets_topic(raw_keys_out=raw_keys)
    targets = sorted(raw_keys.get(name, set()))
    if not targets:
        LOG.debug("no offset records to tombstone connector=%s topic=%s", name, topic)
        return 0
    try:
        from confluent_kafka import Producer
    except ImportError as exc:
        raise ConnectOffsetError("confluent-kafka not installed") from exc

    producer = Producer({_BOOTSTRAP_CONF: settings.kafka_bootstrap})
    errors: list[str] = []

    def _on_delivery(err: Any, _msg: Any) -> None:
        if err is not None:
            errors.append(str(err))

    for key_bytes, partition in targets:
        producer.produce(
            topic,
            key=key_bytes,
            value=None,
            partition=partition,
            on_delivery=_on_delivery,
        )
    timeout = max(5, int(settings.connect_offsets_timeout_sec))
    pending = producer.flush(timeout)
    if pending:
        raise ConnectOffsetError(f"tombstone not delivered within {timeout}s: {pending}")
    if errors:
        raise ConnectOffsetError(f"tombstone delivery failed: {errors[0]}")
    LOG.warning(
        "offset tombstones written connector=%s topic=%s n=%s partitions=%s",
        name,
        topic,
        len(targets),
        sorted({p for _, p in targets}),
    )
    return len(targets)
