from __future__ import annotations

import logging
import re
from typing import Any, Mapping

from app.config import get_settings
from app.exceptions import KafkaTopicError
from app.templating import topic_name
from app.validate import require_ident, unique_idents

LOG = logging.getLogger("star-hub-manager.kafka-topics")

# 数据 Topic 统一单分区：Debezium 读 binlog 单线程，单分区吞吐足够；
# 表级严格有序简化 ODS 合并与就绪判定；S3 Sink 按分区滚动文件，单分区减少小文件。
# Sink 并行度靠 topic 数量（整库多表）保障。个别超热点表可在 Source topic.creation 按组覆写。
DEFAULT_TOPIC_PARTITIONS = 1
DEFAULT_REPLICATION_FACTOR = 3
_CREATE_TIMEOUT_SEC = 15
# Schema 事件必须严格有序并完整保留，避免重启后无法恢复表结构。
_SCHEMA_TOPIC_CONFIG = {
    "cleanup.policy": "delete",
    "retention.ms": "-1",
    "retention.bytes": "-1",
}


def _to_int(value: Any, default: int) -> int:
    try:
        n = int(str(value))
        return n if n > 0 else default
    except (TypeError, ValueError):
        return default


def _default_replication_factor() -> int:
    """环境默认副本数（TOPIC_REPLICATION_FACTOR），非法值回退常量 3。"""
    return _to_int(get_settings().topic_replication_factor, DEFAULT_REPLICATION_FACTOR)


def topic_settings_from_config(cfg: Mapping[str, Any] | None) -> tuple[int, int]:
    """从 Source 配置取 topic.creation 默认分区数与副本数（与 Debezium 自动建保持一致）。"""
    cfg = cfg or {}
    return (
        _to_int(cfg.get("topic.creation.default.partitions"), DEFAULT_TOPIC_PARTITIONS),
        _to_int(
            cfg.get("topic.creation.default.replication.factor"),
            _default_replication_factor(),
        ),
    )


def apply_topic_replication(cfg: dict[str, Any], replication_factor: int) -> dict[str, Any]:
    """将请求指定的副本数写入 Source topic.creation 相关配置（含 schema-group）。"""
    rf = str(_to_int(replication_factor, _default_replication_factor()))
    for key in list(cfg):
        if key.startswith("topic.creation.") and key.endswith(".replication.factor"):
            cfg[key] = rf
    cfg["topic.creation.default.replication.factor"] = rf
    return cfg


def ensure_business_topics(
    instance: str,
    schema: str,
    tables: list[str],
    *,
    partitions: int,
    replication_factor: int,
    source_config: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """
    预建业务 Topic 及 Source 配置中的 schema topics。数据 Topic 的唯一创建路径。

    必须先于 Source connector 创建 / table.include.list 变更调用，保证 Source 启动时
    数据 Topic 已存在，杜绝 Debezium topic.creation 自动建（其 default 组配置仅为
    Connect 对 schema-group 的形式要求，对数据 Topic 不再生效）。同时覆盖空表场景：
    空表（快照零行）无事件不建 Topic，会因无 offset 行以 offset_snapshots_insufficient
    挡整库闸门；预建后空 Topic 走「无提交位点且 lag=0 视为已追平」兜底通过。

    本函数不抛异常，失败记入 errors；调用方须在 errors 非空时阻断接入 / 变更
    （调用点先于任何 Connect 副作用，阻断后 DB 事务回滚即干净）。结果由调用方入 audit。
    """
    result: dict[str, Any] = {"created": [], "existing": [], "errors": []}
    try:
        _create_topics(
            result, instance, schema, tables, partitions, replication_factor, source_config
        )
    except Exception as exc:  # noqa: BLE001
        LOG.warning("pre-create topics failed %s.%s: %s", instance, schema, exc)
        result["errors"].append(f"unexpected:{exc}")
    return result


def _schema_change_replication_factor(cfg: Mapping[str, Any], topic: str) -> int:
    """按声明顺序匹配 Connect 创建组，未匹配时沿用 default 副本数。"""
    _, default = topic_settings_from_config(cfg)
    for group in str(cfg.get("topic.creation.groups") or "").split(","):
        group = group.strip()
        if not group or group == "default":
            continue
        prefix = f"topic.creation.{group}."
        include = str(cfg.get(prefix + "include") or "")
        exclude = str(cfg.get(prefix + "exclude") or "")
        # Connect 的 include/exclude 是正则列表；列表内任一完整匹配即命中。
        included = any(re.fullmatch(pattern.strip(), topic) for pattern in include.split(",") if pattern.strip())
        excluded = any(re.fullmatch(pattern.strip(), topic) for pattern in exclude.split(",") if pattern.strip())
        if included and not excluded:
            return _to_int(cfg.get(prefix + "replication.factor"), default)
    return default


def _schema_topics_from_config(
    cfg: Mapping[str, Any],
) -> list[tuple[str, str, int, int, dict[str, str]]]:
    """使用渲染后的名称与 history 集群；仅启用 schema change 时创建 topic.prefix。"""
    bootstrap = get_settings().kafka_bootstrap
    _, rf = topic_settings_from_config(cfg)
    topics: list[tuple[str, str, int, int, dict[str, str]]] = []
    history = str(cfg.get("schema.history.internal.kafka.topic") or "").strip()
    if history:
        history_bootstrap = str(
            cfg.get("schema.history.internal.kafka.bootstrap.servers") or bootstrap or ""
        ).strip()
        topics.append((history_bootstrap, history, 1, rf, dict(_SCHEMA_TOPIC_CONFIG)))
    prefix = str(cfg.get("topic.prefix") or "").strip()
    schema_changes = str(cfg.get("include.schema.changes", "true")).strip().lower()
    if prefix and schema_changes == "true":
        if history == prefix:
            raise ValueError("schema history and schema change must use distinct topics")
        change_rf = _schema_change_replication_factor(cfg, prefix)
        topics.append((bootstrap, prefix, 1, change_rf, dict(_SCHEMA_TOPIC_CONFIG)))
    return topics


def require_schema_topics(cfg: Mapping[str, Any]) -> dict[str, Any]:
    """Source 创建/更新前预建 schema topics；失败阻断所有 Connect 写操作。"""
    result: dict[str, Any] = {"created": [], "existing": [], "errors": []}
    try:
        _create_topic_specs(result, _schema_topics_from_config(cfg))
    except Exception as exc:  # noqa: BLE001
        LOG.warning("pre-create schema topics failed: %s", exc)
        result["errors"].append(f"unexpected:{exc}")
    if result["errors"]:
        raise KafkaTopicError(f"pre-create schema topics failed: {result['errors']}")
    return result


def _create_topics(
    result: dict[str, Any],
    instance: str,
    schema: str,
    tables: list[str],
    partitions: int,
    replication_factor: int,
    source_config: Mapping[str, Any] | None = None,
) -> None:
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    names = unique_idents(tables, "table")
    bootstrap = get_settings().kafka_bootstrap
    rf = _to_int(replication_factor, _default_replication_factor())
    topics = [
        (bootstrap, topic_name(instance, schema, t), partitions, rf, {})
        for t in names
    ]
    if source_config is not None:
        # 与业务 Topic 对齐副本数，避免调用方漏改 schema-group 时仍按硬编码 3 预建。
        schema_cfg = apply_topic_replication(dict(source_config), rf)
        topics.extend(_schema_topics_from_config(schema_cfg))
    _create_topic_specs(result, topics)


def _create_topic_specs(
    result: dict[str, Any],
    topics: list[tuple[str, str, int, int, dict[str, str]]],
) -> None:
    if not topics:
        return
    # 不同 history bootstrap 分开请求，同集群同名 Topic 去重。
    by_bootstrap: dict[str, dict[str, tuple[int, int, dict[str, str]]]] = {}
    for bootstrap, name, parts, rf, config in topics:
        if not bootstrap:
            if "kafka_bootstrap_empty" not in result["errors"]:
                result["errors"].append("kafka_bootstrap_empty")
        else:
            specs = by_bootstrap.setdefault(bootstrap, {})
            spec = (parts, rf, config)
            if name in specs and specs[name] != spec:
                result["errors"].append(f"topic_spec_conflict:{name}")
            else:
                specs[name] = spec
    if result["errors"]:
        return
    try:
        from confluent_kafka import KafkaError, KafkaException
        from confluent_kafka.admin import AdminClient, NewTopic
    except ImportError:
        result["errors"].append(
            "confluent_kafka_not_installed: pip install 'confluent-kafka>=2.6.0'"
        )
        return

    for bootstrap, specs in by_bootstrap.items():
        existing_schema = []
        admin = AdminClient({"bootstrap.servers": bootstrap})
        futures = admin.create_topics(
            [
                NewTopic(
                    name,
                    num_partitions=parts,
                    replication_factor=rf,
                    config=config,
                )
                for name, (parts, rf, config) in specs.items()
            ],
            request_timeout=_CREATE_TIMEOUT_SEC,
        )
        for topic, fut in futures.items():
            try:
                fut.result()
                result["created"].append(topic)
            except KafkaException as exc:
                err = exc.args[0] if exc.args else None
                if getattr(err, "code", lambda: None)() == KafkaError.TOPIC_ALREADY_EXISTS:
                    if specs[topic][2]:
                        existing_schema.append(topic)
                    else:
                        result["existing"].append(topic)
                else:
                    LOG.warning("pre-create topic %s: %s", topic, exc)
                    result["errors"].append(f"{topic}:{exc}")
            except Exception as exc:  # noqa: BLE001
                LOG.warning("pre-create topic %s: %s", topic, exc)
                result["errors"].append(f"{topic}:{exc}")
        if existing_schema:
            _validate_existing_schema_topics(result, admin, specs, existing_schema)
    if result["created"]:
        LOG.info("pre-created topics: %s", result["created"])


def _validate_existing_schema_topics(
    result: dict[str, Any],
    admin: Any,
    specs: dict[str, tuple[int, int, dict[str, str]]],
    names: list[str],
) -> None:
    """已有 topic 只读验证，不自动修改；不安全或无法读取时阻断 Source 启动。"""
    from confluent_kafka.admin import ConfigResource, ResourceType

    # 不传 topic=，避免 Kafka 元数据查询隐式触发自动建 topic。
    metadata = admin.list_topics(timeout=_CREATE_TIMEOUT_SEC)
    configs = admin.describe_configs(
        [ConfigResource(ResourceType.TOPIC, name) for name in names],
        request_timeout=_CREATE_TIMEOUT_SEC,
    )
    for name in names:
        try:
            topic = metadata.topics.get(name)
            if topic is None or topic.error is not None:
                raise ValueError(f"metadata_unavailable:{getattr(topic, 'error', None)}")
            parts, rf, required_config = specs[name]
            if len(topic.partitions) != parts:
                raise ValueError(f"partitions={len(topic.partitions)} expected={parts}")
            if any(len(p.replicas) < rf for p in topic.partitions.values()):
                raise ValueError(f"replication_factor_below_required:{rf}")
            resource = ConfigResource(ResourceType.TOPIC, name)
            entries = configs[resource].result(timeout=_CREATE_TIMEOUT_SEC)
            for key, expected in required_config.items():
                actual = getattr(entries.get(key), "value", None)
                if actual != expected:
                    raise ValueError(f"{key}={actual} expected={expected}")
            result["existing"].append(name)
        except Exception as exc:  # noqa: BLE001
            LOG.warning("validate existing schema topic %s: %s", name, exc)
            result["errors"].append(f"{name}:{exc}")
