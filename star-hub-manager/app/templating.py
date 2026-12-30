from re import Match, compile as re_compile
from typing import Any

from app.queries import get_by_business_key
from app.redact import DB_PASSWORD_REF

_PLACEHOLDER = re_compile(r"\$\{([A-Za-z0-9_]+)\}")

# 系统模板业务键 name = role，由 SQL 种子手动初始化（物理主键为自增 id）
SYSTEM_TEMPLATE_NAMES = frozenset({"source", "source_instance", "source_init", "sink", "schema_sink"})

_SOURCE_PLACEHOLDERS = frozenset(
    {
        "instance_name",
        "schema",
        "db_host",
        "db_port",
        "db_user",
        "db_password",
        "db_server_id",
        "table_include_list",
        "kafka_hosts",
        "topic_partitions_num",
        "topic_replication_factor",
    }
)

# create_schema 渲染时注入的占位符。模板可少用，不可出现未知 ${key}。
ROLE_PLACEHOLDERS = {
    "source": _SOURCE_PLACEHOLDERS,
    "source_instance": frozenset(
        (_SOURCE_PLACEHOLDERS - {"schema"})
        | {"database_include_list"}
    ),
    # 全量初始化 connector 与增量 connector 同一组占位符（server_id 注入时错开）。
    "source_init": _SOURCE_PLACEHOLDERS,
    "sink": frozenset(
        {
            "instance_name",
            "schema",
            "workspace_name",
            "s3_bucket_name",
            "s3_region",
            "timezone",
        }
    ),
    "schema_sink": frozenset(
        {
            "workspace_name",
            "s3_bucket_name",
            "s3_region",
            "timezone",
        }
    ),
}


def get_template_config(db, role: str) -> dict[str, Any]:
    """只读 cdc_connector_template；缺行则失败（须先跑 SQL 种子）。"""
    from app.models import CdcConnectorTemplate

    if role not in SYSTEM_TEMPLATE_NAMES:
        raise KeyError(f"unknown connector template role: {role}")
    row = get_by_business_key(db, CdcConnectorTemplate, role)
    from app.soft_delete import is_alive

    if not is_alive(row) or not row.config_json:
        raise KeyError(
            f"connector template missing in cdc_connector_template: {role}; "
            "run sql/mysql_schema.sql"
        )
    return dict(row.config_json)


def collect_placeholders(node: Any) -> set[str]:
    found: set[str] = set()
    if isinstance(node, dict):
        for v in node.values():
            found.update(collect_placeholders(v))
    elif isinstance(node, list):
        for v in node:
            found.update(collect_placeholders(v))
    elif isinstance(node, str):
        found.update(_PLACEHOLDER.findall(node))
    return found


def validate_connector_fields(role: str, config: dict[str, Any]) -> None:
    """Connect REST 只接收扁平配置，Source 密码统一由实例提供。"""
    if any(isinstance(value, (dict, list)) for value in config.values()):
        raise ValueError("connector config must be flat; objects and arrays are not supported")
    is_source = role in {"source", "source_init", "source_instance"}
    if is_source and config.get("database.password") != DB_PASSWORD_REF:
        raise ValueError("database.password must be ${db_password}")
    for key, value in config.items():
        if isinstance(value, str) and DB_PASSWORD_REF in value and (
            not is_source or key != "database.password"
        ):
            raise ValueError("db_password must be the complete Source database.password value")


def validate_role_placeholders(role: str, config: dict[str, Any]) -> None:
    allowed = ROLE_PLACEHOLDERS.get(role)
    if allowed is None:
        return
    validate_connector_fields(role, config)
    unknown = sorted(collect_placeholders(config) - allowed)
    if unknown:
        raise ValueError(f"unknown template placeholders: {unknown}")


def render_role(db, role: str, mapping: dict[str, str]) -> dict[str, Any]:
    safe = {k: "" if v is None else str(v) for k, v in mapping.items()}
    template = get_template_config(db, role)
    validate_role_placeholders(role, template)
    return _walk(template, safe)


def _walk(node: Any, mapping: dict[str, str]) -> Any:
    if isinstance(node, dict):
        return {k: _walk(v, mapping) for k, v in node.items()}
    if isinstance(node, list):
        return [_walk(v, mapping) for v in node]
    if isinstance(node, str):
        def repl(m: Match) -> str:
            key = m.group(1)
            if key not in mapping:
                raise ValueError(f"template placeholder ${{{key}}} not provided")
            return mapping[key]

        return _PLACEHOLDER.sub(repl, node)
    return node


SOURCE_MODE_SCHEMA = "schema"
SOURCE_MODE_INSTANCE = "instance"
SOURCE_CONNECTOR_MODES = frozenset({SOURCE_MODE_SCHEMA, SOURCE_MODE_INSTANCE})


def schema_source_name(instance: str, schema: str) -> str:
    return f"cdc2kafka-{instance}-{schema}"


def instance_source_name(instance: str) -> str:
    return f"cdc2kafka-{instance}"


def effective_source_name(instance: str, schema: str, mode: str = SOURCE_MODE_SCHEMA) -> str:
    return (
        instance_source_name(instance)
        if mode == SOURCE_MODE_INSTANCE
        else schema_source_name(instance, schema)
    )


def init_source_name(instance: str, schema: str) -> str:
    """全量初始化 connector（snapshot.mode=initial_only）：同名重建，轮次间 STOPPED。

    轮次不存在 resume：每轮由接入队列删除旧 connector 与其位点后重建（冷启动快照），
    要么成功、要么失败。故该 connector 不开放 resume / pause / restart 动作。
    """
    return f"cdc2kafka-init-{instance}-{schema}"


def sink_name(instance: str, schema: str) -> str:
    return f"kafka2s3-{instance}-{schema}"


SCHEMA_SINK_NAME = "kafka2s3-schema_changes"
SCHEMA_SINK_CATALOG_INSTANCE = "_global"
# Debezium schema-change topic 为 cdc.{instance}（无库表后缀）
SCHEMA_SINK_TOPICS_REGEX = r"cdc\.[^.]+"


def schema_sink_name(_instance: str | None = None) -> str:
    return SCHEMA_SINK_NAME


def schema_sink_group_id() -> str:
    """全局 schema_sink 的 Connect consumer group。"""
    return f"connect-{SCHEMA_SINK_NAME}"


def sink_group_id(instance: str, schema: str) -> str:
    return f"connect-{sink_name(instance, schema)}"

# cdc_consumer_offset 中 schema_sink 位点的哨兵库/表名，与业务表位点隔离。
SCHEMA_SINK_OFFSET_SCHEMA = "_schema_sink"
SCHEMA_SINK_OFFSET_TABLE = "_all"


def table_include_list(schema: str, tables: list[str]) -> str:
    return ",".join(f"{schema}.{t}" for t in tables)


def topic_prefix(instance: str) -> str:
    return f"cdc.{instance}"


def topic_name(instance: str, schema: str, table: str) -> str:
    return f"{topic_prefix(instance)}.{schema}.{table}"
