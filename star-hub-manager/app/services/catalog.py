from __future__ import annotations

import logging
import re
from datetime import datetime
from functools import partial
from typing import Any

from sqlalchemy import delete, select, update
from sqlalchemy.orm import Session

from app.queries import get_by_business_key
from app import connect_client
from app.connect_client import ConnectError
from app.config import get_settings
from app.db import register_external_rollback
from app.models import (
    CdcAuditLog,
    CdcConnector,
    CdcConnectorStatus,
    CdcDwdTable,
    CdcInstance,
    CdcSchema,
    CdcSchemaOnboardTask,
    CdcTable,
)
from app.exceptions import ConflictError, DownstreamRefError, KafkaTopicError
from app.services.cache import cache
from app.services.connector_ops import (
    DESIRED_TO_ACTION,
    STATE_PAUSED,
    STATE_RUNNING,
    STATE_STOPPED,
    ensure_action_allowed,
    operational_state,
)
from app.services.kafka_topics import (
    apply_topic_replication,
    ensure_business_topics,
    require_schema_topics,
    topic_settings_from_config,
)
from app.services.onboard_tasks import (
    cancel_schema_tasks,
    drop_tables_from_pending,
    enqueue_add_tables,
    enqueue_create_schema_task,
    enqueue_snapshot,
    list_queued_tables,
    lock_schema_row,
    raise_if_running_add,
    task_out,
    task_tables,
)
from app.services.dwd_tables import advance_dwd_first_hour_keys
from app.services.server_ids import (
    ROLE_SOURCE_INIT,
    ROLE_SOURCE_SCHEMA,
    ensure_instance_server_id,
    ensure_schema_row_server_ids,
    ensure_schema_server_ids,
)
from app.services.source_connectors import (
    ROLE_SOURCE_INSTANCE,
    delete_instance_source_preserving_offsets,
    instance_schema_history_config,
    shared_members,
    source_payload,
    sync_instance_source,
)
from app.templating import (
    SCHEMA_SINK_CATALOG_INSTANCE,
    SCHEMA_SINK_NAME,
    SCHEMA_SINK_TOPICS_REGEX,
    init_source_name,
    render_role,
    schema_sink_name,
    sink_name,
    SOURCE_MODE_INSTANCE,
    effective_source_name,
    instance_source_name,
    schema_source_name,
    table_include_list,
    topic_prefix,
    validate_connector_fields,
)
from app.redact import DB_PASSWORD_REF, merge_connector_config
from app.validate import require_ident, unique_idents
from app.auth import current_operator
from app.soft_delete import (
    is_alive,
    mark_deleted,
    not_deleted,
    require_alive,
    revive,
    soft_delete_values,
)
from app.tz import now_utc_naive, partition_hour_key, partition_tz_name

LOG = logging.getLogger("star-hub-manager.catalog")

# Debezium Source 表清单配置键
DATABASE_INCLUDE_LIST_KEY = "database.include.list"
TABLE_INCLUDE_LIST_KEY = "table.include.list"
_REF_PREVIEW = 12


def utcnow() -> datetime:
    return now_utc_naive()


def _preview_names(names: list[str]) -> str:
    if len(names) <= _REF_PREVIEW:
        return ", ".join(names)
    return ", ".join(names[:_REF_PREVIEW]) + f" 等 {len(names)} 条"


def raise_if_downstream(action: str, groups: list[tuple[str, str, list[str]]]) -> None:
    """groups: (kind, label, names)。有任一下游则抛 DownstreamRefError。"""
    live = [(kind, label, names) for kind, label, names in groups if names]
    if not live:
        return
    parts = [f"{label} {_preview_names(names)}" for _, label, names in live]
    refs: list[dict[str, str]] = []
    for kind, _, names in live:
        refs.extend({"kind": kind, "name": n} for n in names)
    raise DownstreamRefError(
        f"无法{action}：存在下游引用（{'；'.join(parts)}）。请先处理后再试。",
        refs=refs,
    )


def list_alive_dwd_keys(
    db: Session,
    instance: str,
    schema: str,
    *,
    tables: list[str] | None = None,
    enabled_only: bool = False,
) -> list[str]:
    """未软删的 DWD 配置键。

    `enabled_only=True` 时仅统计已启用的 DWD 配置：停用库不依赖已停用的 DWD
    配置，避免残留的 enabled=0 行阻断停用。
    """
    q = select(CdcDwdTable).where(
        CdcDwdTable.src_instance == instance,
        CdcDwdTable.src_schema == schema,
        not_deleted(CdcDwdTable),
    )
    if enabled_only:
        q = q.where(CdcDwdTable.enabled == 1)
    if tables:
        q = q.where(CdcDwdTable.src_table.in_(tables))
    rows = db.scalars(
        q.order_by(CdcDwdTable.src_table, CdcDwdTable.table_mode)
    ).all()
    return [f"{r.src_table}.{r.table_mode}" for r in rows]


def audit(db: Session, action: str, target: str, detail: dict | None = None) -> None:
    db.add(
        CdcAuditLog(
            action=action,
            target=target,
            operator=current_operator(),
            detail_json=detail,
            created_at=utcnow(),
        )
    )


def get_instance(db: Session, name: str) -> CdcInstance:
    name = require_ident(name, "instance")
    return require_alive(get_by_business_key(db, CdcInstance, name), f"instance not found: {name}")


def _normalize_source_config(
    db: Session,
    *,
    name: str,
    role: str,
    instance_name: str,
    schema_name: str | None,
    config: dict[str, Any],
    enforce_canonical_name: bool,
) -> dict[str, Any]:
    """Make the allocation table authoritative for all MySQL source roles.

    Existing non-canonical connector names remain editable for backward compatibility,
    but newly created source connectors must use the managed canonical names so one
    business key cannot be created twice with the same ``database.server.id``.
    """
    cfg = dict(config)
    is_source = role in (ROLE_SOURCE_SCHEMA, ROLE_SOURCE_INIT, ROLE_SOURCE_INSTANCE)
    if is_source:
        cfg.setdefault("database.password", DB_PASSWORD_REF)
    validate_connector_fields(role, cfg)
    if not is_source:
        return cfg
    instance = get_instance(db, instance_name)
    if role == ROLE_SOURCE_INSTANCE:
        expected_name = instance_source_name(instance_name)
        if enforce_canonical_name and name != expected_name:
            raise ValueError(f"source_instance name must be {expected_name}")
        if schema_name:
            raise ValueError("source_instance must not set schema_name")
        schemas, tables = shared_members(db, instance_name)
        if not schemas or not tables:
            raise ValueError(
                f"source_instance has no enabled instance-mode tables: {instance_name}"
            )
        # The shared membership is catalog-managed. Generic Connector APIs may tune
        # other Debezium properties, but cannot bypass schema onboarding by supplying
        # arbitrary include lists or parallel tasks.
        cfg[DATABASE_INCLUDE_LIST_KEY] = ",".join(schemas)
        cfg[TABLE_INCLUDE_LIST_KEY] = ",".join(tables)
        cfg["database.server.id"] = str(ensure_instance_server_id(db, instance))
        cfg["tasks.max"] = "1"
        return instance_schema_history_config(cfg)

    if not schema_name:
        raise ValueError(f"schema_name required for {role}")
    schema = get_by_business_key(db, CdcSchema, (instance_name, schema_name))
    if not is_alive(schema):
        raise KeyError(f"schema not found: {instance_name}.{schema_name}")
    if (
        role == ROLE_SOURCE_SCHEMA
        and schema.source_connector_mode == SOURCE_MODE_INSTANCE
    ):
        raise ValueError(
            f"schema uses instance source; refuse standalone source: "
            f"{instance_name}.{schema_name}"
        )
    expected_name = (
        schema_source_name(instance_name, schema_name)
        if role == ROLE_SOURCE_SCHEMA
        else init_source_name(instance_name, schema_name)
    )
    if enforce_canonical_name and name != expected_name:
        raise ValueError(f"{role} name must be {expected_name}")
    source_id, init_id = ensure_schema_row_server_ids(db, schema)
    cfg["database.server.id"] = str(
        source_id if role == ROLE_SOURCE_SCHEMA else init_id
    )
    return cfg


def create_instance(db: Session, body) -> CdcInstance:
    now = utcnow()
    existing = get_by_business_key(db, CdcInstance, body.name)
    if is_alive(existing):
        raise ConflictError(f"instance already exists: {body.name}")
    if existing is not None:
        existing.db_host = body.db_host
        existing.db_port = body.db_port
        existing.db_user = body.db_user
        existing.db_password = body.db_password
        existing.extra_json = body.extra
        revive(existing, now)
        audit(db, "create_instance", body.name, {"restored": True})
        cache.invalidate_catalog()
        return existing
    row = CdcInstance(
        name=body.name,
        db_host=body.db_host,
        db_port=body.db_port,
        db_user=body.db_user,
        db_password=body.db_password,
        extra_json=body.extra,
        created_by=current_operator(),
        updated_by=current_operator(),
        created_at=now,
        updated_at=now,
    )
    db.add(row)
    audit(db, "create_instance", body.name, None)
    cache.invalidate_catalog()
    return row


def update_instance(db: Session, name: str, body) -> CdcInstance:
    row = get_instance(db, name)
    now = utcnow()
    previous_password = row.db_password
    creds_changed = False
    if body.db_host is not None:
        if not str(body.db_host).strip():
            raise ValueError("db_host is empty")
        creds_changed = creds_changed or body.db_host != row.db_host
        row.db_host = body.db_host
    if body.db_port is not None:
        creds_changed = creds_changed or body.db_port != row.db_port
        row.db_port = body.db_port
    if body.db_user is not None:
        if not str(body.db_user).strip():
            raise ValueError("db_user is empty")
        creds_changed = creds_changed or body.db_user != row.db_user
        row.db_user = body.db_user
    if body.db_password is not None:
        creds_changed = True
        row.db_password = body.db_password
    if body.extra is not None:
        row.extra_json = body.extra
    row.updated_at = now
    row.updated_by = current_operator()
    if creds_changed:
        sources = db.scalars(
            select(CdcConnector).where(
                CdcConnector.instance_name == name,
                CdcConnector.role.in_(("source", "source_init", ROLE_SOURCE_INSTANCE)),
                not_deleted(CdcConnector),
            )
        ).all()
        configs: list[tuple[CdcConnector, dict[str, Any]]] = []
        # 所有 Source 先完成预检查，后续 topic 失败不能留下前面 Source 的 PUT。
        for conn in sources:
            cfg = dict(conn.config_json or {})
            cfg["database.hostname"] = row.db_host
            cfg["database.port"] = str(row.db_port)
            cfg["database.user"] = row.db_user
            cfg.setdefault("database.password", DB_PASSWORD_REF)
            validate_connector_fields(conn.role, cfg)
            cfg["topic.prefix"] = topic_prefix(row.name)
            require_schema_topics(cfg)
            configs.append((conn, cfg))
        # 回滚时 Session 不能查询，提前保存旧配置。部分 PUT 失败时立即恢复，
        # 整批成功后再注册事务补偿，避免同一批次被重复恢复。
        restores = []
        try:
            for conn, cfg in configs:
                previous = source_payload(db, name, conn.config_json, password=previous_password)
                payload = source_payload(db, name, cfg, password=row.db_password)
                connect_client.put_config(conn.name, payload)
                restores.append((conn.name, previous))
        except Exception:
            for connector_name, previous in reversed(restores):
                try:
                    connect_client.put_config(connector_name, previous)
                except Exception:
                    LOG.exception("revert source config failed: %s", connector_name)
            raise
        for connector_name, previous in restores:
            register_external_rollback(db, partial(connect_client.put_config, connector_name, previous))
        for conn, cfg in configs:
            conn.config_json = cfg
            conn.updated_at = now
    audit(db, "update_instance", name, {"creds_changed": creds_changed})
    cache.invalidate_catalog()
    return row


def _delete_connect_connectors(names: list[str]) -> None:
    if not names:
        return
    errors: list[Exception] = []
    for name in names:
        try:
            connect_client.delete_connector(name)
        except Exception as exc:
            LOG.exception("delete connector failed: %s", name)
            errors.append(exc)
    if errors:
        raise errors[0]


def _create_or_replace_connector(name: str, config: dict[str, Any]) -> bool:
    """创建 Connector；若 Connect 已存在同名则 PUT 配置。返回是否为新建。"""
    try:
        connect_client.create_connector(name, config)
        return True
    except ConnectError as exc:
        if exc.status_code != 409:
            raise
        connect_client.put_config(name, config)
        return False


def _soft_delete_connector_rows(db: Session, names: list[str], now: datetime | None = None) -> None:
    if not names:
        return
    now = now or utcnow()
    db.execute(delete(CdcConnectorStatus).where(CdcConnectorStatus.connector_name.in_(names)))
    db.execute(
        update(CdcConnector)
        .where(CdcConnector.name.in_(names), not_deleted(CdcConnector))
        .values(**soft_delete_values(CdcConnector, now))
    )
    # connector 移除后不再参与位点采集与停滞判定，同步清掉最新位点行与停滞状态行：
    # 前者避免前端残留幽灵行，后者避免状态行无界增长且被同名重建的 connector 继承。
    from app.services.binlog_progress import purge_binlog_offsets
    from app.services.source_stall import purge_stall_guards

    purge_binlog_offsets(db, names)
    purge_stall_guards(db, names)


def delete_instance(db: Session, name: str) -> None:
    inst = get_instance(db, name)
    enabled_schemas = db.scalars(
        select(CdcSchema).where(
            CdcSchema.instance_name == name,
            CdcSchema.enabled == 1,
            not_deleted(CdcSchema),
        )
    ).all()
    raise_if_downstream(
        "删除实例",
        [("schema", "已启用接入库", [s.schema_name for s in enabled_schemas])],
    )
    now = utcnow()
    dwd_vals = soft_delete_values(CdcDwdTable, now)
    dwd_vals["enabled"] = 0
    db.execute(
        update(CdcDwdTable)
        .where(CdcDwdTable.src_instance == name, not_deleted(CdcDwdTable))
        .values(**dwd_vals)
    )
    table_vals = soft_delete_values(CdcTable, now)
    table_vals["enabled"] = 0
    db.execute(
        update(CdcTable)
        .where(CdcTable.instance_name == name, not_deleted(CdcTable))
        .values(**table_vals)
    )
    sch_vals = soft_delete_values(CdcSchema, now)
    sch_vals["enabled"] = 0
    db.execute(
        update(CdcSchema)
        .where(CdcSchema.instance_name == name, not_deleted(CdcSchema))
        .values(**sch_vals)
    )
    leftover = db.scalars(
        select(CdcConnector).where(
            CdcConnector.instance_name == name, not_deleted(CdcConnector)
        )
    ).all()
    leftover_names = [c.name for c in leftover]
    _delete_connect_connectors(leftover_names)
    _soft_delete_connector_rows(db, leftover_names, now)
    mark_deleted(inst, now)
    audit(db, "delete_instance", name, None)
    cache.invalidate_catalog()


def upsert_connector_row(
    db: Session,
    *,
    name: str,
    role: str,
    instance_name: str,
    schema_name: str | None,
    config: dict[str, Any],
    desired_state: str = "RUNNING",
) -> CdcConnector:
    row = get_by_business_key(db, CdcConnector, name)
    now = utcnow()
    if row is None:
        row = CdcConnector(
            name=name,
            role=role,
            instance_name=instance_name,
            schema_name=schema_name,
            desired_state=desired_state,
            config_json=config,
            created_at=now,
            updated_at=now,
        )
        db.add(row)
    else:
        row.role = role
        row.instance_name = instance_name
        row.schema_name = schema_name
        row.config_json = config
        row.desired_state = desired_state
        revive(row, now)
    return row


def _sink_mapping(instance: CdcInstance, schema: str, body, s3_row=None) -> dict[str, str]:
    s = get_settings()
    workspace = body.workspace_name or s.workspace_name or "starhub"
    bucket = getattr(s3_row, "bucket", None) or ""
    region = getattr(s3_row, "region", None) or s.aws_region
    return {
        "instance_name": instance.name,
        "schema": schema,
        "workspace_name": workspace,
        "s3_bucket_name": bucket,
        "s3_region": region,
        "timezone": partition_tz_name(),
    }


def get_schema_row(db: Session, instance: str, schema: str) -> CdcSchema:
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    row = get_by_business_key(db, CdcSchema, (instance, schema))
    if not is_alive(row):
        raise KeyError(f"schema not found: {instance}.{schema}")
    return row


def _enabled_table_names(db: Session, instance: str, schema: str) -> set[str]:
    return {
        t.table_name
        for t in db.scalars(
            select(CdcTable).where(
                CdcTable.instance_name == instance,
                CdcTable.schema_name == schema,
                CdcTable.enabled == 1,
                not_deleted(CdcTable),
            )
        ).all()
    }


def create_schema(db: Session, instance_name: str, body) -> dict[str, Any]:
    """新建接入：创建 Source / Sink、预建业务 Topic，按表选择是否初始化。"""
    return _upsert_schema(db, instance_name, body, reenable=False)


def _upsert_schema(
    db: Session,
    instance_name: str,
    body,
    *,
    schema_name: str | None = None,
    reenable: bool = False,
    invalidate: bool = True,
) -> dict[str, Any]:
    """接入/启用共用实现：库目录 enabled=1，重建 Connector 并按需入队全量初始化。

    `reenable=True` 供「启用」复用新建接入流程：仅允许命中「存在且已停用
    （enabled=0）」的库目录行，不存在 404、已启用 409；Connector 已在停用时删除，
    故此处一律按模板重建，位点从零开始。
    """
    instance_name = require_ident(instance_name, "instance")
    target = require_ident(schema_name or body.schema_name, "schema")
    source_mode = getattr(body, "source_connector_mode", "schema")
    inst = get_instance(db, instance_name)
    existing_sch_row = get_by_business_key(db, CdcSchema, (instance_name, target))
    if reenable:
        # 启用只对既有已停用库生效，避免库名拼错时被静默当成新建接入拉起。
        if not is_alive(existing_sch_row):
            raise KeyError(f"schema not found: {instance_name}.{target}")
        if existing_sch_row.enabled:
            raise ConflictError(f"schema already enabled: {instance_name}.{target}")
    elif is_alive(existing_sch_row):
        raise ConflictError(f"schema already exists: {instance_name}.{target}")
    tables = unique_idents(list(body.tables), "table")
    skip_init = set(getattr(body, "skip_init_tables", []))
    init_tables = [name for name in tables if name not in skip_init]
    kafka_hosts = body.kafka_hosts or get_settings().kafka_bootstrap
    if not kafka_hosts:
        raise ValueError("kafka_hosts / KAFKA_BOOTSTRAP required")
    topic_replication = (
        body.topic_replication
        if body.topic_replication is not None
        else get_settings().topic_replication_factor
    )
    from app.services.s3_sources import resolve_unique_source

    s3_row = resolve_unique_source(db)
    now = utcnow()
    server_id, init_server_id = ensure_schema_server_ids(
        db,
        instance_name=instance_name,
        schema_name=target,
        schema_server_id=(existing_sch_row.server_id if existing_sch_row is not None else None),
        init_server_id=(existing_sch_row.init_server_id if existing_sch_row is not None else None),
    )
    if existing_sch_row is not None:
        sch_row = existing_sch_row
        sch_row.server_id = server_id
        sch_row.init_server_id = init_server_id
        sch_row.enabled = 1
        sch_row.source_connector_mode = source_mode
        revive(sch_row, now)
    else:
        sch_row = CdcSchema(
            instance_name=instance_name,
            schema_name=target,
            server_id=server_id,
            init_server_id=init_server_id,
            enabled=1,
            source_connector_mode=source_mode,
            created_by=current_operator(),
            updated_by=current_operator(),
            created_at=now,
            updated_at=now,
        )
        db.add(sch_row)
    restarted_tables: list[str] = []
    for t in tables:
        tbl = get_by_business_key(db, CdcTable, (instance_name, target, t))
        if tbl is None:
            restarted_tables.append(t)
            db.add(
                CdcTable(
                    instance_name=instance_name,
                    schema_name=target,
                    table_name=t,
                    enabled=1,
                    first_hour_key=partition_hour_key(now),
                    created_at=now,
                    updated_at=now,
                )
            )
        else:
            was_enabled = bool(tbl.enabled) and is_alive(tbl)
            tbl.enabled = 1
            revive(tbl, now)
            if not was_enabled:
                tbl.first_hour_key = partition_hour_key(now)
                restarted_tables.append(t)
    advance_dwd_first_hour_keys(
        db, instance_name, target, restarted_tables, partition_hour_key(now), now
    )
    db.flush()
    prefix = topic_prefix(instance_name)
    src_name = effective_source_name(instance_name, target, source_mode)
    src_cfg: dict[str, Any] | None = None
    if source_mode != SOURCE_MODE_INSTANCE:
        src_map = {
            "instance_name": instance_name,
            "schema": target,
            "db_host": inst.db_host,
            "db_port": str(inst.db_port),
            "db_user": inst.db_user,
            "db_password": DB_PASSWORD_REF,
            "db_server_id": str(server_id),
            "table_include_list": table_include_list(target, tables),
            "kafka_hosts": kafka_hosts,
            "topic_partitions_num": str(body.topic_partitions),
            "topic_replication_factor": str(topic_replication),
        }
        src_cfg = dict(render_role(db, "source", src_map))
        src_cfg[TABLE_INCLUDE_LIST_KEY] = table_include_list(target, tables)
        src_cfg["topic.prefix"] = prefix
        apply_topic_replication(src_cfg, topic_replication)

    snk_cfg = dict(render_role(db, "sink", _sink_mapping(inst, target, body, s3_row)))
    snk_cfg["timezone"] = partition_tz_name()
    snk_cfg["topics.regex"] = re.escape(f"{prefix}.{target}.") + ".*"
    snk_name = sink_name(instance_name, target)

    sch_map = {
        "workspace_name": body.workspace_name or get_settings().workspace_name or "starhub",
        "s3_bucket_name": s3_row.bucket,
        "s3_region": s3_row.region,
        "timezone": partition_tz_name(),
    }
    sch_cfg = dict(render_role(db, "schema_sink", sch_map))
    sch_cfg["timezone"] = partition_tz_name()
    sch_cfg.pop("topics", None)
    sch_cfg["topics.regex"] = SCHEMA_SINK_TOPICS_REGEX
    sch_name = schema_sink_name()
    schema_sink_reused = False

    # 业务与 schema Topics 由本服务预建，且必须先于 Source 创建；
    # 实例级 Source 的 schema Topics 在 sync_instance_source 渲染实际配置后预建。
    # 失败即阻断接入——此时未动 Connect，DB 事务回滚后无任何残留副作用。
    topic_cfg = src_cfg
    if topic_cfg is None:
        shared_row = get_by_business_key(db, CdcConnector, instance_source_name(instance_name))
        topic_cfg = (
            dict(shared_row.config_json or {})
            if is_alive(shared_row)
            else {
                "topic.creation.default.partitions": str(body.topic_partitions),
                "topic.creation.default.replication.factor": str(topic_replication),
            }
        )
    # schema 模式：src_cfg 已 apply 请求/环境副本数；instance 已有共享 Source 时沿用其配置。
    parts, rf = topic_settings_from_config(topic_cfg)
    topics_result = ensure_business_topics(
        instance_name, target, tables,
        partitions=parts, replication_factor=rf,
        source_config=src_cfg,
    )
    if topics_result["errors"]:
        raise KafkaTopicError(
            f"pre-create topics failed: {topics_result['errors']}"
        )

    created: list[str] = []
    source_created = False
    shared_source_synced = False
    shared_previous_config: dict[str, Any] | None = None
    if source_mode == SOURCE_MODE_INSTANCE:
        shared_before = get_by_business_key(db, CdcConnector, src_name)
        if is_alive(shared_before):
            shared_previous_config = dict(shared_before.config_json or {})
    try:
        if source_mode == SOURCE_MODE_INSTANCE:
            src_name, source_created = sync_instance_source(
                db,
                inst,
                kafka_hosts=kafka_hosts,
                topic_partitions=body.topic_partitions,
                topic_replication=topic_replication,
                topics_result=topics_result,
            )
            shared_source_synced = True
            if source_created:
                created.append(src_name)
        else:
            assert src_cfg is not None
            _create_or_replace_connector(src_name, source_payload(db, instance_name, src_cfg, password=inst.db_password))
            created.append(src_name)
            upsert_connector_row(
                db, name=src_name, role="source", instance_name=instance_name,
                schema_name=target, config=src_cfg,
            )
        _create_or_replace_connector(snk_name, snk_cfg)
        created.append(snk_name)
        upsert_connector_row(
            db, name=snk_name, role="sink", instance_name=instance_name,
            schema_name=target, config=snk_cfg,
        )
        existing_sch = get_by_business_key(db, CdcConnector, sch_name)
        if not is_alive(existing_sch):
            try:
                connect_client.create_connector(sch_name, sch_cfg)
                created.append(sch_name)
            except ConnectError as exc:
                if exc.status_code != 409:
                    raise
                schema_sink_reused = True
                sch_cfg = connect_client.get_config(sch_name)
            upsert_connector_row(
                db, name=sch_name, role="schema_sink",
                instance_name=SCHEMA_SINK_CATALOG_INSTANCE,
                schema_name=None, config=sch_cfg,
            )
        else:
            schema_sink_reused = True
        # 增量 Source 已包含全部接入表；只为需要历史数据的表创建快照任务。
        onboard_task = (
            enqueue_create_schema_task(db, instance_name, target, init_tables)
            if init_tables else None
        )
    except Exception:
        for cname in reversed(created):
            try:
                connect_client.delete_connector(cname)
            except Exception:
                LOG.exception("rollback delete connector failed: %s", cname)
        if (
            source_mode == SOURCE_MODE_INSTANCE
            and not source_created
            and shared_previous_config is not None
            and shared_source_synced
        ):
            try:
                connect_client.put_config(src_name, source_payload(db, instance_name, shared_previous_config))
            except Exception:
                LOG.exception("rollback shared source config failed: %s", src_name)
        raise
    from app.services.dag_registry import replace_job_dags
    from app.services.ods_names import cdc_dags

    dwd_modes = []
    for item in list(getattr(body, "ods_tables", None) or []):
        mode = getattr(item, "table_mode", None) or (item.get("table_mode") if isinstance(item, dict) else None)
        src = getattr(item, "src_table", None) or (item.get("src_table") if isinstance(item, dict) else None)
        if src and mode:
            dwd_modes.append((src, mode))
    specs = cdc_dags(
        instance_name,
        target,
        tables,
        dwd_modes,
    )
    replace_job_dags(db, f"{instance_name}.{target}", specs, {"frequency": "hourly"})
    audit(
        db,
        "enable_schema" if reenable else "create_schema",
        f"{instance_name}.{target}",
        {
            "tables": tables,
            "server_id": server_id,
            "init_server_id": init_server_id,
            "source_connector_mode": source_mode,
            "source_connector_name": src_name,
            "topics": topics_result,
            "init_tables": init_tables,
            "onboard_task_id": onboard_task.id if onboard_task else None,
            "reenable": reenable,
        },
    )
    if invalidate:
        cache.invalidate_catalog()
    return {
        "instance": instance_name,
        "schema": target,
        "server_id": server_id,
        "init_server_id": init_server_id,
        "source_connector_mode": source_mode,
        "source_connector_name": src_name,
        "tables": tables,
        "connectors": [src_name, snk_name, sch_name],
        "init_connector": init_source_name(instance_name, target) if onboard_task else None,
        "schema_sink_reused": schema_sink_reused,
        "topics": topics_result,
        "onboard_task": task_out(onboard_task) if onboard_task else None,
        "dags": specs,
    }


def _enable_tables(
    db: Session,
    instance: str,
    schema: str,
    names: list[str],
    now,
    *,
    started_at: datetime | None = None,
) -> None:
    # Queue responsibility starts at running; audit timestamps remain actual enable time.
    first_hour_key = partition_hour_key(started_at if started_at is not None else now)
    current = {
        t.table_name: t
        for t in db.scalars(
            select(CdcTable).where(
                CdcTable.instance_name == instance,
                CdcTable.schema_name == schema,
            )
        ).all()
    }
    new_rows: list[CdcTable] = []
    restarted_tables: list[str] = []
    for t in names:
        existing = current.get(t)
        if existing is None:
            restarted_tables.append(t)
            new_rows.append(
                CdcTable(
                    instance_name=instance,
                    schema_name=schema,
                    table_name=t,
                    enabled=1,
                    first_hour_key=first_hour_key,
                    created_at=now,
                    updated_at=now,
                )
            )
            continue
        was_enabled = bool(existing.enabled) and is_alive(existing)
        existing.enabled = 1
        revive(existing, now)
        if not was_enabled:
            existing.first_hour_key = first_hour_key
            restarted_tables.append(t)
    if new_rows:
        db.add_all(new_rows)
    advance_dwd_first_hour_keys(
        db, instance, schema, restarted_tables, first_hour_key, now
    )


def apply_queued_add_tables(
    db: Session,
    instance: str,
    schema: str,
    add_names: list[str],
    *,
    started_at: datetime | None = None,
) -> dict[str, Any]:
    """队列执行加表：预建 Topic → PUT 增量 connector include.list；全量由 init 轮次负责。"""
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    names = unique_idents(add_names, "table")
    from app.services.cdc_job_config import lock_cdc_job_for_edit
    lock_cdc_job_for_edit(db, instance, schema)
    row = get_schema_row(db, instance, schema)
    if not row.enabled:
        raise KeyError(f"schema not found: {instance}.{schema}")
    now = utcnow()
    old_enabled = _enabled_table_names(db, instance, schema)
    newly = [t for t in names if t not in old_enabled]
    src_name = effective_source_name(instance, schema, row.source_connector_mode)
    if not newly:
        return {"tables": sorted(old_enabled), "source": src_name, "unchanged": True}
    _enable_tables(db, instance, schema, newly, now, started_at=started_at)
    tables = sorted(old_enabled | set(newly))
    conn = require_alive(get_by_business_key(db, CdcConnector, src_name), f"source connector missing: {src_name}")
    cfg = dict(conn.config_json or {})
    if row.source_connector_mode != SOURCE_MODE_INSTANCE:
        cfg[TABLE_INCLUDE_LIST_KEY] = table_include_list(schema, tables)
    parts, rf = topic_settings_from_config(cfg)
    topics_result = ensure_business_topics(
        instance, schema, newly, partitions=parts, replication_factor=rf,
        source_config=cfg if row.source_connector_mode != SOURCE_MODE_INSTANCE else None,
    )
    if topics_result["errors"]:
        raise KafkaTopicError(
            f"pre-create topics failed: {topics_result['errors']}"
        )
    lock_schema_row(db, instance, schema)
    db.refresh(row)
    if not is_alive(row) or not row.enabled:
        raise KeyError(f"schema not found: {instance}.{schema}")
    if row.source_connector_mode == SOURCE_MODE_INSTANCE:
        src_name, _ = sync_instance_source(
            db, get_instance(db, instance), topics_result=topics_result
        )
    else:
        _put_with_rollback(db, conn, cfg)
        conn.config_json = cfg
        conn.updated_at = now
    row.updated_at = now
    row.updated_by = current_operator()
    audit(
        db,
        "patch_tables",
        f"{instance}.{schema}",
        {
            "add": newly,
            "remove": [],
            "tables": tables,
            "topics": topics_result,
            "queued": False,
        },
    )
    from app.services.cdc_job_config import refresh_cdc_job
    refresh_cdc_job(db, instance, schema)
    cache.invalidate_catalog()
    return {
        "tables": tables,
        "source": src_name,
        "topics": topics_result,
        "added": newly,
    }


def patch_tables(
    db: Session, instance: str, schema: str, add: list[str], remove: list[str],
    *, skip_init_tables: list[str] | None = None,
) -> dict:
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    row = get_schema_row(db, instance, schema)
    if not row.enabled:
        raise KeyError(f"schema not found: {instance}.{schema}")
    add_names = unique_idents(add, "table") if add else []
    remove_names = unique_idents(remove, "table") if remove else []
    if not add_names and not remove_names:
        raise ValueError("add and remove are both empty")
    overlap = set(add_names) & set(remove_names)
    if overlap:
        raise ValueError(f"table in both add and remove: {sorted(overlap)}")
    lock_schema_row(db, instance, schema)
    if remove_names:
        raise_if_downstream(
            "移出表",
            [
                (
                    "dwd",
                    "DWD 配置",
                    list_alive_dwd_keys(db, instance, schema, tables=remove_names),
                )
            ],
        )
        raise_if_running_add(db, instance, schema, "移出表")
        running_tables = {
            name
            for r in db.scalars(
                select(CdcSchemaOnboardTask).where(
                    CdcSchemaOnboardTask.instance_name == instance,
                    CdcSchemaOnboardTask.schema_name == schema,
                    CdcSchemaOnboardTask.status == "running",
                )
            ).all()
            for name in task_tables(r)
        }
        busy = [n for n in remove_names if n in running_tables]
        if busy:
            raise ConflictError(f"无法移出表：正在全量初始化 {', '.join(busy)}")
        drop_tables_from_pending(db, instance, schema, remove_names)
        raise_if_running_add(db, instance, schema, "移出表")
    now = utcnow()
    old_enabled = _enabled_table_names(db, instance, schema)
    queued_add = (
        enqueue_add_tables(db, instance, schema, add_names, skip_init_tables=skip_init_tables)
        if add_names else None
    )
    src_name = effective_source_name(instance, schema, row.source_connector_mode)
    if remove_names:
        remain = old_enabled - set(remove_names)
        if not remain:
            raise ValueError("table.include.list would be empty after patch")
        db.execute(
            update(CdcTable)
            .where(
                CdcTable.instance_name == instance,
                CdcTable.schema_name == schema,
                CdcTable.table_name.in_(remove_names),
                not_deleted(CdcTable),
            )
            .values(enabled=0, updated_at=now)
        )
        tables = sorted(remain)
        conn = require_alive(
            get_by_business_key(db, CdcConnector, src_name), f"source connector missing: {src_name}"
        )
        row.updated_at = now
        row.updated_by = current_operator()
        if row.source_connector_mode == SOURCE_MODE_INSTANCE:
            db.flush()
            src_name, _ = sync_instance_source(db, get_instance(db, instance))
        else:
            new_list = table_include_list(schema, tables)
            old_list = (conn.config_json or {}).get(TABLE_INCLUDE_LIST_KEY)
            if old_list != new_list:
                cfg = dict(conn.config_json or {})
                cfg[TABLE_INCLUDE_LIST_KEY] = new_list
                require_schema_topics(cfg)
                _put_with_rollback(db, conn, cfg)
                conn.config_json = cfg
                conn.updated_at = now
        audit(
            db,
            "patch_tables",
            f"{instance}.{schema}",
            {
                "add": add_names,
                "skip_init_tables": skip_init_tables or [],
                "remove": remove_names,
                "tables": tables,
                "queued": queued_add.id if queued_add is not None else None,
            },
        )
        cache.invalidate_catalog()
        out: dict[str, Any] = {"tables": tables, "source": src_name}
        if queued_add is not None:
            out["queued"] = True
            out["onboard_task"] = task_out(queued_add)
            out["queued_tables"] = list_queued_tables(db, instance, schema)
        return out
    if queued_add is None:
        raise ValueError("add and remove are both empty")
    tables = sorted(old_enabled)
    audit(
        db,
        "patch_tables",
        f"{instance}.{schema}",
        {
            "add": add_names,
            "skip_init_tables": skip_init_tables or [],
            "remove": [],
            "tables": tables,
            "queued": queued_add.id,
        },
    )
    return {
        "tables": tables,
        "source": src_name,
        "queued": True,
        "onboard_task": task_out(queued_add),
        "queued_tables": list_queued_tables(db, instance, schema),
    }


def trigger_snapshot(
    db: Session,
    instance: str,
    schema: str,
    tables: list[str],
) -> dict[str, Any]:
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    row = get_by_business_key(db, CdcSchema, (instance, schema))
    if not is_alive(row) or not row.enabled:
        raise KeyError(f"schema not found: {instance}.{schema}")
    names = unique_idents(tables, "table")
    enabled = {
        t.table_name
        for t in db.scalars(
            select(CdcTable).where(
                CdcTable.instance_name == instance,
                CdcTable.schema_name == schema,
                CdcTable.enabled == 1,
                not_deleted(CdcTable),
            )
        ).all()
    }
    missing = [n for n in names if n not in enabled]
    if missing:
        raise ValueError(f"table not onboarded: {missing}")
    task = enqueue_snapshot(db, instance, schema, names)
    audit(
        db,
        "trigger_snapshot",
        f"{instance}.{schema}",
        {"tables": names, "type": "initial_only", "queued": task.id},
    )
    return {
        "queued": True,
        "onboard_task": task_out(task),
        "queued_tables": list_queued_tables(db, instance, schema),
        "tables": names,
    }


def _purge_connector_on_disable(name: str, *, drop_offsets: bool) -> None:
    """停用库：删除一个库级 Connect Connector；Connect 侧失败向上抛出以整单回滚。

    先 `GET /status` 判定存在性（404 = 已不存在，幂等返回）；其余错误不再吞掉——
    否则控制面已置「已停用」而 Source 仍在投递、binlog 位点未清理，启用时会复用
    过期位点，与「启用位点重新开始」的语义相悖。

    - `drop_offsets=True`（MySQL Source / Source Init）：Connect 不允许对 RUNNING
      connector 删位点，须 `stop → DELETE offsets → DELETE connector`。
    - `drop_offsets=False`（Sink）：直接 `DELETE connector`；**绝不删位点**，否则启用
      重建 Sink 后会从 Kafka 最早位点重新消费。
    """
    try:
        connect_client.get_status(name)
    except ConnectError as exc:
        if exc.status_code == 404:
            LOG.info("purge skipped, connector absent in Connect: %s", name)
            return
        raise
    if drop_offsets:
        connect_client.stop(name)
        connect_client.delete_offsets(name)
    connect_client.delete_connector(name)


def _purge_schema_connectors(names: list[tuple[str, bool]]) -> None:
    """逐个清理库级 Connector：全部尝试后抛首个失败，保证已删部分可 404 幂等跳过。

    names 为 (connector_name, drop_offsets)。任一失败即抛出，由外层事务整体回滚，
    避免出现「目录已停用 / Connect 仍在运行」的不一致。
    """
    errors: list[Exception] = []
    for name, drop_offsets in names:
        try:
            _purge_connector_on_disable(name, drop_offsets=drop_offsets)
        except Exception as exc:  # noqa: BLE001 - 收集后统一抛出，确保三个都被尝试
            LOG.error("purge connector on disable failed: %s", name, exc_info=True)
            errors.append(exc)
    if errors:
        raise errors[0]


def disable_schema(
    db: Session, instance: str, schema: str, *, invalidate: bool = True
) -> None:
    """停用库：清空接入表、删除库级 Connector。

    目录行保留（enabled=0）供列表展示与「启用」；接入表软删、Connector 软删并
    删除 Connect 侧实体，故「启用」必须重新走新建接入流程主动选表。
    Connect 侧清理失败会抛出（本服务统一事务回滚），仅 404 按幂等跳过。
    """
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    row = lock_schema_row(db, instance, schema)
    raise_if_downstream(
        "停用库",
        [
            (
                "dwd",
                "DWD 配置",
                list_alive_dwd_keys(db, instance, schema, enabled_only=True),
            )
        ],
    )
    src_name = effective_source_name(instance, schema, row.source_connector_mode)
    init_name = init_source_name(instance, schema)
    snk_name = sink_name(instance, schema)
    names = [src_name, init_name, snk_name]
    # 库级 Source 沿用既有清理语义。共享 Source 必须先完成可补偿的成员清单
    # 更新/删除，再清理该库 init/sink；否则共享 Source 更新失败时会先丢失库级 Connector。
    if row.source_connector_mode != SOURCE_MODE_INSTANCE:
        _purge_schema_connectors([(src_name, True), (init_name, True), (snk_name, False)])
    now = utcnow()
    row.enabled = 0
    row.updated_at = now
    row.updated_by = current_operator()
    # 接入表全部清除（软删）：启用须重新走新建接入流程选表。
    table_vals = soft_delete_values(CdcTable, now)
    table_vals["enabled"] = 0
    db.execute(
        update(CdcTable)
        .where(
            CdcTable.instance_name == instance,
            CdcTable.schema_name == schema,
            not_deleted(CdcTable),
        )
        .values(**table_vals)
    )
    db.flush()
    deleted_names = [init_name, snk_name]
    if row.source_connector_mode == SOURCE_MODE_INSTANCE:
        remaining_schemas, _ = shared_members(db, instance)
        if remaining_schemas:
            sync_instance_source(db, get_instance(db, instance))
        else:
            delete_instance_source_preserving_offsets(db, src_name)
            deleted_names.append(src_name)
        _purge_schema_connectors([(init_name, True), (snk_name, False)])
    else:
        deleted_names.append(src_name)
    db.execute(
        update(CdcConnector)
        .where(CdcConnector.name.in_(deleted_names))
        .values(desired_state=STATE_STOPPED)
    )
    _soft_delete_connector_rows(db, deleted_names, now)
    cancel_schema_tasks(db, instance, schema)
    from app.services.dag_registry import pause_job_dags

    pause_job_dags(db, f"{instance}.{schema}", True)
    audit(
        db,
        "disable_schema",
        f"{instance}.{schema}",
        {"connectors": deleted_names, "tables_cleared": True},
    )
    if invalidate:
        cache.invalidate_catalog()


def enable_schema(
    db: Session,
    instance: str,
    schema: str,
    body,
    *,
    invalidate: bool = True,
) -> dict[str, Any]:
    """启用已停用库：直接复用新建接入流程，按模板重建库级 Connector。

    停用已删除接入表与 Source / Sink，故启用等价于重新接入：重新选表 → 预建业务
    Topic → 重建 Connector → 按表选择是否全量初始化（位点重新开始）。
    仅对「目录行存在且 enabled=0」的库生效（不存在 404、已启用 409），不会把
    未知库当作新库拉起。
    """
    return _upsert_schema(
        db,
        instance,
        body,
        schema_name=schema,
        reenable=True,
        invalidate=invalidate,
    )


def create_connector(db: Session, body) -> CdcConnector:
    require_ident(body.instance_name, "instance_name")
    if body.schema_name:
        require_ident(body.schema_name, "schema_name")
    if body.role == ROLE_SOURCE_INSTANCE:
        get_instance(db, body.instance_name)
        if body.schema_name:
            raise ValueError("source_instance must not set schema_name")
    elif body.role == "schema_sink":
        if body.name != SCHEMA_SINK_NAME:
            raise ValueError(f"schema_sink name must be {SCHEMA_SINK_NAME}")
        if body.instance_name != SCHEMA_SINK_CATALOG_INSTANCE:
            raise ValueError(
                f"schema_sink instance_name must be {SCHEMA_SINK_CATALOG_INSTANCE}"
            )
        if body.schema_name:
            raise ValueError("schema_sink must not set schema_name")
    else:
        get_instance(db, body.instance_name)
        if not body.schema_name:
            raise ValueError("schema_name required for source/sink")
        sch = get_by_business_key(db, CdcSchema, (body.instance_name, body.schema_name))
        if not is_alive(sch):
            raise KeyError(f"schema not found: {body.instance_name}.{body.schema_name}")
    existing_conn = get_by_business_key(db, CdcConnector, body.name)
    if is_alive(existing_conn):
        raise ConflictError(f"connector already exists: {body.name}")
    cfg = dict(body.config)
    if not cfg:
        raise ValueError("config is empty")
    cfg = _normalize_source_config(
        db,
        name=body.name,
        role=body.role,
        instance_name=body.instance_name,
        schema_name=body.schema_name,
        config=cfg,
        enforce_canonical_name=True,
    )
    if body.role in ("sink", "schema_sink"):
        cfg["timezone"] = partition_tz_name()
    if body.role in ("source", "source_init", ROLE_SOURCE_INSTANCE):
        require_schema_topics(cfg)
        payload = source_payload(db, body.instance_name, cfg)
    else:
        payload = cfg
    created_new = _create_or_replace_connector(body.name, payload)
    try:
        row = upsert_connector_row(
            db,
            name=body.name,
            role=body.role,
            instance_name=body.instance_name,
            schema_name=body.schema_name,
            config=cfg,
        )
    except Exception:
        if created_new:
            connect_client.delete_connector(body.name)
        raise
    audit(db, "create_connector", body.name, {"role": body.role})
    cache.invalidate_catalog()
    return row


def _put_with_rollback(db: Session, row: CdcConnector, cfg: dict[str, Any]) -> None:
    """普通配置更新和表清单更新共用，回滚时只使用 PUT 前的快照。"""
    previous = dict(row.config_json or {})
    payload = cfg
    if row.role in (ROLE_SOURCE_SCHEMA, ROLE_SOURCE_INIT, ROLE_SOURCE_INSTANCE):
        payload = source_payload(db, row.instance_name, cfg)
        previous = source_payload(db, row.instance_name, previous)
    connect_client.put_config(row.name, payload)
    register_external_rollback(db, partial(connect_client.put_config, row.name, previous))


def put_connector_config(db: Session, name: str, config: dict[str, Any]) -> CdcConnector:
    row = require_alive(get_by_business_key(db, CdcConnector, name), f"connector not found: {name}")
    cfg = merge_connector_config(dict(row.config_json or {}), dict(config))
    if not cfg:
        raise ValueError("config is empty")
    cfg = _normalize_source_config(
        db,
        name=row.name,
        role=row.role,
        instance_name=row.instance_name,
        schema_name=row.schema_name,
        config=cfg,
        enforce_canonical_name=False,
    )
    if row.role in ("sink", "schema_sink"):
        cfg["timezone"] = partition_tz_name()
    if row.role in ("source", "source_init", ROLE_SOURCE_INSTANCE):
        require_schema_topics(cfg)
    _put_with_rollback(db, row, cfg)
    row.config_json = cfg
    row.updated_at = utcnow()
    audit(db, "put_connector_config", name, None)
    cache.invalidate_catalog()
    return row


def delete_connector(db: Session, name: str) -> None:
    row = require_alive(get_by_business_key(db, CdcConnector, name), f"connector not found: {name}")
    if row.role == "schema_sink" or row.name == SCHEMA_SINK_NAME:
        raise ValueError("refuse to delete global schema_sink; it is shared by all instances")
    if row.role == ROLE_SOURCE_INSTANCE:
        members = sorted(
            s.schema_name
            for s in db.scalars(
                select(CdcSchema).where(
                    CdcSchema.instance_name == row.instance_name,
                    CdcSchema.enabled == 1,
                    CdcSchema.source_connector_mode == SOURCE_MODE_INSTANCE,
                    not_deleted(CdcSchema),
                )
            ).all()
        )
        if members:
            raise_if_downstream(
                "删除实例级 Source Connector",
                [("schema", "正在引用的库", [f"{row.instance_name}.{s}" for s in members])],
            )
    if row.schema_name:
        sch = get_by_business_key(db, CdcSchema, (row.instance_name, row.schema_name))
        if is_alive(sch) and sch.enabled:
            raise_if_downstream(
                "删除 Connector",
                [
                    (
                        "schema",
                        "已启用接入库",
                        [f"{row.instance_name}.{row.schema_name}"],
                    )
                ],
            )
    connect_client.delete_connector(name)
    _soft_delete_connector_rows(db, [name])
    audit(db, "delete_connector", name, None)
    cache.invalidate_catalog()


def _require_action(db: Session, name: str, action: str) -> None:
    from app.services.monitor import refresh_one

    row = get_by_business_key(db, CdcConnector, name)
    st = refresh_one(db, name)
    state = operational_state(st.connector_state, st.healthy, st.tasks_json)
    if not state:
        return
    ensure_action_allowed(state, action, row.role if row is not None else None)


def set_desired_state(db: Session, name: str, desired: str) -> CdcConnector:
    row = require_alive(get_by_business_key(db, CdcConnector, name), f"connector not found: {name}")
    action = DESIRED_TO_ACTION.get(desired)
    if action is None:
        raise ValueError(f"unsupported desired_state: {desired}")
    _require_action(db, name, action)
    if desired == STATE_PAUSED:
        connect_client.pause(name)
    elif desired == STATE_RUNNING:
        connect_client.resume(name)
    elif desired == STATE_STOPPED:
        try:
            connect_client.stop(name)
        except ConnectError as exc:
            if exc.status_code != 504:
                raise
            from app.services.monitor import refresh_one

            st = refresh_one(db, name)
            if operational_state(st.connector_state, st.healthy, st.tasks_json) != STATE_STOPPED:
                raise
    row.desired_state = desired
    row.updated_at = utcnow()
    audit(db, "set_desired_state", name, {"desired": desired})
    cache.invalidate_catalog()
    return row


def restart_connector(db: Session, name: str) -> None:
    require_alive(get_by_business_key(db, CdcConnector, name), f"connector not found: {name}")
    _require_action(db, name, "restart")
    connect_client.restart(name, include_tasks=True)
    audit(db, "restart_connector", name, None)
