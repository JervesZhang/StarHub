from __future__ import annotations

from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.redact import DB_PASSWORD_REF
from app.queries import get_by_business_key
from app import connect_client
from app.connect_client import ConnectError
from app.config import get_settings
from app.db import register_external_rollback
from app.models import CdcConnector, CdcInstance, CdcSchema, CdcTable
from app.services.kafka_topics import apply_topic_replication, require_schema_topics
from app.services.server_ids import ROLE_SOURCE_INSTANCE, ensure_instance_server_id
from app.soft_delete import is_alive, not_deleted, revive
from app.templating import (
    SOURCE_MODE_INSTANCE,
    SOURCE_MODE_SCHEMA,
    effective_source_name,
    instance_source_name,
    render_role,
)
from app.tz import now_utc_naive

DATABASE_INCLUDE_LIST_KEY = "database.include.list"
TABLE_INCLUDE_LIST_KEY = "table.include.list"
STORE_CAPTURED_DATABASES_DDL_KEY = "schema.history.internal.store.only.captured.databases.ddl"
STORE_CAPTURED_TABLES_DDL_KEY = "schema.history.internal.store.only.captured.tables.ddl"


def source_payload(
    db: Session, instance_name: str, config: dict[str, Any], *, password: str | None = None
) -> dict[str, Any]:
    """仅在下发 Connect 时解析实例密码，避免修改持久化配置。"""
    payload = dict(config)
    if payload.get("database.password") == DB_PASSWORD_REF:
        if password is None:
            instance = get_by_business_key(db, CdcInstance, instance_name)
            if not is_alive(instance):
                raise KeyError(f"instance not found: {instance_name}")
            password = instance.db_password
        payload["database.password"] = password
    return payload


def instance_schema_history_config(config: dict[str, Any]) -> dict[str, Any]:
    """Keep schema history instance-wide while row capture stays catalog-scoped.

    MySQL's default database-scoped history cannot decode an existing database
    added after the first snapshot. Both filters must be false from the initial
    snapshot onwards. Changing them later does NOT backfill missing history;
    never reset shared offsets or force recovery here to compensate for that.
    Runtime normalization also covers templates already stored in the metadata DB.
    """
    cfg = dict(config)
    cfg[STORE_CAPTURED_DATABASES_DDL_KEY] = "false"
    cfg[STORE_CAPTURED_TABLES_DDL_KEY] = "false"
    cfg["include.schema.changes"] = "true"
    return cfg


def source_mode(row: CdcSchema | Any) -> str:
    return (
        SOURCE_MODE_INSTANCE
        if getattr(row, "source_connector_mode", None) == SOURCE_MODE_INSTANCE
        else SOURCE_MODE_SCHEMA
    )


def source_name_for_schema(row: CdcSchema | Any) -> str:
    return effective_source_name(row.instance_name, row.schema_name, source_mode(row))


def get_effective_source_scope(
    db: Session, instance: str, schema: str
) -> tuple[str, str | None]:
    """Return the effective Connector name and binlog metadata schema scope."""
    row = get_by_business_key(db, CdcSchema, (instance, schema))
    mode = source_mode(row) if is_alive(row) else SOURCE_MODE_SCHEMA
    return (
        effective_source_name(instance, schema, mode),
        None if mode == SOURCE_MODE_INSTANCE else schema,
    )


def get_effective_source_name(db: Session, instance: str, schema: str) -> str:
    return get_effective_source_scope(db, instance, schema)[0]


def shared_members(db: Session, instance: str) -> tuple[list[str], list[str]]:
    schemas = sorted(
        s.schema_name
        for s in db.scalars(
            select(CdcSchema).where(
                CdcSchema.instance_name == instance,
                CdcSchema.enabled == 1,
                CdcSchema.source_connector_mode == SOURCE_MODE_INSTANCE,
                not_deleted(CdcSchema),
            )
        ).all()
    )
    if not schemas:
        return [], []
    tables = sorted(
        f"{t.schema_name}.{t.table_name}"
        for t in db.scalars(
            select(CdcTable).where(
                CdcTable.instance_name == instance,
                CdcTable.schema_name.in_(schemas),
                CdcTable.enabled == 1,
                not_deleted(CdcTable),
            )
        ).all()
    )
    return schemas, tables


def _mapping(
    instance: CdcInstance,
    server_id: int,
    schemas: list[str],
    tables: list[str],
    *,
    kafka_hosts: str,
    topic_partitions: int,
    topic_replication: int,
) -> dict[str, str]:
    return {
        "instance_name": instance.name,
        "db_host": instance.db_host,
        "db_port": str(instance.db_port),
        "db_user": instance.db_user,
        "db_password": DB_PASSWORD_REF,
        "db_server_id": str(server_id),
        "database_include_list": ",".join(schemas),
        "table_include_list": ",".join(tables),
        "kafka_hosts": kafka_hosts,
        "topic_partitions_num": str(topic_partitions),
        "topic_replication_factor": str(topic_replication),
    }


def _restore_connector_config(name: str, config: dict[str, Any]) -> None:
    connect_client.put_config(name, dict(config))


def _delete_connector_if_present(name: str) -> None:
    try:
        connect_client.delete_connector(name)
    except ConnectError as exc:
        if exc.status_code != 404:
            raise


def _restore_deleted_connector(name: str, config: dict[str, Any]) -> None:
    try:
        connect_client.create_connector(name, dict(config))
    except ConnectError as exc:
        if exc.status_code != 409:
            raise
        connect_client.put_config(name, dict(config))


def delete_instance_source_preserving_offsets(db: Session, name: str) -> bool:
    """Delete an unused shared Source while keeping its instance-level offsets.

    The Connector is recreated with its actual pre-delete config if the surrounding DB
    transaction rolls back. Offsets are deliberately retained: unlike a schema-scoped
    Source, an instance Source can later serve a different member set and must not lose
    the instance binlog position merely because its last current member was disabled.
    """
    try:
        previous = connect_client.get_config(name)
    except ConnectError as exc:
        if exc.status_code == 404:
            return False
        raise
    register_external_rollback(
        db,
        lambda name=name, previous=dict(previous):
            _restore_deleted_connector(name, previous),
    )
    connect_client.delete_connector(name)
    return True


def _ensure_schema_topics(
    cfg: dict[str, Any], topics_result: dict[str, Any] | None,
) -> None:
    result = require_schema_topics(cfg)
    if topics_result is not None:
        for key in ("created", "existing", "errors"):
            topics_result.setdefault(key, []).extend(result[key])


def sync_instance_source(
    db: Session,
    instance: CdcInstance,
    *,
    kafka_hosts: str | None = None,
    topic_partitions: int = 1,
    topic_replication: int | None = None,
    topics_result: dict[str, Any] | None = None,
) -> tuple[str, bool]:
    """Recompute and apply the complete shared-source include lists.

    Returns ``(connector_name, created)``. An empty member set is rejected; callers
    handling the last shared schema must explicitly purge the connector instead.
    """
    schemas, tables = shared_members(db, instance.name)
    if not schemas or not tables:
        raise ValueError(f"instance source has no enabled tables: {instance.name}")
    name = instance_source_name(instance.name)
    row = get_by_business_key(db, CdcConnector, name)
    now = now_utc_naive()
    created = False
    server_id = ensure_instance_server_id(db, instance)
    if is_alive(row):
        # Kafka Connect is the external state being mutated. Read its actual state
        # before PUT so a later DB rollback can faithfully undo either an update or
        # the implicit creation performed by PUT when the Connector was missing.
        previous: dict[str, Any] | None
        try:
            previous = dict(connect_client.get_config(name))
        except ConnectError as exc:
            if exc.status_code != 404:
                raise
            previous = None
        cfg = instance_schema_history_config(row.config_json or {})
        cfg[DATABASE_INCLUDE_LIST_KEY] = ",".join(schemas)
        cfg[TABLE_INCLUDE_LIST_KEY] = ",".join(tables)
        cfg["database.server.id"] = str(server_id)
        cfg["tasks.max"] = "1"
        _ensure_schema_topics(cfg, topics_result)
        connect_client.put_config(name, source_payload(db, instance.name, cfg, password=instance.db_password))
        if previous is None:
            register_external_rollback(
                db, lambda name=name: _delete_connector_if_present(name)
            )
        else:
            register_external_rollback(
                db,
                lambda name=name, previous=previous:
                    _restore_connector_config(name, previous),
            )
        row.config_json = cfg
        row.desired_state = "RUNNING"
        row.updated_at = now
        return name, created

    hosts = kafka_hosts or get_settings().kafka_bootstrap
    if not hosts:
        raise ValueError("kafka_hosts / KAFKA_BOOTSTRAP required")
    replication = (
        topic_replication
        if topic_replication is not None
        else get_settings().topic_replication_factor
    )
    cfg = dict(
        render_role(
            db,
            ROLE_SOURCE_INSTANCE,
            _mapping(
                instance,
                server_id,
                schemas,
                tables,
                kafka_hosts=hosts,
                topic_partitions=topic_partitions,
                topic_replication=replication,
            ),
        )
    )
    cfg = instance_schema_history_config(cfg)
    apply_topic_replication(cfg, replication)
    cfg[DATABASE_INCLUDE_LIST_KEY] = ",".join(schemas)
    cfg[TABLE_INCLUDE_LIST_KEY] = ",".join(tables)
    cfg["tasks.max"] = "1"
    _ensure_schema_topics(cfg, topics_result)
    try:
        connect_client.create_connector(name, source_payload(db, instance.name, cfg, password=instance.db_password))
        created = True
        register_external_rollback(
            db, lambda name=name: _delete_connector_if_present(name)
        )
    except ConnectError as exc:
        if exc.status_code != 409:
            raise
        previous = connect_client.get_config(name)
        connect_client.put_config(name, source_payload(db, instance.name, cfg, password=instance.db_password))
        register_external_rollback(
            db,
            lambda name=name, previous=dict(previous):
                _restore_connector_config(name, previous),
        )
    if row is None:
        row = CdcConnector(
            name=name,
            role=ROLE_SOURCE_INSTANCE,
            instance_name=instance.name,
            schema_name=None,
            desired_state="RUNNING",
            config_json=cfg,
            created_at=now,
            updated_at=now,
        )
        db.add(row)
    else:
        row.role = ROLE_SOURCE_INSTANCE
        row.instance_name = instance.name
        row.schema_name = None
        row.desired_state = "RUNNING"
        row.config_json = cfg
        row.updated_at = now
        revive(row, now)
    return name, created
