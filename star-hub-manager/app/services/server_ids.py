from __future__ import annotations

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.models import CdcInstance, CdcSchema, CdcServerIdAllocation
from app.tz import now_utc_naive

SERVER_ID_MIN = 1
SERVER_ID_MAX = 4_294_967_295
SERVER_ID_ALLOCATION_START = 184_000

ROLE_SOURCE_SCHEMA = "source"
ROLE_SOURCE_INSTANCE = "source_instance"
ROLE_SOURCE_INIT = "source_init"


def allocation_key(role: str, instance_name: str, schema_name: str | None = None) -> str:
    if role == ROLE_SOURCE_INSTANCE:
        return f"instance_source:{instance_name}"
    if role in {ROLE_SOURCE_SCHEMA, ROLE_SOURCE_INIT} and schema_name:
        return f"{role}:{instance_name}:{schema_name}"
    raise ValueError(f"invalid server id allocation target: {role}")


def _validate_server_id(server_id: int) -> int:
    value = int(server_id)
    if not SERVER_ID_MIN <= value <= SERVER_ID_MAX:
        raise RuntimeError(
            f"database.server.id exhausted or invalid: {value}; "
            f"expected {SERVER_ID_MIN}..{SERVER_ID_MAX}"
        )
    return value


def allocate_server_id(
    db: Session,
    *,
    role: str,
    instance_name: str,
    schema_name: str | None = None,
    preferred_id: int | None = None,
) -> int:
    """Return the stable, globally allocated server id for one source connector.

    ``preferred_id`` checks the allocation against an existing connector assignment. The
    allocation table is the source of uniqueness for schema incremental,
    instance incremental, and schema initialization connectors.
    """
    key = allocation_key(role, instance_name, schema_name)
    existing = db.scalar(
        select(CdcServerIdAllocation).where(CdcServerIdAllocation.purpose == key)
    )
    if existing is not None:
        value = _validate_server_id(existing.id)
        if preferred_id is not None and value != int(preferred_id):
            raise RuntimeError(
                f"server id allocation mismatch for {key}: "
                f"allocated={value}, metadata={preferred_id}"
            )
        if existing.connector_role and existing.connector_role != role:
            raise RuntimeError(
                f"server id allocation role mismatch for {key}: "
                f"allocated={existing.connector_role}, requested={role}"
            )
        if existing.instance_name and existing.instance_name != instance_name:
            raise RuntimeError(f"server id allocation instance mismatch for {key}")
        if existing.schema_name and existing.schema_name != schema_name:
            raise RuntimeError(f"server id allocation schema mismatch for {key}")
        existing.connector_role = role
        existing.instance_name = instance_name
        existing.schema_name = schema_name
        return value

    if preferred_id is not None:
        preferred_id = _validate_server_id(preferred_id)
        occupied = db.get(CdcServerIdAllocation, preferred_id)
        if occupied is not None:
            raise RuntimeError(
                f"database.server.id {preferred_id} is already allocated to "
                f"{occupied.purpose}, cannot assign to {key}"
            )

    if preferred_id is None and db.get_bind().dialect.name == "sqlite":
        current_max = db.scalar(select(func.max(CdcServerIdAllocation.id)))
        preferred_id = max(int(current_max or 0), SERVER_ID_ALLOCATION_START - 1) + 1

    allocation = CdcServerIdAllocation(
        id=preferred_id,
        purpose=key,
        connector_role=role,
        instance_name=instance_name,
        schema_name=schema_name,
        created_at=now_utc_naive(),
    )
    db.add(allocation)
    db.flush()
    return _validate_server_id(allocation.id)


def _lock_instance_allocation_scope(db: Session, instance_name: str) -> None:
    """Serialize all server-id allocations belonging to one MySQL instance."""
    locked_name = db.scalar(
        select(CdcInstance.name)
        .where(CdcInstance.name == instance_name)
        .with_for_update()
    )
    if locked_name is None:
        raise KeyError(f"instance not found: {instance_name}")


def ensure_schema_server_ids(
    db: Session,
    *,
    instance_name: str,
    schema_name: str,
    schema_server_id: int | None = None,
    init_server_id: int | None = None,
) -> tuple[int, int]:
    # MySQL AUTO_INCREMENT is concurrency-safe, but the purpose lookup followed by
    # insert is not. Lock the parent instance so concurrent onboarding/retry requests
    # for the same schema cannot both observe a missing purpose and race on INSERT.
    _lock_instance_allocation_scope(db, instance_name)
    source_id = allocate_server_id(
        db,
        role=ROLE_SOURCE_SCHEMA,
        instance_name=instance_name,
        schema_name=schema_name,
        preferred_id=schema_server_id,
    )
    init_id = allocate_server_id(
        db,
        role=ROLE_SOURCE_INIT,
        instance_name=instance_name,
        schema_name=schema_name,
        preferred_id=init_server_id,
    )
    return source_id, init_id


def ensure_instance_server_id(db: Session, instance: CdcInstance) -> int:
    """Allocate one stable instance-source id while serializing same-instance creation."""
    locked = db.scalar(
        select(CdcInstance).where(CdcInstance.name == instance.name).with_for_update()
    )
    if locked is None:
        raise KeyError(f"instance not found: {instance.name}")
    value = allocate_server_id(
        db,
        role=ROLE_SOURCE_INSTANCE,
        instance_name=instance.name,
        preferred_id=locked.instance_source_server_id,
    )
    if locked.instance_source_server_id != value:
        locked.instance_source_server_id = value
    instance.instance_source_server_id = value
    return value


def ensure_schema_row_server_ids(db: Session, schema: CdcSchema) -> tuple[int, int]:
    source_id, init_id = ensure_schema_server_ids(
        db,
        instance_name=schema.instance_name,
        schema_name=schema.schema_name,
        schema_server_id=schema.server_id,
        init_server_id=schema.init_server_id,
    )
    schema.server_id = source_id
    schema.init_server_id = init_id
    return source_id, init_id
