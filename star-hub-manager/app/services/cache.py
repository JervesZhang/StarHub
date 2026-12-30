from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.config import get_settings
from app.crypto import encrypt_secret
from app.redact import redact_config, safe_tasks, safe_status_error, TRACE_SUMMARY
from app.models import (
    CdcConnector,
    CdcConnectorStatus,
    CdcInstance,
    CdcSchema,
    CdcTable,
)
from app.soft_delete import not_deleted


@dataclass(frozen=True)
class CachedInstance:
    name: str
    db_host: str
    db_port: int
    db_user: str
    db_password: str = field(repr=False)  # 缓存仅存密文
    created_by: str
    updated_by: str
    created_at: datetime | None
    updated_at: datetime | None
    instance_source_server_id: int | None = None


@dataclass(frozen=True)
class CachedSchema:
    instance_name: str
    schema_name: str
    server_id: int
    enabled: bool
    created_by: str
    updated_by: str
    created_at: datetime | None
    updated_at: datetime | None
    init_server_id: int | None = None
    source_connector_mode: str = "schema"


@dataclass(frozen=True)
class CachedTable:
    instance_name: str
    schema_name: str
    table_name: str
    enabled: bool
    first_hour_key: str | None
    created_at: datetime | None
    updated_at: datetime | None


@dataclass(frozen=True)
class CachedConnector:
    name: str
    role: str
    instance_name: str
    schema_name: str | None
    desired_state: str
    config_json: dict[str, Any]
    created_at: datetime | None
    updated_at: datetime | None


@dataclass(frozen=True)
class CachedStatus:
    connector_name: str
    connector_state: str | None
    healthy: bool
    tasks_json: list | dict | None
    worker_id: str | None
    error_trace: str | None
    http_error: str | None
    checked_at: datetime | None


@dataclass
class CatalogSnapshot:
    instances: dict[str, CachedInstance]
    schemas: list[CachedSchema]
    tables: list[CachedTable]
    connectors: dict[str, CachedConnector]
    loaded_at: float


@dataclass
class StatusSnapshot:
    by_name: dict[str, CachedStatus]
    loaded_at: float


def _copy_instance(row: CdcInstance) -> CachedInstance:
    return CachedInstance(
        name=row.name,
        db_host=row.db_host,
        db_port=row.db_port,
        db_user=row.db_user,
        db_password=encrypt_secret(row.db_password),
        instance_source_server_id=row.instance_source_server_id,
        created_by=getattr(row, "created_by", "") or "",
        updated_by=getattr(row, "updated_by", "") or "",
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


def _copy_schema(row: CdcSchema) -> CachedSchema:
    return CachedSchema(
        instance_name=row.instance_name,
        schema_name=row.schema_name,
        server_id=row.server_id,
        init_server_id=getattr(row, "init_server_id", None),
        source_connector_mode=row.source_connector_mode or "schema",
        enabled=bool(row.enabled),
        created_by=getattr(row, "created_by", "") or "",
        updated_by=getattr(row, "updated_by", "") or "",
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


def _copy_table(row: CdcTable) -> CachedTable:
    return CachedTable(
        instance_name=row.instance_name,
        schema_name=row.schema_name,
        table_name=row.table_name,
        enabled=bool(row.enabled),
        first_hour_key=row.first_hour_key,
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


def copy_connector(row: CdcConnector) -> CachedConnector:
    return CachedConnector(
        name=row.name,
        role=row.role,
        instance_name=row.instance_name,
        schema_name=row.schema_name,
        desired_state=row.desired_state,
        config_json=redact_config(row.config_json),
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


def copy_status(row: CdcConnectorStatus) -> CachedStatus:
    return CachedStatus(
        connector_name=row.connector_name,
        connector_state=row.connector_state,
        healthy=bool(row.healthy),
        tasks_json=safe_tasks(row.tasks_json),
        worker_id=row.worker_id,
        error_trace=TRACE_SUMMARY if row.error_trace else None,
        http_error=safe_status_error(row.http_error),
        checked_at=row.checked_at,
    )


def load_catalog(db: Session) -> CatalogSnapshot:
    instances = db.scalars(select(CdcInstance).where(not_deleted(CdcInstance))).all()
    schemas = db.scalars(select(CdcSchema).where(not_deleted(CdcSchema))).all()
    tables = db.scalars(select(CdcTable).where(not_deleted(CdcTable))).all()
    connectors = db.scalars(select(CdcConnector).where(not_deleted(CdcConnector))).all()
    return CatalogSnapshot(
        instances={r.name: _copy_instance(r) for r in instances},
        schemas=[_copy_schema(r) for r in schemas],
        tables=[_copy_table(r) for r in tables],
        connectors={r.name: copy_connector(r) for r in connectors},
        loaded_at=time.monotonic(),
    )


def load_status(db: Session) -> StatusSnapshot:
    rows = db.scalars(select(CdcConnectorStatus)).all()
    return StatusSnapshot(
        by_name={r.connector_name: copy_status(r) for r in rows},
        loaded_at=time.monotonic(),
    )


class AppCache:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._catalog: CatalogSnapshot | None = None
        self._status: StatusSnapshot | None = None
        self._catalog_gen = 0

    def invalidate_catalog(self) -> None:
        with self._lock:
            self._catalog = None
            self._catalog_gen += 1

    def invalidate_status(self) -> None:
        with self._lock:
            self._status = None

    def get_catalog(self, db: Session, *, force: bool = False) -> CatalogSnapshot:
        ttl = max(1, get_settings().catalog_cache_ttl_sec)
        loaded: CatalogSnapshot | None = None
        for _ in range(2):
            with self._lock:
                snap = self._catalog
                gen = self._catalog_gen
                if (
                    not force
                    and snap is not None
                    and (time.monotonic() - snap.loaded_at) < ttl
                ):
                    return snap
            loaded = load_catalog(db)
            with self._lock:
                if self._catalog_gen != gen:
                    if self._catalog is not None:
                        return self._catalog
                    continue
                self._catalog = loaded
                return loaded
        assert loaded is not None
        return loaded

    def get_status_map(
        self, db: Session | None = None, *, force: bool = False
    ) -> dict[str, CachedStatus]:
        ttl = max(1, get_settings().status_cache_ttl_sec)
        with self._lock:
            snap = self._status
            if (
                not force
                and snap is not None
                and (time.monotonic() - snap.loaded_at) < ttl
            ):
                return snap.by_name
        if db is None:
            return snap.by_name if snap is not None else {}
        started = time.monotonic()
        loaded = load_status(db)
        with self._lock:
            if self._status is not None and self._status.loaded_at >= started:
                return self._status.by_name
            self._status = loaded
            return loaded.by_name

    def put_statuses(self, items: dict[str, CachedStatus]) -> None:
        with self._lock:
            current = dict(self._status.by_name) if self._status else {}
            current.update(items)
            self._status = StatusSnapshot(by_name=current, loaded_at=time.monotonic())

    def enabled_tables(
        self,
        db: Session,
        *,
        instance: str | None = None,
        schema: str | None = None,
    ) -> list[CachedTable]:
        snap = self.get_catalog(db)
        enabled_schema = {
            (s.instance_name, s.schema_name) for s in snap.schemas if s.enabled
        }
        out = [
            t
            for t in snap.tables
            if t.enabled and (t.instance_name, t.schema_name) in enabled_schema
        ]
        if instance:
            out = [t for t in out if t.instance_name == instance]
        if schema:
            out = [t for t in out if t.schema_name == schema]
        return out


cache = AppCache()
