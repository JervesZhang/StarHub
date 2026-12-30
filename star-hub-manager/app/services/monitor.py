from __future__ import annotations

import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import Session

from app import connect_client
from app.config import get_settings
from app.connect_client import ConnectError
from app.models import CdcConnectorStatus
from app.redact import TRACE_SUMMARY, safe_tasks, safe_status_error
from app.services.cache import CachedStatus, cache
from app.services.catalog import utcnow
from app.templating import schema_sink_name, sink_name
from app.services.source_connectors import source_name_for_schema

LOG = logging.getLogger("star-hub-manager.monitor")

_UPSERT_CHUNK = 50


def _status_from_payload(name: str, payload: dict, now: datetime) -> CachedStatus:
    healthy, reason = connect_client.is_healthy(payload)
    raw_connector = payload.get("connector")
    connector = dict(raw_connector) if isinstance(raw_connector, dict) else {}
    tasks = safe_tasks(payload.get("tasks")) or []
    return CachedStatus(
        connector_name=name,
        connector_state=str(connector.get("state") or "") or None,
        healthy=bool(healthy),
        tasks_json=tasks,
        worker_id=connector.get("worker_id"),
        error_trace=TRACE_SUMMARY if not healthy and any(t.get("trace") for t in tasks) else None,
        http_error=None if healthy else safe_status_error(reason),
        checked_at=now,
    )


def _status_from_error(name: str, exc: ConnectError, now: datetime) -> CachedStatus:
    return CachedStatus(
        connector_name=name,
        connector_state=None,
        healthy=False,
        tasks_json=None,
        worker_id=None,
        error_trace=None,
        http_error=f"Connect HTTP {exc.status_code}" if exc.status_code else "Connect status unavailable",
        checked_at=now,
    )


def _upsert_statuses(db: Session, items: list[CachedStatus]) -> None:
    if not items:
        return
    for i in range(0, len(items), _UPSERT_CHUNK):
        chunk = items[i : i + _UPSERT_CHUNK]
        values = [
            {
                "connector_name": s.connector_name,
                "connector_state": s.connector_state,
                "healthy": 1 if s.healthy else 0,
                "tasks_json": s.tasks_json,
                "worker_id": s.worker_id,
                "error_trace": s.error_trace,
                "http_error": s.http_error,
                "checked_at": s.checked_at,
            }
            for s in chunk
        ]
        stmt = mysql_insert(CdcConnectorStatus).values(values)
        stmt = stmt.on_duplicate_key_update(
            connector_state=stmt.inserted.connector_state,
            healthy=stmt.inserted.healthy,
            tasks_json=stmt.inserted.tasks_json,
            worker_id=stmt.inserted.worker_id,
            error_trace=stmt.inserted.error_trace,
            http_error=stmt.inserted.http_error,
            checked_at=stmt.inserted.checked_at,
        )
        db.execute(stmt)


def _naive_utc(dt: datetime) -> datetime:
    if dt.tzinfo is not None:
        return dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def refresh_one(db: Session, name: str) -> CachedStatus:
    now = utcnow()
    try:
        cached = _status_from_payload(name, connect_client.get_status(name), now)
    except Exception as exc:
        LOG.warning("status %s: %s", name, exc)
        err = exc if isinstance(exc, ConnectError) else ConnectError(str(exc))
        cached = _status_from_error(name, err, now)
    cache.put_statuses({name: cached})
    _upsert_statuses(db, [cached])
    return cached


def refresh_all(db: Session) -> int:
    names = list(cache.get_catalog(db).connectors)
    if not names:
        return 0
    now = utcnow()
    workers = max(1, min(get_settings().connect_status_concurrency, len(names)))
    fetched: dict[str, CachedStatus] = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futs = {pool.submit(connect_client.get_status, n): n for n in names}
        for fut in as_completed(futs):
            name = futs[fut]
            try:
                fetched[name] = _status_from_payload(name, fut.result(), now)
            except Exception as exc:
                LOG.warning("status %s: %s", name, exc)
                err = exc if isinstance(exc, ConnectError) else ConnectError(str(exc))
                fetched[name] = _status_from_error(name, err, now)
    items = [fetched[n] for n in names]
    cache.put_statuses(fetched)
    _upsert_statuses(db, items)
    db.flush()
    return len(names)


def schema_connectors_healthy(
    db: Session, instance: str, schema: str
) -> tuple[bool, str]:
    """业务落地要求 source + sink 均健康；schema_sink 不阻断。"""
    statuses = cache.get_status_map(db)
    stale_sec = get_settings().status_stale_sec
    now = utcnow()
    notes: list[str] = []
    ok = True
    catalog = cache.get_catalog(db)
    schema_row = next(
        (s for s in catalog.schemas if s.instance_name == instance and s.schema_name == schema),
        None,
    )
    source = source_name_for_schema(schema_row) if schema_row is not None else f"cdc2kafka-{instance}-{schema}"
    for role, name in (("source", source), ("sink", sink_name(instance, schema))):
        st = statuses.get(name)
        if st is None or st.checked_at is None:
            ok = False
            notes.append(f"{role} {name} not monitored")
            continue
        age = (now - _naive_utc(st.checked_at)).total_seconds()
        if age > stale_sec:
            ok = False
            notes.append(f"{role} status stale")
        if not st.healthy:
            ok = False
            notes.append(f"{role} unhealthy:{st.http_error or st.connector_state}")
    sch = statuses.get(schema_sink_name())
    if sch is None or not sch.healthy:
        notes.append("schema_sink unhealthy (non-blocking)")
    return ok, "; ".join(notes)


def schema_sink_and_sources_healthy(
    db: Session, instance: str, schemas: list[str]
) -> tuple[bool, str]:
    """Schema 入仓闸门：schema_sink + 实例下增量 source 均须健康。"""
    statuses = cache.get_status_map(db)
    stale_sec = get_settings().status_stale_sec
    now = utcnow()
    notes: list[str] = []
    ok = True
    catalog = cache.get_catalog(db)
    schema_rows = {
        s.schema_name: s
        for s in catalog.schemas
        if s.instance_name == instance and s.schema_name in schemas
    }
    checked_sources: set[str] = set()
    for schema in schemas:
        schema_row = schema_rows.get(schema)
        source = (
            source_name_for_schema(schema_row)
            if schema_row is not None
            else f"cdc2kafka-{instance}-{schema}"
        )
        if source in checked_sources:
            continue
        checked_sources.add(source)
        st = statuses.get(source)
        if st is None or st.checked_at is None:
            ok = False
            notes.append(f"source {source} not monitored")
            continue
        age = (now - _naive_utc(st.checked_at)).total_seconds()
        if age > stale_sec:
            ok = False
            notes.append(f"source {source} status stale")
        if not st.healthy:
            ok = False
            notes.append(
                f"source unhealthy:{st.http_error or st.connector_state}"
            )
    sink = statuses.get(schema_sink_name())
    if sink is None or sink.checked_at is None:
        ok = False
        notes.append("schema_sink not monitored")
    else:
        age = (now - _naive_utc(sink.checked_at)).total_seconds()
        if age > stale_sec:
            ok = False
            notes.append("schema_sink status stale")
        if not sink.healthy:
            ok = False
            notes.append(
                f"schema_sink unhealthy:{sink.http_error or sink.connector_state}"
            )
    return ok, "; ".join(notes)
