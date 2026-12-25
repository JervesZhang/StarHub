"""MySQL schema metadata, independent of a physical warehouse implementation.

Transactions belong to the caller: ingest/history/latest and each successful
publication must be committed together. Never run warehouse DDL inside these
transactions. The caller verifies physical targets BEFORE publishing success.
Runtime consumers share this validation contract via the self-contained Dataphin bundle.
"""
from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import re
from typing import Any, Iterable

from sqlalchemy import delete, or_, select, update
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Session

from app.models import CdcDwdTable, CdcInstance, CdcSchema, CdcSchemaHistory, CdcSchemaLatest, CdcTable
from app.queries import get_by_business_key
from app.soft_delete import not_deleted

SOURCE_EVENT_TYPES = frozenset({"CREATE", "ALTER"})
WAREHOUSE_MODES = ("cur", "chain", "hi", "di", "hf", "df")
_FILE_RE = re.compile(r"^(.*?)([0-9]+)$")


def utc_millis(value: datetime | None = None) -> datetime:
    value = value or datetime.now(timezone.utc)
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value.replace(microsecond=value.microsecond // 1000 * 1000)


_DDL_NON_CODE = re.compile(
    r"'(?:\\.|''|[^'\\])*'|\"(?:\\.|\"\"|[^\"\\])*\"|"
    r"\x60(?:\\.|\x60\x60|[^\x60\\])*\x60|/\*[\s\S]*?\*/|--(?=\s)[^\r\n]*|#[^\r\n]*"
)


def _ddl_structure_sql(sql: str) -> str:
    """Keep executable keywords, not quoted values/identifiers or comments.

    MySQL version comments can contain executable DDL, so retain their bodies.
    This is only a retirement guard; source DDL is never replayed by this module.
    """
    def replace_non_code(match):
        token = match[0]
        if token.startswith("/*!"):
            body = re.sub(r"^/\*!\d*\s*", "", token)[:-2]
            return " " + _ddl_structure_sql(body) + " "
        return " __quoted__ " if token[0] in "'\"\x60" else " "
    return _DDL_NON_CODE.sub(replace_non_code, sql)


def valid_source_event_type(ddl_type: str, ddl_sql: str | None) -> bool:
    # Retiring/changing table identity is history-only; column/index renames are not.
    if ddl_type.upper() not in {"CREATE", "ALTER"}:
        return False
    return not re.search(
        r"\bRENAME\s+TABLE\b|\bALTER\s+TABLE\b[^;]*?\bRENAME\b(?!\s+(?:COLUMN|INDEX|KEY)\b)\s+",
        _ddl_structure_sql(ddl_sql or ""), re.IGNORECASE,
    )


def valid_source_columns(value: Any) -> bool:
    """Validate the RAW full payload; never filter malformed members into success.

    Debezium's complete table.columns includes 1-based positions. This checks
    continuity, uniqueness, names and type metadata, not just a nonempty list.
    It cannot independently prove the source supplied every column; the upstream
    contract must still guarantee a full post-DDL table snapshot.
    """
    if not isinstance(value, list) or not value:
        return False
    names: set[str] = set()
    positions: set[int] = set()
    for column in value:
        if not isinstance(column, dict):
            return False
        name, position = column.get("name"), column.get("position")
        if not isinstance(name, str) or not name.strip() or name.casefold() in names:
            return False
        if type(position) is not int or position < 1 or position in positions:
            return False
        if not any(isinstance(column.get(k), str) and column[k].strip()
                   for k in ("typeName", "typeExpression")):
            return False
        names.add(name.casefold())
        positions.add(position)
    return positions == set(range(1, len(value) + 1))


def valid_primary_keys(value: Any, columns: list[dict]) -> bool:
    if not isinstance(value, list):
        return False
    names = {c["name"].casefold() for c in columns}
    return (all(isinstance(k, str) and k.strip() and k.casefold() in names for k in value)
            and len({k.casefold() for k in value}) == len(value))


def valid_target_columns(value: Any) -> bool:
    if not isinstance(value, list) or not value:
        return False
    names: set[str] = set()
    for column in value:
        if not isinstance(column, dict):
            return False
        for key in ("column_name", "target_type", "source_type"):
            if not isinstance(column.get(key), str) or not column[key].strip():
                return False
        name = column["column_name"].casefold()
        if name in names or not isinstance(column.get("column_comment"), str):
            return False
        names.add(name)
    return True


def compare_source_positions(
    new_file: str | None, new_pos: int | None,
    old_file: str | None, old_pos: int | None,
) -> int | None:
    """None means incomparable: never fall back to event ids or wall-clock order."""
    if (not new_file or not old_file or type(new_pos) is not int
            or type(old_pos) is not int or new_pos < 0 or old_pos < 0):
        return None
    if new_file == old_file:
        left, right = new_pos, old_pos
    else:
        new_match, old_match = _FILE_RE.fullmatch(new_file), _FILE_RE.fullmatch(old_file)
        if not new_match or not old_match or new_match[1] != old_match[1]:
            return None
        left = (int(new_match[2]), new_pos)
        right = (int(old_match[2]), old_pos)
    return (left > right) - (left < right)


@dataclass(frozen=True)
class SourceSchemaEvent:
    event_id: str
    instance_name: str
    database_name: str
    table_name: str
    event_ts: datetime
    ddl_type: str
    columns_json: Any
    primary_keys: Any
    table_comment: str | None = None
    ddl_sql: str | None = None
    source_file: str | None = None
    source_pos: int | None = None

    @property
    def key(self) -> tuple[str, str, str]:
        return self.instance_name, self.database_name, self.table_name

    @property
    def valid_snapshot(self) -> bool:
        return (valid_source_event_type(self.ddl_type, self.ddl_sql)
                and valid_source_columns(self.columns_json)
                and valid_primary_keys(self.primary_keys, self.columns_json)
                and (self.table_comment is None or isinstance(self.table_comment, str)))


@dataclass(frozen=True)
class IngestResult:
    history_inserted: int = 0
    snapshots_accepted: int = 0
    duplicates: int = 0
    stale: int = 0
    invalid: int = 0
    incomparable: int = 0


def _validate_event(event: SourceSchemaEvent) -> None:
    for value, limit in zip(event.key, (64, 128, 128), strict=True):
        if not isinstance(value, str) or not value or len(value) > limit:
            raise ValueError("invalid source schema business key")
    if (not isinstance(event.event_id, str) or not event.event_id
            or len(event.event_id) > 64 or not event.event_id.isascii()):
        raise ValueError("invalid event id")
    if event.table_comment is not None and not isinstance(event.table_comment, str):
        raise ValueError("invalid table_comment")
    if not isinstance(event.event_ts, datetime):
        raise ValueError("event_ts must be a UTC datetime")
    if not event.ddl_type or len(event.ddl_type) > 32:
        raise ValueError("invalid ddl_type")
    if event.source_file is not None and (not isinstance(event.source_file, str) or len(event.source_file) > 256):
        raise ValueError("invalid source_file")
    if event.source_pos is not None and (type(event.source_pos) is not int or event.source_pos < 0):
        raise ValueError("invalid source_pos")


def _insert_or_existing(db: Session, model, key, values: dict):
    db.flush()
    existing = get_by_business_key(db, model, key, with_for_update=True)
    if existing is not None:
        db.refresh(existing)
        return existing, False
    try:
        # A uniqueness race is the ONLY error we may turn into an existing row.
        # SAVEPOINT preserves the caller's history/latest transaction on that race.
        with db.begin_nested():
            row = model(**values)
            db.add(row)
            db.flush()
        return row, True
    except IntegrityError as exc:
        code = getattr(exc.orig, "args", (None,))[0]
        sqlite_code = getattr(exc.orig, "sqlite_errorcode", None)
        if code != 1062 and sqlite_code not in {1555, 2067}:
            raise
        existing = get_by_business_key(db, model, key, with_for_update=True)
        if existing is None:
            raise
        db.refresh(existing)
        return existing, False


def _snapshot_values(event: SourceSchemaEvent) -> dict:
    return dict(instance_name=event.instance_name, database_name=event.database_name,
                table_name=event.table_name, event_ts=utc_millis(event.event_ts),
                table_comment=event.table_comment, primary_keys=deepcopy(event.primary_keys),
                columns_json=deepcopy(event.columns_json), source_file=event.source_file,
                source_pos=event.source_pos)


def _same_snapshot(row, event: SourceSchemaEvent) -> bool:
    return (row.columns_json == event.columns_json and row.primary_keys == event.primary_keys
            and row.table_comment == event.table_comment)


def ingest_source_events(
    db: Session, events: Iterable[SourceSchemaEvent], *, now: datetime | None = None,
) -> IngestResult:
    """Write events and advance source snapshots in ONE caller-owned transaction.

    Accept newer reliable binlog coordinates only. Missing/incomparable coordinates
    may seed an absent latest row, but NEVER overwrite an existing snapshot. DROP,
    RENAME and malformed raw snapshots are history-only; no target is dropped.
    """
    now = utc_millis(now)
    counts = dict(history_inserted=0, snapshots_accepted=0, duplicates=0,
                  stale=0, invalid=0, incomparable=0)
    events = list(events)
    for event in events:
        _validate_event(event)
    # Sorting source keys makes acquisition order deterministic. Within a source,
    # use numeric file suffix/position, never event_id, hash, or event_ts.
    def sort_key(event):
        match = _FILE_RE.fullmatch(event.source_file or "")
        return (*event.key, match[1] if match else "", int(match[2]) if match else -1,
                event.source_pos if event.source_pos is not None else -1)
    for event in sorted(events, key=sort_key):
        values = _snapshot_values(event)
        history, inserted = _insert_or_existing(
            db, CdcSchemaHistory, event.event_id,
            dict(**values, event_id=event.event_id, ddl_type=event.ddl_type.upper(),
                 ddl_sql=event.ddl_sql, ingested_at=now),
        )
        counts["history_inserted" if inserted else "duplicates"] += 1
        if not inserted:
            # Hard collision only: same event_id → different table or binlog coordinates.
            # Already-ingested events are no-ops: keep retained history, never touch latest.
            if ((history.instance_name, history.database_name, history.table_name) != event.key
                    or history.source_file != event.source_file
                    or history.source_pos != event.source_pos):
                raise ValueError("event id reused for a different source snapshot")
            continue
        if not event.valid_snapshot:
            counts["invalid"] += 1
            if inserted:
                history.schema_evolve_note = {"status": "history_only", "reason": "unsupported_event_or_invalid_snapshot"}
            continue
        latest, created = _insert_or_existing(
            db, CdcSchemaLatest, event.key, dict(**values, version=1, updated_at=now),
        )
        if created:
            counts["snapshots_accepted"] += 1
            continue
        order = compare_source_positions(event.source_file, event.source_pos, latest.source_file, latest.source_pos)
        if order is None:
            counts["incomparable"] += 1
            if inserted:
                history.schema_evolve_note = {"status": "history_only", "reason": "incomparable_source_coordinates"}
        elif order <= 0:
            if order == 0 and not _same_snapshot(latest, event):
                counts["incomparable"] += 1
                if inserted:
                    history.schema_evolve_note = {"status": "history_only", "reason": "conflicting_snapshot_at_same_coordinates"}
            else:
                counts["stale"] += 1
        else:
            for key, value in values.items():
                setattr(latest, key, value)
            latest.version += 1
            latest.updated_at = now
        if order is not None and order > 0:
            counts["snapshots_accepted"] += 1
        # Sessions in production disable autoflush; subsequent events MUST see
        # this version and history row, including duplicates within this batch.
        db.flush()
    db.flush()
    return IngestResult(**counts)


def _effective_scope():
    return (not_deleted(CdcInstance), not_deleted(CdcSchema), CdcSchema.enabled == 1,
            not_deleted(CdcTable), CdcTable.enabled == 1)


def _source_statement():
    return (select(CdcTable, CdcSchemaLatest)
            .join(CdcSchemaLatest, (CdcSchemaLatest.instance_name == CdcTable.instance_name)
                  & (CdcSchemaLatest.database_name == CdcTable.schema_name)
                  & (CdcSchemaLatest.table_name == CdcTable.table_name))
            .join(CdcSchema, (CdcSchema.instance_name == CdcTable.instance_name)
                  & (CdcSchema.schema_name == CdcTable.schema_name))
            .join(CdcInstance, CdcInstance.name == CdcTable.instance_name)
            .where(*_effective_scope()))


def binlog_candidates(db: Session, *, instance: str | None = None, schema: str | None = None):
    statement = _source_statement().where(CdcTable.evolved_version < CdcSchemaLatest.version)
    if instance is not None:
        statement = statement.where(CdcTable.instance_name == instance)
    if schema is not None:
        statement = statement.where(CdcTable.schema_name == schema)
    return list(db.execute(statement.order_by(CdcTable.instance_name, CdcTable.schema_name, CdcTable.table_name)))


def warehouse_candidates(db: Session, *, instance: str | None = None, schema: str | None = None):
    """Call EVERY round, even when binlog_candidates is empty."""
    statement = (_source_statement().add_columns(CdcDwdTable)
                 .join(CdcDwdTable, (CdcDwdTable.src_instance == CdcTable.instance_name)
                       & (CdcDwdTable.src_schema == CdcTable.schema_name)
                       & (CdcDwdTable.src_table == CdcTable.table_name))
                 .where(CdcTable.evolved_version > 0, CdcTable.evolved_version == CdcSchemaLatest.version,
                        CdcTable.evolved_columns_json.is_not(None), CdcTable.target_columns_json.is_not(None),
                        not_deleted(CdcDwdTable), CdcDwdTable.enabled == 1,
                        CdcDwdTable.table_mode.in_(WAREHOUSE_MODES),
                        CdcDwdTable.evolved_version < CdcTable.evolved_version))
    if instance is not None:
        statement = statement.where(CdcTable.instance_name == instance)
    if schema is not None:
        statement = statement.where(CdcTable.schema_name == schema)
    return list(db.execute(statement.order_by(CdcDwdTable.src_table, CdcDwdTable.table_mode)))


@dataclass(frozen=True)
class EvolutionWork:
    config_id: int
    key: tuple[str, str, str]
    version: int
    table_comment: str | None
    primary_keys: list | None
    columns_json: list
    history_ids: tuple[int, ...] = ()
    mode: str | None = None
    upstream_target_columns: list | None = None
    business_db: str | None = None
    pk_columns: list | None = None


def _history_relation(history: CdcSchemaHistory, latest: CdcSchemaLatest) -> str | None:
    if (history.instance_name, history.database_name, history.table_name) != (
            latest.instance_name, latest.database_name, latest.table_name):
        return None
    if (not valid_source_event_type(history.ddl_type, history.ddl_sql) or not valid_source_columns(history.columns_json)
            or not valid_primary_keys(history.primary_keys, history.columns_json)):
        return None
    order = compare_source_positions(history.source_file, history.source_pos, latest.source_file, latest.source_pos)
    if order == 0:
        return "applied_latest" if _same_snapshot(history, latest) else None
    return "covered_by_latest" if order is not None and order < 0 else None


def capture_binlog_work(db: Session, config: CdcTable, latest: CdcSchemaLatest) -> EvolutionWork:
    if (config.instance_name, config.schema_name, config.table_name) != (
            latest.instance_name, latest.database_name, latest.table_name):
        raise ValueError("binlog configuration and source snapshot do not match")
    rows = db.scalars(select(CdcSchemaHistory).where(
        CdcSchemaHistory.instance_name == config.instance_name,
        CdcSchemaHistory.database_name == config.schema_name,
        CdcSchemaHistory.table_name == config.table_name,
        or_(CdcSchemaHistory.schema_evolved == 0, CdcSchemaHistory.comment_synced == 0),
    ))
    ids = tuple(row.id for row in rows if _history_relation(row, latest) is not None)
    return EvolutionWork(config.id, (config.instance_name, config.schema_name, config.table_name),
                         latest.version, latest.table_comment, deepcopy(latest.primary_keys),
                         deepcopy(latest.columns_json), ids)


def capture_warehouse_work(config: CdcDwdTable, binlog: CdcTable) -> EvolutionWork:
    if (config.src_instance, config.src_schema, config.src_table) != (
            binlog.instance_name, binlog.schema_name, binlog.table_name):
        raise ValueError("warehouse mode and binlog source do not match")
    if config.table_mode not in WAREHOUSE_MODES:
        raise ValueError("unsupported warehouse mode")
    return EvolutionWork(config.id, (config.src_instance, config.src_schema, config.src_table),
                         binlog.evolved_version, binlog.evolved_table_comment,
                         deepcopy(binlog.evolved_primary_keys), deepcopy(binlog.evolved_columns_json),
                         mode=config.table_mode, upstream_target_columns=deepcopy(binlog.target_columns_json),
                         business_db=config.business_db, pk_columns=deepcopy(config.pk_columns))


def _locked_source(db: Session, key):
    return db.execute(_source_statement().where(
        CdcTable.instance_name == key[0], CdcTable.schema_name == key[1], CdcTable.table_name == key[2],
    ).execution_options(populate_existing=True).with_for_update()).one_or_none()


def _temporal_kind(value: str) -> str | None:
    match = re.match(r"^\s*(TIMESTAMP|DATETIME)\b", value, re.IGNORECASE)
    return match[1].upper() if match else None


def _source_type_semantics(value: str) -> str:
    # Fractional precision does not change UTC TIMESTAMP vs wall-clock DATETIME.
    return _temporal_kind(value) or re.sub(r"\s+", " ", value.strip()).upper()


def _current_source_semantics_match(columns: list, targets: list) -> bool:
    target_by_name = {c["column_name"].casefold(): c for c in targets}
    for column in columns:
        target = target_by_name.get(column["name"].casefold())
        if target is None:
            return False
        source_type = next(column[k] for k in ("typeName", "typeExpression")
                           if isinstance(column.get(k), str) and column[k].strip())
        source_kind, target_kind = _temporal_kind(source_type), _temporal_kind(target["source_type"])
        if (source_kind or target_kind) and source_kind != target_kind:
            return False
    return True


def _known_target_semantics_match(targets: list, known: list, *, current_names=frozenset()) -> bool:
    target_by_name = {c["column_name"].casefold(): c for c in targets}
    for column in known:
        name = column["column_name"].casefold()
        target = target_by_name.get(name)
        if target is None:
            return False
        # Current source columns can compatibly widen. Deleted/retained columns
        # must keep their last known semantics, never guessed from target types.
        if name not in current_names and _source_type_semantics(column["source_type"]) != _source_type_semantics(target["source_type"]):
            return False
    return True


def _successful_snapshot_matches(row, *, table_comment, primary_keys, columns_json) -> bool:
    return (row.evolved_table_comment == table_comment and row.evolved_primary_keys == primary_keys
            and row.evolved_columns_json == columns_json)


def _complete_success(row) -> bool:
    return (row.evolved_version > 0 and isinstance(row.evolved_table_comment, str)
            and valid_source_columns(row.evolved_columns_json)
            and valid_primary_keys(row.evolved_primary_keys, row.evolved_columns_json)
            and valid_target_columns(row.target_columns_json)
            and _current_source_semantics_match(row.evolved_columns_json, row.target_columns_json))


def binlog_load_ready(config: CdcTable, latest: CdcSchemaLatest) -> bool:
    # Effective instance/schema scope must also be enforced by the candidate query.
    return ((config.instance_name, config.schema_name, config.table_name) == (
                latest.instance_name, latest.database_name, latest.table_name)
            and config.deleted_at is None and bool(config.enabled)
            and config.evolved_version == latest.version and _complete_success(config)
            and _successful_snapshot_matches(config, table_comment=latest.table_comment,
                                              primary_keys=latest.primary_keys, columns_json=latest.columns_json))


def warehouse_load_ready(config: CdcDwdTable, binlog: CdcTable, latest: CdcSchemaLatest) -> bool:
    return ((config.src_instance, config.src_schema, config.src_table) == (
                binlog.instance_name, binlog.schema_name, binlog.table_name)
            and config.table_mode in WAREHOUSE_MODES
            and config.deleted_at is None and bool(config.enabled) and binlog_load_ready(binlog, latest)
            and config.evolved_version == binlog.evolved_version and _complete_success(config)
            and _successful_snapshot_matches(config, table_comment=binlog.evolved_table_comment,
                                              primary_keys=binlog.evolved_primary_keys, columns_json=binlog.evolved_columns_json)
            and _known_target_semantics_match(config.target_columns_json, binlog.target_columns_json))


def _publication_values(work: EvolutionWork, target_columns: list, *, structure_verified: bool,
                        comments_verified: bool, previous_targets: list | None = None,
                        upstream_targets: list | None = None):
    # Comment synchronization is audit-only, not a schema/load success gate.
    if not structure_verified:
        raise ValueError("structure must be physically verified before publication")
    if (work.version <= 0 or not isinstance(work.table_comment, str)
            or not valid_source_columns(work.columns_json)
            or not valid_primary_keys(work.primary_keys, work.columns_json)
            or not valid_target_columns(target_columns)):
        raise ValueError("incomplete successful source/target snapshot")
    # Retained target columns may exceed the current source columns (add-only),
    # but every current source column must exist in the verified business list.
    if not {c["name"].casefold() for c in work.columns_json}.issubset(
            {c["column_name"].casefold() for c in target_columns}):
        raise ValueError("verified target is missing current source business columns")
    if not _current_source_semantics_match(work.columns_json, target_columns):
        raise ValueError("verified target does not preserve current source semantics")
    current_names = {c["name"].casefold() for c in work.columns_json}
    if previous_targets is not None and (not valid_target_columns(previous_targets)
            or not _known_target_semantics_match(target_columns, previous_targets, current_names=current_names)):
        raise ValueError("verified target drops retained columns or changes retained source semantics")
    if upstream_targets is not None and (not valid_target_columns(upstream_targets)
            or not _known_target_semantics_match(target_columns, upstream_targets)):
        raise ValueError("verified warehouse target does not preserve binlog source semantics")
    return dict(evolved_version=work.version, evolved_table_comment=work.table_comment,
                evolved_primary_keys=deepcopy(work.primary_keys), evolved_columns_json=deepcopy(work.columns_json),
                target_columns_json=deepcopy(target_columns))


def publish_binlog_success(
    db: Session, work: EvolutionWork, target_columns: list, *,
    structure_verified: bool, comments_verified: bool, now: datetime | None = None,
) -> None:
    locked = _locked_source(db, work.key)
    if locked is None:
        raise ValueError("source configuration is no longer enabled")
    config, latest = locked
    if (work.mode is not None or config.id != work.config_id or latest.version != work.version
            or config.evolved_version > work.version or not _same_snapshot(latest, work)):
        raise ValueError("captured binlog source snapshot is no longer current")
    values = _publication_values(work, target_columns, structure_verified=structure_verified,
                                 comments_verified=comments_verified, previous_targets=config.target_columns_json)
    # The SQL baseline has ON UPDATE CURRENT_TIMESTAMP; explicit self-assignment
    # preserves CONFIGURATION updated_at instead of silently changing its meaning.
    histories = []
    if work.history_ids:
        histories = list(db.scalars(select(CdcSchemaHistory).where(CdcSchemaHistory.id.in_(work.history_ids))
                                   .execution_options(populate_existing=True).with_for_update()))
    relations = [_history_relation(history, latest) for history in histories]
    if any(relation is None for relation in relations):
        raise ValueError("captured history cannot be attributed to this source snapshot")
    db.execute(update(CdcTable).where(CdcTable.id == config.id)
               .values(**values, updated_at=CdcTable.updated_at))
    now = utc_millis(now)
    for history, relation in zip(histories, relations, strict=True):
        history.schema_evolved = 1
        history.schema_evolved_at = now
        history.comment_synced = int(comments_verified)
        history.comment_synced_at = now if comments_verified else None
        history.schema_evolve_note = {"status": relation, "applied_version": work.version}
        history.comment_sync_note = {"status": relation if comments_verified else "not_synced",
                                     "applied_version": work.version}
    db.flush()


def publish_warehouse_success(
    db: Session, work: EvolutionWork, target_columns: list, *,
    structure_verified: bool, comments_verified: bool, now: datetime | None = None,
) -> None:
    if work.mode not in WAREHOUSE_MODES:
        raise ValueError("unsupported warehouse mode")
    locked = _locked_source(db, work.key)
    if locked is None:
        raise ValueError("source configuration is no longer enabled")
    binlog, latest = locked
    config = db.scalar(select(CdcDwdTable).where(
        CdcDwdTable.id == work.config_id, CdcDwdTable.src_instance == work.key[0],
        CdcDwdTable.src_schema == work.key[1], CdcDwdTable.src_table == work.key[2],
        CdcDwdTable.table_mode == work.mode, not_deleted(CdcDwdTable), CdcDwdTable.enabled == 1,
    ).execution_options(populate_existing=True).with_for_update())
    if (config is None or config.business_db != work.business_db or config.pk_columns != work.pk_columns
            or config.evolved_version > work.version or not binlog_load_ready(binlog, latest)
            or binlog.evolved_version != work.version or binlog.evolved_columns_json != work.columns_json
            or binlog.evolved_primary_keys != work.primary_keys or binlog.evolved_table_comment != work.table_comment
            or binlog.target_columns_json != work.upstream_target_columns):
        raise ValueError("captured warehouse mode or upstream success is no longer current")
    values = _publication_values(work, target_columns, structure_verified=structure_verified,
                                 comments_verified=comments_verified, previous_targets=config.target_columns_json,
                                 upstream_targets=work.upstream_target_columns)
    db.execute(update(CdcDwdTable).where(CdcDwdTable.id == config.id)
               .values(**values, last_evolved_at=utc_millis(now), updated_at=CdcDwdTable.updated_at))
    db.flush()


def source_latest_rows(db: Session, instance: str, *, schema: str | None = None,
                       table: str | None = None, include_columns: bool = False) -> list[dict]:
    """Project source snapshots directly: no history join and no large JSON unless requested."""
    model = CdcSchemaLatest
    fields = [model.instance_name, model.database_name, model.table_name, model.version,
              model.event_ts, model.updated_at, model.table_comment, model.primary_keys,
              model.source_file, model.source_pos]
    if include_columns:
        fields.append(model.columns_json)
    statement = select(*fields).where(model.instance_name == instance)
    if schema is not None:
        statement = statement.where(model.database_name == schema)
    if table is not None:
        if schema is None:
            raise ValueError("schema is required when table is set")
        statement = statement.where(model.table_name == table)
    return [dict(row) for row in db.execute(statement.order_by(model.database_name, model.table_name)).mappings()]


def cleanup_schema_history(db: Session, retention_days: int, *, now: datetime | None = None) -> int:
    if type(retention_days) is not int or retention_days < 1:
        raise ValueError("retention_days must be a positive integer")
    cutoff = utc_millis(now) - timedelta(days=retention_days)
    result = db.execute(delete(CdcSchemaHistory).where(CdcSchemaHistory.ingested_at < cutoff))
    return result.rowcount


def audit_aligned_history(db: Session, *, instance: str | None = None,
                          schema: str | None = None, now: datetime | None = None) -> int:
    """Attribute late events to an already verified snapshot; never run DDL.

    A missing/incomparable coordinate, conflicting payload or retired table is
    deliberately left history-only. Only the effective, aligned source is used.
    Publication rechecks the captured source and updates only captured events.
    """
    statement = _source_statement().where(CdcTable.evolved_version == CdcSchemaLatest.version)
    if instance is not None:
        statement = statement.where(CdcTable.instance_name == instance)
    if schema is not None:
        statement = statement.where(CdcTable.schema_name == schema)
    count = 0
    for config, latest in db.execute(statement.order_by(CdcTable.instance_name,
                                                        CdcTable.schema_name, CdcTable.table_name)):
        if not binlog_load_ready(config, latest):
            continue
        work = capture_binlog_work(db, config, latest)
        if not work.history_ids:
            continue
        publish_binlog_success(db, work, config.target_columns_json,
                               structure_verified=True, comments_verified=True, now=now)
        count += len(work.history_ids)
    return count


def run_metadata_transaction(session_factory, operation, *, attempts: int = 3, sleep=None):
    """Retry whole short transactions only for MySQL deadlock/lock timeout.

    A fresh Session is required after rollback; DDL and external side effects
    must not be put in operation. Unknown commit/network failures propagate.
    """
    from time import sleep as default_sleep
    if type(attempts) is not int or attempts < 1 or attempts > 5:
        raise ValueError("attempts must be between 1 and 5")
    sleep = sleep or default_sleep
    for attempt in range(attempts):
        try:
            with session_factory() as db, db.begin():
                return operation(db)
        except OperationalError as exc:
            if getattr(exc.orig, "args", (None,))[0] not in {1205, 1213} or attempt + 1 == attempts:
                raise
            sleep(0.05 * (2 ** attempt))
