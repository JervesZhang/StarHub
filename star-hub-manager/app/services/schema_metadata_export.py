"""Export legacy StarRocks schema metadata into the reviewed import JSON shape."""
from __future__ import annotations

import json
from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator

from app.config import get_settings
from app.services import starrocks
from app.services.schema_metadata import (
    compare_source_positions,
    valid_primary_keys,
    valid_source_columns,
)
from app.validate import require_ident

HISTORY_TABLE = "mysql_schema_history"
LATEST_TABLE = "mysql_schema_latest"

DEFAULT_EXPORT_BATCH_SIZE = 500
_FLUSH_EVERY_ROWS = 50

_HISTORY_COLS = (
    "event_id", "instance_name", "database_name", "table_name", "event_ts",
    "ddl_type", "ddl_sql", "table_comment", "primary_keys", "columns_json",
    "source_file", "source_pos", "schema_evolved", "schema_evolved_at",
    "schema_evolve_note", "comment_synced", "comment_synced_at",
    "comment_sync_note", "ingested_at",
)
_LATEST_COLS = (
    "instance_name", "database_name", "table_name", "event_id", "event_ts",
    "ddl_type", "table_comment", "primary_keys", "columns_json",
)


def _iso_utc(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if text.endswith("Z") or "+" in text[10:] or text.endswith("UTC"):
            dt = datetime.fromisoformat(text.replace("Z", "+00:00").replace("UTC", "+00:00"))
        else:
            # Legacy StarRocks DATETIME has no zone; cutover treats session/export as UTC.
            dt = datetime.fromisoformat(text)
    elif isinstance(value, datetime):
        dt = value
    else:
        raise TypeError(f"unsupported datetime value: {type(value)!r}")
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def _parse_json(value: Any, *, default: Any = None) -> Any:
    if value is None or value == "":
        return default
    if isinstance(value, (dict, list)):
        return deepcopy(value)
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8")
    if isinstance(value, str):
        return json.loads(value)
    raise TypeError(f"expected JSON text or object, got {type(value)!r}")


def _int_flag(value: Any) -> int:
    if value in (None, "", False):
        return 0
    if value in (True, 1, "1"):
        return 1
    return int(value)


def _source_pos(value: Any) -> int | None:
    if value is None or value == "":
        return None
    return int(value)


def _filters_sql(
    *,
    instance_name: str | None,
    database_name: str | None,
    table_name: str | None,
) -> tuple[str, list[Any]]:
    clauses: list[str] = []
    args: list[Any] = []
    if instance_name:
        clauses.append("instance_name=%s")
        args.append(instance_name)
    if database_name:
        clauses.append("database_name=%s")
        args.append(database_name)
    if table_name:
        clauses.append("table_name=%s")
        args.append(table_name)
    if not clauses:
        return "", args
    return " WHERE " + " AND ".join(clauses), args


def _history_row(row: dict[str, Any]) -> dict[str, Any]:
    return dict(
        event_id=row["event_id"],
        instance_name=row["instance_name"],
        database_name=row["database_name"],
        table_name=row["table_name"],
        event_ts=_iso_utc(row.get("event_ts")),
        ddl_type=row.get("ddl_type"),
        ddl_sql=row.get("ddl_sql"),
        table_comment=row.get("table_comment"),
        primary_keys=_parse_json(row.get("primary_keys"), default=[]),
        columns_json=_parse_json(row.get("columns_json"), default=[]),
        source_file=row.get("source_file"),
        source_pos=_source_pos(row.get("source_pos")),
        schema_evolved=_int_flag(row.get("schema_evolved")),
        schema_evolved_at=_iso_utc(row.get("schema_evolved_at")),
        schema_evolve_note=_parse_json(row.get("schema_evolve_note")),
        comment_synced=_int_flag(row.get("comment_synced")),
        comment_synced_at=_iso_utc(row.get("comment_synced_at")),
        comment_sync_note=_parse_json(row.get("comment_sync_note")),
        ingested_at=_iso_utc(row.get("ingested_at")),
    )


def _latest_row(row: dict[str, Any], history_by_event: dict[str, dict[str, Any]]) -> dict[str, Any]:
    # Legacy mysql_schema_latest has no binlog coordinates; recover from history.event_id.
    event_id = row.get("event_id")
    history = history_by_event.get(event_id) if isinstance(event_id, str) else None
    source_file = history.get("source_file") if history else None
    source_pos = history.get("source_pos") if history else None
    out = dict(
        instance_name=row["instance_name"],
        database_name=row["database_name"],
        table_name=row["table_name"],
        event_ts=_iso_utc(row.get("event_ts")),
        table_comment=row.get("table_comment") if row.get("table_comment") is not None else "",
        primary_keys=_parse_json(row.get("primary_keys"), default=[]),
        columns_json=_parse_json(row.get("columns_json"), default=[]),
        source_file=source_file,
        source_pos=source_pos,
    )
    # Keep provenance for operators; import synthesizes ddl_type when absent.
    if isinstance(event_id, str) and event_id:
        out["event_id"] = event_id
    if row.get("ddl_type"):
        out["ddl_type"] = row["ddl_type"]
    return out


def _latest_warn(row: dict[str, Any], *, had_event_id: bool, history_hit: bool) -> str | None:
    columns = row.get("columns_json")
    primary_keys = row.get("primary_keys")
    if not isinstance(row.get("table_comment"), str):
        return "table_comment_not_string"
    if not valid_source_columns(columns) or not valid_primary_keys(primary_keys, columns):
        return "invalid_snapshot"
    if not had_event_id:
        return "latest_missing_event_id"
    if not history_hit:
        return "history_event_missing_for_coordinates"
    if compare_source_positions(
        row.get("source_file"), row.get("source_pos"),
        row.get("source_file"), row.get("source_pos"),
    ) != 0:
        return "unreliable_coordinates"
    return None


def _ordered_select(db_name: str, table: str, cols: tuple[str, ...], where: str, order: str) -> str:
    return (
        f"SELECT {', '.join(cols)} FROM `{db_name}`.`{table}`"
        f"{where} ORDER BY {order}"
    )


def _iter_raw_batches(
    sql: str,
    args: list[Any],
    *,
    batch_size: int,
) -> Iterator[list[dict[str, Any]]]:
    yield from starrocks.iter_batches(sql, args, batch_size=batch_size)


def _write_json_array(
    fp,
    *,
    name: str,
    rows: Iterator[dict[str, Any]],
    first_section: bool,
) -> int:
    """Write one top-level array section; flush periodically. Returns row count."""
    if not first_section:
        fp.write(",\n")
    fp.write(f'  "{name}": [')
    count = 0
    for row in rows:
        if count:
            fp.write(",")
        fp.write("\n    ")
        json.dump(row, fp, ensure_ascii=False, separators=(",", ":"))
        count += 1
        if count % _FLUSH_EVERY_ROWS == 0:
            fp.flush()
    fp.write("\n  ]")
    fp.flush()
    return count


def _build_export_parts(
    *,
    meta_db: str | None,
    instance_name: str | None,
    database_name: str | None,
    table_name: str | None,
    batch_size: int,
) -> tuple[str, list[Any], str, str, dict[str, Any]]:
    settings = get_settings()
    db_name = require_ident(meta_db or settings.starrocks_db or "ingestion_cdc", "meta_db")
    where, args = _filters_sql(
        instance_name=instance_name,
        database_name=database_name,
        table_name=table_name,
    )
    if type(batch_size) is not int or batch_size < 1:
        raise ValueError("batch_size must be a positive int")
    history_sql = _ordered_select(
        db_name, HISTORY_TABLE, _HISTORY_COLS, where,
        "instance_name, database_name, table_name, event_ts, event_id",
    )
    latest_sql = _ordered_select(
        db_name, LATEST_TABLE, _LATEST_COLS, where,
        "instance_name, database_name, table_name",
    )
    filters = dict(
        instance_name=instance_name,
        database_name=database_name,
        table_name=table_name,
    )
    return db_name, args, history_sql, latest_sql, filters


def _iter_history_rows(
    history_sql: str,
    args: list[Any],
    *,
    batch_size: int,
    on_row: Callable[[dict[str, Any]], None] | None = None,
) -> Iterator[dict[str, Any]]:
    for batch in _iter_raw_batches(history_sql, args, batch_size=batch_size):
        for raw in batch:
            row = _history_row(raw)
            if on_row is not None:
                on_row(row)
            yield row


def _iter_latest_rows(
    latest_sql: str,
    args: list[Any],
    *,
    batch_size: int,
    history_by_event: dict[str, dict[str, Any]],
    warnings: list[dict[str, Any]],
) -> Iterator[dict[str, Any]]:
    for batch in _iter_raw_batches(latest_sql, args, batch_size=batch_size):
        for raw in batch:
            event_id = raw.get("event_id")
            had_event_id = isinstance(event_id, str) and bool(event_id)
            history_hit = had_event_id and event_id in history_by_event
            row = _latest_row(raw, history_by_event)
            reason = _latest_warn(row, had_event_id=had_event_id, history_hit=history_hit)
            if reason:
                warnings.append(dict(
                    key=(row["instance_name"], row["database_name"], row["table_name"]),
                    event_id=event_id if had_event_id else None,
                    reason=reason,
                ))
            yield row


def export_legacy_starrocks_metadata_to_path(
    output: Path,
    *,
    meta_db: str | None = None,
    instance_name: str | None = None,
    database_name: str | None = None,
    table_name: str | None = None,
    batch_size: int = DEFAULT_EXPORT_BATCH_SIZE,
) -> dict[str, Any]:
    """Stream reviewed import JSON to ``output``; return export_report only.

    Only history/latest are read from StarRocks. ``registry`` is always written
    as an empty array (not queried); cutover does not backfill success from it.
    event_id -> source coordinates are retained while writing history so latest
    can recover binlog positions without buffering every history payload.
    """
    db_name, args, history_sql, latest_sql, filters = _build_export_parts(
        meta_db=meta_db,
        instance_name=instance_name,
        database_name=database_name,
        table_name=table_name,
        batch_size=batch_size,
    )
    history_by_event: dict[str, dict[str, Any]] = {}
    warnings: list[dict[str, Any]] = []

    def _index_history(row: dict[str, Any]) -> None:
        event_id = row.get("event_id")
        if isinstance(event_id, str) and event_id:
            history_by_event[event_id] = dict(
                source_file=row.get("source_file"),
                source_pos=row.get("source_pos"),
            )

    output = Path(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    tmp = output.with_suffix(output.suffix + ".tmp")
    try:
        with tmp.open("w", encoding="utf-8", newline="\n") as fp:
            fp.write("{\n")
            history_count = _write_json_array(
                fp,
                name="history",
                rows=_iter_history_rows(
                    history_sql, args, batch_size=batch_size, on_row=_index_history,
                ),
                first_section=True,
            )
            latest_count = _write_json_array(
                fp,
                name="latest",
                rows=_iter_latest_rows(
                    latest_sql, args, batch_size=batch_size,
                    history_by_event=history_by_event, warnings=warnings,
                ),
                first_section=False,
            )
            _write_json_array(fp, name="registry", rows=iter(()), first_section=False)
            fp.write("\n}\n")
            fp.flush()
        tmp.replace(output)
    except Exception:
        if tmp.exists():
            tmp.unlink(missing_ok=True)
        raise
    return dict(
        meta_db=db_name,
        history_count=history_count,
        latest_count=latest_count,
        registry_count=0,
        latest_warnings=warnings,
        filters=filters,
        output=str(output.resolve()),
    )


def export_legacy_starrocks_metadata(
    *,
    meta_db: str | None = None,
    instance_name: str | None = None,
    database_name: str | None = None,
    table_name: str | None = None,
    batch_size: int = DEFAULT_EXPORT_BATCH_SIZE,
) -> dict[str, Any]:
    """Read StarRocks mysql_schema_history / mysql_schema_latest into import JSON.

    Batched StarRocks reads; still accumulates the full payload in memory.
    Prefer ``export_legacy_starrocks_metadata_to_path`` for large cutovers.
    Does not query cdc_column_registry; registry is always [].
    """
    db_name, args, history_sql, latest_sql, filters = _build_export_parts(
        meta_db=meta_db,
        instance_name=instance_name,
        database_name=database_name,
        table_name=table_name,
        batch_size=batch_size,
    )
    history_by_event: dict[str, dict[str, Any]] = {}
    warnings: list[dict[str, Any]] = []

    def _index_history(row: dict[str, Any]) -> None:
        event_id = row.get("event_id")
        if isinstance(event_id, str) and event_id:
            history_by_event[event_id] = dict(
                source_file=row.get("source_file"),
                source_pos=row.get("source_pos"),
            )

    history = list(_iter_history_rows(
        history_sql, args, batch_size=batch_size, on_row=_index_history,
    ))
    latest = list(_iter_latest_rows(
        latest_sql, args, batch_size=batch_size,
        history_by_event=history_by_event, warnings=warnings,
    ))
    return dict(
        history=history,
        latest=latest,
        registry=[],
        export_report=dict(
            meta_db=db_name,
            history_count=len(history),
            latest_count=len(latest),
            registry_count=0,
            latest_warnings=warnings,
            filters=filters,
        ),
    )


# Back-compat alias used by earlier cutover draft naming.
export_metadata = export_legacy_starrocks_metadata
