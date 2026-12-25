"""Idempotent import of explicitly exported legacy rows; no warehouse writes."""
from __future__ import annotations

import json
from copy import deepcopy
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Iterator, Mapping

from app.models import CdcSchemaHistory, CdcSchemaLatest
from app.services.schema_metadata import (
    SourceSchemaEvent,
    _insert_or_existing,
    _same_snapshot,
    _snapshot_values,
    _validate_event,
    compare_source_positions,
    utc_millis,
)

DEFAULT_IMPORT_COMMIT_EVERY = 500
DEFAULT_IMPORT_PROGRESS_EVERY = 100
_SESSION_CLEAR_EVERY = 200
_READ_CHUNK_SIZE = 256 * 1024


def timestamp(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        return utc_millis(value)
    return utc_millis(datetime.fromisoformat(value.replace("Z", "+00:00")))


def event(row):
    return SourceSchemaEvent(row["event_id"], row["instance_name"], row["database_name"],
        row["table_name"], timestamp(row["event_ts"]), row["ddl_type"],
        deepcopy(row.get("columns_json")), deepcopy(row.get("primary_keys")),
        row.get("table_comment"), row.get("ddl_sql"), row.get("source_file"), row.get("source_pos"))


class _StreamBuffer:
    """Incremental UTF-8 text buffer for top-level reviewed-export parsing."""

    def __init__(self, fp):
        self._fp = fp
        self.buf = ""

    def ensure(self, n: int = 1) -> bool:
        while len(self.buf) < n:
            chunk = self._fp.read(_READ_CHUNK_SIZE)
            if not chunk:
                return False
            self.buf += chunk
        return True

    def skip_ws(self) -> None:
        while True:
            if not self.ensure(1):
                return
            if not self.buf[0].isspace():
                return
            self.buf = self.buf[1:]

    def expect(self, ch: str) -> None:
        self.skip_ws()
        if not self.ensure(1) or self.buf[0] != ch:
            raise ValueError(f"invalid export JSON: expected {ch!r}")
        self.buf = self.buf[1:]

    def peek(self) -> str | None:
        self.skip_ws()
        if not self.ensure(1):
            return None
        return self.buf[0]

    def read_string(self) -> str:
        self.skip_ws()
        if not self.ensure(1) or self.buf[0] != '"':
            raise ValueError("invalid export JSON: expected string")
        self.buf = self.buf[1:]
        out: list[str] = []
        while True:
            if not self.ensure(1):
                raise ValueError("invalid export JSON: unterminated string")
            ch = self.buf[0]
            self.buf = self.buf[1:]
            if ch == '"':
                return "".join(out)
            if ch == "\\":
                if not self.ensure(1):
                    raise ValueError("invalid export JSON: unterminated escape")
                esc = self.buf[0]
                self.buf = self.buf[1:]
                if esc == "u":
                    if not self.ensure(4):
                        raise ValueError("invalid export JSON: bad unicode escape")
                    out.append(chr(int(self.buf[:4], 16)))
                    self.buf = self.buf[4:]
                else:
                    out.append({
                        '"': '"', "\\": "\\", "/": "/", "b": "\b",
                        "f": "\f", "n": "\n", "r": "\r", "t": "\t",
                    }.get(esc, esc))
            else:
                out.append(ch)

    def raw_decode_value(self) -> Any:
        decoder = json.JSONDecoder()
        while True:
            self.skip_ws()
            try:
                value, end = decoder.raw_decode(self.buf)
                self.buf = self.buf[end:]
                return value
            except json.JSONDecodeError:
                chunk = self._fp.read(_READ_CHUNK_SIZE)
                if not chunk:
                    raise ValueError("invalid export JSON: truncated value") from None
                self.buf += chunk


def iter_reviewed_export_rows(path: Path) -> Iterator[tuple[str, Any]]:
    """Yield ``(section, row)`` for history/latest/registry without loading the file.

    Accepts the reviewed export object shape written by the streaming exporter.
    Unknown top-level keys are skipped. Non-array values for known sections raise.
    """
    path = Path(path)
    with path.open("r", encoding="utf-8") as fp:
        stream = _StreamBuffer(fp)
        stream.expect("{")
        first_key = True
        while True:
            ch = stream.peek()
            if ch is None:
                raise ValueError("invalid export JSON: unexpected EOF")
            if ch == "}":
                stream.buf = stream.buf[1:]
                return
            if not first_key:
                stream.expect(",")
            first_key = False
            key = stream.read_string()
            stream.expect(":")
            if key in ("history", "latest", "registry"):
                stream.expect("[")
                first_item = True
                while True:
                    item_ch = stream.peek()
                    if item_ch is None:
                        raise ValueError(f"invalid export JSON: truncated {key}")
                    if item_ch == "]":
                        stream.buf = stream.buf[1:]
                        break
                    if not first_item:
                        stream.expect(",")
                    first_item = False
                    yield key, stream.raw_decode_value()
            else:
                stream.raw_decode_value()


def load_export(path: Path) -> dict[str, list[Any]]:
    """Load reviewed export into memory (tests / small files)."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError("export must be an object with history/latest arrays")
    return data


def _import_history_row(db, row, report, now) -> None:
    item = event(row)
    _validate_event(item)
    audit = {key: deepcopy(row.get(key)) for key in
             ("schema_evolved", "schema_evolved_at", "schema_evolve_note", "comment_synced",
              "comment_synced_at", "comment_sync_note") if key in row}
    for key in ("schema_evolved_at", "comment_synced_at"):
        if key in audit:
            audit[key] = timestamp(audit[key])
    for key in ("schema_evolved", "comment_synced"):
        if key in audit and audit[key] not in (0, 1, False, True):
            raise ValueError("invalid legacy audit flag")
    values = dict(**_snapshot_values(item), event_id=item.event_id, ddl_type=item.ddl_type.upper(),
                  ddl_sql=item.ddl_sql, ingested_at=timestamp(row.get("ingested_at")) or now, **audit)
    existing, created = _insert_or_existing(db, CdcSchemaHistory, item.event_id, values)
    if not created:
        if (not _same_snapshot(existing, item) or existing.event_ts != item.event_ts
                or existing.ddl_type != item.ddl_type.upper() or existing.ddl_sql != item.ddl_sql
                or existing.source_file != item.source_file or existing.source_pos != item.source_pos
                or (existing.instance_name, existing.database_name, existing.table_name) != item.key):
            raise ValueError("legacy event conflicts with retained history")
        # Never overwrite audit written by the new runtime on repeated import.
    report["history_inserted" if created else "history_existing"] += 1


def _import_latest_row(db, row, report, now) -> None:
    # Legacy latest has no trustworthy coordinate in many deployments. The
    # exporter/operator must supply recovered source coordinates explicitly.
    item = event(dict(row, event_id=row.get("event_id") or "import-snapshot",
                      ddl_type=row.get("ddl_type") or "ALTER"))
    _validate_event(item)
    if not item.valid_snapshot or compare_source_positions(item.source_file, item.source_pos,
                                                           item.source_file, item.source_pos) != 0:
        report["latest_skipped"].append(dict(key=item.key, reason="invalid_snapshot_or_unreliable_coordinates"))
        return
    values = dict(**_snapshot_values(item), version=1, updated_at=now)
    existing, created = _insert_or_existing(db, CdcSchemaLatest, item.key, values)
    if not created and (not _same_snapshot(existing, item) or existing.source_file != item.source_file
                        or existing.source_pos != item.source_pos):
        raise ValueError("import cannot overwrite an existing source snapshot")
    report["latest_inserted" if created else "latest_existing"] += 1


def _empty_report() -> dict[str, Any]:
    return dict(
        history_inserted=0,
        history_existing=0,
        latest_inserted=0,
        latest_existing=0,
        latest_skipped=[],
        registry_reference_only=0,
        batches_committed=0,
        commit_every=None,
    )


def _iter_import_rows(export) -> Iterator[tuple[str, Any]]:
    if isinstance(export, (str, Path)):
        yield from iter_reviewed_export_rows(Path(export))
        return
    if not isinstance(export, Mapping):
        raise ValueError("export must be an object with history/latest arrays")
    for row in export.get("history", []):
        yield "history", row
    for row in export.get("latest", []):
        yield "latest", row
    for row in export.get("registry", []):
        yield "registry", row


def import_export(
    db,
    export,
    *,
    now=None,
    commit_every: int | None = None,
    progress_every: int | None = None,
    on_progress: Callable[[int], None] | None = None,
):
    """Import reviewed history/latest; registry is counted only.

    ``export`` may be a mapping or a Path/str to reviewed JSON (streamed).

    ``commit_every=None`` (default): caller owns the transaction; only flush /
    expunge for session memory. Used by dry-run and unit tests.

    ``commit_every=N``: commit after every N history/latest rows (and a final
    partial batch). Earlier batches stay durable if a later row fails; re-run is
    idempotent. Do not wrap this mode in an outer ``db.begin()`` / single-txn
    helper.

    ``on_progress`` is called with the processed history/latest count every
    ``progress_every`` rows and once more at the end when any rows were seen.
    """
    if commit_every is not None and (type(commit_every) is not int or commit_every < 1):
        raise ValueError("commit_every must be a positive int")
    if progress_every is not None and (type(progress_every) is not int or progress_every < 1):
        raise ValueError("progress_every must be a positive int")
    if on_progress is not None and progress_every is None:
        progress_every = DEFAULT_IMPORT_PROGRESS_EVERY
    now = utc_millis(now)
    report = _empty_report()
    report["commit_every"] = commit_every
    pending = 0
    processed = 0
    last_progress = 0

    def emit_progress(*, force: bool = False) -> None:
        nonlocal last_progress
        if on_progress is None or not processed:
            return
        if force:
            if processed != last_progress:
                on_progress(processed)
                last_progress = processed
            return
        if progress_every is not None and processed - last_progress >= progress_every:
            on_progress(processed)
            last_progress = processed

    def after_mutable_row() -> None:
        nonlocal pending, processed
        pending += 1
        processed += 1
        emit_progress()
        if commit_every is not None:
            if pending >= commit_every:
                db.commit()
                report["batches_committed"] += 1
                db.expunge_all()
                pending = 0
            return
        if pending % _SESSION_CLEAR_EVERY == 0:
            db.flush()
            db.expunge_all()

    try:
        for section, row in _iter_import_rows(export):
            if section == "history":
                _import_history_row(db, row, report, now)
                after_mutable_row()
            elif section == "latest":
                _import_latest_row(db, row, report, now)
                after_mutable_row()
            elif section == "registry":
                report["registry_reference_only"] += 1
        db.flush()
        if commit_every is not None and pending:
            db.commit()
            report["batches_committed"] += 1
            db.expunge_all()
            pending = 0
        emit_progress(force=True)
    except Exception:
        if commit_every is not None and pending:
            db.rollback()
        raise
    return report
