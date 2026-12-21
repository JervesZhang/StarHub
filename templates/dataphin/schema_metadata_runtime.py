"""Portable MySQL consumer. Bundled into each Dataphin template; no app import.

Only short metadata transactions are retried. Physical DDL is always outside
those transactions. MySQL is the only schema metadata authority.
"""
import json
import logging
import re
import time
from copy import deepcopy
from types import SimpleNamespace
from typing import Any
import pymysql

# The portable publisher supplies the backend work contract as a namespace.
EvolutionWork = SimpleNamespace
LOG = logging.getLogger(__name__)




def decode(value):
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8")
    return json.loads(value) if isinstance(value, str) else value


def normalize(row):
    row = dict(row)
    for key in ("columns_json", "primary_keys", "evolved_columns_json",
                "evolved_primary_keys", "target_columns_json", "pk_columns", "track_columns",
                "schema_evolve_note", "comment_sync_note"):
        if key in row:
            row[key] = decode(row[key])
    return row


def connect(cfg, cursorclass=pymysql.cursors.DictCursor):
    return pymysql.connect(host=cfg.mysql_host, port=cfg.mysql_port, user=cfg.mysql_user,
                           password=cfg.mysql_password, database=cfg.mysql_db,
                           charset="utf8mb4", autocommit=False,
                           init_command="SET SESSION time_zone = '+00:00'",
                           cursorclass=cursorclass)


def transaction(cfg, operation):
    for attempt in range(3):
        conn = connect(cfg)
        try:
            with conn.cursor() as cur:
                result = operation(cur)
            conn.commit()
            return result
        except pymysql.OperationalError as exc:
            conn.rollback()
            if exc.args[0] not in {1205, 1213} or attempt == 2:
                raise
            time.sleep(0.05 * 2 ** attempt)
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()


_SCOPE = """
    FROM cdc_table t
    JOIN cdc_schema s ON s.instance_name=t.instance_name AND s.schema_name=t.schema_name
    JOIN cdc_instance i ON i.name=t.instance_name
    WHERE t.instance_name=%s AND t.schema_name=%s AND t.table_name=%s
      AND t.enabled=1 AND t.deleted_at IS NULL
      AND s.enabled=1 AND s.deleted_at IS NULL AND i.deleted_at IS NULL
"""


def read_source(cur, cfg, table, lock=False):
    suffix = " FOR UPDATE" if lock else ""
    cur.execute("SELECT t.* " + _SCOPE + suffix, (cfg.instance_name, cfg.src_schema, table))
    config = cur.fetchone()
    if config is None:
        raise ValueError("source is not in effective enabled scope: " + table)
    cur.execute("SELECT * FROM cdc_schema_latest WHERE instance_name=%s AND database_name=%s "
                "AND table_name=%s" + suffix, (cfg.instance_name, cfg.src_schema, table))
    latest = cur.fetchone()
    if latest is None:
        raise ValueError("complete source snapshot missing: " + table)
    return normalize(config), normalize(latest)


def ready(config, latest):
    row = SimpleNamespace(**config)
    return (config["evolved_version"] == latest["version"] and _complete_success(row)
            and config["evolved_columns_json"] == latest["columns_json"]
            and config["evolved_primary_keys"] == latest["primary_keys"]
            and config["evolved_table_comment"] == latest["table_comment"])


def read_mode(cur, cfg, table, mode, lock=False):
    cur.execute("SELECT * FROM cdc_dwd_table WHERE src_instance=%s AND src_schema=%s "
                "AND src_table=%s AND table_mode=%s AND enabled=1 AND deleted_at IS NULL"
                + (" FOR UPDATE" if lock else ""), (cfg.instance_name, cfg.src_schema, table, mode))
    row = cur.fetchone()
    if row is None or mode not in ("cur", "chain", "hi", "di", "hf", "df"):
        raise ValueError("warehouse mode is not enabled")
    return normalize(row)


def mode_ready(mode, binlog, latest):
    return (ready(binlog, latest) and mode["evolved_version"] == binlog["evolved_version"]
            and _complete_success(SimpleNamespace(**mode))
            and all(mode[k] == binlog[k] for k in
                    ("evolved_columns_json", "evolved_primary_keys", "evolved_table_comment"))
            and _known_target_semantics_match(mode["target_columns_json"], binlog["target_columns_json"]))


def read_load(cur, cfg, table, mode=None, lock=False):
    binlog, latest = read_source(cur, cfg, table, lock=lock)
    if not ready(binlog, latest):
        raise ValueError("binlog schema is not aligned: " + table)
    if mode is None:
        return binlog, binlog
    row = read_mode(cur, cfg, table, mode, lock=lock)
    if not mode_ready(row, binlog, latest):
        raise ValueError("warehouse schema is not aligned: " + table + "." + mode)
    return binlog, row


def load_success(cfg, table, mode=None):
    bound = getattr(cfg, "_schema_metadata_load_snapshot", {})
    if (table, mode) in bound:
        return deepcopy(bound[(table, mode)])
    return transaction(cfg, lambda cur: read_load(cur, cfg, table, mode)[1])


def source_columns(cfg, table):
    """Includes retained/deleted columns with LAST KNOWN source semantics."""
    row = load_success(cfg, table)
    return [dict(name=c["column_name"], typeName=c["source_type"], position=n + 1,
                 comment=c["column_comment"]) for n, c in enumerate(row["target_columns_json"])]


def columns(cfg, table, mode=None):
    return [c["column_name"] for c in load_success(cfg, table, mode)["target_columns_json"]]


def capture(cfg, table, mode=None):
    def operation(cur):
        binlog, latest = read_source(cur, cfg, table)
        if mode is None:
            config, upstream = binlog, latest
        else:
            if not ready(binlog, latest):
                raise ValueError("binlog upstream is not aligned")
            config = read_mode(cur, cfg, table, mode)
            upstream = dict(version=binlog["evolved_version"], table_comment=binlog["evolved_table_comment"],
                            primary_keys=binlog["evolved_primary_keys"], columns_json=binlog["evolved_columns_json"])
        if (not isinstance(upstream["table_comment"], str) or not valid_source_columns(upstream["columns_json"])
                or not valid_primary_keys(upstream["primary_keys"], upstream["columns_json"])):
            raise ValueError("invalid/unknown source snapshot")
        ids, notes = [], []
        if mode is None:
            cur.execute("SELECT * FROM cdc_schema_history WHERE instance_name=%s AND database_name=%s "
                        "AND table_name=%s AND (schema_evolved=0 OR comment_synced=0)",
                        (cfg.instance_name, cfg.src_schema, table))
            for raw in cur.fetchall():
                row = normalize(raw)
                if relation(row, latest) is not None:
                    ids.append(row["id"])
                    for flag, key in (("schema_evolved", "schema_evolve_note"),
                                      ("comment_synced", "comment_sync_note")):
                        note = row.get(key)
                        if not row[flag] and note is not None and note not in notes:
                            notes.append(note)
        return dict(config=deepcopy(config), upstream=deepcopy(upstream), table=table, mode=mode,
                    history_ids=ids, history_notes=notes, upstream_targets=deepcopy(binlog["target_columns_json"]))
    return transaction(cfg, operation)


def relation(history, latest):
    if (not valid_source_event_type(history["ddl_type"], history.get("ddl_sql"))
            or not valid_source_columns(history["columns_json"])
            or not valid_primary_keys(history["primary_keys"], history["columns_json"])):
        return None
    order = compare_source_positions(history["source_file"], history["source_pos"],
                                     latest["source_file"], latest["source_pos"])
    if order == 0:
        return "applied_latest" if all(history[k] == latest[k] for k in
                                       ("columns_json", "primary_keys", "table_comment")) else None
    return "covered_by_latest" if order is not None and order < 0 else None


def publish(cfg, work, targets, *, comment_result=None):
    def operation(cur):
        binlog, latest = read_source(cur, cfg, work["table"], lock=True)
        mode = work["mode"]
        config = binlog if mode is None else read_mode(cur, cfg, work["table"], mode, lock=True)
        upstream = latest if mode is None else dict(version=binlog["evolved_version"],
            columns_json=binlog["evolved_columns_json"], primary_keys=binlog["evolved_primary_keys"],
            table_comment=binlog["evolved_table_comment"])
        if (config["id"] != work["config"]["id"]
                or any(upstream[k] != work["upstream"][k] for k in
                       ("version", "columns_json", "primary_keys", "table_comment"))
                or config["evolved_version"] > upstream["version"]):
            raise ValueError("captured source changed; refuse publication")
        if mode is not None and (not ready(binlog, latest)
                or config["business_db"] != work["config"]["business_db"]
                or config["pk_columns"] != work["config"]["pk_columns"]
                or binlog["target_columns_json"] != work["upstream_targets"]):
            raise ValueError("captured target/upstream changed; refuse publication")
        _publication_values(SimpleNamespace(**upstream), targets, structure_verified=True,
                            comments_verified=bool(comment_result and comment_result["verified"]),
                            previous_targets=config["target_columns_json"],
                            upstream_targets=work["upstream_targets"] if mode else None)
        name = "cdc_table" if mode is None else "cdc_dwd_table"
        cur.execute("UPDATE " + name + " SET evolved_version=%s,evolved_table_comment=%s,"
                    "evolved_primary_keys=%s,evolved_columns_json=%s,target_columns_json=%s,"
                    + ("last_evolved_at=UTC_TIMESTAMP(3)," if mode else "")
                    + "updated_at=updated_at WHERE id=%s", (upstream["version"], upstream["table_comment"],
                      json.dumps(upstream["primary_keys"]), json.dumps(upstream["columns_json"]),
                      json.dumps(targets), config["id"]))
        for history_id in work["history_ids"]:
            cur.execute("SELECT * FROM cdc_schema_history WHERE id=%s FOR UPDATE", (history_id,))
            raw = cur.fetchone()
            if raw is None:
                continue
            history = normalize(raw)
            if (history["instance_name"], history["database_name"], history["table_name"]) != (
                    cfg.instance_name, cfg.src_schema, work["table"]):
                raise ValueError("history source changed")
            status = relation(history, latest)
            if status is None:
                raise ValueError("history cannot be attributed to captured version")
            note = json.dumps(dict(status=status, applied_version=upstream["version"]))
            cur.execute("UPDATE cdc_schema_history SET schema_evolved=1,"
                        "schema_evolved_at=UTC_TIMESTAMP(3),schema_evolve_note=%s WHERE id=%s",
                        (note, history_id))
            # Audit-only publication has no new physical comment evidence. Keep
            # the previous outcome rather than falsely marking it synchronized.
            if comment_result is not None:
                verified = bool(comment_result["verified"])
                comment_note = json.dumps(dict(status=status if verified else "not_synced",
                    applied_version=upstream["version"], errors=comment_result["errors"]))
                cur.execute("UPDATE cdc_schema_history SET comment_synced=%s,"
                            "comment_synced_at=CASE WHEN %s=1 THEN UTC_TIMESTAMP(3) ELSE NULL END,"
                            "comment_sync_note=%s WHERE id=%s",
                            (int(verified), int(verified), comment_note, history_id))
    return transaction(cfg, operation)


def sync_comments(sr, cfg, db, physical, columns, table_comment, wait):
    """Best-effort table-comment sync only; never fail schema/load gates.

    Pure column-comment ALTER (MODIFY COLUMN ... COMMENT without a type change)
    is unsupported on current StarRocks and skipped here. Column comments still
    ride along CREATE / ADD COLUMN / type-widen MODIFY elsewhere. Table COMMENT =
    remains best-effort.
    """
    errors = []
    def attempt(label, operation):
        try:
            return operation()
        except Exception as exc:
            message = f"{db}.{physical} {label}: {exc}"
            errors.append(message[:2000])
            LOG.warning("comment sync skip: %s", message)
            return None

    q = lambda name: chr(96) + name.replace(chr(96), chr(96) * 2) + chr(96)
    esc = lambda value: value.replace("\\", "\\\\").replace("'", "\\'")
    fqn = q(db) + "." + q(physical)
    def change(sql):
        sr.execute(sql)
        wait()
    def table_change():
        if not isinstance(table_comment, str):
            raise ValueError("unknown table comment")
        if sr.get_table_comment(db, physical) != table_comment:
            change("ALTER TABLE " + fqn + " COMMENT = '" + esc(table_comment) + "'")
    attempt("table comment", table_change)
    # columns 参数保留以兼容调用方；列注释 MODIFY 暂不实现。
    _ = columns
    def verify_table():
        if sr.get_table_comment(db, physical) != table_comment:
            raise ValueError("target table comment not synchronized")
    attempt("verify table comment", verify_table)
    return dict(verified=not errors, errors=errors)


def same_structure(left, right):
    """Comment drift between business/dev targets is audit-only."""
    return ([{k: v for k, v in c.items() if k != "column_comment"} for c in left]
            == [{k: v for k, v in c.items() if k != "column_comment"} for c in right])


def _canonical_physical_type(raw):
    """Normalize StarRocks information_schema types before compatibility checks.

    Keep in sync with cdc_schema_registry_audit.normalize_type_for_compare:
    - LARGEINT may appear as BIGINT(20) UNSIGNED / BIGINT UNSIGNED
    - integer display widths are not semantic
    - STRING ≡ VARCHAR(65533); BOOL ≡ BOOLEAN
    Do not promote other unsigned integer spellings; those are not confirmed aliases.
    """
    value = re.sub(r"\s+", "", (raw or "").upper())
    if re.fullmatch(r"BIGINT(?:\(20\))?UNSIGNED", value):
        return "LARGEINT"
    value = re.sub(
        r"^(TINYINT|SMALLINT|INT|INTEGER|BIGINT|LARGEINT)\(\d+\)$",
        r"\1",
        value,
    )
    if value in ("STRING", "VARCHAR(65533)"):
        return "STRING"
    if value in ("BOOL", "BOOLEAN"):
        return "BOOLEAN"
    return value


def physical_targets(sr, db, physical, source_columns, previous, map_type, compatible, table_comment,
                     retained_source_types=None, exclude_columns=()):
    """Verify physical structure; comment reads/drift are non-blocking."""
    excluded = {name.casefold() for name in exclude_columns}
    types = [(n, t) for n, t in sr.list_column_types(db, physical)
             if not n.startswith("__") and n.casefold() not in excluded]
    try:
        comments = {n.casefold(): c for n, c in sr.list_column_comments(db, physical).items()
                    if isinstance(c, str)}
    except Exception as exc:
        LOG.warning("read physical comments skip %s.%s: %s", db, physical, exc)
        comments = {}
    source = {c["name"].casefold(): c for c in source_columns}
    known = {c["column_name"].casefold(): c for c in (previous or [])}
    if not source.keys() <= {n.casefold() for n, _ in types}:
        raise ValueError("target missing source business columns")
    try:
        if sr.get_table_comment(db, physical) != table_comment:
            LOG.warning("physical table comment differs %s.%s", db, physical)
    except Exception as exc:
        LOG.warning("read physical table comment skip %s.%s: %s", db, physical, exc)
    result = []
    for name, target_type in types:
        column = source.get(name.casefold())
        old = known.get(name.casefold())
        canonical = _canonical_physical_type(target_type)
        if column is not None:
            if not compatible(map_type(column), canonical):
                raise ValueError("target type is not compatible: " + name)
            if comments.get(name.casefold()) != (column.get("comment") or ""):
                LOG.warning("physical column comment differs %s.%s.%s", db, physical, name)
            source_type = column.get("typeName") or column.get("typeExpression")
        elif old is not None:
            source_type = old["source_type"]
        elif name.casefold() in (retained_source_types or {}):
            source_type = retained_source_types[name.casefold()]
        else:
            raise ValueError("unknown retained column source semantics: " + name)
        if old is not None and not compatible(old["target_type"], canonical):
            raise ValueError("target narrows previous successful type: " + name)
        result.append(dict(column_name=name, target_type=canonical, source_type=source_type,
                           # Preserve the last recorded label when its physical
                           # comment is unavailable; never invent sync success.
                           column_comment=comments.get(name.casefold(), (old or {}).get("column_comment", ""))))
    if not valid_target_columns(result):
        raise ValueError("incomplete physical target snapshot")
    return result


def record_failure(cfg, work, error):
    """Audited attempt only, never changes versions/previous successful state."""
    if work is None or work["mode"] is not None:
        return
    def operation(cur):
        config, latest = read_source(cur, cfg, work["table"], lock=True)
        if any(latest[k] != work["upstream"][k] for k in
               ("version", "columns_json", "primary_keys", "table_comment")):
            return
        details = dict(status="failed", attempted_version=latest["version"], errors=[str(error)[:2000]])
        job = getattr(error, "schema_change_job", None)
        if job is not None:
            details["schema_change_job"] = job
        for history_id in work["history_ids"]:
            cur.execute("SELECT * FROM cdc_schema_history WHERE id=%s FOR UPDATE", (history_id,))
            raw = cur.fetchone()
            if raw is None:
                continue
            history = normalize(raw)
            if (history["instance_name"], history["database_name"], history["table_name"]) != (
                    cfg.instance_name, cfg.src_schema, work["table"]):
                raise ValueError("history does not belong to this attempted source")
            if relation(history, latest) is None:
                continue
            def failure_note(key):
                attempt = dict(details)
                previous_note = history.get(key)
                if job is None and previous_note:
                    # Invalid/ambiguous prior submissions remain blocking.
                    # Keep the original cause without growing a nested chain.
                    if isinstance(previous_note, dict):
                        previous_note = previous_note.get("retry_previous_note", previous_note)
                    attempt["retry_previous_note"] = previous_note
                return json.dumps(attempt)
            cur.execute("UPDATE cdc_schema_history SET "
                        "schema_evolve_note=CASE WHEN schema_evolved=0 THEN %s ELSE schema_evolve_note END,"
                        "comment_sync_note=CASE WHEN comment_synced=0 THEN %s ELSE comment_sync_note END WHERE id=%s",
                        (failure_note("schema_evolve_note"), failure_note("comment_sync_note"), history_id))
    return transaction(cfg, operation)


def bind_load(cfg, table, mode=None):
    from copy import copy
    scoped = copy(cfg)
    scoped._schema_metadata_load_snapshot = {}
    # Both layers are read in ONE snapshot, never assembled across transactions.
    binlog, success = transaction(cfg, lambda cur: read_load(cur, cfg, table, mode))
    scoped._schema_metadata_load_snapshot = {(table, None): binlog, (table, mode): success}
    return scoped, success


def same_success(current, success):
    keys = ("id", "evolved_version", "evolved_table_comment", "evolved_primary_keys",
            "evolved_columns_json", "target_columns_json", "business_db", "pk_columns")
    return all(current.get(key) == success.get(key) for key in keys)


def load_still_current(cfg, table, success, mode=None):
    return transaction(cfg, lambda cur: same_success(read_load(cur, cfg, table, mode)[1], success))


def persist_bound(cfg, results, write, conn=None, *, warehouse=False):
    """Lock/revalidate the bound schema and write the ledger in one short transaction.

    Borrowed non-autocommit transactions retain ownership in the caller. Normal
    template connections are autocommit: temporarily begin/commit and restore.
    Retry only complete owned metadata transactions, never physical load SQL.
    """
    if not results:
        return
    for attempt in range(3):
        connection = conn or connect(cfg, pymysql.cursors.Cursor)
        own = conn is None or connection.get_autocommit()
        try:
            if own:
                connection.begin()
            with connection.cursor(pymysql.cursors.DictCursor) as cur:
                # Consistent source -> latest -> mode lock order, sorted across tables.
                for result in sorted(results, key=lambda r: (r.table, getattr(r, "table_mode", ""))):
                    if result.status not in ("ok", "skipped"):
                        continue
                    mode = result.table_mode if warehouse else None
                    bound = getattr(result, "_schema_metadata_success", None)
                    try:
                        current = read_load(cur, cfg, result.table, mode, lock=True)[1]
                        if bound is None or not same_success(current, bound):
                            raise ValueError("schema changed or successful load snapshot missing")
                    except ValueError as exc:
                        result.status = "failed"
                        result.message = "metadata gate before persistence: " + str(exc)
                        result.clear_mode = ""
                        result.rows_hint = None
            write(connection)
            if own:
                connection.commit()
            return
        except pymysql.OperationalError as exc:
            if own:
                connection.rollback()
            if not own or exc.args[0] not in {1205, 1213} or attempt == 2:
                raise
            time.sleep(0.05 * 2 ** attempt)
        except Exception:
            if own:
                connection.rollback()
            raise
        finally:
            if conn is None:
                connection.close()


def recover_retained_types(cfg, work):
    """Bootstrap deleted-column semantics only from trusted coordinate snapshots.

    No inference from mapped StarRocks DATETIME, event time, id or registry type.
    Import retained history before first evolve if latest no longer has a column.
    Missing/conflicting evidence remains a hard failure in physical_targets.
    """
    def operation(cur):
        cur.execute("SELECT * FROM cdc_schema_history WHERE instance_name=%s AND database_name=%s "
                    "AND table_name=%s", (cfg.instance_name, cfg.src_schema, work["table"]))
        found = {}
        for raw in cur.fetchall():
            history = normalize(raw)
            if relation(history, work["upstream"]) is None:
                continue
            for column in history["columns_json"]:
                name = column["name"].casefold()
                source_type = column.get("typeName") or column.get("typeExpression")
                prior = found.get(name)
                if prior is not None:
                    order = compare_source_positions(history["source_file"], history["source_pos"],
                                                     prior[0], prior[1])
                    if order is None:
                        raise ValueError("incomparable retained source coordinates: " + name)
                    if order < 0:
                        continue
                    if order == 0 and source_type != prior[2]:
                        raise ValueError("conflicting retained source type: " + name)
                found[name] = (history["source_file"], history["source_pos"], source_type)
        return {name: position[2] for name, position in found.items()}
    return transaction(cfg, operation)
