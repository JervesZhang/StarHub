#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Dataphin debug-only audit for legacy MySQL TINYINT(1) -> ODS BOOLEAN.

Standalone copy of the read-only portion of cdc_schema_evolve_template.py.
Reads cdc_table, cdc_schema_latest and StarRocks ODS physical columns.
No DDL, DML, registry updates, or automatic repair is performed.
"""

from __future__ import annotations

import logging
import os
import re
import sys
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

import pymysql

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", stream=sys.stdout)
LOG = logging.getLogger("cdc_tinyint1_audit")
IDENT_RE = re.compile(r"^[A-Za-z0-9_]+$")
TINYINT1_REPAIR_MODE = "audit"  # This standalone task has no apply path.


def _is_unreplaced(value: str) -> bool:
    s = (value or "").strip()
    return len(s) >= 4 and s[:2] == "@@" and s[2] == "{" and s[-1] == "}"


def _resolve_param(name: str, placeholder_value: str, *, required: bool = True, default: str = "") -> str:
    """Use parsed Dataphin variables, with environment fallback for local debugging."""
    v = (placeholder_value or "").strip()
    if not _is_unreplaced(v):
        return v
    for key in (name, name.upper(), name.lower()):
        env_v = os.environ.get(key)
        if env_v is not None and str(env_v).strip():
            return str(env_v).strip()
    if not required:
        return default
    raise ValueError(
        f"模板变量未替换: {name}（当前值={placeholder_value!r}）。"
        "调试框填值后仍未替换时：先保存代码 → 右侧属性「参数配置」点解析 → 再调试；"
        f"或设置环境变量 {name}。"
    )


def _parse_port(name: str, raw: str, default: int) -> int:
    value = int(_resolve_param(name, raw, required=False, default=str(default)) or str(default))
    if not 1 <= value <= 65535:
        raise ValueError(f"illegal {name}: {value}")
    return value


def _check_ident(name: str, value: str) -> str:
    if not IDENT_RE.fullmatch(value):
        raise ValueError(f"illegal {name}: {value!r}")
    return value


@dataclass
class EnvConfig:
    instance_name: str
    src_schema: str
    src_tables: List[str]
    sr_host: str
    sr_port: int
    sr_user: str
    sr_password: str
    sr_db: str
    mysql_host: str
    mysql_port: int
    mysql_user: str
    mysql_password: str
    mysql_db: str

    @classmethod
    def from_env(cls) -> "EnvConfig":
        # Same parameter names and source-table discovery as cdc_schema_evolve.
        cfg = cls(
            instance_name=_check_ident("src_instance", _resolve_param("src_instance", """@@{src_instance}""")),
            src_schema=_check_ident("src_schema", _resolve_param("src_schema", """@@{src_schema}""")),
            src_tables=[],
            sr_host=_resolve_param("sr_host", """@@{sr_host}"""),
            sr_port=_parse_port("sr_port", """@@{sr_port}""", 9030),
            sr_user=_resolve_param("sr_user", """@@{sr_user}"""),
            sr_password=_resolve_param("sr_password", """@@{sr_password}""", required=False),
            sr_db=_check_ident("sr_db", _resolve_param("sr_db", """@@{sr_db}""")),
            mysql_host=_resolve_param("mysql_host", """@@{mysql_host}"""),
            mysql_port=_parse_port("mysql_port", """@@{mysql_port}""", 3306),
            mysql_user=_resolve_param("mysql_user", """@@{mysql_user}"""),
            mysql_password=_resolve_param("mysql_password", """@@{mysql_password}""", required=False),
            mysql_db=_check_ident("mysql_db", _resolve_param("mysql_db", """@@{mysql_db}""")),
        )
        cfg.src_tables = load_enabled_src_tables(cfg)
        for table in cfg.src_tables:
            _check_ident("table name", table)
        return cfg


def load_enabled_src_tables(cfg: EnvConfig) -> List[str]:
    """Same enabled/non-deleted cdc_table scope as the normal evolve task."""
    conn = pymysql.connect(
        host=cfg.mysql_host, port=cfg.mysql_port, user=cfg.mysql_user,
        password=cfg.mysql_password, database=cfg.mysql_db,
        charset="utf8mb4", autocommit=True, connect_timeout=15,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT t.table_name
                FROM cdc_table t
                INNER JOIN cdc_schema s
                  ON s.instance_name = t.instance_name
                 AND s.schema_name = t.schema_name
                 AND s.enabled = 1
                 AND s.deleted_at IS NULL
                INNER JOIN cdc_instance i
                  ON i.name = t.instance_name
                 AND i.deleted_at IS NULL
                WHERE t.instance_name = %s
                  AND t.schema_name = %s
                  AND t.enabled = 1
                  AND t.deleted_at IS NULL
                ORDER BY t.table_name
                """,
                (cfg.instance_name, cfg.src_schema),
            )
            rows = cur.fetchall()
    finally:
        conn.close()
    tables = [str(r[0]).strip() for r in rows if r and r[0]]
    LOG.info("src_tables from cdc_table count=%s", len(tables))
    return tables


def quote_ident(name: str) -> str:
    return f"`{name.replace('`', '``')}`"


def ods_table_name(cfg: EnvConfig, table: str) -> str:
    return f"ods_{cfg.src_schema}__{table}_{cfg.instance_name}_hi"


class StarRocksClient:
    """Deliberately SELECT/SHOW-only; no execute/DDL or registry write API."""
    def __init__(self, cfg: EnvConfig):
        self.conn = pymysql.connect(
            host=cfg.sr_host, port=cfg.sr_port, user=cfg.sr_user,
            password=cfg.sr_password, charset="utf8mb4", autocommit=True,
            connect_timeout=30, read_timeout=300, write_timeout=300,
        )

    def close(self) -> None:
        self.conn.close()

    def fetchall(self, sql: str, args: Optional[Sequence[Any]] = None) -> List[Dict[str, Any]]:
        with self.conn.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(sql, args)
            return list(cur.fetchall())

    def tables_exist(self, db: str, tables: Sequence[str]) -> Set[str]:
        if not tables:
            return set()
        want = {t.lower(): t for t in tables}
        rows = self.fetchall(f"SHOW TABLES FROM {quote_ident(_check_ident('sr_db', db))}")
        return {want[str(v).lower()] for row in rows for v in list(row.values())[:1]
                if v is not None and str(v).lower() in want}

    def list_column_types(self, db: str, table: str) -> List[Tuple[str, str]]:
        rows = self.fetchall(
            """SELECT column_name, column_type FROM information_schema.columns
               WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position""",
            (db, table),
        )
        return [(r["column_name"], r["column_type"] or "") for r in rows]


def _mysql_type_base(type_name: str) -> Tuple[str, bool]:
    """Same TINYINT/UNSIGNED recognition as cdc_schema_evolve."""
    tokens = (type_name or "").upper().replace(",", " ").split()
    head = tokens[0] if tokens else ""
    matched = re.match(r"^([A-Z]+)", head)
    return (matched.group(1) if matched else head), "UNSIGNED" in tokens


def _tinyint1_repair_target(col: Dict[str, Any]) -> Optional[str]:
    """Source declaration must be TINYINT(1), not an explicit BOOL/BOOLEAN alias."""
    raw = str(col.get("typeName") or "").strip()
    if _mysql_type_base(raw)[0] != "TINYINT":
        return None
    expression = str(col.get("typeExpression") or "").strip()
    if _mysql_type_base(expression)[0] in ("BOOL", "BOOLEAN"):
        return None
    match = re.match(r"^TINYINT\s*\(\s*(\d+)\s*\)", raw, re.IGNORECASE)
    expr_match = re.match(r"^TINYINT\s*\(\s*(\d+)\s*\)", expression, re.IGNORECASE)
    width = match.group(1) if match else (expr_match.group(1) if expr_match else col.get("length"))
    if str(width) != "1":
        return None
    unsigned = _mysql_type_base(raw)[1] or bool(re.search(r"\bUNSIGNED\b", expression, re.IGNORECASE))
    return "SMALLINT" if unsigned else "TINYINT"


def _is_physical_boolean(actual: str) -> bool:
    """SR 3.3.13 exposes BOOLEAN as tinyint(1), integer TINYINT as tinyint(4)."""
    return bool(re.fullmatch(r"\s*TINYINT\s*\(\s*1\s*\)\s*", actual, re.IGNORECASE)
                or re.fullmatch(r"\s*BOOL(?:EAN)?\s*", actual, re.IGNORECASE))


def audit_legacy_tinyint1(cfg: EnvConfig, sr: StarRocksClient) -> Dict[str, List[str]]:
    """Report only TINYINT(1) -> BOOLEAN mismatches, grouped by source table."""
    tables = cfg.src_tables
    snapshots = load_source_columns_batch(cfg, tables)
    missing_snapshots = set(tables) - set(snapshots)
    if missing_snapshots:
        raise RuntimeError(f"cdc_schema_latest missing tables: {sorted(missing_snapshots)}")
    candidate_cols = {
        table: [(str(col["name"]), col, desired)
                for col in snapshots[table]
                if (desired := _tinyint1_repair_target(col)) is not None]
        for table in tables
    }
    ods_names = {table: ods_table_name(cfg, table) for table in tables if candidate_cols[table]}
    for name in ods_names.values():
        _check_ident("ODS table name", name)
    existing = sr.tables_exist(cfg.sr_db, list(ods_names.values()))
    affected: Dict[str, List[str]] = {}
    missing_tables: List[str] = []
    missing_columns: List[str] = []
    checked = 0
    for table, ods_name in ods_names.items():
        if ods_name not in existing:
            missing_tables.append(f"{cfg.sr_db}.{ods_name}")
            LOG.warning("tinyint1 audit missing ODS table: %s.%s", cfg.sr_db, ods_name)
            continue
        physical = {name.lower(): typ for name, typ in sr.list_column_types(cfg.sr_db, ods_name)}
        for name, col, desired in candidate_cols[table]:
            checked += 1
            actual = physical.get(name.lower())
            if actual is None:
                missing_columns.append(f"{cfg.sr_db}.{ods_name}.{name}")
                LOG.warning("tinyint1 audit missing ODS column: %s.%s.%s", cfg.sr_db, ods_name, name)
            elif _is_physical_boolean(actual):
                affected.setdefault(table, []).append(name)
                LOG.warning(
                    "tinyint1 audit NEEDS_MANUAL_REBUILD source=%s.%s source_type=%s "
                    "target=%s.%s.%s physical_type=%s expected=%s",
                    table, name, col.get("typeExpression") or col.get("typeName"),
                    cfg.sr_db, ods_name, name, actual, desired,
                )
    for table, columns in affected.items():
        LOG.warning("tinyint1 audit affected table=%s.%s columns=%s", cfg.sr_db,
                    ods_names[table], ",".join(columns))
    LOG.info(
        "tinyint1 audit only: source_tables=%s tinyint1_columns=%s checked_columns=%s "
        "affected_tables=%s affected_columns=%s missing_tables=%s missing_columns=%s; no schema changed",
        len(tables), sum(map(len, candidate_cols.values())), checked,
        len(affected), sum(map(len, affected.values())), len(missing_tables), len(missing_columns),
    )
    LOG.info("tinyint1 audit affected source tables: %s", sorted(affected))
    if missing_tables or missing_columns:
        LOG.warning("tinyint1 audit incomplete: missing_tables=%s missing_columns=%s",
                    missing_tables, missing_columns)
    return affected


def main() -> int:
    sr: Optional[StarRocksClient] = None
    try:
        cfg = EnvConfig.from_env()
        LOG.info("start cdc_tinyint1_audit_%s schema=%s tables=%s mode=%s",
                 cfg.instance_name, cfg.src_schema, cfg.src_tables, TINYINT1_REPAIR_MODE)
        if not cfg.src_tables:
            LOG.warning("src_tables empty; nothing to audit")
            return 0
        sr = StarRocksClient(cfg)
        audit_legacy_tinyint1(cfg, sr)
        return 0
    except Exception:
        LOG.exception("cdc_tinyint1_audit aborted")
        return 1
    finally:
        if sr is not None:
            sr.close()


# BEGIN GENERATED SCHEMA METADATA RUNTIME
import types as _metadata_types
import sys as _metadata_sys
schema_metadata_runtime = _metadata_types.ModuleType(__name__ + '.schema_metadata_runtime')
_metadata_sys.modules[schema_metadata_runtime.__name__] = schema_metadata_runtime
exec(compile(r'''from __future__ import annotations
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

_FILE_RE = re.compile(r"^(.*?)([0-9]+)$")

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
''', '<bundled-schema-metadata>', 'exec'), schema_metadata_runtime.__dict__)
# END GENERATED SCHEMA METADATA RUNTIME

# BEGIN MYSQL METADATA CONSUMER


def load_source_columns_batch(cfg, tables):
    return {table: schema_metadata_runtime.source_columns(cfg, table) for table in tables}

# END MYSQL METADATA CONSUMER

if __name__ == "__main__":
    sys.exit(main())
