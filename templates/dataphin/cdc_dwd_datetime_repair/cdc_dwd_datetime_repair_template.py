#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Dataphin 一次性任务：cdc_dwd_datetime_repair_{instance}_{schema}

把已落地 DWD 中 MySQL DATETIME（无时区）墙钟从 CDC 偏置拉回业务时间。
不改 ODS / STG / Source。不转 TIMESTAMP、DATE、主键、dh/ds、拉链
eff_start_ts/eff_end_ts、__cdc_ts、__etl_ts（__etl_ts 仅在正式执行时刷新，防重跑）。

口径与 cdc_dwd_load DATETIME_SHIFT_HOURS 相同：默认 -8
（JDBC 2026-08-22 17:04:56 ← DWD 2026-08-23 01:04:56）。

必须用 before_etl_ts / before_hour_key 划界，避免把纠偏后的新小时再减一次。
默认 dry_run=true，只打印 SQL 与 COUNT。

依赖：pip pymysql
"""

from __future__ import annotations

import json
import logging
import os
import re
import sys
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, FrozenSet, List, Optional, Sequence

import pymysql

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
)
LOG = logging.getLogger("cdc_dwd_datetime_repair")

IDENT_RE = re.compile(r"^[A-Za-z0-9_]+$")
HOUR_KEY_RE = re.compile(r"^\d{10}$")
ETL_TS_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})$")
DWD_MODES = frozenset({"cur", "chain", "hi", "di", "hf", "df"})
DAY_MODES = frozenset({"di", "df"})
HOUR_MODES = frozenset({"hi", "hf"})
UNPARTITIONED = frozenset({"cur", "chain"})
DWD_TABLE_PREFIX = "ods_cdc"
DEFAULT_SHIFT_HOURS = -8
MAX_SHIFT_ABS_HOURS = 24
SQL_DEBUG_MAX = 2000
WAITING_TABLE_LOG_LIMIT = 20
_MYSQL_TYPE_HEAD_RE = re.compile(
    r"^([a-zA-Z]+)(?:\((\d+)(?:,\s*(\d+))?\))?",
    re.IGNORECASE,
)


def _is_unreplaced(value: str) -> bool:
    s = (value or "").strip()
    return len(s) >= 4 and s[:2] == "@@" and s[2] == "{" and s[-1] == "}"


def _env_fallback(name: str) -> Optional[str]:
    for key in (name, name.upper(), name.lower()):
        env_v = os.environ.get(key)
        if env_v is not None and str(env_v).strip():
            return str(env_v).strip()
    return None


def _resolve_param(
    name: str,
    placeholder_value: str,
    *,
    required: bool = True,
    default: str = "",
) -> str:
    v = (placeholder_value or "").strip()
    if not _is_unreplaced(v):
        return v
    env_v = _env_fallback(name)
    if env_v is not None:
        return env_v
    if not required:
        return default
    raise ValueError(
        f"模板变量未替换: {name}（当前值={placeholder_value!r}）。"
        f"或设置环境变量 {name}。"
    )


def parse_bool(raw: str, *, name: str, default: Optional[bool] = None) -> bool:
    s = _resolve_param(name, raw, required=default is None, default="")
    if not s:
        if default is not None:
            return default
        raise ValueError(f"模板变量未替换: {name}")
    s = s.lower()
    if s in ("true", "1", "yes", "y"):
        return True
    if s in ("false", "0", "no", "n"):
        return False
    if default is not None:
        return default
    raise ValueError(f"illegal bool {name}: {raw!r}")


def parse_int(raw: str, *, name: str, default: Optional[int] = None) -> int:
    s = _resolve_param(name, raw, required=default is None, default="")
    if not s:
        if default is not None:
            return default
        raise ValueError(f"模板变量未替换: {name}")
    try:
        return int(s)
    except ValueError as exc:
        raise ValueError(f"illegal int {name}: {raw!r}") from exc


def _parse_ident_list(raw: Any, *, field: str, allow_empty: bool) -> List[str]:
    if raw is None or raw == "":
        values: List[Any] = []
    elif isinstance(raw, list):
        values = raw
    elif isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValueError(f"illegal {field} JSON: {raw[:200]!r}") from exc
        if not isinstance(parsed, list):
            raise ValueError(f"{field} must be list")
        values = parsed
    else:
        raise ValueError(f"illegal {field} type: {type(raw).__name__}")
    out: List[str] = []
    seen = set()
    for item in values:
        name = str(item).strip()
        if not name:
            continue
        if not IDENT_RE.match(name):
            raise ValueError(f"illegal {field} ident: {name!r}")
        key = name.lower()
        if key in seen:
            continue
        seen.add(key)
        out.append(name)
    if not out and not allow_empty:
        raise ValueError(f"{field} is empty")
    return out


def _row_get(row: Optional[Dict[str, Any]], key: str) -> Any:
    if not row:
        return None
    if key in row:
        return row[key]
    for k, v in row.items():
        if str(k).lower() == key.lower():
            return v
    return None


def quote_ident(name: str) -> str:
    if not IDENT_RE.match(name):
        raise ValueError(f"illegal identifier: {name!r}")
    return f"`{name}`"


def quote_fqn(db: str, table: str) -> str:
    return f"{quote_ident(db)}.{quote_ident(table)}"


def _mysql_type_base(type_name: str) -> str:
    tokens = (type_name or "").upper().replace(",", " ").split()
    head = tokens[0] if tokens else ""
    matched = _MYSQL_TYPE_HEAD_RE.match(head)
    return (matched.group(1) if matched else head).upper()


def _is_mysql_datetime_type(type_name: str) -> bool:
    return _mysql_type_base(type_name) == "DATETIME"


def _column_mysql_type(item: Dict[str, Any]) -> str:
    return str(item.get("typeName") or "").strip() or str(
        item.get("typeExpression") or ""
    ).strip()


def parse_etl_ts(raw: str) -> Optional[str]:
    s = (raw or "").strip()
    if not s:
        return None
    matched = ETL_TS_RE.match(s)
    if not matched:
        raise ValueError(
            f"illegal before_etl_ts (expect yyyy-MM-dd HH:mm:ss): {raw!r}"
        )
    normalized = f"{matched.group(1)} {matched.group(2)}"
    try:
        datetime.strptime(normalized, "%Y-%m-%d %H:%M:%S")
    except ValueError as exc:
        raise ValueError(f"illegal before_etl_ts (invalid datetime): {raw!r}") from exc
    return normalized


def parse_hour_key(raw: str) -> Optional[str]:
    s = (raw or "").strip()
    if not s:
        return None
    if not HOUR_KEY_RE.match(s):
        raise ValueError(f"illegal before_hour_key (expect yyyyMMddHH): {raw!r}")
    datetime.strptime(s[:8], "%Y%m%d")
    hour = int(s[8:])
    if hour < 0 or hour > 23:
        raise ValueError(f"before_hour_key hour out of range: {raw!r}")
    return s


def shift_sql_expr(ident: str, hours: int) -> str:
    if hours < 0:
        return f"date_sub({ident}, INTERVAL {-hours} HOUR)"
    return f"date_add({ident}, INTERVAL {hours} HOUR)"


@dataclass
class EnvConfig:
    instance_name: str
    src_schema: str
    sr_host: str
    sr_port: int = 9030
    sr_user: str = "root"
    sr_password: str = ""
    sr_db: str = "ingestion_cdc"
    mysql_host: str = ""
    mysql_port: int = 3306
    mysql_user: str = ""
    mysql_password: str = ""
    mysql_db: str = "lute_cdc_metadata"
    datetime_shift_hours: int = DEFAULT_SHIFT_HOURS
    dry_run: bool = True
    force: bool = False
    before_etl_ts: Optional[str] = None
    before_hour_key: Optional[str] = None
    src_table_filter: Optional[str] = None
    continue_on_table_error: bool = False
    read_timeout_sec: int = 3600
    schema_latest_by_table: Dict[str, List[Any]] = field(default_factory=dict, repr=False)
    schema_latest_errors: Dict[str, str] = field(default_factory=dict, repr=False)

    @classmethod
    def from_env(cls) -> "EnvConfig":
        cfg = cls(
            instance_name=_resolve_param("src_instance", """@@{src_instance}"""),
            src_schema=_resolve_param("src_schema", """@@{src_schema}"""),
            sr_host=_resolve_param("sr_host", """@@{sr_host}"""),
            sr_port=parse_int("""@@{sr_port}""", name="sr_port", default=9030),
            sr_user=_resolve_param("sr_user", """@@{sr_user}"""),
            sr_password=_resolve_param(
                "sr_password", """@@{sr_password}""", required=False, default=""
            ),
            sr_db=_resolve_param("sr_db", """@@{sr_db}"""),
            mysql_host=_resolve_param("mysql_host", """@@{mysql_host}"""),
            mysql_port=parse_int("""@@{mysql_port}""", name="mysql_port", default=3306),
            mysql_user=_resolve_param("mysql_user", """@@{mysql_user}"""),
            mysql_password=_resolve_param(
                "mysql_password",
                """@@{mysql_password}""",
                required=False,
                default="",
            ),
            mysql_db=_resolve_param(
                "mysql_db", """@@{mysql_db}""", required=False, default="lute_cdc_metadata"
            ),
            datetime_shift_hours=parse_int(
                """@@{datetime_shift_hours}""",
                name="datetime_shift_hours",
                default=DEFAULT_SHIFT_HOURS,
            ),
            dry_run=parse_bool("""@@{dry_run}""", name="dry_run", default=True),
            force=parse_bool("""@@{force}""", name="force", default=False),
            before_etl_ts=parse_etl_ts(
                _resolve_param(
                    "before_etl_ts",
                    """@@{before_etl_ts}""",
                    required=False,
                    default="",
                )
            ),
            before_hour_key=parse_hour_key(
                _resolve_param(
                    "before_hour_key",
                    """@@{before_hour_key}""",
                    required=False,
                    default="",
                )
            ),
            src_table_filter=(
                _resolve_param(
                    "src_table", """@@{src_table}""", required=False, default=""
                ).strip()
                or None
            ),
            continue_on_table_error=parse_bool(
                """@@{continue_on_table_error}""",
                name="continue_on_table_error",
                default=False,
            ),
            read_timeout_sec=parse_int(
                """@@{read_timeout_sec}""", name="read_timeout_sec", default=3600
            ),
        )
        cfg.validate()
        return cfg

    def validate(self) -> None:
        for label, value in (
            ("src_instance", self.instance_name),
            ("src_schema", self.src_schema),
            ("sr_db", self.sr_db),
            ("mysql_db", self.mysql_db),
        ):
            if not IDENT_RE.match(value):
                raise ValueError(f"illegal {label}: {value!r}")
        if self.src_table_filter and not IDENT_RE.match(self.src_table_filter):
            raise ValueError(f"illegal src_table: {self.src_table_filter!r}")
        if not self.sr_host:
            raise ValueError("sr_host is empty")
        if not self.mysql_host:
            raise ValueError("mysql_host is empty")
        if self.sr_port <= 0 or self.sr_port > 65535:
            raise ValueError(f"illegal sr_port: {self.sr_port}")
        if self.mysql_port <= 0 or self.mysql_port > 65535:
            raise ValueError(f"illegal mysql_port: {self.mysql_port}")
        if self.datetime_shift_hours == 0:
            raise ValueError("datetime_shift_hours=0：无修复可做")
        if abs(self.datetime_shift_hours) > MAX_SHIFT_ABS_HOURS:
            raise ValueError(
                f"datetime_shift_hours out of range "
                f"[-{MAX_SHIFT_ABS_HOURS},{MAX_SHIFT_ABS_HOURS}]: "
                f"{self.datetime_shift_hours}"
            )
        if not self.before_etl_ts and not self.before_hour_key and not self.force:
            raise ValueError(
                "必须提供 before_etl_ts 或 before_hour_key，"
                "避免全表重算把已纠偏行再减一次。全表修复才设 force=true"
            )
        if not self.dry_run and not self.before_etl_ts and not self.force:
            raise ValueError(
                "正式执行必须提供 before_etl_ts："
                "仅 before_hour_key 时重跑仍会命中已修分区并再次 date_sub。"
                "全表修复才设 force=true"
            )
        if self.read_timeout_sec <= 0:
            raise ValueError(f"illegal read_timeout_sec: {self.read_timeout_sec}")


@dataclass
class DwdTableConfig:
    src_table: str
    table_mode: str
    business_db: str
    pk_columns: List[str]


@dataclass
class RepairResult:
    table: str
    table_mode: str
    status: str
    message: str = ""
    rows_hint: Optional[int] = None


class StarRocksClient:
    def __init__(self, cfg: EnvConfig):
        self.conn = pymysql.connect(
            host=cfg.sr_host,
            port=cfg.sr_port,
            user=cfg.sr_user,
            password=cfg.sr_password,
            charset="utf8mb4",
            autocommit=True,
            connect_timeout=30,
            read_timeout=cfg.read_timeout_sec,
            write_timeout=cfg.read_timeout_sec,
        )

    def close(self) -> None:
        try:
            self.conn.close()
        except Exception:
            LOG.debug("close connection ignored", exc_info=True)

    def execute(self, sql: str, args: Optional[Sequence[Any]] = None) -> int:
        sql_strip = sql.strip()
        LOG.info("SQL:\n%s", sql_strip[:SQL_DEBUG_MAX])
        with self.conn.cursor() as cur:
            cur.execute(sql, args)
            return cur.rowcount if cur.rowcount is not None else -1

    def fetchall(
        self, sql: str, args: Optional[Sequence[Any]] = None
    ) -> List[Dict[str, Any]]:
        with self.conn.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(sql, args)
            return list(cur.fetchall())

    def fetchone(
        self, sql: str, args: Optional[Sequence[Any]] = None
    ) -> Optional[Dict[str, Any]]:
        rows = self.fetchall(sql, args)
        return rows[0] if rows else None


def mysql_connect(cfg: EnvConfig):
    return pymysql.connect(
        host=cfg.mysql_host,
        port=cfg.mysql_port,
        user=cfg.mysql_user,
        password=cfg.mysql_password,
        database=cfg.mysql_db,
        charset="utf8mb4",
        autocommit=True,
        connect_timeout=15,
    )


def dwd_table_name(cfg: EnvConfig, table: str, mode: str) -> str:
    return f"{DWD_TABLE_PREFIX}_{cfg.src_schema}__{table}_{cfg.instance_name}_{mode}"


def dwd_fqn(dwd: DwdTableConfig, cfg: EnvConfig) -> str:
    return quote_fqn(dwd.business_db, dwd_table_name(cfg, dwd.src_table, dwd.table_mode))


def load_dwd_table_configs(cfg: EnvConfig) -> List[DwdTableConfig]:
    conn = mysql_connect(cfg)
    try:
        with conn.cursor(pymysql.cursors.DictCursor) as cur:
            sql = """
                SELECT d.src_table, d.table_mode, d.business_db, d.pk_columns
                FROM cdc_dwd_table d
                INNER JOIN cdc_table t
                  ON t.instance_name = d.src_instance
                 AND t.schema_name = d.src_schema
                 AND t.table_name = d.src_table
                 AND t.enabled = 1
                 AND t.deleted_at IS NULL
                INNER JOIN cdc_schema s
                  ON s.instance_name = d.src_instance
                 AND s.schema_name = d.src_schema
                 AND s.enabled = 1
                 AND s.deleted_at IS NULL
                INNER JOIN cdc_instance i
                  ON i.name = d.src_instance
                 AND i.deleted_at IS NULL
                WHERE d.src_instance = %s
                  AND d.src_schema = %s
                  AND d.enabled = 1
                  AND d.deleted_at IS NULL
            """
            args: List[Any] = [cfg.instance_name, cfg.src_schema]
            if cfg.src_table_filter:
                sql += " AND d.src_table = %s"
                args.append(cfg.src_table_filter)
            sql += " ORDER BY d.src_table, d.table_mode"
            cur.execute(sql, args)
            rows = list(cur.fetchall())
    finally:
        conn.close()
    result: List[DwdTableConfig] = []
    for row in rows:
        mode = str(row.get("table_mode") or "").strip().lower()
        if mode not in DWD_MODES:
            raise ValueError(f"illegal table_mode in cdc_dwd_table: {mode!r}")
        table = str(row.get("src_table") or "").strip()
        business_db = str(row.get("business_db") or "").strip()
        if not IDENT_RE.match(table):
            raise ValueError(f"illegal src_table: {table!r}")
        if not IDENT_RE.match(business_db):
            raise ValueError(f"illegal business_db: {business_db!r}")
        result.append(
            DwdTableConfig(
                src_table=table,
                table_mode=mode,
                business_db=business_db,
                pk_columns=_parse_ident_list(
                    row.get("pk_columns"), field="pk_columns", allow_empty=False
                ),
            )
        )
    return result


def _waiting_log(labels: Sequence[str]) -> str:
    if len(labels) <= WAITING_TABLE_LOG_LIMIT:
        return ",".join(labels)
    head = ",".join(labels[:WAITING_TABLE_LOG_LIMIT])
    return f"{head},...(+{len(labels) - WAITING_TABLE_LOG_LIMIT})"


def _unique_idents(names: Sequence[str]) -> List[str]:
    seen = set()
    out: List[str] = []
    for name in names:
        key = str(name or "").strip()
        if not key:
            continue
        lower = key.lower()
        if lower in seen:
            continue
        seen.add(lower)
        out.append(key)
    return out


def preload_source_columns(
    cfg: EnvConfig, tables: Sequence[str]
) -> None:
    cfg.schema_latest_by_table.clear()
    cfg.schema_latest_errors.clear()
    unique = _unique_idents(tables)
    if not unique:
        return
    loaded, errors = load_source_columns_batch(cfg, unique)
    cfg.schema_latest_by_table.update(loaded)
    cfg.schema_latest_errors.update(errors)
    LOG.info(
        "cdc_schema_latest preloaded requested=%s found=%s invalid=%s",
        len(unique),
        len(loaded),
        len(errors),
    )
    if errors:
        LOG.error(
            "cdc_schema_latest invalid columns_json count=%s items=%s",
            len(errors),
            _waiting_log(sorted(errors)),
        )


def load_datetime_shift_columns(
    cfg: EnvConfig,
    table: str,
    pk_columns: Sequence[str],
) -> FrozenSet[str]:
    key = table.lower()
    err = cfg.schema_latest_errors.get(key)
    if err:
        raise RuntimeError(err)
    if key not in cfg.schema_latest_by_table:
        raise RuntimeError(
            f"cdc_schema_latest missing for {cfg.instance_name}.{cfg.src_schema}.{table}"
        )
    parsed = cfg.schema_latest_by_table[key]
    pk_lower = {p.lower() for p in pk_columns}
    out: List[str] = []
    seen = set()
    skipped_pk: List[str] = []
    for item in parsed:
        if not isinstance(item, dict):
            continue
        name = str(item.get("name") or "").strip()
        if not name or not IDENT_RE.match(name):
            continue
        if not _is_mysql_datetime_type(_column_mysql_type(item)):
            continue
        col_key = name.lower()
        if col_key in seen:
            continue
        seen.add(col_key)
        if col_key in pk_lower:
            skipped_pk.append(name)
            continue
        out.append(name)
    if skipped_pk:
        LOG.warning("datetime repair skip pk columns=%s table=%s", skipped_pk, table)
    return frozenset(out)


def table_exists(sr: StarRocksClient, db: str, table: str) -> bool:
    row = sr.fetchone(
        """
        SELECT 1 AS ok
        FROM information_schema.tables
        WHERE LOWER(table_schema) = LOWER(%s)
          AND LOWER(table_name) = LOWER(%s)
        LIMIT 1
        """,
        (db, table),
    )
    return bool(row)


def load_physical_columns(
    sr: StarRocksClient, db: str, table: str
) -> FrozenSet[str]:
    rows = sr.fetchall(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE LOWER(table_schema) = LOWER(%s)
          AND LOWER(table_name) = LOWER(%s)
        """,
        (db, table),
    )
    out: List[str] = []
    seen = set()
    for row in rows:
        name = str(_row_get(row, "column_name") or "").strip()
        if not name or not IDENT_RE.match(name):
            continue
        key = name.lower()
        if key in seen:
            continue
        seen.add(key)
        out.append(name)
    return frozenset(out)


def build_where(cfg: EnvConfig, mode: str) -> str:
    preds: List[str] = []
    if cfg.before_etl_ts:
        preds.append(
            f"(`__etl_ts` IS NULL OR `__etl_ts` < '{cfg.before_etl_ts}')"
        )
    if cfg.before_hour_key and mode in HOUR_MODES:
        preds.append(
            f"`dh` < str_to_date('{cfg.before_hour_key}', '%Y%m%d%H')"
        )
    if cfg.before_hour_key and mode in DAY_MODES:
        preds.append(
            f"`ds` < str_to_date('{cfg.before_hour_key[:8]}', '%Y%m%d')"
        )
    if not preds:
        return "1=1"
    return " AND ".join(preds)


def build_update_sql(
    cfg: EnvConfig,
    dwd: DwdTableConfig,
    shift_cols: Sequence[str],
) -> str:
    target = dwd_fqn(dwd, cfg)
    sets = [
        f"{quote_ident(c)} = {shift_sql_expr(quote_ident(c), cfg.datetime_shift_hours)}"
        for c in shift_cols
    ]
    sets.append("`__etl_ts` = current_timestamp()")
    where = build_where(cfg, dwd.table_mode)
    return f"UPDATE {target}\nSET {', '.join(sets)}\nWHERE {where}"


def build_count_sql(cfg: EnvConfig, dwd: DwdTableConfig) -> str:
    target = dwd_fqn(dwd, cfg)
    where = build_where(cfg, dwd.table_mode)
    return f"SELECT COUNT(*) AS cnt FROM {target} WHERE {where}"


def _repair_one_impl(
    sr: StarRocksClient, cfg: EnvConfig, dwd: DwdTableConfig
) -> RepairResult:
    schema_metadata_runtime.load_success(cfg, dwd.src_table, dwd.table_mode)
    physical = dwd_table_name(cfg, dwd.src_table, dwd.table_mode)
    if dwd.table_mode in UNPARTITIONED and not cfg.before_etl_ts and not cfg.force:
        return RepairResult(
            table=dwd.src_table,
            table_mode=dwd.table_mode,
            status="failed",
            message="cur/chain 必须提供 before_etl_ts，不能仅靠 before_hour_key",
        )
    if not table_exists(sr, dwd.business_db, physical):
        return RepairResult(
            table=dwd.src_table,
            table_mode=dwd.table_mode,
            status="skipped",
            message=f"physical table missing {dwd.business_db}.{physical}",
            rows_hint=0,
        )
    shift_cols = sorted(
        load_datetime_shift_columns(cfg, dwd.src_table, dwd.pk_columns)
    )
    physical_cols = {c.lower(): c for c in load_physical_columns(sr, dwd.business_db, physical)}
    missing = [c for c in shift_cols if c.lower() not in physical_cols]
    if missing:
        LOG.warning(
            "datetime repair skip cols not in physical table=%s.%s cols=%s",
            dwd.business_db,
            physical,
            missing,
        )
        shift_cols = [physical_cols[c.lower()] for c in shift_cols if c.lower() in physical_cols]
    if not shift_cols:
        return RepairResult(
            table=dwd.src_table,
            table_mode=dwd.table_mode,
            status="skipped",
            message="no DATETIME columns to shift",
            rows_hint=0,
        )
    count_sql = build_count_sql(cfg, dwd)
    count_row = sr.fetchone(count_sql)
    cnt = int(_row_get(count_row, "cnt") or 0)
    update_sql = build_update_sql(cfg, dwd, shift_cols)
    LOG.info(
        "repair table=%s mode=%s cols=%s rows=%s dry_run=%s",
        dwd.src_table,
        dwd.table_mode,
        shift_cols,
        cnt,
        cfg.dry_run,
    )
    if cfg.dry_run:
        LOG.info("DRY_RUN skip UPDATE:\n%s", update_sql[:SQL_DEBUG_MAX])
        return RepairResult(
            table=dwd.src_table,
            table_mode=dwd.table_mode,
            status="skipped",
            message=f"dry_run cols={shift_cols}",
            rows_hint=cnt,
        )
    affected = sr.execute(update_sql)
    return RepairResult(
        table=dwd.src_table,
        table_mode=dwd.table_mode,
        status="ok",
        message=f"shifted cols={shift_cols}",
        rows_hint=affected if affected >= 0 else cnt,
    )


def run(cfg: EnvConfig) -> List[RepairResult]:
    dwds = load_dwd_table_configs(cfg)
    LOG.info(
        "repair start instance=%s schema=%s tables=%s shift=%s dry_run=%s "
        "before_etl_ts=%s before_hour_key=%s force=%s",
        cfg.instance_name,
        cfg.src_schema,
        [f"{d.src_table}:{d.table_mode}" for d in dwds],
        cfg.datetime_shift_hours,
        cfg.dry_run,
        cfg.before_etl_ts,
        cfg.before_hour_key,
        cfg.force,
    )
    if not dwds:
        LOG.warning("no enabled cdc_dwd_table")
        return []
    sr = StarRocksClient(cfg)
    results: List[RepairResult] = []
    try:
        preload_source_columns(cfg, [d.src_table for d in dwds])
        for dwd in dwds:
            try:
                rec = repair_one(sr, cfg, dwd)
            except Exception as exc:
                LOG.exception(
                    "repair failed table=%s mode=%s", dwd.src_table, dwd.table_mode
                )
                rec = RepairResult(
                    table=dwd.src_table,
                    table_mode=dwd.table_mode,
                    status="failed",
                    message=str(exc),
                )
            results.append(rec)
            if rec.status == "failed" and not cfg.continue_on_table_error:
                break
    finally:
        sr.close()
    return results


def summarize(results: Sequence[RepairResult]) -> int:
    failed = [r for r in results if r.status == "failed"]
    LOG.info(
        "repair summary ok=%s skipped=%s failed=%s details=%s",
        len([r for r in results if r.status == "ok"]),
        len([r for r in results if r.status == "skipped"]),
        len(failed),
        [
            {
                "table": r.table,
                "mode": r.table_mode,
                "status": r.status,
                "rows_hint": r.rows_hint,
                "message": (r.message or "")[:200],
            }
            for r in results
        ],
    )
    if failed:
        names = ",".join(f"{r.table}:{r.table_mode}" for r in failed)
        LOG.error("cdc_dwd_datetime_repair failed: %s", names)
        return 1
    return 0


def main() -> int:
    try:
        cfg = EnvConfig.from_env()
        return summarize(run(cfg))
    except Exception:
        LOG.exception("cdc_dwd_datetime_repair aborted")
        return 1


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
    loaded, errors = {}, {}
    for table in tables:
        try:
            loaded[table.lower()] = schema_metadata_runtime.source_columns(cfg, table)
        except Exception as exc:
            errors[table.lower()] = str(exc)
    return loaded, errors


def repair_one(sr, cfg, dwd):
    scoped, success = schema_metadata_runtime.bind_load(cfg, dwd.src_table, dwd.table_mode)
    if success["business_db"] != dwd.business_db or success["pk_columns"] != list(dwd.pk_columns):
        raise ValueError("warehouse target identity changed")
    scoped.schema_latest_by_table = {dwd.src_table.lower(): schema_metadata_runtime.source_columns(scoped, dwd.src_table)}
    scoped.schema_latest_errors = {}
    if not table_exists(sr, dwd.business_db, dwd_table_name(cfg, dwd.src_table, dwd.table_mode)):
        raise ValueError("previously verified warehouse target is missing; repair cannot rebuild it")
    result = _repair_one_impl(sr, scoped, dwd)
    if not schema_metadata_runtime.load_still_current(cfg, dwd.src_table, success, dwd.table_mode):
        raise ValueError("schema changed during repair; inspect affected rows before retry")
    return result

# END MYSQL METADATA CONSUMER

if __name__ == "__main__":
    sys.exit(main())
