#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Dataphin 代码任务模板：cdc_dwd_load_{instance}_{schema}

职责（对齐《MySQL CDC 国内阿里云 Dataphin StarRocks 入仓实践》4.4）：
  从 cdc-manager MySQL `cdc_dwd_table` 读取表模式（cur|chain|hi|di|hf|df），
  读 本层成功快照 动态拼 SQL，ODS → DWD。
  MySQL DATETIME（无时区）经 Debezium time.precision.mode=connect 按 UTC
  写入后，StarRocks FILES 再按会话 +08 落成 naive DATETIME，业务墙钟会快 8h。
  ODS 将 MySQL TIMESTAMP 转为 ODS_TIMESTAMP_TIMEZONE，DATETIME 保持原逻辑。
  DWD 对 typeName=DATETIME 做 date_sub 8 小时（默认）；以下类型在 DWD 不转：
  TIMESTAMP / DATE / 技术列（__cdc_ts、__oss_part_ts、eff_start_ts 等）不转。

加载策略（同一脚本六类 handler）：
  表注释修改/读取/核验失败仅记录，不作为演进、发布或加载失败；结构失败仍阻断。
  列注释：CREATE / ADD / 类型加宽可带；仅 comment 的 MODIFY 暂不追齐（SR 不支持）。
  0. 逐源表等待 binlog 成功快照与 latest 对齐；逐模式演进 business_db / _dev，
     双库核验、发布成功后才进入已加载、日内跳过、KEEP、回填和加载路径。
  1. 查 MySQL `cdc_load_record` layer=ods 且 status in (ok,skipped)
     已完成表立即加载；未完成表按间隔轮询，直至全部处理完或超时失败
  2. hf/chain 等前一小时、df 日终等前一天 23 点同表同模式 DWD 加载记录；
     须 ok/skipped 且不早于对应 ODS，首次接入除外，超时失败
  3. cur     SCD Type 1 当前态（PK UPSERT，乱序补数用 __cdc_seq 保护）
     chain   SCD Type 2 拉链（临时表 + 关链 + 开链）
     hi / di 分区增量（窗口内按 PK 折叠）
     hf / df 分区全量快照（上一分区 ∪ 本窗口 → 按 PK 取最新）
     di / df 首次接入：仅在接入当前小时（first_hour_key = 本小时）
             用 ODS 本小时 op=r 补昨日 ds；日终加载逻辑不变
  4. hi/di 本窗口 ODS 无行、hf/df 本窗口与上一快照都空：skip（须 ODS 已落记录）

结果 UPSERT cdc-manager MySQL `cdc_load_record`，layer=dwd_{mode}。
每表完成后立即写入；重跑跳过已成功且 `loaded_at` 不早于本小时 ODS 记录的表
（chain 重跑会重复关链/开链，必须跳过）。

依赖编排：
  本任务依赖同周期 cdc_schema_ingestion_{instance} 成功，与 ODS load 并行启动。
  按 max_workers 线程池按模式并行：同线程内本层演进 → 等待 ODS/前置账本 → 加载；
  StarRocks 连接按线程本地复用，任务结束统一关闭。
  勿将未加载视为空窗口。不依赖整库 ODS 任务成功；独立调度的 schema_evolve 已从 DAG 移除。
  加载后及账本事务内再核验成功快照。

依赖：
  pip: pymysql
"""

from __future__ import annotations

import json
import logging
import os
import re
import sys
import threading
import time
from concurrent.futures import CancelledError, ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import AbstractSet, Any, Dict, FrozenSet, List, Optional, Sequence, Set, Tuple

import pymysql

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
)
LOG = logging.getLogger("cdc_dwd_load")

IDENT_RE = re.compile(r"^[A-Za-z0-9_]+$")
BIZDATE_RE = re.compile(r"^\d{8}$")
BIZHOUR_RE = re.compile(r"^\d{1,2}$")
SQL_DEBUG_MAX = 1200
SR_QUERY_TIMEOUT_SEC = 20 * 60
SR_CLIENT_TIMEOUT_SLACK_SEC = 60
DWD_MODES = frozenset({"cur", "chain", "hi", "di", "hf", "df"})
# 业务侧 DWD 物理表前缀。不用 ods_：会与落地 ODS、lute_edw 历史采集表撞名。
DWD_TABLE_PREFIX = "ods_cdc"
DAY_MODES = frozenset({"di", "df"})
REBUILD_MODES = frozenset({"hf", "df", "chain", "cur"})
FINAL_DAY_HOUR = 23
SNAPSHOT_OP = "r"
EFF_END_SENTINEL = "9999-12-31 23:59:59"
IN_CHUNK_SIZE = 200
WAITING_TABLE_LOG_LIMIT = 20
CLEAR_MODE_ALREADY = "already"
LOAD_KEEP_STATUSES = frozenset({"ok", "skipped"})
DEFAULT_READINESS_POLL_INTERVAL_SEC = 30
DEFAULT_READINESS_WAIT_TIMEOUT_SEC = 1800
MAX_READINESS_POLL_INTERVAL_SEC = 3600
MAX_READINESS_WAIT_TIMEOUT_SEC = 21600
# CDC DATETIME 按 UTC 瞬间编码、StarRocks 按 +08 落入 ODS 后，墙钟快 8h。
# DWD 默认 date_sub 8 小时；0=关闭。仅 MySQL DATETIME（含 DATETIME(n)），不含 TIMESTAMP。
DEFAULT_DATETIME_SHIFT_HOURS = -8
MAX_DATETIME_SHIFT_ABS_HOURS = 24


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
        f"调试框填值后仍未替换时：先保存代码 → 右侧属性「参数配置」点解析 → 再调试；"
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


@dataclass
class EnvConfig:
    instance_name: str
    src_schema: str
    bizdate: str
    bizhour: str

    sr_host: str
    sr_port: int = 9030
    sr_user: str = "root"
    sr_password: str = ""
    sr_db: str = "ingestion_cdc"

    continue_on_table_error: bool = False
    max_workers: int = 1
    read_timeout_sec: int = 3600
    readiness_poll_interval_sec: int = DEFAULT_READINESS_POLL_INTERVAL_SEC
    readiness_wait_timeout_sec: int = DEFAULT_READINESS_WAIT_TIMEOUT_SEC
    mysql_host: str = ""
    mysql_port: int = 3306
    mysql_user: str = ""
    mysql_password: str = ""
    mysql_db: str = "lute_cdc_metadata"
    datetime_shift_hours: int = DEFAULT_DATETIME_SHIFT_HOURS
    # table_name.lower() -> 已解析 columns[]；首次真正写 DWD 时批量拉取
    schema_latest_by_table: Dict[str, List[Any]] = field(default_factory=dict, repr=False)
    schema_latest_errors: Dict[str, str] = field(default_factory=dict, repr=False)
    schema_latest_tables: List[str] = field(default_factory=list, repr=False)
    schema_latest_ready: bool = False
    schema_latest_lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    # 与 schema_evolve 使用同一物理演进参数；加载前按本层再次追齐。
    replication_num: int = 1
    schema_change_wait_timeout_sec: int = 7200
    schema_change_warn_after_sec: int = 1800

    @classmethod
    def from_env(cls) -> "EnvConfig":
        raw_src_instance = """@@{src_instance}"""
        raw_src_schema = """@@{src_schema}"""
        raw_bizdate = """@@{bizdate}"""
        raw_bizhour = """@@{bizhour}"""
        raw_sr_host = """@@{sr_host}"""
        raw_sr_port = """@@{sr_port}"""
        raw_sr_user = """@@{sr_user}"""
        raw_sr_password = """@@{sr_password}"""
        raw_sr_db = """@@{sr_db}"""
        raw_continue_on_table_error = """@@{continue_on_table_error}"""
        raw_max_workers = """@@{max_workers}"""
        raw_read_timeout_sec = """@@{read_timeout_sec}"""
        raw_mysql_host = """@@{mysql_host}"""
        raw_mysql_port = """@@{mysql_port}"""
        raw_mysql_user = """@@{mysql_user}"""
        raw_mysql_password = """@@{mysql_password}"""
        raw_mysql_db = """@@{mysql_db}"""
        raw_datetime_shift_hours = """@@{datetime_shift_hours}"""

        cfg = cls(
            replication_num=parse_int("""@@{replication_num}""", name="replication_num", default=1),
            schema_change_wait_timeout_sec=parse_int(
                """@@{schema_change_wait_timeout_sec}""", name="schema_change_wait_timeout_sec", default=7200),
            schema_change_warn_after_sec=parse_int(
                """@@{schema_change_warn_after_sec}""", name="schema_change_warn_after_sec", default=1800),
            instance_name=_resolve_param("src_instance", raw_src_instance),
            src_schema=_resolve_param("src_schema", raw_src_schema),
            bizdate=_resolve_param("bizdate", raw_bizdate),
            bizhour=_resolve_param("bizhour", raw_bizhour),
            sr_host=_resolve_param("sr_host", raw_sr_host),
            sr_port=parse_int(raw_sr_port, name="sr_port", default=9030),
            sr_user=_resolve_param("sr_user", raw_sr_user),
            sr_password=_resolve_param(
                "sr_password", raw_sr_password, required=False, default=""
            ),
            sr_db=_resolve_param("sr_db", raw_sr_db),
            continue_on_table_error=parse_bool(
                raw_continue_on_table_error,
                name="continue_on_table_error",
                default=False,
            ),
            max_workers=max(
                1, parse_int(raw_max_workers, name="max_workers", default=1)
            ),
            read_timeout_sec=parse_int(
                raw_read_timeout_sec, name="read_timeout_sec", default=3600
            ),
            readiness_poll_interval_sec=parse_int(
                _env_fallback("readiness_poll_interval_sec") or "",
                name="readiness_poll_interval_sec",
                default=DEFAULT_READINESS_POLL_INTERVAL_SEC,
            ),
            readiness_wait_timeout_sec=parse_int(
                _env_fallback("readiness_wait_timeout_sec") or "",
                name="readiness_wait_timeout_sec",
                default=DEFAULT_READINESS_WAIT_TIMEOUT_SEC,
            ),
            mysql_host=_resolve_param("mysql_host", raw_mysql_host),
            mysql_port=parse_int(raw_mysql_port, name="mysql_port", default=3306),
            mysql_user=_resolve_param("mysql_user", raw_mysql_user),
            mysql_password=_resolve_param(
                "mysql_password", raw_mysql_password, required=False, default=""
            ),
            mysql_db=_resolve_param(
                "mysql_db", raw_mysql_db, required=False, default="lute_cdc_metadata"
            ),
            datetime_shift_hours=parse_int(
                raw_datetime_shift_hours,
                name="datetime_shift_hours",
                default=DEFAULT_DATETIME_SHIFT_HOURS,
            ),
        )
        cfg.validate()
        return cfg

    def validate(self) -> None:
        for name in ("replication_num", "schema_change_wait_timeout_sec", "schema_change_warn_after_sec"):
            if getattr(self, name) <= 0:
                raise ValueError(f"illegal {name}: {getattr(self, name)}")
        if self.schema_change_warn_after_sec >= self.schema_change_wait_timeout_sec:
            raise ValueError("schema_change_warn_after_sec must be less than schema_change_wait_timeout_sec")
        for label, value in (
            ("src_instance", self.instance_name),
            ("src_schema", self.src_schema),
            ("sr_db", self.sr_db),
            ("mysql_db", self.mysql_db),
        ):
            if not IDENT_RE.match(value):
                raise ValueError(f"illegal {label}: {value!r}")
        if not self.sr_host:
            raise ValueError("sr_host is empty")
        if not self.mysql_host:
            raise ValueError("mysql_host is empty")
        if self.sr_port <= 0 or self.sr_port > 65535:
            raise ValueError(f"illegal sr_port: {self.sr_port}")
        if self.mysql_port <= 0 or self.mysql_port > 65535:
            raise ValueError(f"illegal mysql_port: {self.mysql_port}")
        if self.read_timeout_sec <= 0:
            raise ValueError(f"illegal read_timeout_sec: {self.read_timeout_sec}")
        if self.readiness_poll_interval_sec < 1:
            raise ValueError(
                f"illegal readiness_poll_interval_sec: {self.readiness_poll_interval_sec}"
            )
        if self.readiness_poll_interval_sec > MAX_READINESS_POLL_INTERVAL_SEC:
            raise ValueError(
                f"readiness_poll_interval_sec too large: {self.readiness_poll_interval_sec}"
            )
        if self.readiness_wait_timeout_sec < 0:
            raise ValueError(
                f"illegal readiness_wait_timeout_sec: {self.readiness_wait_timeout_sec}"
            )
        if self.readiness_wait_timeout_sec > MAX_READINESS_WAIT_TIMEOUT_SEC:
            raise ValueError(
                f"readiness_wait_timeout_sec too large: {self.readiness_wait_timeout_sec}"
            )
        if self.max_workers > 32:
            raise ValueError(f"max_workers too large: {self.max_workers}")
        if abs(self.datetime_shift_hours) > MAX_DATETIME_SHIFT_ABS_HOURS:
            raise ValueError(
                f"datetime_shift_hours out of range "
                f"[-{MAX_DATETIME_SHIFT_ABS_HOURS},{MAX_DATETIME_SHIFT_ABS_HOURS}]: "
                f"{self.datetime_shift_hours}"
            )
        if not BIZDATE_RE.match(self.bizdate):
            raise ValueError(f"illegal bizdate (expect yyyyMMdd): {self.bizdate!r}")
        try:
            datetime.strptime(self.bizdate, "%Y%m%d")
        except ValueError as exc:
            raise ValueError(
                f"illegal bizdate (invalid calendar day): {self.bizdate!r}"
            ) from exc
        if not BIZHOUR_RE.match(self.bizhour):
            raise ValueError(f"illegal bizhour: {self.bizhour!r}")
        hour = int(self.bizhour)
        if hour < 0 or hour > 23:
            raise ValueError(f"bizhour out of range [0,23]: {self.bizhour!r}")
        self.bizhour = f"{hour:02d}"

    @property
    def biz_hour_key(self) -> str:
        return f"{self.bizdate}{self.bizhour}"

    @property
    def part_ts_sql(self) -> str:
        return f"str_to_date('{self.biz_hour_key}', '%Y%m%d%H')"

    @property
    def day_ts_sql(self) -> str:
        return f"str_to_date('{self.bizdate}', '%Y%m%d')"


@dataclass
class DwdTableConfig:
    src_table: str
    table_mode: str
    business_db: str
    pk_columns: List[str]
    track_columns: List[str]
    first_hour_key: Optional[str] = None
    source_first_hour_key: Optional[str] = None
    partition_live_number: Optional[int] = None


@dataclass
class TableLoadResult:
    table: str
    table_mode: str
    status: str
    message: str = ""
    rows_hint: Optional[int] = None
    clear_mode: str = ""




def quote_ident(name: str) -> str:
    if not IDENT_RE.match(name):
        raise ValueError(f"illegal identifier: {name!r}")
    return f"`{name}`"


def quote_fqn(db: str, table: str) -> str:
    return f"{quote_ident(db)}.{quote_ident(table)}"


def col_list(names: Sequence[str], qualifier: str = "") -> str:
    prefix = f"{qualifier}." if qualifier else ""
    return ", ".join(f"{prefix}{quote_ident(n)}" for n in names)


_MYSQL_TYPE_HEAD_RE = re.compile(
    r"^([a-zA-Z]+)(?:\((\d+)(?:,\s*(\d+))?\))?",
    re.IGNORECASE,
)


def _mysql_type_base(type_name: str) -> str:
    """Debezium typeName/typeExpression → 基类型。兼容 DATETIME(3)。"""
    tokens = (type_name or "").upper().replace(",", " ").split()
    head = tokens[0] if tokens else ""
    matched = _MYSQL_TYPE_HEAD_RE.match(head)
    return (matched.group(1) if matched else head).upper()


def _is_mysql_datetime_type(type_name: str) -> bool:
    """无时区 DATETIME（含 DATETIME(n)）。不含 TIMESTAMP / DATE。"""
    return _mysql_type_base(type_name) == "DATETIME"


def _column_mysql_type(item: Dict[str, Any]) -> str:
    return str(item.get("typeName") or "").strip() or str(
        item.get("typeExpression") or ""
    ).strip()


def col_select_sql(
    names: Sequence[str],
    qualifier: str = "",
    *,
    shift_cols: AbstractSet[str] = frozenset(),
    shift_hours: int = 0,
) -> str:
    """SELECT 列表。shift_cols 中的列按 shift_hours 做 date_add/date_sub。"""
    prefix = f"{qualifier}." if qualifier else ""
    shift_lower = {c.lower() for c in shift_cols} if shift_hours else set()
    parts: List[str] = []
    for name in names:
        ident = f"{prefix}{quote_ident(name)}"
        if name.lower() not in shift_lower:
            parts.append(ident)
            continue
        if shift_hours < 0:
            expr = f"date_sub({ident}, INTERVAL {-shift_hours} HOUR)"
        else:
            expr = f"date_add({ident}, INTERVAL {shift_hours} HOUR)"
        parts.append(f"{expr} AS {quote_ident(name)}")
    return ", ".join(parts)


def pk_eq_sql(left: str, right: str, pks: Sequence[str]) -> str:
    return " AND ".join(
        f"{left}.{quote_ident(c)} = {right}.{quote_ident(c)}" for c in pks
    )


def pk_null_sql(alias: str, pks: Sequence[str]) -> str:
    return f"{alias}.{quote_ident(pks[0])} IS NULL"


def row_hash_sql(columns: Sequence[str], qualifier: str = "") -> str:
    if not columns:
        raise ValueError("track_columns is empty")
    prefix = f"{qualifier}." if qualifier else ""
    parts: List[str] = []
    for i, name in enumerate(columns):
        if i:
            parts.append("'|'")
        parts.append(f"coalesce(cast({prefix}{quote_ident(name)} AS VARCHAR), '')")
    return "md5(concat(" + ", ".join(parts) + "))"


def ods_table_name(cfg: EnvConfig, table: str) -> str:
    return f"ods_{cfg.src_schema}__{table}_{cfg.instance_name}_hi"


def dwd_table_name(cfg: EnvConfig, table: str, mode: str) -> str:
    return f"{DWD_TABLE_PREFIX}_{cfg.src_schema}__{table}_{cfg.instance_name}_{mode}"


def ods_fqn(cfg: EnvConfig, table: str) -> str:
    return quote_fqn(cfg.sr_db, ods_table_name(cfg, table))


def dwd_fqn(cfg: EnvConfig, dwd: DwdTableConfig) -> str:
    return quote_fqn(dwd.business_db, dwd_table_name(cfg, dwd.src_table, dwd.table_mode))


def ods_window_pred(cfg: EnvConfig, mode: str) -> str:
    if mode in ("di", "df"):
        return (
            f"`__oss_part_ts` >= {cfg.day_ts_sql} "
            f"AND `__oss_part_ts` < date_add({cfg.day_ts_sql}, INTERVAL 1 DAY)"
        )
    return f"`__oss_part_ts` = {cfg.part_ts_sql}"


def prev_part_pred(cfg: EnvConfig, mode: str) -> str:
    if mode == "hf":
        return f"`dh` = date_sub({cfg.part_ts_sql}, INTERVAL 1 HOUR)"
    return f"`ds` = date_sub({cfg.day_ts_sql}, INTERVAL 1 DAY)"


def ods_window_has_rows(
    sr: StarRocksClient, cfg: EnvConfig, dwd: DwdTableConfig
) -> bool:
    rows = sr.fetchall(
        f"SELECT 1 FROM {ods_fqn(cfg, dwd.src_table)} "
        f"WHERE {ods_window_pred(cfg, dwd.table_mode)} LIMIT 1"
    )
    return bool(rows)


def prev_snapshot_has_rows(
    sr: StarRocksClient, cfg: EnvConfig, dwd: DwdTableConfig
) -> bool:
    rows = sr.fetchall(
        f"SELECT 1 FROM {dwd_fqn(cfg, dwd)} "
        f"WHERE {prev_part_pred(cfg, dwd.table_mode)} LIMIT 1"
    )
    return bool(rows)


def is_rebuild_hour(cfg: EnvConfig, dwd: DwdTableConfig) -> bool:
    return (
        dwd.table_mode in REBUILD_MODES
        and bool(dwd.first_hour_key)
        and dwd.first_hour_key == cfg.biz_hour_key
    )


def day_first_hour_map(dwd_cfgs: Sequence[DwdTableConfig]) -> Dict[str, str]:
    """For a rebuilt df, check ODS from source start rather than rebuild hour."""
    return {
        d.src_table: (
            d.source_first_hour_key
            if d.table_mode == "df" and d.source_first_hour_key
            and d.source_first_hour_key < d.first_hour_key
            else d.first_hour_key
        )
        for d in dwd_cfgs
        if d.table_mode in DAY_MODES and d.first_hour_key
        # Legacy sources without a start hour are responsible from midnight.
        and (d.table_mode != "df" or d.source_first_hour_key)
    }


def is_access_hour(cfg: EnvConfig, dwd: DwdTableConfig) -> bool:
    """di 接入或 df 接入/重建的起始小时。"""
    return bool(dwd.first_hour_key) and dwd.first_hour_key == cfg.biz_hour_key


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


def load_dwd_table_configs(cfg: EnvConfig) -> List[DwdTableConfig]:
    """Only select tables responsible for this hour, using the source start hour."""
    conn = mysql_connect(cfg)
    try:
        with conn.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(
                """
                SELECT d.src_table, d.table_mode, d.business_db, d.pk_columns, d.track_columns,
                       d.first_hour_key, d.partition_live_number, t.first_hour_key AS source_first_hour_key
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
                ORDER BY d.src_table, d.table_mode
                """,
                (cfg.instance_name, cfg.src_schema),
            )
            rows = list(cur.fetchall())
    finally:
        conn.close()
    result: List[DwdTableConfig] = []
    skipped: List[str] = []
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
        for field_name in ("first_hour_key", "source_first_hour_key"):
            value = row.get(field_name)
            _validate_first_hour_key(
                str(value).strip() if value else None, field=field_name
            )
        source_first = (
            str(row.get("source_first_hour_key")).strip()
            if row.get("source_first_hour_key")
            else None
        )
        # Match ODS responsibility. DWD first_hour_key may be a later rebuild
        # hour, so it must not replace the source onboarding boundary.
        if source_first and source_first > cfg.biz_hour_key:
            skipped.append(f"{table}:{mode}(source_first={source_first})")
            continue
        result.append(
            DwdTableConfig(
                src_table=table,
                table_mode=mode,
                business_db=business_db,
                pk_columns=_parse_ident_list(
                    row.get("pk_columns"), field="pk_columns", allow_empty=False
                ),
                track_columns=_parse_ident_list(
                    row.get("track_columns"), field="track_columns", allow_empty=True
                ),
                first_hour_key=(
                    str(row.get("first_hour_key")).strip()
                    if row.get("first_hour_key")
                    else None
                ),
                source_first_hour_key=source_first,
                partition_live_number=schema_load_evolution.resolve_dwd_partition_live_number(
                    mode, row.get("partition_live_number")),
            )
        )
    if skipped:
        LOG.info(
            "skip dwd tables before source first_hour_key hour=%s count=%s items=%s",
            cfg.biz_hour_key,
            len(skipped),
            _waiting_log(skipped),
        )
    LOG.info(
        "dwd configs from cdc_dwd_table queried=%s responsible=%s "
        "skipped_before_source_first=%s hour=%s",
        len(rows),
        len(result),
        len(skipped),
        cfg.biz_hour_key,
    )
    return result


def _validate_first_hour_key(raw: Optional[str], *, field: str) -> None:
    if not raw:
        return
    if not re.fullmatch(r"[0-9]{10}", raw):
        raise ValueError(f"invalid {field}: {raw!r}")
    try:
        parsed = datetime.strptime(raw, "%Y%m%d%H")
    except ValueError as exc:
        raise ValueError(f"invalid {field}: {raw!r}") from exc
    if parsed.strftime("%Y%m%d%H") != raw:
        raise ValueError(f"invalid {field}: {raw!r}")


def _chunked(items: Sequence[str]) -> List[List[str]]:
    return [
        list(items[offset : offset + IN_CHUNK_SIZE])
        for offset in range(0, len(items), IN_CHUNK_SIZE)
    ]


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


def _unique_src_tables(dwd_cfgs: Sequence[DwdTableConfig]) -> List[str]:
    seen = set()
    out: List[str] = []
    for d in dwd_cfgs:
        if d.src_table in seen:
            continue
        seen.add(d.src_table)
        out.append(d.src_table)
    return out


def _day_ods_latest_times(
    cfg: EnvConfig, tables: Sequence[str], day: str, conn: Any
) -> Dict[str, datetime]:
    """日快照所消费日期内已就绪 ODS 的最新加载时间。"""
    latest: Dict[str, datetime] = {}
    if not tables:
        return latest
    with conn.cursor() as cur:
        for chunk in _chunked(sorted(set(tables))):
            table_ph = ",".join(["%s"] * len(chunk))
            cur.execute(
                f"""
                SELECT src_table, MAX(loaded_at)
                FROM cdc_load_record
                WHERE src_instance = %s AND src_schema = %s
                  AND biz_hour_key >= %s AND biz_hour_key <= %s
                  AND layer = 'ods' AND status IN ('ok', 'skipped')
                  AND src_table IN ({table_ph})
                GROUP BY src_table
                """,
                (cfg.instance_name, cfg.src_schema, f"{day}00", f"{day}23", *chunk),
            )
            for table, loaded_at in cur.fetchall():
                latest[str(table).strip()] = loaded_at
    return latest


def _query_prior_dwd_loads_impl(
    cfg: EnvConfig, dwd_cfgs: Sequence[DwdTableConfig]
) -> Dict[Tuple[str, str], TableLoadResult]:
    """重跑跳过：当前 DWD 不早于 ODS（df 为整日）和有效前置 DWD。"""
    if not dwd_cfgs:
        return {}
    wanted = {(d.src_table, d.table_mode) for d in dwd_cfgs}
    layers = sorted({f"dwd_{d.table_mode}" for d in dwd_cfgs})
    tables = sorted({d.src_table for d in dwd_cfgs})
    found: Dict[Tuple[str, str], TableLoadResult] = {}
    conn = mysql_connect(cfg)
    try:
        predecessor_times, _ = _previous_dwd_load_times(cfg, dwd_cfgs, conn=conn)
        daily = [
            d for d in dwd_cfgs
            if d.table_mode == "df" and int(cfg.bizhour) == FINAL_DAY_HOUR
        ]
        complete_day = set(query_day_ods_ready(
            cfg, [d.src_table for d in daily],
            day_first_hour_map(daily),
            conn=conn,
        )[0])
        day_latest = _day_ods_latest_times(
            cfg, [d.src_table for d in daily], cfg.bizdate, conn,
        )
        required = {
            (d.src_table, d.table_mode)
            for d in dwd_cfgs if previous_dwd_requirement(cfg, d) is not None
        }
        with conn.cursor() as cur:
            layer_ph = ",".join(["%s"] * len(layers))
            for chunk in _chunked(tables):
                table_ph = ",".join(["%s"] * len(chunk))
                cur.execute(
                    f"""
                    SELECT d.src_table, d.layer, d.status, d.clear_mode, d.rows_hint,
                           d.message, d.loaded_at
                    FROM cdc_load_record d
                    INNER JOIN cdc_load_record o
                      ON o.src_instance = d.src_instance
                     AND o.src_schema = d.src_schema
                     AND o.src_table = d.src_table
                     AND o.biz_hour_key = d.biz_hour_key
                     AND o.layer = 'ods'
                     AND o.status IN ('ok', 'skipped')
                    WHERE d.src_instance = %s
                      AND d.src_schema = %s
                      AND d.biz_hour_key = %s
                      AND d.layer IN ({layer_ph})
                      AND d.status IN ('ok', 'skipped')
                      AND d.loaded_at >= o.loaded_at
                      AND d.src_table IN ({table_ph})
                    """,
                    (
                        cfg.instance_name,
                        cfg.src_schema,
                        cfg.biz_hour_key,
                        *layers,
                        *chunk,
                    ),
                )
                for row in cur.fetchall():
                    table = str(row[0]).strip()
                    layer = str(row[1] or "").strip()
                    if not layer.startswith("dwd_"):
                        continue
                    mode = layer[4:]
                    key = (table, mode)
                    if key not in wanted:
                        continue
                    if key in required and (
                        key not in predecessor_times or row[6] < predecessor_times[key]
                    ):
                        continue
                    if (
                        mode == "df" and int(cfg.bizhour) == FINAL_DAY_HOUR
                        and table not in complete_day
                    ):
                        continue
                    if mode == "df" and int(cfg.bizhour) == FINAL_DAY_HOUR and (
                        table not in day_latest or row[6] < day_latest[table]
                    ):
                        continue
                    found[key] = TableLoadResult(
                        table=table,
                        table_mode=mode,
                        status="skipped",
                        clear_mode=CLEAR_MODE_ALREADY,
                        rows_hint=row[4],
                        message="already loaded after ods; skip reload",
                    )
    finally:
        conn.close()
    return found


def query_ods_ready(
    cfg: EnvConfig, tables: Sequence[str]
) -> Tuple[List[str], List[str]]:
    """按本小时 ODS `cdc_load_record` 拆分已完成 / 未完成表。

    无 ODS 成功记录视为未就绪（禁止把尚未加载当成空窗口 skip）。
    保持 `tables` 原序。
    """
    if not tables:
        return [], []
    ready_set = set()
    conn = mysql_connect(cfg)
    try:
        with conn.cursor() as cur:
            for chunk in _chunked(tables):
                table_ph = ",".join(["%s"] * len(chunk))
                cur.execute(
                    f"""
                    SELECT src_table
                    FROM cdc_load_record
                    WHERE src_instance = %s
                      AND src_schema = %s
                      AND biz_hour_key = %s
                      AND layer = 'ods'
                      AND status IN ('ok', 'skipped')
                      AND src_table IN ({table_ph})
                    """,
                    (cfg.instance_name, cfg.src_schema, cfg.biz_hour_key, *chunk),
                )
                for row in cur.fetchall():
                    if row and row[0]:
                        ready_set.add(str(row[0]).strip())
    finally:
        conn.close()
    ready = [t for t in tables if t in ready_set]
    waiting = [t for t in tables if t not in ready_set]
    return ready, waiting


def query_day_ods_ready(
    cfg: EnvConfig, tables: Sequence[str], first_hour_map: Dict[str, str],
    *, day: Optional[str] = None, conn: Optional[Any] = None
) -> Tuple[List[str], List[str]]:
    """di/df 日终就绪：校验当日自「接入起始小时」起至 23 点 ODS 均 ok/skipped。

    di/df 窗口覆盖整天。期望起始小时由 `first_hour_map`（每表接入起始 key）决定：
    该 key 落在当天（接入当天）→ 起始小时 = 该 key 的小时；落在更早日期或为空 → 起始小时 = 0。
    避免接入当天误把「接入前不存在的小时」当成待加载而超时，同时保留
    稳态下对 0 点延迟的缺口检测。保持 `tables` 原序。
    """
    if not tables:
        return [], []
    done_hours: Dict[str, Set[str]] = {}
    day = day or cfg.bizdate
    own = conn is None
    if own:
        conn = mysql_connect(cfg)
    try:
        with conn.cursor() as cur:
            for chunk in _chunked(tables):
                table_ph = ",".join(["%s"] * len(chunk))
                cur.execute(
                    f"""
                    SELECT src_table, biz_hour_key
                    FROM cdc_load_record
                    WHERE src_instance = %s
                      AND src_schema = %s
                      AND biz_hour_key >= %s
                      AND biz_hour_key <= %s
                      AND layer = 'ods'
                      AND status IN ('ok', 'skipped')
                      AND src_table IN ({table_ph})
                    """,
                    (
                        cfg.instance_name,
                        cfg.src_schema,
                        f"{day}00",
                        f"{day}23",
                        *chunk,
                    ),
                )
                for row in cur.fetchall():
                    if row[0] and row[1]:
                        done_hours.setdefault(str(row[0]).strip(), set()).add(str(row[1]))
    finally:
        if own:
            conn.close()

    def expected_start(table: str) -> int:
        mh = first_hour_map.get(table)
        _validate_first_hour_key(mh, field=f"{table}.first_hour_key")
        if mh and mh[:8] == day:
            return int(mh[8:])
        return 0

    ready: List[str] = []
    waiting: List[str] = []
    for t in tables:
        required = {f"{day}{hour:02d}" for hour in range(expected_start(t), FINAL_DAY_HOUR + 1)}
        if required.issubset(done_hours.get(t, set())):
            ready.append(t)
        else:
            waiting.append(t)
    return ready, waiting


def previous_dwd_requirement(
    cfg: EnvConfig, dwd: DwdTableConfig
) -> Optional[Tuple[str, str]]:
    """返回前置 (layer, biz_hour_key)；首次接入或非日终无需等待。"""
    mode = dwd.table_mode
    if mode not in ("hf", "df", "chain"):
        return None
    if mode == "df":
        if int(cfg.bizhour) != FINAL_DAY_HOUR:
            return None  # 日内仅首次接入补昨日 op=r。
        if dwd.first_hour_key and dwd.first_hour_key[:8] == cfg.bizdate:
            return None  # 接入当天由 op=r 建立昨日基线。
        previous_day = datetime.strptime(cfg.bizdate, "%Y%m%d") - timedelta(days=1)
        return "dwd_df", previous_day.strftime("%Y%m%d") + "23"
    if is_rebuild_hour(cfg, dwd) or dwd.source_first_hour_key == cfg.biz_hour_key:
        return None  # 重建或源表首次接入的小时无需前一小时 DWD。
    previous_hour = datetime.strptime(cfg.biz_hour_key, "%Y%m%d%H") - timedelta(hours=1)
    return f"dwd_{mode}", previous_hour.strftime("%Y%m%d%H")


def _previous_dwd_load_times(
    cfg: EnvConfig, dwd_cfgs: Sequence[DwdTableConfig], conn: Optional[Any] = None
) -> Tuple[Dict[Tuple[str, str], datetime], Dict[Tuple[str, str], str]]:
    """前一周期须已 ok/skipped 且不早于其 ODS（df 为整日）；缺失则等待。"""
    times: Dict[Tuple[str, str], datetime] = {}
    requirements: Dict[Tuple[str, str], List[DwdTableConfig]] = {}
    missing: Dict[Tuple[str, str], str] = {}
    for dwd in dwd_cfgs:
        key = (dwd.src_table, dwd.table_mode)
        requirement = previous_dwd_requirement(cfg, dwd)
        if requirement is None:
            continue
        requirements.setdefault(requirement, []).append(dwd)
        missing[key] = f"{requirement[0]}@{requirement[1]}"
    if not requirements:
        return times, missing

    own = conn is None
    if own:
        conn = mysql_connect(cfg)
    try:
        with conn.cursor() as cur:
            for (layer, hour), group in requirements.items():
                complete_day = set(query_day_ods_ready(
                    cfg, [d.src_table for d in group],
                    day_first_hour_map(group),
                    day=hour[:8], conn=conn,
                )[0]) if layer == "dwd_df" else set()
                day_latest = (
                    _day_ods_latest_times(cfg, [d.src_table for d in group], hour[:8], conn)
                    if layer == "dwd_df" else {}
                )
                for chunk in _chunked([d.src_table for d in group]):
                    table_ph = ",".join(["%s"] * len(chunk))
                    cur.execute(
                        f"""
                        SELECT d.src_table, d.loaded_at
                        FROM cdc_load_record d
                        INNER JOIN cdc_load_record o
                          ON o.src_instance = d.src_instance
                         AND o.src_schema = d.src_schema
                         AND o.src_table = d.src_table
                         AND o.biz_hour_key = d.biz_hour_key
                         AND o.layer = 'ods'
                         AND o.status IN ('ok', 'skipped')
                        WHERE d.src_instance = %s AND d.src_schema = %s
                          AND d.layer = %s AND d.biz_hour_key = %s
                          AND d.status IN ('ok', 'skipped')
                          AND d.loaded_at >= o.loaded_at
                          AND d.src_table IN ({table_ph})
                        """,
                        (cfg.instance_name, cfg.src_schema, layer, hour, *chunk),
                    )
                    for row in cur.fetchall():
                        table = str(row[0]).strip()
                        key = (table, layer[4:])
                        if layer == "dwd_df" and (
                            table not in complete_day or table not in day_latest
                            or row[1] < day_latest[table]
                        ):
                            continue
                        times[key] = row[1]
                        missing.pop(key, None)
    finally:
        if own:
            conn.close()
    return times, missing


def query_previous_dwd_ready(
    cfg: EnvConfig, dwd_cfgs: Sequence[DwdTableConfig]
) -> Tuple[Set[Tuple[str, str]], Dict[Tuple[str, str], str]]:
    """返回前置记录就绪表与等待原因。"""
    times, missing = _previous_dwd_load_times(cfg, dwd_cfgs)
    ready = {
        (d.src_table, d.table_mode) for d in dwd_cfgs
        if previous_dwd_requirement(cfg, d) is None
    }
    return ready | times.keys(), missing


class StarRocksClient:
    def __init__(self, cfg: EnvConfig):
        t0 = time.monotonic()
        client_timeout = max(
            cfg.read_timeout_sec, SR_QUERY_TIMEOUT_SEC + SR_CLIENT_TIMEOUT_SLACK_SEC
        )
        self.conn = pymysql.connect(
            host=cfg.sr_host,
            port=cfg.sr_port,
            user=cfg.sr_user,
            password=cfg.sr_password,
            charset="utf8mb4",
            autocommit=True,
            connect_timeout=30,
            read_timeout=client_timeout,
            write_timeout=client_timeout,
        )
        try:
            self._apply_session_timeouts()
        except Exception:
            self.close()
            raise
        elapsed_ms = int((time.monotonic() - t0) * 1000)
        if elapsed_ms >= 1000:
            LOG.info(
                "starrocks connected host=%s port=%s elapsed_ms=%s",
                cfg.sr_host,
                cfg.sr_port,
                elapsed_ms,
            )

    def _apply_session_timeouts(self) -> None:
        """建连/重连后设置会话超时；仅忽略不受支持的 insert_timeout。"""
        self.execute(f"SET SESSION query_timeout = {SR_QUERY_TIMEOUT_SEC}")
        try:
            self.execute(f"SET SESSION insert_timeout = {SR_QUERY_TIMEOUT_SEC}")
        except pymysql.err.OperationalError as exc:
            if not exc.args or exc.args[0] != 1193:
                raise
            LOG.debug("insert_timeout unsupported on this FE; use query_timeout")
        LOG.info("starrocks session query timeout=%ss", SR_QUERY_TIMEOUT_SEC)

    def ensure_alive(self) -> None:
        """复用连接：存活则仅 ping；断线重连后才重新 SET SESSION。"""
        try:
            if self.conn.open:
                self.conn.ping(reconnect=False)
                return
        except Exception:
            pass
        self.conn.ping(reconnect=True)
        self._apply_session_timeouts()

    def close(self) -> None:
        try:
            self.conn.close()
        except Exception:
            LOG.debug("close connection ignored", exc_info=True)

    def execute(self, sql: str, args: Optional[Sequence[Any]] = None) -> int:
        sql_strip = sql.strip()
        if re.match(r"(?i)^(CREATE|ALTER|DROP|TRUNCATE|INSERT|UPDATE)\b", sql_strip):
            LOG.info("SQL:\n%s", sql_strip)
        else:
            LOG.debug("SQL: %s", sql_strip[:SQL_DEBUG_MAX])
        with self.conn.cursor() as cur:
            cur.execute(sql, args)
            return cur.rowcount if cur.rowcount is not None else -1

    def fetchall(
        self, sql: str, args: Optional[Sequence[Any]] = None
    ) -> List[Dict[str, Any]]:
        with self.conn.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(sql, args)
            return list(cur.fetchall())


# 线程本地复用 SR 连接：同 worker 多模式共享；池大小自然等于活跃线程数。
_SR_TLS = threading.local()
_SR_REGISTRY: Set[StarRocksClient] = set()
_SR_REGISTRY_LOCK = threading.Lock()


def acquire_sr(cfg: EnvConfig) -> StarRocksClient:
    """获取当前线程的 StarRocksClient；工厂被替换（单测）时丢弃旧实例。"""
    factory_id = id(StarRocksClient)
    client = getattr(_SR_TLS, "client", None)
    if client is not None and getattr(_SR_TLS, "factory_id", None) == factory_id:
        try:
            client.ensure_alive()
            return client
        except Exception:
            LOG.warning("sr thread-local ping failed; recreate", exc_info=True)
            _discard_sr(client)
    elif client is not None:
        _discard_sr(client)
    client = StarRocksClient(cfg)
    _SR_TLS.client = client
    _SR_TLS.factory_id = factory_id
    with _SR_REGISTRY_LOCK:
        _SR_REGISTRY.add(client)
    return client


def _discard_sr(client: StarRocksClient) -> None:
    if getattr(_SR_TLS, "client", None) is client:
        _SR_TLS.client = None
        _SR_TLS.factory_id = None
    with _SR_REGISTRY_LOCK:
        _SR_REGISTRY.discard(client)
    try:
        client.close()
    except Exception:
        LOG.debug("discard sr close ignored", exc_info=True)


def close_all_sr() -> None:
    """任务结束关闭本进程登记的全部 SR 连接。"""
    with _SR_REGISTRY_LOCK:
        clients = list(_SR_REGISTRY)
        _SR_REGISTRY.clear()
    for client in clients:
        try:
            client.close()
        except Exception:
            LOG.debug("close sr ignored", exc_info=True)
    _SR_TLS.client = None
    _SR_TLS.factory_id = None


def ensure_source_columns(cfg: EnvConfig) -> None:
    """从控制面 MySQL 成功快照批量读取源语义。"""
    if cfg.datetime_shift_hours == 0 or cfg.schema_latest_ready:
        return
    with cfg.schema_latest_lock:
        if cfg.schema_latest_ready:
            return
        unique = _unique_idents(cfg.schema_latest_tables)
        t0 = time.monotonic()
        loaded, errors = load_source_columns_batch(cfg, unique)
        elapsed_ms = int((time.monotonic() - t0) * 1000)
        cfg.schema_latest_by_table.clear()
        cfg.schema_latest_errors.clear()
        cfg.schema_latest_by_table.update(loaded)
        cfg.schema_latest_errors.update(errors)
        cfg.schema_latest_ready = True
        LOG.info(
            "cdc_schema_latest loaded requested=%s found=%s invalid=%s elapsed_ms=%s",
            len(unique),
            len(loaded),
            len(errors),
            elapsed_ms,
        )
        if errors:
            LOG.error(
                "cdc_schema_latest invalid columns_json count=%s items=%s",
                len(errors),
                _waiting_log(sorted(errors)),
            )


def datetime_shift_columns_from_latest(
    parsed: Sequence[Any],
    columns: Sequence[str],
    pk_columns: Sequence[str] = (),
    table: str = "",
) -> FrozenSet[str]:
    """cdc_schema_latest 中 DATETIME（含 DATETIME(n)）且在本模式成功快照、非主键的列。

    主键不转：cur/chain JOIN 与 hf/df 上一快照并集都按 PK 对齐，转了会错位。
    """
    by_lower = {c.lower(): c for c in columns}
    pk_lower = {p.lower() for p in pk_columns}
    out: List[str] = []
    seen = set()
    skipped_pk: List[str] = []
    for item in parsed:
        if not isinstance(item, dict):
            continue
        name = str(item.get("name") or "").strip()
        if not name or not _is_mysql_datetime_type(_column_mysql_type(item)):
            continue
        mapped = by_lower.get(name.lower())
        if mapped is None or mapped.lower() in seen:
            continue
        seen.add(mapped.lower())
        if mapped.lower() in pk_lower:
            skipped_pk.append(mapped)
            continue
        out.append(mapped)
    if skipped_pk:
        LOG.warning(
            "datetime shift skip pk columns=%s table=%s",
            skipped_pk,
            table,
        )
    return frozenset(out)


def resolve_track_columns(dwd: DwdTableConfig, columns: Sequence[str]) -> List[str]:
    pk = {c.lower() for c in dwd.pk_columns}
    if dwd.track_columns:
        by = {c.lower(): c for c in columns}
        out: List[str] = []
        for name in dwd.track_columns:
            hit = by.get(name.lower())
            if hit is None:
                raise RuntimeError(
                    f"track column {name!r} not in successful snapshot for {dwd.src_table}"
                )
            out.append(hit)
        return out
    return [c for c in columns if c.lower() not in pk]


def ods_latest_pk_sql(
    cfg: EnvConfig, dwd: DwdTableConfig, columns: Sequence[str]
) -> str:
    pks = col_list(dwd.pk_columns)
    biz = col_list(columns)
    return f"""
SELECT {biz}, `__cdc_op`, `__cdc_ts`, `__cdc_seq`
FROM (
    SELECT {biz}, `__cdc_op`, `__cdc_ts`, `__cdc_seq`,
           row_number() OVER (
               PARTITION BY {pks} ORDER BY `__cdc_seq` DESC
           ) AS rn
    FROM {ods_fqn(cfg, dwd.src_table)}
    WHERE {ods_window_pred(cfg, dwd.table_mode)}
) t
WHERE rn = 1
""".strip()


def ods_snapshot_r_sql(
    cfg: EnvConfig, dwd: DwdTableConfig, columns: Sequence[str]
) -> str:
    """接入当前小时 ODS 窗口内的 op=r，按 PK 折叠。"""
    pks = col_list(dwd.pk_columns)
    biz = col_list(columns)
    return f"""
SELECT {biz}, `__cdc_op`, `__cdc_ts`, `__cdc_seq`
FROM (
    SELECT {biz}, `__cdc_op`, `__cdc_ts`, `__cdc_seq`,
           row_number() OVER (
               PARTITION BY {pks} ORDER BY `__cdc_seq` DESC
           ) AS rn
    FROM {ods_fqn(cfg, dwd.src_table)}
    WHERE `__cdc_op` = '{SNAPSHOT_OP}'
      AND `__oss_part_ts` = {cfg.part_ts_sql}
) t
WHERE rn = 1
""".strip()


def build_di_df_first_access_sql(
    cfg: EnvConfig,
    dwd: DwdTableConfig,
    columns: Sequence[str],
    shift_cols: AbstractSet[str],
) -> str:
    """首次接入当前小时：把本小时 ODS op=r 按 PK 折叠后写入昨日 ds。"""
    target = dwd_fqn(cfg, dwd)
    insert_cols = (
        "`ds`, "
        + col_list(columns)
        + ", `__cdc_op`, `__cdc_ts`, `__cdc_seq`, `__is_deleted`, `__etl_ts`"
    )
    select_biz = col_select_sql(
        columns,
        "s",
        shift_cols=shift_cols,
        shift_hours=cfg.datetime_shift_hours,
    )
    yesterday_ds = f"date_sub({cfg.day_ts_sql}, INTERVAL 1 DAY)"
    return f"""
INSERT INTO {target} (
    {insert_cols}
)
SELECT
    {yesterday_ds} AS `ds`,
    {select_biz},
    s.`__cdc_op`,
    s.`__cdc_ts`,
    s.`__cdc_seq`,
    0 AS `__is_deleted`,
    current_timestamp()
FROM (
    {ods_snapshot_r_sql(cfg, dwd, columns)}
) s
""".strip()


def build_cur_sql(
    cfg: EnvConfig,
    dwd: DwdTableConfig,
    columns: Sequence[str],
    shift_cols: AbstractSet[str],
) -> str:
    target = dwd_fqn(cfg, dwd)
    insert_cols = col_list(columns) + ", `__cdc_op`, `__cdc_ts`, `__cdc_seq`, `__is_deleted`, `__etl_ts`"
    select_biz = col_select_sql(
        columns,
        "s",
        shift_cols=shift_cols,
        shift_hours=cfg.datetime_shift_hours,
    )
    return f"""
INSERT INTO {target} (
    {insert_cols}
)
SELECT
    {select_biz},
    s.`__cdc_op`,
    s.`__cdc_ts`,
    s.`__cdc_seq`,
    CASE WHEN s.`__cdc_op` = 'd' THEN 1 ELSE 0 END AS `__is_deleted`,
    current_timestamp()
FROM (
    {ods_latest_pk_sql(cfg, dwd, columns)}
) s
LEFT JOIN {target} d
  ON {pk_eq_sql("d", "s", dwd.pk_columns)}
WHERE {pk_null_sql("d", dwd.pk_columns)} OR s.`__cdc_seq` >= d.`__cdc_seq`
""".strip()


def build_hi_di_sql(
    cfg: EnvConfig,
    dwd: DwdTableConfig,
    columns: Sequence[str],
    shift_cols: AbstractSet[str],
) -> str:
    target = dwd_fqn(cfg, dwd)
    part_col = "dh" if dwd.table_mode == "hi" else "ds"
    part_expr = cfg.part_ts_sql if dwd.table_mode == "hi" else cfg.day_ts_sql
    insert_cols = (
        f"`{part_col}`, "
        + col_list(columns)
        + ", `__cdc_op`, `__cdc_ts`, `__cdc_seq`, `__is_deleted`, `__etl_ts`"
    )
    select_biz = col_select_sql(
        columns,
        "s",
        shift_cols=shift_cols,
        shift_hours=cfg.datetime_shift_hours,
    )
    return f"""
INSERT INTO {target} (
    {insert_cols}
)
SELECT
    {part_expr} AS `{part_col}`,
    {select_biz},
    s.`__cdc_op`,
    s.`__cdc_ts`,
    s.`__cdc_seq`,
    CASE WHEN s.`__cdc_op` = 'd' THEN 1 ELSE 0 END AS `__is_deleted`,
    current_timestamp()
FROM (
    {ods_latest_pk_sql(cfg, dwd, columns)}
) s
""".strip()


def build_hf_df_sql(
    cfg: EnvConfig,
    dwd: DwdTableConfig,
    columns: Sequence[str],
    shift_cols: AbstractSet[str],
) -> str:
    target = dwd_fqn(cfg, dwd)
    part_col = "dh" if dwd.table_mode == "hf" else "ds"
    part_expr = cfg.part_ts_sql if dwd.table_mode == "hf" else cfg.day_ts_sql
    prev_expr = (
        f"date_sub({cfg.part_ts_sql}, INTERVAL 1 HOUR)"
        if dwd.table_mode == "hf"
        else f"date_sub({cfg.day_ts_sql}, INTERVAL 1 DAY)"
    )
    biz = col_list(columns)
    biz_s = col_select_sql(
        columns,
        "s",
        shift_cols=shift_cols,
        shift_hours=cfg.datetime_shift_hours,
    )
    insert_cols = (
        f"`{part_col}`, {biz}, `__cdc_op`, `__cdc_ts`, `__cdc_seq`, `__is_deleted`, `__etl_ts`"
    )
    return f"""
INSERT INTO {target} (
    {insert_cols}
)
WITH prev_snapshot AS (
    SELECT
        {biz}, `__cdc_op`, `__cdc_ts`, `__cdc_seq`, `__is_deleted`,
        '0' AS `__cdc_seq_proxy`, 0 AS src_priority
    FROM {target}
    WHERE `{part_col}` = {prev_expr}
),
window_events AS (
    SELECT
        {biz_s},
        s.`__cdc_op`,
        s.`__cdc_ts`,
        s.`__cdc_seq`,
        CASE WHEN s.`__cdc_op` = 'd' THEN 1 ELSE 0 END AS `__is_deleted`,
        ifnull(s.`__cdc_seq`, '0') AS `__cdc_seq_proxy`,
        1 AS src_priority
    FROM (
        {ods_latest_pk_sql(cfg, dwd, columns)}
    ) s
),
ranked AS (
    SELECT *,
           row_number() OVER (
               PARTITION BY {col_list(dwd.pk_columns)}
               ORDER BY src_priority DESC, `__cdc_seq_proxy` DESC
           ) AS rn
    FROM (
        SELECT * FROM window_events
        UNION ALL
        SELECT * FROM prev_snapshot
    ) u
)
SELECT
    {part_expr} AS `{part_col}`,
    {biz}, `__cdc_op`, `__cdc_ts`, `__cdc_seq`, `__is_deleted`,
    current_timestamp()
FROM ranked
WHERE rn = 1
""".strip()


def chain_temp_table(cfg: EnvConfig, dwd: DwdTableConfig) -> str:
    raw = f"tmpd_{dwd.src_table}_{cfg.instance_name}_{cfg.biz_hour_key}"
    if len(raw) <= 64 and IDENT_RE.match(raw):
        return raw
    return f"tmpd_{dwd.src_table[:18]}_{cfg.biz_hour_key}"


def run_chain(
    sr: StarRocksClient,
    cfg: EnvConfig,
    dwd: DwdTableConfig,
    columns: Sequence[str],
    shift_cols: AbstractSet[str],
) -> int:
    target = dwd_fqn(cfg, dwd)
    tmp = quote_fqn(dwd.business_db, chain_temp_table(cfg, dwd))
    track = resolve_track_columns(dwd, columns)
    biz = col_list(columns)
    # 开链写入 ODS 未纠偏 hash；关链只比已落库 __row_hash（无存量空 hash 行）
    hash_changed = "h.`__row_hash` <> d.row_hash"
    affected = 0
    sr.execute(f"DROP TABLE IF EXISTS {tmp}")
    try:
        affected += sr.execute(
            f"""
CREATE TABLE {tmp} AS
SELECT
    {biz},
    `__cdc_op`, `__cdc_ts`, `__cdc_seq`,
    from_unixtime(`__cdc_ts` / 1000) AS event_ts,
    {row_hash_sql(track)} AS row_hash
FROM (
    {ods_latest_pk_sql(cfg, dwd, columns)}
) t
""".strip()
        )
        affected += sr.execute(
            f"""
UPDATE {target}
SET
    `eff_end_ts` = d.event_ts,
    `is_current` = 0,
    `__etl_ts` = current_timestamp()
FROM {tmp} d
INNER JOIN {target} h
    ON {pk_eq_sql("h", "d", dwd.pk_columns)}
   AND h.`is_current` = 1
WHERE d.`__cdc_op` = 'd'
   OR (
       d.`__cdc_op` IN ('c', 'u', 'r')
       AND {hash_changed}
   )
""".strip()
        )
        affected += sr.execute(
            f"""
INSERT INTO {target} (
    {biz}, `__cdc_op`, `__cdc_ts`, `__cdc_seq`,
    `eff_start_ts`, `eff_end_ts`, `is_current`, `__row_hash`, `__etl_ts`
)
SELECT
    {col_select_sql(
        columns,
        "d",
        shift_cols=shift_cols,
        shift_hours=cfg.datetime_shift_hours,
    )},
    d.`__cdc_op`,
    d.`__cdc_ts`,
    d.`__cdc_seq`,
    d.event_ts AS `eff_start_ts`,
    cast('{EFF_END_SENTINEL}' AS DATETIME) AS `eff_end_ts`,
    1 AS `is_current`,
    d.row_hash AS `__row_hash`,
    current_timestamp()
FROM {tmp} d
LEFT JOIN {target} h
    ON {pk_eq_sql("h", "d", dwd.pk_columns)}
   AND h.`is_current` = 1
WHERE d.`__cdc_op` IN ('c', 'u', 'r')
  AND (
      {pk_null_sql("h", dwd.pk_columns)}
      OR {hash_changed}
  )
""".strip()
        )
    finally:
        sr.execute(f"DROP TABLE IF EXISTS {tmp}")
    return affected


def clear_rebuild_table(sr: StarRocksClient, cfg: EnvConfig, dwd: DwdTableConfig) -> None:
    if is_rebuild_hour(cfg, dwd):
        # hf/df also discard every old partition: no stale snapshot may enter the baseline.
        sr.execute(f"TRUNCATE TABLE {dwd_fqn(cfg, dwd)}")


def _backfill_yesterday_r_impl(cfg: EnvConfig, dwd: DwdTableConfig) -> TableLoadResult:
    """di 接入或 df 接入/重建小时：用本小时 ODS op=r 补昨日 ds。"""
    try:
        sr = acquire_sr(cfg)
        LOG.info(
            "first-access backfill yesterday op=r table=%s mode=%s hour=%s",
            dwd.src_table,
            dwd.table_mode,
            cfg.biz_hour_key,
        )
        columns = load_success_columns(cfg, dwd.src_table, dwd.table_mode)
        col_by_lower = {c.lower(): c for c in columns}
        resolved_pk = []
        missing_pk = []
        for col in dwd.pk_columns:
            mapped = col_by_lower.get(col.lower())
            if mapped is None:
                missing_pk.append(col)
            else:
                resolved_pk.append(mapped)
        if missing_pk:
            raise RuntimeError(
                f"pk columns not in successful snapshot: {missing_pk} table={dwd.src_table}"
            )
        dwd.pk_columns = resolved_pk
        ensure_source_columns(cfg)
        shift_cols = load_datetime_shift_columns(
            cfg, dwd.src_table, columns, dwd.pk_columns
        )
        clear_rebuild_table(sr, cfg, dwd)
        affected = sr.execute(build_di_df_first_access_sql(cfg, dwd, columns, shift_cols))
        LOG.info(
            "first-access backfill done table=%s mode=%s affected≈%s",
            dwd.src_table,
            dwd.table_mode,
            affected,
        )
        if affected == 0:
            return TableLoadResult(
                table=dwd.src_table,
                table_mode=dwd.table_mode,
                status="skipped",
                message="首次接入本小时 ODS 无 op=r，未补昨日分区",
                rows_hint=0,
                clear_mode="skip",
            )
        return TableLoadResult(
            table=dwd.src_table,
            table_mode=dwd.table_mode,
            status="ok",
            message=f"首次接入补昨日分区 op=r affected≈{affected}",
            rows_hint=affected,
            clear_mode="upsert",
        )
    except Exception as exc:
        LOG.exception(
            "first-access backfill failed table=%s mode=%s",
            dwd.src_table,
            dwd.table_mode,
        )
        return TableLoadResult(
            table=dwd.src_table,
            table_mode=dwd.table_mode,
            status="failed",
            message=str(exc),
        )


def process_dwd_table(cfg: EnvConfig, dwd: DwdTableConfig) -> TableLoadResult:
    """di 接入或 df 接入/重建小时先补昨日 op=r；日终仍走 load_one。"""
    if dwd.table_mode in DAY_MODES and is_access_hour(cfg, dwd):
        bf = backfill_yesterday_r(cfg, dwd)
        if bf.status == "failed":
            return bf
        if int(cfg.bizhour) != FINAL_DAY_HOUR:
            return bf
    return load_one(cfg, dwd)


def _load_one_impl(cfg: EnvConfig, dwd: DwdTableConfig) -> TableLoadResult:
    try:
        sr = acquire_sr(cfg)
        LOG.info(
            "dwd load table=%s mode=%s hour=%s db=%s",
            dwd.src_table,
            dwd.table_mode,
            cfg.biz_hour_key,
            dwd.business_db,
        )
        columns = load_success_columns(cfg, dwd.src_table, dwd.table_mode)
        col_by_lower = {c.lower(): c for c in columns}
        resolved_pk = []
        missing_pk = []
        for col in dwd.pk_columns:
            mapped = col_by_lower.get(col.lower())
            if mapped is None:
                missing_pk.append(col)
            else:
                resolved_pk.append(mapped)
        if missing_pk:
            raise RuntimeError(
                f"pk columns not in successful snapshot: {missing_pk} table={dwd.src_table}"
            )
        dwd.pk_columns = resolved_pk
        if dwd.track_columns:
            resolved_track = []
            missing_track = []
            for col in dwd.track_columns:
                mapped = col_by_lower.get(col.lower())
                if mapped is None:
                    missing_track.append(col)
                else:
                    resolved_track.append(mapped)
            if missing_track:
                raise RuntimeError(
                    f"track columns not in successful snapshot: {missing_track} table={dwd.src_table}"
                )
            dwd.track_columns = resolved_track
        mode = dwd.table_mode
        if mode != "df":  # df was already cleared before yesterday's backfill.
            clear_rebuild_table(sr, cfg, dwd)
        if mode in ("cur", "chain") and not ods_window_has_rows(sr, cfg, dwd):
            LOG.info(
                "ods window empty; skip current/chain table=%s mode=%s",
                dwd.src_table,
                mode,
            )
            return TableLoadResult(
                table=dwd.src_table,
                table_mode=mode,
                status="skipped",
                message="ods window has no rows; skip empty hour",
                rows_hint=0,
                clear_mode="skip",
            )
        if mode in ("hi", "di") and not ods_window_has_rows(sr, cfg, dwd):
            LOG.info(
                "ods window empty; skip new partition table=%s mode=%s",
                dwd.src_table,
                mode,
            )
            return TableLoadResult(
                table=dwd.src_table,
                table_mode=mode,
                status="skipped",
                message="ods window has no rows; skip empty partition",
                rows_hint=0,
                clear_mode="skip",
            )
        if mode in ("hf", "df"):
            ods_ok = ods_window_has_rows(sr, cfg, dwd)
            prev_ok = prev_snapshot_has_rows(sr, cfg, dwd)
            if not ods_ok and not prev_ok:
                LOG.info(
                    "ods window and prev snapshot empty; skip table=%s mode=%s",
                    dwd.src_table,
                    mode,
                )
                return TableLoadResult(
                    table=dwd.src_table,
                    table_mode=mode,
                    status="skipped",
                    message="no ods rows and no prev snapshot; skip empty partition",
                    rows_hint=0,
                    clear_mode="skip",
                )
        ensure_source_columns(cfg)
        shift_cols = load_datetime_shift_columns(
            cfg, dwd.src_table, columns, dwd.pk_columns
        )
        if cfg.datetime_shift_hours:
            LOG.info(
                "datetime shift hours=%s cols=%s table=%s",
                cfg.datetime_shift_hours,
                sorted(shift_cols),
                dwd.src_table,
            )
        if mode == "chain":
            affected = run_chain(sr, cfg, dwd, columns, shift_cols)
        elif mode == "cur":
            affected = sr.execute(build_cur_sql(cfg, dwd, columns, shift_cols))
        elif mode in ("hi", "di"):
            affected = sr.execute(build_hi_di_sql(cfg, dwd, columns, shift_cols))
        elif mode in ("hf", "df"):
            affected = sr.execute(build_hf_df_sql(cfg, dwd, columns, shift_cols))
        else:
            raise ValueError(f"unsupported table_mode: {mode!r}")
        LOG.info(
            "dwd load done table=%s mode=%s affected≈%s",
            dwd.src_table,
            mode,
            affected,
        )
        return TableLoadResult(
            table=dwd.src_table,
            table_mode=mode,
            status="ok",
            rows_hint=affected,
            clear_mode="upsert",
        )
    except Exception as exc:
        LOG.exception("dwd load failed table=%s mode=%s", dwd.src_table, dwd.table_mode)
        return TableLoadResult(
            table=dwd.src_table,
            table_mode=dwd.table_mode,
            status="failed",
            message=str(exc),
        )


def _persist_load_records_impl(
    cfg: EnvConfig,
    results: Sequence[TableLoadResult],
    dwd_cfgs: Sequence[DwdTableConfig],
    conn: Optional[Any] = None,
) -> None:
    if not results:
        return
    lookup_sql = """
        SELECT d.status, d.loaded_at, o.loaded_at
        FROM cdc_load_record d
        LEFT JOIN cdc_load_record o
          ON o.src_instance = d.src_instance
         AND o.src_schema = d.src_schema
         AND o.src_table = d.src_table
         AND o.biz_hour_key = d.biz_hour_key
         AND o.layer = 'ods'
         AND o.status IN ('ok', 'skipped')
        WHERE d.src_instance = %s AND d.src_schema = %s AND d.src_table = %s
          AND d.layer = %s AND d.biz_hour_key = %s
    """
    upsert_sql = """
        INSERT INTO cdc_load_record (
            src_instance, src_schema, src_table, layer, biz_hour_key,
            status, clear_mode, rows_hint, message, loaded_at
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            status = VALUES(status),
            clear_mode = VALUES(clear_mode),
            rows_hint = VALUES(rows_hint),
            message = VALUES(message),
            loaded_at = VALUES(loaded_at)
    """
    own = conn is None
    if own:
        conn = mysql_connect(cfg)
    try:
        configs = {(d.src_table, d.table_mode): d for d in dwd_cfgs}
        predecessors, _ = _previous_dwd_load_times(cfg, dwd_cfgs, conn=conn)
        daily = [
            d for d in dwd_cfgs
            if d.table_mode == "df" and int(cfg.bizhour) == FINAL_DAY_HOUR
        ]
        complete_day = set(query_day_ods_ready(
            cfg, [d.src_table for d in daily],
            day_first_hour_map(daily),
            conn=conn,
        )[0])
        day_latest = _day_ods_latest_times(
            cfg, [d.src_table for d in daily], cfg.bizdate, conn,
        )
        with conn.cursor() as cur:
            kept = 0
            written = 0
            for r in results:
                key = (r.table, r.table_mode)
                requirement = previous_dwd_requirement(cfg, configs[key])
                predecessor_time = predecessors.get(key) if requirement else None
                if r.status not in ("ok", "failed", "skipped"):
                    LOG.error(
                        "illegal load status coerced to failed table=%s mode=%s status=%r",
                        r.table,
                        r.table_mode,
                        r.status,
                    )
                    r.status = "failed"
                if r.status in LOAD_KEEP_STATUSES and requirement and predecessor_time is None:
                    r.status = "failed"
                    r.message = (
                        f"previous {requirement[0]}@{requirement[1]} "
                        "became unavailable before persistence"
                    )
                    r.clear_mode = ""
                    r.rows_hint = None
                if (
                    r.status in LOAD_KEEP_STATUSES
                    and r.table_mode == "df"
                    and int(cfg.bizhour) == FINAL_DAY_HOUR
                    and r.table not in complete_day
                ):
                    r.status = "failed"
                    r.message = "day ODS became incomplete before DWD persistence"
                    r.clear_mode = ""
                    r.rows_hint = None
                layer = f"dwd_{r.table_mode}"
                cur.execute(
                    lookup_sql,
                    (
                        cfg.instance_name,
                        cfg.src_schema,
                        r.table,
                        layer,
                        cfg.biz_hour_key,
                    ),
                )
                existing = cur.fetchone()
                # 本次失败一律覆盖旧成功，避免物理写入失败后继续暴露旧 ok。
                # 本次成功时，仅保留晚于 ODS 和有效前置 DWD 的并发成功记录。
                if (
                    r.status in LOAD_KEEP_STATUSES
                    and existing
                    and existing[0] in LOAD_KEEP_STATUSES
                    and existing[1] is not None
                    and existing[2] is not None
                    and existing[1] >= existing[2]
                    and (
                        r.table_mode != "df" or int(cfg.bizhour) != FINAL_DAY_HOUR
                        or (
                            r.table in complete_day
                            and r.table in day_latest
                            and existing[1] >= day_latest[r.table]
                        )
                    )
                    and (
                        requirement is None or (
                            predecessor_time is not None
                            and existing[1] >= predecessor_time
                        )
                    )
                ):
                    kept += 1
                    continue
                loaded_at = datetime.now(timezone.utc).replace(tzinfo=None)
                cur.execute(
                    upsert_sql,
                    (
                        cfg.instance_name,
                        cfg.src_schema,
                        r.table,
                        layer,
                        cfg.biz_hour_key,
                        r.status,
                        r.clear_mode or "",
                        r.rows_hint,
                        (r.message or "")[:1024] or None,
                        loaded_at,
                    ),
                )
                written += 1
        if kept:
            LOG.info(
                "load records persisted written=%s kept=%s layer=dwd_*",
                written,
                kept,
            )
        else:
            LOG.info("load records persisted count=%s layer=dwd_*", written)
    finally:
        if own:
            conn.close()


def _result_from_future(fut, dwd: DwdTableConfig) -> Optional[TableLoadResult]:
    if fut.cancelled():
        return None
    try:
        return fut.result()
    except CancelledError:
        return None
    except Exception as exc:
        LOG.exception(
            "dwd load worker crashed table=%s mode=%s",
            dwd.src_table,
            dwd.table_mode,
        )
        return TableLoadResult(
            table=dwd.src_table,
            table_mode=dwd.table_mode,
            status="failed",
            message=str(exc),
        )


def load_dwd_tables(
    cfg: EnvConfig, dwd_cfgs: Sequence[DwdTableConfig]
) -> List[TableLoadResult]:
    """串行加载一批已就绪的 DWD 表；并发由 run() 表级流水线负责。"""
    if not dwd_cfgs:
        return []
    results: List[TableLoadResult] = []
    config_by_key = {(d.src_table, d.table_mode): d for d in dwd_cfgs}
    conn = mysql_connect(cfg)
    try:
        for dwd in dwd_cfgs:
            r = process_dwd_table(cfg, dwd)
            persist_load_records(
                cfg, [r], [config_by_key[(r.table, r.table_mode)]], conn=conn
            )
            results.append(r)
            if r.status == "failed" and not cfg.continue_on_table_error:
                break
        return results
    finally:
        conn.close()


def _run_prepared(cfg: EnvConfig, dwd_cfgs: Sequence[DwdTableConfig]) -> List[TableLoadResult]:
    if not dwd_cfgs:
        LOG.info("no responsible dwd tables for hour=%s; skip", cfg.biz_hour_key)
        return []

    cfg.schema_latest_tables = _unique_idents(_unique_src_tables(dwd_cfgs))
    cfg.schema_latest_ready = False

    pending: List[DwdTableConfig] = list(dwd_cfgs)
    done: Dict[Tuple[str, str], TableLoadResult] = {}
    already = query_prior_dwd_loads(cfg, pending)
    if already:
        LOG.info(
            "skip already loaded dwd count=%s items=%s",
            len(already),
            _waiting_log(
                [
                    f"{d.src_table}:{d.table_mode}"
                    for d in dwd_cfgs
                    if (d.src_table, d.table_mode) in already
                ]
            ),
        )
        done.update(already)
        pending = [d for d in pending if (d.src_table, d.table_mode) not in already]
    wait_used = 0
    interval = cfg.readiness_poll_interval_sec
    abort_remaining = False
    persist_later: List[TableLoadResult] = []
    day_final = int(cfg.bizhour) == FINAL_DAY_HOUR
    if not day_final:
        access_hour_day = [
            d for d in pending if d.table_mode in DAY_MODES and is_access_hour(cfg, d)
        ]
        intraday_skips = [
            d
            for d in pending
            if d.table_mode in DAY_MODES and not is_access_hour(cfg, d)
        ]
        for d in intraday_skips:
            rec = _intraday_skip(cfg, d)
            done[(d.src_table, d.table_mode)] = rec
            persist_later.append(rec)
        if access_hour_day:
            LOG.info(
                "day modes first-access backfill hour=%s count=%s items=%s",
                cfg.biz_hour_key,
                len(access_hour_day),
                _waiting_log(
                    [f"{d.src_table}:{d.table_mode}" for d in access_hour_day]
                ),
            )
        if intraday_skips:
            LOG.info(
                "day modes skipped intraday hour=%s count=%s items=%s",
                cfg.biz_hour_key,
                len(intraday_skips),
                _waiting_log([f"{d.src_table}:{d.table_mode}" for d in intraday_skips]),
            )
        pending = [d for d in pending if (d.src_table, d.table_mode) not in done]

    while pending:
        hourly_pending = [d for d in pending if d.table_mode not in DAY_MODES]
        access_pending = [
            d for d in pending if d.table_mode in DAY_MODES and not day_final
        ]
        day_pending = [
            d for d in pending if d.table_mode in DAY_MODES and day_final
        ]
        ready_hourly, waiting_hourly = query_ods_ready(
            cfg, _unique_src_tables(hourly_pending + access_pending)
        )
        # di and df can have different start hours for the same source table.
        ready_day_keys: Set[Tuple[str, str]] = set()
        waiting_day: List[str] = []
        for mode in ("di", "df"):
            mode_pending = [d for d in day_pending if d.table_mode == mode]
            mode_ready, mode_waiting = query_day_ods_ready(
                cfg, _unique_src_tables(mode_pending), day_first_hour_map(mode_pending)
            )
            ready_day_keys.update((name, mode) for name in mode_ready)
            waiting_day.extend(f"{name}:{mode}" for name in mode_waiting)
        ods_ready = (
            [d for d in hourly_pending if d.src_table in set(ready_hourly)]
            + [d for d in access_pending if d.src_table in set(ready_hourly)]
            + [d for d in day_pending if (d.src_table, d.table_mode) in ready_day_keys]
        )
        previous_ready, previous_waiting = query_previous_dwd_ready(cfg, ods_ready)
        ready = [
            d for d in ods_ready if (d.src_table, d.table_mode) in previous_ready
        ]
        waiting_tables = waiting_hourly + waiting_day + [
            f"{table}:{mode}:waiting {requirement}"
            for (table, mode), requirement in previous_waiting.items()
        ]
        if ready:
            LOG.info(
                "ods and previous dwd ready batch ready=%s waiting=%s items=%s",
                len(ready),
                len(waiting_tables),
                _waiting_log([f"{d.src_table}:{d.table_mode}" for d in ready]),
            )
            batch = load_dwd_tables(cfg, ready)
            for r in batch:
                done[(r.table, r.table_mode)] = r
            pending = [
                d for d in pending if (d.src_table, d.table_mode) not in done
            ]
            if any(r.status == "failed" for r in batch) and not cfg.continue_on_table_error:
                abort_remaining = True
                break
            continue

        remaining_wait = cfg.readiness_wait_timeout_sec - wait_used
        if remaining_wait <= 0:
            LOG.error(
                "ods/previous dwd load record timeout hour=%s tables=%s",
                cfg.biz_hour_key,
                _waiting_log(waiting_tables),
            )
            for d in pending:
                done[(d.src_table, d.table_mode)] = TableLoadResult(
                    table=d.src_table,
                    table_mode=d.table_mode,
                    status="failed",
                    message=(
                        f"previous {previous_waiting[(d.src_table, d.table_mode)]} "
                        "not ready before readiness_wait_timeout_sec; skip DWD"
                        if (d.src_table, d.table_mode) in previous_waiting
                        else "ods load record not ready before "
                        "readiness_wait_timeout_sec; skip DWD to avoid incomplete hour"
                    ),
                )
                persist_later.append(done[(d.src_table, d.table_mode)])
            pending = []
            break

        sleep_sec = min(interval, remaining_wait)
        LOG.info(
            "waiting ods/previous dwd load record hour=%s count=%s sleep=%.0fs "
            "remaining_wait=%.0fs tables=%s",
            cfg.biz_hour_key,
            len(waiting_tables),
            sleep_sec,
            remaining_wait,
            _waiting_log(waiting_tables),
        )
        time.sleep(sleep_sec)
        wait_used += sleep_sec

    if abort_remaining:
        for d in pending:
            rec = TableLoadResult(
                table=d.src_table,
                table_mode=d.table_mode,
                status="failed",
                message="not processed due to earlier table failure",
            )
            done[(d.src_table, d.table_mode)] = rec
            persist_later.append(rec)

    persist_load_records(cfg, persist_later, dwd_cfgs)

    ordered: List[TableLoadResult] = []
    for d in dwd_cfgs:
        item = done.get((d.src_table, d.table_mode))
        if item is not None:
            ordered.append(item)
        else:
            ordered.append(
                TableLoadResult(
                    table=d.src_table,
                    table_mode=d.table_mode,
                    status="failed",
                    message="not processed due to earlier table failure",
                )
            )
    return ordered


def summarize(results: Sequence[TableLoadResult]) -> int:
    failed = [r for r in results if r.status == "failed"]
    LOG.info(
        "dwd load summary ok=%s failed=%s details=%s",
        len([r for r in results if r.status == "ok"]),
        len(failed),
        [
            {
                "table": r.table,
                "mode": r.table_mode,
                "status": r.status,
                "clear_mode": r.clear_mode,
                "rows_hint": r.rows_hint,
                "message": r.message[:200],
            }
            for r in results
        ],
    )
    if failed:
        names = ",".join(f"{r.table}:{r.table_mode}" for r in failed)
        LOG.error("cdc_dwd_load failed: %s", names)
        return 1
    return 0


def main() -> int:
    try:
        cfg = EnvConfig.from_env()
        dwd_cfgs = load_dwd_table_configs(cfg)
        LOG.info(
            "start cdc_dwd_load instance=%s schema=%s dwd=%s hour=%s "
            "datetime_shift_hours=%s "
            "readiness_poll_interval_sec=%s readiness_wait_timeout_sec=%s",
            cfg.instance_name,
            cfg.src_schema,
            [f"{d.src_table}:{d.table_mode}" for d in dwd_cfgs],
            cfg.biz_hour_key,
            cfg.datetime_shift_hours,
            cfg.readiness_poll_interval_sec,
            cfg.readiness_wait_timeout_sec,
        )
        results = run(cfg, dwd_cfgs)
        rc = summarize(results)
        if rc == 0:
            LOG.info("cdc_dwd_load finished successfully")
        return rc
    except Exception:
        LOG.exception("cdc_dwd_load aborted")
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

# BEGIN GENERATED LOAD EVOLUTION RUNTIME
schema_load_evolution = _metadata_types.ModuleType(__name__ + '.schema_load_evolution')
_metadata_sys.modules[schema_load_evolution.__name__] = schema_load_evolution
exec(compile(r'''from __future__ import annotations
import logging
import re
import time
from dataclasses import dataclass, replace
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple
import pymysql
import types as _metadata_types
LOG = logging.getLogger(__name__)
EnvConfig = Any
LOG = logging.getLogger("cdc_schema_evolve")
_SR_INT_WIDEN_RANK = {
    "TINYINT": 1,
    "SMALLINT": 2,
    "INT": 3,
    "BIGINT": 4,
    "LARGEINT": 5,
}
_SR_TYPE_RE = re.compile(
    r"^([a-zA-Z]+)(?:\((\d+)(?:,\s*(\d+))?\))?",
    re.IGNORECASE,
)
SR_STRING_LEN = 65533
SCHEMA_CHANGE_WAIT_TIMEOUT_SEC = 7200
SCHEMA_CHANGE_WARN_AFTER_SEC = 1800
SCHEMA_CHANGE_POLL_INTERVAL_SEC = 5
_SCHEMA_CHANGE_FINAL_STATES = frozenset({"finished", "cancelled"})
_SCHEMA_CHANGE_IN_PROGRESS_MARKERS = (
    "schema change operation is in progress",
    "another schema change",
)
DWD_TABLE_PREFIX = "ods_cdc"
DWD_DATAPHIN_DEV_DB_SUFFIX = "_dev"
DWD_HOUR_MODES = frozenset({"hi", "hf"})
DEFAULT_DWD_HOUR_PARTITION_LIVE_NUMBER = 720
DEFAULT_DWD_DAY_PARTITION_LIVE_NUMBER = 90
DWD_TECH_COLUMNS = frozenset(
    {
        "dh",
        "ds",
        "__cdc_op",
        "__cdc_ts",
        "__cdc_seq",
        "__is_deleted",
        "__etl_ts",
        "eff_start_ts",
        "eff_end_ts",
        "is_current",
        "__row_hash",
    }
)
CHAIN_ROW_HASH_COL = "__row_hash"
CHAIN_ROW_HASH_DDL = (
    "`__row_hash` VARCHAR(32) NULL COMMENT "
    "'track_columns 的 md5；开链写入，关链比较不再现算业务列'"
)
SQL_DEBUG_MAX = 1200
@dataclass
class DwdTableConfig:
    src_table: str
    table_mode: str
    business_db: str
    pk_columns: List[str]
    track_columns: List[str]
    partition_live_number: Optional[int]
def dwd_dataphin_dev_db(business_db: str) -> str:
    """Dataphin dev 项目物理库：生产库名加 _dev。已是 _dev 则原样返回。"""
    if business_db.lower().endswith(DWD_DATAPHIN_DEV_DB_SUFFIX):
        return business_db
    return f"{business_db}{DWD_DATAPHIN_DEV_DB_SUFFIX}"
def dwd_target_dbs(business_db: str) -> List[str]:
    """DWD DDL 目标库：pro-dev 的 business_db + Dataphin dev 的 {business_db}_dev。"""
    prod = business_db
    dev = dwd_dataphin_dev_db(business_db)
    if prod.lower() == dev.lower():
        return [prod]
    return [prod, dev]
def _is_unknown_database_error(exc: Exception) -> bool:
    code = exc.args[0] if getattr(exc, "args", None) else None
    if code == 1049:
        return True
    return "unknown database" in str(exc).lower()
def resolve_dwd_partition_live_number(mode: str, raw: Any) -> Optional[int]:
    if mode in ("cur", "chain"):
        return None
    if raw is None or raw == "":
        if mode in DWD_HOUR_MODES:
            return DEFAULT_DWD_HOUR_PARTITION_LIVE_NUMBER
        return DEFAULT_DWD_DAY_PARTITION_LIVE_NUMBER
    try:
        value = int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"illegal partition_live_number: {raw!r}") from exc
    if value <= 0:
        raise ValueError(f"illegal partition_live_number: {value}")
    return value
def _mysql_type_base(type_name: str) -> Tuple[str, bool]:
    """Debezium typeName → (基类型, unsigned)。

    兼容 `BIGINT UNSIGNED`、`INT(10) UNSIGNED ZEROFILL`、`INTEGER`。
    """
    tokens = (type_name or "").upper().replace(",", " ").split()
    unsigned = "UNSIGNED" in tokens
    head = tokens[0] if tokens else ""
    matched = _SR_TYPE_RE.match(head)
    base = (matched.group(1) if matched else head).upper()
    if base == "INTEGER":
        base = "INT"
    return base, unsigned
def parse_sr_type(type_str: str) -> Tuple[str, Optional[int], Optional[int]]:
    """解析 StarRocks/information_schema 类型 → (BASE, precision/length, scale)。"""
    raw = (type_str or "").strip()
    if not raw:
        return "", None, None
    # 去掉 unsigned/signed/zerofill 后再解析；LARGEINT 的 information_schema
    # 别名（bigint(20) unsigned）由 schema_metadata_runtime._canonical_physical_type 处理。
    raw = re.sub(r"\b(unsigned|signed|zerofill)\b", "", raw, flags=re.IGNORECASE)
    compact = "".join(raw.split())
    matched = _SR_TYPE_RE.match(compact)
    if not matched:
        return compact.upper(), None, None
    base = matched.group(1).upper()
    if base == "INTEGER":
        base = "INT"
    p = int(matched.group(2)) if matched.group(2) else None
    s = int(matched.group(3)) if matched.group(3) else None
    # information_schema 常带 MySQL display width（BIGINT(20)/INT(11)/TINYINT(4)），
    # StarRocks 整型无此语义，与无宽度形式视为同一类型。
    if base in _SR_INT_WIDEN_RANK:
        return base, None, None
    # StarRocks STRING ≡ VARCHAR(65533)；information_schema 对 STRING 列常报 varchar(65533)。
    # 若不归一，每次 evolve 都会把 TEXT 映射的 STRING 误判成对备注列做 MODIFY。
    if base == "STRING" or (base == "VARCHAR" and p == 65533):
        return "STRING", None, None
    return base, p, s
def normalize_sr_type(type_str: str) -> str:
    base, p, s = parse_sr_type(type_str)
    if not base:
        return ""
    if base in ("STRING", "JSON", "BOOLEAN", "DATE", "DATETIME", "DOUBLE", "FLOAT"):
        return base
    if p is not None and s is not None:
        return f"{base}({p},{s})"
    if p is not None:
        return f"{base}({p})"
    return base
def to_sr_ddl_type(type_str: str) -> str:
    """information_schema.column_type → 可进 StarRocks DDL 的类型。

    ODS 的 column_type 可能带 MySQL 风格 `unsigned` / 显示宽度
    （如 `bigint(20) unsigned`），CREATE/ALTER 不接受 unsigned。
    UNSIGNED 整型按值域加宽，与 map_mysql_to_sr 一致。
    """
    raw = (type_str or "").strip()
    if not raw:
        return raw
    base, unsigned = _mysql_type_base(raw)
    if unsigned:
        if base == "TINYINT":
            return "SMALLINT"
        if base in ("SMALLINT", "MEDIUMINT"):
            return "INT"
        if base == "INT":
            return "BIGINT"
        if base == "BIGINT":
            return "LARGEINT"
        if base in ("FLOAT", "DOUBLE", "REAL"):
            return "DOUBLE"
    return normalize_sr_type(raw) or raw
def is_same_sr_type(left: str, right: str) -> bool:
    """类型是否视为相同。information_schema 对 DECIMAL 常省略 (p,s)，与 DECIMAL(p,s) 等同。"""
    if normalize_sr_type(left) == normalize_sr_type(right):
        return True
    lb, lp, _ls = parse_sr_type(left)
    rb, rp, _rs = parse_sr_type(right)
    return lb == "DECIMAL" and rb == "DECIMAL" and (lp is None or rp is None)
def is_type_widen(from_type: str, to_type: str) -> bool:
    """
    是否为可自动执行的类型加宽（Registry BACKWARD ∩ StarRocks MODIFY 保守子集）。
    相同类型返回 False；收窄或不支持转换返回 False。
    """
    if is_same_sr_type(from_type, to_type):
        return False
    fb, fp, fs = parse_sr_type(from_type)
    tb, tp, ts = parse_sr_type(to_type)
    if not fb or not tb:
        return False

    if fb in _SR_INT_WIDEN_RANK and tb in _SR_INT_WIDEN_RANK:
        return _SR_INT_WIDEN_RANK[tb] > _SR_INT_WIDEN_RANK[fb]
    if fb in _SR_INT_WIDEN_RANK and tb == "DOUBLE":
        return True
    if fb == "FLOAT" and tb == "DOUBLE":
        return True

    if fb in ("CHAR", "VARCHAR") and tb == "STRING":
        return True
    # STRING ≡ VARCHAR(65533)；映射升级到更大 VARCHAR 视为加宽（TEXT→VARCHAR(65535)）。
    if fb == "STRING" and tb == "VARCHAR":
        return tp is not None and tp > SR_STRING_LEN
    if fb == "CHAR" and tb == "CHAR":
        return tp is not None and fp is not None and tp > fp
    if fb == "CHAR" and tb == "VARCHAR":
        return tp is not None and fp is not None and tp >= fp
    if fb == "VARCHAR" and tb == "VARCHAR":
        return tp is not None and fp is not None and tp > fp

    if fb == "DECIMAL" and tb == "DECIMAL":
        if fp is None or tp is None:
            return False
        from_scale = fs if fs is not None else 0
        to_scale = ts if ts is not None else 0
        return (
            tp >= fp
            and to_scale >= from_scale
            and (tp - to_scale) >= (fp - from_scale)
        )
    return False
def quote_ident(name: str) -> str:
    return f"`{name.replace('`', '``')}`"
def quote_fqn(db: str, table: str) -> str:
    """库名.表名均加反引号，避免特殊字符 / 保留字。"""
    return f"{quote_ident(db)}.{quote_ident(table)}"
def escape_comment(text: Optional[str]) -> str:
    if not text:
        return ""
    return text.replace("\\", "\\\\").replace("'", "\\'")
def join_column_defs(col_defs: Sequence[str]) -> str:
    """列定义列表 → 逗号换行拼接（禁止仅用换行，否则缺逗号语法错误）。"""
    return ",\n".join(col_defs)
def dwd_table_name(cfg: EnvConfig, table: str, mode: str) -> str:
    return f"{DWD_TABLE_PREFIX}_{cfg.src_schema}__{table}_{cfg.instance_name}_{mode}"
def dwd_fqn(business_db: str, physical_table: str) -> str:
    return quote_fqn(business_db, physical_table)
class StarRocksClient:
    def __init__(self, cfg: EnvConfig):
        self.cfg = cfg
        self.conn = pymysql.connect(
            host=cfg.sr_host,
            port=cfg.sr_port,
            user=cfg.sr_user,
            password=cfg.sr_password,
            charset="utf8mb4",
            autocommit=True,
            connect_timeout=30,
            read_timeout=300,
            write_timeout=300,
        )

    def close(self) -> None:
        try:
            self.conn.close()
        except Exception:
            LOG.debug("close connection ignored", exc_info=True)

    def execute(self, sql: str, args: Optional[Sequence[Any]] = None) -> None:
        sql_strip = sql.strip()
        if re.match(r"(?i)^(CREATE|ALTER|DROP|TRUNCATE)\b", sql_strip):
            if args:
                LOG.info("DDL:\n%s\n| args=%s", sql_strip, args)
            else:
                LOG.info("DDL:\n%s", sql_strip)
        else:
            LOG.debug("SQL: %s | args=%s", sql_strip[:SQL_DEBUG_MAX], args)
        with self.conn.cursor() as cur:
            cur.execute(sql, args)


    def fetchall(self, sql: str, args: Optional[Sequence[Any]] = None) -> List[Dict[str, Any]]:
        with self.conn.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(sql, args)
            return list(cur.fetchall())

    def tables_exist(self, db: str, tables: Sequence[str]) -> Set[str]:
        """
        批量判断表是否存在。
        不用 information_schema.tables：会触发 FE getTablesInfo RPC，
        集群异常时易报 host: unknown；改用 SHOW TABLES（FE 本地元数据）。
        """
        if not tables:
            return set()
        want_by_lower = {t.lower(): t for t in tables}
        rows = self.fetchall(f"SHOW TABLES FROM {quote_ident(db)}")
        found: Set[str] = set()
        for row in rows:
            name = next(iter(row.values()))
            if not name:
                continue
            hit = want_by_lower.get(str(name).lower())
            if hit is not None:
                found.add(hit)
        return found

    def list_column_types(self, db: str, table: str) -> List[Tuple[str, str]]:
        """按 ordinal 返回 (column_name, column_type)，column_type 含长度如 varchar(50)。"""
        rows = self.fetchall(
            """
            SELECT column_name, column_type
            FROM information_schema.columns
            WHERE table_schema = %s AND table_name = %s
            ORDER BY ordinal_position
            """,
            (db, table),
        )
        return [(r["column_name"], r["column_type"] or "") for r in rows]

    def list_column_comments(self, db: str, table: str) -> Dict[str, str]:
        """返回 column_name -> column_comment（无注释为空串）。"""
        rows = self.fetchall(
            """
            SELECT column_name, column_comment
            FROM information_schema.columns
            WHERE table_schema = %s AND table_name = %s
            ORDER BY ordinal_position
            """,
            (db, table),
        )
        return {r["column_name"]: (r.get("column_comment") or "") for r in rows}

    def get_table_comment(self, db: str, table: str) -> str:
        """单表 table_comment；与 list_column_comments 同源 information_schema。"""
        rows = self.fetchall(
            """
            SELECT table_comment
            FROM information_schema.tables
            WHERE table_schema = %s AND table_name = %s
            """,
            (db, table),
        )
        if not rows:
            return ""
        return rows[0].get("table_comment") or ""
def _is_already_exists_error(exc: Exception) -> bool:
    """StarRocks 文案多为 already exist（无 s），需同时兼容 already exists。"""
    # 已提交任务的失败消息即使含 already-exists，也不能绕过 FINISHED 核验。
    if isinstance(exc, SchemaEvolutionSafetyError):
        return False
    msg = str(exc).lower()
    return "already exist" in msg or "duplicate column" in msg
def _is_schema_change_in_progress(exc: Exception) -> bool:
    msg = str(exc).lower()
    return any(m in msg for m in _SCHEMA_CHANGE_IN_PROGRESS_MARKERS)
def _row_get_ci(row: Dict[str, Any], *names: str) -> str:
    keyed = {str(k).lower().replace(" ", ""): v for k, v in row.items()}
    for name in names:
        val = keyed.get(name.lower().replace(" ", ""))
        if val is not None and str(val).strip():
            return str(val).strip()
    return ""
class SchemaEvolutionSafetyError(RuntimeError):
    """DDL 状态或物理结构完整性未确认；保留已识别 JobId 供失败重试。"""

    def __init__(
        self, message: str, *, schema_change_job: Optional[Dict[str, Any]] = None
    ) -> None:
        super().__init__(message)
        self.schema_change_job = schema_change_job
def _read_table_schema_change_jobs(
    sr: StarRocksClient, db: str, table: str
) -> Optional[Dict[str, Dict[str, Any]]]:
    """只查询目标表；查询失败返回 None，不可当作无任务。"""
    try:
        rows = sr.fetchall(
            f"SHOW ALTER TABLE COLUMN FROM {quote_ident(db)} "
            f"WHERE TableName = '{escape_comment(table)}'"
        )
    except Exception as exc:  # noqa: BLE001
        LOG.warning("SHOW ALTER TABLE COLUMN failed table=%s.%s: %s", db, table, exc)
        return None
    want = table.lower()
    jobs: Dict[str, Dict[str, Any]] = {}
    for row in rows:
        name = _row_get_ci(row, "tablename", "table").lower()
        if name.endswith("." + want):
            name = want
        if name != want:
            continue
        job_id = _row_get_ci(row, "jobid")
        if not job_id:
            raise SchemaEvolutionSafetyError(f"schema change missing JobId {db}.{table}")
        state = _row_get_ci(row, "state").lower().replace("_", "").replace(" ", "")
        if job_id in jobs and jobs[job_id]["state"] != state:
            raise SchemaEvolutionSafetyError(
                f"schema change conflicting states {db}.{table} job={job_id}"
            )
        jobs[job_id] = {"state": state, "msg": _row_get_ci(row, "msg", "message")}
    return jobs
def wait_table_schema_change_idle(
    sr: StarRocksClient, db: str, table: str, *, deadline: Optional[float] = None,
    warn_after_sec: Optional[int] = None, require_finished: bool = False,
) -> Set[str]:
    """返回空闲快照 JobId；重试对齐时已观测活动任务必须 FINISHED，不能消失。"""
    started_at = time.monotonic()
    if deadline is None:
        deadline = started_at + SCHEMA_CHANGE_WAIT_TIMEOUT_SEC
    if warn_after_sec is None:
        warn_after_sec = SCHEMA_CHANGE_WARN_AFTER_SEC
    warned = False
    observed_active: Set[str] = set()
    while True:
        jobs = _read_table_schema_change_jobs(sr, db, table)
        running = None
        if jobs is not None:
            if require_finished:
                observed_active.update(
                    job_id for job_id, job in jobs.items()
                    if job["state"] not in _SCHEMA_CHANGE_FINAL_STATES
                )
                for job_id in observed_active:
                    job = jobs.get(job_id)
                    if job is not None and job["state"] == "cancelled":
                        raise SchemaEvolutionSafetyError(
                            f"schema change CANCELLED during reconcile {db}.{table} "
                            f"job={job_id} msg={job['msg']}",
                            schema_change_job={"db": db, "table": table, "job_id": job_id},
                        )
            running = [
                f"{job_id}:{job['state'] or 'unknown'}"
                for job_id, job in jobs.items()
                if job["state"] not in _SCHEMA_CHANGE_FINAL_STATES
            ]
            running.extend(
                f"{job_id}:missing" for job_id in sorted(observed_active - set(jobs))
            )
        if running == []:
            return set(jobs)
        now = time.monotonic()
        elapsed = now - started_at
        if now >= deadline:
            retry_job = None
            if len(observed_active) == 1:
                retry_job = {"db": db, "table": table, "job_id": next(iter(observed_active))}
            raise SchemaEvolutionSafetyError(
                f"schema change idle not confirmed {db}.{table} jobs={running} elapsed={elapsed:.0f}s",
                schema_change_job=retry_job,
            )
        if not warned and elapsed >= warn_after_sec:
            LOG.warning(
                "schema change slow wait phase=before_reconcile_or_submit table=%s.%s "
                "jobs=%s elapsed=%.0fs remaining=%.0fs; continue waiting",
                db, table, running, elapsed, deadline - now,
            )
            warned = True
        LOG.info("wait schema change idle table=%s jobs=%s elapsed=%.0fs", table, running, elapsed)
        time.sleep(min(SCHEMA_CHANGE_POLL_INTERVAL_SEC, deadline - now))
def _wait_submitted_schema_change_finished(
    sr: StarRocksClient,
    db: str,
    table: str,
    before_job_ids: Set[str],
    *,
    deadline: float,
    warn_after_sec: Optional[int] = None,
    submitted_job_id: Optional[str] = None,
) -> str:
    """跟踪提交后唯一新增 JobId；仅本次任务 FINISHED 可成功返回。"""
    started_at = time.monotonic()
    identify_new_job = submitted_job_id is None
    if warn_after_sec is None:
        warn_after_sec = SCHEMA_CHANGE_WARN_AFTER_SEC
    warned = False
    last_state = "not_visible"

    def retry_ref() -> Dict[str, Any]:
        if submitted_job_id is not None:
            return {"db": db, "table": table, "job_id": submitted_job_id}
        return {"db": db, "table": table, "before_job_ids": sorted(before_job_ids)}

    while True:
        try:
            jobs = _read_table_schema_change_jobs(sr, db, table)
        except SchemaEvolutionSafetyError as exc:
            raise SchemaEvolutionSafetyError(
                str(exc), schema_change_job=retry_ref()
            ) from exc
        if jobs is not None:
            if identify_new_job:
                new_ids = set(jobs) - before_job_ids
                if len(new_ids) > 1 or (
                    submitted_job_id is not None and new_ids - {submitted_job_id}
                ):
                    raise SchemaEvolutionSafetyError(
                        f"ambiguous submitted schema change {db}.{table} new_jobs={sorted(new_ids)}",
                        schema_change_job=retry_ref(),
                    )
                if submitted_job_id is None and new_ids:
                    submitted_job_id = next(iter(new_ids))
                    LOG.info(
                        "schema change submitted table=%s.%s job=%s",
                        db, table, submitted_job_id,
                    )
            job = jobs.get(submitted_job_id) if submitted_job_id is not None else None
            if job is not None:
                last_state = job["state"] or "unknown"
                if last_state == "finished":
                    LOG.info(
                        "schema change FINISHED table=%s.%s job=%s",
                        db, table, submitted_job_id,
                    )
                    return submitted_job_id
                if last_state == "cancelled":
                    raise SchemaEvolutionSafetyError(
                        f"submitted schema change CANCELLED {db}.{table} "
                        f"job={submitted_job_id} msg={job['msg']}",
                        schema_change_job={"db": db, "table": table, "job_id": submitted_job_id},
                    )
            else:
                last_state = "missing" if submitted_job_id is not None else "not_visible"
        else:
            last_state = "query_failed"
        now = time.monotonic()
        elapsed = now - started_at
        if now >= deadline:
            raise SchemaEvolutionSafetyError(
                f"submitted schema change FINISHED not confirmed {db}.{table} "
                f"job={submitted_job_id} state={last_state} elapsed={elapsed:.0f}s "
                "(wait hard limit reached; DDL was not replayed)",
                schema_change_job=retry_ref(),
            )
        if not warned and elapsed >= warn_after_sec:
            LOG.warning(
                "schema change slow wait phase=after_submit table=%s.%s job=%s state=%s "
                "elapsed=%.0fs remaining=%.0fs; continue waiting for FINISHED",
                db, table, submitted_job_id, last_state, elapsed, deadline - now,
            )
            warned = True
        LOG.info(
            "wait submitted schema change table=%s.%s job=%s state=%s",
            db, table, submitted_job_id, last_state,
        )
        time.sleep(min(SCHEMA_CHANGE_POLL_INTERVAL_SEC, deadline - now))
def _execute_ddl_wait(
    sr: StarRocksClient, db: str, physical: str, sql: str,
    *, cfg: Optional[EnvConfig] = None,
) -> str:
    """ADD/MODIFY 等待本次新增 JobId 达到 FINISHED；不能用历史任务或空列表判成功。"""
    timeout_sec = cfg.schema_change_wait_timeout_sec if cfg else SCHEMA_CHANGE_WAIT_TIMEOUT_SEC
    warn_after_sec = cfg.schema_change_warn_after_sec if cfg else SCHEMA_CHANGE_WARN_AFTER_SEC
    deadline = time.monotonic() + timeout_sec
    while True:
        before_job_ids = wait_table_schema_change_idle(
            sr, db, physical, deadline=deadline, warn_after_sec=warn_after_sec,
            require_finished=True,
        )
        try:
            sr.execute(sql)
        except Exception as exc:  # noqa: BLE001
            # 连接中断不能证明服务端未接收 DDL；禁止按普通 SQL 失败逐列重放。
            code = exc.args[0] if exc.args else None
            if isinstance(exc, (ConnectionError, TimeoutError, pymysql.InterfaceError)) or (
                isinstance(exc, pymysql.OperationalError) and code in {0, 2006, 2013, 2055}
            ):
                raise SchemaEvolutionSafetyError(
                    f"schema change submission outcome unknown {db}.{physical}: {exc}",
                    schema_change_job={
                        "db": db, "table": physical, "before_job_ids": sorted(before_job_ids),
                    },
                ) from exc
            if _is_schema_change_in_progress(exc) and time.monotonic() < deadline:
                LOG.warning("schema change in progress, retry table=%s err=%s", physical, exc)
                time.sleep(min(SCHEMA_CHANGE_POLL_INTERVAL_SEC, deadline - time.monotonic()))
                continue
            raise
        # 提交已成功。后续状态不确定时绝不能再次提交 / 逐列降级重放。
        return _wait_submitted_schema_change_finished(
            sr, db, physical, before_job_ids,
            # 成功提交后独立计时，前置等待与提交耗时不挤占本次预算。
            deadline=time.monotonic() + timeout_sec, warn_after_sec=warn_after_sec,
        )
def _wait_schema_change_before_reconcile(
    sr: StarRocksClient, cfg: Optional[EnvConfig], db: str, physical: str,
    *, retry_job: Optional[Dict[str, Any]] = None,
) -> None:
    """先确认上次提交完成、当前表空闲，再读物理列/计算 diff。"""
    timeout_sec = cfg.schema_change_wait_timeout_sec if cfg else SCHEMA_CHANGE_WAIT_TIMEOUT_SEC
    warn_after_sec = cfg.schema_change_warn_after_sec if cfg else SCHEMA_CHANGE_WARN_AFTER_SEC
    if retry_job is not None:
        job_id = retry_job.get("job_id")
        before_ids = retry_job.get("before_job_ids")
        known_job = isinstance(job_id, str) and re.fullmatch(r"\d+", job_id) is not None
        unresolved = (
            job_id is None and isinstance(before_ids, list)
            and all(isinstance(j, str) and re.fullmatch(r"\d+", j) for j in before_ids)
        )
        if (
            retry_job.get("db") != db or retry_job.get("table") != physical
            or not (known_job or unresolved)
            or (known_job and before_ids is not None)
        ):
            raise SchemaEvolutionSafetyError(
                f"invalid or mismatched retry schema change reference for {db}.{physical}",
                schema_change_job=retry_job,
            )
        LOG.info("resume schema change verification table=%s.%s ref=%s", db, physical, retry_job)
        _wait_submitted_schema_change_finished(
            sr, db, physical, set(before_ids or []),
            deadline=time.monotonic() + timeout_sec, warn_after_sec=warn_after_sec,
            submitted_job_id=job_id,
        )
    wait_table_schema_change_idle(
        sr, db, physical, deadline=time.monotonic() + timeout_sec,
        warn_after_sec=warn_after_sec, require_finished=True,
    )
def split_pk_and_rest(
    ods_types: Sequence[Tuple[str, str]], pk_columns: Sequence[str]
) -> Tuple[List[Tuple[str, str]], List[Tuple[str, str]]]:
    by_lower = {n.lower(): (n, t) for n, t in ods_types}
    pk_pairs: List[Tuple[str, str]] = []
    for pk in pk_columns:
        hit = by_lower.get(pk.lower())
        if hit is None:
            raise RuntimeError(f"pk column {pk!r} not in ODS business columns")
        pk_pairs.append(hit)
    pk_keys = {n.lower() for n, _ in pk_pairs}
    rest = [(n, t) for n, t in ods_types if n.lower() not in pk_keys]
    return pk_pairs, rest
def _col_def(name: str, sr_type: str, comment: Optional[str], *, not_null: bool = False) -> str:
    cmt = escape_comment(comment)
    cmt_sql = f" COMMENT '{cmt}'" if cmt else ""
    nn = " NOT NULL" if not_null else ""
    return f"    {quote_ident(name)} {sr_type}{nn}{cmt_sql}"
def build_dwd_properties_ddl(cfg: EnvConfig, dwd: DwdTableConfig) -> str:
    parts: List[str] = [
        '"fast_schema_evolution" = "true"',
        f'"replication_num" = "{cfg.replication_num}"',
    ]
    if dwd.table_mode != "chain":
        parts.append('"enable_persistent_index" = "true"')
    if dwd.partition_live_number is not None:
        parts.append(f'"partition_live_number" = "{dwd.partition_live_number}"')
    return "PROPERTIES (" + ", ".join(parts) + ")"
def load_dwd_business_column_types(
    sr: StarRocksClient, business_db: str, physical_table: str
) -> List[Tuple[str, str]]:
    return [
        (name, to_sr_ddl_type(col_type))
        for name, col_type in sr.list_column_types(business_db, physical_table)
        if name.lower() not in DWD_TECH_COLUMNS
    ]
def classify_sr_type_changes(
    target_types: Sequence[Tuple[str, str]],
    existing_types: Sequence[Tuple[str, str]],
) -> Tuple[List[Dict[str, str]], List[str], List[str]]:
    existing_map = {n.lower(): (n, t) for n, t in existing_types}
    widen_cols: List[Dict[str, str]] = []
    kept_wider: List[str] = []
    type_warnings: List[str] = []
    for name, to_type in target_types:
        key = name.lower()
        if key not in existing_map:
            continue
        _, from_type = existing_map[key]
        if is_same_sr_type(from_type, to_type):
            continue
        from_norm = normalize_sr_type(from_type)
        to_norm = normalize_sr_type(to_type) or to_type
        if is_type_widen(from_type, to_type):
            widen_cols.append(
                {
                    "name": name,
                    "from_type": from_norm,
                    "to_type": to_norm,
                }
            )
        elif is_type_widen(to_type, from_type):
            kept_wider.append(f"keep_wider:{name}:{from_norm}->{to_norm}")
        else:
            type_warnings.append(f"type_incompatible:{name}:{from_norm}->{to_norm}")
    return widen_cols, kept_wider, type_warnings
def create_dwd_table(
    sr: StarRocksClient,
    cfg: EnvConfig,
    dwd: DwdTableConfig,
    ods_types: Sequence[Tuple[str, str]],
    comment_by: Dict[str, str],
    table_comment: Optional[str],
) -> None:
    pk_pairs, rest = split_pk_and_rest(ods_types, dwd.pk_columns)
    mode = dwd.table_mode
    physical = dwd_table_name(cfg, dwd.src_table, mode)
    fqn = dwd_fqn(dwd.business_db, physical)
    hash_cols = ", ".join(quote_ident(n) for n, _ in pk_pairs)
    col_defs: List[str] = []
    pk_sql_cols: List[str] = []

    if mode in ("hi", "hf"):
        col_defs.append("    `dh` DATETIME NOT NULL COMMENT '小时分区'")
        pk_sql_cols.append("`dh`")
    elif mode in ("di", "df"):
        col_defs.append("    `ds` DATE NOT NULL COMMENT '日期分区'")
        pk_sql_cols.append("`ds`")

    for name, sr_type in pk_pairs:
        col_defs.append(
            _col_def(name, sr_type, comment_by.get(name.lower()), not_null=True)
        )
        pk_sql_cols.append(quote_ident(name))

    if mode == "chain":
        col_defs.append(
            "    `eff_start_ts` DATETIME NOT NULL COMMENT '版本生效时间（含）'"
        )
        pk_sql_cols.append("`eff_start_ts`")

    for name, sr_type in rest:
        col_defs.append(_col_def(name, sr_type, comment_by.get(name.lower())))

    if mode == "chain":
        col_defs.extend(
            [
                "    `__cdc_op` VARCHAR(8) NOT NULL COMMENT '产生该版本的事件 op'",
                "    `__cdc_ts` BIGINT NOT NULL COMMENT '产生该版本的事件 ts_ms'",
                "    `__cdc_seq` VARCHAR(128) NOT NULL COMMENT '产生该版本的事件序'",
                "    `eff_end_ts` DATETIME NOT NULL COMMENT '版本失效时间（不含）'",
                "    `is_current` TINYINT NOT NULL COMMENT '1=当前有效'",
                "    `__row_hash` VARCHAR(32) NULL COMMENT "
                "'track_columns 的 md5；开链写入，关链比较不再现算业务列'",
                "    `__etl_ts` DATETIME DEFAULT CURRENT_TIMESTAMP",
            ]
        )
        key_sql = f"DUPLICATE KEY({', '.join(pk_sql_cols)})"
        partition_sql = ""
    else:
        col_defs.extend(
            [
                "    `__cdc_op` VARCHAR(8) COMMENT '最新事件 op'",
                "    `__cdc_ts` BIGINT COMMENT '最新事件 ts_ms'",
                "    `__cdc_seq` VARCHAR(128) COMMENT '最新事件序'",
                "    `__is_deleted` TINYINT NOT NULL DEFAULT '0' COMMENT '1=源端已删'",
                "    `__etl_ts` DATETIME DEFAULT CURRENT_TIMESTAMP",
            ]
        )
        key_sql = f"PRIMARY KEY({', '.join(pk_sql_cols)})"
        if mode in ("hi", "hf"):
            partition_sql = "\nPARTITION BY date_trunc('hour', `dh`)"
        elif mode in ("di", "df"):
            partition_sql = "\nPARTITION BY date_trunc('day', `ds`)"
        else:
            partition_sql = ""

    tbl_cmt = escape_comment(table_comment)
    tbl_cmt_sql = f"\nCOMMENT '{tbl_cmt}'" if tbl_cmt else ""
    sql = f"""
CREATE TABLE IF NOT EXISTS {fqn} (
{join_column_defs(col_defs)}
)
{key_sql}{tbl_cmt_sql}{partition_sql}
DISTRIBUTED BY HASH({hash_cols})
{build_dwd_properties_ddl(cfg, dwd)}
"""
    LOG.info("CREATE DWD %s mode=%s", fqn, mode)
    sr.execute(sql)
def apply_dwd_comments(
    sr: StarRocksClient,
    business_db: str,
    physical_table: str,
    fqn: str,
    comment_by: Dict[str, str],
    table_comment: Optional[str],
) -> None:
    """仅追齐表级 COMMENT；仅 comment 的列 MODIFY 因 SR 不支持而跳过。"""
    _ = comment_by  # 保留签名兼容调用方；类型加宽路径另带 COMMENT
    desired_tbl_cmt = table_comment or ""
    if not desired_tbl_cmt:
        return
    try:
        current_tbl_cmt = sr.get_table_comment(business_db, physical_table)
    except Exception as exc:  # noqa: BLE001
        LOG.warning("read dwd table comment skip: %s", exc)
        current_tbl_cmt = None
    if current_tbl_cmt is not None and desired_tbl_cmt == current_tbl_cmt:
        return
    try:
        sr.execute(
            f"ALTER TABLE {fqn} COMMENT = '{escape_comment(desired_tbl_cmt)}'"
        )
    except Exception as exc:  # noqa: BLE001
        LOG.warning("dwd table comment skip: %s", exc)
def apply_alter_dwd(
    sr: StarRocksClient,
    cfg: EnvConfig,
    dwd: DwdTableConfig,
    ods_types: Sequence[Tuple[str, str]],
    comment_by: Dict[str, str],
    table_comment: Optional[str],
) -> Dict[str, Any]:
    note: Dict[str, Any] = {
        "dwd_altered": False,
        "new_columns": [],
        "widened_columns": [],
        "kept_wider_than_source": [],
        "type_warnings": [],
        "already_exists": [],
        "errors": [],
        "policy": "superset_add_and_widen",
        "table_mode": dwd.table_mode,
    }
    physical = dwd_table_name(cfg, dwd.src_table, dwd.table_mode)
    fqn = dwd_fqn(dwd.business_db, physical)
    _wait_schema_change_before_reconcile(sr, cfg, dwd.business_db, physical)
    existing_types = load_dwd_business_column_types(sr, dwd.business_db, physical)
    existing_names = {n.lower() for n, _ in existing_types}
    new_cols = [(n, t) for n, t in ods_types if n.lower() not in existing_names]
    widen_cols, kept_wider, type_warnings = classify_sr_type_changes(
        ods_types, existing_types
    )
    if kept_wider:
        note["kept_wider_than_source"] = kept_wider
        LOG.info(
            "dwd table=%s mode=%s keep wider: %s",
            dwd.src_table,
            dwd.table_mode,
            kept_wider,
        )
    if type_warnings:
        note["type_warnings"] = type_warnings
        LOG.warning(
            "dwd table=%s mode=%s type warnings: %s",
            dwd.src_table,
            dwd.table_mode,
            type_warnings,
        )
    if not new_cols and not widen_cols:
        apply_dwd_comments(
            sr, dwd.business_db, physical, fqn, comment_by, table_comment
        )
        return note

    add_clauses: List[str] = []
    for name, sr_type in new_cols:
        cmt = escape_comment(comment_by.get(name.lower()))
        cmt_sql = f" COMMENT '{cmt}'" if cmt else ""
        add_clauses.append(f"ADD COLUMN {quote_ident(name)} {sr_type}{cmt_sql}")
    if add_clauses:
        try:
            _execute_ddl_wait(
                sr, dwd.business_db, physical, f"ALTER TABLE {fqn} {', '.join(add_clauses)}", cfg=cfg,
            )
            note["new_columns"] = [n for n, _ in new_cols]
            note["dwd_altered"] = True
        except Exception as exc:  # noqa: BLE001
            if isinstance(exc, SchemaEvolutionSafetyError):
                raise
            LOG.warning("dwd batch ADD failed, fallback per-column: %s", exc)
            for name, sr_type in new_cols:
                try:
                    cmt = escape_comment(comment_by.get(name.lower()))
                    cmt_sql = f" COMMENT '{cmt}'" if cmt else ""
                    _execute_ddl_wait(
                        sr,
                        dwd.business_db,
                        physical,
                        f"ALTER TABLE {fqn} ADD COLUMN {quote_ident(name)} "
                        f"{sr_type}{cmt_sql}",
                        cfg=cfg,
                    )
                    note["new_columns"].append(name)
                    note["dwd_altered"] = True
                except Exception as col_exc:  # noqa: BLE001
                    if isinstance(col_exc, SchemaEvolutionSafetyError):
                        raise
                    if _is_already_exists_error(col_exc):
                        note["already_exists"].append(name)
                    else:
                        note["errors"].append(f"dwd_add_{name}:{col_exc}")
    if note["errors"]:
        return note

    if widen_cols:
        # 类型加宽时可顺带 COMMENT；仅 comment 变更不走此路径。
        modify_clauses = []
        for w in widen_cols:
            cmt = escape_comment(comment_by.get(w["name"].lower()))
            cmt_sql = f" COMMENT '{cmt}'" if cmt else ""
            modify_clauses.append(
                f"MODIFY COLUMN {quote_ident(w['name'])} {w['to_type']}{cmt_sql}"
            )
        try:
            _execute_ddl_wait(
                sr,
                dwd.business_db,
                physical,
                f"ALTER TABLE {fqn} {', '.join(modify_clauses)}",
                cfg=cfg,
            )
            note["dwd_altered"] = True
            note["widened_columns"] = [
                f"{w['name']}:{w['from_type']}->{w['to_type']}" for w in widen_cols
            ]
        except Exception as exc:  # noqa: BLE001
            if isinstance(exc, SchemaEvolutionSafetyError):
                raise
            LOG.warning("dwd batch MODIFY widen failed, fallback per-column: %s", exc)
            for w in widen_cols:
                try:
                    cmt = escape_comment(comment_by.get(w["name"].lower()))
                    cmt_sql = f" COMMENT '{cmt}'" if cmt else ""
                    _execute_ddl_wait(
                        sr,
                        dwd.business_db,
                        physical,
                        f"ALTER TABLE {fqn} MODIFY COLUMN {quote_ident(w['name'])} "
                        f"{w['to_type']}{cmt_sql}",
                        cfg=cfg,
                    )
                    note["dwd_altered"] = True
                    note["widened_columns"].append(
                        f"{w['name']}:{w['from_type']}->{w['to_type']}"
                    )
                except Exception as col_exc:  # noqa: BLE001
                    if isinstance(col_exc, SchemaEvolutionSafetyError):
                        raise
                    note["errors"].append(f"dwd_widen_{w['name']}:{col_exc}")
        if note["errors"]:
            return note

    apply_dwd_comments(sr, dwd.business_db, physical, fqn, comment_by, table_comment)
    return note
def ensure_chain_row_hash_column(
    sr: StarRocksClient, dwd: DwdTableConfig, physical: str,
    *, cfg: Optional[EnvConfig] = None,
) -> None:
    """已存在的 _chain 表补 __row_hash；新行由 dwd_load 开链写入。"""
    if dwd.table_mode != "chain":
        return
    _wait_schema_change_before_reconcile(sr, cfg, dwd.business_db, physical)
    existing = {
        n.lower() for n, _ in sr.list_column_types(dwd.business_db, physical)
    }
    if CHAIN_ROW_HASH_COL in existing:
        return
    fqn = dwd_fqn(dwd.business_db, physical)
    try:
        _execute_ddl_wait(
            sr,
            dwd.business_db,
            physical,
            f"ALTER TABLE {fqn} ADD COLUMN {CHAIN_ROW_HASH_DDL}",
            cfg=cfg,
        )
    except Exception as exc:  # noqa: BLE001
        if _is_already_exists_error(exc):
            return
        raise
    LOG.info("dwd chain add %s table=%s", CHAIN_ROW_HASH_COL, physical)
def _pick_show_create_ddl(row: Dict[str, Any]) -> str:
    """SHOW CREATE TABLE 第一列是表名，DDL 在 Create Table。"""
    keyed = {str(k).lower().replace(" ", ""): v for k, v in row.items()}
    for alias in ("createtable", "createddl", "ddl"):
        val = keyed.get(alias)
        if val:
            return str(val)
    texts = [str(v) for v in row.values() if v]
    return max(texts, key=len) if texts else ""
def get_current_partition_live_number(sr: StarRocksClient, fqn: str) -> Optional[int]:
    """从 SHOW CREATE TABLE 结果中解析当前 partition_live_number，不存在则返回 None。"""
    rows = sr.fetchall(f"SHOW CREATE TABLE {fqn}")
    if not rows:
        return None
    ddl = _pick_show_create_ddl(rows[0])
    m = re.search(r'"partition_live_number"\s*=\s*"(\d+)"', ddl)
    return int(m.group(1)) if m else None
def apply_dwd_partition_live(
    sr: StarRocksClient, dwd: DwdTableConfig, fqn: str
) -> None:
    if dwd.partition_live_number is None:
        return
    current = get_current_partition_live_number(sr, fqn)
    if current == dwd.partition_live_number:
        return
    sr.execute(
        f'ALTER TABLE {fqn} SET ("partition_live_number" = "{dwd.partition_live_number}")'
    )
def _sync_one_dwd_target(
    sr: StarRocksClient,
    cfg: EnvConfig,
    dwd: DwdTableConfig,
    ods_types: Sequence[Tuple[str, str]],
    comment_by: Dict[str, str],
    table_comment: Optional[str],
    existing_dwd: Set[str],
) -> None:
    physical = dwd_table_name(cfg, dwd.src_table, dwd.table_mode)
    key = f"{dwd.business_db}.{physical}"
    try:
        if key not in existing_dwd:
            create_dwd_table(sr, cfg, dwd, ods_types, comment_by, table_comment)
            existing_dwd.add(key)
        else:
            note = apply_alter_dwd(
                sr, cfg, dwd, ods_types, comment_by, table_comment
            )
            if note.get("errors"):
                raise RuntimeError(
                    f"dwd evolve failed table={dwd.src_table} "
                    f"mode={dwd.table_mode} db={dwd.business_db} note={note}"
                )
            LOG.info(
                "dwd evolve table=%s mode=%s db=%s new=%s widen=%s",
                dwd.src_table,
                dwd.table_mode,
                dwd.business_db,
                note.get("new_columns"),
                note.get("widened_columns"),
            )
            apply_dwd_partition_live(sr, dwd, dwd_fqn(dwd.business_db, physical))
        ensure_chain_row_hash_column(sr, dwd, physical, cfg=cfg)
    except Exception as exc:  # noqa: BLE001
        if _is_unknown_database_error(exc):
            raise RuntimeError(
                f"DWD 目标库不存在 db={dwd.business_db} table={physical}"
            ) from exc
        raise
schema_metadata_runtime = _metadata_types.ModuleType(__name__ + '.schema_metadata_runtime')
def _metadata_compatible(expected, actual):
    """Map 期望类型 vs 物理类型；物理可更宽。

    历史曾将 TINYINT(1) 误映射为 BOOLEAN，现已改为 TINYINT；已落地的 BOOLEAN/TINYINT
    实物仍允许保留（type_warning 不改表）。核验双向接受 BOOLEAN↔TINYINT。
    """
    if is_same_sr_type(expected, actual) or is_type_widen(expected, actual):
        return True
    return {normalize_sr_type(expected), normalize_sr_type(actual)} == {"BOOLEAN", "TINYINT"}
def evolve_warehouse(cfg, dwd):
    """DWD load only: reconcile warehouse business/dev tables, never binlog."""
    work = None
    sr = None
    try:
        work = schema_metadata_runtime.capture(cfg, dwd.src_table, dwd.table_mode)
        previous = work["config"]
        if previous["business_db"] != dwd.business_db or previous["pk_columns"] != list(dwd.pk_columns):
            raise ValueError("mode identity changed after enumeration")
        if previous["evolved_version"] == work["upstream"]["version"]:
            schema_metadata_runtime.load_success(cfg, dwd.src_table, dwd.table_mode)
            return
        dwd = replace(dwd, partition_live_number=resolve_dwd_partition_live_number(
            dwd.table_mode, previous.get("partition_live_number")))
        sr = StarRocksClient(cfg)
        upstream = work["upstream_targets"]
        types = [(c["column_name"], c["target_type"]) for c in upstream]
        comments = {c["column_name"].lower(): c["column_comment"] for c in upstream}
        comment = work["upstream"]["table_comment"]
        physical = dwd_table_name(cfg, dwd.src_table, dwd.table_mode)
        verified = []
        comment_results = []
        # Feed retained binlog semantics, never infer them from SR DATETIME.
        semantic_columns = [dict(name=c["column_name"], typeName=c["source_type"],
            comment=c["column_comment"], position=n + 1) for n, c in enumerate(upstream)]
        target_dbs = dwd_target_dbs(dwd.business_db)
        for db in target_dbs:
            existing = {db + "." + physical} if physical in sr.tables_exist(db, [physical]) else set()
            if previous["evolved_version"] > 0 and not existing:
                raise ValueError("retained mode target missing; rebuild is prohibited")
            _sync_one_dwd_target(sr, cfg, replace(dwd, business_db=db), types, comments, comment, existing)
            wait = lambda: _wait_schema_change_before_reconcile(sr, cfg, db, physical)
            wait()
            comment_results.append(schema_metadata_runtime.sync_comments(sr, cfg, db, physical, semantic_columns, comment, wait))
            expected = {c["column_name"].lower(): c["target_type"] for c in upstream}
            verified.append(schema_metadata_runtime.physical_targets(sr, db, physical, semantic_columns,
                previous["target_columns_json"], lambda c: expected[c["name"].lower()],
                _metadata_compatible, comment, exclude_columns=DWD_TECH_COLUMNS))
        # business_db already ending with _dev yields a single catalog; otherwise require prod+dev.
        if len(verified) == 2:
            if not schema_metadata_runtime.same_structure(verified[0], verified[1]):
                raise ValueError("production/dev physical business schemas differ")
        elif len(verified) != 1:
            raise ValueError("expected 1 or 2 dwd target catalogs, got %d: %s" % (len(verified), target_dbs))
        schema_metadata_runtime.publish(cfg, work, verified[0], comment_result=dict(
            verified=all(result["verified"] for result in comment_results),
            errors=[error for result in comment_results for error in result["errors"]]))
    except Exception as exc:
        try:
            schema_metadata_runtime.record_failure(cfg, work, exc)
        except Exception:
            LOG.exception("failed to audit load-side evolution table=%s", dwd.src_table)
        raise
    finally:
        if sr is not None:
            sr.close()

def binlog_ready(cfg, table):
    """Only probe upstream; DWD must never take ownership of binlog DDL."""
    def operation(cur):
        row, latest = schema_metadata_runtime.read_source(cur, cfg, table)
        return schema_metadata_runtime.ready(row, latest)
    return schema_metadata_runtime.transaction(cfg, operation)
''', '<bundled-load-evolution>', 'exec'), schema_load_evolution.__dict__)
schema_load_evolution.schema_metadata_runtime = schema_metadata_runtime
# END GENERATED LOAD EVOLUTION RUNTIME

# BEGIN MYSQL METADATA CONSUMER


def load_success_columns(cfg, table, mode=None):
    return schema_metadata_runtime.columns(cfg, table, mode)


def load_source_columns_batch(cfg, tables):
    loaded, errors = {}, {}
    for table in tables:
        try:
            loaded[table.lower()] = schema_metadata_runtime.source_columns(cfg, table)
        except Exception as exc:
            errors[table.lower()] = str(exc)
    return loaded, errors


def load_datetime_shift_columns(cfg, table, columns, pk_columns=()):
    if cfg.datetime_shift_hours == 0:
        return frozenset()
    return datetime_shift_columns_from_latest(schema_metadata_runtime.source_columns(cfg, table),
                                               columns, pk_columns, table)


def _metadata_load_dwd(cfg, dwd, operation):
    try:
        ensure_dwd_schema(cfg, dwd)
        scoped, success = schema_metadata_runtime.bind_load(cfg, dwd.src_table, dwd.table_mode)
        if success["business_db"] != dwd.business_db or success["pk_columns"] != list(dwd.pk_columns):
            raise ValueError("captured warehouse target identity changed")
        result = operation(scoped, dwd)
        if result.status in ("ok", "skipped") and not schema_metadata_runtime.load_still_current(
                cfg, dwd.src_table, success, dwd.table_mode):
            raise ValueError("schema changed during mode load; retry without recording success")
        result._schema_metadata_success = success
        return result
    except Exception as exc:
        return TableLoadResult(table=dwd.src_table, table_mode=dwd.table_mode, status="failed", message=str(exc))


def load_one(cfg, dwd):
    return _metadata_load_dwd(cfg, dwd, _load_one_impl)


def backfill_yesterday_r(cfg, dwd):
    return _metadata_load_dwd(cfg, dwd, _backfill_yesterday_r_impl)


def persist_load_records(cfg, results, dwd_cfgs, conn=None):
    return schema_metadata_runtime.persist_bound(cfg, results,
        lambda connection: _persist_load_records_impl(cfg, results, dwd_cfgs, conn=connection),
        conn, warehouse=True)


def ensure_dwd_schema(cfg, dwd):
    """仅演进本模式数仓 business_db / _dev；不演进上游 binlog。"""
    return schema_load_evolution.evolve_warehouse(cfg, dwd)


def binlog_schema_ready(cfg, table):
    return schema_load_evolution.binlog_ready(cfg, table)


def run(cfg: EnvConfig, dwd_cfgs: Sequence[DwdTableConfig]) -> List[TableLoadResult]:
    """上游就绪后按模式并行：同线程内演进 → 加载，避免重模式卡住轻模式。"""
    try:
        return _run_dwd_pipeline(cfg, dwd_cfgs)
    finally:
        close_all_sr()


def _run_dwd_pipeline(
    cfg: EnvConfig, dwd_cfgs: Sequence[DwdTableConfig]
) -> List[TableLoadResult]:
    if not dwd_cfgs:
        return _run_prepared(cfg, dwd_cfgs)

    pending = list(dwd_cfgs)
    done = {}
    wait_used = 0

    def _is_evolve_failure(result: TableLoadResult) -> bool:
        return (result.message or "").startswith("schema evolution failed:")

    def _process_one(dwd: DwdTableConfig) -> TableLoadResult:
        key = (dwd.src_table, dwd.table_mode)
        try:
            ensure_dwd_schema(cfg, dwd)
        except Exception as exc:
            LOG.exception("dwd load-side evolution failed table=%s mode=%s", *key)
            failed = TableLoadResult(
                table=key[0],
                table_mode=key[1],
                status="failed",
                message=f"schema evolution failed: {exc}",
            )
            persist_load_records(cfg, [failed], dwd_cfgs)
            return failed
        results = _run_prepared(cfg, [dwd])
        return results[0] if results else TableLoadResult(
            table=key[0],
            table_mode=key[1],
            status="failed",
            message="empty load result after evolution",
        )

    def _run_ready(ready: Sequence[DwdTableConfig]) -> None:
        if not ready:
            return
        if cfg.max_workers <= 1:
            for dwd in ready:
                record = _process_one(dwd)
                done[(record.table, record.table_mode)] = record
                if (
                    record.status == "failed"
                    and not cfg.continue_on_table_error
                    and not _is_evolve_failure(record)
                ):
                    for other in ready:
                        key = (other.src_table, other.table_mode)
                        if key not in done:
                            done[key] = TableLoadResult(
                                table=key[0],
                                table_mode=key[1],
                                status="failed",
                                message="not processed due to earlier table failure",
                            )
                    break
            return

        with ThreadPoolExecutor(max_workers=cfg.max_workers) as pool:
            futures = {pool.submit(_process_one, dwd): dwd for dwd in ready}
            abort = False
            for fut in as_completed(futures):
                dwd = futures[fut]
                key = (dwd.src_table, dwd.table_mode)
                try:
                    record = fut.result()
                except Exception as exc:
                    LOG.exception("dwd mode pipeline crashed table=%s mode=%s", *key)
                    record = TableLoadResult(
                        table=key[0], table_mode=key[1], status="failed", message=str(exc)
                    )
                done[key] = record
                if (
                    record.status == "failed"
                    and not cfg.continue_on_table_error
                    and not _is_evolve_failure(record)
                ):
                    abort = True
                    for other in futures:
                        other.cancel()
                    break
            if abort:
                for fut, dwd in futures.items():
                    key = (dwd.src_table, dwd.table_mode)
                    if key in done:
                        continue
                    record = _result_from_future(fut, dwd)
                    if record is None:
                        done[key] = TableLoadResult(
                            table=key[0],
                            table_mode=key[1],
                            status="failed",
                            message="not processed due to earlier table failure",
                        )
                        continue
                    done[key] = record

    while pending:
        waiting, failed, ready = [], [], []
        # 每轮按源表探测一次；未就绪的上游只等待，不代替 ODS 演进。
        upstream = {}
        for dwd in pending:
            key = (dwd.src_table, dwd.table_mode)
            try:
                if dwd.src_table not in upstream:
                    upstream[dwd.src_table] = binlog_schema_ready(cfg, dwd.src_table)
                if not upstream[dwd.src_table]:
                    waiting.append(dwd)
                    continue
                ready.append(dwd)
            except Exception as exc:
                LOG.exception("dwd load-side evolution failed table=%s mode=%s", *key)
                failed.append(TableLoadResult(
                    table=key[0],
                    table_mode=key[1],
                    status="failed",
                    message=f"schema evolution failed: {exc}",
                ))
        if failed:
            persist_load_records(cfg, failed, dwd_cfgs)
            for record in failed:
                done[(record.table, record.table_mode)] = record
        # 已就绪模式各自走演进→加载流水线，不等整库上游追齐。
        _run_ready(ready)
        pending = [
            d for d in waiting
            if (d.src_table, d.table_mode) not in done
        ]
        if not pending:
            break
        remaining = cfg.readiness_wait_timeout_sec - wait_used
        if remaining <= 0:
            timed_out = [TableLoadResult(
                table=d.src_table, table_mode=d.table_mode, status="failed",
                message="binlog schema not aligned before readiness_wait_timeout_sec; skip DWD",
            ) for d in pending]
            persist_load_records(cfg, timed_out, dwd_cfgs)
            for record in timed_out:
                done[(record.table, record.table_mode)] = record
            break
        sleep_sec = min(cfg.readiness_poll_interval_sec, remaining)
        LOG.info("waiting binlog schema hour=%s sleep=%ss items=%s", cfg.biz_hour_key, sleep_sec,
                 _waiting_log([f"{d.src_table}:{d.table_mode}" for d in pending]))
        time.sleep(sleep_sec)
        wait_used += sleep_sec
    return [done[(d.src_table, d.table_mode)] for d in dwd_cfgs]


def _intraday_skip(cfg, dwd):
    # 日内跳过也必须绑定已演进的成功快照，否则不能写 skipped 账本。
    try:
        _, success = schema_metadata_runtime.bind_load(cfg, dwd.src_table, dwd.table_mode)
        if success["business_db"] != dwd.business_db or success["pk_columns"] != list(dwd.pk_columns):
            raise ValueError("captured warehouse target identity changed")
        record = TableLoadResult(table=dwd.src_table, table_mode=dwd.table_mode, status="skipped",
                 message="di/df 仅日终小时(bizhour=23)处理；日内调度跳过", clear_mode="skip")
        record._schema_metadata_success = success
        return record
    except Exception as exc:
        return TableLoadResult(table=dwd.src_table, table_mode=dwd.table_mode, status="failed", message=str(exc))


def query_prior_dwd_loads(cfg, dwd_cfgs):
    snapshots, gated = {}, []
    for dwd in dwd_cfgs:
        key = (dwd.src_table, dwd.table_mode)
        try:
            _, success = schema_metadata_runtime.bind_load(cfg, *key)
            if success["business_db"] != dwd.business_db or success["pk_columns"] != list(dwd.pk_columns):
                raise ValueError("captured warehouse target identity changed")
            snapshots[key] = success
            gated.append(dwd)
        except Exception:
            LOG.info("skip prior dwd ledger while metadata is unaligned table=%s mode=%s", *key)
    found = _query_prior_dwd_loads_impl(cfg, gated)
    result = {}
    for key, record in found.items():
        try:
            if schema_metadata_runtime.load_still_current(cfg, key[0], snapshots[key], key[1]):
                record._schema_metadata_success = snapshots[key]
                result[key] = record
        except Exception:
            LOG.info("ignore stale prior dwd ledger table=%s mode=%s", *key)
    return result

# END MYSQL METADATA CONSUMER

if __name__ == "__main__":
    sys.exit(main())
