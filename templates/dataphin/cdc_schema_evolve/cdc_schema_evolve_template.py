#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Dataphin 代码任务模板：cdc_schema_evolve_{instance}_{schema}

职责：
  Schema 级：依赖同周期 cdc_schema_ingestion_{instance} 已将 OSS JSON 写入
  控制面 MySQL cdc_schema_history / cdc_schema_latest；没有 StarRocks 元数据读写。
  ① 从启用且未软删的 cdc_table 及 cdc_dwd_table 枚举全部责任表和六模式，
     不依赖新源 DDL 或 updated_at 来触发追齐。
  ② 按源完整快照及各层成功快照 CREATE / 超集 ALTER 业务表；
     列 COMMENT：CREATE / ADD COLUMN 可写；类型加宽 MODIFY 时可顺带 COMMENT；
     仅 comment 变更的 MODIFY COLUMN ... COMMENT 暂不追齐（当前 SR 不支持）；
     表级 COMMENT = 仍可 best-effort 追齐。不删列、不收窄、不自动改 PK，
     已成功目标丢失时阻断而非自动重建。
  ③ 等待结构异步 DDL 完成、核验完整物理结构，然后在 MySQL 短事务重检
     源快照和目标身份，独立发布本层五字段成功快照及对应 history 审计。
     结构失败不覆盖成功；超时重试先核对原 JobId，不重复提交未知状态任务。
     表 Comment 修改/读取/等待/核验失败仅记录，不阻断演进、发布或加载。
  ④ DWD 的 business_db 与 business_db_dev 两库均须通过业务结构核验且一致；
     仅 Comment 差异不阻断；
     _dev 仅做 DDL，不写业务数据。cur|chain|hi|di|hf|df 每轮独立追齐。

Schema JSON 入仓见 templates/dataphin/cdc_schema_ingestion/（Instance 级）。

表名后缀：小时批增量统一 _hi（与文档第 2 节命名约定一致）。

部署：
  - 本模板不再创建/纳入现行调度；仅作物理 helper / bundle 源码
  - 现行 DAG：ingestion → ODS / DWD load（各自完成本层演进）
  - 存量节点应下线/删除；推荐历史任务名：cdc_schema_evolve_{instance}_{schema}

依赖：
  pip: pymysql
"""

from __future__ import annotations

import json
import logging
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

import pymysql

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
)
LOG = logging.getLogger("cdc_schema_evolve")

# ---------------------------------------------------------------------------
# 常量
# ---------------------------------------------------------------------------

# 整型加宽阶梯（与 StarRocks MODIFY 可转换集合对齐的保守子集）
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
IDENT_RE = re.compile(r"^[A-Za-z0-9_]+$")
BIZDATE_RE = re.compile(r"^\d{8}$")
BIZHOUR_RE = re.compile(r"^\d{1,2}$")
# 表达式分区生命周期（小时分区数）。分区总数 = 表数 × 保留分区，
# 是 FE 元数据的主要约束。OSS Landing 即 STG，仓内只留 ODS。
# ODS 是 DWD 的直接上游，保留期即「DWD 可纯 SQL 重建的窗口」；
# 超出该窗口重建须回 OSS 重跑 cdc_ods_load，数百张表时代价不可接受。
DEFAULT_ODS_PARTITION_LIVE_NUMBER = 720
# 兼容旧 Dataphin 参数；仓内已无 STG，解析后忽略。
DEFAULT_STG_PARTITION_LIVE_NUMBER = 72
# 写入 schema_evolve_note，供控制面 applied_to_stg 识别新链路。
OSS_LANDING_NOTE = {
    "stg_altered": False,
    "stg_evolve_mode": "skipped_oss_landing",
}
# 副本数按集群形态给定：存算分离由存储层保证冗余，取 1；存算一体需显式传 3。
# 该值直接放大 tablet 副本总数（分区数 × 副本数），数百张表时须与集群规模核对。
DEFAULT_REPLICATION_NUM = 1
# StarRocks VARCHAR 上限 1048576 字节；STRING 是 VARCHAR(65533) 的别名。
# MySQL TEXT 最大 65535 字节，映射成 STRING 会让满格 TEXT 在 ODS 顶层列被 strict 过滤。
SR_VARCHAR_MAX = 1048576
SR_STRING_LEN = 65533
MYSQL_TEXT_BYTES = 65535
# 提交前后分别计时：30 分钟告警后继续等待，默认 2 小时硬上限。
SCHEMA_CHANGE_WAIT_TIMEOUT_SEC = 7200
SCHEMA_CHANGE_WARN_AFTER_SEC = 1800
SCHEMA_CHANGE_POLL_INTERVAL_SEC = 5
# 未知状态也不能当成空闲；FINISHED_REWRITING 尚未最终完成。
_SCHEMA_CHANGE_FINAL_STATES = frozenset({"finished", "cancelled"})
_SCHEMA_CHANGE_IN_PROGRESS_MARKERS = (
    "schema change operation is in progress",
    "another schema change",
)
DWD_MODES = frozenset({"cur", "chain", "hi", "di", "hf", "df"})
# 业务侧 DWD 物理表前缀。不用 ods_：会与落地 ODS、lute_edw 历史采集表撞名。
DWD_TABLE_PREFIX = "ods_cdc"
# Dataphin dev 项目库：生产 business_db + 该后缀（只 DDL，不写数据）。
DWD_DATAPHIN_DEV_DB_SUFFIX = "_dev"
DWD_HOUR_MODES = frozenset({"hi", "hf"})
DEFAULT_DWD_HOUR_PARTITION_LIVE_NUMBER = 720  # hi/hf：30 天
DEFAULT_DWD_DAY_PARTITION_LIVE_NUMBER = 90  # di/df：90 天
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


def _is_unreplaced(value: str) -> bool:
    """判断占位符是否尚未被平台替换（前缀拆写，避免干扰 Dataphin 参数解析）。"""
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
    """解析 Dataphin 调度参数；未替换时回退环境变量。"""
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


def _require_positive(name: str, value: int) -> None:
    if value <= 0:
        raise ValueError(f"illegal {name}: {value}")


def build_table_properties_ddl(partition_live_number: int, replication_num: int) -> str:
    """建表 PROPERTIES：FSE + 分区生命周期 + 副本数（建表后 FSE 不可 ALTER 修改）。"""
    return (
        'PROPERTIES ('
        '"fast_schema_evolution" = "true", '
        f'"partition_live_number" = "{partition_live_number}", '
        f'"replication_num" = "{replication_num}"'
        ')'
    )


# ---------------------------------------------------------------------------
# 配置
# ---------------------------------------------------------------------------

@dataclass
class EnvConfig:
    """Dataphin 离线计算模板参数，运行前由平台文本替换。"""

    instance_name: str
    src_schema: str
    src_tables: List[str]
    bizdate: str
    bizhour: str

    # StarRocks 仅承载 ODS/DWD 业务表；schema 元数据由下方 MySQL 参数指定
    sr_host: str
    sr_port: int = 9030
    sr_user: str = "root"
    sr_password: str = ""
    sr_db: str = "ingestion_cdc"

    # 行为开关
    fail_on_unknown_type: bool = True
    # 兼容旧 Dataphin 参数；仓内已无 STG，解析后忽略
    stg_shadow_evolve: bool = False
    stg_partition_live_number: int = 72
    # 小时分区保留数：ODS≈30天（DWD 重建窗口）
    ods_partition_live_number: int = DEFAULT_ODS_PARTITION_LIVE_NUMBER
    replication_num: int = DEFAULT_REPLICATION_NUM
    mysql_host: str = ""
    mysql_port: int = 3306
    mysql_user: str = ""
    mysql_password: str = ""
    mysql_db: str = "lute_cdc_metadata"
    schema_change_wait_timeout_sec: int = SCHEMA_CHANGE_WAIT_TIMEOUT_SEC
    schema_change_warn_after_sec: int = SCHEMA_CHANGE_WARN_AFTER_SEC
    max_workers: int = 1

    @classmethod
    def from_env(cls) -> "EnvConfig":
        """
        使用 Dataphin 离线计算模板变量；属性面板「解析」后赋值。
        表清单从 cdc-manager `cdc_table` 读取；sr_password / mysql_password 建议勾选加密。
        """
        raw_src_instance = """@@{src_instance}"""
        raw_src_schema = """@@{src_schema}"""
        raw_bizdate = """@@{bizdate}"""
        raw_bizhour = """@@{bizhour}"""
        raw_sr_host = """@@{sr_host}"""
        raw_sr_port = """@@{sr_port}"""
        raw_sr_user = """@@{sr_user}"""
        raw_sr_password = """@@{sr_password}"""
        raw_sr_db = """@@{sr_db}"""
        raw_fail_on_unknown_type = """@@{fail_on_unknown_type}"""
        raw_stg_shadow_evolve = """@@{stg_shadow_evolve}"""
        raw_replication_num = """@@{replication_num}"""
        raw_stg_partition_live_number = """@@{stg_partition_live_number}"""
        raw_ods_partition_live_number = """@@{ods_partition_live_number}"""
        raw_mysql_host = """@@{mysql_host}"""
        raw_mysql_port = """@@{mysql_port}"""
        raw_mysql_user = """@@{mysql_user}"""
        raw_mysql_password = """@@{mysql_password}"""
        raw_mysql_db = """@@{mysql_db}"""
        raw_schema_change_wait_timeout_sec = """@@{schema_change_wait_timeout_sec}"""
        raw_schema_change_warn_after_sec = """@@{schema_change_warn_after_sec}"""
        raw_max_workers = """@@{max_workers}"""

        cfg = cls(
            instance_name=_resolve_param("src_instance", raw_src_instance),
            src_schema=_resolve_param("src_schema", raw_src_schema),
            src_tables=[],
            bizdate=_resolve_param("bizdate", raw_bizdate),
            bizhour=_resolve_param("bizhour", raw_bizhour),
            sr_host=_resolve_param("sr_host", raw_sr_host),
            sr_port=parse_int(raw_sr_port, name="sr_port", default=9030),
            sr_user=_resolve_param("sr_user", raw_sr_user),
            sr_password=_resolve_param(
                "sr_password", raw_sr_password, required=False, default=""
            ),
            sr_db=_resolve_param("sr_db", raw_sr_db),
            fail_on_unknown_type=parse_bool(
                raw_fail_on_unknown_type,
                name="fail_on_unknown_type",
                default=True,
            ),
            stg_shadow_evolve=parse_bool(
                raw_stg_shadow_evolve,
                name="stg_shadow_evolve",
                default=False,
            ),
            replication_num=parse_int(
                raw_replication_num,
                name="replication_num",
                default=DEFAULT_REPLICATION_NUM,
            ),
            stg_partition_live_number=parse_int(
                raw_stg_partition_live_number,
                name="stg_partition_live_number",
                default=DEFAULT_STG_PARTITION_LIVE_NUMBER,
            ),
            ods_partition_live_number=parse_int(
                raw_ods_partition_live_number,
                name="ods_partition_live_number",
                default=DEFAULT_ODS_PARTITION_LIVE_NUMBER,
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
            schema_change_wait_timeout_sec=parse_int(
                raw_schema_change_wait_timeout_sec, name="schema_change_wait_timeout_sec",
                default=SCHEMA_CHANGE_WAIT_TIMEOUT_SEC,
            ),
            schema_change_warn_after_sec=parse_int(
                raw_schema_change_warn_after_sec, name="schema_change_warn_after_sec",
                default=SCHEMA_CHANGE_WARN_AFTER_SEC,
            ),
            max_workers=max(
                1, parse_int(raw_max_workers, name="max_workers", default=1)
            ),
        )
        cfg.validate()
        cfg.src_tables = load_enabled_src_tables(cfg)
        cfg.validate_tables()
        return cfg

    def validate(self) -> None:
        for label, value in (
            ("src_instance", self.instance_name),
            ("src_schema", self.src_schema),
            ("sr_db", self.sr_db),
        ):
            if not IDENT_RE.match(value):
                raise ValueError(f"illegal {label}: {value!r}")
        if not self.sr_host:
            raise ValueError("sr_host is empty")
        if self.sr_port <= 0 or self.sr_port > 65535:
            raise ValueError(f"illegal sr_port: {self.sr_port}")
        _require_positive("replication_num", self.replication_num)
        _require_positive("ods_partition_live_number", self.ods_partition_live_number)
        _require_positive("schema_change_wait_timeout_sec", self.schema_change_wait_timeout_sec)
        _require_positive("schema_change_warn_after_sec", self.schema_change_warn_after_sec)
        if self.schema_change_warn_after_sec >= self.schema_change_wait_timeout_sec:
            raise ValueError(
                "schema_change_warn_after_sec must be less than schema_change_wait_timeout_sec"
            )
        if self.max_workers > 32:
            raise ValueError(f"max_workers too large: {self.max_workers}")
        if not self.mysql_host:
            raise ValueError("mysql_host is empty")
        if not self.mysql_user:
            raise ValueError("mysql_user is empty")
        if not IDENT_RE.match(self.mysql_db):
            raise ValueError(f"illegal mysql_db: {self.mysql_db!r}")
        if self.mysql_port <= 0 or self.mysql_port > 65535:
            raise ValueError(f"illegal mysql_port: {self.mysql_port}")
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

    def validate_tables(self) -> None:
        if len(self.src_tables) != len(set(self.src_tables)):
            raise ValueError(f"duplicate src_tables: {self.src_tables}")
        for table in self.src_tables:
            if not IDENT_RE.match(table):
                raise ValueError(f"illegal table name: {table!r}")

    @property
    def biz_hour_key(self) -> str:
        return f"{self.bizdate}{self.bizhour}"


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


def load_enabled_src_tables(cfg: EnvConfig) -> List[str]:
    conn = pymysql.connect(
        host=cfg.mysql_host,
        port=cfg.mysql_port,
        user=cfg.mysql_user,
        password=cfg.mysql_password,
        database=cfg.mysql_db,
        charset="utf8mb4",
        autocommit=True,
        connect_timeout=15,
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


def load_dwd_table_configs(
    cfg: EnvConfig
) -> List[DwdTableConfig]:
    if not cfg.mysql_host:
        LOG.info("mysql_host empty; skip DWD schema evolve")
        return []
    conn = pymysql.connect(
        host=cfg.mysql_host,
        port=cfg.mysql_port,
        user=cfg.mysql_user,
        password=cfg.mysql_password,
        database=cfg.mysql_db,
        charset="utf8mb4",
        autocommit=True,
        connect_timeout=15,
    )
    try:
        with conn.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(
                """
                SELECT d.src_table, d.table_mode, d.business_db, d.pk_columns, d.track_columns,
                       d.partition_live_number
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
    for row in rows:
        mode = str(row.get("table_mode") or "").strip().lower()
        if mode not in DWD_MODES:
            raise ValueError(f"illegal table_mode in cdc_dwd_table: {mode!r}")
        table = str(row.get("src_table") or "").strip()
        business_db = str(row.get("business_db") or "").strip()
        if not IDENT_RE.match(table):
            raise ValueError(f"illegal src_table in cdc_dwd_table: {table!r}")
        if not IDENT_RE.match(business_db):
            raise ValueError(f"illegal business_db in cdc_dwd_table: {business_db!r}")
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
                partition_live_number=resolve_dwd_partition_live_number(
                    mode, row.get("partition_live_number")
                ),
            )
        )
    return result


# ---------------------------------------------------------------------------
# MySQL → StarRocks 类型映射
# ---------------------------------------------------------------------------

class TypeMappingError(Exception):
    """未知或不支持的类型。"""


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


def map_mysql_to_sr(col: Dict[str, Any]) -> str:
    """
    Debezium columns[] 元素 → StarRocks 类型字符串。
    col 字段：name, typeName, length, scale, optional, comment, ...

    BLOB/BINARY 等映射为 STRING，依赖 Source binary.handling.mode=base64
   （Landing 为 Base64 文本）；见函数内注释与入仓实践文档 §3.0。
    UNSIGNED 整型按值域加宽一档，避免写入有符号类型溢出：
    TINYINT UNSIGNED→SMALLINT，INT UNSIGNED→BIGINT，BIGINT UNSIGNED→LARGEINT。
    """
    type_name, unsigned = _mysql_type_base(col.get("typeName") or "")
    length = col.get("length")
    scale = col.get("scale")

    def _as_int(val: Any, default: Optional[int] = None) -> Optional[int]:
        if val is None or val == "":
            return default
        try:
            return int(val)
        except (TypeError, ValueError):
            return default

    if type_name == "INT":
        return "BIGINT" if unsigned else "INT"
    if type_name == "BIGINT":
        return "LARGEINT" if unsigned else "BIGINT"
    if type_name in ("SMALLINT", "MEDIUMINT"):
        return "INT"
    if type_name == "TINYINT":
        # (1) 只是显示宽度，不应据此推断布尔语义。
        return "SMALLINT" if unsigned else "TINYINT"
    if type_name in ("BOOLEAN", "BOOL"):
        # 显式声明的布尔别名保留业务语义；不从 TINYINT(1) 反推。
        return "BOOLEAN"
    if type_name == "BIT":
        # Debezium BIT(1) 输出 boolean；BIT(n>1) 是 io.debezium.data.Bits
        # bytes，且不受 binary.handling.mode=base64 控制，不能直接当布尔/整型。
        bit_length = _as_int(length)
        if bit_length is None:
            for raw_type in (col.get("typeExpression"), col.get("typeName")):
                matched = re.match(
                    r"^\s*BIT\s*\(\s*(\d+)\s*\)", raw_type or "", re.IGNORECASE
                )
                if matched:
                    bit_length = int(matched.group(1))
                    break
        if bit_length is None:
            if length not in (None, ""):
                raise TypeMappingError(
                    f"invalid BIT length={length!r} col={col.get('name')}"
                )
            bit_length = 1  # MySQL 裸 BIT 默认 BIT(1)
        if not 1 <= bit_length <= 64:
            raise TypeMappingError(
                f"invalid BIT length={bit_length} col={col.get('name')}; expect 1..64"
            )
        if bit_length == 1:
            return "BOOLEAN"
        raise TypeMappingError(
            f"unsupported multi-bit typeName={col.get('typeName')} "
            f"col={col.get('name')} length={bit_length}; "
            "Debezium BIT(n>1) uses bytes; explicit ODS conversion required"
        )
    if type_name == "VARCHAR":
        # MySQL length=字符数；StarRocks VARCHAR=字节。utf8mb4 最多 4 字节/字符
        n = _as_int(length, SR_STRING_LEN) or SR_STRING_LEN
        n = min(max(n * 4, 1), SR_VARCHAR_MAX)
        return f"VARCHAR({n})"
    if type_name == "CHAR":
        n = _as_int(length, 1) or 1
        n_bytes = min(max(n * 4, 1), SR_VARCHAR_MAX)
        # StarRocks CHAR 上限 255 字节；超出则降级 VARCHAR
        if n_bytes <= 255:
            return f"CHAR({n_bytes})"
        return f"VARCHAR({n_bytes})"
    # TINYTEXT=255 仍用 STRING；TEXT=65535 > STRING(65533)，必须显式 VARCHAR。
    # MEDIUMTEXT/LONGTEXT 超过 StarRocks VARCHAR 上限，截到 SR_VARCHAR_MAX。
    if type_name == "TINYTEXT":
        return "STRING"
    if type_name == "TEXT":
        return f"VARCHAR({MYSQL_TEXT_BYTES})"
    if type_name in ("MEDIUMTEXT", "LONGTEXT"):
        return f"VARCHAR({SR_VARCHAR_MAX})"
    if type_name in ("DECIMAL", "NUMERIC"):
        p = _as_int(length, 18) or 18
        s = _as_int(scale, 2)
        if s is None:
            s = 2
        p = min(max(p, 1), 38)
        s = min(max(s, 0), p)
        return f"DECIMAL({p},{s})"
    if type_name in ("DATETIME", "TIMESTAMP"):
        return "DATETIME"
    if type_name == "DATE":
        return "DATE"
    if type_name == "TIME":
        return "VARCHAR(32)"
    if type_name == "JSON":
        return "JSON"
    if type_name in ("DOUBLE", "FLOAT", "REAL"):
        return "DOUBLE"
    # 二进制族 → STRING：与国内链路推荐的 Debezium binary.handling.mode=base64 对齐。
    # Landing（Avro string / Parquet 字符串）存 Base64 文本，规避 bytes 字符集问题；
    # 业务侧按需 from_base64 解码。若 Source 仍为默认 bytes，应改映射为 VARBINARY，勿当 STRING。
    # 参见文档《Dataphin StarRocks 入仓实践》§3.0。
    if type_name in ("BLOB", "TINYBLOB", "MEDIUMBLOB", "LONGBLOB", "BINARY", "VARBINARY"):
        return "STRING"
    if type_name == "ENUM":
        return "VARCHAR(256)"
    if type_name == "SET":
        return "VARCHAR(512)"
    raise TypeMappingError(
        f"unsupported typeName={col.get('typeName')} col={col.get('name')}"
    )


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


def require_column_ident(name: str) -> str:
    """与 stg/ods load 的 IDENT_RE 契约对齐，避免成功快照列名下游无法投影。"""
    if not name or not IDENT_RE.match(name):
        raise TypeMappingError(
            f"unsupported column name={name!r}; expect [A-Za-z0-9_]+"
        )
    return name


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


def sanitize_columns(columns: Sequence[Any]) -> List[Dict[str, Any]]:
    """过滤非法 columns[] 元素，避免缺 name / 非 dict 导致演进崩溃。"""
    cleaned: List[Dict[str, Any]] = []
    for col in columns:
        if not isinstance(col, dict):
            continue
        name = col.get("name")
        if not name or not str(name).strip():
            continue
        cleaned.append(col)
    return cleaned


def column_position(col: Dict[str, Any]) -> int:
    try:
        return int(col.get("position") or 0)
    except (TypeError, ValueError):
        return 0

def ods_table_name(cfg: EnvConfig, table: str) -> str:
    return f"ods_{cfg.src_schema}__{table}_{cfg.instance_name}_hi"

def ods_fqn(cfg: EnvConfig, table: str) -> str:
    return quote_fqn(cfg.sr_db, ods_table_name(cfg, table))


def dwd_table_name(cfg: EnvConfig, table: str, mode: str) -> str:
    return f"{DWD_TABLE_PREFIX}_{cfg.src_schema}__{table}_{cfg.instance_name}_{mode}"


def dwd_fqn(business_db: str, physical_table: str) -> str:
    return quote_fqn(business_db, physical_table)


# ---------------------------------------------------------------------------
# StarRocks 客户端
# ---------------------------------------------------------------------------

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


# ---------------------------------------------------------------------------
# ① CREATE ODS（OSS Landing 即 STG，仓内不再建 stg_*）
# ---------------------------------------------------------------------------


def create_ods_table(
    sr: StarRocksClient,
    cfg: EnvConfig,
    table: str,
    columns: List[Dict[str, Any]],
    table_comment: Optional[str],
) -> None:
    """建 ODS 表。

    分桶用 RANDOM：__cdc_seq 虽是高基数（file+pos），但下游只按
    __oss_part_ts 全分区扫描，不按 __cdc_seq 裁剪或 join，HASH 无收益。
    省略 BUCKETS 交由 StarRocks 自动定桶，免去按表预估数据量。
    DWD 是 Primary Key 模型，仍须 HASH(业务主键)，不适用本策略。
    """
    # DUPLICATE KEY 列必须位于表定义最前且顺序一致
    col_defs: List[str] = [
        "    __cdc_seq       VARCHAR(128) NOT NULL",
        "    __oss_part_ts   DATETIME     NOT NULL",
    ]
    for col in sorted(columns, key=column_position):
        name = require_column_ident(str(col["name"]))
        sr_type = map_mysql_to_sr(col)
        cmt = escape_comment(col.get("comment"))
        cmt_sql = f" COMMENT '{cmt}'" if cmt else ""
        col_defs.append(f"    {quote_ident(name)} {sr_type}{cmt_sql}")
    col_defs.extend(
        [
            "    __cdc_op        VARCHAR(8)   NOT NULL",
            "    __cdc_ts        BIGINT       NOT NULL",
            "    __ingest_ts     DATETIME     NOT NULL",
        ]
    )
    # COMMENT 必须紧跟 key_desc，位于 PARTITION / PROPERTIES 之前
    tbl_cmt = escape_comment(table_comment)
    tbl_cmt_sql = f"\nCOMMENT '{tbl_cmt}'" if tbl_cmt else ""
    fqn = ods_fqn(cfg, table)
    sql = f"""
CREATE TABLE IF NOT EXISTS {fqn} (
{join_column_defs(col_defs)}
)
DUPLICATE KEY(__cdc_seq, __oss_part_ts){tbl_cmt_sql}
PARTITION BY date_trunc('hour', __oss_part_ts)
DISTRIBUTED BY RANDOM
{build_table_properties_ddl(cfg.ods_partition_live_number, cfg.replication_num)}
"""
    LOG.info("CREATE ODS %s", fqn)
    sr.execute(sql)


# ---------------------------------------------------------------------------
# ② evolve：只加不减
# ---------------------------------------------------------------------------


def diff_new_columns(
    target_columns: List[Dict[str, Any]], existing_names: Sequence[str]
) -> List[Dict[str, Any]]:
    existing = {n.lower() for n in existing_names}
    new_cols: List[Dict[str, Any]] = []
    for col in sorted(target_columns, key=column_position):
        name = str(col.get("name") or "")
        if not name or name.lower() in existing:
            continue
        new_cols.append(col)
    return new_cols


def load_ods_business_column_types(
    sr: StarRocksClient, cfg: EnvConfig, table: str
) -> List[Tuple[str, str]]:
    """
    information_schema 对 STRUCT 子字段支持因版本而异。
    用 ODS 打平列（去掉 __cdc_*）作为业务列名/类型权威，驱动 ODS diff。
    """
    return [
        (name, to_sr_ddl_type(col_type))
        for name, col_type in sr.list_column_types(cfg.sr_db, ods_table_name(cfg, table))
        if not name.startswith("__")
    ]


def classify_column_type_changes(
    target_columns: List[Dict[str, Any]],
    existing_types: Sequence[Tuple[str, str]],
) -> Tuple[List[Dict[str, Any]], List[str], List[str]]:
    """
    对比目标 columns[] 与现有 ODS 类型。
    返回 (widen_cols, kept_wider_msgs, type_warning_msgs)。

    - widen：仓内类型可加宽到目标 → 自动 MODIFY
    - kept_wider：仓内已比源端更宽（源端收窄）→ 保留宽类型，不报错、不改表
    - type_warning：其它不兼容变更 → 仅告警，不阻断同事件加列/加宽；人工通常忽略后靠本策略不再卡住
    """
    existing_map = {n.lower(): (n, t) for n, t in existing_types}
    widen_cols: List[Dict[str, Any]] = []
    kept_wider: List[str] = []
    type_warnings: List[str] = []
    for col in sorted(target_columns, key=column_position):
        name = str(col.get("name") or "")
        if not name:
            continue
        key = name.lower()
        if key not in existing_map:
            continue
        _, from_type = existing_map[key]
        try:
            to_type = map_mysql_to_sr(col)
        except TypeMappingError as exc:
            type_warnings.append(str(exc))
            continue
        if is_same_sr_type(from_type, to_type):
            continue
        from_norm = normalize_sr_type(from_type)
        if is_type_widen(from_type, to_type):
            widen_cols.append(
                {
                    "col": col,
                    "name": name,
                    "from_type": from_norm,
                    "to_type": to_type,
                }
            )
        elif is_type_widen(to_type, from_type):
            # 源端收窄、仓内更宽：超集策略下保留宽类型（等价于人工「忽略收窄」）
            kept_wider.append(f"keep_wider:{name}:{from_norm}->{to_type}")
        else:
            type_warnings.append(f"type_incompatible:{name}:{from_norm}->{to_type}")
    return widen_cols, kept_wider, type_warnings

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


def _retry_schema_change_job_from_note(raw_note: Any) -> Optional[Dict[str, Any]]:
    """恢复失败事件的提交凭据；兼容旧版 errors 文本中的原 JobId。"""
    if not raw_note:
        return None
    if isinstance(raw_note, str):
        try:
            note = json.loads(raw_note)
        except (TypeError, ValueError) as exc:
            raise SchemaEvolutionSafetyError("invalid schema_evolve_note JSON on retry") from exc
    else:
        note = raw_note
    if not isinstance(note, dict):
        raise SchemaEvolutionSafetyError("invalid schema_evolve_note object on retry")
    if "retry_previous_note" in note:
        return _retry_schema_change_job_from_note(note["retry_previous_note"])
    if "schema_change_job" in note:
        ref = note["schema_change_job"]
        if not isinstance(ref, dict):
            raise SchemaEvolutionSafetyError("invalid schema_change_job on retry")
        return ref
    errors = note.get("errors") or []
    if isinstance(errors, str):
        errors = [errors]
    refs = set()
    for error in errors:
        match = re.search(
            r"submitted schema change (?:FINISHED not confirmed|CANCELLED) "
            r"([A-Za-z0-9_]+)\.([A-Za-z0-9_]+) job=(\d+)\b", str(error)
        )
        if match:
            refs.add(match.groups())
        elif any(marker in str(error) for marker in (
            "submitted schema change FINISHED not confirmed",
            "submitted schema change CANCELLED",
            "ambiguous submitted schema change",
        )):
            # 旧版 job=None / 歧义失败缺少可恢复基线，不能按无任务放行。
            raise SchemaEvolutionSafetyError("legacy submitted schema change has no recoverable JobId")
    if len(refs) > 1:
        raise SchemaEvolutionSafetyError("ambiguous legacy schema change jobs on retry")
    if refs:
        db, table, job_id = next(iter(refs))
        return {"db": db, "table": table, "job_id": job_id}
    return None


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


def _alter_ods_and_wait(sr: StarRocksClient, cfg: EnvConfig, table: str, sql: str) -> None:
    _execute_ddl_wait(sr, cfg.sr_db, ods_table_name(cfg, table), sql, cfg=cfg)


def apply_alter_ods(
    sr: StarRocksClient,
    cfg: EnvConfig,
    table: str,
    columns: List[Dict[str, Any]],
    table_comment: Optional[str],
    *, retry_job: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """
    ODS 超集演进：只 ADD 新列 + 类型加宽；不 DROP、不收窄。
    类型不兼容 / 源端收窄 → 记 note 告警或 keep_wider，不阻断同事件其它兼容变更；
    不写入 errors，避免 schema_evolved 卡死与后续事件反复失败。
    未知类型的新列 → 仅该列记 errors 并跳过，其余列照常演进（schema_evolved 保持 0 转人工）。
    调用方须保证 ODS 已存在（新表走 CREATE 路径）。仓内不再演进 STG。
    """
    note: Dict[str, Any] = {
        **OSS_LANDING_NOTE,
        "ods_altered": False,
        "new_columns": [],
        "widened_columns": [],
        "kept_wider_than_source": [],
        "type_warnings": [],
        "already_exists": [],
        "errors": [],
        "policy": "superset_add_and_widen",
    }

    _wait_schema_change_before_reconcile(
        sr, cfg, cfg.sr_db, ods_table_name(cfg, table), retry_job=retry_job,
    )
    existing_types = load_ods_business_column_types(sr, cfg, table)
    existing_names = [n for n, _ in existing_types]
    new_cols = diff_new_columns(columns, existing_names)
    widen_cols, kept_wider, type_warnings = classify_column_type_changes(
        columns, existing_types
    )
    if kept_wider:
        note["kept_wider_than_source"] = kept_wider
        LOG.info("table=%s keep wider than source: %s", table, kept_wider)
    if type_warnings:
        note["type_warnings"] = type_warnings
        LOG.warning(
            "table=%s type warnings (non-blocking, manual review): %s",
            table,
            type_warnings,
        )

    if not new_cols and not widen_cols:
        note["already_exists"] = [c["name"] for c in columns]
        LOG.info("table=%s no additive change (ods already have source columns)", table)
        apply_comments(sr, cfg, table, columns, table_comment)
        return note

    ods = ods_fqn(cfg, table)
    sorted_new = []
    for col in sorted(new_cols, key=column_position):
        try:
            map_mysql_to_sr(col)
            sorted_new.append(col)
        except TypeMappingError as exc:
            note["errors"].append(str(exc))
    baseline_errors = len(note["errors"])

    # ODS：新列 ADD COLUMN
    add_clauses: List[str] = []
    for col in sorted_new:
        sr_type = map_mysql_to_sr(col)
        cmt = escape_comment(col.get("comment"))
        cmt_sql = f" COMMENT '{cmt}'" if cmt else ""
        add_clauses.append(
            f"ADD COLUMN {quote_ident(require_column_ident(col['name']))} {sr_type}{cmt_sql}"
        )
    if add_clauses:
        try:
            _alter_ods_and_wait(
                sr, cfg, table, f"ALTER TABLE {ods} {', '.join(add_clauses)}"
            )
            note["new_columns"] = [c["name"] for c in sorted_new]
            note["ods_altered"] = True
        except Exception as exc:  # noqa: BLE001
            if isinstance(exc, SchemaEvolutionSafetyError):
                raise
            if _is_already_exists_error(exc) and len(sorted_new) == 1:
                note["already_exists"].append(sorted_new[0]["name"])
            else:
                LOG.warning("ods batch ADD failed, fallback per-column: %s", exc)
                for col in sorted_new:
                    try:
                        sr_type = map_mysql_to_sr(col)
                        cmt = escape_comment(col.get("comment"))
                        cmt_sql = f" COMMENT '{cmt}'" if cmt else ""
                        _alter_ods_and_wait(
                            sr,
                            cfg,
                            table,
                            f"ALTER TABLE {ods} ADD COLUMN "
                            f"{quote_ident(require_column_ident(col['name']))} "
                            f"{sr_type}{cmt_sql}",
                        )
                        note["new_columns"].append(col["name"])
                        note["ods_altered"] = True
                    except Exception as col_exc:  # noqa: BLE001
                        if isinstance(col_exc, SchemaEvolutionSafetyError):
                            raise
                        if _is_already_exists_error(col_exc):
                            note["already_exists"].append(col["name"])
                        else:
                            note["errors"].append(f"ods_add_{col['name']}:{col_exc}")
    if len(note["errors"]) > baseline_errors:
        LOG.error(
            "ods add incomplete table=%s errors=%s; retry is idempotent",
            table,
            note["errors"],
        )
        return note

    # 类型加宽：ODS MODIFY COLUMN type [COMMENT ...]；仅 comment 的 MODIFY 另路径已跳过。
    if widen_cols:
        ods_modify_clauses: List[str] = []
        for w in widen_cols:
            cmt = escape_comment(w["col"].get("comment"))
            cmt_sql = f" COMMENT '{cmt}'" if cmt else ""
            ods_modify_clauses.append(
                f"MODIFY COLUMN {quote_ident(w['name'])} {w['to_type']}{cmt_sql}"
            )
        try:
            _alter_ods_and_wait(
                sr, cfg, table, f"ALTER TABLE {ods} {', '.join(ods_modify_clauses)}"
            )
            note["ods_altered"] = True
            note["widened_columns"] = [
                f"{w['name']}:{w['from_type']}->{w['to_type']}" for w in widen_cols
            ]
        except Exception as exc:  # noqa: BLE001
            if isinstance(exc, SchemaEvolutionSafetyError):
                raise
            LOG.warning("ods batch MODIFY widen failed, fallback per-column: %s", exc)
            for w in widen_cols:
                try:
                    cmt = escape_comment(w["col"].get("comment"))
                    cmt_sql = f" COMMENT '{cmt}'" if cmt else ""
                    _alter_ods_and_wait(
                        sr,
                        cfg,
                        table,
                        f"ALTER TABLE {ods} MODIFY COLUMN {quote_ident(w['name'])} "
                        f"{w['to_type']}{cmt_sql}",
                    )
                    note["ods_altered"] = True
                    note["widened_columns"].append(
                        f"{w['name']}:{w['from_type']}->{w['to_type']}"
                    )
                except Exception as col_exc:  # noqa: BLE001
                    if isinstance(col_exc, SchemaEvolutionSafetyError):
                        raise
                    note["errors"].append(f"ods_widen_{w['name']}:{col_exc}")
        if len(note["errors"]) > baseline_errors:
            LOG.error(
                "ods widen incomplete table=%s errors=%s; retry is idempotent",
                table,
                note["errors"],
            )
            return note

    apply_comments(sr, cfg, table, columns, table_comment)
    return note


def apply_comments(
    sr: StarRocksClient,
    cfg: EnvConfig,
    table: str,
    columns: List[Dict[str, Any]],
    table_comment: Optional[str],
) -> None:
    """
    仅 evolve 路径追齐表级 COMMENT。
    列 COMMENT：CREATE / ADD / 类型加宽 MODIFY 可带；仅 comment 的
    MODIFY COLUMN ... COMMENT 因当前 SR 不支持而跳过。
    """
    _ = columns  # 保留签名兼容调用方
    ods = ods_fqn(cfg, table)
    desired_tbl_cmt = table_comment or ""
    if not desired_tbl_cmt:
        return
    try:
        current_tbl_cmt = sr.get_table_comment(
            cfg.sr_db, ods_table_name(cfg, table)
        )
    except Exception as exc:  # noqa: BLE001
        LOG.warning("read table comment skip: %s", exc)
        current_tbl_cmt = None
    if current_tbl_cmt is not None and desired_tbl_cmt == current_tbl_cmt:
        return
    try:
        sr.execute(
            f"ALTER TABLE {ods} COMMENT = '{escape_comment(desired_tbl_cmt)}'"
        )
    except Exception as exc:  # noqa: BLE001
        LOG.warning("table comment skip: %s", exc)


# ---------------------------------------------------------------------------
# DWD：按 cdc_dwd_table 对 ODS 业务列做超集 CREATE / ALTER
# ---------------------------------------------------------------------------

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


# ---------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------

def main() -> int:
    sr: Optional[StarRocksClient] = None
    try:
        cfg = EnvConfig.from_env()
        LOG.info(
            "start cdc_schema_evolve_%s schema=%s tables=%s hour=%s max_workers=%s",
            cfg.instance_name,
            cfg.src_schema,
            cfg.src_tables,
            cfg.biz_hour_key,
            cfg.max_workers,
        )
        if not cfg.src_tables:
            LOG.warning("src_tables empty; nothing to create/evolve")
            return 0

        LOG.info(
            "schema change wait settings hard_limit=%ss warn_after=%ss poll=%ss (per phase)",
            cfg.schema_change_wait_timeout_sec, cfg.schema_change_warn_after_sec,
            SCHEMA_CHANGE_POLL_INTERVAL_SEC,
        )
        sr = StarRocksClient(cfg)
        # Schema ingest 由 cdc_schema_ingestion_{instance} 负责（本任务依赖其成功）
        failures = evolve_mysql_metadata(cfg, sr)
        return 2 if failures else 0
    except Exception:
        LOG.exception("cdc_schema_evolve aborted")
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


def _metadata_compatible(expected, actual):
    """Map 期望类型 vs 物理类型；物理可更宽。

    历史曾将 TINYINT(1) 误映射为 BOOLEAN，现已改为 TINYINT；已落地的 BOOLEAN/TINYINT
    实物仍允许保留（type_warning 不改表）。核验双向接受 BOOLEAN↔TINYINT。
    """
    if is_same_sr_type(expected, actual) or is_type_widen(expected, actual):
        return True
    return {normalize_sr_type(expected), normalize_sr_type(actual)} == {"BOOLEAN", "TINYINT"}


def evolve_mysql_metadata(cfg, sr):
    """按 max_workers 并发演进 binlog 与各 DWD 模式；失败只隔离本表/模式。"""
    failures = []
    workers = max(1, int(getattr(cfg, "max_workers", 1) or 1))

    def _client():
        if workers <= 1:
            return sr, False
        return StarRocksClient(cfg), True

    def _evolve_binlog(table):
        client, own = _client()
        work = None
        try:
            work = schema_metadata_runtime.capture(cfg, table)
            previous = work["config"]
            if previous["evolved_version"] == work["upstream"]["version"]:
                if schema_metadata_runtime.ready(previous, work["upstream"]):
                    if work["history_ids"]:
                        schema_metadata_runtime.publish(cfg, work, previous["target_columns_json"])
                    return None
                # Version numbers match but five-field success is incomplete or drifts from
                # latest (cutover / partial publish). Re-reconcile physically and republish.
                LOG.warning(
                    "aligned version lacks complete success; re-evolving table=%s evolved_version=%s",
                    table, previous["evolved_version"],
                )
            elif previous["evolved_version"] > work["upstream"]["version"]:
                raise ValueError("source version cannot go backwards")
            if previous["evolved_version"] > 0 and previous["evolved_primary_keys"] != work["upstream"]["primary_keys"]:
                raise ValueError("source primary-key changes are not supported")
            raw = work["upstream"]["columns_json"]
            cols = sanitize_columns(raw)
            comment = work["upstream"]["table_comment"]
            physical = ods_table_name(cfg, table)
            retry_jobs = []
            for previous_note in work.get("history_notes", []):
                retry_job = _retry_schema_change_job_from_note(previous_note)
                if retry_job is not None and retry_job not in retry_jobs:
                    retry_jobs.append(retry_job)
            # Validate prior submissions even when the target has disappeared.
            # Missing/ambiguous jobs must never be bypassed by CREATE.
            for retry_job in retry_jobs:
                _wait_schema_change_before_reconcile(client, cfg, cfg.sr_db, physical, retry_job=retry_job)
            exists = physical in client.tables_exist(cfg.sr_db, [physical])
            if previous["evolved_version"] > 0 and not exists:
                raise ValueError("retained target missing; automatic rebuild is prohibited")
            if not exists:
                create_ods_table(client, cfg, table, cols, comment)
            else:
                note = apply_alter_ods(client, cfg, table, cols, comment)
                # type_warnings are non-blocking (keep physical); only hard errors stop publish.
                if note.get("type_warnings"):
                    LOG.warning("binlog type warnings table=%s: %s", table, note["type_warnings"])
                if note.get("errors"):
                    raise ValueError("unsafe binlog change: " + str(note))
            wait = lambda: _wait_schema_change_before_reconcile(client, cfg, cfg.sr_db, physical)
            wait()
            comment_result = schema_metadata_runtime.sync_comments(
                client, cfg, cfg.sr_db, physical, raw, comment, wait)
            recovered = (schema_metadata_runtime.recover_retained_types(cfg, work)
                         if not previous["target_columns_json"] else {})
            targets = schema_metadata_runtime.physical_targets(
                client, cfg.sr_db, physical, raw, previous["target_columns_json"],
                map_mysql_to_sr, _metadata_compatible, comment, retained_source_types=recovered)
            schema_metadata_runtime.publish(cfg, work, targets, comment_result=comment_result)
            return None
        except Exception as exc:
            LOG.exception("binlog metadata evolve failed table=%s", table)
            try:
                schema_metadata_runtime.record_failure(cfg, work, exc)
            except Exception:
                LOG.exception("failed to audit binlog attempt table=%s", table)
            return (table, "binlog", str(exc))
        finally:
            if own:
                client.close()

    def _evolve_dwd(dwd):
        client, own = _client()
        try:
            work = schema_metadata_runtime.capture(cfg, dwd.src_table, dwd.table_mode)
            previous = work["config"]
            if previous["business_db"] != dwd.business_db or previous["pk_columns"] != list(dwd.pk_columns):
                raise ValueError("mode identity changed after enumeration")
            if previous["evolved_version"] == work["upstream"]["version"]:
                schema_metadata_runtime.load_success(cfg, dwd.src_table, dwd.table_mode)
                return None
            # Use the captured current configuration, exactly as load-side
            # evolution does, rather than a possibly stale enumeration value.
            dwd = replace(dwd, partition_live_number=resolve_dwd_partition_live_number(
                dwd.table_mode, previous.get("partition_live_number")))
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
                existing = {db + "." + physical} if physical in client.tables_exist(db, [physical]) else set()
                if previous["evolved_version"] > 0 and not existing:
                    raise ValueError("retained mode target missing; rebuild is prohibited")
                _sync_one_dwd_target(client, cfg, replace(dwd, business_db=db), types, comments, comment, existing)
                wait = lambda: _wait_schema_change_before_reconcile(client, cfg, db, physical)
                wait()
                comment_results.append(schema_metadata_runtime.sync_comments(
                    client, cfg, db, physical, semantic_columns, comment, wait))
                expected = {c["column_name"].lower(): c["target_type"] for c in upstream}
                verified.append(schema_metadata_runtime.physical_targets(
                    client, db, physical, semantic_columns, previous["target_columns_json"],
                    lambda c: expected[c["name"].lower()], _metadata_compatible, comment,
                    exclude_columns=DWD_TECH_COLUMNS))
            # business_db already ending with _dev yields a single catalog; otherwise require prod+dev.
            if len(verified) == 2:
                if not schema_metadata_runtime.same_structure(verified[0], verified[1]):
                    raise ValueError("production/dev physical business schemas differ")
            elif len(verified) != 1:
                raise ValueError("expected 1 or 2 dwd target catalogs, got %d: %s" % (len(verified), target_dbs))
            schema_metadata_runtime.publish(cfg, work, verified[0], comment_result=dict(
                verified=all(result["verified"] for result in comment_results),
                errors=[error for result in comment_results for error in result["errors"]]))
            return None
        except Exception as exc:
            LOG.exception("mode metadata evolve failed table=%s mode=%s", dwd.src_table, dwd.table_mode)
            return (dwd.src_table, dwd.table_mode, str(exc))
        finally:
            if own:
                client.close()

    def _run_pool(items, worker, crash_label):
        if not items:
            return
        if workers <= 1:
            for item in items:
                result = worker(item)
                if result:
                    failures.append(result)
            return
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {pool.submit(worker, item): item for item in items}
            for fut in as_completed(futures):
                item = futures[fut]
                try:
                    result = fut.result()
                except Exception as exc:
                    LOG.exception("%s worker crashed item=%s", crash_label, item)
                    if crash_label == "binlog":
                        result = (item, "binlog", str(exc))
                    else:
                        result = (item.src_table, item.table_mode, str(exc))
                if result:
                    failures.append(result)

    _run_pool(list(cfg.src_tables), _evolve_binlog, "binlog")
    # Independent scan on EVERY run, including mode retries with no new DDL.
    _run_pool(load_dwd_table_configs(cfg), _evolve_dwd, "mode")
    # Per-source/mode failures do not block successful independent load gates.
    # Infrastructure/scope enumeration failures still propagate to main.
    LOG.info("metadata evolution completed failures=%s", failures)
    return failures

# END MYSQL METADATA CONSUMER

if __name__ == "__main__":
    sys.exit(main())
