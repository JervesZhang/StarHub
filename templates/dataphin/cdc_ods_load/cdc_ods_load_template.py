#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Dataphin 代码任务模板：cdc_ods_load_{instance}_{schema}

职责（对齐《MySQL CDC 国内阿里云 Dataphin StarRocks 入仓实践》4.2 / 4.3）：
  Schema 级：从表清单 `cdc_table`（cdc-manager MySQL，enabled=1 且未软删，库/实例未软删，
     first_hour_key IS NULL 或 <= 本小时；接入后才有责任）/ OSS hr= 目录
  → INSERT…FILES(parquet) 打平投影 → ods_*_hi（OSS Landing 即 STG，仓内不再落 stg_*）
  ODS 物理分区：PARTITION BY date_trunc('hour', __oss_part_ts)，与 hr= 一一对应。

加载策略：
  表注释修改/读取/核验失败仅记录，不作为演进、发布或加载失败；结构失败仍阻断。
  列注释：CREATE / ADD / 类型加宽可带；仅 comment 的 MODIFY 暂不追齐（SR 不支持）。
  0. 按 max_workers 线程池按表并行：同线程内先演进 ODS 再走账本/landing_ready/加载；
     表间互不阻塞，轻量表可先完成。空小时也不绕过演进。
     StarRocks 连接按线程本地复用，任务结束统一关闭。
  1. 查 MySQL `cdc_partition_readiness.landing_ready`（LANDING_READY=Signal⓪∧①∧②）
     已就绪表立即落仓；未就绪表按间隔轮询，直至全部处理完或超时失败
  2. 列举 OSS hr=yyyyMMddHH/ parquet（含 size）；无文件则不新建分区
  3. 读 本层成功快照，`coalesce(after.col, before.col)` + `__cdc_*` 写入 ODS
  4. 有 parquet：本小时源表存在 CREATE/ALTER 时，直接 DESC FILES 按 schema 分组投影，
     规避混 schema 先失败再回退（回退可能触发 StarRocks BUG）。否则文件数且体积
     均未超 files_batch_max_* 时整小时 `*.parquet` glob；任一超阈值则切批 FILES。
     首批：分区存在则 INSERT OVERWRITE PARTITION，否则 INSERT INTO；后续批 INSERT INTO
  5. 无行则不建分区
  6. 每表加载后立即 UPSERT `cdc_load_record`（layer=ods）；已有
     `status in (ok,skipped)` 的记录跳过写入（强制重跑须先 DELETE）

依赖编排：
  本任务依赖同周期 cdc_schema_ingestion_{instance} 成功，与 DWD load 并行启动。
  按 max_workers 线程池按表并行（同线程本层演进→加载）；加载后及账本事务内再核验成功快照。
  独立调度的 schema_evolve 已从 DAG 移除；物理 helper 仍由其模板提供给本层 bundle。
  landing / partition readiness 为可选辅助任务，不作为默认整库调度前置。

部署：
  - 推荐任务名：cdc_ods_load_mysql_a_bigdata_test
  - 类型：Python 代码任务；依赖：pymysql；OSS 使用 oss2，S3 使用 boto3

依赖：
  pip: pymysql
  pip: oss2 / boto3   # 按存储后端选择，用于 hr= 目录预检
"""

from __future__ import annotations

import logging
import os
import re
import sys
import threading
import time
from concurrent.futures import CancelledError, ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Set, Tuple
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

import pymysql

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
)
LOG = logging.getLogger("cdc_ods_load")

IDENT_RE = re.compile(r"^[A-Za-z0-9_]+$")
BIZDATE_RE = re.compile(r"^\d{8}$")
BIZHOUR_RE = re.compile(r"^\d{1,2}$")
SQL_DEBUG_MAX = 1200
DEFAULT_READINESS_POLL_INTERVAL_SEC = 30
DEFAULT_READINESS_WAIT_TIMEOUT_SEC = 1800
MAX_READINESS_POLL_INTERVAL_SEC = 3600
MAX_READINESS_WAIT_TIMEOUT_SEC = 21600
LANDING_IN_CHUNK_SIZE = 200
WAITING_TABLE_LOG_LIMIT = 20
CLEAR_MODE_ALREADY = "already"
OSS_LIST_MAX_KEYS = 1000
DEFAULT_FILES_BATCH_MAX_FILES = 500
DEFAULT_ODS_TIMESTAMP_TIMEZONE = "Asia/Shanghai"
_ODS_TIMEZONE_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_./+-]{0,63}$")
_MYSQL_TIMESTAMP_RE = re.compile(r"^TIMESTAMP(?:\s*\(\s*\d+\s*\))?(?:\s|$)", re.I)
_ODS_DATETIME_RE = re.compile(r"DATETIME(?:\(\d+\))?", re.I)
DEFAULT_FILES_BATCH_MAX_BYTES = 8 * 1024 * 1024 * 1024
MAX_FILES_BATCH_MAX_FILES = 5000
MAX_FILES_BATCH_MAX_BYTES = 64 * 1024 * 1024 * 1024
MAX_FILES_PATH_CHARS = 128 * 1024
SR_QUERY_TIMEOUT_SEC = 20 * 60
SR_CLIENT_TIMEOUT_SLACK_SEC = 60
# 3.3 INSERT 走 query_timeout；insert_timeout 自 3.4 才有。未知变量 errno=1193。
SR_TIMEOUT_SESSION_VARS = ("query_timeout", "insert_timeout")
MYSQL_ER_UNKNOWN_SYSTEM_VARIABLE = 1193
LOAD_KEEP_STATUSES = frozenset({"ok", "skipped"})
_SQL_SECRET_RE = re.compile(
    r'("aws\.s3\.(?:access_key|secret_key)"\s*=\s*")([^"]*)(")',
    re.IGNORECASE,
)
_STRUCT_CAST_REJECTED_MARKERS = (
    "not support cast struct",
    "not supported to cast struct",
    "not support to cast struct",
    "cannot cast struct",
    "can not cast struct",
    "can't cast struct",
)
_FILES_PROJECT_FALLBACK_MARKERS = _STRUCT_CAST_REJECTED_MARKERS + (
    "unknown column",
    "unknown field",
    "doesn't exist",
    "does not exist",
    "cannot resolve",
    "cannot be resolved",
    "can not resolve",
    "can not be resolved",
    "column not found",
    "no matching function with name coalesce",
)
_SR_TYPE_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_<>,() ]*$")
_UNSIGNED_TYPE_RE = re.compile(r"\b(unsigned|signed|zerofill)\b", re.IGNORECASE)
_INT_WIDTH_RE = re.compile(
    r"^(tinyint|smallint|mediumint|int|integer|bigint)\s*\(\s*\d+\s*\)",
    re.IGNORECASE,
)


def _normalize_sr_cast_type(typ: str) -> str:
    """将 information_schema 的 MySQL 风格类型规范化为 StarRocks CAST 可用类型。

    StarRocks 的 CAST 不支持 `unsigned` / `signed` 关键字，也不接受整数显示宽度
    （如 `bigint(20)`、`int(11)`），否则报语法错误，需在此统一去除。
    """
    s = (typ or "").strip()
    s = _UNSIGNED_TYPE_RE.sub("", s)
    s = _INT_WIDTH_RE.sub(r"\1", s)
    return " ".join(s.split())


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


def _http_endpoint(endpoint: str) -> str:
    value = endpoint.strip().rstrip("/")
    return value if "://" in value else f"https://{value}"


def _storage_settings(
    storage_type: str, endpoint: str, s3_region: str
) -> Tuple[str, str]:
    """独立模板内解析后端；AWS 标准 S3 endpoint 自动识别，其他 endpoint 默认 OSS。"""
    backend = (storage_type or "auto").strip().lower()
    if backend not in {"auto", "oss", "s3"}:
        raise ValueError(f"illegal storage_type: {storage_type!r} (expect auto/oss/s3)")
    parsed = urlsplit(_http_endpoint(endpoint))
    if (
        parsed.scheme not in {"http", "https"} or not parsed.hostname
        or parsed.username or parsed.password or parsed.path not in {"", "/"}
        or parsed.query or parsed.fragment
    ):
        raise ValueError("object storage endpoint must be an HTTP(S) service endpoint")
    aws = re.fullmatch(
        r"s3(?:[.-](?:dualstack\.)?([a-z]{2}(?:-[a-z0-9]+)+-\d+))?"
        r"\.amazonaws\.com(?:\.cn)?",
        parsed.hostname.lower(),
    )
    if backend == "auto":
        backend = "s3" if aws else "oss"
    region = (s3_region or "").strip()
    if backend == "s3":
        if not region and aws:
            region = aws.group(1) or "us-east-1"
        if not region:
            raise ValueError("s3_region required for a custom S3 endpoint")
        if not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", region):
            raise ValueError(f"illegal s3_region: {region!r}")
    return backend, region


def _make_s3_client(endpoint: str, region: str, ak: str, sk: str):
    """使用 S3 SigV4；按需导入，OSS 部署不依赖 boto3。"""
    try:
        import boto3
        from botocore.config import Config
    except ImportError as exc:
        raise RuntimeError(
            "boto3 is required for S3 object storage; pip install boto3"
        ) from exc
    return boto3.client(
        "s3",
        endpoint_url=_http_endpoint(endpoint),
        region_name=region,
        aws_access_key_id=ak,
        aws_secret_access_key=sk,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


@dataclass
class EnvConfig:
    """Dataphin 离线计算模板参数，运行前由平台文本替换。"""

    instance_name: str
    src_schema: str
    src_tables: List[str]
    bizdate: str
    bizhour: str

    sr_host: str
    sr_port: int = 9030
    sr_user: str = "root"
    sr_password: str = ""
    sr_db: str = "ingestion_cdc"
    ods_timestamp_timezone: str = DEFAULT_ODS_TIMESTAMP_TIMEZONE

    oss_bucket: str = "cdc-landing-cn"
    oss_s3_endpoint: str = "oss-cn-hangzhou-internal.aliyuncs.com"
    oss_ak: str = ""
    oss_sk: str = ""
    cdc_prefix: str = "cdc"
    topic_prefix: str = ""

    continue_on_table_error: bool = False
    max_workers: int = 1
    read_timeout_sec: int = 3600
    files_batch_max_files: int = DEFAULT_FILES_BATCH_MAX_FILES
    files_batch_max_bytes: int = DEFAULT_FILES_BATCH_MAX_BYTES
    readiness_poll_interval_sec: int = DEFAULT_READINESS_POLL_INTERVAL_SEC
    readiness_wait_timeout_sec: int = DEFAULT_READINESS_WAIT_TIMEOUT_SEC
    mysql_host: str = ""
    mysql_port: int = 3306
    mysql_user: str = ""
    mysql_password: str = ""
    mysql_db: str = "lute_cdc_metadata"
    storage_type: str = "auto"
    s3_region: str = ""

    # 与 schema_evolve 使用同一物理演进参数；加载前按本层再次追齐。
    replication_num: int = 1
    schema_change_wait_timeout_sec: int = 7200
    schema_change_warn_after_sec: int = 1800
    ods_partition_live_number: int = 720
    # 运行时：本轮 evolve 遇到 schema 演进时置 True，加载直走 DESC FILES 分组。
    force_files_schema_project: bool = False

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
        raw_ods_timestamp_timezone = """@@{ods_timestamp_timezone}"""
        raw_oss_bucket = """@@{oss_bucket}"""
        raw_oss_s3_endpoint = """@@{oss_s3_endpoint}"""
        raw_oss_ak = """@@{oss_ak}"""
        raw_oss_sk = """@@{oss_sk}"""
        raw_storage_type = """@@{storage_type}"""
        raw_s3_region = """@@{s3_region}"""
        raw_cdc_prefix = """@@{cdc_prefix}"""
        raw_continue_on_table_error = """@@{continue_on_table_error}"""
        raw_max_workers = """@@{max_workers}"""
        raw_read_timeout_sec = """@@{read_timeout_sec}"""
        raw_files_batch_max_files = """@@{files_batch_max_files}"""
        raw_files_batch_max_bytes = """@@{files_batch_max_bytes}"""
        raw_readiness_poll_interval_sec = """@@{readiness_poll_interval_sec}"""
        raw_readiness_wait_timeout_sec = """@@{readiness_wait_timeout_sec}"""
        raw_mysql_host = """@@{mysql_host}"""
        raw_mysql_port = """@@{mysql_port}"""
        raw_mysql_user = """@@{mysql_user}"""
        raw_mysql_password = """@@{mysql_password}"""
        raw_mysql_db = """@@{mysql_db}"""

        instance_name = _resolve_param("src_instance", raw_src_instance)
        src_schema = _resolve_param("src_schema", raw_src_schema)

        cdc_prefix = _resolve_param(
            "cdc_prefix", raw_cdc_prefix, required=False, default="cdc"
        )
        cdc_prefix = cdc_prefix.strip("/") or "cdc"
        topic_prefix = f"cdc.{instance_name}.{src_schema}"

        cfg = cls(
            replication_num=parse_int("""@@{replication_num}""", name="replication_num", default=1),
            schema_change_wait_timeout_sec=parse_int(
                """@@{schema_change_wait_timeout_sec}""", name="schema_change_wait_timeout_sec", default=7200),
            schema_change_warn_after_sec=parse_int(
                """@@{schema_change_warn_after_sec}""", name="schema_change_warn_after_sec", default=1800),
            ods_partition_live_number=parse_int(
                """@@{ods_partition_live_number}""", name="ods_partition_live_number", default=720),
            instance_name=instance_name,
            src_schema=src_schema,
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
            ods_timestamp_timezone=_resolve_param(
                "ods_timestamp_timezone", raw_ods_timestamp_timezone,
                required=False, default=DEFAULT_ODS_TIMESTAMP_TIMEZONE,
            ),
            oss_bucket=_resolve_param("oss_bucket", raw_oss_bucket),
            oss_s3_endpoint=_resolve_param("oss_s3_endpoint", raw_oss_s3_endpoint).rstrip("/"),
            oss_ak=_resolve_param("oss_ak", raw_oss_ak, required=False, default=""),
            oss_sk=_resolve_param("oss_sk", raw_oss_sk, required=False, default=""),
            storage_type=_resolve_param(
                "storage_type", raw_storage_type, required=False, default="auto"
            ),
            s3_region=_resolve_param(
                "s3_region", raw_s3_region, required=False,
                default=_env_fallback("aws_region") or _env_fallback("aws_default_region") or "",
            ),
            cdc_prefix=cdc_prefix,
            topic_prefix=topic_prefix,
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
            files_batch_max_files=parse_int(
                raw_files_batch_max_files,
                name="files_batch_max_files",
                default=DEFAULT_FILES_BATCH_MAX_FILES,
            ),
            files_batch_max_bytes=parse_int(
                raw_files_batch_max_bytes,
                name="files_batch_max_bytes",
                default=DEFAULT_FILES_BATCH_MAX_BYTES,
            ),
            readiness_poll_interval_sec=parse_int(
                raw_readiness_poll_interval_sec,
                name="readiness_poll_interval_sec",
                default=DEFAULT_READINESS_POLL_INTERVAL_SEC,
            ),
            readiness_wait_timeout_sec=parse_int(
                raw_readiness_wait_timeout_sec,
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
        )
        cfg.validate()
        cfg.src_tables = load_enabled_src_tables(cfg)
        cfg.validate_tables()
        return cfg

    def validate(self) -> None:
        for name in ("replication_num", "schema_change_wait_timeout_sec", "schema_change_warn_after_sec", "ods_partition_live_number"):
            if getattr(self, name) <= 0:
                raise ValueError(f"illegal {name}: {getattr(self, name)}")
        if self.schema_change_warn_after_sec >= self.schema_change_wait_timeout_sec:
            raise ValueError("schema_change_warn_after_sec must be less than schema_change_wait_timeout_sec")
        for label, value in (
            ("src_instance", self.instance_name),
            ("src_schema", self.src_schema),
            ("sr_db", self.sr_db),
        ):
            if not IDENT_RE.match(value):
                raise ValueError(f"illegal {label}: {value!r}")
        if not _ODS_TIMEZONE_RE.fullmatch(self.ods_timestamp_timezone):
            raise ValueError(
                f"illegal ods_timestamp_timezone: {self.ods_timestamp_timezone!r}"
            )
        if not self.sr_host:
            raise ValueError("sr_host is empty")
        if self.sr_port <= 0 or self.sr_port > 65535:
            raise ValueError(f"illegal sr_port: {self.sr_port}")
        if self.read_timeout_sec <= 0:
            raise ValueError(f"illegal read_timeout_sec: {self.read_timeout_sec}")
        if self.files_batch_max_files < 0:
            raise ValueError(
                f"illegal files_batch_max_files: {self.files_batch_max_files}"
            )
        if self.files_batch_max_files > MAX_FILES_BATCH_MAX_FILES:
            raise ValueError(
                f"files_batch_max_files too large: {self.files_batch_max_files}"
            )
        if self.files_batch_max_bytes < 0:
            raise ValueError(
                f"illegal files_batch_max_bytes: {self.files_batch_max_bytes}"
            )
        if self.files_batch_max_bytes > MAX_FILES_BATCH_MAX_BYTES:
            raise ValueError(
                f"files_batch_max_bytes too large: {self.files_batch_max_bytes}"
            )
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
        if not self.oss_bucket:
            raise ValueError("oss_bucket is empty")
        if not self.oss_s3_endpoint:
            raise ValueError("oss_s3_endpoint is empty")
        if "\n" in self.oss_ak or "\r" in self.oss_ak:
            raise ValueError("oss_ak must not contain newlines")
        if "\n" in self.oss_sk or "\r" in self.oss_sk:
            raise ValueError("oss_sk must not contain newlines")
        self.storage_type, self.s3_region = _storage_settings(
            self.storage_type, self.oss_s3_endpoint, self.s3_region
        )
        if not self.mysql_host:
            raise ValueError("mysql_host is empty")
        if not IDENT_RE.match(self.mysql_db):
            raise ValueError(f"illegal mysql_db: {self.mysql_db!r}")
        if self.mysql_port <= 0 or self.mysql_port > 65535:
            raise ValueError(f"illegal mysql_port: {self.mysql_port}")

    def validate_tables(self) -> None:
        if len(self.src_tables) != len(set(self.src_tables)):
            raise ValueError(f"duplicate src_tables: {self.src_tables}")
        for table in self.src_tables:
            if not IDENT_RE.match(table):
                raise ValueError(f"illegal table name: {table!r}")

    @property
    def storage_backend(self) -> str:
        return _storage_settings(self.storage_type, self.oss_s3_endpoint, self.s3_region)[0]

    @property
    def biz_hour_key(self) -> str:
        return f"{self.bizdate}{self.bizhour}"

    @property
    def part_ts_sql(self) -> str:
        """SQL 字面：本小时分区时间戳（整点）。"""
        return f"str_to_date('{self.biz_hour_key}', '%Y%m%d%H')"

    @property
    def part_ts_display(self) -> str:
        return (
            f"{self.bizdate[:4]}-{self.bizdate[4:6]}-{self.bizdate[6:8]} "
            f"{self.bizhour}:00:00"
        )

    def topic_name(self, table: str) -> str:
        return f"{self.topic_prefix}.{table}"

    def parquet_prefix(self, table: str) -> str:
        topic = self.topic_name(table)
        return (
            f"{self.cdc_prefix}/{self.instance_name}/{self.src_schema}/"
            f"{topic}/hr={self.biz_hour_key}/"
        )

    def parquet_path(self, table: str) -> str:
        # FILES 统一使用 S3 客户端，避免 EMR Jindo 接管 oss:// 并忽略 SQL 凭据。
        return f"s3://{self.oss_bucket}/{self.parquet_prefix(table)}*.parquet"


@dataclass
class TableLoadResult:
    table: str
    status: str  # ok | failed | skipped
    message: str = ""
    rows_hint: Optional[int] = None
    clear_mode: str = ""  # overwrite | insert | skip | exists | already


@dataclass(frozen=True)
class ParquetObject:
    uri: str
    size: int
    key: str


def validate_table_name(table: str) -> None:
    if not IDENT_RE.match(table):
        raise ValueError(f"illegal table name: {table!r}")


def quote_ident(name: str) -> str:
    if not IDENT_RE.match(name):
        raise ValueError(f"illegal identifier: {name!r}")
    return f"`{name}`"


def quote_fqn(db: str, table: str) -> str:
    return f"{quote_ident(db)}.{quote_ident(table)}"


def escape_sql_str(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"')


def ods_table_name(cfg: EnvConfig, table: str) -> str:
    return f"ods_{cfg.src_schema}__{table}_{cfg.instance_name}_hi"


def ods_fqn(cfg: EnvConfig, table: str) -> str:
    return quote_fqn(cfg.sr_db, ods_table_name(cfg, table))


def _row_get_ci(row: Dict[str, Any], *names: str) -> str:
    keyed = {str(k).lower().replace(" ", ""): v for k, v in row.items()}
    for name in names:
        val = keyed.get(name.lower().replace(" ", ""))
        if val is not None and str(val).strip():
            return str(val).strip()
    return ""


def _is_safe_sr_type(typ: str) -> bool:
    s = (typ or "").strip()
    return bool(s) and _SR_TYPE_RE.match(s) is not None


def _extract_struct_type_body(type_str: str) -> str:
    """取出 struct<...> / struct{...} 内部字段列表。"""
    raw = type_str or ""
    m = re.search(r"struct\s*<", raw, flags=re.IGNORECASE)
    if m:
        open_ch, close_ch = "<", ">"
    else:
        m = re.search(r"struct\s*\{", raw, flags=re.IGNORECASE)
        if not m:
            return ""
        open_ch, close_ch = "{", "}"
    start = m.end()
    depth = 1
    i = start
    while i < len(raw) and depth:
        ch = raw[i]
        if ch == open_ch:
            depth += 1
        elif ch == close_ch:
            depth -= 1
        i += 1
    if depth != 0:
        return ""
    return raw[start : i - 1]


def _parse_struct_field_item(item: str) -> Optional[Tuple[str, str]]:
    """解析 `name type` / `name:type` / `` `name` type ``。"""
    item = (item or "").strip().rstrip(",")
    if not item:
        return None
    if item.startswith("`"):
        end = item.find("`", 1)
        if end < 0:
            return None
        name = item[1:end]
        typ = item[end + 1 :].lstrip().lstrip(":").strip()
    else:
        m = re.match(r"^([A-Za-z0-9_]+)\s*:?\s+(.+)$", item)
        if m:
            name, typ = m.group(1), m.group(2)
        elif ":" in item:
            name, typ = item.split(":", 1)
            name, typ = name.strip(), typ.strip()
        else:
            return None
    typ = re.sub(r"\s+", " ", typ or "").strip()
    if not name or not typ:
        return None
    return name, typ


def _split_struct_fields(body: str) -> List[Tuple[str, str]]:
    parts: List[str] = []
    buf: List[str] = []
    depth_angle = 0
    depth_brace = 0
    depth_paren = 0
    for ch in body or "":
        if ch == "<":
            depth_angle += 1
            buf.append(ch)
        elif ch == ">":
            depth_angle -= 1
            buf.append(ch)
        elif ch == "{":
            depth_brace += 1
            buf.append(ch)
        elif ch == "}":
            depth_brace -= 1
            buf.append(ch)
        elif ch == "(":
            depth_paren += 1
            buf.append(ch)
        elif ch == ")":
            depth_paren -= 1
            buf.append(ch)
        elif (
            ch == ","
            and depth_angle == 0
            and depth_brace == 0
            and depth_paren == 0
        ):
            parts.append("".join(buf).strip())
            buf = []
        else:
            buf.append(ch)
    tail = "".join(buf).strip()
    if tail:
        parts.append(tail)
    out: List[Tuple[str, str]] = []
    for raw in parts:
        parsed = _parse_struct_field_item(raw)
        if parsed:
            out.append(parsed)
    return out


def _struct_field_names(fields: Sequence[Tuple[str, str]]) -> Dict[str, str]:
    """struct 字段名 lowercase → 实际名 映射。

    FILES DESC 返回 parquet 内实际字段名（大小写与源表一致），投影引用必须用实际名；
    成功快照列名可能与其大小写不一致，故保留实际名供 `after`/`before` 引用，
    避免误用 成功快照名导致 StarRocks 报 cannot be resolved。
    """
    out: Dict[str, str] = {}
    for n, _ in fields:
        if n:
            out.setdefault(n.lower(), n)
    return out


def validate_timestamp_timezone(sr: StarRocksClient, timezone_name: str) -> None:
    """防止无效时区使 CONVERT_TZ 返回 NULL 并静默写入 ODS。"""
    rows = sr.fetchall(
        "SELECT CONVERT_TZ(CAST(REPLACE(REPLACE('2026-10-19T16:00:00Z', "
        "'T', ' '), 'Z', '') AS DATETIME), 'UTC', %s) AS converted",
        (timezone_name,),
    )
    if not rows or not _row_get_ci(rows[0], "converted"):
        raise ValueError(
            f"StarRocks cannot convert sample TIMESTAMP to ods_timestamp_timezone={timezone_name!r}"
        )


def _files_table_sql(cfg: EnvConfig, path: str) -> str:
    # 兼容调用方传入的旧 OSS URI，包括逗号分隔的切批路径。
    path_sql = escape_sql_str(re.sub(r"(^|,)oss://", r"\1s3://", path))
    cred = _files_cred_props(cfg)
    return f"""FILES(
    "path" = "{path_sql}",
    "format" = "parquet",
    {cred}
)"""


def _desc_nested_struct_field(col_name: str, prefix: str) -> Optional[str]:
    raw = (col_name or "").strip().strip("`")
    head = prefix + "."
    if raw.lower().startswith(head):
        child = raw[len(head) :].strip().strip("`")
        return child or None
    return None


def desc_files_struct_fields(
    sr: StarRocksClient, cfg: EnvConfig, table: str, *, path: str
) -> Dict[str, List[Tuple[str, str]]]:
    """DESC 单个（或同 schema 一批）path 的 `before`/`after` 子字段。

    禁止对小时 `*.parquet` 做 DESC：3.3 FILES 不会 union 混 schema 文件，
    glob 推断只代表一次采样，既不能代表旧文件，也不能代表新文件。
    """
    rows = sr.fetchall(f"DESC {_files_table_sql(cfg, path)}")
    if not rows:
        raise RuntimeError(f"DESC FILES empty table={table} path={path}")
    top: Dict[str, List[Tuple[str, str]]] = {}
    top_raw: Dict[str, str] = {}
    nested: Dict[str, List[Tuple[str, str]]] = {"before": [], "after": []}
    for row in rows:
        name = _row_get_ci(row, "field", "columnname", "name")
        key = name.lower()
        col_type = _row_get_ci(row, "type", "columntype")
        if key in ("before", "after"):
            top_raw[key] = col_type
            fields = _split_struct_fields(_extract_struct_type_body(col_type))
            if fields:
                top[key] = fields
            continue
        for prefix in ("before", "after"):
            child = _desc_nested_struct_field(name, prefix)
            if child:
                nested[prefix].append((child, col_type or "varchar"))
                break
    out: Dict[str, List[Tuple[str, str]]] = {}
    for key in ("before", "after"):
        fields = top.get(key) or nested[key]
        if not fields:
            raise RuntimeError(
                f"cannot parse {key} STRUCT from DESC FILES table={table} "
                f"path={path} type={top_raw.get(key)!r}"
            )
        out[key] = fields
    return out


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


def load_enabled_src_tables(cfg: EnvConfig) -> List[str]:
    """enabled 且对本小时有责任：first_hour_key 为空或 <= biz_hour_key。

    没有 enabled 表时返回空列表，由加载流程正常跳过并成功退出。
    """
    hour = cfg.biz_hour_key
    conn = mysql_connect(cfg)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT t.table_name, t.first_hour_key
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
    queried = 0
    tables: List[str] = []
    skipped: List[str] = []
    for row in rows:
        if not row or not row[0]:
            continue
        queried += 1
        name = str(row[0]).strip()
        first = str(row[1]).strip() if row[1] else ""
        if first and first > hour:
            skipped.append(f"{name}(first={first})")
            continue
        tables.append(name)
    if queried == 0:
        LOG.info(
            "cdc_table has no enabled tables (instance=%s schema=%s); skip",
            cfg.instance_name,
            cfg.src_schema,
        )
    if skipped:
        LOG.info(
            "skip tables before first_hour_key hour=%s count=%s tables=%s",
            hour,
            len(skipped),
            _waiting_log(skipped),
        )
    LOG.info(
        "src_tables from cdc_table queried=%s responsible=%s "
        "skipped_before_first=%s hour=%s",
        queried,
        len(tables),
        len(skipped),
        hour,
    )
    return tables


def _chunked(
    items: Sequence[str], size: int = LANDING_IN_CHUNK_SIZE
) -> List[List[str]]:
    if size <= 0:
        raise ValueError("chunk size must be positive")
    return [
        list(items[offset : offset + size])
        for offset in range(0, len(items), size)
    ]


def query_landing_ready(
    cfg: EnvConfig, tables: Sequence[str]
) -> Tuple[List[str], List[str]]:
    """按 `cdc_partition_readiness.landing_ready` 拆分已就绪 / 未就绪表。

    无就绪行视为未就绪（新表首次评估前不得 FILES）。保持 `tables` 原序。
    """
    if not tables:
        return [], []
    ready_set = set()
    conn = mysql_connect(cfg)
    try:
        with conn.cursor() as cur:
            for chunk in _chunked(tables):
                placeholders = ",".join(["%s"] * len(chunk))
                cur.execute(
                    f"""
                    SELECT src_table
                    FROM cdc_partition_readiness
                    WHERE src_instance = %s
                      AND src_schema = %s
                      AND biz_hour_key = %s
                      AND landing_ready = 1
                      AND src_table IN ({placeholders})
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


def _query_prior_ods_loads_impl(
    cfg: EnvConfig, tables: Sequence[str]
) -> Dict[str, TableLoadResult]:
    """重跑跳过：本小时 ODS 已成功。landing_ready_at 为空时只认 ok/skipped 记录。

    口径须与 persist_load_records / _ods_success_is_current 保持一致。
    """
    if not tables:
        return {}
    found: Dict[str, TableLoadResult] = {}
    conn = mysql_connect(cfg)
    try:
        with conn.cursor() as cur:
            for chunk in _chunked(tables):
                placeholders = ",".join(["%s"] * len(chunk))
                cur.execute(
                    f"""
                    SELECT l.src_table, l.status, l.clear_mode, l.rows_hint, l.message
                    FROM cdc_load_record l
                    INNER JOIN cdc_partition_readiness p
                      ON p.src_instance = l.src_instance
                     AND p.src_schema = l.src_schema
                     AND p.src_table = l.src_table
                     AND p.biz_hour_key = l.biz_hour_key
                    WHERE l.src_instance = %s
                      AND l.src_schema = %s
                      AND l.biz_hour_key = %s
                      AND l.layer = 'ods'
                      AND l.status IN ('ok', 'skipped')
                      AND p.landing_ready = 1
                      AND (
                        p.landing_ready_at IS NULL
                        OR l.loaded_at >= p.landing_ready_at
                      )
                      AND l.src_table IN ({placeholders})
                    """,
                    (cfg.instance_name, cfg.src_schema, cfg.biz_hour_key, *chunk),
                )
                for row in cur.fetchall():
                    table = str(row[0]).strip()
                    found[table] = TableLoadResult(
                        table=table,
                        status="skipped",
                        clear_mode=CLEAR_MODE_ALREADY,
                        rows_hint=row[3],
                        message="already loaded after landing_ready; skip reload",
                    )
    finally:
        conn.close()
    return found


def _files_cred_props(cfg: EnvConfig) -> str:
    backend, region = _storage_settings(
        cfg.storage_type, cfg.oss_s3_endpoint, cfg.s3_region
    )
    endpoint = _http_endpoint(cfg.oss_s3_endpoint)
    parsed = urlsplit(endpoint)
    if backend == "oss":
        # OSS region 仅使用配置获取的值，不从 endpoint 推断或覆盖。
        if not region:
            raise ValueError("s3_region required for FILES with an OSS endpoint")
        if not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", region):
            raise ValueError(f"illegal s3_region: {region!r}")
        # 保留已验证的 OSS endpoint 格式，SSL 单独显式指定。
        endpoint = parsed.netloc
    props = [
        ("aws.s3.endpoint", endpoint),
        ("aws.s3.region", region),
        ("aws.s3.access_key", cfg.oss_ak),
        ("aws.s3.secret_key", cfg.oss_sk),
        # OSS 禁止路径式地址，必须使用 bucket.endpoint 的虚拟主机式地址。
        ("aws.s3.enable_path_style_access", "false" if backend == "oss" else "true"),
        ("aws.s3.enable_ssl", "true" if parsed.scheme == "https" else "false"),
        ("aws.s3.use_aws_sdk_default_behavior", "false"),
        ("aws.s3.use_instance_profile", "false"),
    ]
    return ",\n    ".join(f'"{key}" = "{escape_sql_str(value)}"' for key, value in props)


class StarRocksClient:
    def __init__(self, cfg: EnvConfig):
        self.cfg = cfg
        client_timeout = max(
            int(cfg.read_timeout_sec), SR_QUERY_TIMEOUT_SEC + SR_CLIENT_TIMEOUT_SLACK_SEC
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
        self._apply_session_timeouts()

    def _apply_session_timeouts(self) -> None:
        """Set a fixed thirty-minute timeout on initial and reconnected sessions.

        Older StarRocks versions use query_timeout for INSERT. Ignore only an
        unsupported insert_timeout (1193); other SET failures close the connection
        and propagate, rather than silently falling back to FE defaults.
        """
        applied: List[str] = []
        try:
            for var in SR_TIMEOUT_SESSION_VARS:
                try:
                    self.execute(f"SET SESSION {var} = {SR_QUERY_TIMEOUT_SEC}")
                    applied.append(var)
                except pymysql.err.OperationalError as exc:
                    if (
                        var != "insert_timeout"
                        or not exc.args
                        or exc.args[0] != MYSQL_ER_UNKNOWN_SYSTEM_VARIABLE
                    ):
                        raise
                    LOG.debug("insert_timeout unsupported on this FE; use query_timeout")
        except Exception:
            self.close()
            raise
        LOG.info("SET SESSION %s=%s", ",".join(applied), SR_QUERY_TIMEOUT_SEC)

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
        LOG.info("SQL: %s", sql)
        with self.conn.cursor() as cur:
            cur.execute(sql, args)
            return cur.rowcount if cur.rowcount is not None else -1

    def fetchall(
        self, sql: str, args: Optional[Sequence[Any]] = None
    ) -> List[Dict[str, Any]]:
        with self.conn.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(sql, args)
            return list(cur.fetchall())

    def list_column_types(self, db: str, table: str) -> List[Tuple[str, str]]:
        rows = self.fetchall(
            """
            SELECT column_name, column_type
            FROM information_schema.columns
            WHERE table_schema = %s AND table_name = %s
            ORDER BY ordinal_position
            """,
            (db, table),
        )
        out: List[Tuple[str, str]] = []
        for r in rows:
            name = _row_get_ci(r, "column_name")
            if not name:
                raise RuntimeError(
                    f"information_schema missing column_name db={db} table={table}"
                )
            out.append((name, _row_get_ci(r, "column_type")))
        return out


# 线程本地复用 SR 连接：同 worker 多表共享；池大小自然等于活跃线程数。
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


def _sql_for_log(sql: str) -> str:
    return _SQL_SECRET_RE.sub(r"\1***\3", sql or "")[:SQL_DEBUG_MAX]


def _oss_bucket(cfg: EnvConfig):
    try:
        import oss2  # type: ignore
    except ImportError as exc:
        raise RuntimeError(
            "oss2 is required for OSS hour precheck; pip install oss2"
        ) from exc
    auth = oss2.Auth(cfg.oss_ak, cfg.oss_sk)
    return oss2, oss2.Bucket(auth, cfg.oss_s3_endpoint, cfg.oss_bucket)


def _fmt_bytes(n: int) -> str:
    if n >= 1024 ** 3:
        return f"{n / (1024 ** 3):.2f}GiB"
    if n >= 1024 ** 2:
        return f"{n / (1024 ** 2):.1f}MiB"
    if n >= 1024:
        return f"{n / 1024:.1f}KiB"
    return f"{n}B"


def _is_hour_dir_parquet(key: str, prefix: str) -> bool:
    """仅小时目录下一层 `*.parquet`，与 FILES glob `hr=…/*.parquet` 对齐。"""
    if not key.endswith(".parquet") or key.endswith("/") or not prefix:
        return False
    if not key.startswith(prefix):
        return False
    rel = key[len(prefix) :]
    return bool(rel) and "/" not in rel


def _iter_hour_objects(cfg: EnvConfig, prefix: str) -> Iterator[Tuple[str, int]]:
    """遍历全部分页，S3 client 在结束或失败时关闭。"""
    backend, region = _storage_settings(
        cfg.storage_type, cfg.oss_s3_endpoint, cfg.s3_region
    )
    if backend == "s3":
        client = _make_s3_client(cfg.oss_s3_endpoint, region, cfg.oss_ak, cfg.oss_sk)
        try:
            paginator = client.get_paginator("list_objects_v2")
            for page in paginator.paginate(
                Bucket=cfg.oss_bucket, Prefix=prefix,
                PaginationConfig={"PageSize": OSS_LIST_MAX_KEYS},
            ):
                for obj in page.get("Contents", []):
                    yield obj["Key"], obj.get("Size", 0)
        finally:
            client.close()
    else:
        oss2, bucket = _oss_bucket(cfg)
        for obj in oss2.ObjectIterator(bucket, prefix=prefix, max_keys=OSS_LIST_MAX_KEYS):
            yield getattr(obj, "key", "") or "", getattr(obj, "size", 0) or 0


def list_hour_parquet_objects(cfg: EnvConfig, table: str) -> List[ParquetObject]:
    """列出本小时目录下一层全部 parquet（URI + size），兼容 OSS / S3。"""
    prefix = cfg.parquet_prefix(table)
    out: List[ParquetObject] = []
    seen: Set[str] = set()
    for key, object_size in _iter_hour_objects(cfg, prefix):
        if not _is_hour_dir_parquet(key, prefix) or key in seen:
            continue
        if "," in key or "," in cfg.oss_bucket:
            raise RuntimeError(
                f"parquet key contains comma; FILES path cannot encode key={key}"
            )
        seen.add(key)
        size = max(0, int(object_size or 0))
        out.append(
            ParquetObject(
                uri=f"s3://{cfg.oss_bucket}/{key}",
                size=size,
                key=key,
            )
        )
    out.sort(key=lambda o: o.key)
    return out


def _batch_max_files(cfg: EnvConfig) -> int:
    if cfg.files_batch_max_files > 0:
        return cfg.files_batch_max_files
    return DEFAULT_FILES_BATCH_MAX_FILES


def _batch_max_bytes(cfg: EnvConfig) -> int:
    """切批体积上限；未配或 0 回退默认 8GiB，避免误关体积上限后整小时百 GiB glob。"""
    if cfg.files_batch_max_bytes > 0:
        return cfg.files_batch_max_bytes
    return DEFAULT_FILES_BATCH_MAX_BYTES


def _should_use_hour_glob(
    cfg: EnvConfig, objects: Sequence[ParquetObject], total_bytes: int
) -> bool:
    """文件数与体积均未超阈值（或 files_batch_max_files=0 关闭切批）时走整小时目录 glob。"""
    if cfg.files_batch_max_files <= 0:
        return True
    return (
        len(objects) <= _batch_max_files(cfg)
        and total_bytes <= _batch_max_bytes(cfg)
    )


def chunk_parquet_objects(
    objects: Sequence[ParquetObject],
    *,
    max_files: int,
    max_bytes: int,
) -> List[List[ParquetObject]]:
    """按文件数、体积、FILES path 字面长度切批；单文件超限仍独立成批。"""
    if max_files < 1:
        raise ValueError(f"illegal max_files: {max_files}")
    if max_bytes < 1:
        raise ValueError(f"illegal max_bytes: {max_bytes}")
    batches: List[List[ParquetObject]] = []
    current: List[ParquetObject] = []
    current_bytes = 0
    current_path_chars = 0

    def flush() -> None:
        nonlocal current, current_bytes, current_path_chars
        if current:
            batches.append(current)
            current = []
            current_bytes = 0
            current_path_chars = 0

    for obj in objects:
        if "," in obj.uri:
            flush()
            batches.append([obj])
            continue
        extra_chars = len(obj.uri) + (1 if current else 0)
        if current and (
            len(current) >= max_files
            or current_bytes + obj.size > max_bytes
            or current_path_chars + extra_chars > MAX_FILES_PATH_CHARS
        ):
            flush()
            extra_chars = len(obj.uri)
        current.append(obj)
        current_bytes += obj.size
        current_path_chars += extra_chars
    flush()
    return batches


def _batch_files_path(objects: Sequence[ParquetObject]) -> str:
    """StarRocks 3.2+ FILES path 支持逗号分隔的多文件 URI。"""
    if not objects:
        raise ValueError("empty parquet batch")
    for obj in objects:
        if "," in obj.uri:
            raise RuntimeError(
                f"parquet uri contains comma; FILES path cannot encode uri={obj.uri}"
            )
    if len(objects) == 1:
        return objects[0].uri
    return ",".join(obj.uri for obj in objects)


def resolve_hour_partition_name(
    sr: StarRocksClient, cfg: EnvConfig, table: str
) -> Optional[str]:
    """
    探测本小时分区名是否存在。
    date_trunc('hour') 表达式分区命名为 pYYYYMMDDHH（个别版本带 0000 后缀）；
    用 WHERE 精确查，避免 SHOW PARTITIONS 拉全量再内存遍历。
    """
    fqn = ods_fqn(cfg, table)
    candidates = (f"p{cfg.biz_hour_key}", f"p{cfg.biz_hour_key}0000")
    for name in candidates:
        rows = sr.fetchall(
            f'SHOW PARTITIONS FROM {fqn} WHERE PartitionName = "{name}"'
        )
        if rows:
            return name
    return None


def _is_files_project_fallback(exc: Exception) -> bool:
    msg = str(exc).lower()
    return any(m in msg for m in _FILES_PROJECT_FALLBACK_MARKERS)


def _cdc_meta_select(cfg: EnvConfig) -> str:
    return (
        "`op` AS `__cdc_op`,\n"
        "    `source`.`ts_ms` AS `__cdc_ts`,\n"
        "    concat(`source`.`file`, lpad(cast(`source`.`pos` AS STRING), 20, '0')) "
        "AS `__cdc_seq`,\n"
        "    current_timestamp() AS `__ingest_ts`,\n"
        f"    {cfg.part_ts_sql} AS `__oss_part_ts`"
    )


def _ods_insert_cols(columns: Sequence[str]) -> str:
    biz = ", ".join(quote_ident(n) for n in columns)
    return (
        f"{biz}, `__cdc_op`, `__cdc_ts`, `__cdc_seq`, "
        "`__ingest_ts`, `__oss_part_ts`"
    )


def _insert_ods_files_sql(
    cfg: EnvConfig,
    table: str,
    select_sql: str,
    columns: Sequence[str],
    *,
    path: str,
    overwrite: bool,
    partition_name: Optional[str],
) -> str:
    fqn = ods_fqn(cfg, table)
    if overwrite and not partition_name:
        raise RuntimeError(
            f"refusing INSERT OVERWRITE without partition table={table}"
        )
    verb = "INSERT OVERWRITE" if overwrite else "INSERT INTO"
    part_clause = ""
    if overwrite and partition_name:
        part_clause = f" PARTITION({quote_ident(partition_name)})"
    return f"""
{verb} {fqn}{part_clause} (
    {_ods_insert_cols(columns)}
)
SELECT
    {select_sql}
FROM {_files_table_sql(cfg, path)}
""".strip()


def _timestamp_to_ods_expr(raw_expr: str, timezone_name: str) -> str:
    """Debezium TIMESTAMP 是带 Z 的 UTC 字符串；先去掉 Z 再明确转换。"""
    if not _ODS_TIMEZONE_RE.fullmatch(timezone_name):
        raise ValueError(f"illegal ods_timestamp_timezone: {timezone_name!r}")
    return (
        "CONVERT_TZ(CAST(REPLACE(REPLACE("
        f"{raw_expr}, 'T', ' '), 'Z', '') AS DATETIME), "
        f"'UTC', '{timezone_name}')"
    )


def _coalesce_biz_selects(
    columns: Sequence[str],
    col_types: Dict[str, str],
    after_src: Optional[Dict[str, str]],
    before_src: Optional[Dict[str, str]],
    timestamp_columns: Set[str],
    timestamp_timezone: str,
) -> List[str]:
    type_by_lower = {n.lower(): t for n, t in col_types.items()}
    selects: List[str] = []
    for name in columns:
        q = quote_ident(name)
        typ = type_by_lower.get(name.lower())
        if name.lower() in timestamp_columns:
            if after_src is None and before_src is None:
                after_raw, before_raw = f"`after`.{q}", f"`before`.{q}"
            else:
                after_actual = (after_src or {}).get(name.lower())
                before_actual = (before_src or {}).get(name.lower())
                after_raw = (
                    f"`after`.{quote_ident(after_actual)}"
                    if after_actual is not None
                    else "CAST(NULL AS STRING)"
                )
                before_raw = (
                    f"`before`.{quote_ident(before_actual)}"
                    if before_actual is not None
                    else "CAST(NULL AS STRING)"
                )
            raw_expr = f"coalesce({after_raw}, {before_raw})"
            selects.append(
                f"{_timestamp_to_ods_expr(raw_expr, timestamp_timezone)} AS {q}"
            )
            continue
        if after_src is None and before_src is None:
            # 整小时 glob：假定 parquet 字段名与 成功快照列名一致，直接按列名引用
            selects.append(f"coalesce(`after`.{q}, `before`.{q}) AS {q}")
            continue
        if not typ or not _is_safe_sr_type(typ):
            raise RuntimeError(f"missing ODS type for column={name}")
        # 按 lowercase 命中后取 parquet 实际字段名引用，避免大小写不一致时无法解析
        after_actual = (after_src or {}).get(name.lower())
        before_actual = (before_src or {}).get(name.lower())
        after_expr = (
            f"CAST(`after`.{quote_ident(after_actual)} AS {typ})"
            if after_actual is not None
            else f"CAST(NULL AS {typ})"
        )
        before_expr = (
            f"CAST(`before`.{quote_ident(before_actual)} AS {typ})"
            if before_actual is not None
            else f"CAST(NULL AS {typ})"
        )
        selects.append(f"coalesce({after_expr}, {before_expr}) AS {q}")
    return selects


def build_insert_files_sql(
    cfg: EnvConfig,
    table: str,
    columns: Sequence[str],
    *,
    path: Optional[str] = None,
    overwrite: bool = False,
    partition_name: Optional[str] = None,
    col_types: Optional[Dict[str, str]] = None,
    after_src: Optional[Dict[str, str]] = None,
    before_src: Optional[Dict[str, str]] = None,
    timestamp_columns: Optional[Set[str]] = None,
) -> str:
    """FILES → ODS 打平投影。默认直接 coalesce；混 schema 时按文件字段 CAST/NULL-fill。"""
    if not columns:
        raise ValueError(f"no columns to project for table={table}")
    biz = _coalesce_biz_selects(
        columns,
        col_types or {},
        after_src,
        before_src,
        timestamp_columns or set(),
        cfg.ods_timestamp_timezone,
    )
    select_sql = ",\n    ".join(biz + [_cdc_meta_select(cfg)])
    return _insert_ods_files_sql(
        cfg,
        table,
        select_sql,
        columns,
        path=path or cfg.parquet_path(table),
        overwrite=overwrite,
        partition_name=partition_name,
    )


def _require_files_schema_overlap(
    columns: Sequence[str],
    after_src: Dict[str, str],
    before_src: Dict[str, str],
    *,
    table: str,
    path: str,
) -> None:
    # 用与 成功快照列的交集而非并集数量校验：字段改名/解析异常时并集数量可能不减，
    # 若只比较并集会放行导致旧文件全列被 NULL-fill 静默入库，故按交集骤降判定拒绝
    present = set(after_src) | set(before_src)
    cols_lower = {c.lower() for c in columns}
    common = present & cols_lower
    if len(common) * 2 < len(columns):
        raise RuntimeError(
            f"DESC FILES common field count={len(common)} far below ODS "
            f"count={len(columns)} table={table} path={path}; refuse NULL-fill "
            f"(union={len(present)})"
        )


def _ping_sr(sr: StarRocksClient, table: str, *, reason: str) -> None:
    try:
        sr.ensure_alive()
    except Exception as exc:
        raise RuntimeError(
            f"ods reconnect failed table={table} reason={reason}"
        ) from exc


def _insert_files_batches(
    sr: StarRocksClient,
    table: str,
    batches: Sequence[Sequence[ParquetObject]],
    *,
    overwrite: bool,
    partition_name: Optional[str],
    sql_builder: Callable[[str, bool, Optional[str]], str],
) -> int:
    if not batches:
        raise RuntimeError(f"empty FILES batch list table={table}")
    if overwrite and not partition_name:
        raise RuntimeError(
            f"refusing INSERT OVERWRITE without partition table={table}"
        )
    total = 0
    n = len(batches)
    for i, batch in enumerate(batches, start=1):
        if not batch:
            raise RuntimeError(f"empty FILES batch table={table} idx={i}/{n}")
        use_overwrite = overwrite and i == 1
        path = _batch_files_path(batch)
        LOG.info(
            "ods files batch table=%s idx=%s/%s files=%s bytes=%s overwrite=%s",
            table,
            i,
            n,
            len(batch),
            _fmt_bytes(sum(o.size for o in batch)),
            use_overwrite,
        )
        sql = sql_builder(
            path,
            use_overwrite,
            partition_name if use_overwrite else None,
        )
        LOG.debug(
            "ods files batch sql_chars=%s table=%s overwrite=%s files=%s",
            len(sql),
            table,
            use_overwrite,
            len(batch),
        )
        affected = sr.execute(sql)
        if affected is not None and affected > 0:
            total += affected
    return total


def execute_ods_files_project_by_schema(
    sr: StarRocksClient,
    cfg: EnvConfig,
    table: str,
    objects: Sequence[ParquetObject],
    columns: Sequence[str],
    col_types: Dict[str, str],
    timestamp_columns: Set[str],
    *,
    overwrite: bool,
    partition_name: Optional[str] = None,
) -> int:
    """
    混 schema / 缺列回退：逐文件 DESC，同 schema 合并后再切批投影插入。
    旧文件缺列填 NULL，新文件读出新列。3.3 FILES path 是单文件、逗号列表或 glob，
    小时 glob 不会 union，故不对 `*.parquet` 做 DESC/投影。
    """
    if not objects:
        raise RuntimeError(f"ods project fallback found no parquet table={table}")
    grouped: Dict[
        Tuple[Tuple[Tuple[str, str], ...], Tuple[Tuple[str, str], ...]],
        Tuple[Dict[str, str], Dict[str, str], List[ParquetObject]],
    ] = {}
    n_files = len(objects)
    for i, obj in enumerate(objects, start=1):
        if i == 1 or i % 200 == 0 or i == n_files:
            LOG.info(
                "ods files DESC progress table=%s idx=%s/%s",
                table,
                i,
                n_files,
            )
        fields = desc_files_struct_fields(sr, cfg, table, path=obj.uri)
        before_src = _struct_field_names(fields["before"])
        after_src = _struct_field_names(fields["after"])
        # 实际字段名大小写不同不能合批，否则投影会引用首个文件的字段名。
        # 同名但类型不同也分组，避免 FILES 对混合物理类型做错误推断。
        key = (tuple(sorted(fields["before"])), tuple(sorted(fields["after"])))
        if key not in grouped:
            _require_files_schema_overlap(
                columns, after_src, before_src, table=table, path=obj.uri
            )
            present = set(after_src) | set(before_src)
            missing = [n for n in columns if n.lower() not in present]
            LOG.info(
                "ods files schema table=%s null_fill=%s",
                table,
                missing,
            )
            grouped[key] = (before_src, after_src, [])
        grouped[key][2].append(obj)

    if not grouped:
        raise RuntimeError(f"ods project fallback grouped empty table={table}")
    max_files = _batch_max_files(cfg)
    max_bytes = _batch_max_bytes(cfg)
    total = 0
    first = True
    for before_src, after_src, group_objs in grouped.values():
        batches = chunk_parquet_objects(
            group_objs, max_files=max_files, max_bytes=max_bytes
        )

        def _project_sql(
            path: str,
            use_overwrite: bool,
            part_name: Optional[str],
            *,
            _before=before_src,
            _after=after_src,
        ) -> str:
            return build_insert_files_sql(
                cfg,
                table,
                columns,
                path=path,
                timestamp_columns=timestamp_columns,
                overwrite=use_overwrite,
                partition_name=part_name,
                col_types=col_types,
                after_src=_after,
                before_src=_before,
            )

        affected = _insert_files_batches(
            sr,
            table,
            batches,
            overwrite=first and overwrite,
            partition_name=partition_name if (first and overwrite) else None,
            sql_builder=_project_sql,
        )
        total += affected
        first = False
    LOG.info(
        "ods files schema groups table=%s groups=%s files=%s",
        table,
        len(grouped),
        n_files,
    )
    return total


def _hour_bounds_utc_naive(cfg: EnvConfig) -> Tuple[datetime, datetime]:
    """biz_hour_key（分区时区墙钟）→ 控制面 UTC naive 半开区间 [start, end)。"""
    tz = ZoneInfo(cfg.ods_timestamp_timezone)
    local_start = datetime.strptime(cfg.biz_hour_key, "%Y%m%d%H").replace(tzinfo=tz)
    local_end = local_start + timedelta(hours=1)
    return (
        local_start.astimezone(timezone.utc).replace(tzinfo=None),
        local_end.astimezone(timezone.utc).replace(tzinfo=None),
    )


def prefer_files_schema_project(cfg: EnvConfig, table: str) -> bool:
    """本小时源表有 CREATE/ALTER 时，parquet 可能混 schema，应直走 DESC 分组加载。"""
    start, end = _hour_bounds_utc_naive(cfg)
    conn = mysql_connect(cfg)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1
                FROM cdc_schema_history
                WHERE instance_name = %s
                  AND database_name = %s
                  AND table_name = %s
                  AND ddl_type IN ('CREATE', 'ALTER')
                  AND event_ts >= %s
                  AND event_ts < %s
                LIMIT 1
                """,
                (cfg.instance_name, cfg.src_schema, table, start, end),
            )
            return cur.fetchone() is not None
    finally:
        conn.close()


def execute_ods_files_insert(
    sr: StarRocksClient,
    cfg: EnvConfig,
    table: str,
    objects: Sequence[ParquetObject],
    columns: Sequence[str],
    col_types: Dict[str, str],
    timestamp_columns: Set[str],
    *,
    overwrite: bool,
    partition_name: Optional[str] = None,
    prefer_schema_project: bool = False,
) -> int:
    """未超阈值则整小时 glob；否则切批 INSERT。缺列/混 schema 再按文件投影。

    prefer_schema_project=True（本小时有 schema 演进）时跳过平坦投影，直接按文件
    DESC 分组加载，避免混 schema 触发 FILES 失败回退路径。
    """
    if not objects:
        raise RuntimeError(f"ods insert found no parquet table={table}")
    if prefer_schema_project:
        LOG.info(
            "ods schema evolution hour: direct DESC FILES project table=%s files=%s",
            table,
            len(objects),
        )
        return execute_ods_files_project_by_schema(
            sr,
            cfg,
            table,
            objects,
            columns,
            col_types,
            timestamp_columns,
            overwrite=overwrite,
            partition_name=partition_name,
        )
    total_bytes = sum(o.size for o in objects)
    use_glob = _should_use_hour_glob(cfg, objects, total_bytes)
    batches: List[List[ParquetObject]] = []
    if not use_glob:
        batches = chunk_parquet_objects(
            objects,
            max_files=_batch_max_files(cfg),
            max_bytes=_batch_max_bytes(cfg),
        )
        if not batches:
            raise RuntimeError(f"ods files chunk produced no batches table={table}")
    LOG.info(
        "ods files plan table=%s files=%s bytes=%s batches=%s glob=%s",
        table,
        len(objects),
        _fmt_bytes(total_bytes),
        1 if use_glob else len(batches),
        use_glob,
    )

    try:
        if use_glob:
            return sr.execute(
                build_insert_files_sql(
                    cfg,
                    table,
                    columns,
                    timestamp_columns=timestamp_columns,
                    overwrite=overwrite,
                    partition_name=partition_name,
                )
            )

        def _flat_sql(
            path: str, use_overwrite: bool, part_name: Optional[str]
        ) -> str:
            return build_insert_files_sql(
                cfg,
                table,
                columns,
                path=path,
                timestamp_columns=timestamp_columns,
                overwrite=use_overwrite,
                partition_name=part_name,
            )

        return _insert_files_batches(
            sr,
            table,
            batches,
            overwrite=overwrite,
            partition_name=partition_name,
            sql_builder=_flat_sql,
        )
    except Exception as exc:  # noqa: BLE001
        if not _is_files_project_fallback(exc):
            raise
        LOG.warning(
            "ods FILES project blocked, fallback schema project table=%s err=%s",
            table,
            exc,
        )
        _ping_sr(sr, table, reason="files_project_fallback")
        part_now = resolve_hour_partition_name(sr, cfg, table)
        try:
            return execute_ods_files_project_by_schema(
                sr,
                cfg,
                table,
                objects,
                columns,
                col_types,
                timestamp_columns,
                overwrite=part_now is not None,
                partition_name=part_now,
            )
        except Exception as fb_exc:  # noqa: BLE001
            raise RuntimeError(
                f"ods files field project failed table={table}; "
                f"cast_err={exc}; project_err={fb_exc}"
            ) from fb_exc


def clear_and_load(
    sr: StarRocksClient,
    cfg: EnvConfig,
    table: str,
    objects: Sequence[ParquetObject],
    columns: Sequence[str],
    col_types: Dict[str, str],
    timestamp_columns: Set[str],
    *,
    prefer_schema_project: bool = False,
) -> Tuple[str, int]:
    """
    小时分区加载。返回 (clear_mode, affected)。
    分区存在则首批 OVERWRITE、后续批 INSERT INTO；否则全程 INSERT INTO。
    无行则不建分区。本小时 schema 演进或混 schema 时按文件字段分组投影。
    """
    part_name = resolve_hour_partition_name(sr, cfg, table)
    if part_name:
        affected = execute_ods_files_insert(
            sr,
            cfg,
            table,
            objects,
            columns,
            col_types,
            timestamp_columns,
            overwrite=True,
            partition_name=part_name,
            prefer_schema_project=prefer_schema_project,
        )
        return "overwrite", affected
    affected = execute_ods_files_insert(
        sr,
        cfg,
        table,
        objects,
        columns,
        col_types,
        timestamp_columns,
        overwrite=False,
        prefer_schema_project=prefer_schema_project,
    )
    if affected > 0:
        return "insert", affected
    if resolve_hour_partition_name(sr, cfg, table):
        return "insert", affected
    return "skip", affected


def _load_one_table_impl(cfg: EnvConfig, table: str) -> TableLoadResult:
    validate_table_name(table)
    try:
        schema_metadata_runtime.load_success(cfg, table)
        path = cfg.parquet_path(table)
        objects = list_hour_parquet_objects(cfg, table)
        sr = acquire_sr(cfg)
        LOG.info(
            "ods load table=%s hour=%s part_ts=%s files=%s bytes=%s path=%s",
            table,
            cfg.biz_hour_key,
            cfg.part_ts_display,
            len(objects),
            _fmt_bytes(sum(o.size for o in objects)),
            path,
        )

        if not objects:
            part_exists = resolve_hour_partition_name(sr, cfg, table)
            clear_mode = "exists" if part_exists else "skip"
            LOG.info(
                "oss hour empty; skip new partition table=%s mode=%s path=%s",
                table,
                clear_mode,
                path,
            )
            return TableLoadResult(
                table=table,
                status="skipped",
                message=f"oss hour dir has no parquet; {clear_mode}",
                rows_hint=0,
                clear_mode=clear_mode,
            )

        columns = load_success_columns(cfg, table)
        col_types = load_success_column_types(cfg, table)
        missing_types = [n for n in columns if n.lower() not in {k.lower() for k in col_types}]
        if missing_types:
            raise RuntimeError(
                f"ods missing successful snapshot columns table={table} cols={missing_types}"
            )
        timestamp_columns = load_timestamp_columns(cfg, table, columns)
        prefer_schema_project = bool(
            cfg.force_files_schema_project or prefer_files_schema_project(cfg, table)
        )
        LOG.info(
            "successful snapshot columns=%s mysql_timestamp=%s ods_timestamp_timezone=%s "
            "prefer_schema_project=%s table=%s",
            columns,
            sorted(timestamp_columns),
            cfg.ods_timestamp_timezone,
            prefer_schema_project,
            table,
        )
        clear_mode, affected = clear_and_load(
            sr,
            cfg,
            table,
            objects,
            columns,
            col_types,
            timestamp_columns,
            prefer_schema_project=prefer_schema_project,
        )
        LOG.info(
            "insert files done table=%s clear_mode=%s affected≈%s",
            table,
            clear_mode,
            affected,
        )
        return TableLoadResult(
            table=table,
            status="skipped" if clear_mode == "skip" else "ok",
            rows_hint=affected,
            clear_mode=clear_mode,
        )
    except Exception as exc:
        LOG.exception("ods load failed table=%s", table)
        return TableLoadResult(table=table, status="failed", message=str(exc))


def _ods_success_is_current(cur, cfg: EnvConfig, table: str) -> bool:
    """与 query_prior_ods_loads 同一口径：ok/skipped 且不早于 landing_ready_at。"""
    cur.execute(
        """
        SELECT 1
        FROM cdc_load_record l
        INNER JOIN cdc_partition_readiness p
          ON p.src_instance = l.src_instance
         AND p.src_schema = l.src_schema
         AND p.src_table = l.src_table
         AND p.biz_hour_key = l.biz_hour_key
        WHERE l.src_instance = %s
          AND l.src_schema = %s
          AND l.src_table = %s
          AND l.biz_hour_key = %s
          AND l.layer = 'ods'
          AND l.status IN ('ok', 'skipped')
          AND p.landing_ready = 1
          AND (
            p.landing_ready_at IS NULL
            OR l.loaded_at >= p.landing_ready_at
          )
        LIMIT 1
        """,
        (cfg.instance_name, cfg.src_schema, table, cfg.biz_hour_key),
    )
    return cur.fetchone() is not None


def _persist_load_records_impl(
    cfg: EnvConfig,
    results: Sequence[TableLoadResult],
    *,
    layer: str,
    conn: Optional[Any] = None,
) -> None:
    """UPSERT cdc_load_record。已有且仍有效的 ok/skipped 不覆盖（强制重跑须先 DELETE）。

    layer=ods 时「仍有效」与 query_prior_ods_loads 一致：landing_ready=1 且
    loaded_at 不早于 landing_ready_at。过期成功记录允许被本次 FILES 结果改写，
    避免 KEEP 卡住 Signal③。
    """
    if not results:
        return
    if not cfg.mysql_host:
        raise RuntimeError("mysql_host required to persist load records")
    loaded_at = datetime.now(timezone.utc).replace(tzinfo=None)
    lookup_sql = """
        SELECT status FROM cdc_load_record
        WHERE src_instance = %s AND src_schema = %s AND src_table = %s
          AND layer = %s AND biz_hour_key = %s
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
        with conn.cursor() as cur:
            kept = 0
            written = 0
            for r in results:
                if r.status not in ("ok", "failed", "skipped"):
                    LOG.error(
                        "illegal load status coerced to failed table=%s status=%r",
                        r.table,
                        r.status,
                    )
                    r.status = "failed"
                key = (
                    cfg.instance_name,
                    cfg.src_schema,
                    r.table,
                    layer,
                    cfg.biz_hour_key,
                )
                cur.execute(lookup_sql, key)
                existing = cur.fetchone()
                if existing and existing[0] in LOAD_KEEP_STATUSES:
                    if layer != "ods" or _ods_success_is_current(cur, cfg, r.table):
                        kept += 1
                        continue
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
                "load records persisted written=%s kept=%s layer=%s",
                written,
                kept,
                layer,
            )
        else:
            LOG.info("load records persisted count=%s layer=%s", written, layer)
    finally:
        if own:
            conn.close()


def _fill_unprocessed(
    tables: Sequence[str], results: Sequence[TableLoadResult]
) -> List[TableLoadResult]:
    by_table = {r.table: r for r in results}
    ordered: List[TableLoadResult] = []
    for t in tables:
        if t in by_table:
            ordered.append(by_table[t])
        else:
            ordered.append(
                TableLoadResult(
                    table=t,
                    status="failed",
                    message="not processed due to earlier table failure",
                )
            )
    return ordered


def _result_from_future(fut, table: str) -> Optional[TableLoadResult]:
    if fut.cancelled():
        return None
    try:
        return fut.result()
    except CancelledError:
        return None
    except Exception as exc:
        LOG.exception("ods load worker crashed table=%s", table)
        return TableLoadResult(table=table, status="failed", message=str(exc))


def load_tables(cfg: EnvConfig, tables: Sequence[str]) -> List[TableLoadResult]:
    """串行加载一批已 landing_ready 的表；并发由 run() 表级流水线负责。"""
    if not tables:
        return []
    results: List[TableLoadResult] = []
    conn = mysql_connect(cfg)

    def _persist(r: TableLoadResult) -> TableLoadResult:
        try:
            persist_load_records(cfg, [r], layer="ods", conn=conn)
            results.append(r)
            return r
        except Exception as exc:
            LOG.exception("persist ods load record failed table=%s", r.table)
            failed = TableLoadResult(
                table=r.table,
                status="failed",
                message=f"persist load record failed: {exc}",
                clear_mode=r.clear_mode,
                rows_hint=r.rows_hint,
            )
            try:
                persist_load_records(cfg, [failed], layer="ods", conn=conn)
            except Exception:
                LOG.exception("persist failed status also failed table=%s", r.table)
            results.append(failed)
            return failed

    try:
        for table in tables:
            recorded = _persist(load_one_table(cfg, table))
            if recorded.status == "failed" and not cfg.continue_on_table_error:
                break
        return results
    finally:
        conn.close()


def _waiting_log(tables: Sequence[str]) -> str:
    if len(tables) <= WAITING_TABLE_LOG_LIMIT:
        return ",".join(tables)
    head = ",".join(tables[:WAITING_TABLE_LOG_LIMIT])
    return f"{head},...(+{len(tables) - WAITING_TABLE_LOG_LIMIT})"


def _run_prepared(cfg: EnvConfig) -> List[TableLoadResult]:
    if not cfg.src_tables:
        LOG.info("no responsible tables for hour=%s; skip", cfg.biz_hour_key)
        return []
    if not cfg.oss_ak or not cfg.oss_sk:
        raise RuntimeError("oss_ak / oss_sk required for FILES()")

    # 任务级预检：在任何分区写入前验证配置，避免并行表重复发起探针。
    validate_timestamp_timezone(acquire_sr(cfg), cfg.ods_timestamp_timezone)

    pending: List[str] = list(cfg.src_tables)
    done: Dict[str, TableLoadResult] = {}
    already = query_prior_ods_loads(cfg, pending)
    if already:
        LOG.info(
            "skip already loaded ods count=%s tables=%s",
            len(already),
            _waiting_log([t for t in cfg.src_tables if t in already]),
        )
        done.update(already)
        pending = [t for t in pending if t not in already]
    wait_used = 0
    interval = cfg.readiness_poll_interval_sec
    abort_remaining = False
    persist_later: List[TableLoadResult] = []

    while pending:
        ready, waiting = query_landing_ready(cfg, pending)
        if ready:
            LOG.info(
                "landing_ready batch ready=%s waiting=%s tables=%s",
                len(ready),
                len(waiting),
                _waiting_log(ready),
            )
            batch = load_tables(cfg, ready)
            for r in batch:
                done[r.table] = r
            pending = [t for t in pending if t not in done]
            if any(r.status == "failed" for r in batch) and not cfg.continue_on_table_error:
                abort_remaining = True
                break
            continue

        remaining_wait = cfg.readiness_wait_timeout_sec - wait_used
        if remaining_wait <= 0:
            LOG.error(
                "landing_ready timeout hour=%s tables=%s",
                cfg.biz_hour_key,
                _waiting_log(waiting),
            )
            for t in waiting:
                done[t] = TableLoadResult(
                    table=t,
                    status="failed",
                    message=(
                        "landing_ready not reached before readiness_wait_timeout_sec; "
                        "skip FILES to avoid incomplete hour"
                    ),
                )
                persist_later.append(done[t])
            pending = []
            break

        sleep_sec = min(interval, remaining_wait)
        LOG.info(
            "waiting landing_ready hour=%s count=%s sleep=%.0fs remaining_wait=%.0fs tables=%s",
            cfg.biz_hour_key,
            len(waiting),
            sleep_sec,
            remaining_wait,
            _waiting_log(waiting),
        )
        time.sleep(sleep_sec)
        wait_used += sleep_sec

    if abort_remaining:
        for t in pending:
            done[t] = TableLoadResult(
                table=t,
                status="failed",
                message="not processed due to earlier table failure",
            )
            persist_later.append(done[t])

    try:
        persist_load_records(cfg, persist_later, layer="ods")
    except Exception:
        LOG.exception("persist timeout/abort ods load records failed")
    return _fill_unprocessed(cfg.src_tables, list(done.values()))


def summarize(results: Sequence[TableLoadResult]) -> int:
    ok = [r for r in results if r.status == "ok"]
    failed = [r for r in results if r.status == "failed"]
    LOG.info(
        "ods load summary ok=%s failed=%s details=%s",
        len(ok),
        len(failed),
        [
            {
                "table": r.table,
                "status": r.status,
                "clear_mode": r.clear_mode,
                "rows_hint": r.rows_hint,
                "message": r.message[:200],
            }
            for r in results
        ],
    )
    if failed:
        names = ",".join(r.table for r in failed)
        LOG.error("cdc_ods_load failed tables: %s", names)
        return 1
    return 0


def main() -> int:
    try:
        cfg = EnvConfig.from_env()
        LOG.info(
            "start cdc_ods_load instance=%s schema=%s tables=%s hour=%s "
            "readiness_poll_interval_sec=%s readiness_wait_timeout_sec=%s "
            "files_batch_max_files=%s files_batch_max_bytes=%s read_timeout_sec=%s",
            cfg.instance_name,
            cfg.src_schema,
            cfg.src_tables,
            cfg.biz_hour_key,
            cfg.readiness_poll_interval_sec,
            cfg.readiness_wait_timeout_sec,
            cfg.files_batch_max_files,
            cfg.files_batch_max_bytes,
            cfg.read_timeout_sec,
        )
        results = run(cfg)
        rc = summarize(results)
        if rc == 0:
            LOG.info("cdc_ods_load finished successfully")
        return rc
    except Exception:
        LOG.exception("cdc_ods_load aborted")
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
import json
import logging
import re
import time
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
IDENT_RE = re.compile(r"^[A-Za-z0-9_]+$")
OSS_LANDING_NOTE = {
    "stg_altered": False,
    "stg_evolve_mode": "skipped_oss_landing",
}
SR_VARCHAR_MAX = 1048576
SR_STRING_LEN = 65533
MYSQL_TEXT_BYTES = 65535
SCHEMA_CHANGE_WAIT_TIMEOUT_SEC = 7200
SCHEMA_CHANGE_WARN_AFTER_SEC = 1800
SCHEMA_CHANGE_POLL_INTERVAL_SEC = 5
_SCHEMA_CHANGE_FINAL_STATES = frozenset({"finished", "cancelled"})
_SCHEMA_CHANGE_IN_PROGRESS_MARKERS = (
    "schema change operation is in progress",
    "another schema change",
)
SQL_DEBUG_MAX = 1200
def build_table_properties_ddl(partition_live_number: int, replication_num: int) -> str:
    """建表 PROPERTIES：FSE + 分区生命周期 + 副本数（建表后 FSE 不可 ALTER 修改）。"""
    return (
        'PROPERTIES ('
        '"fast_schema_evolution" = "true", '
        f'"partition_live_number" = "{partition_live_number}", '
        f'"replication_num" = "{replication_num}"'
        ')'
    )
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
schema_metadata_runtime = _metadata_types.ModuleType(__name__ + '.schema_metadata_runtime')
def _metadata_compatible(expected, actual):
    """Map 期望类型 vs 物理类型；物理可更宽。

    历史曾将 TINYINT(1) 误映射为 BOOLEAN，现已改为 TINYINT；已落地的 BOOLEAN/TINYINT
    实物仍允许保留（type_warning 不改表）。核验双向接受 BOOLEAN↔TINYINT。
    """
    if is_same_sr_type(expected, actual) or is_type_widen(expected, actual):
        return True
    return {normalize_sr_type(expected), normalize_sr_type(actual)} == {"BOOLEAN", "TINYINT"}
def evolve_binlog(cfg, table):
    """ODS load only: reconcile binlog tables, verify and publish atomically.

    Returns True when this run encountered schema evolution that may leave the
    hour's parquet mixed-schema (pending history and/or physical CREATE/ALTER),
    so ODS load can prefer DESC FILES schema-grouped projection up front.
    """
    work = None
    sr = None
    try:
        work = schema_metadata_runtime.capture(cfg, table)
        previous = work["config"]
        if previous["evolved_version"] == work["upstream"]["version"]:
            if schema_metadata_runtime.ready(previous, work["upstream"]):
                if work["history_ids"]:
                    schema_metadata_runtime.publish(cfg, work, previous["target_columns_json"])
                    return True
                return False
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
        sr = StarRocksClient(cfg)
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
            _wait_schema_change_before_reconcile(sr, cfg, cfg.sr_db, physical, retry_job=retry_job)
        exists = physical in sr.tables_exist(cfg.sr_db, [physical])
        if previous["evolved_version"] > 0 and not exists:
            raise ValueError("retained target missing; automatic rebuild is prohibited")
        structural = False
        if not exists:
            create_ods_table(sr, cfg, table, cols, comment)
            structural = True
        else:
            note = apply_alter_ods(sr, cfg, table, cols, comment)
            # type_warnings are non-blocking (keep physical); only hard errors stop publish.
            if note.get("type_warnings"):
                LOG.warning("binlog type warnings table=%s: %s", table, note["type_warnings"])
            if note.get("errors"):
                raise ValueError("unsafe binlog change: " + str(note))
            structural = bool(
                note.get("new_columns")
                or note.get("widened_columns")
                or note.get("ods_altered")
            )
        wait = lambda: _wait_schema_change_before_reconcile(sr, cfg, cfg.sr_db, physical)
        wait()
        comment_result = schema_metadata_runtime.sync_comments(sr, cfg, cfg.sr_db, physical, raw, comment, wait)
        recovered = (schema_metadata_runtime.recover_retained_types(cfg, work)
                     if not previous["target_columns_json"] else {})
        targets = schema_metadata_runtime.physical_targets(sr, cfg.sr_db, physical, raw,
            previous["target_columns_json"], map_mysql_to_sr, _metadata_compatible, comment,
            retained_source_types=recovered)
        schema_metadata_runtime.publish(cfg, work, targets, comment_result=comment_result)
        return structural or bool(work["history_ids"])
    except Exception as exc:
        try:
            schema_metadata_runtime.record_failure(cfg, work, exc)
        except Exception:
            LOG.exception("failed to audit load-side evolution table=%s", table)
        raise
    finally:
        if sr is not None:
            sr.close()
''', '<bundled-load-evolution>', 'exec'), schema_load_evolution.__dict__)
schema_load_evolution.schema_metadata_runtime = schema_metadata_runtime
# END GENERATED LOAD EVOLUTION RUNTIME

# BEGIN MYSQL METADATA CONSUMER


def load_success_columns(cfg, table):
    return schema_metadata_runtime.columns(cfg, table)


def load_success_column_types(cfg, table):
    return {c["column_name"]: c["target_type"] for c in
            schema_metadata_runtime.load_success(cfg, table)["target_columns_json"]}


def load_timestamp_columns(cfg, table, columns):
    targets = schema_metadata_runtime.load_success(cfg, table)["target_columns_json"]
    requested = {n.lower() for n in columns}
    result = set()
    for column in targets:
        if column["column_name"].lower() in requested and _MYSQL_TIMESTAMP_RE.match(column["source_type"]):
            if not _ODS_DATETIME_RE.fullmatch(column["target_type"].strip()):
                raise ValueError("TIMESTAMP target must be DATETIME")
            result.add(column["column_name"].lower())
    return result


def load_one_table(cfg, table):
    try:
        evolved = ensure_ods_schema(cfg, table)
        from dataclasses import replace
        scoped_cfg = replace(
            cfg, force_files_schema_project=bool(cfg.force_files_schema_project or evolved)
        )
        scoped, success = schema_metadata_runtime.bind_load(scoped_cfg, table)
        result = _load_one_table_impl(scoped, table)
        if result.status in ("ok", "skipped") and not schema_metadata_runtime.load_still_current(cfg, table, success):
            raise ValueError("schema changed during load; retry without recording success")
        result._schema_metadata_success = success
        return result
    except Exception as exc:
        return TableLoadResult(table=table, status="failed", message=str(exc))


def persist_load_records(cfg, results, *, layer, conn=None):
    return schema_metadata_runtime.persist_bound(cfg, results,
        lambda connection: _persist_load_records_impl(cfg, results, layer=layer, conn=connection), conn)


def ensure_ods_schema(cfg, table):
    """仅演进本表 ODS/binlog；结构失败禁止加载，comment 失败仅记录。

    返回 True 表示本轮遇到 schema 演进，加载应优先 DESC FILES 按 schema 分组。
    """
    return bool(schema_load_evolution.evolve_binlog(cfg, table))


def run(cfg: EnvConfig) -> List[TableLoadResult]:
    """按表并行：同线程内演进 → 加载，避免重表卡住轻表。"""
    try:
        if not cfg.src_tables:
            return _run_prepared(cfg)
        if not cfg.oss_ak or not cfg.oss_sk:
            raise RuntimeError("oss_ak / oss_sk required for FILES()")
        from dataclasses import replace

        def _process_one(table: str) -> TableLoadResult:
            try:
                evolved = ensure_ods_schema(cfg, table)
            except Exception as exc:
                LOG.exception("ods load-side evolution failed table=%s", table)
                failed = TableLoadResult(
                    table=table,
                    status="failed",
                    message=f"schema evolution failed: {exc}",
                )
                persist_load_records(cfg, [failed], layer="ods")
                return failed
            results = _run_prepared(replace(
                cfg,
                src_tables=[table],
                force_files_schema_project=bool(evolved),
            ))
            return results[0] if results else TableLoadResult(
                table=table, status="failed", message="empty load result after evolution"
            )

        def _is_evolve_failure(result: TableLoadResult) -> bool:
            return (result.message or "").startswith("schema evolution failed:")

        # 演进失败只隔离本表；加载失败才受 continue_on_table_error 约束。
        if cfg.max_workers <= 1:
            return [_process_one(table) for table in cfg.src_tables]

        by_table: Dict[str, TableLoadResult] = {}
        with ThreadPoolExecutor(max_workers=cfg.max_workers) as pool:
            futures = {
                pool.submit(_process_one, table): table for table in cfg.src_tables
            }
            abort = False
            for fut in as_completed(futures):
                table = futures[fut]
                try:
                    result = fut.result()
                except Exception as exc:
                    LOG.exception("ods table pipeline crashed table=%s", table)
                    result = TableLoadResult(table=table, status="failed", message=str(exc))
                by_table[table] = result
                if (
                    result.status == "failed"
                    and not cfg.continue_on_table_error
                    and not _is_evolve_failure(result)
                ):
                    abort = True
                    for other in futures:
                        other.cancel()
                    break
            if abort:
                for fut, table in futures.items():
                    if table in by_table:
                        continue
                    result = _result_from_future(fut, table)
                    if result is None:
                        by_table[table] = TableLoadResult(
                            table=table,
                            status="failed",
                            message="not processed due to earlier table failure",
                        )
                        continue
                    by_table[table] = result
        return [by_table[table] for table in cfg.src_tables if table in by_table]
    finally:
        close_all_sr()


def query_prior_ods_loads(cfg, tables):
    snapshots = {}
    for table in tables:
        try:
            _, snapshots[table] = schema_metadata_runtime.bind_load(cfg, table)
        except Exception:
            LOG.info("skip prior ods ledger while metadata is unaligned table=%s", table)
    found = _query_prior_ods_loads_impl(cfg, list(snapshots))
    result = {}
    for table, record in found.items():
        try:
            if schema_metadata_runtime.load_still_current(cfg, table, snapshots[table]):
                record._schema_metadata_success = snapshots[table]
                result[table] = record
        except Exception:
            LOG.info("ignore stale prior ods ledger table=%s", table)
    return result

# END MYSQL METADATA CONSUMER

if __name__ == "__main__":
    sys.exit(main())
