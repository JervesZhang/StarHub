#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Dataphin 代码任务模板：cdc_schema_ingestion_{instance}

职责（对齐《MySQL CDC 国内阿里云 Dataphin StarRocks 入仓实践》4.0.1）：
  ⓪ 轮询控制面 cdc_schema_readiness.is_ready（实例下 source 水位 + schema_sink 消费进度）
  ① Schema ingest：OSS / S3 schema_changes JSON → 控制面 MySQL cdc_schema_history / cdc_schema_latest
     （本 Instance 全库 DDL；每 Instance 仅部署 1 个任务，避免多 Schema evolve 抢写）

ODS/DWD 表结构演进在各自 load 任务内完成本层追齐；物理 helper 源码见
templates/dataphin/cdc_schema_evolve/（不再单独调度）。

部署：
  - 推荐任务名：cdc_schema_ingestion_{instance}，如 cdc_schema_ingestion_mysql_a
  - 同周期 cdc_ods_load / cdc_dwd_load_{instance}_{schema} 依赖本任务成功

依赖：
  pip: pymysql；OSS 使用 oss2，S3 使用 boto3
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterator, List, Optional, Sequence, Set, Tuple
from urllib.parse import urlsplit

import pymysql

try:
    import oss2
except ImportError:  # pragma: no cover
    oss2 = None

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
)
LOG = logging.getLogger("cdc_schema_ingestion")

# 单条 SQL 多 VALUES 分片，控制 FE 解析体积
CDC_TOPIC_PREFIX = "cdc."
IDENT_RE = re.compile(r"^[A-Za-z0-9_]+$")
BIZDATE_RE = re.compile(r"^\d{8}$")
BIZHOUR_RE = re.compile(r"^\d{1,2}$")
DEFAULT_READINESS_POLL_INTERVAL_SEC = 30
DEFAULT_READINESS_WAIT_TIMEOUT_SEC = 1800
JSON_SEPARATORS = (",", ":")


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


# ---------------------------------------------------------------------------
# 配置
# ---------------------------------------------------------------------------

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
    bizdate: str
    bizhour: str


    oss_endpoint: str = "https://oss-cn-hangzhou-internal.aliyuncs.com"
    oss_bucket: str = "cdc-landing-cn"
    oss_ak: str = ""
    oss_sk: str = ""
    # schema_changes/{topic}/hr=yyyyMMddHH/
    schema_topic: str = ""
    schema_changes_prefix: str = "schema_changes"
    storage_type: str = "auto"
    s3_region: str = ""

    readiness_poll_interval_sec: int = DEFAULT_READINESS_POLL_INTERVAL_SEC
    readiness_wait_timeout_sec: int = DEFAULT_READINESS_WAIT_TIMEOUT_SEC
    mysql_host: str = ""
    mysql_port: int = 3306
    mysql_user: str = ""
    mysql_password: str = ""
    mysql_db: str = "lute_cdc_metadata"

    @classmethod
    def from_env(cls) -> "EnvConfig":
        """
        使用 Dataphin 离线计算模板变量；属性面板「解析」后赋值。
        敏感项（oss_ak / oss_sk / mysql_password）建议勾选加密。
        """
        # 占位符单独成字面量，便于平台调试替换
        raw_src_instance = """@@{src_instance}"""
        raw_schema_changes_prefix = """@@{schema_changes_prefix}"""
        raw_bizdate = """@@{bizdate}"""
        raw_bizhour = """@@{bizhour}"""
        raw_oss_endpoint = """@@{oss_endpoint}"""
        raw_oss_bucket = """@@{oss_bucket}"""
        raw_oss_ak = """@@{oss_ak}"""
        raw_oss_sk = """@@{oss_sk}"""
        raw_storage_type = """@@{storage_type}"""
        raw_s3_region = """@@{s3_region}"""
        raw_readiness_poll_interval_sec = """@@{readiness_poll_interval_sec}"""
        raw_readiness_wait_timeout_sec = """@@{readiness_wait_timeout_sec}"""
        raw_mysql_host = """@@{mysql_host}"""
        raw_mysql_port = """@@{mysql_port}"""
        raw_mysql_user = """@@{mysql_user}"""
        raw_mysql_password = """@@{mysql_password}"""
        raw_mysql_db = """@@{mysql_db}"""

        instance_name = _resolve_param("src_instance", raw_src_instance)
        schema_topic = f"cdc.{instance_name}"
        schema_changes_prefix = _resolve_param(
            "schema_changes_prefix",
            raw_schema_changes_prefix,
            required=False,
            default="schema_changes",
        )
        cfg = cls(
            instance_name=instance_name,
            bizdate=_resolve_param("bizdate", raw_bizdate),
            bizhour=_resolve_param("bizhour", raw_bizhour),
            oss_endpoint=_resolve_param("oss_endpoint", raw_oss_endpoint),
            oss_bucket=_resolve_param("oss_bucket", raw_oss_bucket),
            oss_ak=_resolve_param("oss_ak", raw_oss_ak, required=False, default=""),
            oss_sk=_resolve_param("oss_sk", raw_oss_sk, required=False, default=""),
            storage_type=_resolve_param(
                "storage_type", raw_storage_type, required=False, default="auto"
            ),
            s3_region=_resolve_param(
                "s3_region", raw_s3_region, required=False,
                default=_env_fallback("aws_region") or _env_fallback("aws_default_region") or "",
            ),
            schema_topic=schema_topic,
            schema_changes_prefix=schema_changes_prefix.strip("/") or "schema_changes",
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
        return cfg

    def validate(self) -> None:
        for label, value in (
            ("src_instance", self.instance_name),
            ("mysql_db", self.mysql_db),
        ):
            if not IDENT_RE.match(value):
                raise ValueError(f"illegal {label}: {value!r}")
        if not self.mysql_host:
            raise ValueError("mysql_host is empty")
        if self.mysql_port <= 0 or self.mysql_port > 65535:
            raise ValueError(f"illegal mysql_port: {self.mysql_port}")
        if not self.mysql_user:
            raise ValueError("mysql_user is empty")
        if self.readiness_poll_interval_sec <= 0:
            raise ValueError(
                f"illegal readiness_poll_interval_sec: {self.readiness_poll_interval_sec}"
            )
        if self.readiness_wait_timeout_sec <= 0:
            raise ValueError(
                f"illegal readiness_wait_timeout_sec: {self.readiness_wait_timeout_sec}"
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
        if not self.oss_bucket:
            raise ValueError("oss_bucket is empty")
        if not self.oss_endpoint:
            raise ValueError("oss_endpoint is empty")
        if not self.oss_ak or not self.oss_sk:
            raise ValueError("oss_ak / oss_sk required for object storage schema_changes")
        if "\n" in self.oss_ak or "\r" in self.oss_ak:
            raise ValueError("oss_ak must not contain newlines")
        if "\n" in self.oss_sk or "\r" in self.oss_sk:
            raise ValueError("oss_sk must not contain newlines")
        self.storage_type, self.s3_region = _storage_settings(
            self.storage_type, self.oss_endpoint, self.s3_region
        )

    @property
    def storage_backend(self) -> str:
        return _storage_settings(self.storage_type, self.oss_endpoint, self.s3_region)[0]

    @property
    def biz_hour_key(self) -> str:
        return f"{self.bizdate}{self.bizhour}"

    def next_hour_key(self) -> str:
        dt = datetime.strptime(self.biz_hour_key, "%Y%m%d%H") + timedelta(hours=1)
        return dt.strftime("%Y%m%d%H")


def quote_ident(name: str) -> str:
    if not IDENT_RE.match(name):
        raise ValueError(f"illegal identifier: {name!r}")
    return f"`{name}`"


def dumps_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=JSON_SEPARATORS)


def utc_millis(value: datetime) -> datetime:
    """Normalize to UTC naive DATETIME(3) precision; matches backend contract."""
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value.replace(microsecond=value.microsecond // 1000 * 1000)


# ---------------------------------------------------------------------------
# OSS / S3 Schema Change 读取
# ---------------------------------------------------------------------------

class SchemaChangeOssReader:
    """Schema JSON 读取器，兼容 OSS 和 S3；保留类名以兼容既有调用。"""

    def __init__(self, cfg: EnvConfig):
        self.cfg = cfg
        self.backend, region = _storage_settings(
            cfg.storage_type, cfg.oss_endpoint, cfg.s3_region
        )
        self.s3 = None
        self.bucket = None
        if self.backend == "s3":
            self.s3 = _make_s3_client(cfg.oss_endpoint, region, cfg.oss_ak, cfg.oss_sk)
        else:
            if oss2 is None:
                raise RuntimeError("oss2 not installed; pip install oss2")
            auth = oss2.Auth(cfg.oss_ak, cfg.oss_sk)
            self.bucket = oss2.Bucket(auth, cfg.oss_endpoint, cfg.oss_bucket)

    def _iter_keys(self, prefix: str) -> Iterator[str]:
        if self.s3 is not None:
            paginator = self.s3.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=self.cfg.oss_bucket, Prefix=prefix):
                for obj in page.get("Contents", []):
                    yield obj["Key"]
        else:
            for obj in oss2.ObjectIterator(self.bucket, prefix=prefix):
                yield obj.key

    def list_json_keys(self, hour_keys: Sequence[str]) -> List[str]:
        """列举 {schema_changes_prefix}/{schema_topic}/hr={yyyyMMddHH}/ JSON。"""
        keys: List[str] = []
        seen: Set[str] = set()
        for hk in hour_keys:
            prefix = f"{self.cfg.schema_changes_prefix}/{self.cfg.schema_topic}/hr={hk}/"
            LOG.info("list %s prefix=%s", self.backend.upper(), prefix)
            for key in self._iter_keys(prefix):
                if key.lower().endswith(".json") and key not in seen:
                    seen.add(key)
                    keys.append(key)
        return keys

    def read_json(self, key: str) -> Dict[str, Any]:
        if self.s3 is not None:
            result = self.s3.get_object(Bucket=self.cfg.oss_bucket, Key=key)["Body"]
            try:
                raw = result.read()
            finally:
                result.close()
        else:
            raw = self.bucket.get_object(key).read()
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise ValueError(f"schema change JSON must be object: {key}")
        return data

    def close(self) -> None:
        if self.s3 is not None:
            try:
                self.s3.close()
            except Exception:
                LOG.debug("close S3 client ignored", exc_info=True)


# ---------------------------------------------------------------------------
# 事件解析
# ---------------------------------------------------------------------------

@dataclass
class SchemaEvent:
    event_id: str
    event_ts: datetime
    instance_name: str
    database_name: str
    table_name: str
    ddl_type: str
    ddl_sql: str
    table_comment: Optional[str]
    primary_keys: List[str]
    charset: Optional[str]
    columns: List[Dict[str, Any]]
    source_file: Optional[str] = None
    source_pos: Optional[int] = None
    oss_key: str = ""
    # Raw payload is retained alongside the legacy filtered view.
    raw_columns: Any = None
    raw_primary_keys: Any = None
    raw_payload_available: bool = False


def extract_instance_from_source_name(source_name: str) -> str:
    """
    Debezium Schema Change source.name（即 topic.prefix）→ instance_name。
    去掉 ``cdc.`` 前缀，例如 ``cdc.i002`` → ``i002``，``cdc.mysql_a`` → ``mysql_a``。
    """
    name = (source_name or "").strip()
    if not name:
        return ""
    lower = name.lower()
    if lower.startswith(CDC_TOPIC_PREFIX):
        return name[len(CDC_TOPIC_PREFIX) :]
    return name


def extract_table_from_change_id(change_id: str) -> str:
    """``db``.''table'' 或 db.table → table"""
    m = re.search(r'["\.]([^"\.]+)"?\s*$', change_id or "")
    return m.group(1) if m else change_id


def make_event_id(payload: Dict[str, Any], change: Dict[str, Any], oss_key: str) -> str:
    """稳定幂等键：source.file+pos + change.id + ts_ms + oss_key hash 兜底。"""
    source = payload.get("source") or {}
    base = "|".join(
        [
            str(source.get("name") or ""),
            str(source.get("file") or ""),
            str(source.get("pos") or ""),
            str(change.get("id") or ""),
            str(payload.get("ts_ms") or ""),
            str(change.get("type") or ""),
        ]
    )
    digest = hashlib.sha1(base.encode("utf-8")).hexdigest()[:32]
    if not source.get("file"):
        digest = hashlib.sha1((base + "|" + oss_key).encode("utf-8")).hexdigest()[:32]
    return digest


def parse_schema_change_file(payload: Dict[str, Any], oss_key: str) -> List[SchemaEvent]:
    events: List[SchemaEvent] = []
    source = payload.get("source") or {}
    if not isinstance(source, dict):
        LOG.warning("skip %s: source is not object", oss_key)
        return events
    ts_ms = payload.get("ts_ms")
    if ts_ms is None:
        LOG.warning("skip %s: missing ts_ms", oss_key)
        return events
    try:
        # 固定 UTC 落库：fromtimestamp 默认取执行机本地时区，Dataphin 执行环境变更会导致 event_ts 错序
        millis = int(ts_ms)
        event_ts = (datetime.fromtimestamp(millis // 1000, tz=timezone.utc)
                    + timedelta(milliseconds=millis % 1000)).replace(tzinfo=None)
    except (TypeError, ValueError, OSError) as exc:
        LOG.warning("skip %s: illegal ts_ms=%r err=%s", oss_key, ts_ms, exc)
        return events
    instance_name = extract_instance_from_source_name(str(source.get("name") or ""))
    database_name = payload.get("databaseName") or source.get("db") or ""

    for change in payload.get("tableChanges") or []:
        if not isinstance(change, dict):
            LOG.warning("skip %s: tableChange is not object", oss_key)
            continue
        ddl_type = (change.get("type") or "").upper()
        table_obj = change.get("table") or {}
        if not isinstance(table_obj, dict):
            table_obj = {}
        table_name = extract_table_from_change_id(str(change.get("id") or ""))
        if not table_name and source.get("table"):
            table_name = source.get("table")
        raw_columns = table_obj.get("columns")
        raw_pks = table_obj.get("primaryKeyColumnNames")
        columns = raw_columns or []
        if not isinstance(columns, list):
            LOG.warning(
                "skip %s table=%s: columns is not list",
                oss_key,
                table_name,
            )
            columns = []
        columns = [c for c in columns if isinstance(c, dict) and c.get("name")]
        pks = table_obj.get("primaryKeyColumnNames") or []
        if not isinstance(pks, list):
            pks = []
        pks = [str(x) for x in pks if x is not None and str(x).strip()]
        events.append(
            SchemaEvent(
                event_id=make_event_id(payload, change, oss_key),
                event_ts=event_ts,
                instance_name=instance_name,
                database_name=str(database_name),
                table_name=str(table_name),
                ddl_type=ddl_type,
                ddl_sql=str(payload.get("ddl") or ""),
                table_comment=("" if table_obj["comment"] is None else table_obj["comment"])
                if "comment" in table_obj else None,
                primary_keys=list(pks),
                charset=table_obj.get("defaultCharsetName"),
                columns=columns,
                source_file=source.get("file"),
                source_pos=source.get("pos"),
                oss_key=oss_key,
                raw_columns=raw_columns,
                raw_primary_keys=raw_pks,
                raw_payload_available=True,
            )
        )
    return events


# ---------------------------------------------------------------------------
# ingest：OSS → history / latest
# ---------------------------------------------------------------------------


def should_ingest_event(cfg: EnvConfig, ev: SchemaEvent) -> bool:
    """入库本 Instance 全库 DDL（不按 SRC_SCHEMA 过滤）。缺 instance 则跳过，避免误收。"""
    inst = (ev.instance_name or "").strip()
    if not inst:
        return False
    return inst == cfg.instance_name


def load_schema_events_from_oss(
    cfg: EnvConfig, reader: SchemaChangeOssReader
) -> List[SchemaEvent]:
    """读取本周期 OSS JSON（本小时 + 下一小时），解析后按 Instance 过滤。"""
    hour_keys = [cfg.biz_hour_key, cfg.next_hour_key()]
    keys = reader.list_json_keys(hour_keys)
    LOG.info("found %d schema_change json files for hours=%s", len(keys), hour_keys)
    events: List[SchemaEvent] = []
    skipped = 0
    empty_files = 0
    for key in keys:
        try:
            payload = reader.read_json(key)
        except Exception as exc:  # noqa: BLE001
            LOG.error("read failed key=%s err=%s", key, exc)
            raise
        file_events = parse_schema_change_file(payload, key)
        if not file_events:
            empty_files += 1
            LOG.info(
                "no tableChanges events key=%s ddl=%r",
                key,
                str(payload.get("ddl") or "")[:200],
            )
            continue
        for ev in file_events:
            if should_ingest_event(cfg, ev):
                events.append(ev)
            else:
                skipped += 1
                LOG.debug(
                    "skip ingest instance=%s db=%s table=%s (task instance=%s)",
                    ev.instance_name,
                    ev.database_name,
                    ev.table_name,
                    cfg.instance_name,
                )
    LOG.info(
        "parsed events=%d skipped=%d empty_files=%d json_files=%d",
        len(events),
        skipped,
        empty_files,
        len(keys),
    )
    return events


# ---------------------------------------------------------------------------
# MySQL source metadata writer (no warehouse DDL or success publication).
# Kept self-contained for Dataphin single-file code task deployment.
# Validation/order contract is regression-tested against the backend repository.
# ---------------------------------------------------------------------------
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


def _mysql_raw_snapshot(ev: SchemaEvent) -> Tuple[Any, Any]:
    if ev.raw_payload_available:
        return ev.raw_columns, ev.raw_primary_keys
    return ev.columns, ev.primary_keys


def _mysql_decode(value: Any) -> Any:
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8")
    return json.loads(value) if isinstance(value, str) else value


def _mysql_event_snapshot_valid(ev: SchemaEvent) -> bool:
    columns, pks = _mysql_raw_snapshot(ev)
    return (valid_source_event_type(ev.ddl_type, ev.ddl_sql) and valid_source_columns(columns)
            and valid_primary_keys(pks, columns)
            and (ev.table_comment is None or isinstance(ev.table_comment, str)))


def _history_identity_collision(original: Dict[str, Any], ev: SchemaEvent) -> bool:
    """Hard collision: same event_id maps to a different table or binlog coordinate.

    Same-coordinate payload differences (ddl/columns/event_ts) are treated as safe
    duplicates on any idempotent replay—cutover or normal schedule rerun.
    """
    return (
        (original["instance_name"], original["database_name"], original["table_name"])
        != (ev.instance_name, ev.database_name, ev.table_name)
        or original["source_file"] != ev.source_file
        or original["source_pos"] != ev.source_pos
    )


def _history_payload_drift(original: Dict[str, Any], ev: SchemaEvent, columns: Any, pks: Any) -> bool:
    """Non-coordinate payload difference vs retained history (log-only on replay)."""
    return (
        utc_millis(original["event_ts"]) != utc_millis(ev.event_ts)
        or original["ddl_type"] != ev.ddl_type.upper() or original["ddl_sql"] != ev.ddl_sql
        or original["table_comment"] != ev.table_comment
        or _mysql_decode(original["columns_json"]) != columns
        or _mysql_decode(original["primary_keys"]) != pks
    )


def _ingest_mysql_event_once(conn, cfg: EnvConfig, ev: SchemaEvent) -> Tuple[int, int]:
    """A short transaction owns BOTH history and the accepted source snapshot."""
    columns, pks = _mysql_raw_snapshot(ev)
    if ev.table_comment is not None and not isinstance(ev.table_comment, str):
        raise ValueError("invalid table_comment")
    column_json = dumps_json(columns) if columns is not None else None
    pk_json = dumps_json(pks) if pks is not None else None
    event_ts = utc_millis(ev.event_ts)
    if ev.source_pos is not None and (type(ev.source_pos) is not int or ev.source_pos < 0):
        raise ValueError("invalid binlog source_pos")
    conn.begin()
    try:
        with conn.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(
                f"""INSERT INTO {quote_ident(cfg.mysql_db)}.cdc_schema_history
                (event_id, instance_name, database_name, table_name, event_ts, ddl_type,
                 ddl_sql, table_comment, primary_keys, columns_json, source_file, source_pos, ingested_at)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,UTC_TIMESTAMP(3))
                ON DUPLICATE KEY UPDATE event_id=event_id""",
                (ev.event_id, ev.instance_name, ev.database_name, ev.table_name, event_ts,
                 ev.ddl_type.upper(), ev.ddl_sql, ev.table_comment, pk_json, column_json, ev.source_file, ev.source_pos),
            )
            # rowcount==1 only for a newly inserted row (CLIENT_FOUND_ROWS is off).
            history_new = int(cur.rowcount == 1)
            cur.execute(f"""SELECT instance_name, database_name, table_name, source_file, source_pos,
                               event_ts, ddl_type, ddl_sql, table_comment, primary_keys, columns_json
                            FROM {quote_ident(cfg.mysql_db)}.cdc_schema_history WHERE event_id=%s FOR UPDATE""",
                        (ev.event_id,))
            original = cur.fetchone()
            if original is None:
                raise RuntimeError("history insert/read did not produce a row")
            # Fresh inserts skip round-trip equality. Retained ids only fail on identity/
            # coordinate collision; already-ingested events must not touch latest again.
            if not history_new:
                if _history_identity_collision(original, ev):
                    raise ValueError(
                        "event id reused for a different source snapshot "
                        f"event_id={ev.event_id} table={ev.database_name}.{ev.table_name} "
                        f"retained={original['source_file']}:{original['source_pos']} "
                        f"event={ev.source_file}:{ev.source_pos}"
                    )
                if _history_payload_drift(original, ev, columns, pks):
                    LOG.info(
                        "retained event payload drift ignored event_id=%s table=%s.%s "
                        "source=%s:%s (keep retained history; skip latest)",
                        ev.event_id, ev.database_name, ev.table_name, ev.source_file, ev.source_pos,
                    )
                conn.commit()
                return 0, 0
            accepted = 0
            reason = None
            if not _mysql_event_snapshot_valid(ev):
                reason = "unsupported_event_or_invalid_snapshot"
            else:
                cur.execute(
                    f"""INSERT INTO {quote_ident(cfg.mysql_db)}.cdc_schema_latest
                    (instance_name, database_name, table_name, version, event_ts, table_comment,
                     primary_keys, columns_json, source_file, source_pos, updated_at)
                    VALUES (%s,%s,%s,1,%s,%s,%s,%s,%s,%s,UTC_TIMESTAMP(3))
                    ON DUPLICATE KEY UPDATE id=id""",
                    (ev.instance_name, ev.database_name, ev.table_name, event_ts, ev.table_comment,
                     pk_json, column_json, ev.source_file, ev.source_pos),
                )
                created = cur.rowcount == 1
                cur.execute(f"""SELECT id, version, source_file, source_pos, table_comment, primary_keys, columns_json
                                 FROM {quote_ident(cfg.mysql_db)}.cdc_schema_latest
                                 WHERE instance_name=%s AND database_name=%s AND table_name=%s FOR UPDATE""",
                            (ev.instance_name, ev.database_name, ev.table_name))
                latest = cur.fetchone()
                if latest is None:
                    raise RuntimeError("latest insert/read did not produce a source row")
                order = compare_source_positions(ev.source_file, ev.source_pos, latest["source_file"], latest["source_pos"])
                if created:
                    accepted = 1
                elif order is None:
                    reason = "incomparable_source_coordinates"
                elif order == 0 and (_mysql_decode(latest["columns_json"]) != columns
                                     or _mysql_decode(latest["primary_keys"]) != pks
                                     or latest["table_comment"] != ev.table_comment):
                    reason = "conflicting_snapshot_at_same_coordinates"
                elif order > 0:
                    cur.execute(
                        f"""UPDATE {quote_ident(cfg.mysql_db)}.cdc_schema_latest
                        SET version=version+1,event_ts=%s,table_comment=%s,primary_keys=%s,columns_json=%s,
                            source_file=%s,source_pos=%s,updated_at=UTC_TIMESTAMP(3) WHERE id=%s""",
                        (event_ts, ev.table_comment, pk_json, column_json, ev.source_file, ev.source_pos, latest["id"]),
                    )
                    accepted = 1
            if reason and history_new:
                cur.execute(f"""UPDATE {quote_ident(cfg.mysql_db)}.cdc_schema_history SET schema_evolve_note=%s
                                 WHERE event_id=%s""",
                            (dumps_json({"status": "history_only", "reason": reason}), ev.event_id))
        conn.commit()
        return history_new, accepted
    except Exception:
        conn.rollback()
        raise


def ingest_mysql_schema_changes(cfg: EnvConfig, reader: SchemaChangeOssReader) -> int:
    """MySQL-only writer: no StarRocks client and no evolution success publication."""
    events = load_schema_events_from_oss(cfg, reader)
    def sort_key(ev):
        match = _FILE_RE.fullmatch(ev.source_file or "")
        return (ev.instance_name, ev.database_name, ev.table_name,
                match[1] if match else "", int(match[2]) if match else -1,
                ev.source_pos if ev.source_pos is not None else -1)
    if not events:
        return 0
    conn = mysql_connect(cfg, autocommit=False)
    try:
        history_count = latest_count = 0
        for ev in sorted(events, key=sort_key):
            history_new, accepted = _ingest_mysql_event(conn, cfg, ev)
            history_count += history_new
            latest_count += accepted
        LOG.info("mysql ingest done instance=%s parsed=%d history_new=%d snapshots_accepted=%d",
                 cfg.instance_name, len(events), history_count, latest_count)
    finally:
        conn.close()
    return len(events)


def mysql_connect(cfg: EnvConfig, *, autocommit: bool = True):
    return pymysql.connect(
        host=cfg.mysql_host,
        port=cfg.mysql_port,
        user=cfg.mysql_user,
        password=cfg.mysql_password,
        database=cfg.mysql_db,
        charset="utf8mb4",
        autocommit=autocommit,
        init_command="SET SESSION time_zone = '+00:00'",
        connect_timeout=15,
    )


def assert_instance_active(cfg: EnvConfig) -> bool:
    """实例存在、未软删，且至少有一个启用 schema；否则视为可跳过。"""
    conn = mysql_connect(cfg)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1
                FROM cdc_instance i
                INNER JOIN cdc_schema s
                  ON s.instance_name = i.name
                 AND s.enabled = 1
                 AND s.deleted_at IS NULL
                WHERE i.name = %s
                  AND i.deleted_at IS NULL
                LIMIT 1
                """,
                (cfg.instance_name,),
            )
            return cur.fetchone() is not None
    finally:
        conn.close()


def query_schema_ready(cfg: EnvConfig) -> Tuple[bool, str]:
    """查控制面 `cdc_schema_readiness.is_ready`。

    返回 (ready, detail)；无行视为未就绪。连接/查询异常向上抛，由等待循环重试。
    """
    conn = mysql_connect(cfg)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT is_ready
                FROM cdc_schema_readiness
                WHERE src_instance = %s
                  AND biz_hour_key = %s
                LIMIT 1
                """,
                (cfg.instance_name, cfg.biz_hour_key),
            )
            row = cur.fetchone()
            if not row:
                return False, "row_missing"
            if int(row[0] or 0) == 1:
                return True, "ready"
            return False, "not_ready"
    finally:
        conn.close()


def wait_schema_ready(cfg: EnvConfig) -> None:
    """轮询实例 Schema 就绪闸门；超时失败，避免未闭合小时提前入仓。

    MySQL 瞬时连接/查询失败在超时窗内重试，不立刻使任务失败。
    """
    wait_used = 0
    interval = cfg.readiness_poll_interval_sec
    while True:
        detail = "unknown"
        try:
            ready, detail = query_schema_ready(cfg)
            if ready:
                LOG.info(
                    "schema_readiness ready instance=%s hour=%s",
                    cfg.instance_name,
                    cfg.biz_hour_key,
                )
                return
        except Exception as exc:  # noqa: BLE001 — 瞬时故障可重试
            detail = f"mysql_error:{type(exc).__name__}"
            LOG.warning(
                "schema_readiness query failed instance=%s hour=%s err=%s; retry",
                cfg.instance_name,
                cfg.biz_hour_key,
                exc,
            )
        remaining_wait = cfg.readiness_wait_timeout_sec - wait_used
        if remaining_wait <= 0:
            raise RuntimeError(
                "cdc_schema_readiness.is_ready not reached before "
                f"readiness_wait_timeout_sec={cfg.readiness_wait_timeout_sec}; "
                f"instance={cfg.instance_name} hour={cfg.biz_hour_key} "
                f"last={detail}"
            )
        sleep_sec = min(interval, remaining_wait)
        LOG.info(
            "waiting schema_readiness instance=%s hour=%s detail=%s "
            "sleep=%.0fs remaining_wait=%.0fs",
            cfg.instance_name,
            cfg.biz_hour_key,
            detail,
            sleep_sec,
            remaining_wait,
        )
        time.sleep(sleep_sec)
        wait_used += sleep_sec


# ---------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------

def main() -> int:
    reader: Optional[SchemaChangeOssReader] = None
    try:
        cfg = EnvConfig.from_env()
        if not assert_instance_active(cfg):
            LOG.info(
                "cdc_instance missing/deleted or no enabled schema; "
                "skip cdc_schema_ingestion_%s hour=%s",
                cfg.instance_name,
                cfg.biz_hour_key,
            )
            return 0
        LOG.info(
            "start cdc_schema_ingestion_%s hour=%s topic=%s",
            cfg.instance_name,
            cfg.biz_hour_key,
            cfg.schema_topic,
        )
        wait_schema_ready(cfg)
        reader = SchemaChangeOssReader(cfg)
        ingest_mysql_schema_changes(cfg, reader)
        LOG.info("cdc_schema_ingestion_%s success", cfg.instance_name)
        return 0
    except Exception:
        LOG.exception("cdc_schema_ingestion aborted")
        return 1
    finally:
        if reader is not None:
            reader.close()


def _ingest_mysql_event(conn, cfg, ev):
    for attempt in range(3):
        try:
            return _ingest_mysql_event_once(conn, cfg, ev)
        except pymysql.OperationalError as exc:
            if exc.args[0] not in {1205, 1213} or attempt == 2:
                raise
            time.sleep(0.05 * 2 ** attempt)


if __name__ == "__main__":
    sys.exit(main())
