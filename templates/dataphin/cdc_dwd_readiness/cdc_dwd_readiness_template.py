#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Dataphin 代码任务：cdc_dwd_readiness_{instance}_{schema}_{table}_{mode}

表级闸门：只核一张 DWD 表本小时 `cdc_load_record`。
与同表 DWD / ADS 组成独立 DAG，不要挂进整库入仓任务组。

判定：layer=dwd_{mode} 且 status in (ok, skipped)，且 loaded_at 不早于
同小时同表 layer=ods 成功记录。单次判定，未就绪立即失败、不挂起实例，
靠任务级重跑等待就绪。表不存在、禁用、软删或源表/库/实例无效时成功跳过。

不调 cdc-manager HTTP，不连 StarRocks / Kafka Connect。
小时键与 PARTITION_TIMEZONE、Sink timezone、OSS hr= 一致。

依赖：
  pip: pymysql
"""

from __future__ import annotations

import json
import logging
import os
import re
import sys
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional

import pymysql

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
)
LOG = logging.getLogger("cdc_dwd_readiness")

IDENT_RE = re.compile(r"^[A-Za-z0-9_]+$")
BIZDATE_RE = re.compile(r"^\d{8}$")
BIZHOUR_RE = re.compile(r"^\d{1,2}$")
DWD_MODES = frozenset({"cur", "chain", "hi", "di", "hf", "df"})
_LOAD_OK = frozenset({"ok", "skipped"})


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


def _require_ident(value: str, name: str) -> str:
    if not IDENT_RE.match(value or ""):
        raise ValueError(f"invalid identifier {name}: {value!r}")
    return value


def _fmt_dt(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    return str(value)


@dataclass
class EnvConfig:
    instance_name: str
    src_schema: str
    src_table: str
    table_mode: str
    bizdate: str
    bizhour: str
    mysql_host: str
    mysql_port: int = 3306
    mysql_user: str = ""
    mysql_password: str = ""
    mysql_db: str = "lute_cdc_metadata"

    @classmethod
    def from_env(cls) -> "EnvConfig":
        cfg = cls(
            instance_name=_resolve_param("src_instance", """@@{src_instance}"""),
            src_schema=_resolve_param("src_schema", """@@{src_schema}"""),
            src_table=_resolve_param("src_table", """@@{src_table}"""),
            table_mode=_resolve_param("table_mode", """@@{table_mode}"""),
            bizdate=_resolve_param("bizdate", """@@{bizdate}"""),
            bizhour=_resolve_param("bizhour", """@@{bizhour}"""),
            mysql_host=_resolve_param("mysql_host", """@@{mysql_host}"""),
            mysql_port=parse_int("""@@{mysql_port}""", name="mysql_port", default=3306),
            mysql_user=_resolve_param("mysql_user", """@@{mysql_user}"""),
            mysql_password=_resolve_param(
                "mysql_password", """@@{mysql_password}""", required=False, default=""
            ),
            mysql_db=_resolve_param(
                "mysql_db",
                """@@{mysql_db}""",
                required=False,
                default="lute_cdc_metadata",
            ),
        )
        cfg.validate()
        return cfg

    def validate(self) -> None:
        for label, value in (
            ("src_instance", self.instance_name),
            ("src_schema", self.src_schema),
            ("src_table", self.src_table),
            ("mysql_db", self.mysql_db),
        ):
            _require_ident(value, label)
        self.table_mode = (self.table_mode or "").strip().lower()
        if self.table_mode not in DWD_MODES:
            raise ValueError(
                f"illegal table_mode: {self.table_mode!r}; expect {sorted(DWD_MODES)}"
            )
        if not self.mysql_host:
            raise ValueError("mysql_host is empty")
        if not self.mysql_user:
            raise ValueError("mysql_user is empty")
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

    @property
    def biz_hour_key(self) -> str:
        return f"{self.bizdate}{self.bizhour}"

    @property
    def layer(self) -> str:
        return f"dwd_{self.table_mode}"

    @property
    def label(self) -> str:
        return (
            f"{self.instance_name}.{self.src_schema}.{self.src_table}:"
            f"{self.table_mode}"
        )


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
        read_timeout=30,
        write_timeout=30,
    )


def assert_dwd_table_enabled(cfg: EnvConfig) -> Optional[str]:
    """返回启用表的 business_db；表不存在、禁用或软删时返回 None。"""
    conn = mysql_connect(cfg)
    try:
        with conn.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(
                """
                SELECT d.business_db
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
                  AND d.src_table = %s
                  AND d.table_mode = %s
                  AND d.enabled = 1
                  AND d.deleted_at IS NULL
                """,
                (
                    cfg.instance_name,
                    cfg.src_schema,
                    cfg.src_table,
                    cfg.table_mode,
                ),
            )
            row = cur.fetchone()
    finally:
        conn.close()
    if not row:
        return None
    business_db = str(row.get("business_db") or "").strip()
    _require_ident(business_db, "business_db")
    return business_db


def _snapshot_reason(dwd: Optional[dict], ods: Optional[dict]) -> str:
    if ods is None:
        return "ods_record_missing"
    ods_status = str(ods.get("status") or "")
    if ods_status not in _LOAD_OK:
        return f"ods_status={ods_status or 'empty'}"
    if dwd is None:
        return "dwd_record_missing"
    dwd_status = str(dwd.get("status") or "")
    if dwd_status not in _LOAD_OK:
        return f"dwd_status={dwd_status or 'empty'}"
    dwd_at = dwd.get("loaded_at")
    ods_at = ods.get("loaded_at")
    if dwd_at is None or ods_at is None:
        return "loaded_at_null"
    if dwd_at < ods_at:
        return "dwd_loaded_at_before_ods"
    return "ready"


def query_load_snapshot(cfg: EnvConfig) -> dict:
    """读本表本小时 dwd_{mode} 与 ods 记录（允许缺行），供判定与诊断。"""
    conn = mysql_connect(cfg)
    try:
        with conn.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(
                """
                SELECT
                    d.status AS dwd_status,
                    d.clear_mode AS dwd_clear_mode,
                    d.rows_hint AS dwd_rows_hint,
                    d.message AS dwd_message,
                    d.loaded_at AS dwd_loaded_at,
                    o.status AS ods_status,
                    o.rows_hint AS ods_rows_hint,
                    o.loaded_at AS ods_loaded_at
                FROM (SELECT %s AS src_instance, %s AS src_schema,
                             %s AS src_table, %s AS biz_hour_key) k
                LEFT JOIN cdc_load_record d
                  ON d.src_instance = k.src_instance
                 AND d.src_schema = k.src_schema
                 AND d.src_table = k.src_table
                 AND d.biz_hour_key = k.biz_hour_key
                 AND d.layer = %s
                LEFT JOIN cdc_load_record o
                  ON o.src_instance = k.src_instance
                 AND o.src_schema = k.src_schema
                 AND o.src_table = k.src_table
                 AND o.biz_hour_key = k.biz_hour_key
                 AND o.layer = 'ods'
                """,
                (
                    cfg.instance_name,
                    cfg.src_schema,
                    cfg.src_table,
                    cfg.biz_hour_key,
                    cfg.layer,
                ),
            )
            row = cur.fetchone() or {}
    finally:
        conn.close()
    dwd = None
    if row.get("dwd_status") is not None or row.get("dwd_loaded_at") is not None:
        dwd = {
            "status": row.get("dwd_status"),
            "clear_mode": row.get("dwd_clear_mode"),
            "rows_hint": row.get("dwd_rows_hint"),
            "message": row.get("dwd_message"),
            "loaded_at": row.get("dwd_loaded_at"),
        }
    ods = None
    if row.get("ods_status") is not None or row.get("ods_loaded_at") is not None:
        ods = {
            "status": row.get("ods_status"),
            "rows_hint": row.get("ods_rows_hint"),
            "loaded_at": row.get("ods_loaded_at"),
        }
    reason = _snapshot_reason(dwd, ods)
    payload = {
        "src_table": cfg.src_table,
        "table_mode": cfg.table_mode,
        "layer": cfg.layer,
        "status": None if dwd is None else dwd.get("status"),
        "clear_mode": None if dwd is None else dwd.get("clear_mode"),
        "rows_hint": None if dwd is None else dwd.get("rows_hint"),
        "message": None if dwd is None else dwd.get("message"),
        "loaded_at": None if dwd is None else _fmt_dt(dwd.get("loaded_at")),
        "ods_status": None if ods is None else ods.get("status"),
        "ods_rows_hint": None if ods is None else ods.get("rows_hint"),
        "ods_loaded_at": None if ods is None else _fmt_dt(ods.get("loaded_at")),
        "reason": reason,
    }
    return payload


def assert_ready(cfg: EnvConfig) -> dict:
    """单次判定：就绪返回快照；未就绪立即失败，由任务级重跑保证就绪。"""
    snap = query_load_snapshot(cfg)
    reason = str(snap.get("reason") or "not_ready")
    if reason != "ready":
        raise RuntimeError(
            f"dwd readiness not ready {cfg.label} hour={cfg.biz_hour_key} "
            f"reason={reason}"
        )
    LOG.info(
        "dwd load record ready table=%s mode=%s hour=%s",
        cfg.src_table,
        cfg.table_mode,
        cfg.biz_hour_key,
    )
    return snap


def run(cfg: EnvConfig) -> int:
    business_db = assert_dwd_table_enabled(cfg)
    if business_db is None:
        LOG.info(
            "cdc_dwd_table missing/disabled/deleted or source inactive; "
            "skip cdc_dwd_readiness %s hour=%s",
            cfg.label,
            cfg.biz_hour_key,
        )
        print(
            f"[cdc_dwd_readiness] SKIPPED=1 {cfg.label} hour={cfg.biz_hour_key} "
            "reason=table_disabled_or_missing"
        )
        return 0
    LOG.info(
        "start cdc_dwd_readiness %s hour=%s business_db=%s",
        cfg.label,
        cfg.biz_hour_key,
        business_db,
    )
    row = assert_ready(cfg)
    row["business_db"] = business_db
    print(json.dumps(row, ensure_ascii=False, indent=2, default=str)[:4000])
    print(
        f"[cdc_dwd_readiness] DWD_READY=1 {cfg.label} hour={cfg.biz_hour_key}"
    )
    return 0


def main() -> int:
    try:
        cfg = EnvConfig.from_env()
        return run(cfg)
    except Exception as exc:  # noqa: BLE001
        LOG.exception("cdc_dwd_readiness failed: %s", exc)
        print(f"[cdc_dwd_readiness] failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
