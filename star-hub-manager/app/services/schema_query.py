from __future__ import annotations

import json
import logging
import re
from collections import defaultdict
from datetime import datetime
from typing import Any, Literal

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.config import get_settings
from app.exceptions import SourceMysqlError
from app.models import CdcDwdTable, CdcTable
from app.serialize import dt_iso
from app.services.cache import CachedInstance, cache
from app.services.dwd_tables import DWD_MODES, list_dwd_tables
from app.services.schema_metadata import _complete_success
from app.soft_delete import not_deleted
from app.validate import require_ident, require_mysql_name

LOG = logging.getLogger("star-hub-manager.schema")
# layer=stg：仅查存量仓内表；新链路不再建 / 演进 stg_*
Layer = Literal["stg", "ods"]
WarehouseLayer = Literal["stg", "ods", "dwd"]
# 业务侧 DWD 物理表前缀。不用 ods_：会与落地 ODS、lute_edw 历史采集表撞名。
DWD_TABLE_PREFIX = "ods_cdc"
_IN_CHUNK = 100

# information_schema.column_type 会带 MySQL display width（BIGINT(20)/INT(11)/TINYINT(4)），
# StarRocks 整型无此语义，与无宽度形式视为同一类型，供源/仓对照比对。
_SR_INT_WIDEN_RANK = frozenset(
    {"TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT", "LARGEINT"}
)
_SR_TYPE_RE = re.compile(
    r"^([a-z]+)(?:\((\d+)(?:,\s*(\d+))?\))?",
    re.IGNORECASE,
)


def normalize_sr_type(type_str: str | None) -> str:
    """归一化 StarRocks/information_schema 类型：整型去掉显示宽度、别名统一。

    - BIGINT(20)/INT(11)/TINYINT(4)/LARGEINT(40) → 去掉显示宽度；
    - `bigint(20) unsigned`（StarRocks 对 LARGEINT 的 MySQL 兼容报法）→ LARGEINT；
    - MEDIUMINT/INTEGER 等归一为 INT（与模板 map_mysql_to_sr 的保守子集一致）；
    - STRING 与 VARCHAR(65533) 语义等价，统一为 STRING；
    - 非整型（DECIMAL(p,s)/VARCHAR(n) 等）精度/长度保留。
    返回大写基类型（带精度），空串原样返回。
    """
    raw = (type_str or "").strip()
    if not raw:
        return ""
    unsigned = bool(re.search(r"\bUNSIGNED\b", raw, flags=re.IGNORECASE))
    # 类型内部可能含空白（如 decimal(12, 4)）；去掉全部空白再解析，避免按空白截断丢精度。
    compact = "".join(raw.split())
    m = _SR_TYPE_RE.match(compact)
    if not m:
        return compact.upper()
    base = m.group(1).upper()
    if base == "INTEGER":
        base = "INT"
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
    if base in _SR_INT_WIDEN_RANK:
        return base
    p = m.group(2)
    s = m.group(3)
    # StarRocks STRING ≡ VARCHAR(65533)；information_schema 对 STRING 列常报 varchar(65533)。
    if base == "STRING" or (base == "VARCHAR" and p == "65533"):
        return "STRING"
    if s:
        return f"{base}({p},{s})"
    if p:
        return f"{base}({p})"
    return base


def warehouse_table_name(layer: Layer, instance: str, schema: str, table: str) -> str:
    return f"{layer}_{schema}__{table}_{instance}_hi"


def dwd_warehouse_table_name(instance: str, schema: str, table: str, mode: str) -> str:
    return f"{DWD_TABLE_PREFIX}_{schema}__{table}_{instance}_{mode}"


def parse_src_table(warehouse_table: str, layer: Layer, instance: str, schema: str) -> str | None:
    prefix = f"{layer}_{schema}__"
    suffix = f"_{instance}_hi"
    low = warehouse_table.lower()
    if low.startswith(prefix.lower()) and low.endswith(suffix.lower()):
        mid = warehouse_table[len(prefix) : len(warehouse_table) - len(suffix)]
        return mid or None
    return None


def _extract_struct_type_body(type_str: str) -> str:
    """从 information_schema.column_type（struct<...>）取出内部字段列表。"""
    m = re.search(r"struct\s*<", type_str or "", flags=re.IGNORECASE)
    if not m:
        return ""
    start = m.end()
    depth = 1
    i = start
    raw = type_str
    while i < len(raw) and depth:
        ch = raw[i]
        if ch == "<":
            depth += 1
        elif ch == ">":
            depth -= 1
        i += 1
    if depth != 0:
        return ""
    return raw[start : i - 1]


def _split_struct_fields(body: str) -> list[tuple[str, str]]:
    """解析 `id bigint(20), amount decimal(12, 4), ...`。"""
    parts: list[str] = []
    buf: list[str] = []
    depth_angle = 0
    depth_paren = 0
    for ch in body:
        if ch == "<":
            depth_angle += 1
            buf.append(ch)
        elif ch == ">":
            depth_angle -= 1
            buf.append(ch)
        elif ch == "(":
            depth_paren += 1
            buf.append(ch)
        elif ch == ")":
            depth_paren -= 1
            buf.append(ch)
        elif ch == "," and depth_angle == 0 and depth_paren == 0:
            parts.append("".join(buf).strip())
            buf = []
        else:
            buf.append(ch)
    tail = "".join(buf).strip()
    if tail:
        parts.append(tail)
    out: list[tuple[str, str]] = []
    for raw in parts:
        item = raw.strip().rstrip(",")
        if not item:
            continue
        if item.startswith("`"):
            end = item.find("`", 1)
            if end < 0:
                continue
            name = item[1:end]
            typ = item[end + 1 :].strip()
        else:
            bits = item.split(None, 1)
            if len(bits) < 2:
                continue
            name, typ = bits[0], bits[1]
        typ = re.sub(r"\s+", " ", typ).strip()
        if not name or not typ:
            continue
        out.append((name, typ))
    return out


def parse_struct_fields(type_str: str | None) -> list[dict[str, str]]:
    body = _extract_struct_type_body(type_str or "")
    return [{"name": n, "type": t} for n, t in _split_struct_fields(body)]


def _parse_json(value: Any) -> Any:
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        return value
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return value


def _as_iso(value: Any) -> str | None:
    """StarRocks/MySQL 返回时间（naive 视为 UTC）→ 分区时区 ISO8601（带偏移量）。"""
    if value is None:
        return None
    if isinstance(value, datetime):
        return dt_iso(value)
    text = str(value).strip()
    if not text:
        return None
    raw = text.replace(" ", "T")
    if raw.upper().endswith("UTC"):
        raw = f"{raw[:-3].rstrip()}+00:00"
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return raw
    return dt_iso(parsed)


def _boolish(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).lower() not in ("0", "", "none", "false")


def _mysql_latest_item(row: dict[str, Any], *, include_columns: bool) -> dict[str, Any]:
    columns = _parse_json(row.get("columns_json")) or [] if include_columns else []
    return {
        "instance_name": row["instance_name"],
        "database_name": row["database_name"],
        "table_name": row["table_name"],
        "event_id": row["event_id"],
        "event_ts": _as_iso(row.get("event_ts")),
        "updated_at": _as_iso(row.get("updated_at")),
        "ddl_type": row.get("ddl_type"),
        "table_comment": row.get("table_comment"),
        "primary_keys": _parse_json(row.get("primary_keys")) or [],
        "charset": row.get("charset"),
        "columns": columns,
        "has_schema": True,
    }


def _row_get(row: dict[str, Any], key: str, default: Any = None) -> Any:
    """information_schema 列名在 MySQL 上常为大写，DictCursor 键大小写不保证。"""
    if key in row:
        return row[key]
    want = key.lower()
    for k, v in row.items():
        if str(k).lower() == want:
            return v
    return default


def _connect_source(inst: CachedInstance):
    """源库连接。RDS require_secure_transport 时 mysql 客户端会自动 TLS，pymysql 默认不升级。"""
    import pymysql

    kwargs: dict[str, Any] = {
        "host": inst.db_host,
        "port": inst.db_port,
        "user": inst.db_user,
        "password": inst.db_password,
        "charset": "utf8mb4",
        "connect_timeout": 15,
        "read_timeout": 30,
        "cursorclass": pymysql.cursors.DictCursor,
    }
    try:
        return pymysql.connect(**kwargs)
    except Exception as first:
        try:
            conn = pymysql.connect(**kwargs, ssl={})
        except Exception:
            raise first from None
        LOG.info("source mysql connected via tls instance=%s host=%s", inst.name, inst.db_host)
        return conn


_SYSTEM_SCHEMAS = frozenset({"information_schema", "mysql", "performance_schema", "sys"})


def list_source_databases(inst: CachedInstance) -> list[str]:
    """源实例 SHOW DATABASES，排除系统库。"""
    try:
        conn = _connect_source(inst)
        with conn:
            with conn.cursor() as cur:
                cur.execute("SHOW DATABASES")
                names: list[str] = []
                for r in cur.fetchall():
                    raw = _row_get(r, "database") if isinstance(r, dict) else None
                    if raw is None and isinstance(r, dict):
                        raw = next(iter(r.values()), None)
                    elif raw is None:
                        raw = r[0] if r else None
                    name = str(raw).strip() if raw else ""
                    if not name or name.lower() in _SYSTEM_SCHEMAS:
                        continue
                    names.append(name)
                names.sort()
                return names
    except Exception as exc:
        LOG.warning(
            "list source databases failed instance=%s host=%s port=%s user=%s: %s",
            inst.name,
            inst.db_host,
            inst.db_port,
            inst.db_user,
            exc,
        )
        raise SourceMysqlError(f"list source databases failed: {inst.name}: {exc}") from exc


def list_source_table_meta(
    inst: CachedInstance,
    schema: str,
    tables: list[str] | None = None,
) -> list[dict[str, str]]:
    """源库 BASE TABLE 名与 TABLE_COMMENT（不含 VIEW）。"""
    require_ident(schema, "schema")
    wanted: list[str] | None = None
    if tables is not None:
        wanted = [require_mysql_name(t, "table") for t in tables]
        if not wanted:
            return []

    try:
        conn = _connect_source(inst)
        with conn:
            with conn.cursor() as cur:
                items: list[dict[str, str]] = []
                if wanted is None:
                    cur.execute(
                        """
                        SELECT TABLE_NAME, TABLE_COMMENT
                        FROM information_schema.TABLES
                        WHERE TABLE_SCHEMA = %s AND TABLE_TYPE = 'BASE TABLE'
                        ORDER BY TABLE_NAME
                        """,
                        (schema,),
                    )
                    rows = list(cur.fetchall())
                else:
                    rows = []
                    for i in range(0, len(wanted), _IN_CHUNK):
                        chunk = wanted[i : i + _IN_CHUNK]
                        placeholders = ",".join(["%s"] * len(chunk))
                        cur.execute(
                            f"""
                            SELECT TABLE_NAME, TABLE_COMMENT
                            FROM information_schema.TABLES
                            WHERE TABLE_SCHEMA = %s AND TABLE_TYPE = 'BASE TABLE'
                              AND TABLE_NAME IN ({placeholders})
                            ORDER BY TABLE_NAME
                            """,
                            (schema, *chunk),
                        )
                        rows.extend(cur.fetchall())
                for r in rows:
                    name = _row_get(r, "table_name")
                    if not name:
                        continue
                    items.append(
                        {
                            "table_name": str(name),
                            "table_comment": _row_get(r, "table_comment") or "",
                        }
                    )
                return items
    except Exception as exc:
        LOG.warning(
            "list source tables failed instance=%s schema=%s host=%s port=%s user=%s: %s",
            inst.name,
            schema,
            inst.db_host,
            inst.db_port,
            inst.db_user,
            exc,
        )
        raise SourceMysqlError(
            f"list source tables failed: {inst.name}.{schema}: {exc}"
        ) from exc


def list_source_primary_keys(
    inst: CachedInstance,
    schema: str,
    tables: list[str] | None = None,
) -> dict[str, list[str]]:
    """源库主键列（information_schema.COLUMNS COLUMN_KEY=PRI），按表名 + 列序。"""
    require_ident(schema, "schema")
    wanted: list[str] | None = None
    if tables is not None:
        wanted = [require_mysql_name(t, "table") for t in tables]
        if not wanted:
            return {}

    try:
        conn = _connect_source(inst)
        with conn:
            with conn.cursor() as cur:
                rows: list[Any] = []
                if wanted is None:
                    cur.execute(
                        """
                        SELECT TABLE_NAME, COLUMN_NAME
                        FROM information_schema.COLUMNS
                        WHERE TABLE_SCHEMA = %s AND COLUMN_KEY = 'PRI'
                        ORDER BY TABLE_NAME, ORDINAL_POSITION
                        """,
                        (schema,),
                    )
                    rows = list(cur.fetchall())
                else:
                    for i in range(0, len(wanted), _IN_CHUNK):
                        chunk = wanted[i : i + _IN_CHUNK]
                        placeholders = ",".join(["%s"] * len(chunk))
                        cur.execute(
                            f"""
                            SELECT TABLE_NAME, COLUMN_NAME
                            FROM information_schema.COLUMNS
                            WHERE TABLE_SCHEMA = %s AND COLUMN_KEY = 'PRI'
                              AND TABLE_NAME IN ({placeholders})
                            ORDER BY TABLE_NAME, ORDINAL_POSITION
                            """,
                            (schema, *chunk),
                        )
                        rows.extend(cur.fetchall())
                out: dict[str, list[str]] = {}
                for r in rows:
                    name = str(_row_get(r, "table_name") or "").strip()
                    col = str(_row_get(r, "column_name") or "").strip()
                    if name and col:
                        out.setdefault(name, []).append(col)
                return out
    except Exception as exc:
        LOG.warning(
            "list source primary keys failed instance=%s schema=%s: %s",
            inst.name,
            schema,
            exc,
        )
        raise SourceMysqlError(
            f"list source primary keys failed: {inst.name}.{schema}: {exc}"
        ) from exc


_VER_RE = re.compile(r"(\d+)\.(\d+)(?:\.(\d+))?")
_SQL_MASTER_STATUS = "SHOW MASTER STATUS"
_SQL_BINARY_LOG_STATUS = "SHOW BINARY LOG STATUS"
# 8.2 起有 SHOW BINARY LOG STATUS；8.4 删除 SHOW MASTER STATUS。5.x/8.0 用 MASTER。
_MYSQL_BINARY_LOG_STATUS_SINCE = (8, 4, 0)


def parse_mysql_server_version(raw: str | None) -> tuple[int, int, int] | None:
    """解析 VERSION() / handshake 版本。MariaDB 会去掉 5.5.5- 兼容前缀。"""
    text = (raw or "").strip()
    if not text:
        return None
    if "mariadb" in text.lower():
        text = re.sub(r"^5\.5\.5-", "", text, flags=re.I)
    matched = _VER_RE.search(text)
    if not matched:
        return None
    return (int(matched.group(1)), int(matched.group(2)), int(matched.group(3) or 0))


def binlog_status_sql(version_text: str | None) -> str:
    """按源库版本选 binlog 位点语句。不是主从延迟。

    MySQL 5.x / 8.0 / 8.0.x Aurora：SHOW MASTER STATUS。
    MySQL 8.4+：SHOW BINARY LOG STATUS。
    MariaDB：SHOW MASTER STATUS。
    """
    raw = (version_text or "").strip()
    if "mariadb" in raw.lower():
        return _SQL_MASTER_STATUS
    ver = parse_mysql_server_version(raw)
    if ver is None:
        return _SQL_MASTER_STATUS
    if ver >= _MYSQL_BINARY_LOG_STATUS_SINCE:
        return _SQL_BINARY_LOG_STATUS
    return _SQL_MASTER_STATUS


def binlog_status_sql_candidates(version_text: str | None) -> tuple[str, str]:
    """首选按版本，失败或空结果再试另一条。"""
    sql = binlog_status_sql(version_text)
    alt = (
        _SQL_MASTER_STATUS
        if sql == _SQL_BINARY_LOG_STATUS
        else _SQL_BINARY_LOG_STATUS
    )
    return sql, alt


def _source_version_text(conn, cur) -> str:
    try:
        info = conn.get_server_info()
        if info:
            return str(info)
    except Exception:
        pass
    try:
        cur.execute("SELECT VERSION() AS v")
        row = cur.fetchone()
        return str(_row_get(row, "v") or "") if row else ""
    except Exception:
        return ""


def _parse_binlog_status_row(row: Any) -> dict[str, Any] | None:
    if not row:
        return None
    file_name = str(_row_get(row, "file") or "").strip() or None
    raw_pos = _row_get(row, "position")
    try:
        pos = int(raw_pos) if raw_pos is not None else None
    except (TypeError, ValueError):
        pos = None
    if pos is not None and pos < 0:
        pos = None
    gtid = str(_row_get(row, "executed_gtid_set") or "").strip() or None
    if file_name is None and pos is None:
        return None
    return {"file": file_name, "pos": pos, "gtid_executed": gtid}


def _read_source_binlog_variables(cur) -> dict[str, int | None]:
    """读源库 binlog 相关参数：max_binlog_size 与 binlog_expire_logs_seconds。

    max_binlog_size 用于跨文件估算 behind_bytes；binlog_expire_logs_seconds 是保留窗口，
    决定位点还能被读取多久（早于保留起点即已被 PURGE）。读取失败不阻断位点采集。
    """
    out: dict[str, int | None] = {
        "max_binlog_size": None,
        "binlog_expire_logs_seconds": None,
    }
    for name in out:
        try:
            cur.execute("SHOW VARIABLES LIKE %s", (name,))
            row = cur.fetchone()
        except Exception:
            LOG.warning("read source variable failed name=%s", name, exc_info=True)
            continue
        raw = _row_get(row, "value") if row else None
        try:
            value = int(str(raw).strip())
        except (TypeError, ValueError):
            continue
        out[name] = value if value > 0 else None
    return out


def read_source_binlog_status(inst: CachedInstance) -> dict[str, Any] | None:
    """源库当前 binlog 位点 File/Position 及 binlog 相关参数，按 MySQL 版本选等价 SQL。

    返回 `{file, pos, gtid_executed, max_binlog_size, binlog_expire_logs_seconds}`；
    后两项为 None 表示该次未读到（权限或版本差异），调用方应回退默认假定值。
    用于和 connect-offsets 的 file/pos 比较，不是主从 Seconds_Behind_Source。
    """
    try:
        conn = _connect_source(inst)
        with conn:
            with conn.cursor() as cur:
                version_text = _source_version_text(conn, cur)
                parsed = None
                used = ""
                for stmt in binlog_status_sql_candidates(version_text):
                    try:
                        cur.execute(stmt)
                        row = cur.fetchone()
                    except Exception:
                        continue
                    parsed = _parse_binlog_status_row(row)
                    if parsed is not None:
                        used = stmt
                        break
                if parsed is None:
                    return None
                parsed.update(_read_source_binlog_variables(cur))
                LOG.debug(
                    "source binlog status instance=%s version=%s sql=%s file=%s pos=%s "
                    "max_binlog_size=%s expire_sec=%s",
                    inst.name,
                    version_text,
                    used,
                    parsed.get("file"),
                    parsed.get("pos"),
                    parsed.get("max_binlog_size"),
                    parsed.get("binlog_expire_logs_seconds"),
                )
                return parsed
    except Exception:
        LOG.warning(
            "read source binlog status failed instance=%s", inst.name, exc_info=True
        )
        return None


def read_source_earliest_binlog_file(inst: CachedInstance) -> str | None:
    """源库当前保留的最早 binlog 文件名（SHOW BINARY LOGS 首行）。

    用于自动重启前判断连接器位点是否已滑出保留窗口：一旦滑出，按该位点重启会因
    位点被 PURGE 触发 Error 1236 并要求全量重新初始化。查询失败或无权限时返回 None，
    不阻断调用方的判断。SHOW BINARY LOGS 需 REPLICATION CLIENT 权限（CDC 账号已含）。
    """
    try:
        conn = _connect_source(inst)
        with conn:
            with conn.cursor() as cur:
                cur.execute("SHOW BINARY LOGS")
                rows = cur.fetchall()
                if not rows:
                    return None
                name = str(_row_get(rows[0], "log_name") or "").strip()
                if not name:
                    return None
                LOG.debug(
                    "source earliest binlog instance=%s file=%s", inst.name, name
                )
                return name
    except Exception:
        LOG.warning(
            "read source earliest binlog failed instance=%s", inst.name, exc_info=True
        )
        return None


def _mysql_history_item(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "event_id": row["event_id"],
        "event_ts": _as_iso(row.get("event_ts")),
        "ingested_at": _as_iso(row.get("ingested_at")),
        "instance_name": row["instance_name"],
        "database_name": row["database_name"],
        "table_name": row["table_name"],
        "ddl_type": row.get("ddl_type"),
        "ddl_sql": row.get("ddl_sql"),
        "table_comment": row.get("table_comment"),
        "primary_keys": _parse_json(row.get("primary_keys")) or [],
        "charset": row.get("charset"),
        "columns": _parse_json(row.get("columns_json")) or [],
        "source_file": row.get("source_file"),
        "source_pos": row.get("source_pos"),
        "schema_evolved": _boolish(row.get("schema_evolved")),
        "schema_evolved_at": _as_iso(row.get("schema_evolved_at")),
        "schema_evolve_note": _parse_json(row.get("schema_evolve_note")),
        "comment_synced": _boolish(row.get("comment_synced")),
        "comment_synced_at": _as_iso(row.get("comment_synced_at")),
        "comment_sync_note": _parse_json(row.get("comment_sync_note")),
    }


def mysql_databases(instance: str, *, db: Session) -> list[dict[str, Any]]:
    """源实例库清单；onboarded 表示 cdc_schema 仍存在（含已停用）。"""
    require_ident(instance, "instance")
    snap = cache.get_catalog(db)
    inst = snap.instances.get(instance)
    if inst is None:
        raise KeyError(f"instance not found: {instance}")
    onboarded = {
        s.schema_name for s in snap.schemas if s.instance_name == instance
    }
    return [
        {"schema_name": name, "onboarded": name in onboarded}
        for name in list_source_databases(inst)
    ]


def mysql_latest(
    instance: str,
    schema: str | None = None,
    table: str | None = None,
    *,
    db: Session,
    include_columns: bool | None = None,
    onboarded_only: bool = False,
) -> list[dict[str, Any]]:
    require_ident(instance, "instance")
    if table and not schema:
        raise ValueError("schema is required when table is set")
    if schema:
        require_ident(schema, "schema")
    if table:
        require_mysql_name(table, "table")
    if include_columns is None:
        include_columns = bool(table)
    if onboarded_only and not schema and not table:
        raise ValueError("schema is required when onboarded_only is set")
    from app.services.schema_metadata_query import latest
    return latest(db, instance, schema, table, include_columns=include_columns, onboarded_only=onboarded_only)


def mysql_history_page(
    instance: str,
    schema: str | None = None,
    table: str | None = None,
    *,
    ddl_type: str | None = None,
    evolved: bool | None = None,
    from_ts: datetime | None = None,
    to_ts: datetime | None = None,
    limit: int = 100,
    offset: int = 0,
    tables: list[str] | None = None,
    db: Session | None = None,
) -> tuple[int, list[dict[str, Any]]]:
    from app.services.schema_metadata_query import history
    kwargs = dict(ddl_type=ddl_type, evolved=evolved, from_ts=from_ts, to_ts=to_ts,
                  limit=limit, offset=offset, tables=tables)
    if db is not None:
        return history(db, instance, schema, table, **kwargs)
    from app.db import session_factory
    with session_factory()() as owned_db:
        return history(owned_db, instance, schema, table, **kwargs)


def warehouse_database_options() -> dict[str, Any]:
    """DWD 目标库（business_db）下拉候选：以 DWD_BUSINESS_DBS 为准，顺序即下拉顺序（第一项为默认）；未配置则回退默认库。"""
    settings = get_settings()
    fallback_db = require_ident(settings.starrocks_db, "starrocks_db")
    names: list[str] = []
    for raw in (settings.dwd_business_dbs or "").split(","):
        name = raw.strip()
        if not name:
            continue
        name = require_ident(name, "dwd_business_dbs")
        if name not in names:
            names.append(name)
    if not names:
        names.append(fallback_db)
    default_db = names[0]
    return {
        "default_db": default_db,
        "count": len(names),
        "items": [
            {"database": name, "is_default": name == default_db} for name in names
        ],
    }


def _normalize_warehouse_layer(layer: str | None) -> WarehouseLayer | None:
    if layer is None or not str(layer).strip():
        return None
    value = str(layer).strip().lower()
    if value not in ("stg", "ods", "dwd"):
        raise ValueError(f"illegal layer: {layer}")
    return value  # type: ignore[return-value]


def warehouse_schemas(
    instance: str,
    *,
    db: Session,
) -> list[dict[str, Any]]:
    """仓内库下拉：按实例读控制面 cdc_schema（已接入库，不含源 MySQL 全量库）。"""
    require_ident(instance, "instance")
    snap = cache.get_catalog(db)
    if instance not in snap.instances:
        raise KeyError(f"instance not found: {instance}")
    items: list[dict[str, Any]] = []
    for sch in snap.schemas:
        if sch.instance_name != instance:
            continue
        items.append(
            {
                "schema_name": sch.schema_name,
                "enabled": sch.enabled,
                "onboarded": True,
            }
        )
    items.sort(key=lambda x: x["schema_name"])
    return items


def warehouse_schema_tables(
    instance: str,
    schema: str,
    *,
    layer: str | None = None,
    db: Session,
) -> list[dict[str, Any]]:
    """仓内表下拉：按实例+库读控制面 cdc_table；仅 layer=dwd 改读 cdc_dwd_table。"""
    require_ident(instance, "instance")
    require_ident(schema, "schema")
    want_layer = _normalize_warehouse_layer(layer)
    snap = cache.get_catalog(db)
    if instance not in snap.instances:
        raise KeyError(f"instance not found: {instance}")
    if not any(
        s.instance_name == instance and s.schema_name == schema for s in snap.schemas
    ):
        return []
    if want_layer == "dwd":
        rows = db.scalars(
            select(CdcDwdTable).where(
                CdcDwdTable.src_instance == instance,
                CdcDwdTable.src_schema == schema,
                not_deleted(CdcDwdTable),
            )
        ).all()
        by_table: dict[str, list[CdcDwdTable]] = defaultdict(list)
        for row in rows:
            by_table[row.src_table].append(row)
        items: list[dict[str, Any]] = []
        for name in sorted(by_table):
            recs = by_table[name]
            items.append(
                {
                    "table_name": name,
                    "enabled": any(bool(r.enabled) for r in recs),
                    "onboarded": True,
                    "table_modes": sorted({r.table_mode for r in recs}),
                }
            )
        return items
    items: list[dict[str, Any]] = []
    for tbl in snap.tables:
        if tbl.instance_name != instance or tbl.schema_name != schema:
            continue
        items.append(
            {
                "table_name": tbl.table_name,
                "enabled": tbl.enabled,
                "onboarded": True,
            }
        )
    items.sort(key=lambda x: x["table_name"])
    return items


def _want_columns(include_columns: bool | None, table: str | None) -> bool:
    return bool(table) if include_columns is None else include_columns


def _columns_from_target(target_columns: list | None) -> list[dict[str, Any]]:
    """将 MySQL 已核验 target_columns_json 投影为仓内列详情 shape。"""
    if not target_columns:
        return []
    items: list[dict[str, Any]] = []
    for n, col in enumerate(target_columns):
        type_raw = str(col.get("target_type") or "")
        items.append(
            {
                "name": col["column_name"],
                "type": type_raw,
                "type_normalized": normalize_sr_type(type_raw),
                "data_type": type_raw,
                "nullable": True,
                "default": None,
                "ordinal": n + 1,
                "comment": col.get("column_comment") or "",
                "column_key": "",
                "extra": "",
            }
        )
    return items


def _list_ods_tables(
    db: Session, instance: str, schema: str, table: str | None = None
) -> list[CdcTable]:
    require_ident(instance, "instance")
    require_ident(schema, "schema")
    q = select(CdcTable).where(
        CdcTable.instance_name == instance,
        CdcTable.schema_name == schema,
        not_deleted(CdcTable),
    )
    if table:
        require_ident(table, "table")
        q = q.where(CdcTable.table_name == table)
    rows = db.scalars(q.order_by(CdcTable.table_name)).all()
    return list(rows)


def dwd_latest(
    instance: str,
    schema: str,
    table: str | None = None,
    *,
    mode: str | None = None,
    include_columns: bool | None = None,
    db: Session,
) -> list[dict[str, Any]]:
    """数仓 ODS 最新态：以 cdc_dwd_table 为权威，exists/columns 来自 MySQL 成功快照。"""
    require_ident(instance, "instance")
    require_ident(schema, "schema")
    want_cols = _want_columns(include_columns, table)
    if mode:
        mode = mode.strip().lower()
        if mode not in DWD_MODES:
            raise ValueError(f"illegal table_mode: {mode}")
    rows = list_dwd_tables(db, instance, schema, table=table)
    if table and not mode:
        # 单表未指定 mode 时默认 hi，与历史行为保持一致。
        mode = "hi"
    if mode:
        rows = [r for r in rows if r.table_mode == mode]
    items: list[dict[str, Any]] = []
    for row in rows:
        exists = False
        name = dwd_warehouse_table_name(instance, schema, row.src_table, row.table_mode)
        items.append(
            {
                "layer": "dwd",
                "table_mode": row.table_mode,
                "src_instance": instance,
                "src_schema": schema,
                "src_table": row.src_table,
                "warehouse_db": require_ident(row.business_db, "business_db"),
                "warehouse_table": name,
                "exists": exists,
                "enabled": bool(row.enabled),
                "columns": (
                    _columns_from_target(row.target_columns_json)
                    if want_cols and exists
                    else []
                ),
            }
        )
    return items


def _uc_columns(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for n, row in enumerate(rows):
        name = row.get("col_name") or row.get("column_name") or row.get("name")
        if not name or str(name).startswith("#"):
            continue
        type_raw = str(row.get("data_type") or row.get("type") or "")
        items.append(
            {
                "name": name,
                "type": type_raw,
                "type_normalized": normalize_sr_type(type_raw),
                "data_type": type_raw,
                "nullable": True,
                "default": None,
                "ordinal": n + 1,
                "comment": row.get("comment") or "",
                "column_key": "",
                "extra": "",
            }
        )
    return items


def _overlay_unity_catalog(items: list[dict[str, Any]], *, want_cols: bool) -> list[dict[str, Any]]:
    """用 Databricks Unity Catalog 覆盖 exists / columns。未配置返回 503。"""
    from app.services.databricks_client import describe_table, require_warehouse, table_exists

    require_warehouse()
    catalog = get_settings().databricks_catalog
    for item in items:
        schema_name = item.get("warehouse_db") or get_settings().databricks_ods_schema
        table_name = item.get("warehouse_table")
        exists = bool(table_name) and table_exists(catalog, schema_name, table_name)
        item["exists"] = exists
        item["modeled"] = exists
        if want_cols and exists:
            item["columns"] = _uc_columns(describe_table(catalog, schema_name, table_name))
        else:
            item["columns"] = []
    return items


def warehouse_latest(
    layer: str,
    instance: str,
    schema: str,
    table: str | None = None,
    *,
    mode: str | None = None,
    include_columns: bool | None = None,
    db: Session,
) -> list[dict[str, Any]]:
    """仓内 latest：控制面列出已接入表，建模与列来自 Databricks Unity Catalog。"""
    want_cols = _want_columns(include_columns, table)
    if layer == "dwd":
        items = dwd_latest(
            instance, schema, table, mode=mode, include_columns=want_cols, db=db
        )
        from app.services.schema_metadata_query import attach_success

        items = attach_success(
            db, items, layer, instance, schema, include_columns=want_cols
        )
        return _overlay_unity_catalog(items, want_cols=want_cols)
    if layer not in ("stg", "ods"):
        raise ValueError(f"illegal layer: {layer}")
    require_ident(instance, "instance")
    require_ident(schema, "schema")
    sr_db = require_ident(get_settings().starrocks_db, "starrocks_db")
    if layer == "stg":
        if not table:
            return []
        require_ident(table, "table")
        return [
            {
                "layer": "stg",
                "src_instance": instance,
                "src_schema": schema,
                "src_table": table,
                "warehouse_db": sr_db,
                "warehouse_table": warehouse_table_name("stg", instance, schema, table),
                "exists": False,
                "columns": [],
                "struct_fields": [],
            }
        ]
    rows = _list_ods_tables(db, instance, schema, table=table)
    items: list[dict[str, Any]] = []
    for row in rows:
        name = warehouse_table_name("ods", instance, schema, row.table_name)
        items.append(
            {
                "layer": "ods",
                "src_instance": instance,
                "src_schema": schema,
                "src_table": row.table_name,
                "warehouse_db": sr_db,
                "warehouse_table": name,
                "exists": False,
                "enabled": bool(row.enabled),
                "columns": [],
            }
        )
    from app.services.schema_metadata_query import attach_success

    items = attach_success(db, items, "ods", instance, schema, include_columns=want_cols)
    return _overlay_unity_catalog(items, want_cols=want_cols)


def warehouse_history(
    layer: WarehouseLayer,
    instance: str,
    schema: str,
    table: str | None = None,
    *,
    evolved_only: bool = True,
    from_ts: datetime | None = None,
    to_ts: datetime | None = None,
    limit: int = 100,
    offset: int = 0,
    db: Session | None = None,
) -> tuple[int, list[dict[str, Any]]]:
    from app.services.schema_metadata_query import warehouse_history as metadata_history
    kwargs = dict(evolved_only=evolved_only, from_ts=from_ts, to_ts=to_ts, limit=limit, offset=offset)
    if db is not None:
        return metadata_history(db, layer, instance, schema, table, **kwargs)
    from app.db import session_factory
    with session_factory()() as owned_db:
        return metadata_history(owned_db, layer, instance, schema, table, **kwargs)
