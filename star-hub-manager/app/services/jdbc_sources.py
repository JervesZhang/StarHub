"""各数据中心 StarRocks 公共数仓。按 region 至多一条，到库级别。密码只写不读。"""

from __future__ import annotations

import re
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.auth import current_operator
from app.config import get_settings
from app.services.audit import audited, component_details, sql_summary
from app.exceptions import ConflictError, DownstreamRefError, SourceMysqlError
from app.models import HubJdbcSource, HubJob
from app.serialize import dt_iso
from app.soft_delete import is_alive, mark_deleted, not_deleted
from app.tz import now_utc_naive
from app.validate import require_ident

ENGINE = "starrocks"
MASK = "***"
_SELECT_ONLY = re.compile(r"^\s*select\b", re.IGNORECASE)
_FORBIDDEN = re.compile(
    r"\b(insert|update|delete|drop|alter|truncate|create|grant|revoke|replace)\b",
    re.IGNORECASE,
)
_FROM_JOIN = re.compile(
    r"\b(?:from|join)\s+`?([A-Za-z0-9_]+)`?(?:\s*\.\s*`?([A-Za-z0-9_]+)`?)?",
    re.IGNORECASE,
)


def _execute(cursor, sql, parameters=()):
    component_details(**sql_summary(sql))
    return cursor.execute(sql, parameters)


def source_out(row: HubJdbcSource, job_count: int = 0) -> dict[str, Any]:
    return {
        "region": row.region or row.name,
        "engine": row.engine or ENGINE,
        "host": row.host or "",
        "port": int(row.port or 9030),
        "database": row.database_name,
        "user": row.db_user,
        "password": MASK,
        "job_count": job_count,
        "created_at": dt_iso(row.created_at),
        "updated_at": dt_iso(row.updated_at),
        "created_by": row.created_by,
        "updated_by": row.updated_by,
    }


def get_source(db: Session, region: str) -> HubJdbcSource:
    region = require_ident(region, "region")
    row = db.scalar(
        select(HubJdbcSource).where(
            HubJdbcSource.region == region, not_deleted(HubJdbcSource)
        )
    )
    if not is_alive(row):
        row = db.scalar(
            select(HubJdbcSource).where(
                HubJdbcSource.name == region, not_deleted(HubJdbcSource)
            )
        )
    if not is_alive(row):
        raise KeyError(f"jdbc source not found: {region}")
    return row


def list_sources(db: Session) -> list[dict[str, Any]]:
    counts = dict(
        db.execute(
            select(HubJob.source_ref, func.count())
            .where(HubJob.ingest_type == "jdbc", HubJob.enabled == 1, not_deleted(HubJob))
            .group_by(HubJob.source_ref)
        ).all()
    )
    rows = db.scalars(
        select(HubJdbcSource).where(not_deleted(HubJdbcSource)).order_by(HubJdbcSource.region)
    ).all()
    return [source_out(r, int(counts.get(r.region or r.name, 0))) for r in rows]


def create_source_row(db: Session, body: dict[str, Any]) -> dict[str, Any]:
    region = require_ident(body.get("region") or body.get("name"), "region")
    existing = db.scalar(select(HubJdbcSource).where(HubJdbcSource.region == region))
    if is_alive(existing):
        raise ConflictError(f"jdbc source already exists: {region}")
    host = (body.get("host") or "").strip()
    database = (body.get("database") or "").strip()
    user = (body.get("user") or "").strip()
    password = body.get("password") or ""
    if not host or not database or not user or not password or password == MASK:
        raise ValueError("host, database, user and password required")
    port = int(body.get("port") or 9030)
    now = now_utc_naive()
    row = existing or HubJdbcSource(name=region, region=region, created_at=now)
    row.name = region
    row.region = region
    row.engine = ENGINE
    row.host = host
    row.port = port
    row.instance_name = region
    row.database_name = database
    row.db_user = user
    row.db_password = password
    row.created_by = row.created_by or current_operator()
    row.updated_by = current_operator()
    row.updated_at = now
    row.deleted_at = None
    if existing is None:
        db.add(row)
    db.flush()
    return source_out(row)


def update_source_row(db: Session, region: str, body: dict[str, Any]) -> dict[str, Any]:
    row = get_source(db, region)
    if body.get("host"):
        row.host = str(body["host"]).strip()
    if body.get("port") is not None:
        row.port = int(body["port"])
    if body.get("database"):
        row.database_name = str(body["database"]).strip()
    if body.get("user"):
        row.db_user = str(body["user"]).strip()
    password = body.get("password")
    if password and password != MASK:
        row.db_password = password
    row.engine = ENGINE
    row.updated_by = current_operator()
    row.updated_at = now_utc_naive()
    db.flush()
    return source_out(row)


def delete_source_row(db: Session, region: str) -> None:
    row = get_source(db, region)
    refs = db.scalars(
        select(HubJob).where(
            HubJob.ingest_type == "jdbc",
            HubJob.source_ref == (row.region or row.name),
            HubJob.enabled == 1,
            not_deleted(HubJob),
        )
    ).all()
    if refs:
        raise DownstreamRefError(
            f"jdbc source {region} is referenced by enabled jobs",
            refs=[{"type": "job", "id": j.job_id} for j in refs],
        )
    mark_deleted(row, now_utc_naive())


def _connect(db: Session, region: str):
    import pymysql

    src = get_source(db, region)
    component_details(datasource=region, host=src.host, port=src.port,
                      database=src.database_name, principal=src.db_user)
    try:
        return pymysql.connect(
            host=src.host,
            port=int(src.port or 9030),
            user=src.db_user,
            password=src.db_password,
            database=src.database_name,
            charset="utf8mb4",
            connect_timeout=10,
            read_timeout=30,
            cursorclass=pymysql.cursors.DictCursor,
        )
    except Exception as exc:
        raise SourceMysqlError(f"公共数仓不可达: {exc}") from exc


@audited("jdbc", "probe_source")
def probe_source(db: Session, region: str) -> dict[str, Any]:
    conn = _connect(db, region)
    try:
        with conn.cursor() as cur:
            _execute(cur, "SELECT 1 AS ok")
            cur.fetchone()
    finally:
        conn.close()
    return {"ok": True}


@audited("jdbc", "list_tables")
def list_tables(db: Session, region: str, schema: str | None = None) -> list[dict[str, Any]]:
    src = get_source(db, region)
    schema = require_ident(schema or src.database_name, "schema")
    component_details(database=schema)
    if schema != src.database_name:
        raise ValueError("schema must equal the configured public warehouse database")
    conn = _connect(db, region)
    try:
        with conn.cursor() as cur:
            _execute(cur,
                "SELECT TABLE_NAME AS table_name, TABLE_COMMENT AS table_comment "
                "FROM information_schema.tables "
                "WHERE table_schema=%s AND table_type='BASE TABLE' "
                "ORDER BY TABLE_NAME",
                (schema,),
            )
            return list(cur.fetchall())
    finally:
        conn.close()


def _replace_window_macros(sql: str) -> str:
    """校验 / 解析前把窗口宏换成字面量，避免源库无法执行。"""
    return (
        sql.replace("{{ window_start }}", "1970-01-01 00:00:00")
        .replace("{{ window_end }}", "1970-01-01 01:00:00")
        .replace("{{window_start}}", "1970-01-01 00:00:00")
        .replace("{{window_end}}", "1970-01-01 01:00:00")
    )


def _column_out(name: str, type_name: str, *, nullable: bool = True, comment: str = "", expr: bool = False) -> dict[str, Any]:
    return {
        "name": name,
        "type": type_name,
        "src_name": name,
        "src_type": type_name,
        "out_name": name,
        "out_type": type_name,
        "nullable": nullable,
        "comment": comment,
        "expr": expr,
    }


def _sql_column_type(description: tuple) -> str:
    """MySQL DB-API type codes are not valid registered warehouse type names."""
    from pymysql.constants import FIELD_TYPE as F
    code = description[1]
    names = {F.TINY: "INT", F.SHORT: "INT", F.LONG: "INT", F.INT24: "INT", F.LONGLONG: "BIGINT",
             F.FLOAT: "FLOAT", F.DOUBLE: "DOUBLE", F.TIMESTAMP: "TIMESTAMP", F.DATETIME: "TIMESTAMP",
             F.DATE: "DATE", F.NEWDATE: "DATE", F.YEAR: "INT", F.VARCHAR: "STRING", F.VAR_STRING: "STRING",
             F.STRING: "STRING", F.JSON: "STRING", F.ENUM: "STRING", F.SET: "STRING"}
    if code in (F.DECIMAL, F.NEWDECIMAL):
        scale = description[5]
        if type(scale) is not int or not 0 <= scale <= 38:
            raise ValueError("SQL decimal scale is outside the supported warehouse contract")
        # DB-API precision can be display width; preserve scale and allow exact safe widening.
        return f"DECIMAL(38,{scale})"
    if code not in names:
        raise ValueError(f"SQL output type requires an explicit supported cast: {code}")
    return names[code]


def _require_select(sql: str) -> str:
    text = (sql or "").strip().rstrip(";")
    if not text:
        raise ValueError("sql required")
    if ";" in text:
        raise ValueError("multiple statements are not allowed")
    if not _SELECT_ONLY.match(text):
        raise ValueError("sql must start with SELECT")
    if _FORBIDDEN.search(text):
        raise ValueError("sql contains forbidden statement")
    return text


def _assert_single_database(sql: str, database: str) -> None:
    """SQL 只能访问当前所选 region 已配置库，禁止跨库。"""
    for match in _FROM_JOIN.finditer(sql):
        first, second = match.group(1), match.group(2)
        if second and first.lower() != database.lower():
            raise ValueError("SQL 禁止跨库关联查询")


@audited("jdbc", "validate_sql")
def validate_sql(db: Session, region: str, body: dict[str, Any]) -> dict[str, Any]:
    src = get_source(db, region)
    if body.get("sql"):
        sql = _require_select(str(body["sql"]))
        _assert_single_database(sql, src.database_name)
        sql = _replace_window_macros(sql)
        wrapped = f"SELECT * FROM ({sql}) AS starhub_validate WHERE 1=0"
    else:
        schema = require_ident(body.get("schema") or src.database_name, "schema")
        if schema != src.database_name:
            raise ValueError("schema must equal the configured public warehouse database")
        table = require_ident(body.get("table"), "table")
        where = (body.get("where") or "").strip()
        wrapped = f"SELECT * FROM `{schema}`.`{table}` WHERE 1=0"
        if where:
            if ";" in where or _FORBIDDEN.search(where):
                raise ValueError("where clause is invalid")
            wrapped = f"SELECT * FROM `{schema}`.`{table}` WHERE ({where}) AND 1=0"
    conn = _connect(db, region)
    component_details(table=body.get("table"), database=src.database_name)
    try:
        with conn.cursor() as cur:
            _execute(cur, wrapped)
            cur.fetchall()
    except Exception as exc:
        raise ValueError(f"sql validate failed: {exc}") from exc
    finally:
        conn.close()
    return {"ok": True}


@audited("jdbc", "describe_source")
def describe_source(db: Session, region: str, body: dict[str, Any]) -> dict[str, Any]:
    src = get_source(db, region)
    conn = _connect(db, region)
    component_details(table=body.get("table"), database=src.database_name)
    try:
        with conn.cursor() as cur:
            if body.get("sql"):
                sql = _require_select(str(body["sql"]))
                _assert_single_database(sql, src.database_name)
                sql = _replace_window_macros(sql)
                _execute(cur, f"SELECT * FROM ({sql}) AS starhub_desc WHERE 1=0")
                cols_meta = cur.description or []
                columns = [_column_out(str(c[0]), _sql_column_type(c), nullable=c[6] is not False, expr=False) for c in cols_meta]
                return {"columns": columns, "primary_keys": []}
            schema = require_ident(body.get("schema") or src.database_name, "schema")
            if schema != src.database_name:
                raise ValueError("schema must equal the configured public warehouse database")
            table = require_ident(body.get("table"), "table")
            _execute(cur,
                "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_COMMENT, COLUMN_KEY "
                "FROM information_schema.columns "
                "WHERE table_schema=%s AND table_name=%s ORDER BY ORDINAL_POSITION",
                (schema, table),
            )
            rows = list(cur.fetchall())
            selected = body.get("columns")
            columns = []
            pks = []
            for r in rows:
                if selected and r["COLUMN_NAME"] not in selected:
                    continue
                columns.append(
                    _column_out(
                        r["COLUMN_NAME"],
                        r["COLUMN_TYPE"],
                        nullable=r["IS_NULLABLE"] == "YES",
                        comment=r["COLUMN_COMMENT"] or "",
                    )
                )
                if r["COLUMN_KEY"] == "PRI":
                    pks.append(r["COLUMN_NAME"])
            return {"columns": columns, "primary_keys": pks}
    finally:
        conn.close()


def require_remote_region(region: str) -> str:
    """湖仓同步不可选本区 region。"""
    current = (get_settings().starhub_region or "").strip()
    if current and region == current:
        raise ValueError("湖仓同步不可选择当前数据中心公共数仓")
    return region
