"""JDBC 实例与数据源。密码只写不读。"""

from __future__ import annotations

import re
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.auth import current_operator
from app.exceptions import ConflictError, DownstreamRefError, SourceMysqlError
from app.models import HubJdbcInstance, HubJdbcSource, HubJob
from app.serialize import dt_iso
from app.soft_delete import is_alive, mark_deleted, not_deleted
from app.tz import now_utc_naive
from app.validate import require_ident

ENGINES = frozenset({"mysql", "starrocks"})
MASK = "***"
_SELECT_ONLY = re.compile(r"^\s*select\b", re.IGNORECASE)
_FORBIDDEN = re.compile(
    r"\b(insert|update|delete|drop|alter|truncate|create|grant|revoke|replace)\b",
    re.IGNORECASE,
)


def instance_out(row: HubJdbcInstance, source_count: int = 0) -> dict[str, Any]:
    return {
        "name": row.name,
        "engine": row.engine,
        "host": row.host,
        "port": row.port,
        "source_count": source_count,
        "created_at": dt_iso(row.created_at),
        "updated_at": dt_iso(row.updated_at),
        "created_by": row.created_by,
        "updated_by": row.updated_by,
    }


def source_out(row: HubJdbcSource, inst: HubJdbcInstance | None, job_count: int = 0) -> dict[str, Any]:
    host = inst.host if inst else ""
    port = inst.port if inst else 0
    engine = inst.engine if inst else ""
    return {
        "name": row.name,
        "instance": row.instance_name,
        "engine": engine,
        "database": row.database_name,
        "user": row.db_user,
        "password": MASK,
        "host": host,
        "port": port,
        "job_count": job_count,
        "created_at": dt_iso(row.created_at),
        "updated_at": dt_iso(row.updated_at),
        "created_by": row.created_by,
        "updated_by": row.updated_by,
    }


def get_instance(db: Session, name: str) -> HubJdbcInstance:
    name = require_ident(name, "jdbc_instance")
    row = db.scalar(
        select(HubJdbcInstance).where(
            HubJdbcInstance.name == name, not_deleted(HubJdbcInstance)
        )
    )
    if not is_alive(row):
        raise KeyError(f"jdbc instance not found: {name}")
    return row


def get_source(db: Session, name: str) -> HubJdbcSource:
    name = require_ident(name, "jdbc_source")
    row = db.scalar(
        select(HubJdbcSource).where(
            HubJdbcSource.name == name, not_deleted(HubJdbcSource)
        )
    )
    if not is_alive(row):
        raise KeyError(f"jdbc source not found: {name}")
    return row


def list_instances(db: Session) -> list[dict[str, Any]]:
    counts = dict(
        db.execute(
            select(HubJdbcSource.instance_name, func.count())
            .where(not_deleted(HubJdbcSource))
            .group_by(HubJdbcSource.instance_name)
        ).all()
    )
    rows = db.scalars(
        select(HubJdbcInstance)
        .where(not_deleted(HubJdbcInstance))
        .order_by(HubJdbcInstance.name)
    ).all()
    return [instance_out(r, int(counts.get(r.name, 0))) for r in rows]


def create_instance(db: Session, body: dict[str, Any]) -> dict[str, Any]:
    name = require_ident(body.get("name"), "name")
    if is_alive(db.scalar(select(HubJdbcInstance).where(HubJdbcInstance.name == name))):
        raise ConflictError(f"jdbc instance already exists: {name}")
    engine = (body.get("engine") or "").strip().lower()
    if engine not in ENGINES:
        raise ValueError("engine must be mysql or starrocks")
    host = (body.get("host") or "").strip()
    if not host:
        raise ValueError("host required")
    port = int(body.get("port") or (9030 if engine == "starrocks" else 3306))
    now = now_utc_naive()
    row = HubJdbcInstance(
        name=name,
        engine=engine,
        host=host,
        port=port,
        created_by=current_operator(),
        updated_by=current_operator(),
        created_at=now,
        updated_at=now,
    )
    db.add(row)
    db.flush()
    return instance_out(row)


def update_instance(db: Session, name: str, body: dict[str, Any]) -> dict[str, Any]:
    row = get_instance(db, name)
    if body.get("engine"):
        engine = str(body["engine"]).strip().lower()
        if engine not in ENGINES:
            raise ValueError("engine must be mysql or starrocks")
        row.engine = engine
    if body.get("host"):
        row.host = str(body["host"]).strip()
    if body.get("port") is not None:
        row.port = int(body["port"])
    row.updated_by = current_operator()
    row.updated_at = now_utc_naive()
    db.flush()
    return instance_out(row)


def delete_instance(db: Session, name: str) -> None:
    row = get_instance(db, name)
    n = db.scalar(
        select(func.count()).select_from(HubJdbcSource).where(
            HubJdbcSource.instance_name == name, not_deleted(HubJdbcSource)
        )
    )
    if n:
        raise DownstreamRefError(
            f"jdbc instance {name} still has sources",
            refs=[{"type": "jdbc_instance", "id": name}],
        )
    mark_deleted(row, now_utc_naive())


def list_sources(db: Session) -> list[dict[str, Any]]:
    insts = {
        r.name: r
        for r in db.scalars(
            select(HubJdbcInstance).where(not_deleted(HubJdbcInstance))
        ).all()
    }
    counts = dict(
        db.execute(
            select(HubJob.source_ref, func.count())
            .where(HubJob.ingest_type == "jdbc", HubJob.enabled == 1, not_deleted(HubJob))
            .group_by(HubJob.source_ref)
        ).all()
    )
    rows = db.scalars(
        select(HubJdbcSource).where(not_deleted(HubJdbcSource)).order_by(HubJdbcSource.name)
    ).all()
    return [source_out(r, insts.get(r.instance_name), int(counts.get(r.name, 0))) for r in rows]


def create_source_row(db: Session, body: dict[str, Any]) -> dict[str, Any]:
    name = require_ident(body.get("name"), "name")
    if is_alive(db.scalar(select(HubJdbcSource).where(HubJdbcSource.name == name))):
        raise ConflictError(f"jdbc source already exists: {name}")
    inst = get_instance(db, body.get("instance") or "")
    database = (body.get("database") or "").strip()
    user = (body.get("user") or "").strip()
    password = body.get("password") or ""
    if not database or not user or not password or password == MASK:
        raise ValueError("database, user and password required")
    now = now_utc_naive()
    row = HubJdbcSource(
        name=name,
        instance_name=inst.name,
        database_name=database,
        db_user=user,
        db_password=password,
        created_by=current_operator(),
        updated_by=current_operator(),
        created_at=now,
        updated_at=now,
    )
    db.add(row)
    db.flush()
    return source_out(row, inst)


def update_source_row(db: Session, name: str, body: dict[str, Any]) -> dict[str, Any]:
    row = get_source(db, name)
    inst = get_instance(db, body.get("instance") or row.instance_name)
    row.instance_name = inst.name
    if body.get("database"):
        row.database_name = str(body["database"]).strip()
    if body.get("user"):
        row.db_user = str(body["user"]).strip()
    password = body.get("password")
    if password and password != MASK:
        row.db_password = password
    row.updated_by = current_operator()
    row.updated_at = now_utc_naive()
    db.flush()
    return source_out(row, inst)


def delete_source_row(db: Session, name: str) -> None:
    row = get_source(db, name)
    refs = db.scalars(
        select(HubJob).where(
            HubJob.ingest_type == "jdbc",
            HubJob.source_ref == name,
            HubJob.enabled == 1,
            not_deleted(HubJob),
        )
    ).all()
    if refs:
        raise DownstreamRefError(
            f"jdbc source {name} is referenced by enabled jobs",
            refs=[{"type": "job", "id": j.job_id} for j in refs],
        )
    mark_deleted(row, now_utc_naive())


def _connect(db: Session, name: str):
    import pymysql

    src = get_source(db, name)
    inst = get_instance(db, src.instance_name)
    try:
        return pymysql.connect(
            host=inst.host,
            port=inst.port,
            user=src.db_user,
            password=src.db_password,
            database=src.database_name,
            charset="utf8mb4",
            connect_timeout=10,
            read_timeout=30,
            cursorclass=pymysql.cursors.DictCursor,
        )
    except Exception as exc:
        raise SourceMysqlError(f"JDBC source unreachable: {exc}") from exc


def probe_source(db: Session, name: str) -> dict[str, Any]:
    conn = _connect(db, name)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 AS ok")
            cur.fetchone()
    finally:
        conn.close()
    return {"ok": True}


def list_tables(db: Session, name: str, schema: str) -> list[dict[str, Any]]:
    schema = require_ident(schema, "schema")
    conn = _connect(db, name)
    try:
        with conn.cursor() as cur:
            cur.execute(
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


def validate_sql(db: Session, name: str, body: dict[str, Any]) -> dict[str, Any]:
    if body.get("sql"):
        sql = _replace_window_macros(_require_select(str(body["sql"])))
        wrapped = f"SELECT * FROM ({sql}) AS starhub_validate WHERE 1=0"
    else:
        schema = require_ident(body.get("schema"), "schema")
        table = require_ident(body.get("table"), "table")
        where = (body.get("where") or "").strip()
        wrapped = f"SELECT * FROM `{schema}`.`{table}` WHERE 1=0"
        if where:
            if ";" in where or _FORBIDDEN.search(where):
                raise ValueError("where clause is invalid")
            wrapped = f"SELECT * FROM `{schema}`.`{table}` WHERE ({where}) AND 1=0"
    conn = _connect(db, name)
    try:
        with conn.cursor() as cur:
            cur.execute(wrapped)
            cur.fetchall()
    except Exception as exc:
        raise ValueError(f"sql validate failed: {exc}") from exc
    finally:
        conn.close()
    return {"ok": True}


def describe_source(db: Session, name: str, body: dict[str, Any]) -> dict[str, Any]:
    conn = _connect(db, name)
    try:
        with conn.cursor() as cur:
            if body.get("sql"):
                sql = _replace_window_macros(_require_select(str(body["sql"])))
                cur.execute(f"SELECT * FROM ({sql}) AS starhub_desc WHERE 1=0")
                cols_meta = cur.description or []
                columns = [_column_out(str(c[0]), str(c[1]), expr=False) for c in cols_meta]
                return {"columns": columns, "primary_keys": []}
            schema = require_ident(body.get("schema"), "schema")
            table = require_ident(body.get("table"), "table")
            cur.execute(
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
