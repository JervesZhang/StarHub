from __future__ import annotations

from typing import Any, Iterator, Sequence

from app.config import get_settings

_DEFAULT_CONNECT_TIMEOUT = 15
_DEFAULT_READ_TIMEOUT = 60
_DEFAULT_WRITE_TIMEOUT = 60
_DEFAULT_BATCH_SIZE = 500


class StarRocksNotConfigured(RuntimeError):
    pass


class StarRocksQueryError(RuntimeError):
    pass


def enabled() -> bool:
    return bool(get_settings().starrocks_host)


def readiness_sync_enabled() -> bool:
    """就绪副本写入与 Schema 查询分开：未建 ods_cdc_partition_readiness 时不要开。"""
    return enabled() and get_settings().starrocks_sync_readiness


def require_enabled() -> None:
    if not enabled():
        raise StarRocksNotConfigured("STARROCKS_HOST is not configured")


def connect(
    *,
    connect_timeout: int = _DEFAULT_CONNECT_TIMEOUT,
    read_timeout: int = _DEFAULT_READ_TIMEOUT,
    write_timeout: int = _DEFAULT_WRITE_TIMEOUT,
):
    import pymysql

    require_enabled()
    s = get_settings()
    return pymysql.connect(
        host=s.starrocks_host,
        port=s.starrocks_port,
        user=s.starrocks_user,
        password=s.starrocks_password,
        database=s.starrocks_db,
        charset="utf8mb4",
        autocommit=True,
        connect_timeout=connect_timeout,
        read_timeout=read_timeout,
        write_timeout=write_timeout,
        init_command="SET time_zone = '+00:00'",
    )


def fetchall(sql: str, args: Sequence[Any] | None = None) -> list[dict[str, Any]]:
    rows = fetchall_many([(sql, args)])
    return rows[0]


def fetchall_many(
    queries: Sequence[tuple[str, Sequence[Any] | None]],
) -> list[list[dict[str, Any]]]:
    if not queries:
        return []
    import pymysql

    try:
        with connect() as conn:
            with conn.cursor(pymysql.cursors.DictCursor) as cur:
                out: list[list[dict[str, Any]]] = []
                for sql, args in queries:
                    cur.execute(sql, args)
                    out.append(list(cur.fetchall()))
                return out
    except StarRocksNotConfigured:
        raise
    except Exception as exc:
        raise StarRocksQueryError(str(exc)) from exc


def iter_batches(
    sql: str,
    args: Sequence[Any] | None = None,
    *,
    batch_size: int = _DEFAULT_BATCH_SIZE,
    read_timeout: int = 300,
) -> Iterator[list[dict[str, Any]]]:
    """Yield LIMIT/OFFSET pages for an already-ordered SELECT.

    Caller must supply a stable ORDER BY. Each page uses a dedicated connection
    with a longer read timeout so large metadata exports do not hit the default
    60s query ceiling.
    """
    if type(batch_size) is not int or batch_size < 1:
        raise ValueError("batch_size must be a positive int")
    import pymysql

    offset = 0
    base_args = list(args or ())
    try:
        while True:
            page_sql = f"{sql} LIMIT %s OFFSET %s"
            page_args = [*base_args, batch_size, offset]
            with connect(read_timeout=read_timeout) as conn:
                with conn.cursor(pymysql.cursors.DictCursor) as cur:
                    cur.execute(page_sql, page_args)
                    rows = list(cur.fetchall())
            if not rows:
                break
            yield rows
            if len(rows) < batch_size:
                break
            offset += batch_size
    except StarRocksNotConfigured:
        raise
    except Exception as exc:
        raise StarRocksQueryError(str(exc)) from exc


def executemany(sql: str, seq_of_params: Sequence[Sequence[Any]]) -> None:
    if not seq_of_params:
        return
    try:
        with connect() as conn:
            with conn.cursor() as cur:
                cur.executemany(sql, list(seq_of_params))
    except StarRocksNotConfigured:
        raise
    except Exception as exc:
        raise StarRocksQueryError(str(exc)) from exc
