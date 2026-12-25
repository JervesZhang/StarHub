from __future__ import annotations

import logging

from fastapi import HTTPException
from sqlalchemy.exc import IntegrityError, TimeoutError as SqlAlchemyTimeoutError

from app.connect_client import ConnectError
from app.crypto import CredentialDecryptError
from app.exceptions import (
    AirflowError,
    ConflictError,
    DatabricksError,
    DataphinError,
    DependencyNotConfigured,
    DownstreamRefError,
    ErpNotConfiguredError,
    ErpRateLimitedError,
    ErpUnauthorizedError,
    ErpUserInfoRequestError,
    ErpUserNotFoundError,
    KafkaTopicError,
    S3Error,
    SourceMysqlError,
    TokenExpiredError,
    TokenInvalidError,
)
from app.services.starrocks import StarRocksNotConfigured, StarRocksQueryError

LOG = logging.getLogger("cdc-manager.http")

# Connect 4xx / 503 按上游语义透传；其余 5xx 收成 502，避免把 Connect 自身 500 当成本服务故障。
_CONNECT_PASSTHROUGH = frozenset({400, 401, 403, 404, 409, 422, 503})


def exc_detail(exc: BaseException) -> str:
    if isinstance(exc, KeyError):
        if not exc.args:
            return "not found"
        arg = exc.args[0]
        return arg if isinstance(arg, str) else str(arg)
    return str(exc)


def _is_timeout(exc: BaseException) -> bool:
    cur: BaseException | None = exc
    for _ in range(6):
        if cur is None:
            return False
        if isinstance(cur, TimeoutError):
            return True
        name = type(cur).__name__.lower()
        if "timeout" in name:
            return True
        if "timed out" in str(cur).lower():
            return True
        nxt = cur.__cause__ or cur.__context__
        cur = None if nxt is cur else nxt
    return False


def _connect_http_status(exc: ConnectError) -> int:
    code = exc.status_code
    if code in _CONNECT_PASSTHROUGH:
        return code
    if code is not None and 400 <= code < 500:
        return code
    if code == 504 or _is_timeout(exc):
        return 504
    return 502


def _upstream_status(exc: Exception) -> int:
    """Kafka / 源 MySQL / StarRocks：超时 504，依赖未就绪 503，否则 502。"""
    if _is_timeout(exc):
        return 504
    detail = exc_detail(exc).lower()
    if isinstance(exc, KafkaTopicError) and (
        "kafka_bootstrap_empty" in detail or "confluent_kafka_not_installed" in detail
    ):
        return 503
    return 502


def http_from_exc(exc: Exception) -> HTTPException:
    """
    400 参数错误；404 不存在；409 冲突（含下游引用）；
    500 本服务未预期异常；502 上游失败；503 依赖未配置；504 上游超时。
    """
    if isinstance(exc, HTTPException):
        return exc
    if isinstance(exc, (TokenExpiredError, TokenInvalidError, ErpUnauthorizedError)):
        return HTTPException(status_code=401, detail=exc_detail(exc))
    if isinstance(exc, ErpUserNotFoundError):
        return HTTPException(status_code=403, detail=exc_detail(exc))
    if isinstance(exc, ErpRateLimitedError):
        return HTTPException(status_code=429, detail=exc_detail(exc))
    if isinstance(exc, ErpNotConfiguredError):
        return HTTPException(status_code=503, detail=exc_detail(exc))
    if isinstance(exc, ErpUserInfoRequestError):
        code = 504 if _is_timeout(exc) else 502
        LOG.warning("erp upstream %s: %s", code, exc)
        return HTTPException(status_code=code, detail=exc_detail(exc))
    if isinstance(exc, (StarRocksNotConfigured, DependencyNotConfigured)):
        return HTTPException(status_code=503, detail=exc_detail(exc))
    if isinstance(exc, (AirflowError, S3Error, DatabricksError)):
        code = _upstream_status(exc)
        LOG.warning("upstream %s: %s", code, exc)
        return HTTPException(status_code=code, detail=exc_detail(exc))
    if isinstance(exc, ConnectError):
        return HTTPException(status_code=_connect_http_status(exc), detail=exc_detail(exc))
    if isinstance(exc, DataphinError):
        detail = exc_detail(exc).lower()
        code = 503 if "not configured" in detail or "not installed" in detail else _upstream_status(exc)
        LOG.warning("dataphin upstream %s: %s", code, exc)
        return HTTPException(status_code=code, detail=exc_detail(exc))
    if isinstance(exc, (StarRocksQueryError, SourceMysqlError, KafkaTopicError)):
        code = _upstream_status(exc)
        LOG.warning("upstream %s: %s", code, exc)
        return HTTPException(status_code=code, detail=exc_detail(exc))
    if isinstance(exc, SqlAlchemyTimeoutError):
        LOG.warning("database connection pool exhausted: %s", exc)
        return HTTPException(status_code=503, detail="database connection pool exhausted")
    if isinstance(exc, TimeoutError):
        return HTTPException(status_code=504, detail=exc_detail(exc) or "upstream timeout")
    if isinstance(exc, IntegrityError):
        return HTTPException(status_code=409, detail="duplicate or constraint violation")
    if isinstance(exc, CredentialDecryptError):
        return HTTPException(status_code=503, detail=exc_detail(exc))
    if isinstance(exc, FileNotFoundError):
        LOG.error("file not found: %s", exc, exc_info=exc)
        return HTTPException(status_code=500, detail="internal error")
    if isinstance(exc, DownstreamRefError):
        return HTTPException(
            status_code=409,
            detail={
                "code": exc.code,
                "message": exc_detail(exc),
                "refs": exc.refs,
            },
        )
    if isinstance(exc, ConflictError):
        return HTTPException(status_code=409, detail=exc_detail(exc))
    if isinstance(exc, KeyError):
        return HTTPException(status_code=404, detail=exc_detail(exc))
    if isinstance(exc, ValueError):
        return HTTPException(status_code=400, detail=exc_detail(exc))
    LOG.error("unmapped error: %s", exc, exc_info=exc)
    return HTTPException(status_code=500, detail="internal error")
