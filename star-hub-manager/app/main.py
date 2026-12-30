from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from sqlalchemy.exc import TimeoutError as SqlAlchemyTimeoutError

from app.auth import ensure_bootstrap_user, require_user
from app.audit_middleware import AuditMiddleware
from app.config import get_settings
from app.logging_setup import setup_logging
from app.connect_client import ConnectError, close_client
from app.db import session_factory
from app.exceptions import (
    ConflictError,
    DownstreamRefError,
    ErpNotConfiguredError,
    ErpRateLimitedError,
    ErpUnauthorizedError,
    ErpUserInfoRequestError,
    ErpUserNotFoundError,
    KafkaTopicError,
    TokenExpiredError,
    TokenInvalidError,
)
from app.http_errors import http_from_exc
from app.routers.alerts import router as alerts_router
from app.routers.approvals import router as approvals_router
from app.routers.audit import router as audit_router
from app.routers.load_reports import router as load_reports_router
from app.routers.auth import router as auth_router
from app.routers.connectors import router as connectors_router
from app.routers.instances import router as instances_router
from app.routers.permissions import router as permissions_router
from app.routers.roles import router as roles_router
from app.routers.schema import router as schema_router
from app.routers.status import router as status_router
from app.crypto import CredentialDecryptError
from app.routers.templates import router as templates_router
from app.routers.users import router as users_router
from app.services.approvals import recover_stale_approval_executions
from app.tz import partition_tz_name, require_partition_tz
from app.services.binlog_progress import collect_binlog_offsets
from app.services.cache import cache
from app.services.init_connector import monitor_init_connectors
from app.services.monitor import refresh_all
from app.services.offsets import (
    cleanup_offset_history,
    collect_offsets,
)
from app.services.schema_readiness import evaluate_schema_hour
from app.services.readiness import (
    completed_eval_hour,
    evaluate_hour,
    hour_all_partition_ready,
    previous_utc_hour_key,
    readiness_eval_gate,
    readiness_eval_interval_min,
    set_completed_eval_hour,
)
from app.services.onboard_tasks import drain_onboard_tasks, recover_onboard_tasks
from app.routers.starhub import router as starhub_router
from app.services.source_stall import monitor_source_stalls
from app.services.dag_release_worker import process_pending_tasks_once

setup_logging()
LOG = logging.getLogger("star-hub-manager")

# 历史进度清理为天级作业：每 24 小时执行一次（启动即跑一次）。
_HISTORY_CLEANUP_INTERVAL_SEC = 86400


def _run_status() -> None:
    db = session_factory()()
    try:
        n = refresh_all(db)
        db.commit()
        LOG.info("connector status refreshed: %s", n)
    except Exception:
        db.rollback()
        LOG.exception("connector status refresh failed")
    finally:
        db.close()


def _run_onboard_tasks() -> None:
    db = session_factory()()
    try:
        n = drain_onboard_tasks(db)
        if n:
            LOG.info("onboard drain=%s", n)
    except Exception:
        db.rollback()
        LOG.exception("onboard task drain failed")
    finally:
        db.close()


def _run_offsets() -> None:
    db = session_factory()()
    try:
        n_off = collect_offsets(db)
        n_binlog = collect_binlog_offsets(db)
        n_task = recover_onboard_tasks(db)
        db.commit()
        LOG.info(
            "offsets=%s binlog_offsets=%s onboard_recovered=%s",
            n_off,
            n_binlog,
            n_task,
        )
    except Exception:
        db.rollback()
        LOG.exception("offset loop failed")
    finally:
        db.close()


def _run_init_monitor() -> None:
    db = session_factory()()
    try:
        n = monitor_init_connectors(db)
        if n:
            LOG.info("init connectors stopped: %s", n)
    except Exception:
        db.rollback()
        LOG.exception("init connector monitor failed")
    finally:
        db.close()


def _run_landing_monitor() -> None:
    from app.services.done_obs import monitor_landing
    monitor_landing(session_factory())


def _run_history_cleanup() -> None:
    db = session_factory()()
    try:
        n = cleanup_offset_history(db)
        db.commit()
        if n:
            LOG.info("offset history cleaned rows=%s", n)
    except Exception:
        db.rollback()
        LOG.exception("offset history cleanup failed")
    finally:
        db.close()


def _run_source_stall_monitor() -> None:
    db = session_factory()()
    try:
        n = monitor_source_stalls(db)
        if n:
            LOG.info("source stall auto-restarted: %s", n)
    except Exception:
        db.rollback()
        LOG.exception("source stall monitor failed")
    finally:
        db.close()


def _run_schema_readiness_eval() -> int:
    """实例级 Schema 就绪评估；独立 session，失败不影响表级分区评估。"""
    db = session_factory()()
    try:
        n = evaluate_schema_hour(db)
        db.commit()
        return n
    except Exception:
        db.rollback()
        LOG.exception("schema readiness eval failed")
        return 0
    finally:
        db.close()


def _run_partition_readiness_eval(hour: str, *, partition_done: bool) -> tuple[int, bool]:
    """表级分区就绪评估；独立 session。"""
    if partition_done:
        return 0, True
    db = session_factory()()
    try:
        n_ready = evaluate_hour(db)
        done = hour_all_partition_ready(db, hour)
        db.commit()
        if done:
            set_completed_eval_hour(hour)
        return n_ready, done
    except Exception:
        db.rollback()
        LOG.exception("partition readiness eval failed")
        return 0, partition_done
    finally:
        db.close()


def _run_readiness_eval() -> None:
    hour = previous_utc_hour_key()
    partition_done = completed_eval_hour() == hour
    # schema / partition 各自事务：任一侧失败不得拖垮另一侧。
    n_schema = _run_schema_readiness_eval()
    n_ready, partition_done = _run_partition_readiness_eval(
        hour, partition_done=partition_done
    )
    LOG.info(
        "readiness=%s schema_readiness=%s hour=%s partition_complete=%s",
        n_ready,
        n_schema,
        hour,
        partition_done,
    )


def _run_dag_release_worker() -> None:
    if not get_settings().release_worker_enabled:
        return
    try:
        n = process_pending_tasks_once()
        if n:
            LOG.info("dag release worker processed=%s", n)
    except Exception:
        LOG.exception("dag release worker failed")


def _run_dag_status_sync() -> None:
    if not get_settings().dag_status_sync_enabled:
        return
    from app.services.dag_status_sync import sync_once
    try:
        sync_once()
    except Exception:
        LOG.exception("DAG status reconciliation failed")


async def _collect_eval_loop(stop: asyncio.Event) -> None:
    """位点采集与就绪评估同节拍：先采集 commit，再评估，保证判定读到本轮最新样本。

    两个步骤各自函数、各自 session/事务，采集失败不会回滚评估结果；评估紧跟采集之后
    消除原先独立循环的相位抖动（最多白等一个评估周期）。
    """
    settings = get_settings()
    loop = asyncio.get_running_loop()
    throttle_sec = readiness_eval_interval_min() * 60
    # None：尚未评估过，首个满足起评闸的节拍立即评，不受主机启动时长影响。
    last_eval: float | None = None
    while not stop.is_set():
        try:
            await asyncio.to_thread(_run_offsets)
        except Exception:
            LOG.exception("background task _run_offsets")
        now_mono = loop.time()
        due = (
            last_eval is None
            or throttle_sec == 0
            or now_mono - last_eval >= throttle_sec
        )
        if readiness_eval_gate() and due:
            last_eval = now_mono
            try:
                await asyncio.to_thread(_run_readiness_eval)
            except Exception:
                LOG.exception("background task _run_readiness_eval")
        try:
            await asyncio.wait_for(stop.wait(), timeout=settings.offset_interval_sec)
        except asyncio.TimeoutError:
            continue


async def _periodic(stop: asyncio.Event, interval: int, fn) -> None:
    while not stop.is_set():
        try:
            await asyncio.to_thread(fn)
        except Exception:
            LOG.exception("background task %s", getattr(fn, "__name__", fn))
        try:
            await asyncio.wait_for(stop.wait(), timeout=interval)
        except asyncio.TimeoutError:
            continue


def _warn_stall_before_sampling(settings) -> None:
    """停滞判据窗口短于两倍采集间隔时告警。

    判定依赖历史位点样本，窗口过短会在样本不足以覆盖停滞区间时给出无意义结论。
    """
    need_sec = 2 * settings.offset_interval_sec
    stall_sec = settings.source_stall_minutes * 60
    if stall_sec >= need_sec:
        return
    LOG.warning(
        "SOURCE_STALL_MINUTES=%s(%ss) 短于 2×OFFSET_INTERVAL_SEC=%ss，"
        "停滞判据样本可能不足，建议 >= %s 分钟",
        settings.source_stall_minutes,
        stall_sec,
        need_sec,
        -(-need_sec // 60),
    )


def _warn_eval_before_quiet_window(settings) -> None:
    """起评分早于落地静默窗时告警。

    静默窗未过就评估会写入 quiet_window_passed=0 的中间态行，并使 landing_ready=0
    告警提前触发（is_ready 不受影响）。起评分按配置可小于窗长，仅告警不拦截。
    """
    early_sec = settings.readiness_eval_start_minute * 60
    if early_sec >= settings.quiet_window_sec:
        return
    LOG.warning(
        "readiness_eval_start_minute=%s 早于 QUIET_WINDOW_SEC=%ss 的落地静默窗；"
        "小时结束后的前 %ss 评估会写入 quiet_window_passed=0 的中间态行",
        settings.readiness_eval_start_minute,
        settings.quiet_window_sec,
        settings.quiet_window_sec - early_sec,
    )


@asynccontextmanager
async def lifespan(_app: FastAPI):
    settings = get_settings()
    tz_name = require_partition_tz()
    _warn_eval_before_quiet_window(settings)
    _warn_stall_before_sampling(settings)
    db = session_factory()()
    try:
        recovered_approvals = recover_stale_approval_executions(
            db, settings.approval_execution_timeout_sec
        )
        if recovered_approvals:
            LOG.warning("stale approval executions recovered: %s", recovered_approvals)
        ensure_bootstrap_user(db)
        db.commit()
    except Exception:
        db.rollback()
        LOG.exception("auth bootstrap failed")
        db.close()
        raise
    try:
        snap = cache.get_catalog(db, force=True)
        cache.get_status_map(db, force=True)
        LOG.info(
            "catalog cache warmed instances=%s connectors=%s",
            len(snap.instances),
            len(snap.connectors),
        )
    except CredentialDecryptError:
        raise
    except Exception:
        LOG.exception("catalog cache warmup failed")
    finally:
        db.close()
    stop = asyncio.Event()
    tasks = [
        asyncio.create_task(
            _periodic(stop, settings.done_scan_interval_sec, _run_landing_monitor),
            name="landing-monitor",
        ),
        asyncio.create_task(
            _periodic(stop, settings.status_interval_sec, _run_status),
            name="connector-status",
        ),
        asyncio.create_task(
            _collect_eval_loop(stop),
            name="collect-eval",
        ),
        asyncio.create_task(
            _periodic(stop, settings.onboard_task_interval_sec, _run_onboard_tasks),
            name="onboard-tasks",
        ),
        asyncio.create_task(
            _periodic(stop, settings.init_monitor_interval_sec, _run_init_monitor),
            name="init-monitor",
        ),
        asyncio.create_task(
            _periodic(stop, settings.source_stall_interval_sec, _run_source_stall_monitor),
            name="source-stall-monitor",
        ),
        asyncio.create_task(
            _periodic(stop, settings.release_worker_interval_sec, _run_dag_release_worker),
            name="dag-release-worker",
        ),
        asyncio.create_task(
            _periodic(stop, settings.airflow_dag_sync_interval_sec, _run_dag_status_sync),
            name="dag-status-sync",
        ),
        asyncio.create_task(
            _periodic(stop, _HISTORY_CLEANUP_INTERVAL_SEC, _run_history_cleanup),
            name="offset-history-cleanup",
        ),
    ]
    LOG.info(
        "star-hub-manager started timezone=%s status_interval=%ss offset_interval=%ss "
        "readiness_eval_gate=:%02d eval_interval=%dmin(0=每轮) "
        "onboard_task_interval=%ss init_monitor_interval=%ss "
        "source_stall_interval=%ss stall_minutes=%s restart_max=%s purge_guard=%s "
        "mysql_pool=%s+%s timeout=%ss recycle=%ss "
        "feishu_webhook=%s history_retention_days=%s",
        tz_name,
        settings.status_interval_sec,
        settings.offset_interval_sec,
        settings.readiness_eval_start_minute,
        settings.readiness_eval_interval_min,
        settings.onboard_task_interval_sec,
        settings.init_monitor_interval_sec,
        settings.source_stall_interval_sec,
        settings.source_stall_minutes,
        settings.source_stall_restart_max,
        "on" if settings.source_stall_purge_guard else "off",
        settings.mysql_pool_size,
        settings.mysql_max_overflow,
        settings.mysql_pool_timeout_sec,
        settings.mysql_pool_recycle_sec,
        "on"
        if settings.alert_enabled
        and settings.feishu_webhook_url.strip()
        else "off",
        settings.offset_history_retention_days,
    )
    yield
    stop.set()
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    close_client()


app = FastAPI(
    title="star-hub-manager",
    description="数据集成控制面：CDC 同步 / 湖仓同步 / 二三方采集、S3 done、Airflow 调度与 Databricks 仓",
    version="1.0.0",
    lifespan=lifespan,
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["X-Trace-ID", "X-Request-ID"],
)
app.add_middleware(AuditMiddleware)
app.include_router(auth_router)
app.include_router(load_reports_router)
app.include_router(approvals_router)
app.include_router(users_router)
app.include_router(roles_router)
app.include_router(permissions_router)
app.include_router(alerts_router)
app.include_router(audit_router)
app.include_router(instances_router)
app.include_router(templates_router)
app.include_router(connectors_router)
app.include_router(status_router)
app.include_router(schema_router)
app.include_router(starhub_router)


def _json_error(exc: Exception) -> JSONResponse:
    http = http_from_exc(exc)
    return JSONResponse(status_code=http.status_code, content={"detail": http.detail})


@app.exception_handler(SqlAlchemyTimeoutError)
async def database_pool_timeout_handler(_request: Request, exc: SqlAlchemyTimeoutError):
    # Register this concrete handler rather than relying on the catch-all
    # ``Exception`` handler. Starlette treats the latter as a server-error
    # handler and re-raises after sending the response, which produces an
    # unnecessary ASGI failure for ordinary pool saturation.
    return _json_error(exc)


@app.exception_handler(ConnectError)
async def connect_error_handler(_request: Request, exc: ConnectError):
    return _json_error(exc)


@app.exception_handler(ConflictError)
async def conflict_error_handler(_request: Request, exc: ConflictError):
    return _json_error(exc)


@app.exception_handler(DownstreamRefError)
async def downstream_ref_handler(_request: Request, exc: DownstreamRefError):
    return _json_error(exc)


@app.exception_handler(KafkaTopicError)
async def kafka_topic_error_handler(_request: Request, exc: KafkaTopicError):
    return _json_error(exc)


@app.exception_handler(TokenInvalidError)
@app.exception_handler(TokenExpiredError)
@app.exception_handler(ErpUnauthorizedError)
@app.exception_handler(ErpUserNotFoundError)
@app.exception_handler(ErpNotConfiguredError)
@app.exception_handler(ErpUserInfoRequestError)
@app.exception_handler(ErpRateLimitedError)
async def sso_error_handler(_request: Request, exc: Exception):
    return _json_error(exc)


@app.exception_handler(KeyError)
async def key_error_handler(_request: Request, exc: KeyError):
    return _json_error(exc)


@app.exception_handler(ValueError)
async def value_error_handler(_request: Request, exc: ValueError):
    return _json_error(exc)


@app.exception_handler(Exception)
async def unhandled_error_handler(_request: Request, exc: Exception):
    http = http_from_exc(exc)
    if http.status_code >= 500:
        LOG.exception("unhandled error")
    return JSONResponse(status_code=http.status_code, content={"detail": http.detail})


def _health_payload() -> dict:
    settings = get_settings()
    payload = {
        "status": "ok",
        "timezone": partition_tz_name(),
        "region": settings.starhub_region,
        "env": settings.starhub_env,
    }
    from app.services import airflow_client, databricks_client
    from app.services.s3_sources import default_landing
    from app.db import session_factory as _sf

    if airflow_client.configured():
        try:
            airflow_client.probe()
            payload["airflow"] = "ok"
        except Exception as exc:
            payload["airflow"] = f"error: {exc}"
            payload["status"] = "degraded"
    if databricks_client.warehouse_configured():
        try:
            databricks_client.probe()
            payload["databricks"] = "ok"
        except Exception as exc:
            payload["databricks"] = f"error: {exc}"
            payload["status"] = "degraded"
    db = None
    try:
        db = _sf()()
        landing = default_landing(db)
        if landing is not None:
            from app.services.s3_client import probe_source

            try:
                probe_source(landing)
                payload["s3"] = "ok"
            except Exception as exc:
                payload["s3"] = f"error: {exc}"
                payload["status"] = "degraded"
    except Exception:
        pass
    finally:
        if db is not None:
            db.close()
    return payload


@app.get("/health")
def health():
    return _health_payload()

@app.get("/")
@app.head("/")
def root():
    return _health_payload()
