"""Independent, best-effort audit transactions; never enlist business sessions."""
from __future__ import annotations

import hashlib
import inspect
import logging
import time
from contextlib import contextmanager
from contextvars import ContextVar
from functools import wraps
from typing import Any, Iterator

from app.audit_context import context
from app.config import get_settings
from app.db import session_factory
from app.models import HubApiAuditLog, HubComponentCallLog
from app.tz import now_utc_naive

LOG = logging.getLogger("star-hub-manager.audit")
_event: ContextVar[dict | None] = ContextVar("hub_component_event", default=None)


def component_details(**values) -> None:
    event = _event.get()
    if event is not None:
        event["component_detail_json"].update(values)


def write_event(model, values: dict[str, Any]) -> None:
    if not get_settings().audit_enabled:
        return
    try:
        with session_factory()() as db:
            db.add(model(**values, created_at=now_utc_naive()))
            db.commit()
    except Exception:
        LOG.exception("audit write failed table=%s", model.__tablename__)


def sql_summary(sql: str) -> dict[str, Any]:
    return {"sql_sha256": hashlib.sha256(sql.encode()).hexdigest(), "sql_length": len(sql)}


def aws_response(event: dict, response: dict) -> None:
    """Record SDK metadata without persisting response bodies or credentials."""
    metadata = response.get("ResponseMetadata") or {}
    event["external_request_id"] = metadata.get("RequestId")
    if metadata.get("HTTPStatusCode") is not None:
        event["status_code"] = str(metadata["HTTPStatusCode"])
    event["retry_count"] = int(metadata.get("RetryAttempts") or 0)
    if response.get("ETag"):
        event["response_summary_json"] = {"etag": response["ETag"].strip('"')}


@contextmanager
def component_call(component_type: str, action: str, target: str,
                   *, instance: str = "", summary: dict | None = None) -> Iterator[dict]:
    started = time.perf_counter()
    ctx = context()
    event = {key: ctx.get(key) for key in (
        "trace_id", "request_id", "parent_request_id", "release_task_id",
        "job_id", "dag_id", "run_id", "task_id") if ctx.get(key) is not None}
    event.update(component_type=component_type, action=action[:64], target=target[:512],
                 component_instance=instance[:128], request_summary_json=summary,
                 success=0, retry_count=0)
    identity = {key: ctx[key] for key in (
        "operator", "operator_role", "caller_type", "approval_id", "requester", "reviewer"
    ) if ctx.get(key) is not None}
    settings = get_settings()
    identity.update(datacenter=getattr(settings, "starhub_region", ""),
                    environment=getattr(settings, "starhub_env", ""))
    event["component_detail_json"] = identity
    token = _event.set(event)
    try:
        yield event
        event["success"] = 1
    except Exception as exc:
        response = getattr(exc, "response", None)
        if isinstance(response, dict):
            aws_response(event, response)
        event["error_code"] = type(exc).__name__[:64]
        # Upstream exception strings can contain credentials, SQL or row data.
        event["error_message"] = "external component call failed"
        raise
    finally:
        _event.reset(token)
        event["duration_ms"] = int((time.perf_counter() - started) * 1000)
        try:
            write_event(HubComponentCallLog, event)
        except Exception:
            LOG.exception("component audit failed")


def audited(component_type: str, action: str):
    """Audit a high-level call without serializing arguments or return data."""
    def decorate(fn):
        signature = inspect.signature(fn)
        @wraps(fn)
        def wrapped(*args, **kwargs):
            target, instance, summary = action, "", None
            arguments = signature.bind_partial(*args, **kwargs).arguments
            source = arguments.get("source")
            if component_type == "s3" and source is not None:
                instance = str(getattr(source, "name", ""))
                bucket = str(getattr(source, "bucket", ""))
                key = str(arguments.get("key", arguments.get("prefix", "")))
                target = f"s3://{bucket}/{key}"
                summary = {"bucket": bucket, "key": key}
            elif component_type == "jdbc":
                instance = str(arguments.get("region", ""))
                target = instance
                body = arguments.get("body", {})
                if isinstance(body, dict) and body.get("sql"):
                    summary = sql_summary(str(body["sql"]))
            with component_call(component_type, action, target, instance=instance, summary=summary) as event:
                result = fn(*args, **kwargs)
                if component_type == "s3" and action in ("put_json", "put_bytes"):
                    event["response_summary_json"] = {"etag": result}
                return result
        return wrapped
    return decorate
