"""Pure ASGI audit middleware; preserves streaming bodies and response semantics."""
from __future__ import annotations

import json
import re
import time
from uuid import uuid4
from urllib.parse import parse_qsl

from starlette.concurrency import run_in_threadpool
from starlette.datastructures import Headers, MutableHeaders

from app.audit_context import audit_scope, context
from app.config import get_settings
from app.models import HubApiAuditLog
from app.services.audit import write_event

_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


class AuditMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or not scope["path"].startswith("/api/"):
            return await self.app(scope, receive, send)
        settings = get_settings()
        headers = Headers(scope=scope)
        trace = headers.get("x-trace-id", "")
        parent = headers.get("x-request-id", "")
        inherited = context()
        started = time.perf_counter()
        status = 500
        body = bytearray()
        response_body = bytearray()
        size = 0

        async def audit_receive():
            nonlocal size
            message = await receive()
            if message["type"] == "http.request":
                chunk = message.get("body", b"")
                size += len(chunk)
                body.extend(chunk[:max(0, settings.audit_request_body_limit - len(body))])
            return message

        async def audit_send(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                response_headers = MutableHeaders(scope=message)
                response_headers["X-Trace-ID"] = ctx["trace_id"]
                response_headers["X-Request-ID"] = ctx["request_id"]
            elif message["type"] == "http.response.body":
                response_body.extend(message.get("body", b"")[:max(0, 4096 - len(response_body))])
            await send(message)

        with audit_scope(trace_id=trace if _ID.fullmatch(trace) else inherited.get("trace_id", uuid4().hex),
                         parent_request_id=parent if _ID.fullmatch(parent) else inherited.get("request_id"),
                         caller_type=inherited.get("caller_type", "user"),
                         approval_id=inherited.get("approval_id"),
                         operator="anonymous",
                         requester=inherited.get("requester"), reviewer=inherited.get("reviewer")) as ctx:
            try:
                await self.app(scope, audit_receive, audit_send)
            finally:
                fields = []
                try:
                    parsed = json.loads(body)
                    if isinstance(parsed, dict):
                        fields = [str(key)[:64] for key in parsed][:100]
                except (ValueError, UnicodeDecodeError):
                    pass
                result = "accepted" if status == 202 else ("success" if status < 400 else "failed")
                approval_id = ctx.get("approval_id")
                try:
                    detail = json.loads(response_body).get("detail", {})
                    if isinstance(detail, dict) and detail.get("code") == "approval_required":
                        approval_id = detail.get("approval_id")
                except (ValueError, AttributeError, UnicodeDecodeError):
                    pass
                values = {key: ctx.get(key) for key in (
                    "trace_id", "request_id", "parent_request_id", "operator", "caller_type",
                    "requester", "reviewer")}
                params = scope.get("path_params", {})
                resource_type = next((key.removesuffix("_id") for key in
                                      ("job_id", "dag_id", "task_id", "approval_id") if key in params), None)
                resource_key = params.get(f"{resource_type}_id") if resource_type else None
                values.update(operator_role=ctx.get("operator_role", ""), approval_id=approval_id,
                              datacenter=settings.starhub_region, environment=settings.starhub_env,
                              http_method=scope["method"], path=scope["path"][:512],
                              source_ip=(scope.get("client") or (None,))[0],
                              job_id=params.get("job_id"), resource_type=resource_type,
                              resource_key=str(resource_key)[:256] if resource_key is not None else None,
                              operation_type=(scope.get("route").name if scope.get("route") else ""),
                              request_summary_json={"body_fields": fields, "body_bytes": size,
                                  "query_fields": sorted({key[:64] for key, _ in parse_qsl(
                                      scope.get("query_string", b"").decode("utf-8", errors="replace"))})[:100]},
                              response_status=status, result=result,
                              error_code=f"HTTP_{status}" if status >= 400 else None,
                              duration_ms=int((time.perf_counter() - started) * 1000))
                # An audit outage cannot replace the business response.
                try:
                    await run_in_threadpool(write_event, HubApiAuditLog, values)
                except Exception:
                    from app.services.audit import LOG
                    LOG.exception("API audit failed")
