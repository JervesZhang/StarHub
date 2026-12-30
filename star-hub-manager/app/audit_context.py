"""Request context shared with synchronous services and restored by workers."""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Iterator
from uuid import uuid4

_context: ContextVar[dict[str, Any] | None] = ContextVar("hub_audit", default=None)


def context() -> dict[str, Any]:
    return dict(_context.get() or {})


def bind(**values: Any) -> None:
    current = _context.get()
    if current is not None:
        current.update(values)


@contextmanager
def audit_scope(**values: Any) -> Iterator[dict[str, Any]]:
    data = {"trace_id": uuid4().hex, "request_id": uuid4().hex,
            "operator": "system", "caller_type": "worker"}
    data.update(values)
    token = _context.set(data)
    try:
        yield data
    finally:
        _context.reset(token)
