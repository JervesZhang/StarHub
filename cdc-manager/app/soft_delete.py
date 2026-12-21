"""配置表软删除：deleted_at IS NULL 为有效行。"""

from __future__ import annotations

from datetime import datetime
from typing import Any, TypeVar

T = TypeVar("T")


def not_deleted(model: Any):
    return model.deleted_at.is_(None)


def is_alive(row: Any | None) -> bool:
    return row is not None and getattr(row, "deleted_at", None) is None


def require_alive(row: T | None, err: str) -> T:
    if not is_alive(row):
        raise KeyError(err)
    return row  # type: ignore[return-value]


def mark_deleted(row: Any, now: datetime) -> None:
    row.deleted_at = now
    if hasattr(row, "updated_at"):
        row.updated_at = now
    if hasattr(row, "updated_by"):
        from app.auth import current_operator

        row.updated_by = current_operator()


def revive(row: Any, now: datetime) -> None:
    row.deleted_at = None
    if hasattr(row, "updated_at"):
        row.updated_at = now
    if hasattr(row, "updated_by"):
        from app.auth import current_operator

        row.updated_by = current_operator()


def soft_delete_values(model: Any, now: datetime) -> dict[str, Any]:
    values: dict[str, Any] = {"deleted_at": now, "updated_at": now}
    if hasattr(model, "updated_by"):
        from app.auth import current_operator

        values["updated_by"] = current_operator()
    return values
