from __future__ import annotations

from collections.abc import Iterable, MutableMapping, Sequence
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models import CdcUser


def user_display_name_map(db: Session, usernames: Iterable[str | None]) -> dict[str, str]:
    """Resolve persisted usernames to display names without losing audit identity."""
    names = {str(username).strip() for username in usernames if username and str(username).strip()}
    if not names:
        return {}

    result = {name: name for name in names}
    query_names = names - {"system"}
    if query_names:
        rows = db.execute(
            select(CdcUser.username, CdcUser.display_name).where(CdcUser.username.in_(query_names))
        ).all()
        for username, display_name in rows:
            result[username] = (display_name or "").strip() or username
    return result


def attach_user_display_names(
    db: Session,
    payloads: Sequence[MutableMapping[str, Any]],
    fields: Sequence[str],
) -> Sequence[MutableMapping[str, Any]]:
    """Add ``<field>_display_name`` fields, falling back to the stored username."""
    display_names = user_display_name_map(
        db,
        (payload.get(field) for payload in payloads for field in fields),
    )
    for payload in payloads:
        for field in fields:
            username = str(payload.get(field) or "")
            payload[f"{field}_display_name"] = display_names.get(username, username)
    return payloads
