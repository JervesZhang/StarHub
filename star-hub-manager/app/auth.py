from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import secrets
import time
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timezone

from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from starlette.concurrency import run_in_threadpool
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.queries import get_by_business_key
from app.config import get_settings
from app.db import get_db
from app.models import CdcUser
from app.validate import require_ident

LOG = logging.getLogger("star-hub-manager.auth")

_bearer = HTTPBearer(auto_error=False)
_operator: ContextVar[str] = ContextVar("cdc_operator", default="system")
_PBKDF2_ROUNDS = 120000
_MAX_PBKDF2_ROUNDS = 500000
_DUMMY_HASH: str | None = None
SYSTEM_OPERATOR = "system"


@dataclass(frozen=True)
class CurrentUser:
    username: str
    display_name: str
    email: str = ""
    member_code: str = ""
    role: str = "user"

    @property
    def is_admin(self) -> bool:
        return self.role == "admin"


def current_operator() -> str:
    return _operator.get() or SYSTEM_OPERATOR


def set_operator(username: str) -> None:
    _operator.set(username or SYSTEM_OPERATOR)


def hash_password(password: str) -> str:
    salt = secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), salt.encode("utf-8"), _PBKDF2_ROUNDS
    )
    return f"pbkdf2_sha256${_PBKDF2_ROUNDS}${salt}${dk.hex()}"


def verify_password(password: str, stored: str) -> bool:
    try:
        algo, rounds_s, salt, digest = stored.split("$", 3)
    except ValueError:
        return False
    if algo != "pbkdf2_sha256" or not salt or not digest:
        return False
    try:
        rounds = int(rounds_s)
    except ValueError:
        return False
    if rounds < 1 or rounds > _MAX_PBKDF2_ROUNDS:
        return False
    try:
        dk = hashlib.pbkdf2_hmac(
            "sha256", password.encode("utf-8"), salt.encode("utf-8"), rounds
        )
        return hmac.compare_digest(dk.hex(), digest)
    except Exception:
        return False


def _dummy_password_hash() -> str:
    global _DUMMY_HASH
    if _DUMMY_HASH is None:
        _DUMMY_HASH = hash_password("invalid")
    return _DUMMY_HASH


def passwords_match(password: str, stored: str | None) -> bool:
    """恒定代价校验：用户不存在时仍走一轮 PBKDF2。"""
    return verify_password(password, stored or _dummy_password_hash())


def _secret() -> bytes:
    raw = get_settings().auth_secret or "change-me-in-prod"
    return raw.encode("utf-8")


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(text: str) -> bytes:
    pad = "=" * (-len(text) % 4)
    return base64.urlsafe_b64decode(text + pad)


def create_token(username: str) -> str:
    exp = int(time.time()) + max(300, get_settings().auth_token_ttl_sec)
    payload = json.dumps({"u": username, "exp": exp}, separators=(",", ":")).encode("utf-8")
    body = _b64url_encode(payload)
    sig = hmac.new(_secret(), body.encode("utf-8"), hashlib.sha256).hexdigest()
    return f"{body}.{sig}"


def parse_token(token: str) -> str:
    try:
        body, sig = token.rsplit(".", 1)
    except ValueError as exc:
        raise HTTPException(status_code=401, detail="invalid token") from exc
    expect = hmac.new(_secret(), body.encode("utf-8"), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expect, sig):
        raise HTTPException(status_code=401, detail="invalid token")
    try:
        data = json.loads(_b64url_decode(body))
    except (json.JSONDecodeError, ValueError, UnicodeDecodeError) as exc:
        raise HTTPException(status_code=401, detail="invalid token") from exc
    try:
        exp = int(data.get("exp") or 0)
    except (TypeError, ValueError) as exc:
        raise HTTPException(status_code=401, detail="invalid token") from exc
    if exp < int(time.time()):
        raise HTTPException(status_code=401, detail="token expired")
    username = str(data.get("u") or "")
    if not username:
        raise HTTPException(status_code=401, detail="invalid token")
    return username


def _header_operator(request: Request) -> str | None:
    raw = request.headers.get("X-Operator") or request.query_params.get("operator")
    if not raw:
        return None
    name = raw.strip()
    return name[:64] if name else None


def _load_current_user(db: Session, username: str) -> CurrentUser:
    """Load the request user and release the read-only authentication transaction."""
    try:
        row = get_by_business_key(db, CdcUser, username)
        if row is None or not row.enabled:
            raise HTTPException(status_code=401, detail="user disabled or not found")
        return CurrentUser(
            username=row.username,
            display_name=row.display_name,
            email=(row.email or "").strip(),
            member_code=(row.member_code or "").strip(),
            role=(row.role or "user").strip(),
        )
    finally:
        # Finish the transaction on the same worker thread that checked the
        # connection out. DBAPI connections must not be handed between workers.
        db.rollback()


async def require_user(
    request: Request,
    creds: HTTPAuthorizationCredentials | None = Depends(_bearer),
    db: Session = Depends(get_db),
) -> CurrentUser:
    """鉴权并绑定操作人。须为 async：同步 generator 的 enter/exit 会跨线程，ContextVar.reset 失败。"""
    settings = get_settings()
    if not settings.auth_enabled:
        name = _header_operator(request) or "anonymous"
        set_operator(name)
        from app.audit_context import bind
        bind(operator=name, operator_role="admin")
        return CurrentUser(username=name, display_name=name, role="admin")
    if creds is None or creds.scheme.lower() != "bearer":
        raise HTTPException(status_code=401, detail="not authenticated")
    token = (creds.credentials or "").strip()
    if not token:
        raise HTTPException(status_code=401, detail="not authenticated")
    from app.services.sso import SsoLoginService, looks_like_erp_jwt

    if looks_like_erp_jwt(token):
        username = await SsoLoginService(db).authenticate_request(token)
    else:
        username = parse_token(token)
    # A pool checkout can wait for mysql_pool_timeout_sec. Keep synchronous
    # SQLAlchemy work off the event-loop thread so one exhausted checkout does not
    # stall every request handled by this worker.
    user = await run_in_threadpool(_load_current_user, db, username)

    from app.services.approvals import approval_execution_actor, submit_if_required

    acting_as = approval_execution_actor()
    set_operator(acting_as or user.username)
    from app.audit_context import bind
    bind(operator=acting_as or user.username, operator_role=user.role)
    await submit_if_required(request, db, user)
    return user


def require_admin(user: CurrentUser = Depends(require_user)) -> CurrentUser:
    if not user.is_admin:
        raise HTTPException(status_code=403, detail="administrator role required")
    return user


def ensure_bootstrap_user(db: Session) -> None:
    settings = get_settings()
    username = (settings.auth_bootstrap_user or "").strip()
    password = settings.auth_bootstrap_password or ""
    if not username or not password:
        return
    username = require_ident(username, "auth_bootstrap_user")
    row = get_by_business_key(db, CdcUser, username)
    if row is not None:
        return
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    db.add(
        CdcUser(
            username=username,
            password_hash=hash_password(password),
            display_name=settings.auth_bootstrap_display_name or username,
            role="admin",
            enabled=1,
            created_at=now,
            updated_at=now,
        )
    )
    db.flush()
    LOG.info("bootstrap user created: %s", username)
