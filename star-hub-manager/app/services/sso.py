"""SSO：解析 ERP JWT、会话缓存、确认本地账号。"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import re
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import func
from sqlalchemy.orm import Session
from starlette.concurrency import run_in_threadpool

from app.queries import get_by_business_key
from app.config import get_settings
from app.exceptions import (
    ErpRateLimitedError,
    ErpUnauthorizedError,
    ErpUserNotFoundError,
    TokenExpiredError,
    TokenInvalidError,
)
from app.models import CdcUser
from app.services.erp import ErpConnector

LOG = logging.getLogger("star-hub-manager.sso")

_JWT_SEGMENTS = 3
_USERNAME_RE = re.compile(r"^[A-Za-z0-9_]+$")
_USERNAME_SANITIZE_RE = re.compile(r"[^A-Za-z0-9_]+")
_SSO_PASSWORD_PLACEHOLDER = "sso$disabled$"
_SESSION_CACHE_MAX = 10000
_SESSION_CACHE_TTL_SEC = 24 * 3600
_RATE_KEY_MAX = 10000
_EMAIL_KEYS = ("email", "mail", "userEmail", "user_email")
_NAME_KEYS = ("displayName", "display_name", "realName", "real_name", "nickName", "name")
_MEMBER_KEYS = ("memberCode", "member_code", "memberNo", "member_no")
_ERR_INVALID_TOKEN = "invalid ERP token"
_ERR_TOKEN_EXPIRED = "ERP token expired"
_ERR_IDENTITY_MISMATCH = "ERP identity does not match local account"
_ERR_EMAIL_BOUND = "ERP email already bound to another account"


def _b64url_decode(text: str) -> bytes:
    pad = "=" * (-len(text) % 4)
    return base64.urlsafe_b64decode(text + pad)


def looks_like_erp_jwt(token: str) -> bool:
    """判断 token 是否为带 jti/memberCode 的 ERP JWT。"""
    parts = token.split(".")
    if len(parts) != _JWT_SEGMENTS:
        return False
    try:
        data = json.loads(_b64url_decode(parts[1]))
    except (ValueError, UnicodeDecodeError):
        return False
    if not isinstance(data, dict):
        return False
    return bool(data.get("jti")) and bool(data.get("memberCode") or data.get("member_code"))


def member_code_tail(member_code: str) -> str:
    """取 memberCode 末段作为本地用户名候选。"""
    raw = (member_code or "").strip()
    for sep in ("/", "\\", "."):
        if sep in raw:
            raw = raw.rsplit(sep, 1)[-1]
    return raw.strip()


def to_username(raw: str) -> str:
    """把 ERP 标识清洗为本地 username。"""
    text = _USERNAME_SANITIZE_RE.sub("_", (raw or "").strip()).strip("_")[:64]
    if not text or not _USERNAME_RE.match(text):
        raise ErpUserNotFoundError("cannot derive local username from ERP identity")
    return text


def _pick_str(payload: dict[str, Any], keys: tuple[str, ...]) -> str:
    for key in keys:
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return ""


def _norm_email(value: str | None) -> str:
    return (value or "").strip().lower()


@dataclass(frozen=True)
class CachedSession:
    """按 JWT jti 缓存的已认证会话。"""

    username: str
    email: str
    exp: int
    cached_at: float


class SsoSessionCache:
    """单进程内存会话缓存。最多 10000 条，驻留上限 24 小时，同时受 JWT exp 限制。"""

    def __init__(self, max_size: int = _SESSION_CACHE_MAX, ttl_sec: int = _SESSION_CACHE_TTL_SEC) -> None:
        self._max_size = max_size
        self._ttl_sec = ttl_sec
        self._lock = threading.Lock()
        self._items: OrderedDict[str, CachedSession] = OrderedDict()

    def get(self, jti: str, *, max_age_sec: float | None = None) -> CachedSession | None:
        now = time.time()
        with self._lock:
            session = self._items.get(jti)
            if session is None:
                return None
            if now >= session.exp or now - session.cached_at >= self._ttl_sec:
                self._items.pop(jti, None)
                return None
            if max_age_sec is not None and now - session.cached_at >= max_age_sec:
                return None
            self._items.move_to_end(jti)
            return session

    def put(self, jti: str, session: CachedSession) -> None:
        with self._lock:
            self._items[jti] = session
            self._items.move_to_end(jti)
            while len(self._items) > self._max_size:
                self._items.popitem(last=False)

    def evict(self, jti: str) -> None:
        with self._lock:
            self._items.pop(jti, None)


class LoginRateLimiter:
    """按客户端 IP 的滑动窗口限流。"""

    def __init__(self, max_keys: int = _RATE_KEY_MAX) -> None:
        self._max_keys = max_keys
        self._lock = threading.Lock()
        self._hits: OrderedDict[str, list[float]] = OrderedDict()

    def check(self, key: str, limit: int, window_sec: float) -> None:
        if limit < 1:
            return
        now = time.time()
        with self._lock:
            stamps = [t for t in self._hits.get(key, []) if now - t < window_sec]
            if len(stamps) >= limit:
                self._hits[key] = stamps
                self._hits.move_to_end(key)
                raise ErpRateLimitedError("too many login attempts")
            stamps.append(now)
            self._hits[key] = stamps
            self._hits.move_to_end(key)
            while len(self._hits) > self._max_keys:
                self._hits.popitem(last=False)


_SESSION_CACHE = SsoSessionCache()
_LOGIN_RATE_LIMITER = LoginRateLimiter()


def check_erp_login_rate(client_key: str) -> None:
    """登录入口限流。"""
    settings = get_settings()
    _LOGIN_RATE_LIMITER.check(
        client_key or "unknown",
        settings.erp_login_rate_limit,
        settings.erp_login_rate_window_sec,
    )


class TokenAuthenticator:
    """本地预校验 ERP JWT，再交给 ERP Connector 在线验证。"""

    def __init__(self, connector: ErpConnector | None = None) -> None:
        self._connector = connector or ErpConnector()

    def parse_claims(self, token: str) -> dict[str, Any]:
        """无签名解码 JWT，读取 jti / memberCode / exp。"""
        parts = (token or "").strip().split(".")
        if len(parts) != _JWT_SEGMENTS:
            raise TokenInvalidError(_ERR_INVALID_TOKEN)
        try:
            data = json.loads(_b64url_decode(parts[1]))
        except (ValueError, UnicodeDecodeError) as exc:
            raise TokenInvalidError(_ERR_INVALID_TOKEN) from exc
        if not isinstance(data, dict):
            raise TokenInvalidError(_ERR_INVALID_TOKEN)
        jti = data.get("jti")
        member_code = data.get("memberCode") or data.get("member_code")
        exp = data.get("exp")
        if not jti or not member_code or exp is None:
            raise TokenInvalidError("ERP token missing jti/memberCode/exp")
        try:
            exp_int = int(exp)
        except (TypeError, ValueError) as exc:
            raise TokenInvalidError("invalid ERP token exp") from exc
        return {"jti": str(jti), "memberCode": str(member_code), "exp": exp_int}

    async def verify_erp_token(self, token: str) -> dict[str, Any]:
        """校验过期时间并调用 ERP 查询当前用户。"""
        claims = self.parse_claims(token)
        if time.time() >= claims["exp"]:
            raise TokenExpiredError(_ERR_TOKEN_EXPIRED)
        profile = await self._connector.query_current_user_info(token)
        if not _pick_str(profile, _MEMBER_KEYS):
            profile["memberCode"] = claims["memberCode"]
        return profile


class SsoLoginService:
    """用 ERP token 确认本地 CDC 账号。"""

    def __init__(
        self,
        session: Session,
        authenticator: TokenAuthenticator | None = None,
    ) -> None:
        self._session = session
        self._authenticator = authenticator or TokenAuthenticator()

    def _cached_login_payload(self, username: str) -> dict[str, str] | None:
        try:
            row = get_by_business_key(self._session, CdcUser, username)
            if row is None or not row.enabled:
                return None
            return self._to_payload(row)
        finally:
            self._session.rollback()

    def _confirm_login_payload(
        self, profile: dict[str, Any], claims: dict[str, Any]
    ) -> dict[str, str]:
        try:
            row = self._confirm_local_user(profile, claims["memberCode"])
            payload = self._to_payload(row)
            cached_username = row.username
            cached_email = (row.email or "").strip()
            self._session.commit()
        except Exception:
            self._session.rollback()
            raise
        self._store_session_values(claims, cached_username, cached_email)
        return payload

    def _cached_request_username(self, username: str) -> str | None:
        try:
            row = get_by_business_key(self._session, CdcUser, username)
            if row is None or not row.enabled:
                return None
            return row.username
        finally:
            self._session.rollback()

    def _confirm_request_username(
        self, profile: dict[str, Any], claims: dict[str, Any]
    ) -> str:
        try:
            row = self._find_local_user(profile, claims["memberCode"])
            if row is None or not row.enabled:
                raise ErpUnauthorizedError("local account not found for ERP token")
            username = row.username
            email = (row.email or "").strip()
        finally:
            self._session.rollback()
        self._store_session_values(claims, username, email)
        return username

    async def login_with_erp_token(self, token: str) -> dict[str, str]:
        """ERP login: verify the token and confirm or provision the local account."""
        claims = self._authenticator.parse_claims(token)
        if time.time() >= claims["exp"]:
            raise TokenExpiredError(_ERR_TOKEN_EXPIRED)

        cached = self._cached_if_fresh(claims)
        if cached is not None:
            payload = await run_in_threadpool(self._cached_login_payload, cached.username)
            if payload is not None:
                return payload
            _SESSION_CACHE.evict(claims["jti"])

        profile = await self._authenticator.verify_erp_token(token)
        return await run_in_threadpool(self._confirm_login_payload, profile, claims)

    async def authenticate_request(self, token: str) -> str:
        """Authenticate a protected request without blocking the event-loop on DB I/O."""
        claims = self._authenticator.parse_claims(token)
        if time.time() >= claims["exp"]:
            raise TokenExpiredError(_ERR_TOKEN_EXPIRED)

        cached = self._cached_if_fresh(claims)
        if cached is not None:
            username = await run_in_threadpool(self._cached_request_username, cached.username)
            if username is not None:
                return username
            _SESSION_CACHE.evict(claims["jti"])

        profile = await self._authenticator.verify_erp_token(token)
        return await run_in_threadpool(self._confirm_request_username, profile, claims)

    @staticmethod
    def _cached_if_fresh(claims: dict[str, Any]) -> CachedSession | None:
        return _SESSION_CACHE.get(
            claims["jti"],
            max_age_sec=get_settings().erp_session_revalidate_sec,
        )

    @staticmethod
    def _store_session_values(
        claims: dict[str, Any], username: str, email: str
    ) -> None:
        _SESSION_CACHE.put(
            claims["jti"],
            CachedSession(
                username=username,
                email=email,
                exp=int(claims["exp"]),
                cached_at=time.time(),
            ),
        )

    def _confirm_local_user(self, profile: dict[str, Any], jwt_member_code: str) -> CdcUser:
        email = _pick_str(profile, _EMAIL_KEYS)
        if not email:
            raise ErpUnauthorizedError("ERP user profile missing email")
        member_code = _pick_str(profile, _MEMBER_KEYS) or jwt_member_code
        display_name = _pick_str(profile, _NAME_KEYS)
        row = self._find_local_user(profile, member_code)
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        if row is None:
            if not get_settings().erp_auto_provision:
                raise ErpUserNotFoundError("local account not found for ERP email")
            username = self._allocate_username(member_code, email)
            row = CdcUser(
                username=username,
                password_hash=_SSO_PASSWORD_PLACEHOLDER,
                display_name=(display_name or username)[:128],
                email=email[:256],
                member_code=member_code[:128],
                enabled=1,
                created_at=now,
                updated_at=now,
            )
            self._session.add(row)
            LOG.info("sso provisioned user username=%s email=%s", username, email)
        if not row.enabled:
            raise ErpUnauthorizedError("user disabled")
        self._assert_bindable(row, email, member_code)
        row.email = email[:256]
        row.member_code = member_code[:128]
        if display_name:
            row.display_name = display_name[:128]
        row.updated_at = now
        self._session.flush()
        self._session.refresh(row)
        return row

    def _allocate_username(self, member_code: str, email: str) -> str:
        """仅分配未占用的 username，避免接管已有本地账号。"""
        base = to_username(member_code_tail(member_code) or email.split("@", 1)[0])
        if get_by_business_key(self._session, CdcUser, base) is None:
            return base
        digest = hashlib.sha256(_norm_email(email).encode("utf-8")).hexdigest()[:8]
        candidate = to_username(f"{base}_{digest}")[:64]
        if get_by_business_key(self._session, CdcUser, candidate) is None:
            return candidate
        raise ErpUserNotFoundError("local username collision")

    def _assert_bindable(self, row: CdcUser, email: str, member_code: str) -> None:
        row_email = _norm_email(row.email)
        incoming_email = _norm_email(email)
        row_member = (row.member_code or "").strip()
        incoming_member = (member_code or "").strip()
        matched_email = bool(row_email) and row_email == incoming_email
        matched_member = bool(row_member) and row_member == incoming_member
        if matched_member and row_email and row_email != incoming_email:
            raise ErpUnauthorizedError(_ERR_IDENTITY_MISMATCH)
        if not matched_email and not matched_member:
            raise ErpUnauthorizedError(_ERR_IDENTITY_MISMATCH)
        other_email = self._find_by_email(email)
        if other_email is not None and other_email.username != row.username:
            raise ErpUnauthorizedError(_ERR_EMAIL_BOUND)
        other_member = self._find_by_member_code(member_code)
        if other_member is not None and other_member.username != row.username:
            raise ErpUnauthorizedError(_ERR_IDENTITY_MISMATCH)

    def _find_local_user(self, profile: dict[str, Any], member_code: str) -> CdcUser | None:
        email = _pick_str(profile, _EMAIL_KEYS)
        row = self._find_by_email(email)
        if row is not None:
            return row
        return self._find_by_member_code(member_code)

    def _find_by_email(self, email: str) -> CdcUser | None:
        normalized = _norm_email(email)
        if not normalized:
            return None
        return (
            self._session.query(CdcUser)
            .filter(func.lower(CdcUser.email) == normalized)
            .first()
        )

    def _find_by_member_code(self, member_code: str) -> CdcUser | None:
        code = (member_code or "").strip()
        if not code:
            return None
        return (
            self._session.query(CdcUser)
            .filter(CdcUser.member_code == code)
            .first()
        )

    @staticmethod
    def _to_payload(row: CdcUser) -> dict[str, str]:
        return {
            "username": row.username,
            "display_name": row.display_name,
            "email": (row.email or "").strip(),
            "member_code": (row.member_code or "").strip(),
            "role": (row.role or "user").strip(),
        }
