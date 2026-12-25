from __future__ import annotations

import asyncio
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from fastapi.security import HTTPAuthorizationCredentials
from starlette.requests import Request

from app import auth
from app.services.sso import SsoLoginService


class SlowSession:
    def __init__(self) -> None:
        self.get_thread: int | None = None
        self.rollback_thread: int | None = None
        self.get_started = threading.Event()
        self.release_get = threading.Event()
        self.released_by_heartbeat = False

    def scalar(self, statement):
        username = next(iter(statement.compile().params.values()))
        self.get_thread = threading.get_ident()
        self.get_started.set()
        self.released_by_heartbeat = self.release_get.wait(timeout=1.0)
        return SimpleNamespace(
            username=username,
            display_name="Alice",
            email="alice@example.com",
            member_code="1001",
            role="user",
            enabled=1,
        )

    def rollback(self) -> None:
        self.rollback_thread = threading.get_ident()


def make_request() -> Request:
    return Request(
        {
            "type": "http",
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/api/v1/status",
            "raw_path": b"/api/v1/status",
            "query_string": b"",
            "headers": [],
            "client": ("test", 1),
            "server": ("test", 80),
        }
    )


def test_require_user_pool_wait_does_not_block_event_loop():
    session = SlowSession()

    async def scenario():
        async def heartbeat() -> None:
            while not session.get_started.is_set():
                await asyncio.sleep(0)
            session.release_get.set()

        credentials = HTTPAuthorizationCredentials(scheme="Bearer", credentials="token")
        with (
            patch.object(auth, "get_settings", return_value=SimpleNamespace(auth_enabled=True)),
            patch.object(auth, "parse_token", return_value="alice"),
            patch("app.services.approvals.submit_if_required", new=AsyncMock()),
        ):
            user_task = asyncio.create_task(
                auth.require_user(make_request(), credentials, session)
            )
            await heartbeat()
            user = await user_task
        return user

    main_thread = threading.get_ident()
    user = asyncio.run(scenario())

    assert session.released_by_heartbeat
    assert user.username == "alice"
    assert session.get_thread != main_thread
    assert session.rollback_thread == session.get_thread


def test_cached_sso_lookup_releases_connection_on_worker_thread():
    session = SlowSession()
    authenticator = SimpleNamespace(
        parse_claims=lambda _token: {
            "jti": "jti-1",
            "memberCode": "1001",
            "exp": 4_102_444_800,
        }
    )
    service = SsoLoginService(session, authenticator=authenticator)

    async def scenario():
        async def heartbeat() -> None:
            while not session.get_started.is_set():
                await asyncio.sleep(0)
            session.release_get.set()

        with patch.object(
            service,
            "_cached_if_fresh",
            return_value=SimpleNamespace(username="alice"),
        ):
            auth_task = asyncio.create_task(service.authenticate_request("token"))
            await heartbeat()
            username = await auth_task
        return username

    main_thread = threading.get_ident()
    username = asyncio.run(scenario())

    assert session.released_by_heartbeat
    assert username == "alice"
    assert session.get_thread != main_thread
    assert session.rollback_thread == session.get_thread
