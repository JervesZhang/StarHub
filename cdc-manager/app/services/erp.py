"""ERP 当前用户查询。"""

from __future__ import annotations

from typing import Any
from urllib.parse import urlparse

import httpx

from app.config import get_settings
from app.exceptions import ErpNotConfiguredError, ErpUnauthorizedError, ErpUserInfoRequestError, TokenInvalidError

_ERP_COOKIE_DEV = "AUTH-DEV-TOKEN"
_ERP_COOKIE_PROD = "AUTH-PROD-TOKEN"
_USER_INFO_KEYS = ("data", "result", "userInfo")
_ERP_OK_CODE = "200"
_HTTP_REJECT = frozenset({401, 403})


class ErpConnector:
    """携带同一 ERP token 调用 queryCurrentUserInfo。"""

    async def query_current_user_info(self, token: str) -> dict[str, Any]:
        """查询 ERP 当前用户资料。

        Args:
            token: 前端传入的 ERP JWT。

        Returns:
            ERP 用户资料对象。
        """
        normalized_token = token.strip()
        if not normalized_token:
            raise TokenInvalidError("ERP token is empty.")

        settings = get_settings()
        base = (settings.erp_api_base_url or "").strip()
        if not base:
            raise ErpNotConfiguredError("ERP_API_BASE_URL is empty.")

        url = base.rstrip("/") + settings.erp_query_current_user_info_path
        headers = self._build_headers(normalized_token, base)

        try:
            async with httpx.AsyncClient(
                timeout=settings.erp_timeout_seconds,
                verify=not settings.erp_ignore_ssl,
            ) as client:
                response = await client.get(url, headers=headers)
                response.raise_for_status()
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code in _HTTP_REJECT:
                raise ErpUnauthorizedError("ERP rejected current user token.") from exc
            raise ErpUserInfoRequestError(
                "ERP queryCurrentUserInfo request failed "
                f"with status={exc.response.status_code}."
            ) from exc
        except httpx.RequestError as exc:
            raise ErpUserInfoRequestError(
                "ERP queryCurrentUserInfo request failed."
            ) from exc

        try:
            payload = response.json()
        except ValueError as exc:
            raise ErpUserInfoRequestError(
                "ERP queryCurrentUserInfo returned invalid JSON."
            ) from exc

        if not isinstance(payload, dict):
            raise ErpUserInfoRequestError(
                "ERP queryCurrentUserInfo returned unexpected payload shape."
            )

        code = payload.get("code")
        if str(code) != _ERP_OK_CODE:
            message = payload.get("message", "Unknown error")
            raise ErpUnauthorizedError(f"ERP authentication failed: [{code}] {message}")

        for key in _USER_INFO_KEYS:
            nested_payload = payload.get(key)
            if isinstance(nested_payload, dict):
                return nested_payload
        return payload

    @staticmethod
    def _build_headers(token: str, erp_base_url: str) -> dict[str, str]:
        settings = get_settings()
        header_name = settings.erp_token_header_name.strip() or "Authorization"
        token_scheme = settings.erp_token_scheme.strip()
        header_value = f"{token_scheme} {token}" if token_scheme else token
        return {
            "Accept": "application/json, text/plain, */*",
            header_name: header_value,
            "Cookie": f"{ErpConnector._resolve_cookie_name(erp_base_url)}={token}",
        }

    @staticmethod
    def _resolve_cookie_name(erp_base_url: str) -> str:
        host = urlparse(erp_base_url).hostname or ""
        if host.endswith(".site"):
            return _ERP_COOKIE_DEV
        return _ERP_COOKIE_PROD
