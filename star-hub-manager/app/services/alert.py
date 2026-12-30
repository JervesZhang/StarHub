"""统一告警服务：先持久化 MySQL，再通过飞书自定义机器人推送。

供后台自愈/监测循环调用。持久化或推送异常只记日志、不向调用方抛出，
避免告警通道故障反过来影响自愈动作本身。
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import math
import time
from datetime import datetime
from typing import Any

import httpx
from sqlalchemy.orm import Session

from app.config import get_settings
from app.db import session_factory
from app.models import CdcAlert
from app.tz import now_utc_naive

LOG = logging.getLogger("star-hub-manager.alert")

LEVEL_INFO = "info"
LEVEL_WARNING = "warning"
LEVEL_CRITICAL = "critical"

STATUS_PENDING = "pending"
STATUS_SENT = "sent"
STATUS_SKIPPED = "skipped"
STATUS_FAILED = "failed"

_SOURCE = "star-hub-manager"
_DEFAULT_TIMEOUT_SEC = 5.0
_MAX_TITLE_LENGTH = 512
_MAX_LEVEL_LENGTH = 16
_MAX_ERROR_LENGTH = 1024
# 飞书自定义机器人请求体上限为 20 KB；预留 JSON、签名等协议开销。
_MAX_FEISHU_TEXT_BYTES = 18_000
_TRUNCATED_SUFFIX = "\n…（内容过长，飞书消息已截断；完整内容请查看 MySQL cdc_alert）"


_LEVEL_LABELS = {
    LEVEL_INFO: "信息",
    LEVEL_WARNING: "警告",
    LEVEL_CRITICAL: "严重",
}


def _json_safe_extra(extra: dict[str, Any] | None) -> dict[str, Any] | None:
    if not extra:
        return None
    try:
        return json.loads(json.dumps(extra, ensure_ascii=False, allow_nan=False, default=str))
    except (TypeError, ValueError, RecursionError) as exc:
        LOG.warning("alert extra serialization failed: %s", exc)
        return {"serialization_error": type(exc).__name__}


def _truncate(value: str, max_length: int) -> str:
    return value if len(value) <= max_length else value[:max_length]


def _truncate_utf8(value: str, max_bytes: int) -> str:
    encoded = value.encode("utf-8")
    if len(encoded) <= max_bytes:
        return value
    suffix = _TRUNCATED_SUFFIX.encode("utf-8")
    prefix = encoded[: max_bytes - len(suffix)].decode("utf-8", errors="ignore")
    return prefix + _TRUNCATED_SUFFIX


def _rollback_quietly(db: Session | None) -> None:
    if db is None:
        return
    try:
        db.rollback()
    except Exception:  # noqa: BLE001 —— 原始持久化异常更重要
        LOG.exception("alert database rollback failed")


def _close_quietly(db: Session | None) -> None:
    if db is None:
        return
    try:
        db.close()
    except Exception:  # noqa: BLE001 —— 告警通道故障不得影响主流程
        LOG.exception("alert database session close failed")


def _create_alert(
    *,
    title: str,
    message: str,
    level: str,
    extra: dict[str, Any] | None,
    created_at: datetime,
) -> int | None:
    db: Session | None = None
    try:
        db = session_factory()()
        row = CdcAlert(
            source=_SOURCE,
            level=_truncate(level, _MAX_LEVEL_LENGTH),
            title=_truncate(title, _MAX_TITLE_LENGTH),
            message=message,
            extra_json=extra,
            delivery_status=STATUS_PENDING,
            created_at=created_at,
        )
        db.add(row)
        db.commit()
        db.refresh(row)
        return row.id
    except Exception:  # noqa: BLE001 —— 告警持久化失败不得影响主流程
        _rollback_quietly(db)
        LOG.exception("alert persist failed level=%s title=%s", level, _truncate(title, _MAX_TITLE_LENGTH))
        return None
    finally:
        _close_quietly(db)


def _update_delivery(
    alert_id: int | None,
    status: str,
    *,
    error: str | None = None,
    delivered_at: datetime | None = None,
) -> None:
    if alert_id is None:
        return
    db: Session | None = None
    try:
        db = session_factory()()
        row = db.get(CdcAlert, alert_id)
        if row is None:
            LOG.warning("alert delivery update skipped: row id=%s not found", alert_id)
            return
        row.delivery_status = status
        row.delivery_error = _truncate(error, _MAX_ERROR_LENGTH) if error else None
        row.delivered_at = delivered_at
        db.commit()
    except Exception:  # noqa: BLE001 —— 状态回写失败不得影响主流程
        _rollback_quietly(db)
        LOG.exception("alert delivery status persist failed id=%s status=%s", alert_id, status)
    finally:
        _close_quietly(db)


def _safe_timeout(value: Any) -> float:
    try:
        timeout = float(value)
    except (TypeError, ValueError):
        return _DEFAULT_TIMEOUT_SEC
    return timeout if math.isfinite(timeout) and timeout > 0 else _DEFAULT_TIMEOUT_SEC


def _webhook_config(settings) -> tuple[str, float]:
    """优先使用飞书配置；兼容旧 ALERT_WEBHOOK_*，便于无停机迁移。"""
    feishu_url = str(getattr(settings, "feishu_webhook_url", "") or "").strip()
    if feishu_url:
        timeout = _safe_timeout(getattr(settings, "feishu_webhook_timeout_sec", _DEFAULT_TIMEOUT_SEC))
        return feishu_url, timeout
    legacy_url = str(getattr(settings, "alert_webhook_url", "") or "").strip()
    timeout = _safe_timeout(getattr(settings, "alert_webhook_timeout_sec", _DEFAULT_TIMEOUT_SEC))
    return legacy_url, timeout


def _feishu_signature(secret: str, timestamp: int) -> str:
    string_to_sign = f"{timestamp}\n{secret}".encode("utf-8")
    digest = hmac.new(string_to_sign, digestmod=hashlib.sha256).digest()
    return base64.b64encode(digest).decode("ascii")


def _format_extra(extra: dict[str, Any] | None) -> list[str]:
    if not extra:
        return []
    return [f"{key}：{value}" for key, value in sorted(extra.items())]


def build_feishu_payload(
    title: str,
    message: str,
    *,
    level: str,
    extra: dict[str, Any] | None,
    created_at: datetime,
    secret: str = "",
    timestamp: int | None = None,
) -> dict[str, Any]:
    """构造飞书自定义机器人的文本消息，并限制请求体大小。"""
    level_label = _LEVEL_LABELS.get(level, level)
    lines = [
        "【CDC 告警】",
        f"级别：{level_label}",
        f"标题：{title}",
        f"内容：{message}",
        f"来源：{_SOURCE}",
        f"时间：{created_at.isoformat(timespec='seconds')}Z",
    ]
    extra_lines = _format_extra(extra)
    if extra_lines:
        lines.extend(["附加信息：", *extra_lines])
    payload: dict[str, Any] = {
        "msg_type": "text",
        "content": {"text": _truncate_utf8("\n".join(lines), _MAX_FEISHU_TEXT_BYTES)},
    }
    if secret:
        signed_at = int(time.time()) if timestamp is None else timestamp
        payload["timestamp"] = str(signed_at)
        payload["sign"] = _feishu_signature(secret, signed_at)
    return payload


def _raise_for_feishu_error(response: httpx.Response) -> None:
    """飞书可能在 HTTP 200 中返回业务错误码，需要额外校验响应体。"""
    try:
        body = response.json()
    except ValueError as exc:
        raise RuntimeError("Feishu webhook returned a non-JSON response") from exc
    if not isinstance(body, dict):
        raise RuntimeError("Feishu webhook returned an invalid response body")
    if "code" in body:
        code = body["code"]
    elif "StatusCode" in body:
        code = body["StatusCode"]
    else:
        raise RuntimeError("Feishu webhook response did not contain a status code")
    if code in (0, "0"):
        return
    message = body.get("msg", body.get("StatusMessage", "unknown error"))
    raise RuntimeError(f"Feishu webhook rejected request: code={code}, message={message}")


def notify(
    title: str,
    message: str,
    *,
    level: str = LEVEL_WARNING,
    extra: dict[str, Any] | None = None,
) -> bool:
    """持久化并推送一条告警。

    告警总是先尝试写入 ``cdc_alert``。未启用或未配置飞书机器人时记录为
    ``skipped``；推送成功/失败分别记录为 ``sent`` / ``failed``。

    Returns:
        飞书机器人是否推送成功。持久化或状态回写失败只记日志，不改变投递结果。
    """
    try:
        settings = get_settings()
        created_at = now_utc_naive()
        safe_extra = _json_safe_extra(extra)
        alert_id = _create_alert(
            title=title,
            message=message,
            level=level,
            extra=safe_extra,
            created_at=created_at,
        )
        url, timeout = _webhook_config(settings)
        enabled = bool(getattr(settings, "alert_enabled", True))
    except Exception:  # noqa: BLE001 —— 告警准备失败不得影响主流程
        LOG.exception("alert preparation failed level=%s title=%s", level, _truncate(title, _MAX_TITLE_LENGTH))
        return False

    if not enabled or not url:
        reason = "alert disabled" if not enabled else "Feishu webhook not configured"
        _update_delivery(alert_id, STATUS_SKIPPED, error=reason)
        LOG.log(
            logging.WARNING if level == LEVEL_CRITICAL else logging.INFO,
            "alert(no feishu webhook) id=%s level=%s title=%s message=%s",
            alert_id,
            level,
            _truncate(title, _MAX_TITLE_LENGTH),
            message,
        )
        return False

    try:
        secret = str(getattr(settings, "feishu_webhook_secret", "") or "").strip()
        payload = build_feishu_payload(
            title,
            message,
            level=level,
            extra=safe_extra,
            created_at=created_at,
            secret=secret,
        )
        response = httpx.post(url, json=payload, timeout=timeout)
        response.raise_for_status()
        _raise_for_feishu_error(response)
    except Exception as exc:  # noqa: BLE001 —— 告警失败不得影响主流程
        _update_delivery(alert_id, STATUS_FAILED, error=str(exc))
        LOG.warning(
            "Feishu alert send failed id=%s level=%s title=%s: %s",
            alert_id,
            level,
            _truncate(title, _MAX_TITLE_LENGTH),
            exc,
        )
        return False

    try:
        delivered_at = now_utc_naive()
    except Exception:  # noqa: BLE001 —— 已成功投递，不因记录时间失败改变返回值
        LOG.exception("alert delivery timestamp failed id=%s", alert_id)
        delivered_at = None
    _update_delivery(alert_id, STATUS_SENT, delivered_at=delivered_at)
    LOG.info(
        "Feishu alert sent id=%s level=%s title=%s status=%s",
        alert_id,
        level,
        _truncate(title, _MAX_TITLE_LENGTH),
        response.status_code,
    )
    return True
