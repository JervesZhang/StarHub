"""发送一条真实的飞书机器人测试消息。

默认从 star-hub-manager/.env 读取 FEISHU_WEBHOOK_URL、FEISHU_WEBHOOK_SECRET
和 FEISHU_WEBHOOK_TIMEOUT_SEC。默认只测试消息构造与 webhook 投递，不访问
MySQL；传入 --persist 可调用 alert.notify() 测试完整的持久化和投递流程。
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

# 允许直接执行：python scripts/test_feishu_alert.py
_PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

import httpx

from app.config import get_settings
from app.services.alert import (
    LEVEL_CRITICAL,
    LEVEL_INFO,
    LEVEL_WARNING,
    _raise_for_feishu_error,
    _safe_timeout,
    _webhook_config,
    build_feishu_payload,
    notify,
)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="发送一条真实的飞书 CDC 告警测试消息。",
    )
    parser.add_argument(
        "--webhook-url",
        help="飞书机器人 webhook；省略时读取 FEISHU_WEBHOOK_URL。",
    )
    parser.add_argument(
        "--secret",
        help="机器人签名密钥；省略时读取 FEISHU_WEBHOOK_SECRET。",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        help="请求超时秒数；省略时读取 FEISHU_WEBHOOK_TIMEOUT_SEC。",
    )
    parser.add_argument("--title", default="飞书通知功能测试")
    parser.add_argument(
        "--message",
        default="这是一条由 star-hub-manager 发送的测试告警。收到此消息表示飞书 webhook 工作正常。",
    )
    parser.add_argument(
        "--level",
        choices=(LEVEL_INFO, LEVEL_WARNING, LEVEL_CRITICAL),
        default=LEVEL_INFO,
    )
    parser.add_argument(
        "--persist",
        action="store_true",
        help="调用 alert.notify() 测试 MySQL cdc_alert 持久化和飞书投递完整流程。",
    )
    return parser.parse_args()


def _send_directly(
    *,
    webhook_url: str,
    secret: str,
    timeout: float,
    title: str,
    message: str,
    level: str,
) -> bool:
    created_at = datetime.now(timezone.utc).replace(tzinfo=None)
    payload = build_feishu_payload(
        title,
        message,
        level=level,
        extra={"test": True, "script": Path(__file__).name},
        created_at=created_at,
        secret=secret,
    )
    response = httpx.post(webhook_url, json=payload, timeout=timeout)
    response.raise_for_status()
    _raise_for_feishu_error(response)
    print(f"飞书测试消息发送成功（HTTP {response.status_code}，未写入 MySQL）。")
    return True


def _send_with_persistence(
    *,
    webhook_url: str,
    secret: str,
    timeout: float,
    title: str,
    message: str,
    level: str,
) -> bool:
    # 仅修改当前测试进程，避免要求用户把 webhook 写入仓库文件。
    os.environ["ALERT_ENABLED"] = "true"
    os.environ["FEISHU_WEBHOOK_URL"] = webhook_url
    os.environ["FEISHU_WEBHOOK_SECRET"] = secret
    os.environ["FEISHU_WEBHOOK_TIMEOUT_SEC"] = str(timeout)
    get_settings.cache_clear()
    sent = notify(
        title,
        message,
        level=level,
        extra={"test": True, "script": Path(__file__).name, "persist": True},
    )
    if sent:
        print("alert.notify() 返回发送成功；请在 MySQL cdc_alert 中确认持久化记录。")
    return sent


def main() -> int:
    args = _parse_args()
    settings = get_settings()
    configured_url, configured_timeout = _webhook_config(settings)
    webhook_url = str(args.webhook_url or configured_url or "").strip()
    if not webhook_url:
        print(
            "未提供飞书 webhook。请设置 FEISHU_WEBHOOK_URL，"
            "或传入 --webhook-url。",
            file=sys.stderr,
        )
        return 2

    configured_secret = str(getattr(settings, "feishu_webhook_secret", "") or "").strip()
    secret = configured_secret if args.secret is None else args.secret.strip()
    timeout = configured_timeout if args.timeout is None else _safe_timeout(args.timeout)

    try:
        if args.persist:
            sent = _send_with_persistence(
                webhook_url=webhook_url,
                secret=secret,
                timeout=timeout,
                title=args.title,
                message=args.message,
                level=args.level,
            )
        else:
            sent = _send_directly(
                webhook_url=webhook_url,
                secret=secret,
                timeout=timeout,
                title=args.title,
                message=args.message,
                level=args.level,
            )
    except Exception as exc:  # noqa: BLE001 - CLI 需要统一展示网络、数据库和飞书业务错误
        print(f"飞书测试消息发送失败：{exc}", file=sys.stderr)
        return 1

    if not sent:
        print(
            "完整告警流程返回失败，请查看 star-hub-manager 日志及 cdc_alert.delivery_error。",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

