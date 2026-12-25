"""告警持久化与飞书机器人投递。"""

import base64
from datetime import datetime
import hashlib
import hmac
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from sqlalchemy import create_engine, delete, select
from sqlalchemy.orm import Session, sessionmaker

from app.models import CdcAlert
from app.services import alert

_NOW = datetime(2026, 9, 18, 3, 0, 0)
_SENT_AT = datetime(2026, 9, 18, 3, 0, 1)


def _settings(*, enabled: bool = True, url: str = "https://open.feishu.cn/webhook/test"):
    return SimpleNamespace(
        alert_enabled=enabled,
        feishu_webhook_url=url,
        feishu_webhook_secret="",
        feishu_webhook_timeout_sec=5.0,
        alert_webhook_url="",
        alert_webhook_timeout_sec=5.0,
    )


class AlertTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.engine = create_engine("sqlite+pysqlite:///:memory:")
        CdcAlert.__table__.create(cls.engine)
        cls.sessions = sessionmaker(bind=cls.engine, autoflush=False, autocommit=False)

    def setUp(self):
        with Session(self.engine) as db:
            db.execute(delete(CdcAlert))
            db.commit()

    def _rows(self) -> list[CdcAlert]:
        with Session(self.engine) as db:
            return list(db.scalars(select(CdcAlert).order_by(CdcAlert.id)))

    def test_disabled_alert_is_persisted_as_skipped(self):
        with (
            patch.object(alert, "session_factory", return_value=self.sessions),
            patch.object(alert, "get_settings", return_value=_settings(enabled=False)),
            patch.object(alert, "now_utc_naive", return_value=_NOW),
            patch.object(alert.httpx, "post") as post,
        ):
            sent = alert.notify("标题", "正文", level=alert.LEVEL_CRITICAL, extra={"schema": "demo"})

        self.assertFalse(sent)
        post.assert_not_called()
        row = self._rows()[0]
        self.assertEqual(alert.STATUS_SKIPPED, row.delivery_status)
        self.assertEqual("demo", row.extra_json["schema"])
        self.assertIsNone(row.delivered_at)

    def test_success_uses_feishu_payload_and_marks_sent(self):
        response = Mock(status_code=200)
        response.json.return_value = {"code": 0, "msg": "success"}
        response.raise_for_status.return_value = None
        with (
            patch.object(alert, "session_factory", return_value=self.sessions),
            patch.object(alert, "get_settings", return_value=_settings()),
            patch.object(alert, "now_utc_naive", side_effect=[_NOW, _SENT_AT]),
            patch.object(alert.httpx, "post", return_value=response) as post,
        ):
            sent = alert.notify("连接器停滞", "binlog 位点未推进", extra={"connector": "source-a"})

        self.assertTrue(sent)
        payload = post.call_args.kwargs["json"]
        self.assertEqual("text", payload["msg_type"])
        self.assertIn("【CDC 告警】", payload["content"]["text"])
        self.assertIn("connector：source-a", payload["content"]["text"])
        row = self._rows()[0]
        self.assertEqual(alert.STATUS_SENT, row.delivery_status)
        self.assertEqual(_SENT_AT, row.delivered_at)
        self.assertIsNone(row.delivery_error)

    def test_feishu_business_error_is_persisted(self):
        response = Mock(status_code=200)
        response.json.return_value = {"code": 19024, "msg": "Key Words Not Found"}
        response.raise_for_status.return_value = None
        with (
            patch.object(alert, "session_factory", return_value=self.sessions),
            patch.object(alert, "get_settings", return_value=_settings()),
            patch.object(alert, "now_utc_naive", return_value=_NOW),
            patch.object(alert.httpx, "post", return_value=response),
        ):
            sent = alert.notify("标题", "正文")

        self.assertFalse(sent)
        row = self._rows()[0]
        self.assertEqual(alert.STATUS_FAILED, row.delivery_status)
        self.assertIn("19024", row.delivery_error)

    def test_non_json_response_is_persisted_as_failed(self):
        response = Mock(status_code=200)
        response.json.side_effect = ValueError("not JSON")
        response.raise_for_status.return_value = None
        with (
            patch.object(alert, "session_factory", return_value=self.sessions),
            patch.object(alert, "get_settings", return_value=_settings()),
            patch.object(alert, "now_utc_naive", return_value=_NOW),
            patch.object(alert.httpx, "post", return_value=response),
        ):
            sent = alert.notify("标题", "正文")

        self.assertFalse(sent)
        row = self._rows()[0]
        self.assertEqual(alert.STATUS_FAILED, row.delivery_status)
        self.assertIn("non-JSON", row.delivery_error)

    def test_legacy_webhook_config_remains_compatible(self):
        settings = _settings(url="")
        settings.alert_webhook_url = "https://open.feishu.cn/webhook/legacy"
        settings.alert_webhook_timeout_sec = 7.0
        self.assertEqual((settings.alert_webhook_url, 7.0), alert._webhook_config(settings))

    def test_invalid_timeout_falls_back_to_default(self):
        settings = _settings()
        settings.feishu_webhook_timeout_sec = "invalid"
        self.assertEqual((settings.feishu_webhook_url, 5.0), alert._webhook_config(settings))
        settings.feishu_webhook_timeout_sec = -1
        self.assertEqual((settings.feishu_webhook_url, 5.0), alert._webhook_config(settings))

    def test_signed_payload_contains_timestamp_and_signature(self):
        payload = alert.build_feishu_payload(
            "标题",
            "正文",
            level=alert.LEVEL_WARNING,
            extra=None,
            created_at=_NOW,
            secret="secret",
            timestamp=123,
        )
        expected = base64.b64encode(
            hmac.new(b"123\nsecret", digestmod=hashlib.sha256).digest()
        ).decode("ascii")
        self.assertEqual("123", payload["timestamp"])
        self.assertEqual(expected, payload["sign"])

    def test_feishu_payload_is_truncated_by_utf8_bytes(self):
        payload = alert.build_feishu_payload(
            "超长告警",
            "中" * 20_000,
            level=alert.LEVEL_WARNING,
            extra=None,
            created_at=_NOW,
        )
        text = payload["content"]["text"]
        self.assertLessEqual(len(text.encode("utf-8")), alert._MAX_FEISHU_TEXT_BYTES)
        self.assertTrue(text.endswith(alert._TRUNCATED_SUFFIX))

    def test_database_field_lengths_are_bounded(self):
        with (
            patch.object(alert, "session_factory", return_value=self.sessions),
            patch.object(alert, "get_settings", return_value=_settings(enabled=False)),
            patch.object(alert, "now_utc_naive", return_value=_NOW),
        ):
            alert.notify("题" * 600, "正文", level="custom-level-that-is-too-long")

        row = self._rows()[0]
        self.assertEqual(alert._MAX_TITLE_LENGTH, len(row.title))
        self.assertEqual(alert._MAX_LEVEL_LENGTH, len(row.level))

    def test_database_failure_does_not_block_feishu_delivery(self):
        response = Mock(status_code=200)
        response.json.return_value = {"code": 0}
        response.raise_for_status.return_value = None
        with (
            patch.object(alert, "session_factory", side_effect=RuntimeError("database unavailable")),
            patch.object(alert, "get_settings", return_value=_settings()),
            patch.object(alert, "now_utc_naive", side_effect=[_NOW, _SENT_AT]),
            patch.object(alert.httpx, "post", return_value=response) as post,
        ):
            sent = alert.notify("标题", "正文")

        self.assertTrue(sent)
        post.assert_called_once()

    def test_delivery_status_failure_does_not_change_send_result(self):
        response = Mock(status_code=200)
        response.json.return_value = {"code": 0}
        response.raise_for_status.return_value = None
        factory = Mock(side_effect=[self.sessions, RuntimeError("database unavailable")])
        with (
            patch.object(alert, "session_factory", factory),
            patch.object(alert, "get_settings", return_value=_settings()),
            patch.object(alert, "now_utc_naive", side_effect=[_NOW, _SENT_AT]),
            patch.object(alert.httpx, "post", return_value=response),
        ):
            sent = alert.notify("标题", "正文")

        self.assertTrue(sent)
        row = self._rows()[0]
        self.assertEqual(alert.STATUS_PENDING, row.delivery_status)


if __name__ == "__main__":
    unittest.main()
