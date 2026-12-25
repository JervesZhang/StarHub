from __future__ import annotations

from datetime import datetime
import unittest
from typing import Any, cast

from fastapi import HTTPException
from sqlalchemy import create_engine, delete
from sqlalchemy.orm import Session, sessionmaker

from app.models import CdcAlert
from app.routers.alerts import get_alert, list_alerts


class AlertsRouterTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.engine = create_engine("sqlite+pysqlite:///:memory:")
        CdcAlert.__table__.create(cls.engine)
        cls.sessions = sessionmaker(bind=cls.engine, autoflush=False, autocommit=False)

    def setUp(self):
        with Session(self.engine) as db:
            db.execute(delete(CdcAlert))
            db.add_all(
                [
                    CdcAlert(
                        source="connector_monitor",
                        level="critical",
                        title="Connector 健康检查失败",
                        message="source-a 连续三次失败",
                        extra_json={"connector": "extra-only-key"},
                        delivery_status="sent",
                        created_at=datetime(2026, 9, 18, 3, 0, 0),
                        delivered_at=datetime(2026, 9, 18, 3, 0, 1),
                    ),
                    CdcAlert(
                        source="warehouse_load",
                        level="warning",
                        title="ODS 加载延迟",
                        message="orders 分区尚未完成",
                        extra_json={"table": "orders"},
                        delivery_status="failed",
                        delivery_error="HTTP 429",
                        created_at=datetime(2026, 9, 18, 4, 0, 0),
                    ),
                    CdcAlert(
                        source="onboard_snapshot",
                        level="info",
                        title="初始化完成",
                        message="customer 表初始化完成",
                        extra_json={"table": "customer"},
                        delivery_status="skipped",
                        created_at=datetime(2026, 9, 17, 4, 0, 0),
                    ),
                ]
            )
            db.commit()

    def _list(self, db: Session, **overrides: Any):
        params = {
            "keyword": None,
            "level": None,
            "delivery_status": None,
            "start_at": None,
            "end_at": None,
            "limit": 20,
            "offset": 0,
            "db": db,
            "_user": cast(Any, None),
        }
        params.update(overrides)
        return list_alerts(**params)

    def test_list_orders_and_paginates(self):
        with self.sessions() as db:
            result = self._list(db, limit=2)
            second_page = self._list(db, limit=2, offset=2)

        self.assertEqual(2, result["count"])
        self.assertEqual(3, result["total"])
        self.assertEqual(
            ["ODS 加载延迟", "Connector 健康检查失败"],
            [r["title"] for r in result["items"]],
        )
        self.assertIn("+08:00", result["items"][0]["created_at"])
        self.assertEqual(1, second_page["count"])
        self.assertEqual("初始化完成", second_page["items"][0]["title"])

    def test_filters_keyword_level_delivery_and_time(self):
        with self.sessions() as db:
            keyword_results = {
                "title": self._list(db, keyword="健康检查"),
                "message": self._list(db, keyword="尚未完成"),
                "source": self._list(db, keyword="onboard_snapshot"),
                "extra_json": self._list(db, keyword="extra-only-key"),
            }
            filtered_result = self._list(
                db,
                level="critical",
                delivery_status="sent",
                start_at="2026-09-18T10:00:00+08:00",
                end_at="2026-09-18T12:00:00+08:00",
            )

        self.assertEqual(
            {
                "title": "Connector 健康检查失败",
                "message": "ODS 加载延迟",
                "source": "初始化完成",
                "extra_json": "Connector 健康检查失败",
            },
            {key: value["items"][0]["title"] for key, value in keyword_results.items()},
        )
        self.assertTrue(all(value["total"] == 1 for value in keyword_results.values()))
        self.assertEqual(1, filtered_result["total"])
        self.assertEqual("connector_monitor", filtered_result["items"][0]["source"])

    def test_invalid_time_range_returns_400(self):
        with self.sessions() as db, self.assertRaises(HTTPException) as caught:
            self._list(
                db,
                start_at="2026-09-18T12:00:00+08:00",
                end_at="2026-09-18T10:00:00+08:00",
            )

        self.assertEqual(400, caught.exception.status_code)

    def test_time_filter_requires_timezone(self):
        with self.sessions() as db, self.assertRaises(HTTPException) as caught:
            self._list(db, start_at="2026-09-18T10:00:00")

        self.assertEqual(400, caught.exception.status_code)

    def test_get_detail_and_not_found(self):
        with self.sessions() as db:
            alert_id = self._list(db, limit=1)["items"][0]["id"]
            row = get_alert(alert_id, db, cast(Any, None))
            self.assertEqual("ODS 加载延迟", row["title"])
            with self.assertRaises(HTTPException) as caught:
                get_alert(999999, db, cast(Any, None))

        self.assertEqual(404, caught.exception.status_code)


if __name__ == "__main__":
    unittest.main()