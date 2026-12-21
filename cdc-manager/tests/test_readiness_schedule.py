"""就绪评估：跟随采集节拍，分区时区分钟 >= READINESS_EVAL_START_MINUTE 才评上一小时。"""

from __future__ import annotations

import unittest
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

from app.services.readiness import (
    hour_all_partition_ready,
    readiness_eval_gate,
    readiness_eval_interval_min,
    target_eval_hour_key,
)

_TZ = ZoneInfo("Asia/Shanghai")


def _local(h: int, m: int, s: int = 0) -> datetime:
    return datetime(2026, 9, 7, h, m, s, tzinfo=_TZ)


class ReadinessEvalGateTest(unittest.TestCase):
    def test_before_start_minute_not_due(self):
        self.assertFalse(readiness_eval_gate(_local(10, 0)))
        self.assertFalse(readiness_eval_gate(_local(10, 4, 59)))

    def test_from_start_minute_due_every_tick(self):
        # 不再要求整分钟槽位对齐：起评分之后任意秒都允许评估。
        self.assertTrue(readiness_eval_gate(_local(10, 5)))
        self.assertTrue(readiness_eval_gate(_local(10, 7, 1)))
        self.assertTrue(readiness_eval_gate(_local(10, 55, 30)))
        self.assertTrue(readiness_eval_gate(_local(10, 59, 59)))

    def test_throttle_default_follows_tick(self):
        self.assertEqual(readiness_eval_interval_min(), 0)

    def test_target_hour_is_previous_hour(self):
        self.assertEqual(target_eval_hour_key(_local(10, 3, 20)), "2026090709")
        self.assertEqual(target_eval_hour_key(_local(10, 59, 0)), "2026090709")
        self.assertEqual(target_eval_hour_key(_local(11, 0, 5)), "2026090710")


class HourLandingReadyTest(unittest.TestCase):
    def _table(self, first="2026090709"):
        return SimpleNamespace(
            instance_name="i012",
            schema_name="bigdata",
            table_name="t1",
            first_hour_key=first,
        )

    def _ready_row(self, landing_ready=1, is_ready=0):
        return SimpleNamespace(
            src_instance="i012",
            src_schema="bigdata",
            src_table="t1",
            landing_ready=landing_ready,
            is_ready=is_ready,
        )

    @patch("app.services.readiness.cache")
    def test_all_ready(self, cache):
        cache.enabled_tables.return_value = [self._table()]
        db = MagicMock()
        db.scalars.return_value.all.return_value = [self._ready_row(landing_ready=1, is_ready=1)]
        self.assertTrue(hour_all_partition_ready(db, "2026090709"))

    @patch("app.services.readiness.cache")
    def test_missing_row(self, cache):
        cache.enabled_tables.return_value = [self._table()]
        db = MagicMock()
        db.scalars.return_value.all.return_value = []
        self.assertFalse(hour_all_partition_ready(db, "2026090709"))

    @patch("app.services.readiness.cache")
    def test_init_round_no_longer_force_blocks_landed(self, cache):
        """双 connector：整库闸不再因 init 轮次对已就绪行强制 false。"""
        cache.enabled_tables.return_value = [self._table()]
        db = MagicMock()
        db.scalars.return_value.all.return_value = [self._ready_row(landing_ready=1, is_ready=1)]
        self.assertTrue(hour_all_partition_ready(db, "2026090709"))

    @patch("app.services.readiness.cache")
    def test_future_first_hour_not_responsible(self, cache):
        cache.enabled_tables.return_value = [self._table("2026090712")]
        db = MagicMock()
        self.assertTrue(hour_all_partition_ready(db, "2026090709"))
        db.scalars.assert_not_called()

    @patch("app.services.readiness.cache")
    def test_partition_ready_requires_is_ready(self, cache):
        cache.enabled_tables.return_value = [self._table()]
        db = MagicMock()
        # landing 已就绪但 ODS 尚未消费（is_ready=0）→ 分区未就绪
        db.scalars.return_value.all.return_value = [self._ready_row(landing_ready=1, is_ready=0)]
        self.assertFalse(hour_all_partition_ready(db, "2026090709"))
        db.scalars.return_value.all.return_value = [self._ready_row(landing_ready=1, is_ready=1)]
        self.assertTrue(hour_all_partition_ready(db, "2026090709"))


if __name__ == "__main__":
    unittest.main()
