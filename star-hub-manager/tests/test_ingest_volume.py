"""接入数据量曲线：粒度、bucket 与补零。"""

from __future__ import annotations

import unittest

from app.services.load_records import (
    INGEST_VOLUME_HOUR_GRAIN_MAX,
    MAX_INGEST_VOLUME_DAYS,
    MAX_INGEST_VOLUME_HOURS,
    fill_ingest_volume_points,
    ingest_volume_buckets,
    ingest_volume_grain,
    ingest_volume_hour_count,
)
from app.tz import hour_key_range


class IngestVolumeGrainTest(unittest.TestCase):
    def test_hour_when_week(self):
        self.assertEqual(ingest_volume_grain(1), "hour")
        self.assertEqual(ingest_volume_grain(INGEST_VOLUME_HOUR_GRAIN_MAX), "hour")

    def test_day_when_over_week(self):
        self.assertEqual(ingest_volume_grain(INGEST_VOLUME_HOUR_GRAIN_MAX + 1), "day")
        self.assertEqual(ingest_volume_grain(MAX_INGEST_VOLUME_HOURS), "day")

    def test_empty_rejected(self):
        with self.assertRaises(ValueError):
            ingest_volume_grain(0)


class IngestVolumeBucketTest(unittest.TestCase):
    def test_hour_buckets(self):
        keys = ingest_volume_buckets("2026090100", "2026090103", "hour")
        self.assertEqual(keys, ["2026090100", "2026090101", "2026090102", "2026090103"])

    def test_day_buckets(self):
        keys = ingest_volume_buckets("2026090100", "2026090323", "day")
        self.assertEqual(keys, ["20260901", "20260902", "20260903"])

    def test_month_span_ok(self):
        n = ingest_volume_hour_count("2026080800", "2026090723")
        self.assertEqual(n, MAX_INGEST_VOLUME_HOURS)
        self.assertEqual(ingest_volume_grain(n), "day")
        days = ingest_volume_buckets("2026080800", "2026090723", "day")
        self.assertEqual(len(days), MAX_INGEST_VOLUME_DAYS)
        self.assertEqual(days[0], "20260808")
        self.assertEqual(days[-1], "20260907")
        keys = hour_key_range(
            "2026080800", "2026090723", max_hours=MAX_INGEST_VOLUME_HOURS
        )
        self.assertEqual(len(keys), MAX_INGEST_VOLUME_HOURS)

    def test_over_month_rejected(self):
        with self.assertRaises(ValueError):
            ingest_volume_hour_count("2026080700", "2026090723")
        with self.assertRaises(ValueError):
            hour_key_range(
                "2026080700", "2026090723", max_hours=MAX_INGEST_VOLUME_HOURS
            )

    def test_from_after_to_rejected(self):
        with self.assertRaises(ValueError):
            ingest_volume_hour_count("2026090200", "2026090100")


class FillPointsTest(unittest.TestCase):
    def test_fill_zeros(self):
        points = fill_ingest_volume_points(
            ["20260901", "20260902", "20260903"],
            {"20260901": 10, "20260903": 4},
        )
        self.assertEqual(
            points,
            [
                {"bucket": "20260901", "rows": 10},
                {"bucket": "20260902", "rows": 0},
                {"bucket": "20260903", "rows": 4},
            ],
        )


if __name__ == "__main__":
    unittest.main()
