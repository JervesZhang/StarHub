"""Kafka offset 采集：分区发现、批量管理查询与行构建。"""

from __future__ import annotations

import unittest
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import patch

from app.services.offsets import (
    _Part,
    _chunks,
    _list_group_committed,
    _plan_rows,
    _table_from_topic,
)


class TableFromTopicTest(unittest.TestCase):
    def test_prefix(self):
        self.assertEqual(_table_from_topic("cdc.i1.db.orders", "cdc.i1.db."), "orders")

    def test_fallback(self):
        self.assertEqual(_table_from_topic("other.orders", "cdc.i1.db."), "orders")


class ChunksTest(unittest.TestCase):
    def test_split(self):
        self.assertEqual(list(_chunks([1, 2, 3, 4, 5], 2)), [[1, 2], [3, 4], [5]])

    def test_empty(self):
        self.assertEqual(list(_chunks([], 10)), [])


class ListGroupCommittedTest(unittest.TestCase):
    def test_queries_one_group_per_request(self):
        calls: list[int] = []

        class FakeReq:
            def __init__(self, gid):
                self.group_id = gid

        class Admin:
            def list_consumer_group_offsets(self, reqs):
                calls.append(len(reqs))
                gid = reqs[0].group_id
                tp = SimpleNamespace(topic="t", partition=0, offset=7, error=None)
                fut = SimpleNamespace(
                    result=lambda timeout=None: SimpleNamespace(topic_partitions=[tp])
                )
                return {gid: fut}

        with patch("confluent_kafka.ConsumerGroupTopicPartitions", FakeReq):
            out = _list_group_committed(Admin(), ["g1", "g2", "g3"], timeout=5)
        self.assertEqual(calls, [1, 1, 1])
        self.assertEqual(out["g1"][("t", 0)], 7)
        self.assertEqual(len(out), 3)


class PlanRowsTest(unittest.TestCase):
    def test_builds_offset_rows_without_message_poll(self):
        ts = datetime(2026, 9, 8, 1, 0, 0)
        parts = [
            _Part("i", "db", "a", "cdc.i.db.a", 0, "g1", "STABLE", 10),
            _Part("i", "db", "b", "cdc.i.db.b", 0, "g1", "STABLE", 5),
        ]
        low_high = {
            ("cdc.i.db.a", 0): (0, 10),
            ("cdc.i.db.b", 0): (0, 20),
        }
        rows = _plan_rows(parts, low_high, ts)
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["lag"], 0)
        self.assertEqual(rows[1]["lag"], 15)
        self.assertNotIn("committed_ts", rows[0])

    def test_missing_low_high_skipped(self):
        ts = datetime(2026, 9, 8, 1, 0, 0)
        parts = [_Part("i", "db", "a", "cdc.i.db.a", 0, "g1", "STABLE", 1)]
        self.assertEqual(_plan_rows(parts, {}, ts), [])


if __name__ == "__main__":
    unittest.main()
