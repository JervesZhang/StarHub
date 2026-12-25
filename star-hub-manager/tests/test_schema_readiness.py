"""实例级 Schema 就绪：对齐表级 landing 信号，锁存后不回退。"""

from __future__ import annotations

import importlib.util
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from app.serialize import BINLOG_NOTE
from app.services.schema_readiness import _compute_schema_row


def _offset(*, pid: int, ts: datetime, committed: int, high: int, lag: int):
    return SimpleNamespace(
        partition_id=pid,
        collect_ts=ts,
        committed_offset=committed,
        high_watermark=high,
        lag=lag,
        group_state="STABLE",
    )


def _existing(*, is_ready: int):
    return SimpleNamespace(
        is_ready=is_ready,
        ready_at=datetime(2026, 8, 28, 8, 5) if is_ready else None,
        check_count=3,
        notes=None,
    )


def _load_ingestion_module():
    import sys

    path = (
        Path(__file__).resolve().parents[2]
        / "templates"
        / "dataphin"
        / "cdc_schema_ingestion"
        / "cdc_schema_ingestion_template.py"
    )
    name = "cdc_schema_ingestion_ut"
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    # dataclass 解析注解时要从 sys.modules 取模块命名空间。
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


class SchemaComputeRowTest(unittest.TestCase):
    key = "2026082712"

    def setUp(self):
        self.now = datetime.now(timezone.utc).replace(tzinfo=None)
        t1 = self.now
        t0 = self.now - timedelta(seconds=300)
        self.ok_rows = [
            _offset(pid=0, ts=t0, committed=10, high=10, lag=0),
            _offset(pid=0, ts=t1, committed=10, high=10, lag=0),
        ]

    def _row(self, **kwargs):
        base = dict(
            instance="i012",
            biz_hour_key=self.key,
            now=datetime(2026, 8, 27, 5, 10),
            healthy=True,
            health_notes="",
            offset_rows=self.ok_rows,
            existing=None,
            binlog_ok=True,
            binlog_since=datetime(2026, 8, 27, 5, 5),
            watermark_note=None,
        )
        base.update(kwargs)
        with patch("app.services.schema_readiness.get_settings") as gs:
            gs.return_value = SimpleNamespace(quiet_window_sec=300)
            return _compute_schema_row(**base)

    def test_ready_when_all_signals_pass(self):
        out = self._row()
        self.assertEqual(out["is_ready"], 1)
        self.assertEqual(out["watermark_passed"], 1)
        self.assertEqual(out["consumer_progressed"], 1)
        self.assertEqual(out["group_stable"], 1)
        self.assertEqual(out["quiet_window_passed"], 1)
        self.assertIsNotNone(out["ready_at"])

    def test_unhealthy_blocks_new_latch(self):
        out = self._row(
            healthy=False,
            health_notes="source unhealthy",
            existing=_existing(is_ready=0),
        )
        self.assertEqual(out["is_ready"], 0)
        self.assertIn("source unhealthy", out["notes"] or "")

    def test_unhealthy_does_not_unlatch(self):
        out = self._row(
            healthy=False,
            health_notes="source unhealthy",
            existing=_existing(is_ready=1),
            binlog_ok=False,
        )
        self.assertEqual(out["is_ready"], 1)
        self.assertEqual(out["watermark_passed"], 1)
        self.assertEqual(out["consumer_progressed"], 1)

    def test_binlog_not_caught_up(self):
        out = self._row(
            binlog_ok=False, watermark_note="binlog_not_caught_up:src"
        )
        self.assertEqual(out["is_ready"], 0)
        self.assertEqual(out["watermark_passed"], 0)
        self.assertIn(BINLOG_NOTE, out["notes"] or "")
        self.assertIn("binlog_not_caught_up:src", out["notes"] or "")

    def test_sample_floor_filters_stale_offsets(self):
        floor = datetime(2026, 8, 27, 5, 6)
        stale = _offset(
            pid=0, ts=floor - timedelta(seconds=10), committed=1, high=10, lag=9
        )
        fresh = _offset(
            pid=0, ts=floor + timedelta(seconds=10), committed=10, high=10, lag=0
        )
        out = self._row(offset_rows=[stale, fresh], binlog_since=floor)
        self.assertEqual(out["is_ready"], 1)
        self.assertEqual(out["consumer_progressed"], 1)


class SchemaWaitRetryTest(unittest.TestCase):
    def test_wait_retries_mysql_error_then_succeeds(self):
        mod = _load_ingestion_module()
        cfg = SimpleNamespace(
            instance_name="i012",
            biz_hour_key="2026082712",
            readiness_poll_interval_sec=1,
            readiness_wait_timeout_sec=10,
        )
        calls = {"n": 0}

        def flaky_query(_cfg):
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("transient")
            return True, "ready"

        with patch.object(mod, "query_schema_ready", side_effect=flaky_query), \
                patch.object(mod.time, "sleep") as sleep:
            mod.wait_schema_ready(cfg)
        self.assertEqual(calls["n"], 2)
        sleep.assert_called_once()

    def test_wait_timeout_includes_last_detail(self):
        mod = _load_ingestion_module()
        cfg = SimpleNamespace(
            instance_name="i012",
            biz_hour_key="2026082712",
            readiness_poll_interval_sec=5,
            readiness_wait_timeout_sec=1,
        )
        with patch.object(
            mod, "query_schema_ready", return_value=(False, "row_missing")
        ), patch.object(mod.time, "sleep"):
            with self.assertRaisesRegex(RuntimeError, "last=row_missing"):
                mod.wait_schema_ready(cfg)


if __name__ == "__main__":
    unittest.main()
