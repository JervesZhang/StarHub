"""初始化门闸/binlog 闸不得解开已落地、不得因当前 lag 把 ① 打回去。"""

from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from app.serialize import (
    BINLOG_NOTE,
    INIT_HOLD_NOTE,
    readiness_out,
    readiness_out_with_gate,
)
from app.services.readiness import _compute_row


def _offset(*, pid: int, ts: datetime, committed: int, high: int, lag: int):
    return SimpleNamespace(
        partition_id=pid,
        collect_ts=ts,
        committed_offset=committed,
        high_watermark=high,
        lag=lag,
        group_state="STABLE",
    )


def _existing(*, landing_ready: int):
    return SimpleNamespace(
        landing_ready=landing_ready,
        landing_ready_at=datetime(2026, 8, 28, 8, 5),
        ods_consumed=0,
        is_ready=0,
        ready_at=None,
        last_stg_ingest_ts=None,
        last_ods_ingest_ts=None,
        stg_row_count=None,
        ods_row_count=None,
        check_count=4,
        consumer_progressed=0,
        group_stable=0,
        watermark_passed=0,
        quiet_window_passed=1,
        notes=INIT_HOLD_NOTE,
        src_instance="i012",
        src_schema="bigdata",
        src_table="ods_shopify_order",
        biz_hour_key="2026082712",
        partition_dt=None,
        partition_hr=None,
        connector_healthy=1,
        last_oss_modified_ts=None,
        oss_object_count=None,
        quiet_window_sec=300,
        check_ts=None,
    )


class ComputeRowLatchTest(unittest.TestCase):
    key = "2026082712"

    def setUp(self):
        self.now = datetime.now(timezone.utc).replace(tzinfo=None)
        t1 = self.now
        t0 = self.now - timedelta(seconds=300)
        self.lag_rows = [
            _offset(
                pid=0,
                ts=t1,
                committed=100,
                high=176,
                lag=76,
            ),
            _offset(
                pid=0,
                ts=t0,
                committed=50,
                high=90,
                lag=40,
            ),
        ]

    # 门闸：本表在 init 清单且轮次启动不晚于该小时结束 → 挡住新锁存。
    # 2026082712（Asia/Shanghai）小时结束 = 2026-08-27 05:00 UTC；启动时间取 UTC naive。
    BLOCKED_GATE = {
        "binlog_ok": True,
        "init_table_blocked": True,
        "init_started_at": datetime(2026, 8, 27, 4, 30),
    }
    # 无门闸且 binlog 已追平：允许锁存。
    OPEN_GATE = {
        "binlog_ok": True,
        "init_table_blocked": False,
        "init_started_at": None,
    }

    def _row(self, **kwargs):
        base = dict(
            instance="i012",
            schema="bigdata",
            table="ods_shopify_order",
            biz_hour_key=self.key,
            now=self.now,
            healthy=True,
            health_notes="",
            offset_rows=self.lag_rows,
            existing=_existing(landing_ready=1),
            load_stg=None,
            load_ods=None,
            first_hour_key=None,
            gate=self.BLOCKED_GATE,
        )
        base.update(kwargs)
        return _compute_row(**base)

    def test_init_gate_does_not_unlock_landed(self):
        out = self._row(gate=self.BLOCKED_GATE, offset_rows=[])
        self.assertEqual(out["landing_ready"], 1)
        self.assertEqual(out["consumer_progressed"], 1)
        self.assertEqual(out["group_stable"], 1)
        self.assertEqual(out["watermark_passed"], 1)
        self.assertNotIn(INIT_HOLD_NOTE, out["notes"] or "")

    def test_lag_does_not_flip_signal1_when_landed(self):
        out = self._row(gate=self.BLOCKED_GATE, offset_rows=self.lag_rows)
        self.assertEqual(out["landing_ready"], 1)
        self.assertEqual(out["watermark_passed"], 1)

    def test_init_gate_blocks_new_latch(self):
        out = self._row(
            gate=self.BLOCKED_GATE,
            existing=_existing(landing_ready=0),
        )
        self.assertEqual(out["landing_ready"], 0)
        self.assertIn(INIT_HOLD_NOTE, out["notes"] or "")

    def test_init_round_without_table_flag_does_not_block(self):
        """双 connector：同库其它表不在 init 清单时不挡锁存。"""
        out = self._row(
            gate={
                "binlog_ok": True,
                "init_table_blocked": False,
                "init_started_at": datetime(2026, 8, 27, 4, 30),
            },
            existing=_existing(landing_ready=0),
        )
        self.assertEqual(out["landing_ready"], 1)

    def test_no_gate_can_latch(self):
        out = self._row(
            gate=self.OPEN_GATE,
            existing=_existing(landing_ready=0),
        )
        self.assertEqual(out["landing_ready"], 1)
        self.assertEqual(out["consumer_progressed"], 1)
        self.assertEqual(out["watermark_passed"], 1)

    def test_binlog_not_caught_up_blocks_new_latch(self):
        out = self._row(
            gate={"binlog_ok": False, "init_started_at": None},
            existing=_existing(landing_ready=0),
        )
        self.assertEqual(out["landing_ready"], 0)
        self.assertEqual(out["watermark_passed"], 0)
        self.assertIn(BINLOG_NOTE, out["notes"] or "")

    def test_binlog_not_caught_up_keeps_landed(self):
        out = self._row(gate={"binlog_ok": False, "init_started_at": None})
        self.assertEqual(out["landing_ready"], 1)
        self.assertEqual(out["watermark_passed"], 1)
        self.assertNotIn(BINLOG_NOTE, out["notes"] or "")

    def test_sample_floor_filters_stale_offsets(self):
        # lag 判定只用 binlog 追平 / init 结束之后采集的样本：旧样本被过滤后不足两份 → 不锁存。
        out = self._row(
            gate={
                "binlog_ok": True,
                "init_started_at": None,
                "binlog_since": self.now + timedelta(seconds=1),
            },
            existing=_existing(landing_ready=0),
        )
        self.assertEqual(out["landing_ready"], 0)
        self.assertIn("offset_snapshots_insufficient", out["notes"] or "")

    def test_init_finished_at_floor_filters_offsets(self):
        out = self._row(
            gate={
                "binlog_ok": True,
                "init_started_at": None,
                "init_finished_at": self.now - timedelta(seconds=60),
            },
            existing=_existing(landing_ready=0),
        )
        # t0 样本（now-300s）被过滤，仅剩 t1 → 样本不足。
        self.assertEqual(out["landing_ready"], 0)
        self.assertIn("offset_snapshots_insufficient", out["notes"] or "")

    def test_single_sample_lag_zero_latches(self):
        # 3.1/3.2 成立后仅剩一份 lag==0 样本：已追平，无需再等第二份即可锁存。
        rows = [
            _offset(
                pid=0,
                ts=self.now,
                committed=176,
                high=176,
                lag=0,
            )
        ]
        out = self._row(
            gate=self.OPEN_GATE,
            existing=_existing(landing_ready=0),
            offset_rows=rows,
        )
        self.assertEqual(out["landing_ready"], 1)
        self.assertEqual(out["consumer_progressed"], 1)
        self.assertNotIn("offset_snapshots_insufficient", out["notes"] or "")

    def test_lag_gt_zero_gate_is_first_high_watermark(self):
        # lag>0 时门闸取「3.1/3.2 成立后第一份 offset」的 high_watermark（t0=100），
        # 而非倒数第二份（t1=250）。latest(t2) committed=160 越过 100 即锁存。
        rows = [
            _offset(
                pid=0,
                ts=self.now - timedelta(seconds=600),
                committed=90,
                high=100,
                lag=10,
            ),
            _offset(
                pid=0,
                ts=self.now - timedelta(seconds=300),
                committed=150,
                high=250,
                lag=100,
            ),
            _offset(
                pid=0,
                ts=self.now,
                committed=160,
                high=250,
                lag=90,
            ),
        ]
        out = self._row(
            gate=self.OPEN_GATE,
            existing=_existing(landing_ready=0),
            offset_rows=rows,
        )
        self.assertEqual(out["landing_ready"], 1)
        self.assertEqual(out["consumer_progressed"], 1)
        self.assertNotIn("offset_snapshots_insufficient", out["notes"] or "")

    def test_lag_gt_zero_single_sample_insufficient(self):
        # lag>0 且仅一份样本：第一份即最新，尚无比对的第二份 → 样本不足。
        rows = [
            _offset(
                pid=0,
                ts=self.now,
                committed=90,
                high=176,
                lag=86,
            )
        ]
        out = self._row(
            gate=self.OPEN_GATE,
            existing=_existing(landing_ready=0),
            offset_rows=rows,
        )
        self.assertEqual(out["landing_ready"], 0)
        self.assertEqual(out["consumer_progressed"], 0)
        self.assertIn("offset_snapshots_insufficient", out["notes"] or "")


class Signal3OdsConsumedTest(unittest.TestCase):
    ready_at = datetime(2026, 8, 28, 8, 5)

    def _call(self, **kwargs):
        from app.services.readiness import _signal3_ods_consumed

        base = dict(
            landing_ready=1,
            landing_ready_at=self.ready_at,
            load_ods=None,
        )
        base.update(kwargs)
        return _signal3_ods_consumed(**base)

    def test_no_load_record_does_not_pass(self):
        self.assertEqual(self._call(load_ods=None), 0)

    def test_ok_record_passes(self):
        rec = SimpleNamespace(status="ok", loaded_at=self.ready_at + timedelta(minutes=10))
        self.assertEqual(self._call(load_ods=rec), 1)

    def test_skipped_empty_hour_passes(self):
        rec = SimpleNamespace(status="skipped", loaded_at=self.ready_at + timedelta(minutes=1))
        self.assertEqual(self._call(load_ods=rec), 1)

    def test_failed_record_does_not_pass(self):
        rec = SimpleNamespace(status="failed", loaded_at=self.ready_at + timedelta(minutes=10))
        self.assertEqual(self._call(load_ods=rec), 0)

    def test_loaded_before_landing_does_not_pass(self):
        rec = SimpleNamespace(status="ok", loaded_at=self.ready_at - timedelta(minutes=1))
        self.assertEqual(self._call(load_ods=rec), 0)

    def test_landed_without_ready_at_passes_with_record(self):
        rec = SimpleNamespace(status="ok", loaded_at=self.ready_at)
        self.assertEqual(self._call(load_ods=rec, landing_ready_at=None), 1)

    def test_landed_without_ready_at_still_needs_record(self):
        self.assertEqual(self._call(load_ods=None, landing_ready_at=None), 0)

    def test_aware_loaded_at_compares_in_utc(self):
        rec = SimpleNamespace(
            status="ok",
            loaded_at=self.ready_at.replace(tzinfo=timezone.utc),
        )
        self.assertEqual(self._call(load_ods=rec), 1)

    def test_reset_ods_signal3_clears_latch(self):
        from app.services.readiness import reset_ods_signal3

        row = SimpleNamespace(
            ods_consumed=1,
            is_ready=1,
            ready_at=self.ready_at,
            last_ods_ingest_ts=self.ready_at,
            ods_row_count=9,
            landing_ready=1,
            check_ts=None,
        )
        reset_ods_signal3(row)
        self.assertEqual(row.ods_consumed, 0)
        self.assertEqual(row.is_ready, 0)
        self.assertIsNone(row.ready_at)
        self.assertIsNone(row.last_ods_ingest_ts)
        self.assertIsNone(row.ods_row_count)
        self.assertEqual(row.landing_ready, 1)
        self.assertIsNotNone(row.check_ts)




class ReadinessOutTest(unittest.TestCase):
    def test_landed_masks_stale_signal1(self):
        row = _existing(landing_ready=1)
        row.consumer_progressed = 0
        row.group_stable = 0
        row.watermark_passed = 0
        row.notes = INIT_HOLD_NOTE
        out = readiness_out(row)
        self.assertTrue(out["landing_ready"])
        self.assertTrue(out["consumer_progressed"])
        self.assertTrue(out["group_stable"])
        self.assertTrue(out["watermark_passed"])
        self.assertNotIn("global_watermark_ms", out)
        self.assertNotIn("global_watermark_ts", out)
        self.assertFalse(out["snapshot_in_progress"])

    def test_gate_overrides_stale_init_hold_note(self):
        row = _existing(landing_ready=0)
        row.src_instance = "i1"
        row.src_schema = "s1"
        row.src_table = "t1"
        row.biz_hour_key = "2026082808"
        row.notes = INIT_HOLD_NOTE
        # 门闸已空：即使 notes 仍有 INIT_HOLD，也不得标 snapshot
        out = readiness_out_with_gate(row, blocked_keys=set())
        self.assertFalse(out["snapshot_in_progress"])
        # 门闸仍挡且未落地
        out2 = readiness_out_with_gate(
            row, blocked_keys={("i1", "s1", "t1")}
        )
        self.assertTrue(out2["snapshot_in_progress"])
        # 已落地即使在清单也不标 snapshot
        row.landing_ready = 1
        out3 = readiness_out_with_gate(
            row, blocked_keys={("i1", "s1", "t1")}
        )
        self.assertFalse(out3["snapshot_in_progress"])


if __name__ == "__main__":
    unittest.main()
