"""采集/评估同节拍循环：调用顺序、起评闸、节流与失败隔离。"""

from __future__ import annotations

import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from app.main import _collect_eval_loop

_LOOP_TIMEOUT_SEC = 5


class CollectEvalLoopTest(unittest.IsolatedAsyncioTestCase):
    """第 N 轮采集后置位 stop，驱动固定轮数并记录调用序列。"""

    async def _drive(
        self,
        *,
        stop_after: int = 1,
        gate: bool = True,
        throttle_min: int = 0,
        eval_raises: bool = False,
    ) -> tuple[list[str], int]:
        stop = asyncio.Event()
        events: list[str] = []
        collected = {"n": 0}

        def fake_offsets() -> None:
            events.append("offsets")
            collected["n"] += 1
            if collected["n"] >= stop_after:
                stop.set()

        def fake_eval() -> None:
            events.append("eval")
            if eval_raises:
                raise RuntimeError("eval boom")

        settings = SimpleNamespace(offset_interval_sec=1)
        with patch("app.main.get_settings", return_value=settings), patch(
            "app.main._run_offsets", side_effect=fake_offsets
        ), patch(
            "app.main._run_readiness_eval", side_effect=fake_eval
        ), patch(
            "app.main.readiness_eval_gate", return_value=gate
        ), patch(
            "app.main.readiness_eval_interval_min", return_value=throttle_min
        ), patch(
            "app.main.LOG"
        ):
            await asyncio.wait_for(_collect_eval_loop(stop), timeout=_LOOP_TIMEOUT_SEC)
        return events, collected["n"]

    async def test_eval_runs_after_collect_in_same_tick(self):
        events, _ = await self._drive()
        self.assertEqual(events, ["offsets", "eval"])

    async def test_gate_closed_skips_eval(self):
        events, _ = await self._drive(gate=False)
        self.assertEqual(events, ["offsets"])

    async def test_throttle_zero_evaluates_every_tick(self):
        events, _ = await self._drive(stop_after=3, throttle_min=0)
        self.assertEqual(events, ["offsets", "eval"] * 3)

    async def test_throttle_skips_eval_within_window(self):
        # 节流 60min：首轮立即评（不受主机启动时长影响），次轮在窗口内被跳过。
        events, n = await self._drive(stop_after=2, throttle_min=60)
        self.assertEqual(n, 2)
        self.assertEqual(events, ["offsets", "eval", "offsets"])

    async def test_eval_failure_does_not_break_loop(self):
        events, n = await self._drive(stop_after=2, eval_raises=True)
        self.assertEqual(n, 2)
        self.assertEqual(events, ["offsets", "eval", "offsets", "eval"])


if __name__ == "__main__":
    unittest.main()
