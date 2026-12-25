"""Kafka Connector 运行态与操作互斥。"""

from __future__ import annotations

import unittest

from app.exceptions import ConflictError
from app.services.connector_ops import (
    ACTION_DELETE,
    ACTION_PAUSE,
    ACTION_RESTART,
    ACTION_RESUME,
    ACTION_STOP,
    STATE_FAILED,
    STATE_PAUSED,
    STATE_RUNNING,
    STATE_STOPPED,
    actions_for,
    allowed_actions,
    ensure_action_allowed,
    operational_state,
)


class OperationalStateTest(unittest.TestCase):
    def test_paused_not_failed_even_if_unhealthy(self):
        self.assertEqual(operational_state("PAUSED", False), STATE_PAUSED)
        self.assertEqual(operational_state("paused", False), STATE_PAUSED)

    def test_stopped_not_failed_even_if_unhealthy(self):
        self.assertEqual(operational_state("STOPPED", False), STATE_STOPPED)

    def test_failed(self):
        self.assertEqual(operational_state("FAILED", False), STATE_FAILED)

    def test_running_healthy(self):
        self.assertEqual(operational_state("RUNNING", True), STATE_RUNNING)

    def test_running_restarting_task_stays_running(self):
        tasks = [{"id": 0, "state": "RESTARTING"}]
        self.assertEqual(operational_state("RUNNING", False, tasks), STATE_RUNNING)

    def test_running_failed_task_is_failed(self):
        tasks = [{"id": 0, "state": "FAILED"}]
        self.assertEqual(operational_state("RUNNING", False, tasks), STATE_FAILED)

    def test_running_unhealthy_without_failed_task_stays_running(self):
        self.assertEqual(operational_state("RUNNING", False, None), STATE_RUNNING)
        self.assertEqual(operational_state("RUNNING", False, []), STATE_RUNNING)

    def test_missing_unhealthy_is_failed(self):
        self.assertEqual(operational_state(None, False), STATE_FAILED)
        self.assertEqual(operational_state("", False), STATE_FAILED)

    def test_other_state_passthrough(self):
        self.assertEqual(operational_state("UNASSIGNED", False), "UNASSIGNED")
        self.assertEqual(operational_state("RESTARTING", True), "RESTARTING")


class ActionMutexTest(unittest.TestCase):
    def test_running(self):
        self.assertEqual(
            allowed_actions(STATE_RUNNING),
            {ACTION_PAUSE, ACTION_STOP, ACTION_RESTART, ACTION_DELETE},
        )
        ensure_action_allowed(STATE_RUNNING, ACTION_PAUSE)
        with self.assertRaises(ConflictError) as ctx:
            ensure_action_allowed(STATE_RUNNING, ACTION_RESUME)
        self.assertIn("运行中", str(ctx.exception))
        self.assertIn("恢复", str(ctx.exception))

    def test_paused(self):
        self.assertEqual(
            allowed_actions(STATE_PAUSED),
            {ACTION_RESUME, ACTION_STOP, ACTION_RESTART, ACTION_DELETE},
        )
        with self.assertRaises(ConflictError):
            ensure_action_allowed(STATE_PAUSED, ACTION_PAUSE)

    def test_stopped(self):
        self.assertEqual(
            allowed_actions(STATE_STOPPED),
            {ACTION_RESUME, ACTION_DELETE},
        )
        with self.assertRaises(ConflictError):
            ensure_action_allowed(STATE_STOPPED, ACTION_STOP)
        with self.assertRaises(ConflictError):
            ensure_action_allowed(STATE_STOPPED, ACTION_PAUSE)
        with self.assertRaises(ConflictError):
            ensure_action_allowed(STATE_STOPPED, ACTION_RESTART)

    def test_failed(self):
        self.assertEqual(
            allowed_actions(STATE_FAILED),
            {ACTION_RESTART, ACTION_STOP, ACTION_DELETE},
        )
        with self.assertRaises(ConflictError):
            ensure_action_allowed(STATE_FAILED, ACTION_PAUSE)
        with self.assertRaises(ConflictError):
            ensure_action_allowed(STATE_FAILED, ACTION_RESUME)

    def test_unknown_allows_restart_and_delete(self):
        self.assertEqual(allowed_actions("UNASSIGNED"), {ACTION_RESTART, ACTION_DELETE})
        ensure_action_allowed("UNASSIGNED", ACTION_RESTART)
        with self.assertRaises(ConflictError):
            ensure_action_allowed("UNASSIGNED", ACTION_PAUSE)

    def test_schema_sink_hides_delete(self):
        self.assertNotIn(ACTION_DELETE, actions_for(STATE_RUNNING, "schema_sink"))
        self.assertIn(ACTION_DELETE, actions_for(STATE_RUNNING, "source"))
        self.assertEqual(
            actions_for(STATE_RUNNING, "source"),
            [ACTION_PAUSE, ACTION_STOP, ACTION_RESTART, ACTION_DELETE],
        )

    def test_source_init_round_owned_actions(self):
        """初始化轮次自管成功/失败：resume / pause / restart 一律不开放。"""
        self.assertEqual(actions_for(STATE_RUNNING, "source_init"), [ACTION_STOP, ACTION_DELETE])
        self.assertEqual(actions_for(STATE_STOPPED, "source_init"), [ACTION_DELETE])
        self.assertEqual(actions_for(STATE_FAILED, "source_init"), [ACTION_STOP, ACTION_DELETE])
        with self.assertRaises(ConflictError):
            ensure_action_allowed(STATE_STOPPED, ACTION_RESUME, "source_init")
        with self.assertRaises(ConflictError):
            ensure_action_allowed(STATE_FAILED, ACTION_RESTART, "source_init")
        # 其它角色不受影响。
        ensure_action_allowed(STATE_STOPPED, ACTION_RESUME, "source")
        self.assertEqual(actions_for(STATE_STOPPED), [ACTION_RESUME, ACTION_DELETE])


if __name__ == "__main__":
    unittest.main()
