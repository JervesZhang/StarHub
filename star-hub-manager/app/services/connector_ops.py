"""Kafka Connect 运行态与操作互斥。

状态：RUNNING | PAUSED | STOPPED | FAILED
操作：stop | pause | resume | restart | delete

前端 `src/utils/status.ts` 的矩阵须与本模块一致；列表/详情优先用接口
`status.operational_state` / `status.allowed_actions`。
"""

from __future__ import annotations

from typing import Any

from app.exceptions import ConflictError

STATE_RUNNING = "RUNNING"
STATE_PAUSED = "PAUSED"
STATE_STOPPED = "STOPPED"
STATE_FAILED = "FAILED"

ACTION_STOP = "stop"
ACTION_PAUSE = "pause"
ACTION_RESUME = "resume"
ACTION_RESTART = "restart"
ACTION_DELETE = "delete"

DESIRED_TO_ACTION = {
    STATE_PAUSED: ACTION_PAUSE,
    STATE_RUNNING: ACTION_RESUME,
    STATE_STOPPED: ACTION_STOP,
}

ACTION_ORDER = (
    ACTION_PAUSE,
    ACTION_RESUME,
    ACTION_STOP,
    ACTION_RESTART,
    ACTION_DELETE,
)

_STATE_LABEL = {
    STATE_RUNNING: "运行中",
    STATE_PAUSED: "已暂停",
    STATE_STOPPED: "已停止",
    STATE_FAILED: "失败",
}

_ACTION_LABEL = {
    ACTION_STOP: "停止",
    ACTION_PAUSE: "暂停",
    ACTION_RESUME: "恢复",
    ACTION_RESTART: "重启",
    ACTION_DELETE: "删除",
}

ACTIONS_BY_STATE: dict[str, frozenset[str]] = {
    STATE_RUNNING: frozenset(
        {ACTION_PAUSE, ACTION_STOP, ACTION_RESTART, ACTION_DELETE}
    ),
    STATE_PAUSED: frozenset(
        {ACTION_RESUME, ACTION_STOP, ACTION_RESTART, ACTION_DELETE}
    ),
    STATE_STOPPED: frozenset({ACTION_RESUME, ACTION_DELETE}),
    STATE_FAILED: frozenset({ACTION_RESTART, ACTION_STOP, ACTION_DELETE}),
}

UNKNOWN_ACTIONS = frozenset({ACTION_RESTART, ACTION_DELETE})

ROLE_SCHEMA_SINK = "schema_sink"
# 全量初始化 connector：轮次生命周期由接入队列 + 初始化监测线程自管，一轮要么成功、
# 要么失败——每轮都是删除旧 connector 与其位点后的全新冷启动快照。
# 故不开放 resume / pause / restart：它们的语义都是「从半途继续本轮」，会让
# 「成功/失败」这个二值终态失去意义，并绕过冷启动快照（位点残留即不会重新快照）。
ROLE_SOURCE_INIT = "source_init"
ROUND_OWNED_ACTIONS = frozenset({ACTION_PAUSE, ACTION_RESUME, ACTION_RESTART})


def _tasks_have_failed(tasks: Any) -> bool:
    if not isinstance(tasks, list):
        return False
    return any(
        isinstance(t, dict) and str(t.get("state") or "").upper() == STATE_FAILED
        for t in tasks
    )


def operational_state(
    connector_state: str | None,
    healthy: bool | None,
    tasks: Any = None,
) -> str:
    """展示/互斥用运行态。

    优先实际 connector_state；PAUSED/STOPPED 不因 healthy=false 变成失败。
    RUNNING 仅当 task 中有 FAILED 才升为失败（rebalance / RESTARTING 仍为运行中）。
    """
    state = (connector_state or "").strip().upper()
    if state in (STATE_PAUSED, STATE_STOPPED, STATE_FAILED):
        return state
    if _tasks_have_failed(tasks):
        return STATE_FAILED
    if state == STATE_RUNNING:
        return STATE_RUNNING
    if not state and healthy is False:
        return STATE_FAILED
    return state


def allowed_actions(state: str, role: str | None = None) -> frozenset[str]:
    allowed = ACTIONS_BY_STATE.get(state, UNKNOWN_ACTIONS)
    if role == ROLE_SCHEMA_SINK:
        allowed = allowed - {ACTION_DELETE}
    if role == ROLE_SOURCE_INIT:
        allowed = allowed - ROUND_OWNED_ACTIONS
    return allowed


def actions_for(state: str, role: str | None = None) -> list[str]:
    allowed = allowed_actions(state, role)
    return [a for a in ACTION_ORDER if a in allowed]


def ensure_action_allowed(state: str, action: str, role: str | None = None) -> None:
    if action in allowed_actions(state, role):
        return
    state_label = _STATE_LABEL.get(state, state or "未知")
    action_label = _ACTION_LABEL.get(action, action)
    if role == ROLE_SOURCE_INIT and action in ROUND_OWNED_ACTIONS:
        # 说清「为什么不行」：轮次终态只有成功/失败，续跑语义不存在，且位点未清零不会重拍快照。
        raise ConflictError(
            f"全量初始化 connector 由轮次自管（{action_label}不开放）："
            "一轮要么成功要么失败，重新初始化请走接入队列重新入队"
        )
    raise ConflictError(f"当前状态为{state_label}，不允许{action_label}")
