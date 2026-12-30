"""库级接入队列：新建库初始化 / 加表 / 全量初始化按 created_at 串行。

双 Connector 机制下队列语义：
- 队头合并所有 pending 任务的表清单，加表任务先 PUT 增量 connector include.list，
  再仅对需初始化的表启动一轮 init connector 全量初始化（删旧 connector 与其位点后重建，
  冷启动快照；轮次无 resume：要么成功、要么失败）。
- 受管轮次未收尾（目录行 desired_state=RUNNING）则等待；由独立监测线程在快照结束后
  stop connector 并把 running 任务收尾为 succeeded/failed。
- 有快照且增量 connector 未落盘位点则本库让位（先判定再动手）：不做预建 / PUT（它们不随事务
  回滚），不产生任何 Connect 侧副作用，本库任务回 pending 下一 tick 再来。
  判据是「已有位点」而非「RUNNING」——消费起点 P1 由已提交位点确定，见
  init_connector.require_source_offsets。
"""

from __future__ import annotations

import json
import logging
from datetime import timedelta
from typing import Any

from sqlalchemy import select, update
from sqlalchemy.orm.attributes import flag_modified
from sqlalchemy.orm import Session

from app.auth import current_operator, set_operator
from app.config import get_settings
from app.exceptions import ConflictError
from app.models import CdcSchema, CdcSchemaOnboardTask, CdcTable
from app.services.cache import cache
from app.services.user_display import attach_user_display_names
from app.soft_delete import is_alive, not_deleted
from app.tz import now_utc_naive
from app.validate import require_ident, unique_idents

LOG = logging.getLogger("star-hub-manager.onboard-task")

KIND_CREATE_SCHEMA = "create_schema"
KIND_ADD_TABLES = "add_tables"
KIND_SNAPSHOT = "trigger_snapshot"

STATUS_PENDING = "pending"
STATUS_RUNNING = "running"
STATUS_SUCCEEDED = "succeeded"
STATUS_FAILED = "failed"
STATUS_CANCELLED = "cancelled"

ACTIVE_STATUSES = (STATUS_PENDING, STATUS_RUNNING)


def _coerce_json(value: Any) -> Any:
    if isinstance(value, str):
        try:
            return json.loads(value)
        except (TypeError, ValueError):
            return value
    return value


def as_json_list(value: Any) -> list[Any]:
    """JSON 列转为 list；字符串尝试 json.loads。其它类型（含 dict）视为空。"""
    value = _coerce_json(value)
    if isinstance(value, list):
        return list(value)
    return []


def as_str_list(value: Any) -> list[str]:
    value = _coerce_json(value)
    if isinstance(value, dict):
        value = value.get("tables")
    out: list[str] = []
    for item in as_json_list(value):
        name = str(item).strip()
        if name:
            out.append(name)
    return out


def task_tables(row: CdcSchemaOnboardTask) -> list[str]:
    return as_str_list(row.tables_json)


def task_init_tables(row: CdcSchemaOnboardTask) -> list[str]:
    """新建库和手动快照初始化全部入队表；加表任务按 init_tables 选择，空数组表示仅接入增量。"""
    payload = _coerce_json(row.tables_json)
    if isinstance(payload, dict) and "init_tables" in payload:
        return as_str_list(payload["init_tables"])
    return as_str_list(payload)


def task_out(row: CdcSchemaOnboardTask) -> dict[str, Any]:
    from app.serialize import dt_iso

    return {
        "id": row.id,
        "instance_name": row.instance_name,
        "schema_name": row.schema_name,
        "kind": row.kind,
        "status": row.status,
        "tables": task_tables(row),
        "init_tables": task_init_tables(row),
        "virtual_task": bool(row.virtual_task),
        "operator": row.operator or "",
        "error_message": row.error_message,
        "result": row.result_json,
        "created_at": dt_iso(row.created_at),
        "started_at": dt_iso(row.started_at),
        "finished_at": dt_iso(row.finished_at),
    }


def list_tasks(
    db: Session,
    instance: str,
    schema: str,
    *,
    status: str | None = None,
    limit: int = 50,
    offset: int = 0,
) -> dict[str, Any]:
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    limit = max(1, min(int(limit), 200))
    offset = max(0, int(offset))
    q = select(CdcSchemaOnboardTask).where(
        CdcSchemaOnboardTask.instance_name == instance,
        CdcSchemaOnboardTask.schema_name == schema,
    )
    if status:
        q = q.where(CdcSchemaOnboardTask.status == status)
    q = q.order_by(CdcSchemaOnboardTask.created_at.desc(), CdcSchemaOnboardTask.id.desc())
    rows = list(db.scalars(q.offset(offset).limit(limit)).all())
    items = [task_out(r) for r in rows]
    attach_user_display_names(db, items, ("operator",))
    return {
        "count": len(rows),
        "limit": limit,
        "offset": offset,
        "queued_tables": list_queued_tables(db, instance, schema),
        "items": items,
    }


def list_queued_tables(db: Session, instance: str, schema: str) -> list[str]:
    """pending/running 任务中的表名（加表 / 初始化 / 新建库任务，去重保序）。"""
    names: list[str] = []
    seen: set[str] = set()
    rows = db.scalars(
        select(CdcSchemaOnboardTask)
        .where(
            CdcSchemaOnboardTask.instance_name == instance,
            CdcSchemaOnboardTask.schema_name == schema,
            CdcSchemaOnboardTask.status.in_(ACTIVE_STATUSES),
        )
        .order_by(CdcSchemaOnboardTask.created_at.asc(), CdcSchemaOnboardTask.id.asc())
    ).all()
    for row in rows:
        for name in task_tables(row):
            if name not in seen:
                seen.add(name)
                names.append(name)
    return names


def enqueue_create_schema_task(
    db: Session,
    instance: str,
    schema: str,
    tables: list[str],
) -> CdcSchemaOnboardTask:
    """新建库成功后入队 pending 任务：由队列串行创建 init connector 做全量初始化。"""
    now = now_utc_naive()
    names = unique_idents(tables, "table")
    row = CdcSchemaOnboardTask(
        instance_name=instance,
        schema_name=schema,
        kind=KIND_CREATE_SCHEMA,
        status=STATUS_PENDING,
        tables_json={"tables": names},
        virtual_task=1,
        operator=current_operator(),
        created_at=now,
    )
    db.add(row)
    db.flush()
    LOG.info(
        "onboard task enqueue create_schema id=%s instance=%s schema=%s tables=%s",
        row.id,
        instance,
        schema,
        names,
    )
    return row


def lock_schema_row(db: Session, instance: str, schema: str) -> CdcSchema:
    """串行化该库接入队列变更（入队 / 剔除 / 取消）。"""
    row = db.execute(
        select(CdcSchema)
        .where(
            CdcSchema.instance_name == instance,
            CdcSchema.schema_name == schema,
        )
        .with_for_update()
    ).scalar_one_or_none()
    if row is None or not is_alive(row):
        raise KeyError(f"schema not found: {instance}.{schema}")
    return row


def enqueue_add_tables(
    db: Session,
    instance: str,
    schema: str,
    tables: list[str],
    *,
    skip_init_tables: list[str] | None = None,
) -> CdcSchemaOnboardTask:
    """加表入队；已启用或已在排队/执行中则 409「表已在接入队列」。执行中仍可对其它表建新 pending。"""
    names = unique_idents(tables, "table")
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    if not names:
        raise ValueError("add is empty")
    lock_schema_row(db, instance, schema)
    enabled = {
        t.table_name
        for t in db.scalars(
            select(CdcTable).where(
                CdcTable.instance_name == instance,
                CdcTable.schema_name == schema,
                CdcTable.enabled == 1,
                not_deleted(CdcTable),
            )
        ).all()
    }
    already = [n for n in names if n in enabled]
    if already:
        raise ConflictError(f"表已接入：{', '.join(already)}")
    queued = set(list_queued_tables(db, instance, schema))
    overlap = [n for n in names if n in queued]
    if overlap:
        raise ConflictError(f"表已在接入队列：{', '.join(overlap)}")
    skip_init = set(skip_init_tables or [])
    now = now_utc_naive()
    row = CdcSchemaOnboardTask(
        instance_name=instance,
        schema_name=schema,
        kind=KIND_ADD_TABLES,
        status=STATUS_PENDING,
        tables_json={"tables": names, "init_tables": [n for n in names if n not in skip_init]},
        virtual_task=0,
        operator=current_operator(),
        created_at=now,
    )
    db.add(row)
    db.flush()
    LOG.info(
        "onboard task enqueue add_tables id=%s instance=%s schema=%s tables=%s",
        row.id,
        instance,
        schema,
        names,
    )
    return row


def enqueue_snapshot(
    db: Session,
    instance: str,
    schema: str,
    tables: list[str],
) -> CdcSchemaOnboardTask:
    """已接入表全量初始化入队；已在队列/初始化中则 409。初始化中仍可对其它表入队。"""
    names = unique_idents(tables, "table")
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    if not names:
        raise ValueError("tables is empty")
    lock_schema_row(db, instance, schema)
    enabled = {
        t.table_name
        for t in db.scalars(
            select(CdcTable).where(
                CdcTable.instance_name == instance,
                CdcTable.schema_name == schema,
                CdcTable.enabled == 1,
                not_deleted(CdcTable),
            )
        ).all()
    }
    missing = [n for n in names if n not in enabled]
    if missing:
        raise ValueError(f"table not onboarded: {missing}")
    busy = set(list_queued_tables(db, instance, schema))
    overlap = [n for n in names if n in busy]
    if overlap:
        raise ConflictError(f"表正在初始化或已在接入队列：{', '.join(overlap)}")
    now = now_utc_naive()
    row = CdcSchemaOnboardTask(
        instance_name=instance,
        schema_name=schema,
        kind=KIND_SNAPSHOT,
        status=STATUS_PENDING,
        tables_json={"tables": names},
        virtual_task=0,
        operator=current_operator(),
        created_at=now,
    )
    db.add(row)
    db.flush()
    LOG.info(
        "onboard task enqueue trigger_snapshot id=%s instance=%s schema=%s tables=%s",
        row.id,
        instance,
        schema,
        names,
    )
    return row


def cancel_schema_tasks(db: Session, instance: str, schema: str) -> int:
    """停用库时取消 pending/running 任务。"""
    now = now_utc_naive()
    result = db.execute(
        update(CdcSchemaOnboardTask)
        .where(
            CdcSchemaOnboardTask.instance_name == instance,
            CdcSchemaOnboardTask.schema_name == schema,
            CdcSchemaOnboardTask.status.in_(ACTIVE_STATUSES),
        )
        .values(
            status=STATUS_CANCELLED,
            error_message="schema_disabled",
            finished_at=now,
        )
    )
    return int(result.rowcount or 0)


def list_running_add_tables(
    db: Session, instance: str, schema: str
) -> list[CdcSchemaOnboardTask]:
    return list(
        db.scalars(
            select(CdcSchemaOnboardTask).where(
                CdcSchemaOnboardTask.instance_name == instance,
                CdcSchemaOnboardTask.schema_name == schema,
                CdcSchemaOnboardTask.kind == KIND_ADD_TABLES,
                CdcSchemaOnboardTask.status == STATUS_RUNNING,
            )
        ).all()
    )


def raise_if_running_add(db: Session, instance: str, schema: str, action: str) -> None:
    running = list_running_add_tables(db, instance, schema)
    if not running:
        return
    ids = ",".join(str(r.id) for r in running)
    raise ConflictError(f"无法{action}：接入队列执行中 task_id={ids}")


def drop_tables_from_pending(
    db: Session,
    instance: str,
    schema: str,
    tables: list[str],
) -> list[int]:
    """从 pending 加表 / 初始化任务剔除表；任务空则取消。返回被改动的 task id。"""
    drop = set(unique_idents(tables, "table") if tables else [])
    if not drop:
        return []
    lock_schema_row(db, instance, schema)
    now = now_utc_naive()
    rows = list(
        db.execute(
            select(CdcSchemaOnboardTask)
            .where(
                CdcSchemaOnboardTask.instance_name == instance,
                CdcSchemaOnboardTask.schema_name == schema,
                CdcSchemaOnboardTask.kind.in_((KIND_ADD_TABLES, KIND_SNAPSHOT)),
                CdcSchemaOnboardTask.status == STATUS_PENDING,
            )
            .with_for_update()
        ).scalars().all()
    )
    changed: list[int] = []
    for row in rows:
        names = task_tables(row)
        left = [n for n in names if n not in drop]
        if len(left) == len(names):
            continue
        if not left:
            row.status = STATUS_CANCELLED
            row.error_message = "removed_before_apply"
            row.finished_at = now
        else:
            row.tables_json = {
                "tables": left,
                "init_tables": [n for n in task_init_tables(row) if n not in drop],
            }
            flag_modified(row, "tables_json")
        changed.append(row.id)
    return changed


def cancel_pending_task(
    db: Session,
    instance: str,
    schema: str,
    task_id: int,
) -> CdcSchemaOnboardTask:
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    lock_schema_row(db, instance, schema)
    row = db.execute(
        select(CdcSchemaOnboardTask)
        .where(CdcSchemaOnboardTask.id == task_id)
        .with_for_update()
    ).scalar_one_or_none()
    if row is None or row.instance_name != instance or row.schema_name != schema:
        raise KeyError(f"onboard task not found: {task_id}")
    if row.status != STATUS_PENDING:
        raise ConflictError(f"onboard task not pending: {task_id} status={row.status}")
    row.status = STATUS_CANCELLED
    row.error_message = "cancelled_by_operator"
    row.finished_at = now_utc_naive()
    db.flush()
    return row


def _has_running(db: Session, instance: str, schema: str) -> bool:
    row = db.scalars(
        select(CdcSchemaOnboardTask)
        .where(
            CdcSchemaOnboardTask.instance_name == instance,
            CdcSchemaOnboardTask.schema_name == schema,
            CdcSchemaOnboardTask.status == STATUS_RUNNING,
        )
        .limit(1)
    ).first()
    return row is not None


def _tables_enabled(db: Session, instance: str, schema: str, names: list[str]) -> bool:
    if not names:
        return True
    live = {
        t.table_name
        for t in db.scalars(
            select(CdcTable).where(
                CdcTable.instance_name == instance,
                CdcTable.schema_name == schema,
                CdcTable.table_name.in_(names),
                CdcTable.enabled == 1,
                not_deleted(CdcTable),
            )
        ).all()
    }
    return set(names) <= live


def running_init_snapshot(
    db: Session,
) -> tuple[dict[tuple[str, str], Any], dict[tuple[str, str], set[str]]]:
    """一次查询得到 running init：(最早 started_at, 覆盖表集合)。

    避免 rounds / table_map 两次查询之间任务状态翻转导致门闸漏挡。
    """
    rows = db.scalars(
        select(CdcSchemaOnboardTask).where(
            CdcSchemaOnboardTask.status == STATUS_RUNNING
        )
    ).all()
    rounds: dict[tuple[str, str], Any] = {}
    tables: dict[tuple[str, str], set[str]] = {}
    for row in rows:
        init_names = task_init_tables(row)
        if not init_names:
            continue
        key = (row.instance_name, row.schema_name)
        started = row.started_at or row.created_at
        if key not in rounds or (started and started < rounds[key]):
            rounds[key] = started
        tables.setdefault(key, set()).update(init_names)
    return rounds, tables


def last_init_finished_by_table(
    db: Session,
) -> dict[tuple[str, str, str], Any]:
    """每表最近一次参与的已结束 init 的 finished_at（succeeded/failed）。

    合并收尾同 finished_at 的多任务会并集表清单；后续其它表的 init 不会抹掉
    本表自己的采样下界。
    """
    rows = db.scalars(
        select(CdcSchemaOnboardTask).where(
            CdcSchemaOnboardTask.status.in_((STATUS_SUCCEEDED, STATUS_FAILED)),
            CdcSchemaOnboardTask.finished_at.is_not(None),
        )
    ).all()
    out: dict[tuple[str, str, str], Any] = {}
    for row in rows:
        finished = row.finished_at
        if finished is None:
            continue
        for table in task_init_tables(row):
            key = (row.instance_name, row.schema_name, table)
            prev = out.get(key)
            if prev is None or finished > prev:
                out[key] = finished
    return out


def finish_running_tasks(
    db: Session,
    instance: str,
    schema: str,
    status: str,
    *,
    error: str | None = None,
) -> int:
    """初始化轮次结束（监测线程 stop connector 后）收尾该库 running 任务。"""
    values: dict[str, Any] = {
        "status": status,
        "finished_at": now_utc_naive(),
    }
    if error is not None:
        values["error_message"] = error[:1024] if error else None
    result = db.execute(
        update(CdcSchemaOnboardTask)
        .where(
            CdcSchemaOnboardTask.instance_name == instance,
            CdcSchemaOnboardTask.schema_name == schema,
            CdcSchemaOnboardTask.status == STATUS_RUNNING,
        )
        .values(**values)
    )
    n = int(result.rowcount or 0)
    if n:
        LOG.info(
            "onboard tasks finished instance=%s schema=%s status=%s n=%s error=%s",
            instance,
            schema,
            status,
            n,
            error,
        )
    return n


def _init_round_active(db: Session, instance: str, schema: str) -> bool:
    """running 任务是否有活着的初始化轮次在管（判据唯一实现在 init_connector）。

    轮次开始即置 RUNNING、收尾才置 STOPPED，故「受管」等价于「有轮次在管」。这里复用
    同一实现而非再抄一遍：队列的 stale 恢复与轮次收尾必须用同一判据，否则会在
    「队列判定无人管 → 拉回 pending 重试」与「监测线程判定本轮仍在跑」之间互相打架。
    """
    from app.services.init_connector import _round_managed

    return _round_managed(db, instance, schema)


def _recover_stale_running(db: Session) -> int:
    """轮次未真正启动（crash 于标记 running 与创建 init connector 之间）的任务拉回 pending 重试。

    正常收尾由 init 监测线程负责；这里只处理无受管轮次（desired_state 非 RUNNING）、
    且超过 ONBOARD_TASK_STALE_SEC 的 running 任务。表已被停用则直接判失败。
    回退 pending 后下一轮由 start_init_round 删旧建新，仍是全新冷启动快照。
    """
    rows = list(
        db.scalars(
            select(CdcSchemaOnboardTask).where(
                CdcSchemaOnboardTask.status == STATUS_RUNNING
            )
        ).all()
    )
    if not rows:
        return 0
    stale_sec = max(60, get_settings().onboard_task_stale_sec)
    now = now_utc_naive()
    n = 0
    seen_active: dict[tuple[str, str], bool] = {}
    for row in rows:
        key = (row.instance_name, row.schema_name)
        if key not in seen_active:
            seen_active[key] = _init_round_active(db, row.instance_name, row.schema_name)
        if seen_active[key]:
            continue
        started = row.started_at
        if started is not None and (now - started) < timedelta(seconds=stale_sec):
            continue
        names = task_tables(row)
        if not row.virtual_task and not _tables_enabled(
            db, row.instance_name, row.schema_name, names
        ):
            row.status = STATUS_FAILED
            row.error_message = "tables disabled before init round"
            row.finished_at = now
        else:
            row.status = STATUS_PENDING
            row.started_at = None
            row.error_message = None
        n += 1
        LOG.info(
            "onboard task recovered id=%s status=%s instance=%s schema=%s",
            row.id,
            row.status,
            row.instance_name,
            row.schema_name,
        )
    return n


def _pending_schema_keys(db: Session) -> list[tuple[str, str]]:
    rows = db.scalars(
        select(CdcSchemaOnboardTask)
        .where(CdcSchemaOnboardTask.status == STATUS_PENDING)
        .order_by(
            CdcSchemaOnboardTask.created_at.asc(),
            CdcSchemaOnboardTask.id.asc(),
        )
    ).all()
    keys: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for row in rows:
        key = (row.instance_name, row.schema_name)
        if key in seen:
            continue
        seen.add(key)
        keys.append(key)
    return keys


def _lock_pending_batch(
    db: Session, instance: str, schema: str
) -> list[CdcSchemaOnboardTask]:
    """锁该库全部 pending 任务：一轮初始化合并所有入队的表清单。"""
    return list(
        db.execute(
            select(CdcSchemaOnboardTask)
            .where(
                CdcSchemaOnboardTask.instance_name == instance,
                CdcSchemaOnboardTask.schema_name == schema,
                CdcSchemaOnboardTask.status == STATUS_PENDING,
            )
            .order_by(
                CdcSchemaOnboardTask.created_at.asc(),
                CdcSchemaOnboardTask.id.asc(),
            )
            .with_for_update()
        ).scalars().all()
    )


def _save_running_result(
    db: Session, ids: list[int], result: dict[str, Any]
) -> None:
    if not ids:
        return
    db.execute(
        update(CdcSchemaOnboardTask)
        .where(
            CdcSchemaOnboardTask.id.in_(ids),
            CdcSchemaOnboardTask.status == STATUS_RUNNING,
        )
        .values(result_json=result)
    )


def _cas_stamp_active(
    db: Session,
    ids: list[int],
    status: str,
    *,
    error: str | None = None,
    result: dict[str, Any] | None = None,
) -> int:
    """收尾 running/failed，不覆盖 cancelled。"""
    if not ids:
        return 0
    values: dict[str, Any] = {
        "status": status,
        "finished_at": now_utc_naive(),
    }
    if error is not None:
        values["error_message"] = error[:1024] if error else None
    if result is not None:
        values["result_json"] = result
    res = db.execute(
        update(CdcSchemaOnboardTask)
        .where(
            CdcSchemaOnboardTask.id.in_(ids),
            CdcSchemaOnboardTask.status.in_((STATUS_RUNNING, STATUS_FAILED)),
        )
        .values(**values)
    )
    return int(res.rowcount or 0)


def _stamp_rows(
    rows: list[CdcSchemaOnboardTask],
    status: str,
    *,
    error: str | None = None,
) -> None:
    now = now_utc_naive()
    for row in rows:
        row.status = status
        row.finished_at = now
        if error is not None:
            row.error_message = error[:1024] if error else None


def _run_init_batch(db: Session, rows: list[CdcSchemaOnboardTask]) -> None:
    """执行一轮合并初始化：加表任务先 PUT 增量 include.list，再启动 init 轮次。

    纯增量加表在 PUT 成功后收尾；有快照的任务由 init 监测线程收尾。
    增量位点未落盘时 require_source_offsets 抛 ConflictError，队列下轮再试。
    """
    from app.services.catalog import apply_queued_add_tables, get_schema_row
    from app.services.init_connector import require_source_offsets, start_init_round

    if not rows:
        return
    head = rows[0]
    instance = head.instance_name
    schema = head.schema_name
    sch = get_schema_row(db, instance, schema)
    if not is_alive(sch) or not sch.enabled:
        _stamp_rows(rows, STATUS_CANCELLED, error="schema_disabled")
        return
    add_names = list(dict.fromkeys(
        name for row in rows if row.kind == KIND_ADD_TABLES for name in task_tables(row)
    ))
    init_by_id = {row.id: task_init_tables(row) for row in rows}
    init_names = list(dict.fromkeys(name for names in init_by_id.values() for name in names))
    if not add_names and not init_names:
        _stamp_rows(rows, STATUS_CANCELLED, error="empty_tables")
        return
    init_ids = [task_id for task_id, names in init_by_id.items() if names]
    incremental_ids = [task_id for task_id, names in init_by_id.items() if not names]
    set_operator(head.operator or "")
    try:
        result: dict[str, Any] = {}
        # 有快照时先确认增量位点已落盘，避免不可回滚的预建 / PUT。
        if init_names:
            require_source_offsets(db, instance, schema)
        if add_names:
            result["add_tables"] = apply_queued_add_tables(
                db, instance, schema, add_names, started_at=head.started_at
            )
        if incremental_ids:
            _cas_stamp_active(db, incremental_ids, STATUS_SUCCEEDED, result=result.copy())
        if not init_names:
            return
        result["init"] = start_init_round(
            db, instance, schema, init_names, started_at=head.started_at
        )
    finally:
        set_operator("system")
    if len(init_ids) > 1:
        result["merged_task_ids"] = init_ids
    _save_running_result(db, init_ids, result)


def recover_onboard_tasks(db: Session) -> int:
    """拉回轮次未启动的 stale running 任务，不启动 pending。"""
    return _recover_stale_running(db)


def drain_onboard_tasks(db: Session) -> int:
    """收尾 stale running；无运行轮次时按 created_at 合并全部 pending 执行一轮初始化。"""
    n = _recover_stale_running(db)
    try:
        db.commit()
    except Exception:
        db.rollback()
        LOG.exception("commit onboard task recovery failed")
        return n
    if n:
        cache.invalidate_catalog()
    started = 0
    for instance, schema in _pending_schema_keys(db):
        if _has_running(db, instance, schema):
            continue
        try:
            sch = lock_schema_row(db, instance, schema)
        except KeyError:
            continue
        if not sch.enabled:
            db.rollback()
            continue
        if _has_running(db, instance, schema):
            db.rollback()
            continue
        rows = _lock_pending_batch(db, instance, schema)
        if not rows:
            db.rollback()
            continue
        now = now_utc_naive()
        for row in rows:
            row.status = STATUS_RUNNING
            row.started_at = now
        ids = [r.id for r in rows]
        try:
            db.commit()
        except Exception:
            db.rollback()
            LOG.exception("commit running ids=%s", ids)
            continue
        try:
            _run_init_batch(db, rows)
            db.commit()
            cache.invalidate_catalog()
            started += len(rows)
            LOG.info(
                "onboard init round applied ids=%s instance=%s schema=%s",
                ids,
                instance,
                schema,
            )
        except ConflictError as exc:
            LOG.warning(
                "onboard init round retry ids=%s instance=%s schema=%s err=%s",
                ids,
                instance,
                schema,
                exc,
            )
            try:
                db.rollback()
            except Exception:
                LOG.exception("rollback after init conflict ids=%s", ids)
            try:
                db.execute(
                    update(CdcSchemaOnboardTask)
                    .where(
                        CdcSchemaOnboardTask.id.in_(ids),
                        CdcSchemaOnboardTask.status == STATUS_RUNNING,
                    )
                    .values(
                        status=STATUS_PENDING,
                        started_at=None,
                        error_message=None,
                    )
                )
                db.commit()
            except Exception:
                db.rollback()
                LOG.exception("revert pending ids=%s", ids)
        except Exception as exc:
            LOG.exception(
                "onboard init round failed ids=%s instance=%s schema=%s",
                ids,
                instance,
                schema,
            )
            try:
                db.rollback()
            except Exception:
                LOG.exception("rollback after init failure ids=%s", ids)
            try:
                _cas_stamp_active(db, ids, STATUS_FAILED, error=str(exc))
                db.commit()
            except Exception:
                db.rollback()
                LOG.exception("mark failed ids=%s", ids)
    return n + started
