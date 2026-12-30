"""全量初始化 connector（snapshot.mode=initial_only）轮次管理与运行状态监测。

双 Connector 机制：增量 connector（schema_only）持续消费 binlog；全量初始化走独立
init connector。**轮次不存在 resume/续跑语义：一轮要么成功，要么失败。**

    不存在 → 先清残留位点 → 扫 topic 确认（读到残留则写 tombstone 自救）→ create
    上一轮已终结 / 无受管轮次的孤儿 → stop → DELETE offsets → REST 确认已清空 → delete → create
    受管轮次尚未收尾 → ConflictError，等监测线程给出成功/失败

上一轮不清理位点就不能重新快照（initial_only 只要位点还在就跳过快照），且续跑半截
快照无法解释成成功或失败，故每轮都以「删旧建新」保证冷启动；而位点形态本身看不出
「是上一轮的还是本轮的」，所以建连前还要确认位点确为空（_require_offsets_cleared）。
确认的时机与代价：connector 还在时 `GET /connectors/{name}/offsets` 是权威且廉价的答案，
故常规路径把确认插在 delete 之前；只有「本轮开始时 connector 本就不存在」才不得不扫
connect-offsets topic（上限 CONNECT_OFFSETS_TIMEOUT_SEC），并在扫到残留时按原始 key
字节重放 tombstone 自救——官方 DELETE offsets 对已不存在的 connector 只剩 404。

轮次前置条件：增量 connector **已有落盘位点**（见 require_source_offsets）。
消费起点 P1 由已提交位点确定，仅「RUNNING」不保证——任务刚起、位点未 flush 时 P1 仍会
前移，此时开始快照会让快照点早于 P1，该窗口内的变更既不在快照中也不在增量流中（丢数）。

监测间隔 INIT_MONITOR_INTERVAL_SEC（默认 60s）；轮次启动后的最小观察期
INIT_MONITOR_MIN_AGE_SEC 内不判定完成，避免刚启动的快照被误判 stop。
快照快慢不影响判定：不要求监测到 snapshot=true，只要求本轮产物存在且已摘标记；
反过来，连接器已 STOPPED 而本轮位点始终没落盘（或仍带 snapshot 标记）时判失败，
不无限等待、也不把半截快照当成功。Connect 报 FAILED（含 task 已 FAILED 而 connector
仍报 RUNNING 的未自愈情形）不受观察期约束直接判失败——不自愈的轮次等不出结果，
而它又占着本轮 init 表的就绪门闸与本库接入队列。
"""

from __future__ import annotations

import logging
import time
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.queries import get_by_business_key
from app import connect_client
from app.config import get_settings
from app.connect_client import ConnectError
from app.exceptions import ConflictError
from app.models import (
    CdcConnector, CdcDwdTable, CdcInstance, CdcSchema, CdcSchemaOnboardTask,
)
from app.services.cache import cache
from app.services.kafka_topics import (
    apply_topic_replication,
    require_schema_topics,
    topic_settings_from_config,
)
from app.services.server_ids import ensure_schema_row_server_ids
from app.services.source_connectors import source_mode
from app.services.connect_offsets import (
    purge_offsets_topic_tombstones,
    read_offsets_exact,
    snapshot_in_progress,
)
from app.services.connector_ops import operational_state
from app.soft_delete import is_alive, not_deleted
from app.templating import (
    SOURCE_MODE_INSTANCE,
    init_source_name,
    effective_source_name,
    render_role,
    table_include_list,
    topic_prefix,
)
from app.tz import now_utc_naive, partition_hour_key
from app.validate import require_ident, unique_idents

LOG = logging.getLogger("star-hub-manager.init-connector")

ROLE_SOURCE_INIT = "source_init"

# connector 不存在时的残留位点自救（写 tombstone）节流：上次尝试时间。
# 修复后仍读到残留（Connect 侧缓存等）时，没有节流会每 tick 扫数遍 topic 并拖住串行队列。
_TOMBSTONE_REPAIR_AT: dict[str, float] = {}
_TOMBSTONE_REPAIR_COOLDOWN_SEC = 300


def _render_init_config(
    db: Session, instance: str, schema: str, tables: list[str]
) -> dict[str, Any]:
    inst = get_by_business_key(db, CdcInstance, instance)
    if not is_alive(inst):
        raise KeyError(f"instance not found: {instance}")
    sch = get_by_business_key(db, CdcSchema, (instance, schema))
    if not is_alive(sch):
        raise KeyError(f"schema not found: {instance}.{schema}")
    _, init_server_id = ensure_schema_row_server_ids(db, sch)
    src_row = get_by_business_key(db, CdcConnector, effective_source_name(instance, schema, source_mode(sch)))
    src_cfg = dict(src_row.config_json or {}) if is_alive(src_row) else {}
    kafka_hosts = (
        src_cfg.get("schema.history.internal.kafka.bootstrap.servers")
        or get_settings().kafka_bootstrap
    )
    if not kafka_hosts:
        raise ValueError("kafka_hosts / KAFKA_BOOTSTRAP required for init connector")
    parts, rf = topic_settings_from_config(src_cfg)
    mapping = {
        "instance_name": instance,
        "schema": schema,
        "db_host": inst.db_host,
        "db_port": str(inst.db_port),
        "db_user": inst.db_user,
        "db_password": inst.db_password,
        "db_server_id": str(init_server_id),
        "table_name_1": tables[0],
        "table_name_2": tables[1] if len(tables) > 1 else tables[0],
        "table_include_list": table_include_list(schema, tables),
        "kafka_hosts": kafka_hosts,
        "topic_partitions_num": str(parts),
        "topic_replication_factor": str(rf),
    }
    cfg = dict(render_role(db, ROLE_SOURCE_INIT, mapping))
    # 存量模板若仍硬编码副本数，以增量 Source / 环境默认覆盖，保证 init history 可预建。
    apply_topic_replication(cfg, rf)
    cfg["table.include.list"] = table_include_list(schema, tables)
    cfg["topic.prefix"] = topic_prefix(instance)
    if source_mode(sch) == SOURCE_MODE_INSTANCE:
        # A shared Source resumes its existing binlog position on membership PUT;
        # it does not emit a schema snapshot for the newly included tables. Emit
        # their CREATE schema before READ records so downstream can bootstrap.
        # This external stream is NOT a repair of the shared internal history.
        cfg["include.schema.changes"] = "true"
        cfg["schema.history.internal.store.only.captured.databases.ddl"] = "true"
        cfg["schema.history.internal.store.only.captured.tables.ddl"] = "true"
    return cfg


def _connector_state(status: dict[str, Any]) -> str:
    raw = status.get("connector")
    connector = raw if isinstance(raw, dict) else {}
    return str(connector.get("state") or "").upper()


def _existing_state(name: str) -> str | None:
    """init connector 当前 Connect 状态；不存在返回 None。"""
    try:
        return _connector_state(connect_client.get_status(name))
    except ConnectError as exc:
        if exc.status_code != 404:
            raise
        return None


def _round_managed(db: Session, instance: str, schema: str) -> bool:
    """目录行 desired_state=RUNNING ⇔ 本服务正管着一轮未收尾的初始化。

    与 onboard_tasks 的 stale 恢复判据同一语义：轮次开始即置 RUNNING，只有监测线程
    （或 connector 缺失分支）会收尾并置回 STOPPED。置位期间队列不得抢占本轮。
    """
    row = get_by_business_key(db, CdcConnector, init_source_name(instance, schema))
    return row is not None and is_alive(row) and row.desired_state == "RUNNING"


def _drop_finished_round(name: str, state: str) -> None:
    """清掉上一轮 init connector 与其位点，供随后的 create 冷启动快照。

    位点必须删：initial_only 只要位点还在就跳过快照，留着等于把上一轮的进度续跑下去。
    DELETE offsets 要求 connector 处于 STOPPED，异常态（FAILED 等）先 stop。

    清空确认（_require_offsets_cleared）必须插在 delete_connector **之前**：此刻 connector
    仍在，`GET /connectors/{name}/offsets` 能给出权威回答（毫秒级 REST 调用）；一旦先删掉
    connector，REST 只剩 404，确认就只能退化为扫 connect-offsets topic——那是有代价的兜底，
    不该出现在每轮都走的常规路径上。
    """
    if state != "STOPPED":
        connect_client.stop(name)
    connect_client.delete_offsets(name)
    _require_offsets_cleared(name)
    connect_client.delete_connector(name)


def _drop_stale_offsets(name: str) -> None:
    """connector 不存在时也尝试清位点：位点不清零则 initial_only 跳过快照。

    connector 已不在 Connect（首轮 / 被绕过控制面删除）时位点仍可能留在 offsets topic 里，
    新建的 connector 会接着它跑：本轮既没有快照，又会被判定为「位点已摘标记 → 成功」。
    这一条 404 只是「本次调用没清到东西」，是否真的干净由调用方紧接着的
    _require_absent_offsets_cleared 确认（读到残留会写 tombstone 自救）。
    """
    try:
        connect_client.delete_offsets(name)
    except ConnectError as exc:
        if exc.status_code != 404:
            raise
        LOG.debug("no stale offsets to clear connector=%s (404)", name)


def _offsets_clearance(name: str) -> tuple[str, dict[str, Any] | None]:
    """位点清空确认：返回 ("clean" | "residual" | "unknown", 读到的残留位点)。

    unknown = 本次读不到结论（Kafka / Connect 报错）：既不能当已清空（会带旧位点建连），
    也不能当残留（会去写一次无的放矢的 tombstone），只能等下一轮再读。
    """
    read_ok, payload = _read_offsets(name)
    if not read_ok:
        return "unknown", None
    if payload is None:
        return "clean", None
    return "residual", payload


def _residual_note(payload: dict[str, Any]) -> str:
    """残留位点的可读描述（file:pos），用于错误信息。"""
    return f"{payload.get('file') or '?'}:{payload.get('pos') or '?'}"


def _require_offsets_cleared(name: str) -> None:
    """确认位点确已清空；未清空 / 读不到结论则抛 ConflictError，绝不带旧位点建连。

    残留的同 key 位点（上一轮产物）若不带 snapshot 标记，同名 create 会被 Debezium 判为
    「快照已完成」而跳过——本轮不产数据，却被收尾判据读成「本轮产物已摘标记 → 成功」，形态
    与真正完成完全一致，只能靠这一步拦住。

    三类残留来源，都在建连前这一处收敛：
    - `DELETE /connectors/{name}` 不删 offsets（Connect 只删 config）；
    - `DELETE .../offsets` 对不存在的 connector 返回 404，topic 条目可能未被清掉；
    - stop 之后仍有迟到提交写回位点（删位点与任务真正停下的先后）。

    成本：`_read_offsets` 优先 `GET /connectors/{name}/offsets`（毫秒级 REST，权威）。只有在
    connector 不存在时才退化为扫 connect-offsets topic（遍历全部分区到高水位，上限
    CONNECT_OFFSETS_TIMEOUT_SEC，默认 20s，且队列串行、此时还持有库行锁）。因此调用点必须
    让出 REST 的机会——删除 connector 之前先确认；只有「本轮开始时 connector 本就不存在」
    这一少数路径（首次轮次 / 被绕过控制面删除）才需要付扫描的代价。
    """
    verdict, payload = _offsets_clearance(name)
    if verdict == "clean":
        _TOMBSTONE_REPAIR_AT.pop(name, None)
        return
    if verdict == "unknown":
        raise ConflictError(f"初始化 connector 位点清空后无法确认：{name}")
    raise ConflictError(
        "初始化 connector 位点未清空，同名重建会跳过快照："
        f"{name}（残留 {_residual_note(payload or {})}）"
    )


def _require_absent_offsets_cleared(name: str) -> None:
    """connector 不存在时的清空确认：读到残留就地自救（tombstone），再确认一次。

    官方 `DELETE .../offsets` 以 connector 为操作对象，connector 不在就只剩 404——条目没人
    清理，此处只能按扫描读到的原始字节重放 tombstone（见 purge_offsets_topic_tombstones）。
    这是官方接口无能为力的少数路径：首次轮次（本就无条目，一次扫描即放行）、connector 被
    绕过控制面删除、停用流程对已消失的 connector 幂等跳过。

    写完必须再确认：tombstone 只是「我们发出的写」，是否生效以读为准；本函数无论如何都不会
    在未确认为空的情况下返回。

    修复尝试带冷却：万一写出的 tombstone 之后仍能读到残留（如 Connect 侧缓存），没有节流就会
    每 tick 扫 topic 数遍并把串行队列拖住，故冷却窗口内只报错不重试。
    """
    verdict, payload = _offsets_clearance(name)
    if verdict == "clean":
        _TOMBSTONE_REPAIR_AT.pop(name, None)
        return
    if verdict == "unknown":
        raise ConflictError(f"初始化 connector 位点清空后无法确认：{name}")
    now = time.monotonic()
    last = _TOMBSTONE_REPAIR_AT.get(name)
    if last is not None and now - last < _TOMBSTONE_REPAIR_COOLDOWN_SEC:
        raise ConflictError(
            "初始化 connector 位点未清空，tombstone 修复冷却中（不重复扫 topic）："
            f"{name}（残留 {_residual_note(payload or {})}）"
        )
    written = purge_offsets_topic_tombstones(name)
    if written > 0:
        # 先记时间：修复后若仍读得到残留，说明写没有生效，需要冷却而不是每 tick 重写。
        _TOMBSTONE_REPAIR_AT[name] = now
    _require_offsets_cleared(name)
    LOG.info(
        "stale init offsets tombstoned connector=%s n=%s residual=%s",
        name,
        written,
        _residual_note(payload or {}),
    )


def _round_state(status: dict[str, Any]) -> str:
    """轮次判定用状态：connector 状态叠加 task 健康度（与接口展示口径一致）。

    task 已 FAILED 而 connector 仍报 RUNNING 时 Connect 不会自愈、位点也不会再变：
    只按 connector.state 判定会让轮次永远停在「继续观察」，就绪门闸与本库队列一起卡住。
    rebalance / RESTARTING 不算失败（operational_state 只在 task FAILED 时升为失败）。
    """
    healthy, _ = connect_client.is_healthy(status)
    return operational_state(_connector_state(status), healthy, status.get("tasks"))


def require_source_offsets(db: Session, instance: str, schema: str) -> None:
    """init 轮次前置条件：增量 connector 存在且已落盘位点，否则抛 ConflictError。

    只看「位点是否已提交」，不看「是否 RUNNING」：消费起点 P1 由**已提交的位点**确定，
    仅「RUNNING」并不保证——任务刚起、位点尚未 flush 时 P1 仍会前移，此时开始快照会让
    快照点早于 P1，该窗口内的变更既不在快照中也不在增量流中（丢数）。反之位点已落盘即
    P1 已固定，此后增量即便在重启/暂停也不会让 P1 前移，快照与增量流的重叠关系
    （P1 ≤ P2）恒成立，故不以运行态为条件。

    连接器本身必须存在：被绕过控制面删除后位点可能仍留在 offsets topic 里，据此开快照
    只会得到「有全量、无增量」的数据。
    """
    sch = get_by_business_key(db, CdcSchema, (instance, schema))
    if not is_alive(sch):
        raise ConflictError(f"库不存在或已删除：{instance}.{schema}")
    name = effective_source_name(instance, schema, source_mode(sch))
    if not is_alive(get_by_business_key(db, CdcConnector, name)):
        raise ConflictError(f"增量 connector 不存在或已删除：{name}")
    read_ok, payload = _read_offsets(name)
    if not read_ok:
        raise ConflictError(f"增量 connector 位点读取失败：{name}")
    if not payload:
        raise ConflictError(f"增量 connector 尚无位点（消费起点未落盘）：{name}")


def _reset_dwd_first_hour_keys(
    db: Session, instance: str, schema: str, tables: list[str], hour: str
) -> None:
    """Mark the selected snapshot/current DWD modes for a cold rebuild."""
    rows = db.scalars(
        select(CdcDwdTable).where(
            CdcDwdTable.src_instance == instance,
            CdcDwdTable.src_schema == schema,
            CdcDwdTable.src_table.in_(tables),
            CdcDwdTable.table_mode.in_(("hf", "df", "chain", "cur")),
            CdcDwdTable.enabled == 1,
            not_deleted(CdcDwdTable),
        )
    ).all()
    for row in rows:
        row.first_hour_key = hour


def start_init_round(
    db: Session,
    instance: str,
    schema: str,
    tables: list[str],
    *,
    started_at: datetime | None = None,
) -> dict[str, Any]:
    """启动一轮全量初始化：增量已落盘位点；init connector 删旧建新。

    轮次不存在 resume：要么成功、要么失败，绝不从半途续跑。

    - 前置：增量 connector 已有落盘位点（require_source_offsets），保证快照不早于增量。
    - 不存在：先清掉可能残留的位点（清空确认只能扫 topic），再按 source_init 模板创建。
    - 已终结的上一轮 / 无受管轮次的孤儿 connector：stop → DELETE offsets → 确认已清空 →
      delete（确认放在 delete 之前，用 REST 权威回答，不付 topic 扫描的代价）→ 再创建。
    - 受管轮次尚未收尾（成功/失败都没定）：抛 ConflictError，由接入队列下轮重试。
      此时不看 connector 是否存在：即便它已被绕过控制面删除，也由监测线程统一判失败
      收尾（见 _monitor_one 的 404 分支），队列不抢跑重建，避免「一边重建、一边判缺失」。
    """
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    names = unique_idents(tables, "table")
    if not names:
        raise ValueError("init tables is empty")
    require_source_offsets(db, instance, schema)
    # Freeze the partition hour at task start, before offset cleanup can cross an hour.
    first_hour_key = partition_hour_key(started_at)

    name = init_source_name(instance, schema)
    if _round_managed(db, instance, schema):
        state = _existing_state(name)
        raise ConflictError(
            f"初始化 connector 未收尾，等待本轮结束：{name} state={state or 'MISSING'}"
        )
    cfg = _render_init_config(db, instance, schema, names)
    # 失败时不清理旧 connector/位点，避免破坏上一轮状态。
    topics_result = require_schema_topics(cfg)
    state = _existing_state(name)
    if state is not None:
        # 上一轮已终结，或无受管轮次的孤儿：不由队列接管，直接清掉重建；
        # 清空确认在 _drop_finished_round 内部、delete_connector 之前完成（REST 可答）。
        _drop_finished_round(name, state)
    else:
        _drop_stale_offsets(name)
        # connector 本就不存在：官方 DELETE offsets 无从下手（404），只能扫 topic 确认，
        # 读到残留则按原始 key 字节重放 tombstone 自救（少数路径，见函数注释）。
        _require_absent_offsets_cleared(name)
    created = state is None
    _reset_dwd_first_hour_keys(db, instance, schema, names, first_hour_key)
    connect_client.create_connector(name, cfg)

    from app.services.catalog import upsert_connector_row

    upsert_connector_row(
        db,
        name=name,
        role=ROLE_SOURCE_INIT,
        instance_name=instance,
        schema_name=schema,
        config=cfg,
        desired_state="RUNNING",
    )
    LOG.info(
        "init round started connector=%s rebuilt=%s instance=%s schema=%s tables=%s",
        name,
        not created,
        instance,
        schema,
        names,
    )
    return {
        "connector": name,
        "created": created,
        "tables": names,
        "topics": topics_result,
    }


def _read_offsets(name: str) -> tuple[bool, dict[str, Any] | None]:
    """权威读取 connector 位点（不走缓存）：返回 (本次是否可判定, 位点)。

    读取失败与「无位点」语义完全不同：前者不能作为任何判定依据（快照可能进行中），
    后者在「本轮已清空 offsets」的前提下才可解释为「本轮尚无进展」。
    必须走 read_offsets_exact：缓存会在 REST 瞬时失败时沿用旧值，而判定路径上的旧值
    就是上一轮的位点（snapshot 标记已摘），会被当成本轮快照完成。
    """
    try:
        return read_offsets_exact(name)
    except Exception:
        LOG.warning("read offsets failed connector=%s", name, exc_info=True)
        return False, None


def _init_offsets_done(name: str) -> bool:
    """初始化是否完成：位点存在且无 snapshot=true（initial_only 快照已收尾）。

    建连前已确认位点为空（_require_offsets_cleared），且读取走 read_offsets_exact，
    故此处的位点必为本轮快照产物——既不会是上一轮残留，也不会是缓存里的旧值。
    快照再快也不会漏判：判据不要求「观测到 snapshot=true」，只要求产物存在且已摘标记。
    """
    read_ok, payload = _read_offsets(name)
    if not read_ok or not payload:
        return False
    return not snapshot_in_progress(payload)


def _stopped_round_error(name: str) -> str | None:
    """连接器已 STOPPED 但本轮未判成功时的失败原因；None = 读不到位点，继续等。

    连接器已停，快照不可能再推进，故「没跑完」就是失败，不能当成成功（会误放行就绪
    门闸），也不必无限等待（位点不会再出现变化）。

    无位点一律判失败：已停的连接器不会再写入任何位点，等下去只会有两种结局——要么永远卡住
    （desired_state 停在 RUNNING，本库接入队列与就绪门闸被永久占住），要么某个外部动作清掉
    位点后同样卡住。
    """
    read_ok, payload = _read_offsets(name)
    if not read_ok:
        # 读不到位点：不能把「已停」直接变成失败，等下一轮监测重试。
        return None
    if payload is None:
        # 快照未启动，或收尾没把位点写进去：连接器已停就说明本轮没跑出结果。
        return "init connector stopped without offsets"
    if not snapshot_in_progress(payload):
        return None
    return "init connector stopped before snapshot completed"


def _round_started_at(db: Session, instance: str, schema: str) -> Any:
    """本轮启动时间：running 任务里最早的 started_at（无 running 任务返回 None）。

    最小观察期从轮次真正开始计，故取最早值；孤儿轮次（无 running 任务）视为「不年轻」，
    由调用方按快照标记判定，不会被观察期无限搁置。
    """
    from app.services.onboard_tasks import STATUS_RUNNING

    rows = db.scalars(
        select(CdcSchemaOnboardTask.started_at).where(
            CdcSchemaOnboardTask.instance_name == instance,
            CdcSchemaOnboardTask.schema_name == schema,
            CdcSchemaOnboardTask.status == STATUS_RUNNING,
        )
    ).all()
    stamps = [row for row in rows if row is not None]
    return min(stamps) if stamps else None


def _round_too_young(started_at: Any) -> bool:
    """轮次启动不足 INIT_MONITOR_MIN_AGE_SEC：快照尚未落盘位点，此时判定会误判完成。"""
    if started_at is None:
        return False
    min_age = max(0, get_settings().init_monitor_min_age_sec)
    if min_age == 0:
        return False
    return (now_utc_naive() - started_at) < timedelta(seconds=min_age)


def _judge_finished_round(
    db: Session, instance: str, schema: str, name: str, state: str
) -> tuple[bool, str | None] | None:
    """判定本轮是否该收尾：返回 (是否成功, 失败原因)，None 表示继续观察。

    成功：过了最小观察期，且本轮清空 offsets 后写入的位点已摘掉 snapshot 标记。
    失败两条通道（终态只有成功/失败，不存在续跑）：
    - 连接器已 STOPPED：位点不会再变，快照不可能再完成——位点没落盘，或仍带 snapshot 标记。
    - Connect 报 FAILED：连接器已失败，等下去不会自愈，不受观察期约束。
    最小观察期是唯一的时间约束：刚创建的连接器可能瞬时 STOPPED 而位点尚未落盘，期内一律
    不判定；观察期一过，两种终态都不会再变，必须给出结论，否则就绪门闸与本库队列被永久占住。
    """
    started_at = _round_started_at(db, instance, schema)
    if not _round_too_young(started_at):
        if _init_offsets_done(name):
            return True, None
        if state == "STOPPED":
            error = _stopped_round_error(name)
            if error is not None:
                return False, error
    if state == "FAILED":
        return False, "init connector FAILED"
    return None


def _mark_stopped(db: Session, name: str) -> None:
    """初始化轮次收尾：标记 STOPPED 并清掉最新位点行。

    init connector 快照结束即停止、不再消费增量，其位点无观测价值；留着会以
    caught_up=1 长期挂在前端（幽灵行）。历史样本按保留期留存。
    """
    from app.services.binlog_progress import purge_binlog_offsets

    row = get_by_business_key(db, CdcConnector, name)
    if row is None:
        return
    row.desired_state = "STOPPED"
    row.updated_at = now_utc_naive()
    purge_binlog_offsets(db, [name])
    db.flush()


def _monitor_one(db: Session, conn: Any) -> bool:
    """监测单个初始化 connector：返回是否收尾了一轮（未收尾 = 继续观察）。

    Connect 调用异常上抛，由调用方回滚重试下一轮。
    """
    from app.services.onboard_tasks import (
        STATUS_FAILED,
        STATUS_SUCCEEDED,
        finish_running_tasks,
    )

    name = conn.name
    instance = conn.instance_name
    schema = conn.schema_name or ""
    try:
        status = connect_client.get_status(name)
    except ConnectError as exc:
        if exc.status_code != 404:
            LOG.warning("init monitor status failed connector=%s: %s", name, exc)
            return False
        # 队列启动轮次时会删旧建新，期间 connector 短暂不存在：不算失败。
        started_at = _round_started_at(db, instance, schema)
        if _round_too_young(started_at):
            LOG.info(
                "init connector absent during round setup connector=%s instance=%s schema=%s",
                name,
                instance,
                schema,
            )
            return False
        _mark_stopped(db, name)
        finish_running_tasks(
            db, instance, schema, STATUS_FAILED, error="init connector missing"
        )
        db.commit()
        return True
    state = _round_state(status)
    verdict = _judge_finished_round(db, instance, schema, name, state)
    if verdict is None:
        return False
    ok, error = verdict
    if ok:
        if state != "STOPPED":
            connect_client.stop(name)
        _mark_stopped(db, name)
        finish_running_tasks(db, instance, schema, STATUS_SUCCEEDED)
        db.commit()
        LOG.info(
            "init round finished connector=%s state=%s instance=%s schema=%s",
            name,
            state,
            instance,
            schema,
        )
        return True
    # 收尾失败任务并停止 connector，让队列继续下一轮（可重新入队重试）。
    if state != "STOPPED":
        try:
            connect_client.stop(name)
        except ConnectError:
            LOG.warning("stop failed init connector=%s", name, exc_info=True)
    _mark_stopped(db, name)
    finish_running_tasks(db, instance, schema, STATUS_FAILED, error=error)
    db.commit()
    LOG.warning(
        "init round failed connector=%s instance=%s schema=%s err=%s",
        name,
        instance,
        schema,
        error,
    )
    return True


def monitor_init_connectors(db: Session) -> int:
    """独立监测：RUNNING 初始化 connector 快照结束后 stop 并收尾队列任务。

    2.5.4 已知 initial_only 偶发不自动停止，以 offsets 判定为准；已自停（STOPPED）
    的同样收尾。快照极快（监测从未见到 snapshot=true）时按「本轮产物已摘标记」判成功；
    已 STOPPED 但本轮位点没落盘或仍带 snapshot 标记的轮次判失败，避免就绪门闸与队列
    被永久卡住；Connect 报 FAILED（含 task FAILED 而 connector 仍报 RUNNING）立即判失败。
    收尾只产出成功/失败两种结果，不存在续跑。返回收尾轮次数。
    """
    snap = cache.get_catalog(db)
    candidates = [
        c
        for c in snap.connectors.values()
        if c.role == ROLE_SOURCE_INIT and c.desired_state == "RUNNING"
    ]
    if not candidates:
        return 0
    finished = 0
    for conn in candidates:
        try:
            if _monitor_one(db, conn):
                finished += 1
        except Exception:
            db.rollback()
            LOG.exception("init monitor failed connector=%s", conn.name)
    if finished:
        cache.invalidate_catalog()
    return finished
