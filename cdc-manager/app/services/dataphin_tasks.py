"""Dataphin 任务队列：新增库/新增 DWD 表入队，后台按依赖顺序创建-提交-发布。

约定任务名（对齐生产 DAG）：
    cdc_schema_ingestion_{instance}
      ├─ cdc_ods_load_{instance}_{schema}   # 加载前本层 binlog/ODS 演进
      └─ cdc_dwd_load_{instance}_{schema}   # 加载前本层模式演进；按表等待 ODS 账本
    ods_cdc_{schema}__{table}_{instance}_{mode}         # dwd readiness，无上游

schema_evolve 模板仅作物理 helper 源码/bundle 来源，不再创建或纳入现行调度链。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
import logging
from typing import Any
from urllib.parse import urlencode

from sqlalchemy import and_, or_, select, update
from sqlalchemy.orm import Session

from app.queries import get_by_business_key
from app.auth import current_operator
from app.config import get_settings
from app.exceptions import ConflictError
from app.models import CdcDataphinTask, CdcDwdTable, CdcSchema
from app.services import dataphin
from app.services.user_display import attach_user_display_names
from app.services.dataphin import (
    TPL_DWD_LOAD,
    TPL_DWD_READINESS,
    TPL_ODS_LOAD,
    TPL_SCHEMA_INGESTION,
    DataphinError,
    DataphinTaskSpec,
    dataphin_create_ready,
    dataphin_ready,
    require_create_ready,
)
from app.soft_delete import is_alive, not_deleted, require_alive
from app.tz import now_utc_naive
from app.validate import require_ident

LOG = logging.getLogger("cdc-manager.dataphin-task")

KIND_SCHEMA_INGESTION = "schema_ingestion"
KIND_SCHEMA_EVOLVE = "schema_evolve"
# 存量已同步任务；现行 DAG 为 ingestion → ods/dwd（load 内演进），不再创建 evolve/stg
KIND_STG_LOAD = "stg_load"
KIND_ODS_LOAD = "ods_load"
KIND_DWD_LOAD = "dwd_load"
KIND_DWD_READINESS = "dwd_readiness"
KNOWN_TASK_KINDS = frozenset(
    {
        KIND_SCHEMA_INGESTION,
        KIND_SCHEMA_EVOLVE,
        KIND_STG_LOAD,
        KIND_ODS_LOAD,
        KIND_DWD_LOAD,
        KIND_DWD_READINESS,
    }
)
PIPELINE_TASK_KINDS = frozenset(
    {
        KIND_SCHEMA_INGESTION,
        KIND_SCHEMA_EVOLVE,
        KIND_STG_LOAD,
        KIND_ODS_LOAD,
        KIND_DWD_LOAD,
    }
)

# 现行库级链路（创建/期望 DAG）
SCHEMA_CHAIN_TASK_KINDS = (
    KIND_ODS_LOAD,
    KIND_DWD_LOAD,
)
# 停用库时仍下线历史 evolve 节点
SCHEMA_OFFLINE_TASK_KINDS = (
    KIND_SCHEMA_EVOLVE,
    KIND_ODS_LOAD,
    KIND_DWD_LOAD,
)

STATUS_PENDING = "pending"
STATUS_RUNNING = "running"
STATUS_SUCCEEDED = "succeeded"
STATUS_FAILED = "failed"
STATUS_CANCELLED = "cancelled"
ACTIVE_STATUSES = (STATUS_PENDING, STATUS_RUNNING)

OPS_PUBLISHED = "published"
OPS_PAUSED = "paused"
OPS_UNPUBLISHED = "unpublished"

# 后台固化参数：业务日期 / 业务小时（延迟 1 小时对齐上一调度小时）
BIZDATE_VALUE = "$[yyyyMMdd-1/24]"
BIZHOUR_VALUE = "$[HH-1/24]"
# ods/dwd load 多表并行加载数，选填
DEFAULT_MAX_WORKERS = 4
MAX_WORKERS_LIMIT = 32

# 调度模板名（OpenAPI 暂不支持直接引用，后台按 config 固化同名 cron）
SCHEDULE_TEMPLATE_HOURLY = "Mysql-CDC-小时调度"
SCHEDULE_TEMPLATE_DWD_READINESS = "Mysql-CDC-DWD 就绪检测调度"
SCHEDULE_TEMPLATE_DWD_READINESS_DAY = "Mysql-CDC-DWD 就绪检测调度(天)"

# di/df 按天快照，就绪检测走天级调度
DWD_DAY_MODES = ("di", "df")

# running 超过该秒数视为进程中断，标记失败等待重试
_RUNNING_STALE_SEC = 600


def ingestion_task_name(instance: str) -> str:
    return f"cdc_schema_ingestion_{instance}"


def schema_task_name(prefix: str, instance: str, schema: str) -> str:
    return f"{prefix}_{instance}_{schema}"


def dwd_readiness_task_name(instance: str, schema: str, table: str, mode: str) -> str:
    """DWD 物理表名即任务名：ods_cdc_{schema}__{table}_{instance}_{mode}。"""
    return f"ods_cdc_{schema}__{table}_{instance}_{mode}"


def _tenant_dir(root: str, instance: str) -> str:
    """实例级目录：{root}/cdc-{instance}，与 ingestion 对齐。"""
    return f"{root.rstrip('/')}/cdc-{instance}"


def _instance_dir(instance: str) -> str:
    return _tenant_dir(get_settings().dataphin_ingestion_dir, instance)


def _schema_dir(instance: str, schema: str) -> str:
    return f"{_instance_dir(instance)}/{schema}"


def _readiness_dir(instance: str, schema: str) -> str:
    return f"{_tenant_dir(get_settings().dataphin_readiness_dir, instance)}/{schema}"


@dataclass(frozen=True)
class ExpectedTask:
    """目录约定下应存在的 Dataphin 任务（历史同步对照）。"""

    task_name: str
    task_kind: str
    instance: str
    schema: str | None
    directory: str
    template_name: str
    schedule_template: str
    params: tuple[dict[str, str], ...]
    upstreams: tuple[str, ...]
    table: str | None = None
    mode: str | None = None


def expected_ingestion(instance: str) -> ExpectedTask:
    instance = require_ident(instance, "instance")
    params = (
        {
            "Key": "src_instance",
            "Value": instance,
            "Description": "Mysql数据库实例名",
        },
        *_biz_params(),
    )
    return ExpectedTask(
        task_name=ingestion_task_name(instance),
        task_kind=KIND_SCHEMA_INGESTION,
        instance=instance,
        schema=None,
        directory=_instance_dir(instance),
        template_name=TPL_SCHEMA_INGESTION,
        schedule_template=SCHEDULE_TEMPLATE_HOURLY,
        params=params,
        upstreams=(),
    )


def expected_schema_chain(
    instance: str, schema: str, *, max_workers: int = DEFAULT_MAX_WORKERS
) -> list[ExpectedTask]:
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    workers = int(max_workers)
    ingest_name = ingestion_task_name(instance)
    ods_name = schema_task_name("cdc_ods_load", instance, schema)
    dwd_name = schema_task_name("cdc_dwd_load", instance, schema)
    directory = _schema_dir(instance, schema)
    chain = (
        (ods_name, KIND_ODS_LOAD, TPL_ODS_LOAD, workers, (ingest_name,)),
        (dwd_name, KIND_DWD_LOAD, TPL_DWD_LOAD, workers, (ingest_name,)),
    )
    rows: list[ExpectedTask] = []
    for task_name, kind, template_name, task_workers, upstreams in chain:
        rows.append(
            ExpectedTask(
                task_name=task_name,
                task_kind=kind,
                instance=instance,
                schema=schema,
                directory=directory,
                template_name=template_name,
                schedule_template=SCHEDULE_TEMPLATE_HOURLY,
                params=tuple(_schema_params(instance, schema, max_workers=task_workers)),
                upstreams=upstreams,
            )
        )
    return rows


def expected_dwd_readiness(instance: str, schema: str, table: str, mode: str) -> ExpectedTask:
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    table = require_ident(table, "table")
    is_day = mode in DWD_DAY_MODES
    params = (
        {"Key": "src_instance", "Value": instance, "Description": "Mysql数据库实例名"},
        {"Key": "src_schema", "Value": schema, "Description": "Mysql数据库名"},
        {"Key": "src_table", "Value": table, "Description": "Mysql源表名"},
        {"Key": "table_mode", "Value": mode, "Description": "DWD 表形态"},
        *_biz_params(),
    )
    return ExpectedTask(
        task_name=dwd_readiness_task_name(instance, schema, table, mode),
        task_kind=KIND_DWD_READINESS,
        instance=instance,
        schema=schema,
        table=table,
        mode=mode,
        directory=_readiness_dir(instance, schema),
        template_name=TPL_DWD_READINESS,
        schedule_template=(
            SCHEDULE_TEMPLATE_DWD_READINESS_DAY if is_day else SCHEDULE_TEMPLATE_DWD_READINESS
        ),
        params=params,
        upstreams=(),
    )


def list_expected_tasks(
    db: Session,
    *,
    instance: str | None = None,
    schema: str | None = None,
    include_readiness: bool = True,
) -> list[ExpectedTask]:
    """按控制面已接入库 / DWD 配置展开应存在的 Dataphin 任务。"""
    if schema and not instance:
        raise ValueError("instance is required when schema is set")
    inst = require_ident(instance, "instance") if instance else None
    sch = require_ident(schema, "schema") if schema else None
    q = select(CdcSchema).where(not_deleted(CdcSchema), CdcSchema.enabled == 1)
    if inst:
        q = q.where(CdcSchema.instance_name == inst)
    if sch:
        q = q.where(CdcSchema.schema_name == sch)
    schemas = list(
        db.scalars(q.order_by(CdcSchema.instance_name, CdcSchema.schema_name)).all()
    )
    out: list[ExpectedTask] = []
    seen_ingest: set[str] = set()
    for row in schemas:
        if row.instance_name not in seen_ingest:
            out.append(expected_ingestion(row.instance_name))
            seen_ingest.add(row.instance_name)
        out.extend(expected_schema_chain(row.instance_name, row.schema_name))
    if not include_readiness:
        return out
    dq = select(CdcDwdTable).where(not_deleted(CdcDwdTable), CdcDwdTable.enabled == 1)
    if inst:
        dq = dq.where(CdcDwdTable.src_instance == inst)
    if sch:
        dq = dq.where(CdcDwdTable.src_schema == sch)
    dwd_rows = list(
        db.scalars(
            dq.order_by(
                CdcDwdTable.src_instance,
                CdcDwdTable.src_schema,
                CdcDwdTable.src_table,
                CdcDwdTable.table_mode,
            )
        ).all()
    )
    for row in dwd_rows:
        out.append(
            expected_dwd_readiness(
                row.src_instance, row.src_schema, row.src_table, row.table_mode
            )
        )
    return out


def _readiness_expected_specs(
    db: Session,
    instance: str,
    schema: str,
    tables: list[tuple[str, str]] | None,
) -> list[ExpectedTask]:
    """当前页 (table, mode)；None 表示该库全部 ODS（数仓）配置。"""
    if tables is not None:
        pairs = list(dict.fromkeys(tables))
    else:
        dwd_rows = list(
            db.scalars(
                select(CdcDwdTable)
                .where(
                    not_deleted(CdcDwdTable),
                    CdcDwdTable.src_instance == instance,
                    CdcDwdTable.src_schema == schema,
                )
                .order_by(CdcDwdTable.src_table, CdcDwdTable.table_mode)
            ).all()
        )
        pairs = [(row.src_table, row.table_mode) for row in dwd_rows]
    return [
        expected_dwd_readiness(instance, schema, table, mode) for table, mode in pairs
    ]


def _biz_params() -> list[dict[str, str]]:
    return [
        {"Key": "bizdate", "Value": BIZDATE_VALUE, "Description": "业务日期(天)"},
        {"Key": "bizhour", "Value": BIZHOUR_VALUE, "Description": "业务小时"},
    ]


def _schema_params(
    instance: str, schema: str, *, max_workers: int | None = None
) -> list[dict[str, str]]:
    params = [
        {"Key": "src_instance", "Value": instance, "Description": "Mysql数据库实例名"},
        {"Key": "src_schema", "Value": schema, "Description": "Mysql数据库名"},
    ]
    if max_workers is not None:
        params.append(
            {
                "Key": "max_workers",
                "Value": str(max_workers),
                "Description": "多表并行加载数",
            }
        )
    return params + _biz_params()


def _console_ctx() -> dict[str, Any]:
    s = get_settings()
    return {
        "console_base": s.dataphin_console_base,
        "project_id": s.dataphin_project_id,
        "tenant_id": s.dataphin_tenant_id,
        "env": s.dataphin_console_env,
    }


def console_out() -> dict[str, Any]:
    """控制台深链公共参数。base 未配置时各 URL 为 null。"""
    s = get_settings()
    base = (s.dataphin_console_base or "").rstrip("/")
    return {
        "base": base or None,
        "project_id": s.dataphin_project_id or None,
        "tenant_id": s.dataphin_tenant_id or None,
        "env": (s.dataphin_console_env or "PROD").strip() or "PROD",
        "ingestion_dir": s.dataphin_ingestion_dir,
        "readiness_dir": s.dataphin_readiness_dir,
    }


def build_ops_url(
    node_id: str | None,
    *,
    console_base: str = "",
    project_id: int = 0,
    tenant_id: int = 0,
    env: str = "PROD",
) -> str | None:
    """拼 Dataphin 运维「周期任务」节点页（节点代码 Tab）。"""
    base = (console_base or "").rstrip("/")
    nid = (node_id or "").strip()
    if not base or not nid:
        return None
    qs = urlencode(
        {
            "env": env or "PROD",
            "nodeId": nid,
            "pageFrom": "monitor",
            "projectId": project_id,
            "searchText": nid,
            "tab": "script",
            "tenantId": tenant_id,
        }
    )
    return f"{base}/ops/taskOps/cycleNode?{qs}"


def build_instance_url(
    node_id: str | None,
    *,
    console_base: str = "",
    project_id: int = 0,
    tenant_id: int = 0,
    env: str = "PROD",
) -> str | None:
    """拼 Dataphin 运维「周期实例」列表（按节点过滤）。"""
    base = (console_base or "").rstrip("/")
    nid = (node_id or "").strip()
    if not base or not nid:
        return None
    qs = urlencode(
        {
            "env": env or "PROD",
            "isFolded": "true",
            "nodeId": nid,
            "nodeType": "DATA_PROCESS",
            "projectId": project_id,
            "searchText": nid,
            "tenantId": tenant_id,
        }
    )
    return f"{base}/ops/instanceOps/cycleInstance?{qs}"


def build_create_url(
    *,
    console_base: str = "",
    project_id: int = 0,
    tenant_id: int = 0,
    env: str = "PROD",
    file_id: int | str | None = None,
) -> str | None:
    """拼 Dataphin 数据开发页。目录/文件 FileId 进 codeManage 节点；否则进 /dev 首页。"""
    base = (console_base or "").rstrip("/")
    if not base:
        return None
    qs = urlencode(
        {
            "env": env or "PROD",
            "projectId": project_id,
            "tenantId": tenant_id,
        }
    )
    fid = str(file_id).strip() if file_id is not None else ""
    if fid and fid != "0":
        return f"{base}/dev/codeManage/{fid}?{qs}"
    return f"{base}/dev?{qs}"


def _landing_file_id_from_tasks(db: Session, directory: str) -> int | None:
    """已同步任务的 file_id。就绪目录按 schema 匹配，兼容 Dataphin 改名前的 directory。"""
    path = "/" + (directory or "").strip().strip("/")
    if path == "/":
        return None
    fid = db.scalars(
        select(CdcDataphinTask.file_id)
        .where(
            CdcDataphinTask.directory == path,
            CdcDataphinTask.file_id.is_not(None),
        )
        .limit(1)
    ).first()
    if fid:
        return int(fid)
    ready_root = (get_settings().dataphin_readiness_dir or "").rstrip("/")
    if ready_root and path.startswith(ready_root + "/"):
        parts = [p for p in path[len(ready_root) :].strip("/").split("/") if p]
        instance = schema = None
        # 新目录 {readiness}/cdc-{instance}/{schema}；旧目录 {readiness}/{schema}。
        if len(parts) == 2 and parts[0].startswith("cdc-"):
            instance, schema = parts[0][len("cdc-") :], parts[1]
        elif len(parts) == 1:
            schema = parts[0]
        if schema:
            conds = [
                CdcDataphinTask.task_kind == KIND_DWD_READINESS,
                CdcDataphinTask.src_schema == schema,
                CdcDataphinTask.file_id.is_not(None),
            ]
            if instance:
                conds.append(CdcDataphinTask.src_instance == instance)
            fid = db.scalars(
                select(CdcDataphinTask.file_id).where(*conds).limit(1)
            ).first()
            if fid:
                return int(fid)
    return None


def resolve_create_url(directory: str, db: Session | None = None) -> dict[str, Any]:
    """落地 URL：优先已同步任务 file_id；否则缓存 / ListFiles 该目录下文件。目录已存在但无 FileId 不阻断。"""
    path = "/" + (directory or "").strip().strip("/")
    if not path or path == "/":
        path = "/"
    ctx = _console_ctx()
    dir_id = None
    landing_id = None
    if path != "/" and dataphin_ready():
        if db is not None:
            landing_id = _landing_file_id_from_tasks(db, path)
        if landing_id is None:
            dir_id = dataphin.ensure_directory(path)
            landing_id = dataphin.first_file_in_directory(path)
    return {
        "directory": path,
        "directory_file_id": str(dir_id) if dir_id else None,
        "create_url": build_create_url(file_id=landing_id, **ctx),
    }


def task_out(
    row: CdcDataphinTask,
    *,
    live_node_id: str | None = None,
) -> dict[str, Any]:
    from app.serialize import dt_iso

    ctx = _console_ctx()
    node_id = live_node_id or row.node_id
    params = row.params_json or []
    upstreams = row.upstream_json or []
    return {
        "id": row.id,
        "task_name": row.task_name,
        "task_kind": row.task_kind,
        "src_instance": row.src_instance,
        "src_schema": row.src_schema,
        "src_table": row.src_table,
        "table_mode": row.table_mode,
        "directory": row.directory,
        "template_name": row.template_name,
        "schedule_template": row.schedule_template,
        "params": params,
        "upstreams": upstreams,
        "status": row.status,
        "ops_status": getattr(row, "ops_status", None),
        "ops_synced_at": dt_iso(getattr(row, "ops_synced_at", None)),
        "file_id": row.file_id,
        "node_id": node_id,
        "submit_id": row.submit_id,
        "ops_url": build_ops_url(node_id, **ctx),
        "instance_url": build_instance_url(node_id, **ctx),
        "create_url": build_create_url(file_id=row.file_id, **ctx),
        "error_message": row.error_message,
        "operator": row.operator or "",
        "created_at": dt_iso(row.created_at),
        "updated_at": dt_iso(row.updated_at),
        "finished_at": dt_iso(row.finished_at),
    }


def _get_by_name(db: Session, task_name: str) -> CdcDataphinTask | None:
    return db.scalars(
        select(CdcDataphinTask).where(CdcDataphinTask.task_name == task_name)
    ).first()


def _readiness_row(
    db: Session, instance: str, schema: str, table: str, mode: str
) -> CdcDataphinTask | None:
    return _get_by_name(db, dwd_readiness_task_name(instance, schema, table, mode))


def _published_in_prod(row: CdcDataphinTask) -> bool:
    """生产节点仍在：published/paused，或存量行有 NodeId 但尚未同步运维状态。"""
    if row.ops_status in (OPS_PUBLISHED, OPS_PAUSED):
        return True
    return not row.ops_status and bool(row.node_id)


def _should_offline(row: CdcDataphinTask) -> bool:
    return _published_in_prod(row)


def _mark_pending_for_recreate(row: CdcDataphinTask) -> None:
    """复位为待创建：保留 FileId 与 NodeId；清掉旧提交标识与运维态。

    保留 NodeId：`lookup_published_node` 的 miss 不证明节点已下线（`ListNodes` 未命中不等于下线），
    且生产节点可能仍在调度——下线判断（`_published_in_prod`）与控制台深链都依赖它。
    失效深链在重新发布写回新 NodeId 时自愈；`offline_batch_task` 对已不存在的节点按幂等跳过。
    """
    row.status = STATUS_PENDING
    row.submit_id = None
    row.ops_status = None
    row.ops_synced_at = None
    row.error_message = None
    row.finished_at = None
    row.operator = current_operator()
    row.updated_at = now_utc_naive()


def _sync_skip_existing(row: CdcDataphinTask | None) -> bool:
    """已发布/暂停且有 NodeId 才跳过；unpublished 必须再反查。"""
    if row is None:
        return False
    return row.ops_status in (OPS_PUBLISHED, OPS_PAUSED) and bool(row.node_id)


def _enqueue(
    db: Session,
    *,
    task_name: str,
    task_kind: str,
    instance: str,
    schema: str | None,
    directory: str,
    template_name: str,
    schedule_template: str,
    params: list[dict[str, str]],
    upstreams: list[str],
    table: str | None = None,
    mode: str | None = None,
    force: bool = False,
) -> CdcDataphinTask | None:
    """按任务名幂等入队；failed/cancelled 复位重试；已成功但生产节点不在时重新发布。

    任务已存在时只更新配置并复用原 FileId（提交阶段再反查，不重复建节点）。
    """
    now = now_utc_naive()
    existing = _get_by_name(db, task_name)
    if existing is not None:
        retryable = existing.status in (STATUS_FAILED, STATUS_CANCELLED)
        republish = existing.status == STATUS_SUCCEEDED and (
            force or not _published_in_prod(existing)
        )
        if not retryable and not republish:
            return None
        existing.task_kind = task_kind
        existing.src_instance = instance
        existing.src_schema = schema
        existing.src_table = table
        existing.table_mode = mode
        existing.directory = directory
        existing.template_name = template_name
        existing.schedule_template = schedule_template
        existing.params_json = params
        existing.upstream_json = upstreams
        _mark_pending_for_recreate(existing)
        db.flush()
        LOG.info("dataphin task re-enqueue id=%s name=%s", existing.id, task_name)
        return existing
    row = CdcDataphinTask(
        task_name=task_name,
        task_kind=task_kind,
        src_instance=instance,
        src_schema=schema,
        src_table=table,
        table_mode=mode,
        directory=directory,
        template_name=template_name,
        schedule_template=schedule_template,
        params_json=params,
        upstream_json=upstreams,
        status=STATUS_PENDING,
        operator=current_operator(),
        created_at=now,
        updated_at=now,
    )
    db.add(row)
    db.flush()
    LOG.info("dataphin task enqueue id=%s name=%s kind=%s", row.id, task_name, task_kind)
    return row


def _is_first_alive_schema(db: Session, instance: str, schema: str) -> bool:
    other = db.scalars(
        select(CdcSchema)
        .where(
            CdcSchema.instance_name == instance,
            CdcSchema.schema_name != schema,
            CdcSchema.enabled == 1,
            not_deleted(CdcSchema),
        )
        .limit(1)
    ).first()
    return other is None


def enqueue_schema_tasks(
    db: Session,
    instance: str,
    schema: str,
    *,
    max_workers: int | None = None,
) -> list[CdcDataphinTask]:
    """新增库：追加库级 ods/dwd；实例第一库时追加实例级 schema ingestion。"""
    if not dataphin_create_ready():
        return []
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    workers = DEFAULT_MAX_WORKERS if max_workers is None else int(max_workers)
    if workers < 1 or workers > MAX_WORKERS_LIMIT:
        raise ValueError(f"illegal max_workers: {max_workers}")
    rows: list[CdcDataphinTask] = []
    if _is_first_alive_schema(db, instance, schema):
        ingest = expected_ingestion(instance)
        row = _enqueue(
            db,
            task_name=ingest.task_name,
            task_kind=ingest.task_kind,
            instance=ingest.instance,
            schema=ingest.schema,
            directory=ingest.directory,
            template_name=ingest.template_name,
            schedule_template=ingest.schedule_template,
            params=list(ingest.params),
            upstreams=list(ingest.upstreams),
        )
        if row is not None:
            rows.append(row)
    for spec in expected_schema_chain(instance, schema, max_workers=workers):
        row = _enqueue(
            db,
            task_name=spec.task_name,
            task_kind=spec.task_kind,
            instance=spec.instance,
            schema=spec.schema,
            directory=spec.directory,
            template_name=spec.template_name,
            schedule_template=spec.schedule_template,
            params=list(spec.params),
            upstreams=list(spec.upstreams),
        )
        if row is not None:
            rows.append(row)
    return rows


def enqueue_dwd_readiness_task(
    db: Session,
    instance: str,
    schema: str,
    table: str,
    mode: str,
    *,
    force: bool = False,
) -> CdcDataphinTask | None:
    """新增 DWD 表：追加表级就绪检测任务（独立 DAG 根，无上游）。"""
    if not dataphin_create_ready():
        return None
    spec = expected_dwd_readiness(instance, schema, table, mode)
    return _enqueue(
        db,
        task_name=spec.task_name,
        task_kind=spec.task_kind,
        instance=spec.instance,
        schema=spec.schema,
        table=spec.table,
        mode=spec.mode,
        directory=spec.directory,
        template_name=spec.template_name,
        schedule_template=spec.schedule_template,
        params=list(spec.params),
        upstreams=list(spec.upstreams),
        force=force,
    )


def cancel_schema_tasks(db: Session, instance: str, schema: str) -> int:
    """停用库：取消未创建完成的库级任务，并下线已发布的库级任务。

    不含实例级 ingestion、存量 stg_load 与表级 dwd_readiness。仅下线生产调度、
    保留目录行（FileId）以便启用后由控制台同步复用；单条失败不阻断停用。
    """
    now = now_utc_naive()
    cancelled = db.execute(
        update(CdcDataphinTask)
        .where(
            CdcDataphinTask.src_instance == instance,
            CdcDataphinTask.src_schema == schema,
            CdcDataphinTask.task_kind.in_(SCHEMA_OFFLINE_TASK_KINDS),
            CdcDataphinTask.status.in_(ACTIVE_STATUSES),
        )
        .values(
            status=STATUS_CANCELLED,
            error_message="schema_disabled",
            updated_at=now,
            finished_at=now,
        )
    )
    n = int(cancelled.rowcount or 0)
    if not dataphin_ready():
        return n
    rows = list(
        db.scalars(
            select(CdcDataphinTask).where(
                CdcDataphinTask.src_instance == instance,
                CdcDataphinTask.src_schema == schema,
                CdcDataphinTask.task_kind.in_(SCHEMA_OFFLINE_TASK_KINDS),
            )
        ).all()
    )
    for row in rows:
        if not _should_offline(row):
            continue
        try:
            _offline_row(row)
            n += 1
        except DataphinError as exc:
            LOG.warning("dataphin offline on disable failed name=%s err=%s", row.task_name, exc)
            row.error_message = str(exc)[:1024]
            row.updated_at = now_utc_naive()
    return n


def _offline_row(row: CdcDataphinTask) -> None:
    """已发布则 OfflineBatchTask；无 FileId 时按目录树反查。保留代码节点。"""
    file_id = row.file_id
    if not file_id:
        file_id = dataphin.list_directory_files(row.directory).get(row.task_name)
    if not file_id:
        LOG.info("dataphin offline skip no file_id name=%s", row.task_name)
        return
    dataphin.offline_batch_task(
        int(file_id), comment=f"cdc-manager offline {row.task_name}"
    )
    now = now_utc_naive()
    row.file_id = int(file_id)
    row.node_id = None
    row.submit_id = None
    row.ops_status = OPS_UNPUBLISHED
    row.ops_synced_at = now
    row.updated_at = now
    row.error_message = None


def _task_row(
    db: Session, task_id: int, *, for_update: bool = False
) -> CdcDataphinTask:
    if for_update:
        # 串行化同一节点的发布请求，并刷新 Session 中可能缓存的旧队列状态。
        row = db.get(CdcDataphinTask, task_id, with_for_update=True, populate_existing=True)
    else:
        row = db.get(CdcDataphinTask, task_id)
    if row is None:
        raise KeyError(f"dataphin task not found: {task_id}")
    return row


def offline_task(db: Session, task_id: int) -> CdcDataphinTask:
    """下线已发布节点的生产调度；排队/执行期间拒绝，避免随后自动重新发布。"""
    if not dataphin_ready():
        raise DataphinError("dataphin not configured: DATAPHIN_* required")
    row = _task_row(db, task_id, for_update=True)
    if row.status in (STATUS_PENDING, STATUS_RUNNING):
        raise ConflictError(f"dataphin task already queued, cannot offline: {row.task_name}")
    _offline_row(row)
    db.flush()
    return row


def _refresh_task_upstreams(row: CdcDataphinTask) -> None:
    """手工发布/重试沿用首次入队的 DAG，替换存量依赖；不重置其他参数。"""
    if row.task_kind in (KIND_SCHEMA_INGESTION, KIND_DWD_READINESS):
        row.upstream_json = []
    elif row.task_kind in SCHEMA_CHAIN_TASK_KINDS:
        spec = next(
            spec for spec in expected_schema_chain(row.src_instance, row.src_schema)
            if spec.task_kind == row.task_kind
        )
        row.upstream_json = list(spec.upstreams)
    # stg_load 等历史任务没有现行 DAG 定义，保留原依赖。


def publish_task(db: Session, task_id: int) -> CdcDataphinTask:
    """BASIC 任务统一入队，复用首次发布路径重新提交当前配置。"""
    if not dataphin_ready():
        raise DataphinError("dataphin not configured: DATAPHIN_* required")
    row = _task_row(db, task_id, for_update=True)
    if row.status in (STATUS_PENDING, STATUS_RUNNING):
        raise ConflictError(f"dataphin task already queued: {row.task_name}")
    reason = _source_disabled_reason(db, row)
    if reason:
        raise ConflictError(f"dataphin task source disabled: {row.task_name} ({reason})")
    require_create_ready()
    # 先刷新现行 DAG，再入队；列表和后台依赖检查也使用同一份新依赖。
    _refresh_task_upstreams(row)
    _mark_pending_for_recreate(row)
    db.flush()
    return row


def offline_dwd_readiness_for_table(
    db: Session, instance: str, schema: str, table: str, mode: str
) -> CdcDataphinTask | None:
    """停用/删除 ODS 表：取消 pending，已发布则下线（不删除代码节点）。"""
    cancel_pending_dwd_readiness(db, instance, schema, table, mode)
    row = _readiness_row(db, instance, schema, table, mode)
    if row is None:
        return None
    if not dataphin_ready():
        return row
    if row.status == STATUS_RUNNING:
        LOG.info("dataphin readiness running, drain will abort: %s", row.task_name)
        return row
    _offline_row(row)
    db.flush()
    return row


def offline_dwd_readiness_task(
    db: Session, instance: str, schema: str, table: str, mode: str
) -> CdcDataphinTask | None:
    """手工下线就绪任务：与按 Id 下线相同，拒绝排队/执行中的任务。

    表停用/删除仍使用 offline_dwd_readiness_for_table，由源状态保证后台中止。
    """
    row = _readiness_row(db, instance, schema, table, mode)
    return offline_task(db, row.id) if row is not None else None


def publish_dwd_readiness_for_table(
    db: Session, instance: str, schema: str, table: str, mode: str
) -> CdcDataphinTask:
    row = _readiness_row(db, instance, schema, table, mode)
    if row is None:
        raise KeyError(
            f"dataphin readiness not synced: {instance}.{schema}.{table}.{mode}"
        )
    return publish_task(db, row.id)


def cancel_pending_dwd_readiness(
    db: Session, instance: str, schema: str, table: str, mode: str
) -> int:
    """取消未创建完成的就绪任务；drain 会按源状态中止。"""
    now = now_utc_naive()
    result = db.execute(
        update(CdcDataphinTask)
        .where(
            CdcDataphinTask.task_name
            == dwd_readiness_task_name(instance, schema, table, mode),
            CdcDataphinTask.status.in_(ACTIVE_STATUSES),
        )
        .values(
            status=STATUS_CANCELLED,
            error_message="dwd_table_disabled",
            updated_at=now,
            finished_at=now,
        )
    )
    return int(result.rowcount or 0)


def cancel_dwd_readiness_task(
    db: Session, instance: str, schema: str, table: str, mode: str
) -> int:
    """停用/删除 DWD：取消 pending 并下线已发布就绪任务。"""
    row = offline_dwd_readiness_for_table(db, instance, schema, table, mode)
    return 1 if row is not None else 0


def ensure_dwd_readiness_task(
    db: Session, instance: str, schema: str, table: str, mode: str
) -> CdcDataphinTask:
    """手动创建/重新发布就绪任务：入队 pending，后台复用 FileId 提交发布。"""
    require_create_ready()
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    table = require_ident(table, "table")
    mode = require_ident(mode, "mode")
    dwd = require_alive(
        get_by_business_key(db, CdcDwdTable, (instance, schema, table, mode)),
        f"dwd table not found: {instance}.{schema}.{table}.{mode}",
    )
    if not dwd.enabled:
        raise ConflictError(
            f"dwd table disabled: {instance}.{schema}.{table}.{mode}"
        )
    existing = _readiness_row(db, instance, schema, table, mode)
    if existing is not None and existing.status in ACTIVE_STATUSES:
        raise ConflictError(
            f"dataphin readiness already {existing.status}: {existing.task_name}"
        )
    row = enqueue_dwd_readiness_task(db, instance, schema, table, mode, force=True)
    if row is not None:
        return row
    if existing is None:
        raise DataphinError(
            f"dataphin readiness enqueue failed: {instance}.{schema}.{table}.{mode}"
        )
    return existing


def _require_kind(kind: str | None) -> str | None:
    if not kind:
        return None
    value = kind.strip()
    if value not in KNOWN_TASK_KINDS:
        raise ValueError(f"illegal task_kind: {kind}")
    return value


def list_tasks(
    db: Session,
    *,
    instance: str | None = None,
    schema: str | None = None,
    status: str | None = None,
    ops_status: str | None = None,
    kind: str | None = None,
    limit: int = 50,
    offset: int = 0,
) -> dict[str, Any]:
    limit = max(1, min(int(limit), 200))
    offset = max(0, int(offset))
    kind = _require_kind(kind)
    inst = require_ident(instance, "instance") if instance else None
    sch = require_ident(schema, "schema") if schema else None
    q = select(CdcDataphinTask)
    if inst:
        q = q.where(CdcDataphinTask.src_instance == inst)
    if sch:
        schema_match = CdcDataphinTask.src_schema == sch
        if inst:
            schema_match = or_(
                schema_match,
                and_(
                    CdcDataphinTask.src_schema.is_(None),
                    CdcDataphinTask.task_kind == KIND_SCHEMA_INGESTION,
                    CdcDataphinTask.src_instance == inst,
                ),
            )
        q = q.where(schema_match)
    if status:
        q = q.where(CdcDataphinTask.status == status)
    if ops_status:
        q = q.where(CdcDataphinTask.ops_status == ops_status)
    if kind:
        q = q.where(CdcDataphinTask.task_kind == kind)
    q = q.order_by(CdcDataphinTask.created_at.desc(), CdcDataphinTask.id.desc())
    rows = list(db.scalars(q.offset(offset).limit(limit)).all())
    items = [task_out(r) for r in rows]
    attach_user_display_names(db, items, ("operator",))
    return {
        "count": len(rows),
        "limit": limit,
        "offset": offset,
        "items": items,
    }


def _ops_counts() -> dict[str, int]:
    return {"count": 0, "published": 0, "paused": 0, "unpublished": 0}


def _import_sync_counts() -> dict[str, int]:
    return {"imported": 0, "updated": 0, "skipped": 0, "missing": 0}


def _apply_ops_nodes(
    rows: list[CdcDataphinTask],
    nodes: dict[str, dict[str, Any]],
) -> dict[str, int]:
    """更新有正向证据的行。ListNodes miss 保持原 ops_status / node_id。"""
    now = now_utc_naive()
    published = paused = unpublished = 0
    for row in rows:
        hit = nodes.get(row.task_name)
        if hit is not None:
            row.ops_synced_at = now
            if hit.get("unpublished"):
                row.ops_status = OPS_UNPUBLISHED
                row.node_id = None
                row.submit_id = None
            else:
                ops = dataphin.ops_status_from_live(hit, file_known=True)
                row.ops_status = ops
                if hit.get("node_id"):
                    row.node_id = str(hit["node_id"])
        ops = row.ops_status
        if ops == OPS_PUBLISHED:
            published += 1
        elif ops == OPS_PAUSED:
            paused += 1
        elif ops == OPS_UNPUBLISHED:
            unpublished += 1
    return {
        "count": len(rows),
        "published": published,
        "paused": paused,
        "unpublished": unpublished,
    }


def _lookup_row_ops(rows: list[CdcDataphinTask]) -> dict[str, dict[str, Any]]:
    return dataphin.lookup_ops_nodes(
        [row.task_name for row in rows],
        file_ids={row.task_name: row.file_id for row in rows},
    )


def _pipeline_rows(db: Session, instance: str, schema: str) -> list[CdcDataphinTask]:
    return list(
        db.scalars(
            select(CdcDataphinTask).where(
                CdcDataphinTask.task_kind.in_(PIPELINE_TASK_KINDS),
                CdcDataphinTask.src_instance == instance,
                or_(
                    CdcDataphinTask.src_schema == schema,
                    and_(
                        CdcDataphinTask.src_schema.is_(None),
                        CdcDataphinTask.task_kind == KIND_SCHEMA_INGESTION,
                    ),
                ),
            )
        ).all()
    )


def sync_pipeline_ops(db: Session, *, instance: str, schema: str) -> dict[str, Any]:
    """刷新当前库接入链路任务运维状态（ingestion → ods/dwd，不含就绪检测；存量 evolve/stg_load 仍刷新）。"""
    if not dataphin_ready():
        raise DataphinError("dataphin not configured: DATAPHIN_* required")
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    rows = _pipeline_rows(db, instance, schema)
    empty = {"instance": instance, "schema": schema, **_ops_counts()}
    if not rows:
        return empty
    counts = _apply_ops_nodes(rows, _lookup_row_ops(rows))
    db.flush()
    LOG.info(
        "dataphin pipeline ops synced instance=%s schema=%s rows=%s published=%s paused=%s unpublished=%s",
        instance,
        schema,
        counts["count"],
        counts["published"],
        counts["paused"],
        counts["unpublished"],
    )
    return {"instance": instance, "schema": schema, **counts}


def sync_task_ops(db: Session, task_id: int) -> CdcDataphinTask:
    """按单条任务名精确刷新运维状态。"""
    if not dataphin_ready():
        raise DataphinError("dataphin not configured: DATAPHIN_* required")
    row = _task_row(db, task_id)
    _apply_ops_nodes([row], _lookup_row_ops([row]))
    db.flush()
    return row


def sync_readiness_ops(
    db: Session,
    *,
    instance: str,
    schema: str,
    tables: list[tuple[str, str]] | None = None,
) -> dict[str, Any]:
    """同步当前页就绪任务：先反查 Dataphin 手动创建的节点写回本表，再刷新 ops_status。

    tables 为当前页 (table, mode)；None 表示该库全部 ODS 配置；[] 不打 Dataphin。
    按约定任务名精确查，不扫库前缀。
    """
    if not dataphin_ready():
        raise DataphinError("dataphin not configured: DATAPHIN_* required")
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    empty = {
        "instance": instance,
        "schema": schema,
        **_ops_counts(),
        **_import_sync_counts(),
    }
    if tables is not None and not tables:
        return empty
    specs = _readiness_expected_specs(db, instance, schema, tables)
    imported_out = _import_expected_tasks(db, specs)
    import_counts = {k: imported_out[k] for k in _import_sync_counts()}
    rows = list(
        db.scalars(
            select(CdcDataphinTask).where(
                CdcDataphinTask.task_kind == KIND_DWD_READINESS,
                CdcDataphinTask.src_instance == instance,
                CdcDataphinTask.src_schema == schema,
            )
        ).all()
    )
    if tables is not None:
        want = {
            dwd_readiness_task_name(instance, schema, table, mode) for table, mode in tables
        }
        rows = [row for row in rows if row.task_name in want]
    if not rows:
        return {**empty, **import_counts}
    counts = _apply_ops_nodes(rows, _lookup_row_ops(rows))
    db.flush()
    LOG.info(
        "dataphin readiness ops synced instance=%s schema=%s rows=%s "
        "published=%s paused=%s unpublished=%s imported=%s updated=%s missing=%s",
        instance,
        schema,
        counts["count"],
        counts["published"],
        counts["paused"],
        counts["unpublished"],
        import_counts["imported"],
        import_counts["updated"],
        import_counts["missing"],
    )
    return {"instance": instance, "schema": schema, **counts, **import_counts}


SYNC_ACTION_IMPORTED = "imported"
SYNC_ACTION_UPDATED = "updated"
SYNC_ACTION_SKIPPED = "skipped"
SYNC_ACTION_MISSING = "missing"
SYNC_ACTION_ENQUEUED = "enqueued"
SYNC_ACTION_RUNNING = "skipped_running"
SYNC_ACTION_CANCELLED = "skipped_cancelled"
SYNC_ACTION_QUEUED = "already_queued"
_EXISTING_CHUNK = 200


def _sync_item(
    spec: ExpectedTask,
    action: str,
    *,
    file_id: int | None = None,
    node_id: str | None = None,
    error: str | None = None,
) -> dict[str, Any]:
    return {
        "task_name": spec.task_name,
        "task_kind": spec.task_kind,
        "src_instance": spec.instance,
        "src_schema": spec.schema,
        "action": action,
        "file_id": file_id,
        "node_id": node_id,
        "error": error,
    }


def _stamp_imported(
    row: CdcDataphinTask,
    spec: ExpectedTask,
    *,
    file_id: int | None,
    node_id: str | None,
) -> None:
    now = now_utc_naive()
    row.task_kind = spec.task_kind
    row.src_instance = spec.instance
    row.src_schema = spec.schema
    row.src_table = spec.table
    row.table_mode = spec.mode
    row.directory = spec.directory
    row.template_name = spec.template_name
    row.schedule_template = spec.schedule_template
    row.params_json = list(spec.params)
    row.upstream_json = list(spec.upstreams)
    if file_id:
        row.file_id = file_id
    row.status = STATUS_SUCCEEDED
    row.error_message = None
    row.operator = current_operator()
    row.updated_at = now
    row.finished_at = now
    if node_id:
        row.node_id = str(node_id)
        row.ops_status = OPS_PUBLISHED
    else:
        row.node_id = None
        row.submit_id = None
        row.ops_status = OPS_UNPUBLISHED
    row.ops_synced_at = now


def _existing_by_names(db: Session, names: list[str]) -> dict[str, CdcDataphinTask]:
    out: dict[str, CdcDataphinTask] = {}
    if not names:
        return out
    for i in range(0, len(names), _EXISTING_CHUNK):
        chunk = names[i : i + _EXISTING_CHUNK]
        rows = db.scalars(
            select(CdcDataphinTask).where(CdcDataphinTask.task_name.in_(chunk))
        ).all()
        for row in rows:
            out[row.task_name] = row
    return out


def _import_expected_tasks(
    db: Session,
    expected: list[ExpectedTask],
    *,
    dry_run: bool = False,
    enqueue_missing: bool = False,
) -> dict[str, Any]:
    """反查 Dataphin 已有文件/节点写入本队列；enqueue_missing 时缺失的入队待创建。

    未发布的代码节点也会写入，可供发布。本地 pending/running 行不覆盖；本地已是 published/paused 且有 NodeId 的跳过。
    探查到同名文件时只写回 FileId 复用，不重复 Create；pending 行保持排队，由 drain 复用后提交发布。
    """
    existing_map = _existing_by_names(db, [spec.task_name for spec in expected])
    dir_cache: dict[str, dict[str, int]] = {}
    items: list[dict[str, Any]] = []
    imported = updated = skipped = missing = 0
    enqueued = running = cancelled = queued = 0
    to_import: list[tuple[ExpectedTask, CdcDataphinTask | None, int | None, str | None]] = []
    to_enqueue: list[ExpectedTask] = []

    def files_of(directory: str) -> dict[str, int]:
        cached = dir_cache.get(directory)
        if cached is not None:
            return cached
        mapping = dataphin.list_directory_files(directory)
        dir_cache[directory] = mapping
        return mapping

    for spec in expected:
        existing = existing_map.get(spec.task_name)
        if _sync_skip_existing(existing):
            skipped += 1
            continue
        if existing is not None and existing.status == STATUS_RUNNING:
            running += 1
            items.append(
                _sync_item(
                    spec,
                    SYNC_ACTION_RUNNING,
                    file_id=existing.file_id,
                    node_id=existing.node_id,
                )
            )
            continue
        if existing is not None and existing.status == STATUS_CANCELLED and not enqueue_missing:
            cancelled += 1
            items.append(
                _sync_item(
                    spec,
                    SYNC_ACTION_CANCELLED,
                    file_id=existing.file_id,
                    node_id=existing.node_id,
                )
            )
            continue
        if existing is not None and existing.status == STATUS_PENDING:
            # 队列仍 pending：本队列拥有创建流程，不覆盖状态；drain 会复用探查到的 FileId 只做提交发布。
            queued += 1
            items.append(
                _sync_item(
                    spec,
                    SYNC_ACTION_QUEUED,
                    file_id=existing.file_id,
                    node_id=existing.node_id,
                )
            )
            continue
        file_id = files_of(spec.directory).get(spec.task_name)
        node = dataphin.lookup_published_node(spec.task_name, file_id)
        node_id = (node or {}).get("node_id") if node else None
        # 已发布节点，或已有代码文件：写回 FileId 复用，不重复 Create。
        if node_id or file_id:
            if existing is not None:
                updated += 1
                action = SYNC_ACTION_UPDATED
            else:
                imported += 1
                action = SYNC_ACTION_IMPORTED
            to_import.append((spec, existing, file_id, node_id))
            items.append(_sync_item(spec, action, file_id=file_id, node_id=node_id))
            continue
        if enqueue_missing:
            enqueued += 1
            if not dry_run:
                to_enqueue.append(spec)
            items.append(_sync_item(spec, SYNC_ACTION_ENQUEUED, file_id=file_id))
            continue
        missing += 1
        items.append(_sync_item(spec, SYNC_ACTION_MISSING, file_id=file_id, node_id=node_id))

    if not dry_run:
        now = now_utc_naive()
        for spec, existing, file_id, node_id in to_import:
            row = existing
            if row is None:
                row = CdcDataphinTask(
                    task_name=spec.task_name,
                    created_at=now,
                    updated_at=now,
                    status=STATUS_SUCCEEDED,
                )
                db.add(row)
            _stamp_imported(row, spec, file_id=file_id, node_id=node_id)
        for spec in to_enqueue:
            _enqueue(
                db,
                task_name=spec.task_name,
                task_kind=spec.task_kind,
                instance=spec.instance,
                schema=spec.schema,
                directory=spec.directory,
                template_name=spec.template_name,
                schedule_template=spec.schedule_template,
                params=list(spec.params),
                upstreams=list(spec.upstreams),
                table=spec.table,
                mode=spec.mode,
                force=True,
            )
        db.flush()

    return {
        "dry_run": dry_run,
        "enqueue_missing": enqueue_missing,
        "expected": len(expected),
        "imported": imported,
        "updated": updated,
        "skipped": skipped,
        "missing": missing,
        "enqueued": enqueued,
        "skipped_running": running,
        "skipped_cancelled": cancelled,
        "already_queued": queued,
        "items": items,
    }


def sync_catalog_tasks(
    db: Session,
    *,
    instance: str | None = None,
    schema: str | None = None,
    dry_run: bool = False,
    include_readiness: bool = True,
    enqueue_missing: bool = False,
) -> dict[str, Any]:
    """把控制面已接入对象对应的 Dataphin 节点写入本队列。

    有 FileId / NodeId 的只反查写入，不重新 Create。未发布的代码节点也会写入。
    Dataphin 找不到的默认只报告；enqueue_missing 时入队 pending 由后台创建。
    本地已是 published/paused 且有 NodeId 的跳过。
    """
    if not dataphin_ready():
        raise DataphinError("dataphin not configured: DATAPHIN_* required")
    if enqueue_missing:
        require_create_ready()
    expected = list_expected_tasks(
        db,
        instance=instance,
        schema=schema,
        include_readiness=include_readiness,
    )
    return _import_expected_tasks(
        db, expected, dry_run=dry_run, enqueue_missing=enqueue_missing
    )


def retry_task(db: Session, task_id: int) -> CdcDataphinTask:
    """failed / cancelled 复位为 pending，等待后台重试。"""
    row = _task_row(db, task_id)
    if row.status not in (STATUS_FAILED, STATUS_CANCELLED):
        raise ConflictError(f"dataphin task not retryable: {task_id} status={row.status}")
    reason = _source_disabled_reason(db, row)
    if reason:
        raise ConflictError(f"dataphin task source disabled: {row.task_name} ({reason})")
    require_create_ready()
    _refresh_task_upstreams(row)
    _mark_pending_for_recreate(row)
    db.flush()
    return row


def _source_disabled_reason(db: Session, row: CdcDataphinTask) -> str | None:
    """源库/DWD 已停用或删除时返回原因，排水与重试用。"""
    if row.task_kind == KIND_DWD_READINESS:
        dwd = get_by_business_key(
            db,
            CdcDwdTable,
            (row.src_instance, row.src_schema, row.src_table, row.table_mode),
        )
        if not is_alive(dwd) or not dwd.enabled:
            return "dwd_table_disabled"
        return None
    if row.task_kind == KIND_SCHEMA_INGESTION:
        other = db.scalars(
            select(CdcSchema)
            .where(
                CdcSchema.instance_name == row.src_instance,
                CdcSchema.enabled == 1,
                not_deleted(CdcSchema),
            )
            .limit(1)
        ).first()
        return None if other is not None else "schema_disabled"
    if not row.src_schema:
        return "schema_disabled"
    sch = get_by_business_key(db, CdcSchema, (row.src_instance, row.src_schema))
    if not is_alive(sch) or not sch.enabled:
        return "schema_disabled"
    return None


def _abort_disabled(row: CdcDataphinTask, reason: str) -> None:
    now = now_utc_naive()
    row.status = STATUS_CANCELLED
    row.error_message = reason
    row.updated_at = now
    row.finished_at = now


def _offline_after_disabled_publish(row: CdcDataphinTask) -> None:
    """停用后误发布：尽量下线生产调度。"""
    try:
        _offline_row(row)
    except DataphinError as exc:
        LOG.warning(
            "dataphin offline after disable failed name=%s err=%s",
            row.task_name,
            exc,
        )
        row.error_message = str(exc)[:1024]


def _spec_from_row(row: CdcDataphinTask) -> DataphinTaskSpec:
    s = get_settings()
    if row.schedule_template == SCHEDULE_TEMPLATE_DWD_READINESS_DAY:
        period, cron = "DAILY", s.dataphin_dwd_readiness_day_cron
    elif row.schedule_template == SCHEDULE_TEMPLATE_DWD_READINESS:
        period, cron = "HOURLY", s.dataphin_dwd_readiness_cron
    else:
        period, cron = "HOURLY", s.dataphin_hourly_cron
    modules = {
        KIND_SCHEMA_INGESTION: ["pymysql", "oss2"],
        KIND_STG_LOAD: ["pymysql", "oss2"],
    }.get(row.task_kind, ["pymysql"])
    target = f"{row.src_instance}" + (f".{row.src_schema}" if row.src_schema else "")
    return DataphinTaskSpec(
        name=row.task_name,
        directory=row.directory,
        template_name=row.template_name,
        schedule_period=period,
        cron_expression=cron,
        params=list(row.params_json or []),
        upstreams=[str(u) for u in (row.upstream_json or [])],
        python_modules=modules,
        description=f"cdc-manager auto: {row.task_kind} {target}",
    )


def _upstream_blocked(db: Session, row: CdcDataphinTask) -> bool:
    """上游任务在本队列中且未发布成功时挂起，保证按 DAG 顺序创建。"""
    upstreams = [str(u) for u in (row.upstream_json or [])]
    if not upstreams:
        return False
    blocking = db.scalars(
        select(CdcDataphinTask).where(
            CdcDataphinTask.task_name.in_(upstreams),
            CdcDataphinTask.status.in_(
                (STATUS_PENDING, STATUS_RUNNING, STATUS_FAILED, STATUS_CANCELLED)
            ),
        )
    ).first()
    return blocking is not None


def _recover_stale_running(db: Session) -> int:
    """进程中断残留的 running 任务标失败，等待重试。"""
    stale_before = now_utc_naive() - timedelta(seconds=_RUNNING_STALE_SEC)
    result = db.execute(
        update(CdcDataphinTask)
        .where(
            CdcDataphinTask.status == STATUS_RUNNING,
            CdcDataphinTask.updated_at < stale_before,
        )
        .values(
            status=STATUS_FAILED,
            error_message="worker interrupted",
            updated_at=now_utc_naive(),
            finished_at=now_utc_naive(),
        )
    )
    return int(result.rowcount or 0)


def drain_dataphin_tasks(db: Session) -> int:
    """按入队顺序执行 pending 任务；上游未成功的挂起到下一轮。

    返回本轮发布成功的任务数；中断残留的 running 行恢复为 failed 只记日志、不计入返回值。
    """
    if not dataphin_create_ready():
        return 0
    stale = _recover_stale_running(db)
    if stale:
        db.commit()
        LOG.warning("dataphin stale running tasks recovered: %s", stale)
    rows = list(
        db.scalars(
            select(CdcDataphinTask)
            .where(CdcDataphinTask.status == STATUS_PENDING)
            .order_by(CdcDataphinTask.created_at.asc(), CdcDataphinTask.id.asc())
        ).all()
    )
    done = 0
    for row in rows:
        reason = _source_disabled_reason(db, row)
        if reason:
            _abort_disabled(row, reason)
            db.commit()
            continue
        if _upstream_blocked(db, row):
            continue
        claimed = db.execute(
            update(CdcDataphinTask)
            .where(
                CdcDataphinTask.id == row.id,
                CdcDataphinTask.status == STATUS_PENDING,
            )
            .values(status=STATUS_RUNNING, updated_at=now_utc_naive())
        )
        if int(claimed.rowcount or 0) <= 0:
            continue
        db.commit()
        db.expire(row)
        try:
            reason = _source_disabled_reason(db, row)
            if reason:
                _abort_disabled(row, reason)
                db.commit()
                continue
            spec = _spec_from_row(row)
            recorded = int(row.file_id) if row.file_id else None
            file_id = dataphin.ensure_task_file(spec, recorded)
            if recorded != int(file_id):
                row.file_id = int(file_id)
                row.updated_at = now_utc_naive()
                db.commit()
            result = dataphin.submit_and_publish(spec, int(file_id))
            # 仅在本次提交成功并返回 NodeId 后写回生产标识；失败时保留旧节点。
            row.node_id = result.node_id
            row.submit_id = result.submit_id
            row.ops_status = OPS_PUBLISHED
            row.ops_synced_at = now_utc_naive()
            reason = _source_disabled_reason(db, row)
            if reason:
                _offline_after_disabled_publish(row)
                _abort_disabled(row, reason)
                LOG.warning(
                    "dataphin task aborted after publish id=%s name=%s reason=%s",
                    row.id,
                    row.task_name,
                    reason,
                )
            else:
                row.status = STATUS_SUCCEEDED
                row.error_message = None
                done += 1
                LOG.info(
                    "dataphin task published id=%s name=%s file_id=%s",
                    row.id,
                    row.task_name,
                    result.file_id,
                )
        except Exception as exc:
            reason = _source_disabled_reason(db, row)
            if reason:
                _abort_disabled(row, reason)
            else:
                row.status = STATUS_FAILED
                row.error_message = str(exc)[:1024]
            LOG.exception("dataphin task failed id=%s name=%s", row.id, row.task_name)
        row.updated_at = now_utc_naive()
        if row.status != STATUS_RUNNING and row.finished_at is None:
            row.finished_at = now_utc_naive()
        try:
            db.commit()
        except Exception:
            db.rollback()
            LOG.exception("commit dataphin task result id=%s", row.id)
    return done
