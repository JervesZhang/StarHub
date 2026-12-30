from __future__ import annotations

from datetime import datetime

from sqlalchemy import select, update
from sqlalchemy.orm import Session

from app.queries import get_by_business_key
from app.auth import current_operator
from app.exceptions import ConflictError
from app.models import CdcDwdTable, CdcSchema, CdcTable
from app.services.dag_registry import pause_dag, register_dags
from app.services.ods_names import cdc_warehouse_ods
from app.soft_delete import is_alive, mark_deleted, not_deleted, require_alive, revive
from app.tz import now_utc_naive
from app.validate import require_ident, unique_idents

DWD_MODES = frozenset({"cur", "chain", "hi", "di", "hf", "df"})
DWD_HOUR_MODES = frozenset({"hi", "hf"})
DWD_DAY_MODES = frozenset({"di", "df"})
# StarRocks partition_live_number = 保留分区个数（小时表按小时、天表按天）
DEFAULT_DWD_HOUR_PARTITION_LIVE_NUMBER = 720  # hi/hf：30 天
DEFAULT_DWD_DAY_PARTITION_LIVE_NUMBER = 90  # di/df：90 天


def _require_mode(mode: str) -> str:
    value = (mode or "").strip().lower()
    if value not in DWD_MODES:
        raise ValueError(f"illegal table_mode: {mode!r}")
    return value


def resolve_partition_live_number(mode: str, value: int | None) -> int | None:
    """cur/chain 无分区；hi/hf 默认 720；di/df 默认 90。"""
    if mode in ("cur", "chain"):
        if value is not None:
            raise ValueError("partition_live_number only applies to hi/hf/di/df")
        return None
    if value is None:
        if mode in DWD_HOUR_MODES:
            return DEFAULT_DWD_HOUR_PARTITION_LIVE_NUMBER
        return DEFAULT_DWD_DAY_PARTITION_LIVE_NUMBER
    if value <= 0:
        raise ValueError(f"illegal partition_live_number: {value}")
    return value


def _require_ident_list(values: list | None, field: str, *, allow_empty: bool) -> list[str]:
    if values is None:
        return []
    if not isinstance(values, list):
        raise ValueError(f"{field} must be a list")
    if not values:
        if allow_empty:
            return []
        raise ValueError(f"{field} is empty")
    return unique_idents([str(v) for v in values], field)


def _require_schema(db: Session, instance: str, schema: str) -> None:
    row = get_by_business_key(db, CdcSchema, (instance, schema))
    if not is_alive(row) or not row.enabled:
        raise KeyError(f"schema not found: {instance}.{schema}")


def _src_table_first_hour_key(
    db: Session, instance: str, schema: str, table: str
) -> str | None:
    """Use the source's current boundary, never its historical creation time.

    A planned source may still be disabled when its DWD config is created.
    Source onboarding will advance the config when that boundary changes.
    Missing/deleted sources and legacy NULL boundaries remain unknown.
    """
    row = get_by_business_key(db, CdcTable, (instance, schema, table))
    return (row.first_hour_key or None) if is_alive(row) else None


def _later_first_hour_key(current: str | None, source: str | None) -> str | None:
    return max(current or "", source or "") or None


def advance_dwd_first_hour_keys(
    db: Session, instance: str, schema: str, tables: list[str], hour: str, now: datetime
) -> None:
    """Advance live DWD configs on source onboarding; never enable or revive them.

    The conditional UPDATE preserves a later boundary even under concurrent writes.
    Explicit snapshot/cold-rebuild markers remain owned by init_connector.
    """
    if not tables:
        return
    # Production sessions disable autoflush. Include DWD configs staged in this
    # transaction before the conditional UPDATE (flush is not a commit).
    db.flush()
    db.execute(
        update(CdcDwdTable)
        .where(
            CdcDwdTable.src_instance == instance,
            CdcDwdTable.src_schema == schema,
            CdcDwdTable.src_table.in_(tables),
            CdcDwdTable.table_mode.in_(DWD_MODES),
            not_deleted(CdcDwdTable),
            (CdcDwdTable.first_hour_key.is_(None)) | (CdcDwdTable.first_hour_key < hour),
        )
        .values(first_hour_key=hour, updated_at=now, updated_by=current_operator())
    )


def summarize_dwd_tables(
    db: Session,
    *,
    instance: str | None = None,
    schema: str | None = None,
) -> dict:
    """实例库 DWD 配置启用/停用统计。"""
    if instance:
        require_ident(instance, "instance")
    if schema:
        require_ident(schema, "schema")
    q = select(CdcDwdTable).where(not_deleted(CdcDwdTable))
    if instance:
        q = q.where(CdcDwdTable.src_instance == instance)
    if schema:
        q = q.where(CdcDwdTable.src_schema == schema)
    rows = list(db.scalars(q).all())
    by_schema: dict[tuple[str, str], dict] = {}
    enabled_n = 0
    disabled_n = 0
    for r in rows:
        if r.enabled:
            enabled_n += 1
        else:
            disabled_n += 1
        key = (r.src_instance, r.src_schema)
        item = by_schema.setdefault(
            key,
            {
                "instance": r.src_instance,
                "schema": r.src_schema,
                "enabled": 0,
                "disabled": 0,
                "total": 0,
            },
        )
        item["total"] += 1
        if r.enabled:
            item["enabled"] += 1
        else:
            item["disabled"] += 1
    return {
        "count": len(rows),
        "enabled": enabled_n,
        "disabled": disabled_n,
        "items": [by_schema[k] for k in sorted(by_schema)],
    }


def list_dwd_tables(
    db: Session,
    instance: str,
    schema: str,
    *,
    table: str | None = None,
) -> list[CdcDwdTable]:
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    # GET 允许已停用库：下拉含 cdc_schema.enabled=0，仍要列出残留 DWD。
    row = get_by_business_key(db, CdcSchema, (instance, schema))
    if not is_alive(row):
        raise KeyError(f"schema not found: {instance}.{schema}")
    q = select(CdcDwdTable).where(
        CdcDwdTable.src_instance == instance,
        CdcDwdTable.src_schema == schema,
        not_deleted(CdcDwdTable),
    )
    if table:
        table = require_ident(table, "table")
        q = q.where(CdcDwdTable.src_table == table)
    rows = db.scalars(
        q.order_by(CdcDwdTable.src_table, CdcDwdTable.table_mode)
    ).all()
    return list(rows)


def validate_dwd_table_batch(
    db: Session,
    instance: str,
    schema: str,
    bodies: list,
    *,
    allowed_tables: set[str],
) -> None:
    """Validate a composite ODS plan before any connector/table mutation runs."""
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    seen: set[tuple[str, str]] = set()
    for body in bodies:
        src_table = require_ident(body.src_table, "src_table")
        mode = _require_mode(body.table_mode)
        key = (src_table, mode)
        if key in seen:
            raise ValueError(f"duplicate ods table: {src_table}.{mode}")
        seen.add(key)
        if src_table not in allowed_tables:
            raise ValueError(
                f"ODS source table is not included in the resulting onboarding tables: {src_table}"
            )
        _require_ident_list(body.pk_columns, "pk_columns", allow_empty=False)
        _require_ident_list(body.track_columns, "track_columns", allow_empty=True)
        require_ident(body.business_db, "business_db")
        resolve_partition_live_number(mode, body.partition_live_number)
        existing = get_by_business_key(db, CdcDwdTable, (instance, schema, src_table, mode))
        if is_alive(existing):
            raise ConflictError(
                f"dwd table already exists: {instance}.{schema}.{src_table}.{mode}"
            )


def create_dwd_table_batch(
    db: Session, instance: str, schema: str, bodies: list
) -> list[CdcDwdTable]:
    return [create_dwd_table(db, instance, schema, body) for body in bodies]


def create_dwd_table(db: Session, instance: str, schema: str, body) -> CdcDwdTable:
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    _require_schema(db, instance, schema)
    src_table = require_ident(body.src_table, "src_table")
    mode = _require_mode(body.table_mode)
    pk_columns = _require_ident_list(body.pk_columns, "pk_columns", allow_empty=False)
    track_columns = _require_ident_list(
        body.track_columns, "track_columns", allow_empty=True
    )
    business_db = require_ident(body.business_db, "business_db")
    partition_live_number = resolve_partition_live_number(
        mode, body.partition_live_number
    )
    first_hour_key = (
        _src_table_first_hour_key(db, instance, schema, src_table)
        if body.enabled
        else None
    )
    key = (instance, schema, src_table, mode)
    existing = get_by_business_key(db, CdcDwdTable, key)
    if is_alive(existing):
        raise ConflictError(
            f"dwd table already exists: {instance}.{schema}.{src_table}.{mode}"
        )
    now = now_utc_naive()
    operator = current_operator()
    if existing is not None:
        if existing.business_db != business_db or existing.pk_columns != pk_columns:
            raise ConflictError("restoring a retained target cannot change business_db or pk_columns")
        existing.track_columns = track_columns
        existing.partition_live_number = partition_live_number
        existing.first_hour_key = _later_first_hour_key(
            existing.first_hour_key, first_hour_key
        )
        existing.enabled = 1 if body.enabled else 0
        revive(existing, now)
        if existing.enabled:
            # 重新启用即重新提交；旧生产态不能阻止应用当前调度/重试配置。
            ods = cdc_warehouse_ods(schema, src_table, instance, mode)
            register_dags(
                db,
                f"{instance}.{schema}",
                [{"dag_id": ods, "run_kind": "ods_load", "ods_table": ods, "subtitle": ods}],
                {"frequency": "hourly"},
            )
        return existing
    row = CdcDwdTable(
        src_instance=instance,
        src_schema=schema,
        src_table=src_table,
        table_mode=mode,
        business_db=business_db,
        pk_columns=pk_columns,
        track_columns=track_columns,
        partition_live_number=partition_live_number,
        first_hour_key=first_hour_key,
        enabled=1 if body.enabled else 0,
        created_by=operator,
        updated_by=operator,
        created_at=now,
        updated_at=now,
        last_evolved_at=None,
    )
    db.add(row)
    if row.enabled:
        ods = cdc_warehouse_ods(schema, src_table, instance, mode)
        register_dags(
            db,
            f"{instance}.{schema}",
            [{"dag_id": ods, "run_kind": "ods_load", "ods_table": ods, "subtitle": ods}],
            {"frequency": "hourly"},
        )
    return row


def update_dwd_table(
    db: Session, instance: str, schema: str, table: str, mode: str, body
) -> CdcDwdTable:
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    table = require_ident(table, "table")
    mode = _require_mode(mode)
    row = require_alive(
        get_by_business_key(db, CdcDwdTable, (instance, schema, table, mode)),
        f"dwd table not found: {instance}.{schema}.{table}.{mode}",
    )
    now = now_utc_naive()
    if body.business_db is not None:
        value = require_ident(body.business_db, "business_db")
        if value != row.business_db:
            raise ConflictError("retained target business_db cannot be changed")
    if body.pk_columns is not None:
        value = _require_ident_list(body.pk_columns, "pk_columns", allow_empty=False)
        if value != row.pk_columns:
            raise ConflictError("retained target primary keys cannot be changed")
    if body.track_columns is not None:
        row.track_columns = _require_ident_list(
            body.track_columns, "track_columns", allow_empty=True
        )
    if body.partition_live_number is not None:
        row.partition_live_number = resolve_partition_live_number(
            mode, body.partition_live_number
        )
    if body.enabled is not None:
        was_enabled = bool(row.enabled)
        if was_enabled and not body.enabled:
            from app.services.dag_registry import pause_dag
            _detach_dag(db, instance, schema, table, mode)
        row.enabled = 1 if body.enabled else 0
        if body.enabled and not was_enabled:
            row.first_hour_key = _later_first_hour_key(
                row.first_hour_key, _src_table_first_hour_key(db, instance, schema, table)
            )
            # 即使停用时配置不齐、未能下线，也不能因旧已发布状态跳过。
            ods = cdc_warehouse_ods(schema, table, instance, mode)
            register_dags(
                db,
                f"{instance}.{schema}",
                [{"dag_id": ods, "run_kind": "ods_load", "ods_table": ods, "subtitle": ods}],
                {"frequency": "hourly"},
            )
    row.updated_at = now
    row.updated_by = current_operator()
    return row


def delete_dwd_table(
    db: Session, instance: str, schema: str, table: str, mode: str
) -> None:
    instance = require_ident(instance, "instance")
    schema = require_ident(schema, "schema")
    table = require_ident(table, "table")
    mode = _require_mode(mode)
    row = require_alive(
        get_by_business_key(db, CdcDwdTable, (instance, schema, table, mode)),
        f"dwd table not found: {instance}.{schema}.{table}.{mode}",
    )
    _detach_dag(db, instance, schema, table, mode)
    mark_deleted(row, now_utc_naive())
    row.enabled = 0


def _detach_dag(db: Session, instance: str, schema: str, table: str, mode: str) -> None:
    # Remove only this table DAG association, never pause the entire CDC job.
    from app.models import HubJobDag
    from sqlalchemy import delete
    dag_id = cdc_warehouse_ods(schema, table, instance, mode)
    db.execute(delete(HubJobDag).where(HubJobDag.job_id == f"{instance}.{schema}",
                                      HubJobDag.dag_id == dag_id))
    pause_dag(db, dag_id, True)
