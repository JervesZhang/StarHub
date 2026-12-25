from fastapi import APIRouter, Depends, Path, Query
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.auth import CurrentUser, require_user
from app.db import get_db
from app.http_errors import http_from_exc
from app.models import CdcConnector, CdcPartitionReadiness
from app.schemas import FinalizeReadiness
from app.serialize import (
    cached_connector_out,
    dt_iso,
    load_record_out,
    parse_utc_naive,
    readiness_out_with_gate,
    require_ts_order,
)
from app.services.load_records import (
    delete_load_record,
    query_ingest_volume,
    query_load_records,
    summarize_load_records,
)
from app.services.cache import cache, copy_connector
from app.services import dwd_tables
from app.services.binlog_progress import (
    ROLE_SOURCE_INIT,
    collect_binlog_offsets,
    query_binlog_offsets,
)
from app.services.monitor import refresh_all, schema_connectors_healthy
from app.services.source_connectors import source_name_for_schema
from app.services.offsets import (
    OFFSET_QUERY_DEFAULT_LIMIT,
    OFFSET_QUERY_MAX_LIMIT,
    collect_offsets,
    query_offsets,
)
from app.services.onboard_tasks import running_init_snapshot
from app.services.user_display import attach_user_display_names
from app.services.readiness import (
    evaluate_hour,
    evaluate_table,
    finalize_ods,
    init_gate_blocked_tables,
    previous_utc_hour_key,
)
from app.soft_delete import not_deleted
from app.templating import instance_source_name, schema_sink_name, topic_prefix
from app.tz import partition_tz_name
from app.validate import require_hour_key, require_ident, resolve_hour_span

router = APIRouter(
    prefix="/api/v1/status",
    tags=["status"],
    dependencies=[Depends(require_user)],
)


def _overlay_schema_items(db: Session, rows) -> list:
    from app.serialize import schema_readiness_out
    from app.services.done_obs import overlay_cdc_schema_readiness

    return overlay_cdc_schema_readiness(db, [schema_readiness_out(r) for r in rows])


@router.get("/connectors")
def list_connector_status(
    instance: str | None = Query(None),
    schema: str | None = Query(None),
    db: Session = Depends(get_db),
):
    snap = cache.get_catalog(db)
    statuses = cache.get_status_map(db)
    rows = list(snap.connectors.values())
    if instance:
        rows = [
            r
            for r in rows
            if r.instance_name == instance
            or (r.role == "schema_sink" and instance in snap.instances)
        ]
    if schema:
        effective_names = {
            source_name_for_schema(s)
            for s in snap.schemas
            if s.schema_name == schema and (not instance or s.instance_name == instance)
        }
        rows = [r for r in rows if r.schema_name == schema or r.name in effective_names]
    rows.sort(key=lambda r: r.name)
    return [
        cached_connector_out(
            r, statuses.get(r.name), include_config=False, include_status_tasks=False
        )
        for r in rows
    ]


@router.post("/connectors/refresh")
def refresh_connectors(
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        n = refresh_all(db)
        return {"refreshed": n}
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/inventory")
def inventory(
    instance: str | None = Query(None),
    schema: str | None = Query(None),
    biz_hour_key: str | None = Query(None, pattern=r"^\d{10}$"),
    include_config: bool = Query(False),
    db: Session = Depends(get_db),
):
    try:
        return _inventory(instance, schema, biz_hour_key, db, include_config=include_config)
    except Exception as exc:
        raise http_from_exc(exc) from exc


def _schema_connectors(
    db: Session, instance: str, schema: str, *, include_deleted: bool
) -> list:
    """库级 Connector（source / sink / source_init）。include_deleted 用于已停用库，
    使停用前软删的行也能展示，满足「不管库是否停用，Connector 都应展现」。"""
    q = select(CdcConnector).where(
        CdcConnector.instance_name == instance,
        CdcConnector.schema_name == schema,
    )
    if not include_deleted:
        q = q.where(not_deleted(CdcConnector))
    return [copy_connector(r) for r in db.scalars(q).all()]


def _inventory(
    instance: str | None,
    schema: str | None,
    biz_hour_key: str | None,
    db: Session,
    *,
    include_config: bool = False,
):
    if instance:
        require_ident(instance, "instance")
    if schema:
        require_ident(schema, "schema")
    if biz_hour_key:
        require_hour_key(biz_hour_key)
    snap = cache.get_catalog(db)
    statuses = cache.get_status_map(db)
    init_rounds, init_tables = running_init_snapshot(db)
    # 带小时：与 readiness 门闸同口径（含 started_at <= hour_end）；无小时：运营视图看当前清单
    hour_blocked: set[tuple[str, str, str]] | None = (
        init_gate_blocked_tables(db, biz_hour_key) if biz_hour_key else None
    )
    ready_map: dict[tuple[str, str, str], CdcPartitionReadiness] = {}
    if biz_hour_key:
        rq = select(CdcPartitionReadiness).where(
            CdcPartitionReadiness.biz_hour_key == biz_hour_key
        )
        if instance:
            rq = rq.where(CdcPartitionReadiness.src_instance == instance)
        if schema:
            rq = rq.where(CdcPartitionReadiness.src_schema == schema)
        for r in db.scalars(rq):
            ready_map[(r.src_instance, r.src_schema, r.src_table)] = r

    instances = sorted(snap.instances.values(), key=lambda i: i.name)
    if instance:
        instances = [i for i in instances if i.name == instance]
        if not instances:
            raise KeyError(f"instance not found: {instance}")
    result = []
    all_schema_items = []
    for inst in instances:
        schemas = [
            s
            for s in snap.schemas
            if s.instance_name == inst.name and (schema is None or s.schema_name == schema)
        ]
        schema_items = []
        for sch in schemas:
            healthy, notes = schema_connectors_healthy(
                db, inst.name, sch.schema_name
            )
            if sch.enabled:
                conns = [
                    c
                    for c in snap.connectors.values()
                    if c.instance_name == inst.name and c.schema_name == sch.schema_name
                ]
            else:
                # 已停用库：目录行仍保留（含旧逻辑软删的行），一律展示。
                conns = _schema_connectors(
                    db, inst.name, sch.schema_name, include_deleted=True
                )
            conns.sort(key=lambda c: c.name)
            tables = [
                t
                for t in snap.tables
                if t.instance_name == inst.name and t.schema_name == sch.schema_name
            ]
            tables.sort(key=lambda t: t.table_name)
            sk = (inst.name, sch.schema_name)
            round_started = init_rounds.get(sk)
            round_tables = init_tables.get(sk, set())
            table_items = []
            schema_snap = False
            for t in tables:
                ready = ready_map.get((inst.name, sch.schema_name, t.table_name))
                tkey = (inst.name, sch.schema_name, t.table_name)
                in_init = (
                    tkey in hour_blocked
                    if hour_blocked is not None
                    else t.table_name in round_tables
                )
                item = (
                    readiness_out_with_gate(ready, blocked_keys={tkey} if in_init else set())
                    if ready
                    else None
                )
                # 有 readiness 行：未落地才 hold；无行：在门闸/清单内即 hold
                table_hold = False
                if in_init:
                    if item is not None:
                        table_hold = bool(item.get("snapshot_in_progress"))
                    else:
                        table_hold = True
                if t.enabled and table_hold:
                    schema_snap = True
                table_items.append(
                    {
                        "table_name": t.table_name,
                        "enabled": t.enabled,
                        "readiness": item,
                    }
                )
            effective_source_name = source_name_for_schema(sch)
            effective_source = snap.connectors.get(effective_source_name)
            schema_items.append(
                {
                    "schema_name": sch.schema_name,
                    "enabled": sch.enabled,
                    # Keep server_id as the schema allocation for API compatibility;
                    # source_server_id is the identity of the Source actually serving this schema.
                    "server_id": sch.server_id,
                    "source_server_id": (
                        inst.instance_source_server_id
                        if sch.source_connector_mode == "instance"
                        else sch.server_id
                    ),
                    "init_server_id": sch.init_server_id,
                    "source_connector_mode": sch.source_connector_mode,
                    "source_connector_name": effective_source_name,
                    "source_shared": sch.source_connector_mode == "instance",
                    "effective_source": (
                        cached_connector_out(
                            effective_source,
                            statuses.get(effective_source.name),
                            include_config=include_config,
                            include_status_tasks=False,
                        )
                        if effective_source is not None
                        else None
                    ),
                    "created_by": getattr(sch, "created_by", "") or "",
                    "updated_by": getattr(sch, "updated_by", "") or "",
                    "created_at": dt_iso(sch.created_at),
                    "updated_at": dt_iso(sch.updated_at),
                    "connectors_healthy": healthy,
                    "health_notes": notes or None,
                    # 与表级同口径：存在仍受 init 门闸的启用表，而非「库有 running 轮次」
                    "snapshot_in_progress": schema_snap,
                    "init_round": (
                        {
                            "started_at": dt_iso(round_started),
                            "tables": sorted(round_tables),
                        }
                        if round_started is not None
                        else None
                    ),
                    "connectors": [
                        cached_connector_out(
                            c,
                            statuses.get(c.name),
                            include_config=include_config,
                            include_status_tasks=False,
                        )
                        for c in conns
                    ],
                    "tables": table_items,
                }
            )
        sink = snap.connectors.get(schema_sink_name())
        schema_sink = [sink] if sink is not None else []
        shared_source = snap.connectors.get(instance_source_name(inst.name))
        all_schema_items.extend(schema_items)
        result.append(
            {
                "instance": inst.name,
                "topic_prefix": topic_prefix(inst.name),
                "instance_source": (
                    cached_connector_out(
                        shared_source,
                        statuses.get(shared_source.name),
                        include_config=include_config,
                        include_status_tasks=False,
                    )
                    if shared_source is not None
                    else None
                ),
                "schema_sink": [
                    cached_connector_out(
                        c,
                        statuses.get(c.name),
                        include_config=include_config,
                        include_status_tasks=False,
                    )
                    for c in schema_sink
                ],
                "schemas": schema_items,
            }
        )
    attach_user_display_names(db, all_schema_items, ("created_by", "updated_by"))
    return result


@router.get("/readiness")
def get_readiness(
    instance: str | None = Query(None),
    schema: str | None = Query(None),
    table: str | None = Query(None),
    biz_hour_key: str | None = Query(None, pattern=r"^\d{10}$"),
    from_hour: str | None = Query(None, pattern=r"^\d{10}$"),
    to_hour: str | None = Query(None, pattern=r"^\d{10}$"),
    landing_ready: bool | None = Query(None),
    is_ready: bool | None = Query(None),
    db: Session = Depends(get_db),
):
    try:
        if instance:
            require_ident(instance, "instance")
        if schema:
            require_ident(schema, "schema")
        if table:
            require_ident(table, "table")
        keys = resolve_hour_span(biz_hour_key, from_hour, to_hour, required=True)
    except Exception as exc:
        raise http_from_exc(exc) from exc
    gate_key = keys[-1]
    q = select(CdcPartitionReadiness).where(
        CdcPartitionReadiness.biz_hour_key.in_(keys)
    )
    if instance:
        q = q.where(CdcPartitionReadiness.src_instance == instance)
    if schema:
        q = q.where(CdcPartitionReadiness.src_schema == schema)
    if table:
        q = q.where(CdcPartitionReadiness.src_table == table)
    rows = db.scalars(q).all()
    # 闸门防漏检：已启用但本小时尚无就绪行的表必须阻断 all_landing_ready，
    # 否则新接入表在首次评估前会被整库闸门放过。闸门字段按区间结束小时计算。
    enabled = cache.enabled_tables(db, instance=instance, schema=schema)
    if table:
        enabled = [t for t in enabled if t.table_name == table]
    enabled_keys = {(t.instance_name, t.schema_name, t.table_name) for t in enabled}
    rows = [
        r
        for r in rows
        if (r.src_instance, r.src_schema, r.src_table) in enabled_keys
    ]
    # 闸门只对「接入起始小时 <= 结束小时」的表负责；接入更晚的表在该小时无责任，
    # 不计入 missing / all_landing_ready，避免当天新接入表对上一小时误告、统计不准。
    responsible = [
        t for t in enabled if not t.first_hour_key or t.first_hour_key <= gate_key
    ]
    responsible_keys = {
        (t.instance_name, t.schema_name, t.table_name) for t in responsible
    }
    gate_rows = [
        r
        for r in rows
        if r.biz_hour_key == gate_key
        and (r.src_instance, r.src_schema, r.src_table) in responsible_keys
    ]
    present = {(r.src_instance, r.src_schema, r.src_table) for r in gate_rows}
    missing = sorted(
        f"{t.instance_name}.{t.schema_name}.{t.table_name}"
        for t in responsible
        if (t.instance_name, t.schema_name, t.table_name) not in present
    )
    all_landing = bool(gate_rows) and not missing and all(r.landing_ready for r in gate_rows)
    all_ready = bool(gate_rows) and not missing and all(r.is_ready for r in gate_rows)
    # init 仅挡清单内未落地表；不再整库强制关闭 all_* 闸。
    blocked = init_gate_blocked_tables(db, gate_key)
    if instance:
        blocked = {k for k in blocked if k[0] == instance}
    if schema:
        blocked = {k for k in blocked if k[1] == schema}
    if table:
        blocked = {k for k in blocked if k[2] == table}
    landed_keys = {
        (r.src_instance, r.src_schema, r.src_table)
        for r in gate_rows
        if r.landing_ready
    }
    # 与表级 items 同口径：仅清单内且尚未落地的责任表
    table_held = False
    for t in responsible:
        key = (t.instance_name, t.schema_name, t.table_name)
        if key in blocked and key not in landed_keys:
            table_held = True
            break
    if landing_ready is not None:
        rows = [r for r in rows if bool(r.landing_ready) == landing_ready]
    if is_ready is not None:
        rows = [r for r in rows if bool(r.is_ready) == is_ready]
    rows.sort(
        key=lambda r: (r.biz_hour_key, r.src_instance, r.src_schema, r.src_table)
    )
    init_rounds, init_tables = running_init_snapshot(db)
    items = []
    for r in rows:
        items.append(readiness_out_with_gate(r, blocked_keys=blocked))
    from app.services.done_obs import overlay_cdc_readiness

    items = overlay_cdc_readiness(db, items)
    return {
        "biz_hour_key": gate_key,
        "from_hour": keys[0],
        "to_hour": keys[-1],
        "partition_timezone": partition_tz_name(),
        "count": len(items),
        "missing_tables": missing,
        "all_landing_ready": all_landing,
        "all_partition_ready": all_ready,
        "snapshot_in_progress": table_held,
        "init_rounds": [
            {
                "instance_name": i,
                "schema_name": s,
                "started_at": dt_iso(ts),
                "tables": sorted(init_tables.get((i, s), set())),
            }
            for (i, s), ts in sorted(init_rounds.items())
            if (not instance or i == instance) and (not schema or s == schema)
        ],
        "items": items,
    }


@router.get("/schema-readiness")
def get_schema_readiness(
    instance: str | None = Query(None),
    biz_hour_key: str | None = Query(None, pattern=r"^\d{10}$"),
    from_hour: str | None = Query(None, pattern=r"^\d{10}$"),
    to_hour: str | None = Query(None, pattern=r"^\d{10}$"),
    is_ready: bool | None = Query(None),
    db: Session = Depends(get_db),
):
    """实例级 Schema Change 小时就绪（schema_ingestion 闸门）。"""
    try:
        if instance:
            require_ident(instance, "instance")
        keys = resolve_hour_span(biz_hour_key, from_hour, to_hour, required=True)
    except Exception as exc:
        raise http_from_exc(exc) from exc
    from app.models import CdcSchemaReadiness
    from app.serialize import schema_readiness_out

    q = select(CdcSchemaReadiness).where(
        CdcSchemaReadiness.biz_hour_key.in_(keys)
    )
    if instance:
        q = q.where(CdcSchemaReadiness.src_instance == instance)
    if is_ready is not None:
        q = q.where(CdcSchemaReadiness.is_ready == (1 if is_ready else 0))
    rows = db.scalars(q.order_by(
        CdcSchemaReadiness.src_instance.asc(),
        CdcSchemaReadiness.biz_hour_key.asc(),
    )).all()
    return {
        "partition_timezone": partition_tz_name(),
        "biz_hour_keys": keys,
        "count": len(rows),
        "items": _overlay_schema_items(db, rows),
    }


@router.post("/schema-readiness/evaluate")
def post_schema_evaluate(
    biz_hour_key: str | None = Query(None, pattern=r"^\d{10}$"),
    instance: str | None = Query(None),
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    """重新计算实例级 Schema 就绪。"""
    try:
        if instance:
            require_ident(instance, "instance")
        from app.services.schema_readiness import evaluate_schema_hour

        n_schema = evaluate_schema_hour(db, biz_hour_key, instance=instance)
        db.flush()
        return {
            "schema_evaluated": n_schema,
            "biz_hour_key": biz_hour_key or previous_utc_hour_key(),
        }
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/readiness/evaluate")
def post_evaluate(
    biz_hour_key: str | None = Query(None, pattern=r"^\d{10}$"),
    instance: str | None = Query(None),
    schema: str | None = Query(None),
    table: str | None = Query(None),
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        if instance:
            require_ident(instance, "instance")
        if schema:
            require_ident(schema, "schema")
        if table:
            require_ident(table, "table")
        if table and not (instance and schema):
            raise ValueError("instance and schema are required when table is set")
        if instance and schema and table and biz_hour_key:
            row = evaluate_table(db, instance, schema, table, biz_hour_key)
            db.flush()
            return readiness_out_with_gate(
                row, blocked_keys=init_gate_blocked_tables(db, biz_hour_key)
            )
        from app.services.schema_readiness import evaluate_schema_hour

        n = evaluate_hour(
            db, biz_hour_key, instance=instance, schema=schema, table=table
        )
        db.flush()
        # 未指定库表时同步评估实例级 schema 就绪；savepoint 隔离，失败不回滚表级结果。
        n_schema = 0
        schema_error = None
        if table is None and schema is None:
            try:
                with db.begin_nested():
                    n_schema = evaluate_schema_hour(
                        db, biz_hour_key, instance=instance
                    )
            except Exception as schema_exc:  # noqa: BLE001
                schema_error = str(schema_exc)
        out = {
            "evaluated": n,
            "schema_evaluated": n_schema,
            "biz_hour_key": biz_hour_key or previous_utc_hour_key(),
        }
        if schema_error:
            out["schema_error"] = schema_error
        return out
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/readiness/{instance}/{schema}/{table}/{biz_hour_key}/finalize")
def post_finalize(
    instance: str,
    schema: str,
    table: str,
    biz_hour_key: str,
    body: FinalizeReadiness,
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        require_ident(instance, "instance")
        require_ident(schema, "schema")
        require_ident(table, "table")
        require_hour_key(biz_hour_key)
        row = finalize_ods(
            db,
            instance,
            schema,
            table,
            biz_hour_key,
            last_stg_ingest_ts=parse_utc_naive(body.last_stg_ingest_ts),
            last_ods_ingest_ts=parse_utc_naive(body.last_ods_ingest_ts),
            ods_consumed=body.ods_consumed,
        )
        db.flush()
        return readiness_out_with_gate(
            row, blocked_keys=init_gate_blocked_tables(db, biz_hour_key)
        )
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/offsets")
def get_offsets(
    instance: str = Query(...),
    schema: str | None = Query(None),
    table: str | None = Query(None),
    kind: str | None = Query(None, pattern=r"^schema_sink$"),
    from_ts: str | None = Query(None, alias="from"),
    to_ts: str | None = Query(None, alias="to"),
    limit: int = Query(
        OFFSET_QUERY_DEFAULT_LIMIT, ge=1, le=OFFSET_QUERY_MAX_LIMIT
    ),
    db: Session = Depends(get_db),
):
    try:
        require_ident(instance, "instance")
        # kind=schema_sink：实例级 schema topic；否则必须带业务库
        offset_kind = kind or None
        if offset_kind == "schema_sink":
            schema = None
            table = None
        else:
            if not schema:
                raise ValueError("schema is required when kind is not schema_sink")
            require_ident(schema, "schema")
            if table:
                require_ident(table, "table")
        start = parse_utc_naive(from_ts)
        end = parse_utc_naive(to_ts)
        require_ts_order(start, end)
        rows = query_offsets(
            db,
            instance=instance,
            schema=schema,
            table=table,
            start=start,
            end=end,
            limit=limit,
            kind=offset_kind,
        )
    except Exception as exc:
        raise http_from_exc(exc) from exc
    return [
        {
            "src_instance": r.src_instance,
            "src_schema": r.src_schema,
            "src_table": r.src_table,
            "topic": r.topic,
            "partition_id": r.partition_id,
            "group_id": r.group_id,
            "group_state": r.group_state,
            "committed_offset": r.committed_offset,
            "high_watermark": r.high_watermark,
            "low_watermark": r.low_watermark,
            "lag": r.lag,
            "collect_ts": dt_iso(r.collect_ts),
        }
        for r in rows
    ]


@router.get("/binlog-offsets")
def get_binlog_offsets(
    instance: str = Query(...),
    schema: str = Query(...),
    role: str | None = Query(None, pattern=r"^(source|source_init)$"),
    from_ts: str | None = Query(None, alias="from"),
    to_ts: str | None = Query(None, alias="to"),
    limit: int = Query(
        OFFSET_QUERY_DEFAULT_LIMIT, ge=1, le=OFFSET_QUERY_MAX_LIMIT
    ),
    db: Session = Depends(get_db),
):
    try:
        require_ident(instance, "instance")
        require_ident(schema, "schema")
        start = parse_utc_naive(from_ts)
        end = parse_utc_naive(to_ts)
        require_ts_order(start, end)
        rows = query_binlog_offsets(
            db,
            instance=instance,
            schema=schema,
            role=role,
            start=start,
            end=end,
            limit=limit,
        )
    except Exception as exc:
        raise http_from_exc(exc) from exc
    return [
        {
            "connector_name": r.connector_name,
            "instance_name": r.instance_name,
            "schema_name": r.schema_name,
            "connector_role": r.connector_role,
            "binlog_file": r.binlog_file,
            "binlog_pos": r.binlog_pos,
            "ts_sec": r.ts_sec,
            "snapshot_in_progress": r.snapshot_in_progress,
            "master_file": r.master_file,
            "master_pos": r.master_pos,
            "master_binlog_file_bytes": r.master_binlog_file_bytes,
            "master_binlog_expire_sec": r.master_binlog_expire_sec,
            "behind_bytes": (
                None if r.connector_role == ROLE_SOURCE_INIT else r.behind_bytes
            ),
            "caught_up": r.caught_up,
            "collect_ts": dt_iso(r.collect_ts),
        }
        for r in rows
    ]


@router.post("/binlog-offsets/collect")
def post_collect_binlog_offsets(
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        n = collect_binlog_offsets(db)
        return {"collected": n}
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/load-records")
def get_load_records(
    instance: str | None = Query(None),
    schema: str | None = Query(None),
    table: str | None = Query(None),
    layer: str | None = Query(
        None, pattern=r"^(stg|ods|dwd_(cur|chain|hi|di|hf|df))$"
    ),
    biz_hour_key: str | None = Query(None, pattern=r"^\d{10}$"),
    from_hour: str | None = Query(None, pattern=r"^\d{10}$"),
    to_hour: str | None = Query(None, pattern=r"^\d{10}$"),
    status: str | None = Query(None, pattern=r"^(ok|failed|skipped)$"),
    limit: int = Query(200, ge=1, le=2000),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
):
    try:
        keys = resolve_hour_span(biz_hour_key, from_hour, to_hour)
        rows, total = query_load_records(
            db,
            instance=instance,
            schema=schema,
            table=table,
            layer=layer,
            hour_keys=keys or None,
            status=status,
            limit=limit,
            offset=offset,
        )
    except Exception as exc:
        raise http_from_exc(exc) from exc
    return {
        "count": len(rows),
        "total": total,
        "limit": limit,
        "offset": offset,
        "from_hour": keys[0] if keys else None,
        "to_hour": keys[-1] if keys else None,
        "items": [load_record_out(r) for r in rows],
    }


@router.get("/ingest-volume")
def get_ingest_volume(
    from_hour: str = Query(..., pattern=r"^\d{10}$"),
    to_hour: str = Query(..., pattern=r"^\d{10}$"),
    instance: str | None = Query(None),
    schema: str | None = Query(None),
    table: str | None = Query(None),
    db: Session = Depends(get_db),
):
    """接入数据量曲线：ODS（Binlog）成功加载 rows_hint 按时/日汇总。最长 31 天；≤7 天按小时。"""
    try:
        return query_ingest_volume(
            db,
            from_hour=from_hour,
            to_hour=to_hour,
            instance=instance,
            schema=schema,
            table=table,
        )
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/load-summary")
def get_load_summary(
    biz_hour_key: str | None = Query(None, pattern=r"^\d{10}$"),
    instance: str | None = Query(None),
    schema: str | None = Query(None),
    db: Session = Depends(get_db),
):
    """ODS/DWD 上一小时（或指定小时）落地总览。默认 previous partition hour。layers.stg 仅存量。

    enabled 分母只计 first_hour_key 为空或 <= 该小时的表；当前小时新接入不计入上一小时。
    """
    try:
        hour = require_hour_key(biz_hour_key) if biz_hour_key else previous_utc_hour_key()
        return summarize_load_records(
            db, biz_hour_key=hour, instance=instance, schema=schema
        )
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/dwd-stats")
def get_dwd_stats(
    instance: str | None = Query(None),
    schema: str | None = Query(None),
    db: Session = Depends(get_db),
):
    """实例库 DWD 表启用/停用统计。"""
    try:
        return dwd_tables.summarize_dwd_tables(db, instance=instance, schema=schema)
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.delete("/load-records/{instance}/{schema}/{table}/{layer}/{biz_hour_key}")
def remove_load_record(
    instance: str,
    schema: str,
    table: str,
    layer: str = Path(pattern=r"^(stg|ods|dwd_(cur|chain|hi|di|hf|df))$"),
    biz_hour_key: str = Path(pattern=r"^\d{10}$"),
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    """删除加载记录以强制 Dataphin 重跑该层；不删仓内数据。删 ods 同时解开该小时 Signal③。"""
    try:
        target = delete_load_record(
            db,
            instance=instance,
            schema=schema,
            table=table,
            layer=layer,
            biz_hour_key=biz_hour_key,
        )
        return {"deleted": target}
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.post("/offsets/collect")
def post_collect_offsets(
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    try:
        n = collect_offsets(db)
        return {"collected": n}
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/done")
def get_done(
    from_partition: str | None = Query(None),
    to_partition: str | None = Query(None),
    kind: str | None = Query(None),
    job_id: str | None = Query(None),
    instance: str | None = Query(None),
    schema: str | None = Query(None),
    table: str | None = Query(None),
    status: str | None = Query(None),
    db: Session = Depends(get_db),
):
    from app.services.done_obs import query_done

    items = query_done(
        db,
        from_partition=from_partition,
        to_partition=to_partition,
        kind=kind,
        job_id=job_id,
        instance=instance,
        schema=schema,
        table=table,
        status=status,
    )
    return {"count": len(items), "items": items}


@router.post("/done/refresh")
def post_done_refresh(
    job_id: str | None = Query(None),
    db: Session = Depends(get_db),
    _user: CurrentUser = Depends(require_user),
):
    from app.services.done_obs import refresh_done

    try:
        n = refresh_done(db, job_id)
        return {"refreshed": n}
    except Exception as exc:
        raise http_from_exc(exc) from exc


@router.get("/console-summary")
def console_summary(db: Session = Depends(get_db)):
    from sqlalchemy import func, select

    from app.models import HubDoneObservation, HubJob
    from app.services.airflow_client import configured, list_dag_runs
    from app.services.dag_registry import list_dags
    from app.soft_delete import not_deleted
    from app.tz import previous_partition_hour_key

    jobs = db.scalars(select(HubJob).where(not_deleted(HubJob))).all()
    by_type = {"cdc": 0, "s3": 0, "jdbc": 0, "api": 0}
    for job in jobs:
        by_type[job.ingest_type] = by_type.get(job.ingest_type, 0) + 1
    hour = previous_partition_hour_key()
    done_rows = db.scalars(
        select(HubDoneObservation).where(
            HubDoneObservation.partition_key == hour,
            HubDoneObservation.kind == "data",
        )
    ).all()
    valid = sum(1 for r in done_rows if r.status in ("valid", "empty_valid"))
    failed_dags = 0
    if configured():
        for dag in list_dags(db):
            try:
                runs = list_dag_runs(dag["dag_id"], limit=1)
            except Exception:
                continue
            if runs and str(runs[0].get("state") or "").lower() == "failed":
                failed_dags += 1
    return {
        "jobs": by_type,
        "job_count": len(jobs),
        "previous_partition": hour,
        "done_valid": valid,
        "done_expected": len(done_rows),
        "failed_dags": failed_dags,
        "ods_success": None,
    }
