"""Control-plane projections of the single MySQL schema authority."""
from sqlalchemy import func, select
from app.models import CdcSchemaHistory, CdcTable, CdcDwdTable, CdcInstance
from app.soft_delete import not_deleted
from app.services.schema_metadata import source_latest_rows, _complete_success
from app.validate import require_ident, require_mysql_name


def latest(db, instance, schema=None, table=None, *, include_columns=False, onboarded_only=False):
    from app.services.schema_query import _mysql_latest_item
    require_ident(instance, "instance")
    if schema:
        require_ident(schema, "schema")
    if table:
        require_mysql_name(table, "table")
    if db.scalar(select(CdcInstance.name).where(CdcInstance.name == instance, not_deleted(CdcInstance))) is None:
        raise KeyError("instance not found: " + instance)
    configs = {(r.schema_name, r.table_name): r for r in db.execute(select(
        CdcTable.schema_name, CdcTable.table_name, CdcTable.enabled).where(
        CdcTable.instance_name == instance, not_deleted(CdcTable)))}
    items = []
    for row in source_latest_rows(db, instance, schema=schema, table=table, include_columns=include_columns):
        config = configs.get((row["database_name"], row["table_name"]))
        if onboarded_only and (config is None or not config.enabled):
            continue
        item = _mysql_latest_item(dict(row, event_id=None), include_columns=include_columns)
        item.update(version=row["version"], source_file=row["source_file"], source_pos=row["source_pos"],
                    onboarded=config is not None, enabled=bool(config and config.enabled),
                    metadata_store="mysql", primary_keys=row["primary_keys"])
        items.append(item)
    return items


def history(db, instance, schema=None, table=None, *, ddl_type=None, evolved=None,
            from_ts=None, to_ts=None, limit=100, offset=0, tables=None):
    from app.services.schema_query import _mysql_history_item
    require_ident(instance, "instance")
    if table and not schema:
        raise ValueError("schema is required when table is set")
    model = CdcSchemaHistory
    filters = [model.instance_name == instance]
    if schema:
        filters.append(model.database_name == require_ident(schema, "schema"))
    if table:
        filters.append(model.table_name == require_mysql_name(table, "table"))
    elif tables is not None:
        if not tables:
            return 0, []
        filters.append(model.table_name.in_([require_mysql_name(t, "table") for t in tables]))
    if ddl_type:
        filters.append(model.ddl_type == require_ident(ddl_type, "ddl_type").upper())
    if evolved is not None:
        filters.append(model.schema_evolved == int(evolved))
    if from_ts:
        filters.append(model.event_ts >= from_ts)
    if to_ts:
        filters.append(model.event_ts <= to_ts)
    total = db.scalar(select(func.count()).select_from(model).where(*filters))
    rows = db.scalars(select(model).where(*filters).order_by(model.event_ts.desc(), model.id.desc())
                      .limit(limit).offset(offset))
    return total, [_mysql_history_item({c.name: getattr(r, c.name) for c in model.__table__.columns}) for r in rows]


def applied_version(note):
    if not isinstance(note, dict):
        return None
    version = note.get("applied_version")
    if note.get("status") not in {"applied_latest", "covered_by_latest"} or type(version) is not int or version < 1:
        return None
    return version


def warehouse_history(db, layer, instance, schema, table=None, *, evolved_only=True,
                      from_ts=None, to_ts=None, limit=100, offset=0):
    from app.services.schema_query import warehouse_table_name, dwd_warehouse_table_name
    from app.config import get_settings
    from app.serialize import dt_iso
    if layer not in {"stg", "ods", "dwd"}:
        raise ValueError("illegal warehouse layer")
    configs = list(db.scalars(select(CdcDwdTable).where(CdcDwdTable.src_instance == instance,
        CdcDwdTable.src_schema == schema, not_deleted(CdcDwdTable)))) if layer == "dwd" else []
    tables = sorted({r.src_table for r in configs}) if layer == "dwd" and table is None else None
    total, rows = history(db, instance, schema, table, evolved=True if evolved_only else None,
                         from_ts=from_ts, to_ts=to_ts, limit=limit, offset=offset, tables=tables)
    items = []
    for row in rows:
        version = applied_version(row["schema_evolve_note"])
        base = dict(row, layer=layer, src_instance=instance, src_schema=schema, src_table=row["table_name"],
                    applied_version=version, applied_to_stg=False, applied_to_ods=version is not None,
                    evolve_note=row["schema_evolve_note"], warehouse_db=get_settings().starrocks_db)
        if layer != "dwd":
            base["warehouse_table"] = warehouse_table_name(layer, instance, schema, row["table_name"])
            items.append(base)
        else:
            for config in configs:
                if config.src_table != row["table_name"]:
                    continue
                items.append(dict(base, table_mode=config.table_mode, warehouse_db=config.business_db,
                    warehouse_table=dwd_warehouse_table_name(instance, schema, config.src_table, config.table_mode),
                    # Audit of the retained target, not an eligibility/load gate.
                    applied_to_dwd=version is not None and _complete_success(config) and config.evolved_version >= version,
                    evolved_version=config.evolved_version, last_evolved_at=dt_iso(config.last_evolved_at)))
    return total, items


def attach_success(db, items, layer, instance, schema, *, include_columns=False):
    if layer not in ("ods", "dwd"):
        return items  # Raw STG is not a successfully evolved binlog target.
    model = CdcDwdTable if layer == "dwd" else CdcTable
    table_key = model.src_table if layer == "dwd" else model.table_name
    fields = [table_key, model.evolved_version, model.evolved_table_comment, model.evolved_primary_keys]
    if layer == "dwd":
        fields.append(model.table_mode)
        scope = (model.src_instance == instance, model.src_schema == schema)
    else:
        scope = (model.instance_name == instance, model.schema_name == schema)
    # Database-level requests do not materialize either large column JSON.
    with_columns = include_columns
    if with_columns:
        fields.append(model.target_columns_json)
    configs = {(r[table_key.key], r.get("table_mode")): r for r in db.execute(
        select(*fields).where(*scope, not_deleted(model))).mappings()}
    for item in items:
        config = configs.get((item.get("src_table"), item.get("table_mode") if layer == "dwd" else None))
        item["metadata_store"] = "mysql"
        item["evolved_version"] = config["evolved_version"] if config else 0
        if config:
            item["evolved_table_comment"] = config["evolved_table_comment"]
            item["evolved_primary_keys"] = config["evolved_primary_keys"]
            if with_columns:
                item["target_columns"] = config["target_columns_json"]
                item["registry"] = [dict(column_name=c["column_name"], sr_type=c["target_type"],
                    column_comment=c["column_comment"], ordinal=n + 1) for n, c in
                    enumerate(config["target_columns_json"] or [])]
    return items
