"""按稳定业务键查询；数据库物理主键统一为自增 id。"""

from __future__ import annotations

from typing import Any, TypeVar

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.db import Base
from app.models import (
    CdcSchemaHistory,
    CdcSchemaLatest,
    CdcInstance,
    CdcSchema,
    CdcTable,
    CdcDwdTable,
    CdcConnector,
    CdcConnectorStatus,
    CdcPartitionReadiness,
    CdcSchemaReadiness,
    CdcConnectorTemplate,
    CdcUser,
    CdcLoadRecord,
)

T = TypeVar("T", bound=Base)

# 显式声明业务键，不查询数据库结构，也不改变 schema。
_BUSINESS_KEY_COLUMNS = {
    CdcSchemaHistory: (CdcSchemaHistory.event_id,),
    CdcSchemaLatest: (
        CdcSchemaLatest.instance_name, CdcSchemaLatest.database_name, CdcSchemaLatest.table_name,
    ),
    CdcInstance: (CdcInstance.name,),
    CdcSchema: (CdcSchema.instance_name, CdcSchema.schema_name),
    CdcTable: (CdcTable.instance_name, CdcTable.schema_name, CdcTable.table_name),
    CdcDwdTable: (
        CdcDwdTable.src_instance,
        CdcDwdTable.src_schema,
        CdcDwdTable.src_table,
        CdcDwdTable.table_mode,
    ),
    CdcConnector: (CdcConnector.name,),
    CdcConnectorStatus: (CdcConnectorStatus.connector_name,),
    CdcPartitionReadiness: (
        CdcPartitionReadiness.src_instance,
        CdcPartitionReadiness.src_schema,
        CdcPartitionReadiness.src_table,
        CdcPartitionReadiness.biz_hour_key,
    ),
    CdcSchemaReadiness: (
        CdcSchemaReadiness.src_instance,
        CdcSchemaReadiness.biz_hour_key,
    ),
    CdcConnectorTemplate: (CdcConnectorTemplate.name,),
    CdcUser: (CdcUser.username,),
    CdcLoadRecord: (
        CdcLoadRecord.src_instance,
        CdcLoadRecord.src_schema,
        CdcLoadRecord.src_table,
        CdcLoadRecord.layer,
        CdcLoadRecord.biz_hour_key,
    ),
}


def get_by_business_key(
    db: Session,
    model: type[T],
    key: Any,
    *,
    with_for_update: bool | dict[str, Any] = False,
) -> T | None:
    columns = _BUSINESS_KEY_COLUMNS[model]
    values = key if isinstance(key, tuple) else (key,)
    if len(values) != len(columns):
        raise ValueError(f"{model.__name__} expects {len(columns)} business-key values")
    statement = select(model).where(
        *(column == value for column, value in zip(columns, values, strict=True))
    )
    # An empty options dictionary still requests a plain FOR UPDATE lock.
    if with_for_update or isinstance(with_for_update, dict):
        options = with_for_update if isinstance(with_for_update, dict) else {}
        statement = statement.with_for_update(**options)
    return db.scalar(statement)
