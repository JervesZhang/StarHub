import re
from typing import Any, Literal

from pydantic import BaseModel, Field, ValidationInfo, field_validator

# MySQL 标识符（实例/库/表名）白名单，与 app.validate._IDENT_RE 保持一致
IDENT_PATTERN = r"^\w+$"
_IDENT_RE = re.compile(IDENT_PATTERN)


def _reject_blank(value: str | None) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        raise ValueError("must not be blank")
    return text


def _unique_idents(values: list[str], field: str, *, allow_empty: bool) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for raw in values:
        name = str(raw).strip()
        if not name or not _IDENT_RE.match(name):
            raise ValueError(f"invalid {field}: {raw!r}")
        if name in seen:
            continue
        seen.add(name)
        out.append(name)
    if not out and not allow_empty:
        raise ValueError(f"{field} is empty")
    return out


DwdTableMode = Literal["cur", "chain", "hi", "di", "hf", "df"]


class DwdTableCreate(BaseModel):
    src_table: str = Field(pattern=IDENT_PATTERN)
    table_mode: DwdTableMode
    business_db: str = Field(pattern=IDENT_PATTERN)
    pk_columns: list[str] = Field(min_length=1)
    track_columns: list[str] = Field(default_factory=list)
    partition_live_number: int | None = Field(default=None, ge=1)
    enabled: bool = True

    @field_validator("pk_columns")
    @classmethod
    def pk_idents(cls, value: list[str]) -> list[str]:
        return _unique_idents(value, "pk_columns", allow_empty=False)

    @field_validator("track_columns")
    @classmethod
    def track_idents(cls, value: list[str]) -> list[str]:
        return _unique_idents(value, "track_columns", allow_empty=True)


def _unique_dwd_tables(values: list[DwdTableCreate]) -> list[DwdTableCreate]:
    seen: set[tuple[str, str]] = set()
    for item in values:
        key = (item.src_table, item.table_mode)
        if key in seen:
            raise ValueError(f"duplicate ods_tables item: {item.src_table}.{item.table_mode}")
        seen.add(key)
    return values


class DwdTableBatchCreate(BaseModel):
    tables: list[DwdTableCreate] = Field(min_length=1)

    @field_validator("tables")
    @classmethod
    def tables_unique(cls, value: list[DwdTableCreate]) -> list[DwdTableCreate]:
        return _unique_dwd_tables(value)


class InstanceCreate(BaseModel):
    name: str = Field(pattern=IDENT_PATTERN)
    db_host: str = Field(min_length=1)
    db_port: int = Field(default=3306, ge=1, le=65535)
    db_user: str = Field(min_length=1)
    db_password: str = Field(min_length=1, max_length=256)
    extra: dict[str, Any] | None = None

    @field_validator("db_host", "db_user")
    @classmethod
    def reject_blank_text(cls, value):
        return _reject_blank(value)


class InstanceUpdate(BaseModel):
    db_host: str | None = None
    db_port: int | None = Field(default=None, ge=1, le=65535)
    db_user: str | None = None
    db_password: str | None = Field(default=None, max_length=256)
    extra: dict[str, Any] | None = None

    @field_validator("db_password", mode="before")
    @classmethod
    def blank_password_unchanged(cls, value):
        if value is None:
            return None
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator("db_host", "db_user")
    @classmethod
    def reject_blank_text(cls, value):
        return _reject_blank(value)


def _validate_skip_init_tables(value: list[str], selected: list[str]) -> list[str]:
    names = _unique_idents(value, "skip_init_tables", allow_empty=True)
    unknown = set(names) - set(selected)
    if unknown:
        raise ValueError(f"skip_init_tables 只能包含本次接入的表：{sorted(unknown)}")
    return names


class CdcTableSelection(BaseModel):
    """本次接入的增量表及免全量初始化的子集，旧请求默认全部初始化。"""

    tables: list[str] = Field(min_length=1)
    skip_init_tables: list[str] = Field(default_factory=list)

    @field_validator("tables")
    @classmethod
    def tables_idents(cls, value: list[str]) -> list[str]:
        return _unique_idents(value, "tables", allow_empty=False)

    @field_validator("skip_init_tables")
    @classmethod
    def skip_init_idents(cls, value: list[str], info: ValidationInfo) -> list[str]:
        return _validate_skip_init_tables(value, info.data.get("tables", []))


class SchemaCreate(CdcTableSelection):
    schema_name: str = Field(pattern=IDENT_PATTERN)
    source_connector_mode: Literal["schema", "instance"] = "schema"
    ods_tables: list[DwdTableCreate] = Field(default_factory=list)
    kafka_hosts: str | None = None
    topic_partitions: int = Field(default=1, ge=1, le=1024)
    topic_replication: int | None = Field(default=None, ge=1, le=16)
    oss_endpoint: str | None = None
    oss_bucket: str | None = None
    oss_region: str | None = None
    workspace_name: str | None = None
    s3_source: str | None = None
    create_lake: bool = True

    @field_validator("ods_tables")
    @classmethod
    def ods_tables_unique(cls, value: list[DwdTableCreate]) -> list[DwdTableCreate]:
        return _unique_dwd_tables(value)


class TablesPatch(BaseModel):
    add: list[str] = Field(default_factory=list)
    skip_init_tables: list[str] = Field(default_factory=list)
    remove: list[str] = Field(default_factory=list)
    ods_tables: list[DwdTableCreate] = Field(default_factory=list)

    @field_validator("add", "remove")
    @classmethod
    def patch_idents(cls, value: list[str]) -> list[str]:
        return _unique_idents(value, "tables", allow_empty=True)

    @field_validator("skip_init_tables")
    @classmethod
    def skip_init_idents(cls, value: list[str], info: ValidationInfo) -> list[str]:
        return _validate_skip_init_tables(value, info.data.get("add", []))

    @field_validator("ods_tables")
    @classmethod
    def ods_tables_unique(cls, value: list[DwdTableCreate]) -> list[DwdTableCreate]:
        return _unique_dwd_tables(value)


class SchemaEnable(CdcTableSelection):
    """启用已停用库：等价重新接入，schema_name 由路径提供，须重新选表。"""

    source_connector_mode: Literal["schema", "instance"] = "schema"
    ods_tables: list[DwdTableCreate] = Field(default_factory=list)
    kafka_hosts: str | None = None
    topic_partitions: int = Field(default=1, ge=1, le=1024)
    topic_replication: int | None = Field(default=None, ge=1, le=16)
    oss_endpoint: str | None = None
    oss_bucket: str | None = None
    oss_region: str | None = None
    workspace_name: str | None = None
    s3_source: str | None = None
    create_lake: bool = True

    @field_validator("ods_tables")
    @classmethod
    def ods_tables_unique(cls, value: list[DwdTableCreate]) -> list[DwdTableCreate]:
        return _unique_dwd_tables(value)


class SnapshotRequest(BaseModel):
    """全量初始化请求：入队后由 init connector（initial_only）串行执行。"""

    tables: list[str] = Field(min_length=1)

    @field_validator("tables")
    @classmethod
    def tables_idents(cls, value: list[str]) -> list[str]:
        return _unique_idents(value, "tables", allow_empty=False)


class LoginRequest(BaseModel):
    username: str = Field(min_length=1, max_length=64)
    password: str = Field(min_length=1, max_length=128)


class ErpCurrentUserResponse(BaseModel):
    username: str
    display_name: str
    email: str = ""
    member_code: str = ""
    role: str = Field(default="user", min_length=2, max_length=64)


class ConnectorCreate(BaseModel):
    name: str = Field(min_length=1, max_length=256, pattern=r"^[A-Za-z0-9._-]+$")
    config: dict[str, Any]
    instance_name: str = Field(pattern=IDENT_PATTERN)
    schema_name: str | None = Field(default=None, pattern=IDENT_PATTERN)
    role: str = Field(pattern=r"^(source|source_instance|source_init|sink|schema_sink)$")


class ConnectorConfigPut(BaseModel):
    config: dict[str, Any]


class TemplateCreate(BaseModel):
    name: str = Field(pattern=IDENT_PATTERN, max_length=64)
    role: Literal["source", "source_instance", "source_init", "sink", "schema_sink"]
    name_pattern: str = Field(default="", max_length=256)
    config: dict[str, Any]
    remark: str = Field(default="", max_length=256)


class TemplateUpdate(BaseModel):
    role: Literal["source", "source_instance", "source_init", "sink", "schema_sink"] | None = None
    name_pattern: str | None = Field(default=None, max_length=256)
    config: dict[str, Any] | None = None
    remark: str | None = Field(default=None, max_length=256)


class FinalizeReadiness(BaseModel):
    last_stg_ingest_ts: str | None = None
    last_ods_ingest_ts: str | None = None
    ods_consumed: bool = True


class DwdTableUpdate(BaseModel):
    business_db: str | None = Field(default=None, pattern=IDENT_PATTERN)
    pk_columns: list[str] | None = Field(default=None, min_length=1)
    track_columns: list[str] | None = None
    partition_live_number: int | None = Field(default=None, ge=1)
    enabled: bool | None = None

    @field_validator("pk_columns")
    @classmethod
    def pk_idents(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        return _unique_idents(value, "pk_columns", allow_empty=False)

    @field_validator("track_columns")
    @classmethod
    def track_idents(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        return _unique_idents(value, "track_columns", allow_empty=True)


class DataphinSyncBody(BaseModel):
    instance: str | None = None
    schema_name: str | None = None
    dry_run: bool = False
    include_readiness: bool = True
    enqueue_missing: bool = False

    @field_validator("instance", "schema_name")
    @classmethod
    def ident_or_none(cls, value: str | None) -> str | None:
        if value is None:
            return None
        text = _reject_blank(value)
        if text is None:
            return None
        if not _IDENT_RE.match(text):
            raise ValueError(f"invalid ident: {value!r}")
        return text


class DataphinReadinessBody(BaseModel):
    instance: str = Field(pattern=IDENT_PATTERN)
    schema_name: str = Field(pattern=IDENT_PATTERN)
    table: str = Field(pattern=IDENT_PATTERN)
    mode: str = Field(pattern=IDENT_PATTERN)


class DataphinSchemaSyncBody(BaseModel):
    instance: str = Field(pattern=IDENT_PATTERN)
    schema_name: str = Field(pattern=IDENT_PATTERN)


class DataphinReadinessTableRef(BaseModel):
    table: str = Field(pattern=IDENT_PATTERN)
    mode: str = Field(pattern=IDENT_PATTERN)


class DataphinReadinessSyncBody(BaseModel):
    instance: str = Field(pattern=IDENT_PATTERN)
    schema_name: str = Field(pattern=IDENT_PATTERN)
    tables: list[DataphinReadinessTableRef] | None = None
