from datetime import date, datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    Date,
    DateTime,
    Identity,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.dialects.mysql import (
    BIGINT as MYSQL_BIGINT, DATETIME as MYSQL_DATETIME,
    JSON, MEDIUMTEXT, TINYINT, VARCHAR as MYSQL_VARCHAR,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.crypto import EncryptedConfigJSON, EncryptedString
from app.db import Base


class AutoIncrementIdMixin:
    """控制面表统一使用自增 BIGINT id，业务标识由唯一约束维护。"""

    id: Mapped[int] = mapped_column(
        BigInteger, primary_key=True, autoincrement=True, comment="自增主键"
    )


class SoftDeleteMixin:
    __abstract__ = True
    deleted_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True, default=None)


class SchemaEvolvedStateMixin:
    """A configuration owns its last fully verified source and target snapshots."""

    evolved_version: Mapped[int] = mapped_column(
        BigInteger, default=0, comment="最近完整成功消费的上游版本；0=尚未成功，停用及恢复保留"
    )
    evolved_table_comment: Mapped[str | None] = mapped_column(
        Text, nullable=True, comment="成功版本使用的源表注释；未成功为NULL，无注释为空字符串"
    )
    evolved_primary_keys: Mapped[list | None] = mapped_column(
        JSON(none_as_null=True), nullable=True, comment="成功版本使用的源主键数组；未成功为NULL，不代表目标主键"
    )
    evolved_columns_json: Mapped[list | None] = mapped_column(
        JSON(none_as_null=True), nullable=True, comment="成功版本使用的完整源列快照；未成功为NULL，不是目标实际列"
    )
    target_columns_json: Mapped[list | None] = mapped_column(
        JSON(none_as_null=True), nullable=True, comment="成功版本已核验的实际目标业务列；按目标顺序排列，未成功为NULL"
    )


class CdcInstance(AutoIncrementIdMixin, SoftDeleteMixin, Base):
    __tablename__ = "cdc_instance"
    __table_args__ = (
        UniqueConstraint('name', name='uk_cdc_instance_name'),
    )

    name: Mapped[str] = mapped_column(String(64))
    db_host: Mapped[str] = mapped_column(String(256))
    db_port: Mapped[int] = mapped_column(Integer, default=3306)
    db_user: Mapped[str] = mapped_column(String(128))
    db_password: Mapped[str] = mapped_column(EncryptedString(1024))
    extra_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    instance_source_server_id: Mapped[int | None] = mapped_column(
        BigInteger, nullable=True, unique=True
    )
    created_by: Mapped[str] = mapped_column(String(64), default="")
    updated_by: Mapped[str] = mapped_column(String(64), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime)
    updated_at: Mapped[datetime] = mapped_column(DateTime)


class CdcServerIdAllocation(Base):
    """所有 MySQL Source Connector 共用的全局 server id 分配记录。"""

    __tablename__ = "cdc_server_id_allocation"

    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        Identity(start=184_000),
        primary_key=True,
        autoincrement=True,
    )
    purpose: Mapped[str] = mapped_column(String(256), unique=True)
    connector_role: Mapped[str] = mapped_column(String(32))
    instance_name: Mapped[str] = mapped_column(String(64))
    schema_name: Mapped[str | None] = mapped_column(String(128), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime)


class CdcSchema(AutoIncrementIdMixin, SoftDeleteMixin, Base):
    __tablename__ = "cdc_schema"
    __table_args__ = (
        UniqueConstraint('instance_name', 'schema_name', name='uk_cdc_schema_instance_schema'),
    )

    instance_name: Mapped[str] = mapped_column(String(64))
    schema_name: Mapped[str] = mapped_column(String(128))
    server_id: Mapped[int] = mapped_column(BigInteger, unique=True)
    init_server_id: Mapped[int] = mapped_column(BigInteger, unique=True)
    enabled: Mapped[int] = mapped_column(TINYINT, default=1)
    source_connector_mode: Mapped[str] = mapped_column(
        String(16), default="schema"
    )
    created_by: Mapped[str] = mapped_column(String(64), default="")
    updated_by: Mapped[str] = mapped_column(String(64), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime)
    updated_at: Mapped[datetime] = mapped_column(DateTime)


class CdcTable(AutoIncrementIdMixin, SoftDeleteMixin, SchemaEvolvedStateMixin, Base):
    __tablename__ = "cdc_table"
    __table_args__ = (
        UniqueConstraint('instance_name', 'schema_name', 'table_name', name='uk_cdc_table_instance_schema_table'),
    )

    instance_name: Mapped[str] = mapped_column(String(64))
    schema_name: Mapped[str] = mapped_column(String(128))
    table_name: Mapped[str] = mapped_column(String(128))
    enabled: Mapped[int] = mapped_column(TINYINT, default=1)
    # 接入起始 biz_hour_key（yyyyMMddHH，分区时区）；NULL=无边界（历史存量表按全程负责）。
    first_hour_key: Mapped[str | None] = mapped_column(String(10), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime)
    updated_at: Mapped[datetime] = mapped_column(DateTime)


class CdcDwdTable(AutoIncrementIdMixin, SoftDeleteMixin, SchemaEvolvedStateMixin, Base):
    __tablename__ = "cdc_dwd_table"
    __table_args__ = (
        UniqueConstraint('src_instance', 'src_schema', 'src_table', 'table_mode', name='uk_cdc_dwd_table_source_mode'),
    )

    src_instance: Mapped[str] = mapped_column(String(64))
    src_schema: Mapped[str] = mapped_column(String(128))
    src_table: Mapped[str] = mapped_column(String(128))
    table_mode: Mapped[str] = mapped_column(String(8))
    business_db: Mapped[str] = mapped_column(String(128))
    pk_columns: Mapped[list] = mapped_column(JSON)
    track_columns: Mapped[list | None] = mapped_column(JSON, nullable=True)
    partition_live_number: Mapped[int | None] = mapped_column(Integer, nullable=True)
    first_hour_key: Mapped[str | None] = mapped_column(String(10), nullable=True)
    enabled: Mapped[int] = mapped_column(TINYINT, default=1)
    created_by: Mapped[str] = mapped_column(String(64), default="")
    updated_by: Mapped[str] = mapped_column(String(64), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime)
    updated_at: Mapped[datetime] = mapped_column(DateTime)
    last_evolved_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class CdcSchemaHistory(AutoIncrementIdMixin, Base):
    __tablename__ = "cdc_schema_history"
    __table_args__ = (
        UniqueConstraint("event_id", name="uk_csh_event"),
        Index("idx_csh_table_time", "instance_name", "database_name", "table_name", "event_ts"),
        Index("idx_csh_pending", "instance_name", "database_name", "schema_evolved", "event_ts"),
        Index("idx_csh_ingested", "ingested_at"),
        {"mysql_engine": "InnoDB", "mysql_row_format": "DYNAMIC",
         "mysql_charset": "utf8mb4", "mysql_collate": "utf8mb4_bin",
         "comment": "源 Schema 事件及状态审计；按表读取最新快照演进，历史按时间清理"},
    )

    # Keep SQLite-compatible generic types, but preserve the production MySQL DDL.
    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(MYSQL_BIGINT(unsigned=True), "mysql"),
        primary_key=True, autoincrement=True, comment="自增物理主键；不表示源事件顺序"
    )
    event_id: Mapped[str] = mapped_column(
        String(64).with_variant(MYSQL_VARCHAR(64, charset="ascii", collation="ascii_bin"), "mysql"),
        comment="事件唯一业务键；保留期内幂等"
    )
    instance_name: Mapped[str] = mapped_column(String(64), comment="源实例名称")
    database_name: Mapped[str] = mapped_column(String(128), comment="源数据库名称")
    table_name: Mapped[str] = mapped_column(String(128), comment="源表名称")
    event_ts: Mapped[datetime] = mapped_column(
        DateTime().with_variant(MYSQL_DATETIME(fsp=3), "mysql"), comment="原始顶层 ts_ms 对应事件时间，UTC"
    )
    ddl_type: Mapped[str] = mapped_column(String(32), comment="源事件类型")
    ddl_sql: Mapped[str | None] = mapped_column(
        Text().with_variant(MEDIUMTEXT(), "mysql"), nullable=True, comment="源 DDL 原文；审计及策略判断，不直接回放"
    )
    table_comment: Mapped[str | None] = mapped_column(Text, nullable=True, comment="源事件对应的表注释")
    primary_keys: Mapped[list | None] = mapped_column(JSON(none_as_null=True), nullable=True, comment="源事件对应的主键列名数组")
    columns_json: Mapped[list | dict | None] = mapped_column(JSON(none_as_null=True), nullable=True, comment="DDL 后完整源列快照；保留原 columns 属性")
    source_file: Mapped[str | None] = mapped_column(String(256), nullable=True, comment="源事件 binlog 文件名；用于来源排序")
    source_pos: Mapped[int | None] = mapped_column(BigInteger, nullable=True, comment="源事件 binlog 文件内位置")
    schema_evolved: Mapped[int] = mapped_column(TINYINT, default=0, comment="0=待处理或失败；1=已应用、覆盖或明确跳过")
    schema_evolved_at: Mapped[datetime | None] = mapped_column(
        DateTime().with_variant(MYSQL_DATETIME(fsp=3), "mysql"), nullable=True, comment="事件处理时间，UTC"
    )
    schema_evolve_note: Mapped[dict | None] = mapped_column(JSON(none_as_null=True), nullable=True, comment="结构处理结果、错误及版本审计")
    comment_synced: Mapped[int] = mapped_column(TINYINT, default=0, comment="0=待处理或失败；1=已完成或无需处理")
    comment_synced_at: Mapped[datetime | None] = mapped_column(
        DateTime().with_variant(MYSQL_DATETIME(fsp=3), "mysql"), nullable=True, comment="注释处理时间，UTC"
    )
    comment_sync_note: Mapped[dict | None] = mapped_column(JSON(none_as_null=True), nullable=True, comment="注释处理结果、错误及归因")
    ingested_at: Mapped[datetime] = mapped_column(
        DateTime().with_variant(MYSQL_DATETIME(fsp=3), "mysql"), comment="首次入库时间，UTC；按保存期限清理"
    )


class CdcSchemaLatest(AutoIncrementIdMixin, Base):
    __tablename__ = "cdc_schema_latest"
    __table_args__ = (
        UniqueConstraint("instance_name", "database_name", "table_name", name="uk_csl_table"),
        {"mysql_engine": "InnoDB", "mysql_row_format": "DYNAMIC",
         "mysql_charset": "utf8mb4", "mysql_collate": "utf8mb4_bin",
         "comment": "当前有效完整源 Schema 及版本；仅由采集更新，不保存目标演进状态"},
    )

    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(MYSQL_BIGINT(unsigned=True), "mysql"),
        primary_key=True, autoincrement=True, comment="自增物理主键；不表示版本"
    )
    instance_name: Mapped[str] = mapped_column(String(64), comment="源实例名称；源表业务唯一键")
    database_name: Mapped[str] = mapped_column(String(128), comment="源数据库名称；源表业务唯一键")
    table_name: Mapped[str] = mapped_column(String(128), comment="源表名称；源表业务唯一键")
    version: Mapped[int] = mapped_column(BigInteger, default=1, comment="当前有效源快照本地版本；配置启停不递增")
    event_ts: Mapped[datetime] = mapped_column(
        DateTime().with_variant(MYSQL_DATETIME(fsp=3), "mysql"), comment="当前源快照事件时间，UTC"
    )
    table_comment: Mapped[str | None] = mapped_column(Text, nullable=True, comment="当前源表注释")
    primary_keys: Mapped[list | None] = mapped_column(JSON(none_as_null=True), nullable=True, comment="当前源主键列名数组")
    columns_json: Mapped[list] = mapped_column(JSON, comment="当前有效完整源列快照；不依赖 history")
    source_file: Mapped[str | None] = mapped_column(String(256), nullable=True, comment="当前源快照 binlog 文件名；用于来源排序")
    source_pos: Mapped[int | None] = mapped_column(BigInteger, nullable=True, comment="当前源快照 binlog 文件内位置")
    updated_at: Mapped[datetime] = mapped_column(
        DateTime().with_variant(MYSQL_DATETIME(fsp=3), "mysql"), comment="接受源快照的更新时间，UTC；演进不修改"
    )


class CdcConnector(AutoIncrementIdMixin, SoftDeleteMixin, Base):
    __tablename__ = "cdc_connector"
    __table_args__ = (
        UniqueConstraint('name', name='uk_cdc_connector_name'),
    )

    name: Mapped[str] = mapped_column(String(256))
    role: Mapped[str] = mapped_column(String(32))
    instance_name: Mapped[str] = mapped_column(String(64))
    schema_name: Mapped[str | None] = mapped_column(String(128), nullable=True)
    desired_state: Mapped[str] = mapped_column(String(32), default="RUNNING")
    config_json: Mapped[dict] = mapped_column(EncryptedConfigJSON)
    created_at: Mapped[datetime] = mapped_column(DateTime)
    updated_at: Mapped[datetime] = mapped_column(DateTime)


class CdcConnectorStatus(AutoIncrementIdMixin, Base):
    __tablename__ = "cdc_connector_status"
    __table_args__ = (
        UniqueConstraint('connector_name', name='uk_cdc_connector_status_name'),
    )

    connector_name: Mapped[str] = mapped_column(String(256))
    connector_state: Mapped[str | None] = mapped_column(String(32), nullable=True)
    healthy: Mapped[int] = mapped_column(TINYINT, default=0)
    tasks_json: Mapped[list | dict | None] = mapped_column(JSON, nullable=True)
    worker_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    error_trace: Mapped[str | None] = mapped_column(Text, nullable=True)
    http_error: Mapped[str | None] = mapped_column(String(512), nullable=True)
    checked_at: Mapped[datetime] = mapped_column(DateTime)


class CdcConsumerOffset(Base):
    """Kafka 消费位点时序：每轮采集追加，OFFSET_HISTORY_RETENTION_DAYS 天级清理。"""

    __tablename__ = "cdc_consumer_offset"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    src_instance: Mapped[str] = mapped_column(String(64))
    src_schema: Mapped[str] = mapped_column(String(128))
    src_table: Mapped[str] = mapped_column(String(128))
    topic: Mapped[str] = mapped_column(String(256))
    partition_id: Mapped[int] = mapped_column(Integer)
    group_id: Mapped[str] = mapped_column(String(256))
    group_state: Mapped[str] = mapped_column(String(64), default="")
    committed_offset: Mapped[int] = mapped_column(BigInteger)
    high_watermark: Mapped[int] = mapped_column(BigInteger)
    low_watermark: Mapped[int] = mapped_column(BigInteger)
    lag: Mapped[int] = mapped_column("offset_lag", BigInteger)
    collect_ts: Mapped[datetime] = mapped_column(DateTime)


class _BinlogOffsetColumns:
    """MySQL Binlog 消费进度公共列（增量 / 初始化 connector 均采集）。"""

    __abstract__ = True

    instance_name: Mapped[str] = mapped_column(String(64), comment="源实例")
    schema_name: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="源库；实例共享 source 为空"
    )
    connector_role: Mapped[str] = mapped_column(String(32), comment="source|source_init")
    binlog_file: Mapped[str | None] = mapped_column(String(256), nullable=True)
    binlog_pos: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    gtids: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    ts_sec: Mapped[int | None] = mapped_column(BigInteger, nullable=True, comment="binlog 事件时间（秒）")
    snapshot_in_progress: Mapped[int] = mapped_column(TINYINT, default=0, comment="offsets 含 snapshot=true")
    master_file: Mapped[str | None] = mapped_column(String(256), nullable=True, comment="源库当前 binlog 文件")
    master_pos: Mapped[int | None] = mapped_column(BigInteger, nullable=True, comment="源库当前 binlog 位点")
    master_binlog_file_bytes: Mapped[int | None] = mapped_column(
        BigInteger, nullable=True, comment="源库 max_binlog_size，跨文件估算落后字节用"
    )
    master_binlog_expire_sec: Mapped[int | None] = mapped_column(
        BigInteger, nullable=True, comment="源库 binlog_expire_logs_seconds（保留窗口秒数）"
    )
    behind_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True, comment="落后源库字节数（估算）")
    caught_up: Mapped[int] = mapped_column(TINYINT, default=0, comment="已追上源库 binlog")
    collect_ts: Mapped[datetime] = mapped_column(DateTime)


class CdcBinlogOffset(_BinlogOffsetColumns, Base):
    """Binlog 消费最新进度：每 connector 一行 upsert（就绪 Signal① 依据）。"""

    __tablename__ = "cdc_binlog_offset"
    __table_args__ = (
        UniqueConstraint("connector_name", name="uk_connector_name"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    connector_name: Mapped[str] = mapped_column(String(256))


class CdcBinlogOffsetHistory(_BinlogOffsetColumns, Base):
    """Binlog 消费历史进度：每轮采集追加，天级作业按保留周期清理。"""

    __tablename__ = "cdc_binlog_offset_history"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    connector_name: Mapped[str] = mapped_column(String(256))


class CdcSourceStallGuard(Base):
    """源连接器 binlog 停滞自愈状态：每 connector 一行。

    记录停滞周期起点、自动重启次数与重启后观察窗，用于「binlog_pos 连续 N 分钟
    未推进」时只重启一次；位点恢复推进并持续冷却期后复位计数。
    主键用自增 id，connector_name 走唯一键：与位点两表一致，主键不承载业务语义。
    """

    __tablename__ = "cdc_source_stall_guard"
    __table_args__ = (
        UniqueConstraint("connector_name", name="uk_connector_name"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    connector_name: Mapped[str] = mapped_column(String(256))
    instance_name: Mapped[str] = mapped_column(String(64))
    schema_name: Mapped[str | None] = mapped_column(String(128), nullable=True)
    binlog_file: Mapped[str | None] = mapped_column(String(256), nullable=True)
    binlog_pos: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    stall_since: Mapped[datetime | None] = mapped_column(DateTime, nullable=True, comment="本轮停滞起点 UTC")
    recovered_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True, comment="首次观测到恢复推进 UTC")
    restart_count: Mapped[int] = mapped_column(Integer, default=0, comment="本轮停滞周期内已自动重启次数")
    last_restart_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    next_restart_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True, comment="重启后观察窗截止时刻，窗内不动作")
    alerted_stage: Mapped[str | None] = mapped_column(String(32), nullable=True, comment="已推送阶段：cap/purged 仅推一次")
    updated_at: Mapped[datetime] = mapped_column(DateTime)


class CdcPartitionReadiness(AutoIncrementIdMixin, Base):
    __tablename__ = "cdc_partition_readiness"
    __table_args__ = (
        UniqueConstraint('src_instance', 'src_schema', 'src_table', 'biz_hour_key', name='uk_cdc_partition_readiness_source_hour'),
    )

    src_instance: Mapped[str] = mapped_column(String(64))
    src_schema: Mapped[str] = mapped_column(String(128))
    src_table: Mapped[str] = mapped_column(String(128))
    biz_hour_key: Mapped[str] = mapped_column(String(10))
    partition_dt: Mapped[date] = mapped_column(Date)
    partition_hr: Mapped[str] = mapped_column(String(2))
    connector_healthy: Mapped[int] = mapped_column(TINYINT, default=0)
    consumer_progressed: Mapped[int] = mapped_column(TINYINT, default=0)
    group_stable: Mapped[int] = mapped_column(TINYINT, default=0)
    watermark_passed: Mapped[int] = mapped_column(TINYINT, default=0)
    last_oss_modified_ts: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    oss_object_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    quiet_window_passed: Mapped[int] = mapped_column(TINYINT, default=0)
    quiet_window_sec: Mapped[int] = mapped_column(Integer, default=300)
    landing_ready: Mapped[int] = mapped_column(TINYINT, default=0)
    landing_ready_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    last_stg_ingest_ts: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    last_ods_ingest_ts: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    stg_row_count: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    ods_row_count: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    ods_consumed: Mapped[int] = mapped_column(TINYINT, default=0)
    is_ready: Mapped[int] = mapped_column(TINYINT, default=0)
    ready_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    check_ts: Mapped[datetime] = mapped_column(DateTime)
    check_count: Mapped[int] = mapped_column(Integer, default=1)
    notes: Mapped[str | None] = mapped_column(String(1024), nullable=True)


class CdcSchemaReadiness(AutoIncrementIdMixin, Base):
    """实例级 Schema Change 小时就绪：schema_ingestion 入仓闸门。"""

    __tablename__ = "cdc_schema_readiness"
    __table_args__ = (
        UniqueConstraint(
            "src_instance", "biz_hour_key", name="uk_cdc_schema_readiness_instance_hour"
        ),
    )

    src_instance: Mapped[str] = mapped_column(String(64))
    biz_hour_key: Mapped[str] = mapped_column(String(10))
    partition_dt: Mapped[date] = mapped_column(Date)
    partition_hr: Mapped[str] = mapped_column(String(2))
    connector_healthy: Mapped[int] = mapped_column(TINYINT, default=0)
    consumer_progressed: Mapped[int] = mapped_column(TINYINT, default=0)
    group_stable: Mapped[int] = mapped_column(TINYINT, default=0)
    watermark_passed: Mapped[int] = mapped_column(TINYINT, default=0)
    quiet_window_passed: Mapped[int] = mapped_column(TINYINT, default=0)
    quiet_window_sec: Mapped[int] = mapped_column(Integer, default=300)
    is_ready: Mapped[int] = mapped_column(TINYINT, default=0)
    ready_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    check_ts: Mapped[datetime] = mapped_column(DateTime)
    check_count: Mapped[int] = mapped_column(Integer, default=1)
    notes: Mapped[str | None] = mapped_column(String(1024), nullable=True)


class CdcConnectorTemplate(AutoIncrementIdMixin, SoftDeleteMixin, Base):
    """Connector 配置模板。系统行 name=role（source/source_instance/source_init/sink/schema_sink），由 SQL 种子手动初始化。"""

    __tablename__ = "cdc_connector_template"
    __table_args__ = (
        UniqueConstraint('name', name='uk_cdc_connector_template_name'),
    )

    name: Mapped[str] = mapped_column(String(64))
    role: Mapped[str] = mapped_column(String(32))
    name_pattern: Mapped[str] = mapped_column(String(256), default="")
    config_json: Mapped[dict] = mapped_column(JSON)
    remark: Mapped[str] = mapped_column(String(256), default="")
    created_by: Mapped[str] = mapped_column(String(64), default="")
    updated_by: Mapped[str] = mapped_column(String(64), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime)
    updated_at: Mapped[datetime] = mapped_column(DateTime)


class CdcRole(Base):
    __tablename__ = "cdc_role"
    __table_args__ = (
        UniqueConstraint("role_key", name="uk_cdc_role_role_key"),
    )

    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"), primary_key=True, autoincrement=True
    )
    role_key: Mapped[str] = mapped_column(String(64))
    name: Mapped[str] = mapped_column(String(128))
    description: Mapped[str] = mapped_column(String(512), default="")
    builtin: Mapped[int] = mapped_column(TINYINT, default=0)
    created_by: Mapped[str] = mapped_column(String(64), default="")
    updated_by: Mapped[str] = mapped_column(String(64), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime)
    updated_at: Mapped[datetime] = mapped_column(DateTime)


class CdcUser(AutoIncrementIdMixin, Base):
    __tablename__ = "cdc_user"
    __table_args__ = (
        UniqueConstraint('username', name='uk_cdc_user_username'),
    )

    username: Mapped[str] = mapped_column(String(64))
    password_hash: Mapped[str] = mapped_column(String(256))
    display_name: Mapped[str] = mapped_column(String(128))
    email: Mapped[str | None] = mapped_column(String(256), nullable=True, unique=True)
    member_code: Mapped[str | None] = mapped_column(String(128), nullable=True, unique=True)
    role: Mapped[str] = mapped_column(String(64), default="user")
    enabled: Mapped[int] = mapped_column(TINYINT, default=1)
    created_at: Mapped[datetime] = mapped_column(DateTime)
    updated_at: Mapped[datetime] = mapped_column(DateTime)


class CdcRolePermission(Base):
    __tablename__ = "cdc_role_permission"
    __table_args__ = (
        UniqueConstraint("role", "resource_key", name="uk_role_permission_resource"),
        Index("idx_role_permission_role", "role"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    role: Mapped[str] = mapped_column(String(64))
    resource_key: Mapped[str] = mapped_column(String(128))
    visible: Mapped[int] = mapped_column(TINYINT, default=1)
    requires_approval: Mapped[int] = mapped_column(TINYINT, default=0)
    updated_by: Mapped[str] = mapped_column(String(64), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime)
    updated_at: Mapped[datetime] = mapped_column(DateTime)


class CdcLoadRecord(AutoIncrementIdMixin, Base):
    __tablename__ = "cdc_load_record"
    __table_args__ = (
        UniqueConstraint('src_instance', 'src_schema', 'src_table', 'layer', 'biz_hour_key', name='uk_cdc_load_record_source_layer_hour'),
    )

    src_instance: Mapped[str] = mapped_column(String(64))
    src_schema: Mapped[str] = mapped_column(String(128))
    src_table: Mapped[str] = mapped_column(String(128))
    layer: Mapped[str] = mapped_column(String(16))
    biz_hour_key: Mapped[str] = mapped_column(String(10))
    status: Mapped[str] = mapped_column(String(16))
    clear_mode: Mapped[str] = mapped_column(String(32), default="")
    rows_hint: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    message: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    loaded_at: Mapped[datetime] = mapped_column(DateTime)


class CdcSchemaOnboardTask(Base):
    """库级接入队列：新建库 / 加表 / 初始化按 created_at 串行，合并为 init 轮次执行。"""

    __tablename__ = "cdc_schema_onboard_task"
    __table_args__ = {
        "comment": "库级接入队列：新建库/加表/初始化按操作时间串行，合并为 init connector 轮次执行",
    }

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    instance_name: Mapped[str] = mapped_column(String(64), comment="源实例")
    schema_name: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="源库；实例共享 source 为空"
    )
    kind: Mapped[str] = mapped_column(String(32), comment="create_schema|add_tables|trigger_snapshot")
    status: Mapped[str] = mapped_column(String(16), comment="pending|running|succeeded|failed|cancelled")
    tables_json: Mapped[Any] = mapped_column(JSON, comment="本次表：{tables:[]}")
    virtual_task: Mapped[int] = mapped_column(TINYINT, default=0, comment="1=新建库虚拟任务，不改 include.list")
    operator: Mapped[str] = mapped_column(String(64), default="")
    error_message: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    result_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime)
    started_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class CdcDataphinTask(Base):
    """Dataphin 任务队列：新增库 / 新增 DWD 表时入队，后台按依赖顺序创建-提交-发布。"""

    __tablename__ = "cdc_dataphin_task"
    __table_args__ = (
        UniqueConstraint("task_name", name="uk_task_name"),
        {
            "comment": "Dataphin 任务队列：新增库/新增 DWD 表入队，后台创建-提交-发布",
        },
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    task_name: Mapped[str] = mapped_column(String(256), comment="Dataphin 任务名（唯一）")
    task_kind: Mapped[str] = mapped_column(
        String(32),
        comment="schema_ingestion|schema_evolve|ods_load|dwd_load|dwd_readiness（stg_load 仅存量）",
    )
    src_instance: Mapped[str] = mapped_column(String(64), comment="源实例")
    src_schema: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="源库（实例级任务为空）"
    )
    src_table: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="源表（仅 dwd_readiness）"
    )
    table_mode: Mapped[str | None] = mapped_column(
        String(8), nullable=True, comment="DWD 形态（仅 dwd_readiness）"
    )
    directory: Mapped[str] = mapped_column(String(256), comment="菜单树目录")
    template_name: Mapped[str] = mapped_column(String(64), comment="离线计算模板名")
    schedule_template: Mapped[str] = mapped_column(
        String(64), comment="调度模板名（后台固化 cron）"
    )
    params_json: Mapped[dict | None] = mapped_column(
        JSON, nullable=True, comment="模板参数（bizdate/bizhour 后台固化）"
    )
    upstream_json: Mapped[list | None] = mapped_column(
        JSON, nullable=True, comment="上游任务名列表（同周期依赖）"
    )
    status: Mapped[str] = mapped_column(
        String(16), default="pending", comment="pending|running|succeeded|failed|cancelled"
    )
    ops_status: Mapped[str | None] = mapped_column(
        String(16), nullable=True, comment="Dataphin 运维 published|paused|unpublished"
    )
    ops_synced_at: Mapped[datetime | None] = mapped_column(
        DateTime, nullable=True, comment="最近一次从 Dataphin 刷新运维状态 UTC"
    )
    file_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True, comment="Dataphin FileId")
    node_id: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="Dataphin NodeId")
    submit_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True, comment="待发布记录 Id")
    error_message: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    operator: Mapped[str] = mapped_column(String(64), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime)
    updated_at: Mapped[datetime] = mapped_column(DateTime)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class CdcAlert(Base):
    """告警内容及飞书机器人投递结果。"""

    __tablename__ = "cdc_alert"
    __table_args__ = (
        Index("idx_created", "created_at"),
        Index("idx_level_created", "level", "created_at"),
        Index("idx_delivery_created", "delivery_status", "created_at"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    source: Mapped[str] = mapped_column(String(64), default="cdc-manager")
    level: Mapped[str] = mapped_column(String(16))
    title: Mapped[str] = mapped_column(String(512))
    message: Mapped[str] = mapped_column(Text().with_variant(MEDIUMTEXT(), "mysql"))
    extra_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    delivery_status: Mapped[str] = mapped_column(String(16), default="pending")
    delivery_error: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime)
    delivered_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class CdcAuditLog(Base):
    __tablename__ = "cdc_audit_log"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    action: Mapped[str] = mapped_column(String(64))
    target: Mapped[str] = mapped_column(String(256))
    operator: Mapped[str] = mapped_column(String(64), default="")
    detail_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime)

class CdcApprovalRequest(Base):
    __tablename__ = "cdc_approval_request"
    __table_args__ = (
        Index("idx_approval_status_requested", "status", "requested_at"),
        Index("idx_approval_requester_requested", "requester", "requested_at"),
        Index("idx_approval_fingerprint", "fingerprint"),
        UniqueConstraint("pending_key", name="uk_approval_pending_key"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    status: Mapped[str] = mapped_column(String(16), default="pending")
    operation: Mapped[str] = mapped_column(String(128))
    resource_key: Mapped[str | None] = mapped_column(String(128), nullable=True)
    target: Mapped[str] = mapped_column(String(512), default="")
    requester: Mapped[str] = mapped_column(String(64))
    requester_display: Mapped[str] = mapped_column(String(128), default="")
    reviewer: Mapped[str | None] = mapped_column(String(64), nullable=True)
    review_comment: Mapped[str | None] = mapped_column(String(512), nullable=True)
    request_method: Mapped[str] = mapped_column(String(16))
    request_path: Mapped[str] = mapped_column(String(512))
    query_string: Mapped[str | None] = mapped_column(Text, nullable=True, default="")
    request_body_encrypted: Mapped[str | None] = mapped_column(
        Text().with_variant(MEDIUMTEXT(), "mysql"), nullable=True
    )
    fingerprint: Mapped[str] = mapped_column(String(64))
    pending_key: Mapped[str | None] = mapped_column(String(64), nullable=True)
    result_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    error_message: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    requested_at: Mapped[datetime] = mapped_column(DateTime)
    reviewed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    execution_token: Mapped[str | None] = mapped_column(String(64), nullable=True)
    execution_heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    executed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class HubS3Source(AutoIncrementIdMixin, SoftDeleteMixin, Base):
    """已登记 S3 源。密钥只写不读。"""

    __tablename__ = "hub_s3_source"
    __table_args__ = (UniqueConstraint("name", name="uk_hub_s3_source_name"),)

    name: Mapped[str] = mapped_column(String(64))
    region: Mapped[str] = mapped_column(String(64))
    bucket: Mapped[str] = mapped_column(String(128))
    auth_mode: Mapped[str] = mapped_column(String(16), default="iam_role")
    role_arn: Mapped[str | None] = mapped_column(String(256), nullable=True)
    access_key_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    secret_access_key: Mapped[str | None] = mapped_column(EncryptedString(1024), nullable=True)
    expected_bucket_owner: Mapped[str | None] = mapped_column(String(32), nullable=True)
    kms_key_arn: Mapped[str | None] = mapped_column(String(256), nullable=True)
    is_default_landing: Mapped[int] = mapped_column(TINYINT, default=0)
    created_by: Mapped[str] = mapped_column(String(64), default="")
    updated_by: Mapped[str] = mapped_column(String(64), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime)
    updated_at: Mapped[datetime] = mapped_column(DateTime)


class HubJdbcSource(AutoIncrementIdMixin, SoftDeleteMixin, Base):
    """公共数仓：按 region 至多一条，到库级别。"""

    __tablename__ = "hub_jdbc_source"
    __table_args__ = (
        UniqueConstraint("name", name="uk_hub_jdbc_source_name"),
        UniqueConstraint("region", name="uk_hub_jdbc_source_region"),
    )

    name: Mapped[str] = mapped_column(String(64))
    region: Mapped[str] = mapped_column(String(64), default="")
    engine: Mapped[str] = mapped_column(String(16), default="starrocks")
    host: Mapped[str] = mapped_column(String(256), default="")
    port: Mapped[int] = mapped_column(Integer, default=9030)
    instance_name: Mapped[str] = mapped_column(String(64), default="")
    database_name: Mapped[str] = mapped_column(String(128))
    db_user: Mapped[str] = mapped_column(String(128))
    db_password: Mapped[str] = mapped_column(EncryptedString(1024))
    created_by: Mapped[str] = mapped_column(String(64), default="")
    updated_by: Mapped[str] = mapped_column(String(64), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime)
    updated_at: Mapped[datetime] = mapped_column(DateTime)


class HubSqlEngine(AutoIncrementIdMixin, Base):
    """湖仓引擎配置。一期仅 databricks_warehouse。"""

    __tablename__ = "hub_sql_engine"

    engine_type: Mapped[str] = mapped_column(String(32), default="databricks_warehouse")
    workspace_url: Mapped[str] = mapped_column(String(512), default="")
    warehouse_id: Mapped[str] = mapped_column(String(128), default="")
    token: Mapped[str | None] = mapped_column(EncryptedString(2048), nullable=True)
    updated_by: Mapped[str] = mapped_column(String(64), default="")
    updated_at: Mapped[datetime] = mapped_column(DateTime)


class HubJob(AutoIncrementIdMixin, SoftDeleteMixin, Base):
    """统一接入任务。CDC job_id = instance.schema。"""

    __tablename__ = "hub_job"
    __table_args__ = (
        UniqueConstraint("job_id", name="uk_hub_job_job_id"),
        Index("idx_hub_job_release_status", "release_status", "updated_at"),
        Index("idx_hub_job_last_release_task", "last_release_task_id"),
    )

    job_id: Mapped[str] = mapped_column(String(256))
    job_name: Mapped[str] = mapped_column(String(256))
    ingest_type: Mapped[str] = mapped_column(String(16))
    source_type: Mapped[str | None] = mapped_column(String(16), nullable=True)
    lifecycle: Mapped[str] = mapped_column(String(32), default="pending_approval")
    enabled: Mapped[int] = mapped_column(TINYINT, default=0)
    release_status: Mapped[str] = mapped_column(String(32), default="pending_publish")
    release_error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    release_error_message: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    actual_enabled: Mapped[int] = mapped_column(TINYINT, default=0)
    airflow_ready: Mapped[int] = mapped_column(TINYINT, default=0)
    last_release_task_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    last_release_requested_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    last_released_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    last_synced_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    source_ref: Mapped[str] = mapped_column(String(128), default="")
    s3_source: Mapped[str] = mapped_column(String(64), default="")
    create_lake: Mapped[int] = mapped_column(TINYINT, default=1)
    schema_name: Mapped[str | None] = mapped_column(String(128), nullable=True)
    table_name: Mapped[str | None] = mapped_column(String(128), nullable=True)
    landing_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    schedule_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    ods_target_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    extract_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    producer_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    payload_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    classify_deferred: Mapped[int] = mapped_column(TINYINT, default=0)
    created_by: Mapped[str] = mapped_column(String(64), default="")
    updated_by: Mapped[str] = mapped_column(String(64), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime)
    updated_at: Mapped[datetime] = mapped_column(DateTime)


class HubJobSchemaLatest(AutoIncrementIdMixin, Base):
    """S3 / JDBC / API 已注册 Schema。"""

    __tablename__ = "hub_job_schema_latest"
    __table_args__ = (UniqueConstraint("job_id", name="uk_hub_job_schema_latest_job"),)

    job_id: Mapped[str] = mapped_column(String(256))
    version: Mapped[int] = mapped_column(BigInteger, default=1)
    columns_json: Mapped[list] = mapped_column(JSON)
    registered_at: Mapped[datetime] = mapped_column(DateTime)


class HubJobSchemaHistory(AutoIncrementIdMixin, Base):
    """S3 / JDBC / API Schema 变更历史。"""

    __tablename__ = "hub_job_schema_history"
    __table_args__ = (Index("idx_hub_job_schema_history_job", "job_id", "registered_at"),)

    job_id: Mapped[str] = mapped_column(String(256))
    version: Mapped[int] = mapped_column(BigInteger)
    columns_json: Mapped[list] = mapped_column(JSON)
    registered_at: Mapped[datetime] = mapped_column(DateTime)


class HubDag(AutoIncrementIdMixin, Base):
    """Airflow DAG 实体。保留旧字段兼容现有登记逻辑。"""

    __tablename__ = "hub_dag"
    __table_args__ = (
        UniqueConstraint("dag_id", name="uk_hub_dag_dag_id"),
        Index("idx_hub_dag_job", "job_id"),
        Index("idx_hub_dag_publish_status", "publish_status", "updated_at"),
        Index("idx_hub_dag_run_kind", "run_kind", "ingest_type"),
        Index("idx_hub_dag_last_publish_task", "last_publish_task_id"),
        Index("idx_hub_dag_airflow_seen", "airflow_seen", "updated_at"),
    )

    dag_id: Mapped[str] = mapped_column(String(256))
    job_id: Mapped[str] = mapped_column(String(256), default="")
    ingest_type: Mapped[str] = mapped_column(String(16), default="")
    run_kind: Mapped[str] = mapped_column(String(32))
    template_name: Mapped[str] = mapped_column(String(64), default="")
    template_version: Mapped[str] = mapped_column(String(64), default="")
    dag_scope: Mapped[str] = mapped_column(String(16), default="job")
    ods_table: Mapped[str | None] = mapped_column(String(256), nullable=True)
    subtitle: Mapped[str | None] = mapped_column(String(256), nullable=True)
    paused: Mapped[int] = mapped_column(TINYINT, default=0)
    schedule_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    config_bucket: Mapped[str] = mapped_column(String(128), default="")
    config_current_key: Mapped[str] = mapped_column(String(1024), default="")
    config_version: Mapped[int] = mapped_column(BigInteger, default=0)
    config_etag: Mapped[str | None] = mapped_column(String(128), nullable=True)
    config_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    desired_schedule_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    actual_schedule_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    desired_paused: Mapped[int] = mapped_column(TINYINT, default=0)
    actual_paused: Mapped[int | None] = mapped_column(TINYINT, nullable=True)
    publish_status: Mapped[str] = mapped_column(String(32), default="pending")
    airflow_seen: Mapped[int] = mapped_column(TINYINT, default=0)
    last_seen_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    last_publish_task_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    last_published_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    last_parsed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    last_synced_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    last_error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    last_error_message: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    created_by: Mapped[str] = mapped_column(String(64), default="")
    updated_by: Mapped[str] = mapped_column(String(64), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime)
    updated_at: Mapped[datetime] = mapped_column(DateTime)


class HubJobDag(AutoIncrementIdMixin, Base):
    """任务与 DAG 多对多关系。"""

    __tablename__ = "hub_job_dag"
    __table_args__ = (
        UniqueConstraint("job_id", "dag_id", name="uk_hub_job_dag_job_dag"),
        Index("idx_hub_job_dag_job", "job_id"),
        Index("idx_hub_job_dag_dag", "dag_id"),
        Index("idx_hub_job_dag_required", "job_id", "required_for_enable"),
    )

    job_id: Mapped[str] = mapped_column(String(256))
    dag_id: Mapped[str] = mapped_column(String(256))
    relation_type: Mapped[str] = mapped_column(String(16), default="primary")
    required_for_enable: Mapped[int] = mapped_column(TINYINT, default=1)
    created_at: Mapped[datetime] = mapped_column(DateTime)
    updated_at: Mapped[datetime] = mapped_column(DateTime)


class HubReleaseTask(AutoIncrementIdMixin, Base):
    """DAG 发布与同步异步任务队列。"""

    __tablename__ = "hub_release_task"
    __table_args__ = (
        UniqueConstraint("dedupe_key", name="uk_hub_release_task_dedupe"),
        Index("idx_hub_release_task_status_next", "status", "next_run_at", "priority"),
        Index("idx_hub_release_task_job", "job_id", "created_at"),
        Index("idx_hub_release_task_dag", "dag_id", "created_at"),
        Index("idx_hub_release_task_trace", "trace_id", "created_at"),
        Index("idx_hub_release_task_lease", "status", "lease_expires_at"),
    )

    task_type: Mapped[str] = mapped_column(String(32))
    resource_type: Mapped[str] = mapped_column(String(16), default="job")
    job_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    dag_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    trace_id: Mapped[str] = mapped_column(String(64), default="")
    request_id: Mapped[str] = mapped_column(String(64), default="")
    approval_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    operator: Mapped[str] = mapped_column(String(64), default="")
    dedupe_key: Mapped[str | None] = mapped_column(String(128), nullable=True)
    payload_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    audit_context_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    status: Mapped[str] = mapped_column(String(16), default="pending")
    attempt_count: Mapped[int] = mapped_column(Integer, default=0)
    max_attempts: Mapped[int] = mapped_column(Integer, default=10)
    priority: Mapped[int] = mapped_column(Integer, default=100)
    next_run_at: Mapped[datetime] = mapped_column(DateTime)
    lease_owner: Mapped[str | None] = mapped_column(String(128), nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    started_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    error_message: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    result_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime)
    updated_at: Mapped[datetime] = mapped_column(DateTime)


class HubDagPublishLog(AutoIncrementIdMixin, Base):
    """DAG 配置发布历史。"""

    __tablename__ = "hub_dag_publish_log"
    __table_args__ = (
        UniqueConstraint("dag_id", "publish_version", "attempt_no", name="uk_hub_dag_publish_ver_attempt"),
        Index("idx_hub_dag_publish_release_task", "release_task_id"),
        Index("idx_hub_dag_publish_trace", "trace_id", "created_at"),
        Index("idx_hub_dag_publish_log_status", "status", "created_at"),
    )

    dag_id: Mapped[str] = mapped_column(String(256))
    publish_version: Mapped[int] = mapped_column(BigInteger)
    attempt_no: Mapped[int] = mapped_column(Integer, default=1)
    action: Mapped[str] = mapped_column(String(32), default="publish")
    trace_id: Mapped[str] = mapped_column(String(64), default="")
    request_id: Mapped[str] = mapped_column(String(64), default="")
    release_task_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    approval_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    operator: Mapped[str] = mapped_column(String(64), default="")
    config_bucket: Mapped[str] = mapped_column(String(128), default="")
    config_key: Mapped[str] = mapped_column(String(1024), default="")
    config_etag: Mapped[str | None] = mapped_column(String(128), nullable=True)
    config_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    status: Mapped[str] = mapped_column(String(32), default="prepared")
    error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    error_message: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    detail_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime)


class HubApiAuditLog(AutoIncrementIdMixin, Base):
    """平台入口 API 审计。"""

    __tablename__ = "hub_api_audit_log"
    __table_args__ = (
        UniqueConstraint("request_id", name="uk_hub_api_audit_request_id"),
        Index("idx_hub_api_audit_trace", "trace_id", "created_at"),
        Index("idx_hub_api_audit_operator", "operator", "created_at"),
        Index("idx_hub_api_audit_job", "job_id", "created_at"),
        Index("idx_hub_api_audit_path", "path", "created_at"),
        Index("idx_hub_api_audit_created", "created_at"),
    )

    trace_id: Mapped[str] = mapped_column(String(64), default="")
    request_id: Mapped[str] = mapped_column(String(64), default="")
    parent_request_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    datacenter: Mapped[str] = mapped_column(String(32), default="")
    environment: Mapped[str] = mapped_column(String(32), default="")
    operator: Mapped[str] = mapped_column(String(64), default="")
    operator_role: Mapped[str] = mapped_column(String(64), default="")
    caller_type: Mapped[str] = mapped_column(String(32), default="user")
    source_ip: Mapped[str | None] = mapped_column(String(64), nullable=True)
    http_method: Mapped[str] = mapped_column(String(16), default="")
    path: Mapped[str] = mapped_column(String(512), default="")
    operation_type: Mapped[str] = mapped_column(String(128), default="")
    resource_type: Mapped[str | None] = mapped_column(String(64), nullable=True)
    resource_key: Mapped[str | None] = mapped_column(String(256), nullable=True)
    job_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    approval_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    requester: Mapped[str | None] = mapped_column(String(64), nullable=True)
    reviewer: Mapped[str | None] = mapped_column(String(64), nullable=True)
    request_summary_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    response_status: Mapped[int] = mapped_column(Integer, default=200)
    result: Mapped[str] = mapped_column(String(16), default="success")
    error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    error_message: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    duration_ms: Mapped[int] = mapped_column(Integer, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime)


class HubComponentCallLog(AutoIncrementIdMixin, Base):
    """外部组件调用审计。"""

    __tablename__ = "hub_component_call_log"
    __table_args__ = (
        Index("idx_hub_component_trace", "trace_id", "created_at"),
        Index("idx_hub_component_request", "request_id", "created_at"),
        Index("idx_hub_component_release_task", "release_task_id"),
        Index("idx_hub_component_type", "component_type", "created_at"),
        Index("idx_hub_component_job", "job_id", "created_at"),
        Index("idx_hub_component_dag", "dag_id", "created_at"),
        Index("idx_hub_component_external_req", "external_request_id"),
    )

    trace_id: Mapped[str] = mapped_column(String(64), default="")
    request_id: Mapped[str] = mapped_column(String(64), default="")
    parent_request_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    release_task_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    component_type: Mapped[str] = mapped_column(String(32), default="")
    component_instance: Mapped[str] = mapped_column(String(128), default="")
    action: Mapped[str] = mapped_column(String(64), default="")
    target: Mapped[str] = mapped_column(String(512), default="")
    job_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    dag_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    run_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    task_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    success: Mapped[int] = mapped_column(TINYINT, default=0)
    retry_count: Mapped[int] = mapped_column(Integer, default=0)
    duration_ms: Mapped[int] = mapped_column(Integer, default=0)
    status_code: Mapped[str | None] = mapped_column(String(32), nullable=True)
    error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    error_message: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    external_request_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    request_summary_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    response_summary_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    component_detail_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime)


class HubDoneObservation(AutoIncrementIdMixin, Base):
    """S3 done.json 观测行。"""

    __tablename__ = "hub_done_observation"
    __table_args__ = (
        UniqueConstraint(
            "job_id", "kind", "partition_key", "table_name",
            name="uk_hub_done_obs",
        ),
        Index("idx_hub_done_partition", "partition_key", "kind"),
    )

    job_id: Mapped[str] = mapped_column(String(256))
    kind: Mapped[str] = mapped_column(String(16), default="data")
    ingest_type: Mapped[str] = mapped_column(String(16), default="")
    instance_name: Mapped[str | None] = mapped_column(String(64), nullable=True)
    schema_name: Mapped[str | None] = mapped_column(String(128), nullable=True)
    table_name: Mapped[str] = mapped_column(String(128), default="")
    partition_key: Mapped[str] = mapped_column(String(16))
    status: Mapped[str] = mapped_column(String(32), default="waiting")
    bucket: Mapped[str | None] = mapped_column(String(128), nullable=True)
    object_key: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    revision: Mapped[int | None] = mapped_column(Integer, nullable=True)
    file_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    total_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    timezone: Mapped[str | None] = mapped_column(String(64), nullable=True)
    etag: Mapped[str | None] = mapped_column(String(128), nullable=True)
    message: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    dag_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    run_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    observed_at: Mapped[datetime] = mapped_column(DateTime)


class HubLoadRecord(AutoIncrementIdMixin, Base):
    """湖仓同步 / 二三方采集 ODS 加载记录。只读观测，不作放行条件。"""

    __tablename__ = "hub_load_record"
    __table_args__ = (
        UniqueConstraint("job_id", "layer", "partition_key", name="uk_hub_load_record_job_layer_part"),
        Index("idx_hub_load_record_part", "partition_key", "ingest_type"),
    )

    job_id: Mapped[str] = mapped_column(String(256))
    ingest_type: Mapped[str] = mapped_column(String(16))
    ods_table: Mapped[str] = mapped_column(String(256), default="")
    layer: Mapped[str] = mapped_column(String(16), default="ods")
    partition_key: Mapped[str] = mapped_column(String(16))
    status: Mapped[str] = mapped_column(String(16))
    rows_hint: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    dag_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    run_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    loaded_at: Mapped[datetime] = mapped_column(DateTime)
