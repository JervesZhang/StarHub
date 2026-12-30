-- star-hub-manager 控制面（MySQL InnoDB）。库名 starhub_metadata；仓为 Databricks Unity Catalog。
-- 时区：控制面 DATETIME 按 UTC 写入。biz_hour_key / Sink timezone / S3 hr= 用 PARTITION_TIMEZONE。
-- topic.prefix 约定 cdc.{instance}，不落库。

CREATE DATABASE IF NOT EXISTS starhub_metadata DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE starhub_metadata;

CREATE TABLE IF NOT EXISTS cdc_instance (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    name            VARCHAR(64)  NOT NULL COMMENT '源实例唯一名称',
    db_host         VARCHAR(256) NOT NULL COMMENT '源数据库主机地址',
    db_port         INT          NOT NULL DEFAULT 3306 COMMENT '源数据库端口',
    db_user         VARCHAR(128) NOT NULL COMMENT '源数据库连接用户名',
    db_password     VARCHAR(1024) NOT NULL COMMENT 'Fernet 密文 enc:v1:，勿经 API 回传',
    extra_json      JSON         NULL COMMENT '扩展配置 JSON',
    instance_source_server_id BIGINT NULL COMMENT '实例级 Source database.server.id',
    created_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '登录用户',
    updated_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '更新人登录用户名',
    created_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    deleted_at      DATETIME     NULL COMMENT '软删除 UTC；NULL=有效',
    PRIMARY KEY (id),
    UNIQUE KEY uk_cdc_instance_name (name),
    UNIQUE KEY uk_instance_source_server_id (instance_source_server_id)
) ENGINE=InnoDB COMMENT='CDC 源数据库实例配置';

CREATE TABLE IF NOT EXISTS cdc_schema (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    instance_name   VARCHAR(64)  NOT NULL COMMENT '源实例名称',
    schema_name     VARCHAR(128) NOT NULL COMMENT '源数据库名称',
    server_id       BIGINT       NOT NULL COMMENT 'schema 增量 Source database.server.id，由全局分配器生成',
    init_server_id  BIGINT       NOT NULL COMMENT 'schema 初始化 Source database.server.id，由全局分配器生成',
    enabled         TINYINT      NOT NULL DEFAULT 1 COMMENT '是否启用：1=启用，0=禁用',
    source_connector_mode VARCHAR(16) NOT NULL DEFAULT 'schema' COMMENT 'schema|instance',
    created_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '创建人登录用户名',
    updated_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '更新人登录用户名',
    created_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    deleted_at      DATETIME     NULL COMMENT '软删除 UTC；NULL=有效',
    PRIMARY KEY (id),
    UNIQUE KEY uk_cdc_schema_instance_schema (instance_name, schema_name),
    UNIQUE KEY uk_server_id (server_id),
    UNIQUE KEY uk_init_server_id (init_server_id)
) ENGINE=InnoDB COMMENT='CDC 源数据库接入配置及 Source server id';

CREATE TABLE IF NOT EXISTS cdc_server_id_allocation (
    id BIGINT NOT NULL AUTO_INCREMENT COMMENT '自增主键，同时作为全局分配的 Source database.server.id',
    purpose VARCHAR(256) NOT NULL COMMENT 'source/source_init/source_instance 的稳定业务键',
    connector_role VARCHAR(32) NOT NULL COMMENT 'source|source_init|source_instance',
    instance_name VARCHAR(64) NOT NULL COMMENT '源实例名称',
    schema_name VARCHAR(128) NULL COMMENT '源数据库名称',
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_server_id_allocation_purpose (purpose)
) ENGINE=InnoDB AUTO_INCREMENT=184000 COMMENT='所有 MySQL Source Connector 共用的 server id 全局分配器';

CREATE TABLE IF NOT EXISTS cdc_table (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    instance_name   VARCHAR(64)  NOT NULL COMMENT '源实例名称',
    schema_name     VARCHAR(128) NOT NULL COMMENT '源数据库名称',
    table_name      VARCHAR(128) NOT NULL COMMENT '源表名称',
    enabled         TINYINT      NOT NULL DEFAULT 1 COMMENT '是否启用：1=启用，0=禁用',
    first_hour_key  VARCHAR(10)  NULL COMMENT '接入起始 biz_hour_key（yyyyMMddHH，分区时区）；NULL=无边界',
    created_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    deleted_at      DATETIME     NULL COMMENT '软删除 UTC；NULL=有效',
    evolved_version BIGINT NOT NULL DEFAULT 0 COMMENT '最近完整成功消费的上游版本；0=尚未成功，停用及恢复保留',
    evolved_table_comment TEXT NULL COMMENT '成功版本使用的源表注释；未成功为NULL，无注释为空字符串',
    evolved_primary_keys JSON NULL COMMENT '成功版本使用的源主键数组；未成功为NULL，不代表目标主键',
    evolved_columns_json JSON NULL COMMENT '成功版本使用的完整源列快照；未成功为NULL，不是目标实际列',
    target_columns_json JSON NULL COMMENT '成功版本已核验的实际目标业务列；按目标顺序排列，未成功为NULL',
    PRIMARY KEY (id),
    UNIQUE KEY uk_cdc_table_instance_schema_table (instance_name, schema_name, table_name)
) ENGINE=InnoDB COMMENT='CDC 源表接入配置';

CREATE TABLE IF NOT EXISTS cdc_dwd_table (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    src_instance    VARCHAR(64)  NOT NULL COMMENT '源实例名称',
    src_schema      VARCHAR(128) NOT NULL COMMENT '源数据库名称',
    src_table       VARCHAR(128) NOT NULL COMMENT '源表名称',
    table_mode      VARCHAR(8)   NOT NULL COMMENT 'cur|chain|hi|di|hf|df',
    business_db     VARCHAR(128) NOT NULL COMMENT 'DWD 目标库 ${business_project_db}',
    pk_columns      JSON         NOT NULL COMMENT '业务主键列名数组',
    track_columns   JSON         NULL COMMENT 'chain row_hash 跟踪列；空则非主键业务列',
    partition_live_number INT    NULL COMMENT '表达式分区保留个数：hi/hf 默认 720（30 天）；di/df 默认 90（90 天）；cur/chain 为空',
    first_hour_key  VARCHAR(10)  NULL COMMENT 'di/df 接入起始或 hf/df/chain/cur 初始化重建小时（yyyyMMddHH，分区时区）；NULL=无起始边界/重建标记',
    enabled         TINYINT      NOT NULL DEFAULT 1 COMMENT '是否启用：1=启用，0=禁用',
    created_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '创建人登录用户名',
    updated_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '更新人登录用户名',
    created_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    last_evolved_at DATETIME     NULL COMMENT '最近一次 DWD schema evolve 成功时间；NULL=从未 evolve',
    deleted_at      DATETIME     NULL COMMENT '软删除 UTC；NULL=有效',
    evolved_version BIGINT NOT NULL DEFAULT 0 COMMENT '最近完整成功消费的上游版本；0=尚未成功，停用及恢复保留',
    evolved_table_comment TEXT NULL COMMENT '成功版本使用的源表注释；未成功为NULL，无注释为空字符串',
    evolved_primary_keys JSON NULL COMMENT '成功版本使用的源主键数组；未成功为NULL，不代表目标主键',
    evolved_columns_json JSON NULL COMMENT '成功版本使用的完整源列快照；未成功为NULL，不是目标实际列',
    target_columns_json JSON NULL COMMENT '成功版本已核验的实际目标业务列；按目标顺序排列，未成功为NULL',
    PRIMARY KEY (id),
    UNIQUE KEY uk_cdc_dwd_table_source_mode (src_instance, src_schema, src_table, table_mode),
    KEY idx_schema (src_instance, src_schema, enabled)
) ENGINE=InnoDB COMMENT='DWD 表模式、业务主键及演进配置';

CREATE TABLE IF NOT EXISTS cdc_connector (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    name            VARCHAR(256) NOT NULL COMMENT 'Kafka Connect 连接器唯一名称',
    role            VARCHAR(32)  NOT NULL COMMENT 'source|source_instance|source_init|sink|schema_sink',
    instance_name   VARCHAR(64)  NOT NULL COMMENT '源实例名称',
    schema_name     VARCHAR(128) NULL COMMENT 'schema_sink 全局复用，库级为空',
    desired_state   VARCHAR(32)  NOT NULL DEFAULT 'RUNNING' COMMENT 'RUNNING|PAUSED|STOPPED',
    config_json     JSON         NOT NULL COMMENT 'secret 键 Fernet 密文 enc:v1:',
    created_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    deleted_at      DATETIME     NULL COMMENT '软删除 UTC；NULL=有效',
    PRIMARY KEY (id),
    UNIQUE KEY uk_cdc_connector_name (name),
    KEY idx_inst_schema (instance_name, schema_name, role)
) ENGINE=InnoDB COMMENT='Kafka Connect 连接器配置及期望状态';

CREATE TABLE IF NOT EXISTS cdc_connector_status (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    connector_name  VARCHAR(256) NOT NULL COMMENT '连接器名称',
    connector_state VARCHAR(32)  NULL COMMENT '连接器运行状态',
    healthy         TINYINT      NOT NULL DEFAULT 0 COMMENT '连接器是否健康：1=健康，0=异常',
    tasks_json      JSON         NULL COMMENT '连接器任务状态 JSON',
    worker_id       VARCHAR(256) NULL COMMENT 'Kafka Connect 工作节点标识',
    error_trace     TEXT         NULL COMMENT '连接器或任务异常堆栈',
    http_error      VARCHAR(512) NULL COMMENT '查询连接器状态时的 HTTP 错误',
    checked_at      DATETIME     NOT NULL COMMENT '状态检查时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_cdc_connector_status_name (connector_name)
) ENGINE=InnoDB COMMENT='Kafka Connect 连接器最新运行状态';

CREATE TABLE IF NOT EXISTS cdc_consumer_offset (
    id                  BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    src_instance        VARCHAR(64)  NOT NULL COMMENT '源实例名称',
    src_schema          VARCHAR(128) NOT NULL COMMENT '源数据库名称',
    src_table           VARCHAR(128) NOT NULL COMMENT '源表名称',
    topic               VARCHAR(256) NOT NULL COMMENT 'Kafka 主题名称',
    partition_id        INT          NOT NULL COMMENT 'Kafka 分区编号',
    group_id            VARCHAR(256) NOT NULL COMMENT 'Kafka 消费组标识',
    group_state         VARCHAR(64)  NOT NULL DEFAULT '' COMMENT 'Kafka 消费组状态',
    committed_offset    BIGINT       NOT NULL COMMENT '消费组已提交位点',
    high_watermark      BIGINT       NOT NULL COMMENT 'Kafka 分区高水位（下一条消息位点）',
    low_watermark       BIGINT       NOT NULL COMMENT 'Kafka 分区低水位（最早可用消息位点）',
    offset_lag          BIGINT       NOT NULL COMMENT 'high_watermark - committed_offset',
    collect_ts          DATETIME     NOT NULL COMMENT '采集时间 UTC',
    PRIMARY KEY (id),
    KEY idx_lookup (src_instance, src_schema, src_table, collect_ts),
    KEY idx_collect (collect_ts)
) ENGINE=InnoDB COMMENT='Kafka 消费位点时序：每轮采集追加，OFFSET_HISTORY_RETENTION_DAYS 天级清理';

CREATE TABLE IF NOT EXISTS cdc_binlog_offset (
    id                  BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    connector_name      VARCHAR(256) NOT NULL COMMENT '连接器名称',
    instance_name       VARCHAR(64)  NOT NULL COMMENT '源实例',
    schema_name         VARCHAR(128) NULL COMMENT '源库；实例共享 source 为空',
    connector_role      VARCHAR(32)  NOT NULL COMMENT 'source|source_init',
    binlog_file         VARCHAR(256) NULL COMMENT '连接器已消费的 binlog 文件',
    binlog_pos          BIGINT       NULL COMMENT '连接器已消费的 binlog 位点',
    gtids               VARCHAR(1024) NULL COMMENT '连接器已消费的 GTID 集合',
    ts_sec              BIGINT       NULL COMMENT 'binlog 事件时间（秒）',
    snapshot_in_progress TINYINT     NOT NULL DEFAULT 0 COMMENT 'offsets 含 snapshot=true',
    master_file         VARCHAR(256) NULL COMMENT '源库当前 binlog 文件',
    master_pos          BIGINT       NULL COMMENT '源库当前 binlog 位点',
    master_binlog_file_bytes BIGINT NULL COMMENT '源库 max_binlog_size，跨文件估算落后字节用',
    master_binlog_expire_sec BIGINT NULL COMMENT '源库 binlog_expire_logs_seconds（保留窗口秒数）',
    behind_bytes        BIGINT       NULL COMMENT '落后源库字节数（估算）',
    caught_up           TINYINT      NOT NULL DEFAULT 0 COMMENT '已追上源库 binlog',
    collect_ts          DATETIME     NOT NULL COMMENT '采集时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_connector_name (connector_name),
    KEY idx_schema (instance_name, schema_name, connector_role)
) ENGINE=InnoDB COMMENT='MySQL Binlog 消费最新进度：增量/初始化 connector 位点对比源库位点（就绪 Signal① 依据）';

CREATE TABLE IF NOT EXISTS cdc_binlog_offset_history (
    id                  BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    connector_name      VARCHAR(256) NOT NULL COMMENT '连接器名称',
    instance_name       VARCHAR(64)  NOT NULL COMMENT '源实例',
    schema_name         VARCHAR(128) NULL COMMENT '源库；实例共享 source 为空',
    connector_role      VARCHAR(32)  NOT NULL COMMENT 'source|source_init',
    binlog_file         VARCHAR(256) NULL COMMENT '连接器已消费的 binlog 文件',
    binlog_pos          BIGINT       NULL COMMENT '连接器已消费的 binlog 位点',
    gtids               VARCHAR(1024) NULL COMMENT '连接器已消费的 GTID 集合',
    ts_sec              BIGINT       NULL COMMENT 'binlog 事件时间（秒）',
    snapshot_in_progress TINYINT     NOT NULL DEFAULT 0 COMMENT 'offsets 含 snapshot=true',
    master_file         VARCHAR(256) NULL COMMENT '源库当前 binlog 文件',
    master_pos          BIGINT       NULL COMMENT '源库当前 binlog 位点',
    master_binlog_file_bytes BIGINT NULL COMMENT '源库 max_binlog_size，跨文件估算落后字节用',
    master_binlog_expire_sec BIGINT NULL COMMENT '源库 binlog_expire_logs_seconds（保留窗口秒数）',
    behind_bytes        BIGINT       NULL COMMENT '落后源库字节数（估算）',
    caught_up           TINYINT      NOT NULL DEFAULT 0 COMMENT '已追上源库 binlog',
    collect_ts          DATETIME     NOT NULL COMMENT '采集时间 UTC',
    PRIMARY KEY (id),
    KEY idx_connector_collect (connector_name, collect_ts),
    KEY idx_collect (collect_ts)
) ENGINE=InnoDB COMMENT='MySQL Binlog 消费历史进度：每轮采集追加，OFFSET_HISTORY_RETENTION_DAYS 天级清理';

CREATE TABLE IF NOT EXISTS cdc_partition_readiness (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    src_instance            VARCHAR(64)  NOT NULL COMMENT '源实例名称',
    src_schema              VARCHAR(128) NOT NULL COMMENT '源数据库名称',
    src_table               VARCHAR(128) NOT NULL COMMENT '源表名称',
    biz_hour_key            VARCHAR(10)  NOT NULL COMMENT 'PARTITION_TIMEZONE yyyyMMddHH',
    partition_dt            DATE         NOT NULL COMMENT 'PARTITION_TIMEZONE 日历日',
    partition_hr            VARCHAR(2)   NOT NULL COMMENT 'PARTITION_TIMEZONE HH',
    connector_healthy       TINYINT      NOT NULL DEFAULT 0 COMMENT '连接器是否健康：1=健康，0=异常',
    consumer_progressed     TINYINT      NOT NULL DEFAULT 0 COMMENT '消费位点是否推进：1=是，0=否',
    group_stable            TINYINT      NOT NULL DEFAULT 0 COMMENT '消费组是否稳定：1=稳定，0=不稳定',
    watermark_passed        TINYINT      NOT NULL DEFAULT 0 COMMENT '源端 binlog 是否追平：1=是，0=否',
    last_oss_modified_ts    DATETIME     NULL COMMENT '停用：不再 List OSS',
    oss_object_count        INT          NULL COMMENT '停用：不再 List OSS',
    quiet_window_passed     TINYINT      NOT NULL DEFAULT 0 COMMENT '小时结束后落地宽限是否已通过：1=是，0=否',
    quiet_window_sec        INT          NOT NULL DEFAULT 300 COMMENT '小时结束后落地宽限（秒）',
    landing_ready           TINYINT      NOT NULL DEFAULT 0 COMMENT '小时分区是否已落地就绪（锁存）：1=是，0=否',
    landing_ready_at        DATETIME     NULL COMMENT '首次落地就绪时间 UTC',
    last_stg_ingest_ts      DATETIME     NULL COMMENT '存量字段；闸门不再依赖 STG 加载',
    last_ods_ingest_ts      DATETIME     NULL COMMENT '最近一次 ODS 加载时间 UTC',
    stg_row_count           BIGINT       NULL COMMENT '来自 cdc_load_record.rows_hint',
    ods_row_count           BIGINT       NULL COMMENT '来自 cdc_load_record.rows_hint',
    ods_consumed            TINYINT      NOT NULL DEFAULT 0 COMMENT 'ODS 是否已消费落地分区（锁存）：1=是，0=否',
    is_ready                TINYINT      NOT NULL DEFAULT 0 COMMENT '小时分区是否最终就绪（锁存）：1=是，0=否',
    ready_at                DATETIME     NULL COMMENT '首次最终就绪时间 UTC',
    check_ts                DATETIME     NOT NULL COMMENT '最近一次就绪检查时间 UTC',
    check_count             INT          NOT NULL DEFAULT 1 COMMENT '累计就绪检查次数',
    notes                   VARCHAR(1024) NULL COMMENT '就绪评估说明',
    PRIMARY KEY (id),
    UNIQUE KEY uk_cdc_partition_readiness_source_hour (src_instance, src_schema, src_table, biz_hour_key),
    -- 每轮就绪评估回扫：WHERE is_ready=0 AND biz_hour_key<=? ；按未就绪状态和小时范围定位待评估分区。
    KEY idx_readiness_unready (is_ready, biz_hour_key),
    -- 每轮就绪评估回读现有行：WHERE biz_hour_key IN (...)
    KEY idx_readiness_hour (biz_hour_key)
) ENGINE=InnoDB COMMENT='CDC 小时分区落地、ODS 消费及最终就绪状态';

CREATE TABLE IF NOT EXISTS cdc_schema_readiness (
    id                      BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    src_instance            VARCHAR(64)  NOT NULL COMMENT '源实例名称',
    biz_hour_key            VARCHAR(10)  NOT NULL COMMENT 'PARTITION_TIMEZONE yyyyMMddHH',
    partition_dt            DATE         NOT NULL COMMENT 'PARTITION_TIMEZONE 日历日',
    partition_hr            VARCHAR(2)   NOT NULL COMMENT 'PARTITION_TIMEZONE HH',
    connector_healthy       TINYINT      NOT NULL DEFAULT 0 COMMENT 'schema_sink 与实例下增量 source 是否健康：1=健康，0=异常',
    consumer_progressed     TINYINT      NOT NULL DEFAULT 0 COMMENT 'schema_sink 消费位点是否推进：1=是，0=否',
    group_stable            TINYINT      NOT NULL DEFAULT 0 COMMENT 'schema_sink 消费组是否稳定：1=稳定，0=不稳定',
    watermark_passed        TINYINT      NOT NULL DEFAULT 0 COMMENT '实例下全部增量 source 小时水位是否已过：1=是，0=否',
    quiet_window_passed     TINYINT      NOT NULL DEFAULT 0 COMMENT '小时结束后落地宽限是否已通过：1=是，0=否',
    quiet_window_sec        INT          NOT NULL DEFAULT 300 COMMENT '小时结束后落地宽限（秒）',
    is_ready                TINYINT      NOT NULL DEFAULT 0 COMMENT '实例小时 Schema Change 是否就绪（锁存）：1=是，0=否',
    ready_at                DATETIME     NULL COMMENT '首次就绪时间 UTC',
    check_ts                DATETIME     NOT NULL COMMENT '最近一次就绪检查时间 UTC',
    check_count             INT          NOT NULL DEFAULT 1 COMMENT '累计就绪检查次数',
    notes                   VARCHAR(1024) NULL COMMENT '就绪评估说明',
    PRIMARY KEY (id),
    UNIQUE KEY uk_cdc_schema_readiness_instance_hour (src_instance, biz_hour_key),
    KEY idx_schema_readiness_unready (is_ready, biz_hour_key),
    KEY idx_schema_readiness_hour (biz_hour_key)
) ENGINE=InnoDB COMMENT='实例级 Schema Change 小时就绪状态（schema_ingestion 闸门）';

CREATE TABLE IF NOT EXISTS cdc_connector_template (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    name            VARCHAR(64)  NOT NULL COMMENT '系统行 name=role：source|sink|schema_sink',
    role            VARCHAR(32)  NOT NULL COMMENT 'source|source_instance|source_init|sink|schema_sink',
    name_pattern    VARCHAR(256) NOT NULL DEFAULT '' COMMENT 'Connect 名称模板，仅展示',
    config_json     JSON         NOT NULL COMMENT '${placeholder} 占位，渲染时替换',
    remark          VARCHAR(256) NOT NULL DEFAULT '' COMMENT '模板备注',
    created_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '创建人登录用户名',
    updated_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '更新人登录用户名',
    created_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    deleted_at      DATETIME     NULL COMMENT '软删除 UTC；NULL=有效',
    PRIMARY KEY (id),
    UNIQUE KEY uk_cdc_connector_template_name (name),
    KEY idx_role (role)
) ENGINE=InnoDB COMMENT='Kafka Connect 连接器配置模板';

-- BEGIN cdc_connector_template seed
-- 与 templates/kafka-connector 对齐；ON DUPLICATE KEY 不覆盖已有 config
-- CAST AS JSON 前 SQL 会再解析一层反斜杠，regex 须四反斜杠
INSERT INTO cdc_connector_template (name, role, name_pattern, config_json, remark, created_by, updated_by) VALUES ('source', 'source', 'cdc2kafka-${instance_name}-${schema}', CAST('{"connector.class":"io.debezium.connector.mysql.MySqlConnector","tasks.max":"1","database.hostname":"${db_host}","database.port":"${db_port}","database.user":"${db_user}","database.password":"${db_password}","database.server.id":"${db_server_id}","database.include.list":"${schema}","table.include.list":"${table_include_list}","topic.prefix":"cdc.${instance_name}","topic.creation.default.partitions":"${topic_partitions_num}","topic.creation.default.replication.factor":"${topic_replication_factor}","schema.history.internal.kafka.bootstrap.servers":"${kafka_hosts}","schema.history.internal.kafka.topic":"schema-changes.${instance_name}.${schema}","topic.creation.groups":"schema-group","topic.creation.schema-group.retention.ms":"-1","topic.creation.schema-group.partitions":"1","topic.creation.schema-group.include":"^cdc\\\\.${instance_name}$","topic.creation.schema-group.cleanup.policy":"delete","topic.creation.schema-group.replication.factor":"${topic_replication_factor}","time.precision.mode":"connect","include.schema.changes":"true","include.schema.comments":"true","tombstones.on.delete":"false","binary.handling.mode":"base64","snapshot.mode":"no_data","snapshot.locking.mode":"none","snapshot.max.threads":"1","snapshot.fetch.size":"100000","max.queue.size":"1000000","heartbeat.interval.ms":"10000"}' AS JSON), 'seeded from cdc2kafka-${instance_name}-${schema}.json', 'system', 'system') ON DUPLICATE KEY UPDATE name = name;
INSERT INTO cdc_connector_template (name, role, name_pattern, config_json, remark, created_by, updated_by) VALUES ('source_instance', 'source_instance', 'cdc2kafka-${instance_name}', CAST('{"connector.class":"io.debezium.connector.mysql.MySqlConnector","tasks.max":"1","database.hostname":"${db_host}","database.port":"${db_port}","database.user":"${db_user}","database.password":"${db_password}","database.server.id":"${db_server_id}","database.include.list":"${database_include_list}","table.include.list":"${table_include_list}","topic.prefix":"cdc.${instance_name}","topic.creation.default.partitions":"${topic_partitions_num}","topic.creation.default.replication.factor":"${topic_replication_factor}","schema.history.internal.kafka.bootstrap.servers":"${kafka_hosts}","schema.history.internal.kafka.topic":"schema-changes.${instance_name}.shared","schema.history.internal.store.only.captured.databases.ddl":"false","schema.history.internal.store.only.captured.tables.ddl":"false","topic.creation.groups":"schema-group","topic.creation.schema-group.retention.ms":"-1","topic.creation.schema-group.partitions":"1","topic.creation.schema-group.include":"^cdc\\\\.${instance_name}$","topic.creation.schema-group.cleanup.policy":"delete","topic.creation.schema-group.replication.factor":"${topic_replication_factor}","time.precision.mode":"connect","include.schema.changes":"true","include.schema.comments":"true","tombstones.on.delete":"false","binary.handling.mode":"base64","snapshot.mode":"no_data","snapshot.locking.mode":"none","snapshot.max.threads":"1","snapshot.fetch.size":"100000","max.queue.size":"1000000","heartbeat.interval.ms":"10000"}' AS JSON), 'seeded from cdc2kafka-${instance_name}.json', 'system', 'system') ON DUPLICATE KEY UPDATE name = name;
INSERT INTO cdc_connector_template (name, role, name_pattern, config_json, remark, created_by, updated_by) VALUES ('source_init', 'source_init', 'cdc2kafka-init-${instance_name}-${schema}', CAST('{"connector.class":"io.debezium.connector.mysql.MySqlConnector","tasks.max":"1","database.hostname":"${db_host}","database.port":"${db_port}","database.user":"${db_user}","database.password":"${db_password}","database.server.id":"${db_server_id}","database.include.list":"${schema}","table.include.list":"${table_include_list}","topic.prefix":"cdc.${instance_name}","topic.creation.default.partitions":"${topic_partitions_num}","topic.creation.default.replication.factor":"${topic_replication_factor}","schema.history.internal.kafka.bootstrap.servers":"${kafka_hosts}","schema.history.internal.kafka.topic":"schema-changes.init.${instance_name}.${schema}","topic.creation.groups":"schema-group","topic.creation.schema-group.retention.ms":"-1","topic.creation.schema-group.partitions":"1","topic.creation.schema-group.include":"^cdc\\\\.${instance_name}$","topic.creation.schema-group.cleanup.policy":"delete","topic.creation.schema-group.replication.factor":"${topic_replication_factor}","time.precision.mode":"connect","include.schema.changes":"false","include.schema.comments":"true","tombstones.on.delete":"false","binary.handling.mode":"base64","snapshot.mode":"initial_only","snapshot.locking.mode":"none","snapshot.max.threads":"1","snapshot.fetch.size":"100000","max.queue.size":"1000000","heartbeat.interval.ms":"10000"}' AS JSON), 'seeded from cdc2kafka-init-${instance_name}-${schema}.json', 'system', 'system') ON DUPLICATE KEY UPDATE name = name;
INSERT INTO cdc_connector_template (name, role, name_pattern, config_json, remark, created_by, updated_by) VALUES ('sink', 'sink', 'kafka2s3-${instance_name}-${schema}', CAST('{"connector.class":"io.confluent.connect.s3.S3SinkConnector","tasks.max":"1","topics.regex":"cdc\\\\.${instance_name}\\\\.${schema}\\\\..*","topics.dir":"${workspace_name}/data_integration/cdc/${instance_name}/${schema}","flush.size":"20000","rotate.interval.ms":"60000","rotate.schedule.interval.ms":"120000","timezone":"${timezone}","locale":"zh-CN","schema.compatibility":"BACKWARD","enhanced.avro.schema.support":"true","connect.meta.data":"false","behavior.on.null.values":"ignore","storage.class":"io.confluent.connect.s3.storage.S3Storage","format.class":"io.confluent.connect.s3.format.parquet.ParquetFormat","partitioner.class":"io.confluent.connect.storage.partitioner.TimeBasedPartitioner","partition.duration.ms":"3600000","path.format":"''hr''=yyyyMMddHH","timestamp.extractor":"RecordField","timestamp.field":"source.ts_ms","store.kafka.keys":"false","s3.bucket.name":"${s3_bucket_name}","s3.region":"${s3_region}"}' AS JSON), 'seeded from kafka2s3-${instance_name}-${schema}.json', 'system', 'system') ON DUPLICATE KEY UPDATE name = name;
INSERT INTO cdc_connector_template (name, role, name_pattern, config_json, remark, created_by, updated_by) VALUES ('schema_sink', 'schema_sink', 'kafka2s3-schema_changes', CAST('{"connector.class":"io.confluent.connect.s3.S3SinkConnector","tasks.max":"1","topics.regex":"cdc\\\\.[^.]+","topics.dir":"${workspace_name}/data_integration/cdc/schema_changes","flush.size":"1","rotate.interval.ms":"60000","behavior.on.null.values":"ignore","timezone":"${timezone}","locale":"zh-CN","connect.meta.data":"false","storage.class":"io.confluent.connect.s3.storage.S3Storage","format.class":"io.confluent.connect.s3.format.json.JsonFormat","partitioner.class":"io.confluent.connect.storage.partitioner.TimeBasedPartitioner","partition.duration.ms":"3600000","path.format":"''hr''=yyyyMMddHH","timestamp.extractor":"RecordField","timestamp.field":"ts_ms","store.kafka.keys":"false","s3.bucket.name":"${s3_bucket_name}","s3.region":"${s3_region}"}' AS JSON), 'seeded from kafka2s3-schema_changes.json', 'system', 'system') ON DUPLICATE KEY UPDATE name = name;
-- END cdc_connector_template seed

CREATE TABLE IF NOT EXISTS cdc_role (
    id           BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    role_key     VARCHAR(64)  NOT NULL COMMENT '角色唯一业务标识',
    name         VARCHAR(128) NOT NULL COMMENT '角色显示名称',
    description  VARCHAR(512) NOT NULL DEFAULT '' COMMENT '角色描述',
    builtin      TINYINT      NOT NULL DEFAULT 0 COMMENT '是否为内置角色：1=是，0=否',
    created_by   VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '创建人登录用户名',
    updated_by   VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '更新人登录用户名',
    created_at   DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at   DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_cdc_role_role_key (role_key)
) ENGINE=InnoDB COMMENT='CDC 系统角色定义';

INSERT INTO cdc_role (role_key, name, description, builtin, created_by, updated_by) VALUES
    ('admin', '系统管理员', '拥有全部资源权限，所有操作直接执行', 1, 'system', 'system'),
    ('user', '普通用户', '按资源权限配置访问，变更操作可配置审批', 1, 'system', 'system'),
    ('data_governance', '数据治理', '配置本区唯一 S3 与各数据中心公共数仓，默认不可发布接入', 1, 'system', 'system')
ON DUPLICATE KEY UPDATE builtin = 1;

CREATE TABLE IF NOT EXISTS cdc_user (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    username        VARCHAR(64)  NOT NULL COMMENT '用户登录名',
    password_hash   VARCHAR(256) NOT NULL COMMENT '登录密码哈希',
    display_name    VARCHAR(128) NOT NULL COMMENT '用户显示名称',
    email           VARCHAR(256) NULL COMMENT 'ERP 邮箱',
    member_code     VARCHAR(128) NULL COMMENT 'ERP memberCode',
    role            VARCHAR(64)  NOT NULL DEFAULT 'user' COMMENT 'role key',
    enabled         TINYINT      NOT NULL DEFAULT 1 COMMENT '是否启用：1=启用，0=禁用',
    created_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_cdc_user_username (username),
    UNIQUE KEY uk_cdc_user_email (email),
    UNIQUE KEY uk_cdc_user_member_code (member_code)
) ENGINE=InnoDB COMMENT='CDC 系统用户及 ERP 身份关联';



CREATE TABLE IF NOT EXISTS cdc_role_permission (
    id                BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    role              VARCHAR(64)  NOT NULL COMMENT 'role key',
    resource_key      VARCHAR(128) NOT NULL COMMENT '权限资源标识',
    visible           TINYINT      NOT NULL DEFAULT 1 COMMENT '资源是否可见：1=可见，0=不可见',
    requires_approval TINYINT      NOT NULL DEFAULT 0 COMMENT '资源变更是否需要审批：1=需要，0=不需要',
    updated_by        VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '更新人登录用户名',
    created_at        DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at        DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_role_permission_resource (role, resource_key),
    KEY idx_role_permission_role (role)
) ENGINE=InnoDB COMMENT='CDC 角色资源权限及审批配置';

INSERT INTO cdc_role_permission (role, resource_key, visible, requires_approval, updated_by) VALUES
    ('data_governance', 'menu.sources', 1, 0, 'system'),
    ('data_governance', 'tab.sources.s3', 1, 0, 'system'),
    ('data_governance', 'tab.sources.jdbc', 1, 0, 'system'),
    ('data_governance', 'action.s3_source.create', 1, 1, 'system'),
    ('data_governance', 'action.s3_source.update', 1, 1, 'system'),
    ('data_governance', 'action.s3_source.delete', 1, 1, 'system'),
    ('data_governance', 'action.jdbc_source.create', 1, 1, 'system'),
    ('data_governance', 'action.jdbc_source.update', 1, 1, 'system'),
    ('data_governance', 'action.jdbc_source.delete', 1, 1, 'system'),
    ('data_governance', 'action.job.create', 0, 0, 'system'),
    ('data_governance', 'action.job.publish', 0, 0, 'system')
ON DUPLICATE KEY UPDATE visible = VALUES(visible);

CREATE TABLE IF NOT EXISTS cdc_approval_request (
    id                     BIGINT        NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    status                 VARCHAR(16)   NOT NULL DEFAULT 'pending' COMMENT 'pending|executing|approved|rejected|failed',
    operation              VARCHAR(128)  NOT NULL COMMENT '待审批操作标识',
    resource_key           VARCHAR(128)  NULL COMMENT '权限资源标识',
    target                 VARCHAR(512)  NOT NULL DEFAULT '' COMMENT '操作目标',
    requester              VARCHAR(64)   NOT NULL COMMENT '申请人登录用户名',
    requester_display      VARCHAR(128)  NOT NULL DEFAULT '' COMMENT '申请人显示名称',
    reviewer               VARCHAR(64)   NULL COMMENT '审批人登录用户名',
    review_comment         VARCHAR(512)  NULL COMMENT '审批意见',
    request_method         VARCHAR(16)   NOT NULL COMMENT '原始请求 HTTP 方法',
    request_path           VARCHAR(512)  NOT NULL COMMENT '原始请求路径',
    query_string           TEXT          NULL COMMENT '原始请求查询字符串',
    request_body_encrypted MEDIUMTEXT    NULL COMMENT 'Fernet encrypted original JSON body',
    fingerprint            VARCHAR(64)   NOT NULL COMMENT '请求指纹，用于识别重复申请',
    pending_key             VARCHAR(64)   NULL COMMENT 'fingerprint while status=pending/executing',
    result_json            JSON          NULL COMMENT '执行结果 JSON',
    error_message          VARCHAR(2048) NULL COMMENT '执行失败原因',
    requested_at           DATETIME      NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '申请时间 UTC',
    reviewed_at            DATETIME      NULL COMMENT '审批时间 UTC',
    execution_token        VARCHAR(64)   NULL COMMENT '审批执行租约令牌，防止过期执行者回写',
    execution_heartbeat_at DATETIME      NULL COMMENT '审批执行租约最近续期时间 UTC',
    executed_at            DATETIME      NULL COMMENT '操作执行时间 UTC',
    PRIMARY KEY (id),
    KEY idx_approval_status_requested (status, requested_at),
    KEY idx_approval_requester_requested (requester, requested_at),
    KEY idx_approval_fingerprint (fingerprint),
    UNIQUE KEY uk_approval_pending_key (pending_key)
) ENGINE=InnoDB COMMENT='CDC 操作审批申请及执行记录';

CREATE TABLE IF NOT EXISTS cdc_load_record (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    src_instance    VARCHAR(64)  NOT NULL COMMENT '源实例名称',
    src_schema      VARCHAR(128) NOT NULL COMMENT '源数据库名称',
    src_table       VARCHAR(128) NOT NULL COMMENT '源表名称',
    layer           VARCHAR(16)  NOT NULL COMMENT 'stg|ods|dwd_cur|dwd_chain|dwd_hi|dwd_di|dwd_hf|dwd_df',
    biz_hour_key    VARCHAR(10)  NOT NULL COMMENT 'PARTITION_TIMEZONE yyyyMMddHH',
    status          VARCHAR(16)  NOT NULL COMMENT 'ok|failed|skipped',
    clear_mode      VARCHAR(32)  NOT NULL DEFAULT '' COMMENT 'overwrite|insert|skip|exists|upsert',
    rows_hint       BIGINT       NULL COMMENT '受影响行数，-1 表示未知',
    message         VARCHAR(1024) NULL COMMENT '加载结果说明或失败原因',
    loaded_at       DATETIME     NOT NULL COMMENT '加载完成时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_cdc_load_record_source_layer_hour (src_instance, src_schema, src_table, layer, biz_hour_key),
    KEY idx_layer_hour (layer, biz_hour_key),
    -- 每轮就绪评估回读 STG/ODS 加载行：WHERE biz_hour_key IN (...)（layer 前导键无法命中）
    KEY idx_load_hour (biz_hour_key),
    KEY idx_loaded (loaded_at)
) ENGINE=InnoDB COMMENT='CDC 各层表小时分区加载记录';

CREATE TABLE IF NOT EXISTS cdc_schema_onboard_task (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    instance_name   VARCHAR(64)  NOT NULL COMMENT '源实例',
    schema_name     VARCHAR(128) NULL COMMENT '源库；实例共享 source 为空',
    kind            VARCHAR(32)  NOT NULL COMMENT 'create_schema|add_tables|trigger_snapshot',
    status          VARCHAR(16)  NOT NULL COMMENT 'pending|running|succeeded|failed|cancelled',
    tables_json     JSON         NOT NULL COMMENT '本次表：{tables:[]}',
    virtual_task    TINYINT      NOT NULL DEFAULT 0 COMMENT '1=新建库虚拟任务，不改 include.list',
    operator        VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '操作人登录用户名',
    error_message   VARCHAR(1024) NULL COMMENT '执行失败原因',
    result_json     JSON         NULL COMMENT '执行结果 JSON',
    created_at      DATETIME     NOT NULL COMMENT '入队 UTC',
    started_at      DATETIME     NULL COMMENT '开始执行 UTC',
    finished_at     DATETIME     NULL COMMENT '结束 UTC',
    PRIMARY KEY (id),
    KEY idx_schema_created (instance_name, schema_name, created_at),
    KEY idx_status_created (status, created_at)
) ENGINE=InnoDB COMMENT='库级接入队列：新建库/加表/初始化按操作时间串行，合并为 init connector 轮次执行';

CREATE TABLE IF NOT EXISTS cdc_dataphin_task (
    id                BIGINT        NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    task_name         VARCHAR(256)  NOT NULL COMMENT 'Dataphin 任务名（唯一）',
    task_kind         VARCHAR(32)   NOT NULL COMMENT 'schema_ingestion|schema_evolve|ods_load|dwd_load|dwd_readiness（stg_load 仅存量）',
    src_instance      VARCHAR(64)   NOT NULL COMMENT '源实例',
    src_schema        VARCHAR(128)  NULL COMMENT '源库（实例级任务为空）',
    src_table         VARCHAR(128)  NULL COMMENT '源表（仅 dwd_readiness）',
    table_mode        VARCHAR(8)    NULL COMMENT 'DWD 形态（仅 dwd_readiness）',
    directory         VARCHAR(256)  NOT NULL COMMENT '菜单树目录',
    template_name     VARCHAR(64)   NOT NULL COMMENT '离线计算模板名',
    schedule_template VARCHAR(64)   NOT NULL COMMENT '调度模板名（后台固化 cron）',
    params_json       JSON          NULL COMMENT '模板参数（bizdate/bizhour 后台固化）',
    upstream_json     JSON          NULL COMMENT '上游任务名列表（同周期依赖）',
    status            VARCHAR(16)   NOT NULL DEFAULT 'pending' COMMENT 'pending|running|succeeded|failed|cancelled',
    ops_status        VARCHAR(16)   NULL COMMENT 'Dataphin 运维 published|paused|unpublished',
    ops_synced_at     DATETIME      NULL COMMENT '最近一次从 Dataphin 刷新运维状态 UTC',
    file_id           BIGINT        NULL COMMENT 'Dataphin FileId',
    node_id           VARCHAR(64)   NULL COMMENT 'Dataphin NodeId',
    submit_id         BIGINT        NULL COMMENT '待发布记录 Id',
    error_message     VARCHAR(1024) NULL COMMENT '执行失败原因',
    operator          VARCHAR(64)   NOT NULL DEFAULT '' COMMENT '操作人登录用户名',
    created_at        DATETIME      NOT NULL COMMENT '入队 UTC',
    updated_at        DATETIME      NOT NULL COMMENT '更新 UTC',
    finished_at       DATETIME      NULL COMMENT '结束 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_task_name (task_name),
    KEY idx_schema_status (src_instance, src_schema, status),
    KEY idx_status_created (status, created_at)
) ENGINE=InnoDB COMMENT='Dataphin 任务队列：新增库/新增 DWD 表入队，后台创建-提交-发布';

CREATE TABLE IF NOT EXISTS cdc_alert (
    id              BIGINT        NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    source          VARCHAR(64)   NOT NULL COMMENT '告警来源',
    level           VARCHAR(16)   NOT NULL COMMENT '告警级别',
    title           VARCHAR(512)  NOT NULL COMMENT '告警标题',
    message         MEDIUMTEXT    NOT NULL COMMENT '告警详细内容',
    extra_json      JSON          NULL COMMENT '业务附加字段',
    delivery_status VARCHAR(16)   NOT NULL DEFAULT 'pending' COMMENT 'pending|sent|skipped|failed',
    delivery_error  VARCHAR(1024) NULL COMMENT '跳过或推送失败原因',
    created_at      DATETIME      NOT NULL COMMENT '告警产生时间 UTC',
    delivered_at    DATETIME      NULL COMMENT '飞书推送成功时间 UTC',
    PRIMARY KEY (id),
    KEY idx_created (created_at),
    KEY idx_level_created (level, created_at),
    KEY idx_delivery_created (delivery_status, created_at)
) ENGINE=InnoDB COMMENT='CDC 告警记录及飞书投递状态';

CREATE TABLE IF NOT EXISTS cdc_audit_log (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    action          VARCHAR(64)  NOT NULL COMMENT '审计操作类型',
    target          VARCHAR(256) NOT NULL COMMENT '操作目标',
    operator        VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '登录 username；后台任务为 system',
    detail_json     JSON         NULL COMMENT '审计操作详情 JSON',
    created_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    PRIMARY KEY (id),
    KEY idx_created (created_at),
    KEY idx_operator (operator)
) ENGINE=InnoDB COMMENT='CDC 操作审计日志';

-- 源连接器 binlog 停滞自愈状态：位点长时间不推进时只重启一次，无效则告警。
-- 与 cdc_binlog_offset_history 配合判定；源端须配 heartbeat.interval.ms。
CREATE TABLE IF NOT EXISTS cdc_source_stall_guard (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    connector_name  VARCHAR(256) NOT NULL COMMENT '源连接器名',
    instance_name   VARCHAR(64)  NOT NULL COMMENT '源实例',
    schema_name     VARCHAR(128) NULL COMMENT '源库；实例共享 source 为空',
    binlog_file     VARCHAR(256) NULL COMMENT '最近观测到的 binlog 文件',
    binlog_pos      BIGINT       NULL COMMENT '最近观测到的 binlog 位点',
    stall_since     DATETIME     NULL COMMENT '本轮停滞起点 UTC',
    recovered_at    DATETIME     NULL COMMENT '首次观测到恢复推进 UTC',
    restart_count   INT          NOT NULL DEFAULT 0 COMMENT '本轮停滞周期内已自动重启次数',
    last_restart_at DATETIME     NULL COMMENT '最近一次自动重启 UTC',
    next_restart_at DATETIME     NULL COMMENT '重启后观察窗截止时刻，窗内不动作',
    alerted_stage   VARCHAR(32)  NULL COMMENT '已推送阶段：cap/purged 仅推一次',
    updated_at      DATETIME     NOT NULL COMMENT 'UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_connector_name (connector_name)
) ENGINE=InnoDB COMMENT='源连接器 binlog 停滞自愈：重启次数与重启后观察窗';


-- Source schema metadata (runtime cutover is coordinated separately).
CREATE TABLE IF NOT EXISTS cdc_schema_history (
    id                  BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '自增物理主键；标识历史记录，不表示源事件顺序',
    event_id            VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '事件唯一业务键；保留期内幂等，沿用现有生成算法及迁移值',
    instance_name       VARCHAR(64) NOT NULL COMMENT '源实例名称',
    database_name       VARCHAR(128) NOT NULL COMMENT '源数据库名称',
    table_name          VARCHAR(128) NOT NULL COMMENT '源表名称',
    event_ts            DATETIME(3) NOT NULL COMMENT '原始顶层 ts_ms 对应事件时间，UTC',
    ddl_type            VARCHAR(32) NOT NULL COMMENT 'CREATE/ALTER/DROP 等源事件类型',
    ddl_sql             MEDIUMTEXT NULL COMMENT '源 DDL 原文；审计及策略判断，不直接回放',
    table_comment       TEXT NULL COMMENT '源事件对应的表注释',
    primary_keys        JSON NULL COMMENT '源事件对应的主键列名数组',
    columns_json        JSON NULL COMMENT 'DDL 后完整源列快照；保留原 columns[] 属性',
    source_file         VARCHAR(256) NULL COMMENT '源事件 binlog 文件名；供来源排序与追踪',
    source_pos          BIGINT NULL COMMENT '源事件 binlog 文件内位置',
    schema_evolved      TINYINT NOT NULL DEFAULT 0 COMMENT '0=待处理/失败；1=直接应用、覆盖或明确策略跳过，详见 note',
    schema_evolved_at   DATETIME(3) NULL COMMENT '事件处理/覆盖时间，UTC；不等于原 DDL 物理执行时间',
    schema_evolve_note  JSON NULL COMMENT '最近结果/错误、applied_version/attempted_version 及必要 DDL Job 审计引用',
    comment_synced      TINYINT NOT NULL DEFAULT 0 COMMENT '0=待处理/失败；1=按快照完成注释处理或明确无需处理',
    comment_synced_at   DATETIME(3) NULL COMMENT '注释处理/覆盖完成时间，UTC；未完成时为 NULL',
    comment_sync_note   JSON NULL COMMENT '最近注释结果/错误及必要归因',
    ingested_at         DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '首次入库时间，UTC；按保存期限清理，不关联处理状态',
    PRIMARY KEY (id),
    UNIQUE KEY uk_csh_event (event_id),
    KEY idx_csh_table_time (instance_name, database_name, table_name, event_ts),
    KEY idx_csh_pending (instance_name, database_name, schema_evolved, event_ts),
    KEY idx_csh_ingested (ingested_at)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='源 Schema 事件及状态审计；按表读取最新快照演进，历史按时间清理';

CREATE TABLE IF NOT EXISTS cdc_schema_latest (
    id                  BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '自增物理主键；标识当前源 Schema 记录，不表示版本',
    instance_name       VARCHAR(64) NOT NULL COMMENT '源实例名称；源表业务唯一键组成字段',
    database_name       VARCHAR(128) NOT NULL COMMENT '源数据库名称；源表业务唯一键组成字段',
    table_name          VARCHAR(128) NOT NULL COMMENT '源表名称；源表业务唯一键组成字段',
    version             BIGINT NOT NULL DEFAULT 1 COMMENT '当前有效源快照的本地版本；接受新快照递增，重复采集及接入状态变化不递增',
    event_ts            DATETIME(3) NOT NULL COMMENT '当前源快照对应事件时间，UTC',
    table_comment       TEXT NULL COMMENT '当前源表注释',
    primary_keys        JSON NULL COMMENT '当前源主键列名数组',
    columns_json        JSON NOT NULL COMMENT '当前有效完整源列快照；查询不依赖 history',
    source_file         VARCHAR(256) NULL COMMENT '当前源快照 binlog 文件名；用于来源排序及历史覆盖判定',
    source_pos          BIGINT NULL COMMENT '当前源快照 binlog 文件内位置',
    updated_at          DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '接受当前源快照的更新时间，UTC；演进不修改',
    PRIMARY KEY (id),
    UNIQUE KEY uk_csl_table (instance_name, database_name, table_name)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='当前有效完整源 Schema 及版本；仅由采集更新，不保存目标演进状态';

-- StarHub 海外接入控制面表
CREATE TABLE IF NOT EXISTS hub_s3_source (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    name            VARCHAR(64)  NOT NULL COMMENT 'S3 源唯一名称',
    region          VARCHAR(64)  NOT NULL COMMENT 'Bucket 所在 AWS 区域',
    bucket          VARCHAR(128) NOT NULL COMMENT 'S3 Bucket 名称',
    auth_mode       VARCHAR(16)  NOT NULL DEFAULT 'iam_role' COMMENT 'iam_role|access_key',
    role_arn        VARCHAR(256) NULL COMMENT 'IAM Role ARN',
    access_key_id   VARCHAR(128) NULL COMMENT 'Access Key ID',
    secret_access_key VARCHAR(1024) NULL COMMENT 'Fernet 密文，API 不回传',
    expected_bucket_owner VARCHAR(32) NULL COMMENT '期望 Bucket Owner 账号',
    kms_key_arn     VARCHAR(256) NULL COMMENT 'KMS Key ARN',
    is_default_landing TINYINT   NOT NULL DEFAULT 0 COMMENT '是否默认本区 Landing：1=是，0=否',
    created_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '创建人登录用户名',
    updated_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '更新人登录用户名',
    created_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    deleted_at      DATETIME     NULL COMMENT '软删除 UTC；NULL=有效',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_s3_source_name (name)
) ENGINE=InnoDB COMMENT='已登记 S3 源';

CREATE TABLE IF NOT EXISTS hub_jdbc_source (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    name            VARCHAR(64)  NOT NULL COMMENT '兼容旧名称，等于 region',
    region          VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '源数据中心 region，同一 Manager 唯一',
    engine          VARCHAR(16)  NOT NULL DEFAULT 'starrocks' COMMENT '引擎，一期固定 starrocks',
    host            VARCHAR(256) NOT NULL DEFAULT '' COMMENT 'StarRocks 主机',
    port            INT          NOT NULL DEFAULT 9030 COMMENT 'StarRocks 端口',
    instance_name   VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '兼容旧 JDBC 实例名',
    database_name   VARCHAR(128) NOT NULL COMMENT '公共数仓库名',
    db_user         VARCHAR(128) NOT NULL COMMENT '连接用户名',
    db_password     VARCHAR(1024) NOT NULL COMMENT 'Fernet 密文，API 不回传',
    created_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '创建人登录用户名',
    updated_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '更新人登录用户名',
    created_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    deleted_at      DATETIME     NULL COMMENT '软删除 UTC；NULL=有效',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_jdbc_source_name (name),
    UNIQUE KEY uk_hub_jdbc_source_region (region)
) ENGINE=InnoDB COMMENT='各数据中心 StarRocks 公共数仓';

CREATE TABLE IF NOT EXISTS hub_sql_engine (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    engine_type     VARCHAR(32)  NOT NULL DEFAULT 'databricks_warehouse' COMMENT '引擎类型，一期仅 databricks_warehouse',
    workspace_url   VARCHAR(512) NOT NULL DEFAULT '' COMMENT 'Databricks Workspace URL',
    warehouse_id    VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'SQL Warehouse ID',
    token           VARCHAR(2048) NULL COMMENT 'Fernet 密文，API 不回传',
    updated_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '更新人登录用户名',
    updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    PRIMARY KEY (id)
) ENGINE=InnoDB COMMENT='湖仓引擎';

CREATE TABLE IF NOT EXISTS hub_job (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    job_id          VARCHAR(256) NOT NULL COMMENT '任务业务键；CDC 为 instance.schema',
    job_name        VARCHAR(256) NOT NULL COMMENT '任务显示名，S3/JDBC/API 等于 ODS 表名',
    ingest_type     VARCHAR(16)  NOT NULL COMMENT 'cdc|jdbc|api',
    source_type     VARCHAR(16)  NULL COMMENT 'api|crawler',
    lifecycle       VARCHAR(32)  NOT NULL DEFAULT 'pending_approval' COMMENT 'pending_approval|rejected|enabled|disabled',
    enabled         TINYINT      NOT NULL DEFAULT 0 COMMENT '是否启用：1=启用，0=停用',
    release_status  VARCHAR(32)  NOT NULL DEFAULT 'pending_publish' COMMENT '任务聚合发布状态',
    release_error_code VARCHAR(64) NULL COMMENT '最近一次发布错误码',
    release_error_message VARCHAR(2048) NULL COMMENT '最近一次发布错误信息',
    actual_enabled  TINYINT      NOT NULL DEFAULT 0 COMMENT 'Airflow 聚合实际启用状态',
    airflow_ready   TINYINT      NOT NULL DEFAULT 0 COMMENT '关联必需 DAG 是否都已被 Airflow 识别',
    last_release_task_id BIGINT  NULL COMMENT '最近一次异步发布任务 ID',
    last_release_requested_at DATETIME NULL COMMENT '最近一次发布请求时间 UTC',
    last_released_at DATETIME    NULL COMMENT '最近一次发布成功时间 UTC',
    last_synced_at  DATETIME     NULL COMMENT '最近一次状态同步时间 UTC',
    source_ref      VARCHAR(128) NOT NULL DEFAULT '' COMMENT '数据源引用：实例名或源名',
    s3_source       VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '已登记 S3 源名称',
    create_lake     TINYINT      NOT NULL DEFAULT 1 COMMENT '是否入湖：1=入湖，0=仅落地',
    schema_name     VARCHAR(128) NULL COMMENT '源库或解析得到的 schema',
    table_name      VARCHAR(128) NULL COMMENT '源表或解析得到的表',
    landing_json    JSON         NULL COMMENT '落地路径与格式',
    schedule_json   JSON         NULL COMMENT '调度频率、运行时间与重试',
    ods_target_json JSON         NULL COMMENT '湖仓目标 catalog/schema/table',
    extract_json    JSON         NULL COMMENT 'JDBC 抽取配置',
    producer_json   JSON         NULL COMMENT 'API/Crawler 路径维度',
    payload_json    JSON         NULL COMMENT '提交时原始请求体',
    classify_deferred TINYINT    NOT NULL DEFAULT 0 COMMENT '是否延后标注：1=是，0=否',
    created_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '创建人登录用户名',
    updated_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '更新人登录用户名',
    created_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    deleted_at      DATETIME     NULL COMMENT '软删除 UTC；NULL=有效',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_job_job_id (job_id),
    KEY idx_hub_job_release_status (release_status, updated_at),
    KEY idx_hub_job_last_release_task (last_release_task_id)
) ENGINE=InnoDB COMMENT='统一接入任务';

CREATE TABLE IF NOT EXISTS hub_job_schema_latest (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    job_id          VARCHAR(256) NOT NULL COMMENT '所属接入任务 job_id',
    version         BIGINT       NOT NULL DEFAULT 1 COMMENT '已注册 Schema 版本',
    columns_json    JSON         NOT NULL COMMENT '已注册列定义',
    registered_at   DATETIME     NOT NULL COMMENT '注册时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_job_schema_latest_job (job_id)
) ENGINE=InnoDB COMMENT='S3/JDBC/API 已注册 Schema';

CREATE TABLE IF NOT EXISTS hub_job_schema_history (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    job_id          VARCHAR(256) NOT NULL COMMENT '所属接入任务 job_id',
    version         BIGINT       NOT NULL COMMENT 'Schema 版本',
    columns_json    JSON         NOT NULL COMMENT '该版本列定义',
    registered_at   DATETIME     NOT NULL COMMENT '注册时间 UTC',
    PRIMARY KEY (id),
    KEY idx_hub_job_schema_history_job (job_id, registered_at)
) ENGINE=InnoDB COMMENT='S3/JDBC/API Schema 历史';

CREATE TABLE IF NOT EXISTS hub_dag (
    id                  BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    dag_id              VARCHAR(256) NOT NULL COMMENT 'Airflow DAG id',
    job_id              VARCHAR(256) NOT NULL DEFAULT '' COMMENT '兼容旧登记逻辑的任务业务键',
    ingest_type         VARCHAR(16)  NOT NULL DEFAULT '' COMMENT 'cdc|jdbc|api',
    run_kind            VARCHAR(32)  NOT NULL COMMENT 'schema_load|binlog_load|ods_load',
    template_name       VARCHAR(64)  NOT NULL DEFAULT '' COMMENT 'DAG 模板名',
    template_version    VARCHAR(64)  NOT NULL DEFAULT '' COMMENT 'DAG 模板版本',
    dag_scope           VARCHAR(16)  NOT NULL DEFAULT 'job' COMMENT 'job|shared',
    ods_table           VARCHAR(256) NULL COMMENT '对应 ODS 表名',
    subtitle            VARCHAR(256) NULL COMMENT '运行列表副文',
    paused              TINYINT      NOT NULL DEFAULT 0 COMMENT '兼容旧逻辑：1=暂停，0=运行',
    schedule_json       JSON         NULL COMMENT '兼容旧逻辑的调度配置',
    config_bucket       VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'MWAA DAG 配置 Bucket',
    config_current_key  VARCHAR(1024) NOT NULL DEFAULT '' COMMENT '当前配置对象 key',
    config_version      BIGINT       NOT NULL DEFAULT 0 COMMENT '配置版本号',
    config_etag         VARCHAR(128) NULL COMMENT '当前配置对象 ETag',
    config_sha256       VARCHAR(64)  NULL COMMENT '当前配置 SHA256',
    desired_schedule_json JSON       NULL COMMENT '期望调度配置',
    actual_schedule_json  JSON       NULL COMMENT 'Airflow 实际调度配置',
    desired_paused      TINYINT      NOT NULL DEFAULT 0 COMMENT '期望暂停状态',
    actual_paused       TINYINT      NULL COMMENT 'Airflow 实际暂停状态',
    publish_status      VARCHAR(32)  NOT NULL DEFAULT 'pending' COMMENT 'DAG 发布状态',
    airflow_seen        TINYINT      NOT NULL DEFAULT 0 COMMENT 'Airflow 是否已识别到该 DAG',
    last_seen_at        DATETIME     NULL COMMENT '最近一次在 Airflow 中可见时间 UTC',
    last_publish_task_id BIGINT      NULL COMMENT '最近一次处理该 DAG 的异步任务 ID',
    last_published_at   DATETIME     NULL COMMENT '最近一次配置写入成功时间 UTC',
    last_parsed_at      DATETIME     NULL COMMENT '最近一次解析确认时间 UTC',
    last_synced_at      DATETIME     NULL COMMENT '最近一次状态同步时间 UTC',
    last_error_code     VARCHAR(64)  NULL COMMENT '最近一次错误码',
    last_error_message  VARCHAR(2048) NULL COMMENT '最近一次错误信息',
    created_by          VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '创建人',
    updated_by          VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '更新人',
    created_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_dag_dag_id (dag_id),
    KEY idx_hub_dag_job (job_id),
    KEY idx_hub_dag_publish_status (publish_status, updated_at),
    KEY idx_hub_dag_run_kind (run_kind, ingest_type),
    KEY idx_hub_dag_last_publish_task (last_publish_task_id),
    KEY idx_hub_dag_airflow_seen (airflow_seen, updated_at)
) ENGINE=InnoDB COMMENT='Airflow DAG 实体与发布状态';

CREATE TABLE IF NOT EXISTS hub_job_dag (
    id                  BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    job_id              VARCHAR(256) NOT NULL COMMENT '任务业务键',
    dag_id              VARCHAR(256) NOT NULL COMMENT 'DAG 业务键',
    relation_type       VARCHAR(16)  NOT NULL DEFAULT 'primary' COMMENT 'primary|shared',
    required_for_enable TINYINT      NOT NULL DEFAULT 1 COMMENT '是否为任务启用必需 DAG',
    created_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_job_dag_job_dag (job_id, dag_id),
    KEY idx_hub_job_dag_job (job_id),
    KEY idx_hub_job_dag_dag (dag_id),
    KEY idx_hub_job_dag_required (job_id, required_for_enable)
) ENGINE=InnoDB COMMENT='任务与 DAG 多对多关系';

CREATE TABLE IF NOT EXISTS hub_release_task (
    id                  BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    task_type           VARCHAR(32)  NOT NULL COMMENT 'publish_job|enable_job|disable_job|update_schedule|sync_job|reconcile_dag',
    resource_type       VARCHAR(16)  NOT NULL COMMENT 'job|dag',
    job_id              VARCHAR(256) NULL COMMENT '关联任务',
    dag_id              VARCHAR(256) NULL COMMENT '关联 DAG',
    trace_id            VARCHAR(64)  NOT NULL COMMENT '链路 ID',
    request_id          VARCHAR(64)  NOT NULL COMMENT '请求 ID',
    approval_id         BIGINT       NULL COMMENT '审批单 ID',
    operator            VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '触发人',
    dedupe_key          VARCHAR(128) NULL COMMENT '幂等去重键',
    payload_json        JSON         NULL COMMENT '任务载荷',
    audit_context_json  JSON         NULL COMMENT '审批和请求身份上下文，不含凭据',
    status              VARCHAR(16)  NOT NULL DEFAULT 'pending' COMMENT 'pending|running|retry_wait|succeeded|failed|cancelled',
    attempt_count       INT          NOT NULL DEFAULT 0 COMMENT '已尝试次数',
    max_attempts        INT          NOT NULL DEFAULT 10 COMMENT '最大重试次数',
    priority            INT          NOT NULL DEFAULT 100 COMMENT '优先级',
    next_run_at         DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '下次可执行时间 UTC',
    lease_owner         VARCHAR(128) NULL COMMENT 'worker 标识',
    lease_expires_at    DATETIME     NULL COMMENT '租约过期时间 UTC',
    started_at          DATETIME     NULL COMMENT '开始执行时间 UTC',
    finished_at         DATETIME     NULL COMMENT '完成时间 UTC',
    error_code          VARCHAR(64)  NULL COMMENT '错误码',
    error_message       VARCHAR(2048) NULL COMMENT '错误信息',
    result_json         JSON         NULL COMMENT '结果摘要',
    created_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_release_task_dedupe (dedupe_key),
    KEY idx_hub_release_task_status_next (status, next_run_at, priority),
    KEY idx_hub_release_task_job (job_id, created_at),
    KEY idx_hub_release_task_dag (dag_id, created_at),
    KEY idx_hub_release_task_trace (trace_id, created_at),
    KEY idx_hub_release_task_lease (status, lease_expires_at)
) ENGINE=InnoDB COMMENT='异步发布与同步任务队列';

CREATE TABLE IF NOT EXISTS hub_dag_publish_log (
    id                  BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    dag_id              VARCHAR(256) NOT NULL COMMENT 'DAG ID',
    publish_version     BIGINT       NOT NULL COMMENT '发布版本号',
    attempt_no          INT          NOT NULL DEFAULT 1 COMMENT '同版本重试次数',
    action              VARCHAR(32)  NOT NULL COMMENT 'publish|pause|resume|reconcile|delete_config',
    trace_id            VARCHAR(64)  NOT NULL COMMENT '链路 ID',
    request_id          VARCHAR(64)  NOT NULL COMMENT '请求 ID',
    release_task_id     BIGINT       NULL COMMENT '异步任务 ID',
    approval_id         BIGINT       NULL COMMENT '审批单 ID',
    operator            VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '操作人',
    config_bucket       VARCHAR(128) NOT NULL DEFAULT '' COMMENT '配置 Bucket',
    config_key          VARCHAR(1024) NOT NULL DEFAULT '' COMMENT '配置 Key',
    config_etag         VARCHAR(128) NULL COMMENT '对象 ETag',
    config_sha256       VARCHAR(64)  NULL COMMENT '配置摘要',
    status              VARCHAR(32)  NOT NULL COMMENT 'prepared|uploaded|parse_confirmed|success|failed|rolled_back',
    error_code          VARCHAR(64)  NULL COMMENT '错误码',
    error_message       VARCHAR(2048) NULL COMMENT '错误信息',
    detail_json         JSON         NULL COMMENT '发布详情',
    created_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_dag_publish_ver_attempt (dag_id, publish_version, attempt_no),
    KEY idx_hub_dag_publish_release_task (release_task_id),
    KEY idx_hub_dag_publish_trace (trace_id, created_at),
    KEY idx_hub_dag_publish_log_status (status, created_at)
) ENGINE=InnoDB COMMENT='DAG 配置发布历史';

CREATE TABLE IF NOT EXISTS hub_api_audit_log (
    id                  BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    trace_id            VARCHAR(64)  NOT NULL COMMENT '链路 ID',
    request_id          VARCHAR(64)  NOT NULL COMMENT '请求 ID',
    parent_request_id   VARCHAR(64)  NULL COMMENT '父请求 ID',
    datacenter          VARCHAR(32)  NOT NULL DEFAULT '' COMMENT '数据中心',
    environment         VARCHAR(32)  NOT NULL DEFAULT '' COMMENT '环境',
    operator            VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '执行人',
    operator_role       VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '角色',
    caller_type         VARCHAR(32)  NOT NULL DEFAULT 'user' COMMENT 'user|approval|scheduler|system|service',
    source_ip           VARCHAR(64)  NULL COMMENT '来源 IP',
    http_method         VARCHAR(16)  NOT NULL COMMENT 'HTTP 方法',
    path                VARCHAR(512) NOT NULL COMMENT '请求路径',
    operation_type      VARCHAR(128) NOT NULL COMMENT '操作类型',
    resource_type       VARCHAR(64)  NULL COMMENT '资源类型',
    resource_key        VARCHAR(256) NULL COMMENT '资源键',
    job_id              VARCHAR(256) NULL COMMENT '任务业务键',
    approval_id         BIGINT       NULL COMMENT '审批单 ID',
    requester           VARCHAR(64)  NULL COMMENT '原申请人',
    reviewer            VARCHAR(64)  NULL COMMENT '审批人',
    request_summary_json JSON        NULL COMMENT '请求摘要',
    response_status     INT          NOT NULL COMMENT '响应状态码',
    result              VARCHAR(16)  NOT NULL COMMENT 'success|failed|accepted|rejected|partial',
    error_code          VARCHAR(64)  NULL COMMENT '错误码',
    error_message       VARCHAR(1024) NULL COMMENT '错误信息',
    duration_ms         INT          NOT NULL DEFAULT 0 COMMENT '耗时毫秒',
    created_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_api_audit_request_id (request_id),
    KEY idx_hub_api_audit_trace (trace_id, created_at),
    KEY idx_hub_api_audit_operator (operator, created_at),
    KEY idx_hub_api_audit_job (job_id, created_at),
    KEY idx_hub_api_audit_path (path(191), created_at),
    KEY idx_hub_api_audit_created (created_at)
) ENGINE=InnoDB COMMENT='平台入口 API 审计';

CREATE TABLE IF NOT EXISTS hub_component_call_log (
    id                  BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    trace_id            VARCHAR(64)  NOT NULL COMMENT '链路 ID',
    request_id          VARCHAR(64)  NOT NULL COMMENT '请求 ID',
    parent_request_id   VARCHAR(64)  NULL COMMENT '父请求 ID',
    release_task_id     BIGINT       NULL COMMENT '异步任务 ID',
    component_type      VARCHAR(32)  NOT NULL COMMENT 'airflow|s3|databricks|kafka_connect|jdbc',
    component_instance  VARCHAR(128) NOT NULL DEFAULT '' COMMENT '组件实例/环境名',
    action              VARCHAR(64)  NOT NULL COMMENT '调用动作',
    target              VARCHAR(512) NOT NULL COMMENT '调用目标',
    job_id              VARCHAR(256) NULL COMMENT '任务业务键',
    dag_id              VARCHAR(256) NULL COMMENT 'DAG ID',
    run_id              VARCHAR(256) NULL COMMENT '运行 ID',
    task_id             VARCHAR(256) NULL COMMENT '任务 ID',
    success             TINYINT      NOT NULL DEFAULT 0 COMMENT '是否成功',
    retry_count         INT          NOT NULL DEFAULT 0 COMMENT '已重试次数',
    duration_ms         INT          NOT NULL DEFAULT 0 COMMENT '耗时毫秒',
    status_code         VARCHAR(32)  NULL COMMENT '组件状态码',
    error_code          VARCHAR(64)  NULL COMMENT '错误码',
    error_message       VARCHAR(1024) NULL COMMENT '错误信息',
    external_request_id VARCHAR(256) NULL COMMENT '外部请求 ID',
    request_summary_json JSON        NULL COMMENT '请求摘要',
    response_summary_json JSON       NULL COMMENT '响应摘要',
    component_detail_json JSON       NULL COMMENT '组件专属详情',
    created_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    PRIMARY KEY (id),
    KEY idx_hub_component_trace (trace_id, created_at),
    KEY idx_hub_component_request (request_id, created_at),
    KEY idx_hub_component_release_task (release_task_id),
    KEY idx_hub_component_type (component_type, created_at),
    KEY idx_hub_component_job (job_id, created_at),
    KEY idx_hub_component_dag (dag_id, created_at),
    KEY idx_hub_component_external_req (external_request_id)
) ENGINE=InnoDB COMMENT='外部组件调用审计';

CREATE TABLE IF NOT EXISTS hub_done_observation (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    job_id          VARCHAR(256) NOT NULL COMMENT '所属接入任务 job_id',
    kind            VARCHAR(16)  NOT NULL DEFAULT 'data' COMMENT 'data|schema',
    ingest_type     VARCHAR(16)  NOT NULL DEFAULT '' COMMENT 'cdc|jdbc|api',
    instance_name   VARCHAR(64)  NULL COMMENT 'CDC 实例名',
    schema_name     VARCHAR(128) NULL COMMENT '库名',
    table_name      VARCHAR(128) NOT NULL DEFAULT '' COMMENT '表名；Schema 目录可空串',
    partition_key   VARCHAR(16)  NOT NULL COMMENT '分区键，CDC 为小时键',
    status          VARCHAR(32)  NOT NULL DEFAULT 'waiting' COMMENT 'valid|empty_valid|waiting|missing|invalid|not_applicable',
    bucket          VARCHAR(128) NULL COMMENT '观测 Bucket',
    object_key      VARCHAR(1024) NULL COMMENT 'done.json 对象键',
    revision        INT          NULL COMMENT 'done.json revision',
    file_count      INT          NULL COMMENT '分区文件数',
    total_bytes     BIGINT       NULL COMMENT '分区总字节',
    completed_at    DATETIME     NULL COMMENT 'done 完成时间 UTC',
    timezone        VARCHAR(64)  NULL COMMENT 'done.json 时区',
    etag            VARCHAR(128) NULL COMMENT '对象 ETag',
    message         VARCHAR(1024) NULL COMMENT '观测说明',
    dag_id          VARCHAR(256) NULL COMMENT '关联 DAG id',
    run_id          VARCHAR(256) NULL COMMENT '关联 run id',
    observed_at     DATETIME     NOT NULL COMMENT '观测时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_done_obs (job_id, kind, partition_key, table_name),
    KEY idx_hub_done_partition (partition_key, kind)
) ENGINE=InnoDB COMMENT='S3 done 观测';

CREATE TABLE IF NOT EXISTS hub_load_record (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    job_id          VARCHAR(256) NOT NULL COMMENT '所属接入任务 job_id',
    ingest_type     VARCHAR(16)  NOT NULL COMMENT 'jdbc|api',
    ods_table       VARCHAR(256) NOT NULL DEFAULT '' COMMENT 'ODS 表名',
    layer           VARCHAR(16)  NOT NULL DEFAULT 'ods' COMMENT 'ods',
    partition_key   VARCHAR(16)  NOT NULL COMMENT 'yyyyMMddHH|yyyyMMdd|yyyyMM',
    status          VARCHAR(16)  NOT NULL COMMENT 'ok|failed|skipped',
    rows_hint       BIGINT       NULL COMMENT '成功加载行数；失败/跳过为空',
    dag_id          VARCHAR(256) NULL COMMENT '对应 DAG id',
    run_id          VARCHAR(256) NULL COMMENT '对应 DagRun id',
    loaded_at       DATETIME     NOT NULL COMMENT '加载完成时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_load_record_job_layer_part (job_id, layer, partition_key),
    KEY idx_hub_load_record_part (partition_key, ingest_type)
) ENGINE=InnoDB COMMENT='湖仓同步 / 二三方采集 ODS 加载记录';
