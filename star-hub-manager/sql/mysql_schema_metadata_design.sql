-- CDC Schema metadata: source snapshots and per-layer evolution state proposal.
-- Design only: not wired into application initialization, runtime scripts or live databases.
-- Baseline: MySQL 8.0, InnoDB DYNAMIC, innodb_page_size >= 16384.
-- Every table retains an auto-increment id, business unique keys and nonempty column/table comments.
-- All DATETIME(3) values are UTC; every application/task connection must set UTC.
-- latest stores only the current source snapshot and version; ingestion owns its writes.
-- ODS(binlog) state is stored in cdc_table; each warehouse mode owns its state in cdc_dwd_table.
-- Both configuration tables add the same five fields; no separate column registry or state table.
-- Same-source evolution runs sequentially: binlog -> publish cdc_table -> enabled warehouse modes.
-- Removal/rejoin preserves successful state; target rebuild/database switching/key changes are not permitted.
-- Physical warehouse DDL/load and readiness retain their existing responsibilities.
-- Run once after verifying the existing schema; this is not an idempotent deployment script.
USE lute_cdc_metadata;
SET SESSION time_zone = '+00:00';

-- 1. Source events and ODS(binlog) audit; time-only cleanup, no snapshot references.
CREATE TABLE cdc_schema_history (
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
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
  COMMENT='源 Schema 事件及状态审计；按表读取最新快照演进，历史按时间清理';

-- 2. Current source snapshot only: no evolved fields or target column list.
CREATE TABLE cdc_schema_latest (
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
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
  COMMENT='当前有效完整源 Schema 及版本；仅由采集更新，不保存目标演进状态';

-- 3. Existing source-table configuration owns ODS(binlog) successful state.
-- Keep its existing auto-increment id, unique source key and configuration fields.
-- Select enabled rows whose evolved_version is less than latest.version.
-- Publish all five successful-state fields with captured history audit in one MySQL transaction.
ALTER TABLE cdc_table
    ADD COLUMN evolved_version BIGINT NOT NULL DEFAULT 0
        COMMENT 'ODS(binlog) 最近完整成功处理的 latest.version；0=尚未成功，移除及再加入保留' AFTER enabled,
    ADD COLUMN evolved_table_comment TEXT NULL
        COMMENT 'ODS(binlog) 成功版本使用的源表注释；未成功为NULL，无注释为空字符串' AFTER evolved_version,
    ADD COLUMN evolved_primary_keys JSON NULL
        COMMENT 'ODS(binlog) 成功版本使用的源主键数组；未成功为NULL，无主键为空数组，不代表目标主键' AFTER evolved_table_comment,
    ADD COLUMN evolved_columns_json JSON NULL
        COMMENT 'ODS(binlog) 成功版本使用的完整源列快照；未成功为NULL，不是目标实际列' AFTER evolved_primary_keys,
    ADD COLUMN target_columns_json JSON NULL
        COMMENT 'ODS(binlog) 成功版本已核验的实际目标业务列；按目标顺序排列，未成功为NULL' AFTER evolved_columns_json;

-- 4. Existing source-and-mode configuration owns its warehouse ODS successful state.
-- The prior evolved_schema_version name was only a draft and is not added by this design.
-- Select enabled modes whose evolved_version is less than cdc_table.evolved_version, every round.
-- Warehouse failures do not roll back binlog success; last_evolved_at remains an audit time only.
ALTER TABLE cdc_dwd_table
    ADD COLUMN evolved_version BIGINT NOT NULL DEFAULT 0
        COMMENT '本数仓模式最近完整成功消费的 cdc_table.evolved_version；0=尚未成功，移除及再加入保留' AFTER last_evolved_at,
    ADD COLUMN evolved_table_comment TEXT NULL
        COMMENT '本模式成功版本消费的源表注释；来自binlog成功源快照，未成功为NULL，无注释为空字符串' AFTER evolved_version,
    ADD COLUMN evolved_primary_keys JSON NULL
        COMMENT '本模式成功版本消费的源主键数组；未成功为NULL，无主键为空数组，不是模式配置pk_columns' AFTER evolved_table_comment,
    ADD COLUMN evolved_columns_json JSON NULL
        COMMENT '本模式成功版本消费的完整源列快照；来自binlog成功源快照，未成功为NULL' AFTER evolved_primary_keys,
    ADD COLUMN target_columns_json JSON NULL
        COMMENT '本模式成功版本已核验的实际目标业务列；按目标顺序排列，未成功为NULL，不代表binlog目标列' AFTER evolved_columns_json;
