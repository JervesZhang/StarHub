-- 可选：cdc-manager 就绪副本（StarRocks PK 表，INSERT 即 Upsert）。
-- 控制面事实来源仍是 MySQL lute_cdc_metadata。指标与 MySQL cdc_partition_readiness 对齐：
--   partition_dt/hr、quiet_window_sec、stg_row_count/ods_row_count 均由 MySQL 写入后同步。
-- STG/ODS 行数来自 cdc_load_record.rows_hint，不 COUNT 仓内表。落地宽限为 hour_end + quiet_window_sec，不 List OSS。
-- DATETIME 会话按 UTC 写入；biz_hour_key 为 PARTITION_TIMEZONE 日历小时。

CREATE TABLE IF NOT EXISTS ingestion_cdc.ods_cdc_partition_readiness (
    src_instance            VARCHAR(64)   NOT NULL,
    src_schema              VARCHAR(128)  NOT NULL,
    src_table               VARCHAR(128)  NOT NULL,
    biz_hour_key            VARCHAR(10)   NOT NULL COMMENT 'PARTITION_TIMEZONE yyyyMMddHH',
    partition_dt            DATE          NOT NULL,
    partition_hr            VARCHAR(2)    NOT NULL,
    consumer_progressed     TINYINT       NOT NULL DEFAULT '0',
    group_stable            TINYINT       NOT NULL DEFAULT '0',
    watermark_passed        TINYINT       NOT NULL DEFAULT '0',
    connector_healthy       TINYINT       NOT NULL DEFAULT '0' COMMENT 'Signal0',
    last_oss_modified_ts    DATETIME      NULL,
    oss_object_count        INT           NULL,
    quiet_window_passed     TINYINT       NOT NULL DEFAULT '0',
    quiet_window_sec        INT           NOT NULL DEFAULT '300',
    landing_ready           TINYINT       NOT NULL DEFAULT '0',
    landing_ready_at        DATETIME      NULL,
    last_stg_ingest_ts      DATETIME      NULL COMMENT '存量字段；闸门不再依赖 STG 加载',
    last_ods_ingest_ts      DATETIME      NULL,
    ods_consumed            TINYINT       NOT NULL DEFAULT '0',
    stg_row_count           BIGINT        NULL,
    ods_row_count           BIGINT        NULL,
    is_ready                TINYINT       NOT NULL DEFAULT '0',
    ready_at                DATETIME      NULL,
    check_ts                DATETIME      NOT NULL,
    check_count             INT           NOT NULL DEFAULT '1',
    notes                   STRING        NULL
)
PRIMARY KEY(src_instance, src_schema, src_table, biz_hour_key)
DISTRIBUTED BY HASH(src_instance, src_schema, src_table) BUCKETS 8
PROPERTIES ("replication_num" = "3");
