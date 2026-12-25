-- 仅手工执行；CREATE 定义与 mysql_schema.sql 对齐，但不会修改已有表；升级后仍须人工核对完整结构。
-- STG/ODS 加载记录表（已有库升级）
USE lute_cdc_metadata;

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
