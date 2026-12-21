-- 已有库：新增实例级 Schema Change 小时就绪表（schema_ingestion 闸门）。
-- CREATE TABLE IF NOT EXISTS 可重复执行。
USE lute_cdc_metadata;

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
