-- 已有库：补齐 cdc_partition_readiness 与 StarRocks 副本一致的指标列。
-- 落地判定改为小时结束 + QUIET_WINDOW_SEC，不再 List OSS；STG/ODS 行数来自 cdc_load_record。
-- ADD COLUMN 按 information_schema 判断，可重复执行。
USE lute_cdc_metadata;

SET @ready_schema := DATABASE();

SET @col_partition_dt := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = @ready_schema
      AND TABLE_NAME = 'cdc_partition_readiness'
      AND COLUMN_NAME = 'partition_dt'
);
SET @sql_partition_dt := IF(
    @col_partition_dt = 0,
    'ALTER TABLE cdc_partition_readiness ADD COLUMN partition_dt DATE NULL COMMENT ''PARTITION_TIMEZONE 日历日'' AFTER biz_hour_key',
    'SELECT 1'
);
PREPARE stmt_partition_dt FROM @sql_partition_dt;
EXECUTE stmt_partition_dt;
DEALLOCATE PREPARE stmt_partition_dt;

SET @col_partition_hr := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = @ready_schema
      AND TABLE_NAME = 'cdc_partition_readiness'
      AND COLUMN_NAME = 'partition_hr'
);
SET @sql_partition_hr := IF(
    @col_partition_hr = 0,
    'ALTER TABLE cdc_partition_readiness ADD COLUMN partition_hr VARCHAR(2) NULL COMMENT ''PARTITION_TIMEZONE HH'' AFTER partition_dt',
    'SELECT 1'
);
PREPARE stmt_partition_hr FROM @sql_partition_hr;
EXECUTE stmt_partition_hr;
DEALLOCATE PREPARE stmt_partition_hr;


SET @col_quiet_sec := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = @ready_schema
      AND TABLE_NAME = 'cdc_partition_readiness'
      AND COLUMN_NAME = 'quiet_window_sec'
);
SET @sql_quiet_sec := IF(
    @col_quiet_sec = 0,
    'ALTER TABLE cdc_partition_readiness ADD COLUMN quiet_window_sec INT NOT NULL DEFAULT 300 COMMENT ''小时结束后落地宽限（秒）'' AFTER quiet_window_passed',
    'SELECT 1'
);
PREPARE stmt_quiet_sec FROM @sql_quiet_sec;
EXECUTE stmt_quiet_sec;
DEALLOCATE PREPARE stmt_quiet_sec;

SET @col_stg_rows := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = @ready_schema
      AND TABLE_NAME = 'cdc_partition_readiness'
      AND COLUMN_NAME = 'stg_row_count'
);
SET @sql_stg_rows := IF(
    @col_stg_rows = 0,
    'ALTER TABLE cdc_partition_readiness ADD COLUMN stg_row_count BIGINT NULL COMMENT ''来自 cdc_load_record.rows_hint'' AFTER last_ods_ingest_ts',
    'SELECT 1'
);
PREPARE stmt_stg_rows FROM @sql_stg_rows;
EXECUTE stmt_stg_rows;
DEALLOCATE PREPARE stmt_stg_rows;

SET @col_ods_rows := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = @ready_schema
      AND TABLE_NAME = 'cdc_partition_readiness'
      AND COLUMN_NAME = 'ods_row_count'
);
SET @sql_ods_rows := IF(
    @col_ods_rows = 0,
    'ALTER TABLE cdc_partition_readiness ADD COLUMN ods_row_count BIGINT NULL COMMENT ''来自 cdc_load_record.rows_hint'' AFTER stg_row_count',
    'SELECT 1'
);
PREPARE stmt_ods_rows FROM @sql_ods_rows;
EXECUTE stmt_ods_rows;
DEALLOCATE PREPARE stmt_ods_rows;

UPDATE cdc_partition_readiness
SET partition_dt = STR_TO_DATE(LEFT(biz_hour_key, 8), '%Y%m%d'),
    partition_hr = RIGHT(biz_hour_key, 2)
WHERE partition_dt IS NULL OR partition_hr IS NULL;

ALTER TABLE cdc_partition_readiness
    MODIFY COLUMN partition_dt DATE NOT NULL COMMENT 'PARTITION_TIMEZONE 日历日',
    MODIFY COLUMN partition_hr VARCHAR(2) NOT NULL COMMENT 'PARTITION_TIMEZONE HH';

-- 每轮就绪评估回扫索引：就绪评估已并入采集节拍，每个节拍都回扫 is_ready=0 的历史小时、
-- 以及上一小时 + 未就绪小时的现有行；仅有主键 / layer 前导键时会退化为聚簇索引全表扫
--（表按「表×小时」长期累积，cdc_load_record 还要 × 各 layer）。
-- 已有库升级**必须**执行本脚本，否则每个采集节拍都会全表扫。此处按索引名幂等判断。
SET @idx_unready := (
    SELECT COUNT(*) FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = @ready_schema
      AND TABLE_NAME = 'cdc_partition_readiness'
      AND INDEX_NAME = 'idx_readiness_unready'
);
SET @sql_unready := IF(
    @idx_unready = 0,
    'ALTER TABLE cdc_partition_readiness ADD INDEX idx_readiness_unready (is_ready, biz_hour_key)',
    'SELECT 1'
);
PREPARE stmt_unready FROM @sql_unready;
EXECUTE stmt_unready;
DEALLOCATE PREPARE stmt_unready;

SET @idx_ready_hour := (
    SELECT COUNT(*) FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = @ready_schema
      AND TABLE_NAME = 'cdc_partition_readiness'
      AND INDEX_NAME = 'idx_readiness_hour'
);
SET @sql_ready_hour := IF(
    @idx_ready_hour = 0,
    'ALTER TABLE cdc_partition_readiness ADD INDEX idx_readiness_hour (biz_hour_key)',
    'SELECT 1'
);
PREPARE stmt_ready_hour FROM @sql_ready_hour;
EXECUTE stmt_ready_hour;
DEALLOCATE PREPARE stmt_ready_hour;

SET @idx_load_hour := (
    SELECT COUNT(*) FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = @ready_schema
      AND TABLE_NAME = 'cdc_load_record'
      AND INDEX_NAME = 'idx_load_hour'
);
SET @sql_load_hour := IF(
    @idx_load_hour = 0,
    'ALTER TABLE cdc_load_record ADD INDEX idx_load_hour (biz_hour_key)',
    'SELECT 1'
);
PREPARE stmt_load_hour FROM @sql_load_hour;
EXECUTE stmt_load_hour;
DEALLOCATE PREPARE stmt_load_hour;
