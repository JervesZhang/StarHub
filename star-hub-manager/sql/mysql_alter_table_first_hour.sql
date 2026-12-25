-- cdc_table 增加接入起始小时（已有库升级，幂等可重复执行）
-- 用途：落地就绪闸门按 first_hour_key 区分「接入前无责任小时」，
--       避免当天新增接入表对上一小时出现 missing / 未落地误告。
-- 语义：NULL = 无边界（存量表按全程负责，保持旧行为）；
--       新接入/重新启用的表由后端按接入时刻（UTC -> PARTITION_TIMEZONE）写入。
USE lute_cdc_metadata;

SET @tbl_first_hour := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'cdc_table'
      AND COLUMN_NAME = 'first_hour_key'
);
SET @tbl_first_hour_sql := IF(
    @tbl_first_hour = 0,
    'ALTER TABLE cdc_table ADD COLUMN first_hour_key VARCHAR(10) NULL COMMENT ''接入起始 biz_hour_key（yyyyMMddHH，分区时区）；NULL=无边界'' AFTER enabled',
    'SELECT 1'
);
PREPARE tbl_first_hour_stmt FROM @tbl_first_hour_sql;
EXECUTE tbl_first_hour_stmt;
DEALLOCATE PREPARE tbl_first_hour_stmt;

-- 可选回填：如需让存量表也有明确边界，按 PARTITION_TIMEZONE 换算 created_at（UTC）回填。
-- 注意把 'Asia/Shanghai' 替换为实际 PARTITION_TIMEZONE；仅回填 first_hour_key IS NULL 且未软删的行。
-- UPDATE cdc_table
-- SET first_hour_key = DATE_FORMAT(
--         CONVERT_TZ(created_at, 'UTC', 'Asia/Shanghai'), '%Y%m%d%H'
--     )
-- WHERE deleted_at IS NULL
--   AND first_hour_key IS NULL;
