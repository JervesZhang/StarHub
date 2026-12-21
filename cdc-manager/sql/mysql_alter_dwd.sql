-- 仅手工执行；CREATE 定义与 mysql_schema.sql 对齐，但不会修改已有表；升级后仍须人工核对完整结构。
-- DWD 表配置 + load_record.layer 扩展（已有库升级）
USE lute_cdc_metadata;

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

ALTER TABLE cdc_load_record
    MODIFY COLUMN layer VARCHAR(16) NOT NULL
        COMMENT 'stg|ods|dwd_cur|dwd_chain|dwd_hi|dwd_di|dwd_hf|dwd_df';

ALTER TABLE cdc_load_record
    MODIFY COLUMN clear_mode VARCHAR(32) NOT NULL DEFAULT ''
        COMMENT 'overwrite|insert|skip|exists|upsert';

SET @dwd_pln := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'cdc_dwd_table'
      AND COLUMN_NAME = 'partition_live_number'
);
SET @dwd_pln_sql := IF(
    @dwd_pln = 0,
    'ALTER TABLE cdc_dwd_table ADD COLUMN partition_live_number INT NULL COMMENT ''表达式分区保留个数：hi/hf 默认 720（30 天）；di/df 默认 90（90 天）；cur/chain 为空'' AFTER track_columns',
    'SELECT 1'
);
PREPARE dwd_pln_stmt FROM @dwd_pln_sql;
EXECUTE dwd_pln_stmt;
DEALLOCATE PREPARE dwd_pln_stmt;

SET @dwd_evolved := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'cdc_dwd_table'
      AND COLUMN_NAME = 'last_evolved_at'
);
SET @dwd_evolved_sql := IF(
    @dwd_evolved = 0,
    'ALTER TABLE cdc_dwd_table ADD COLUMN last_evolved_at DATETIME NULL COMMENT ''最近一次 DWD schema evolve 成功时间；NULL=从未 evolve'' AFTER updated_at',
    'SELECT 1'
);
PREPARE dwd_evolved_stmt FROM @dwd_evolved_sql;
EXECUTE dwd_evolved_stmt;
DEALLOCATE PREPARE dwd_evolved_stmt;

SET @dwd_first_hour := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'cdc_dwd_table'
      AND COLUMN_NAME = 'first_hour_key'
);
SET @dwd_first_hour_sql := IF(
    @dwd_first_hour = 0,
    'ALTER TABLE cdc_dwd_table ADD COLUMN first_hour_key VARCHAR(10) NULL COMMENT ''di/df 接入起始或 hf/df/chain/cur 初始化重建小时（yyyyMMddHH，分区时区）；NULL=无起始边界/重建标记'' AFTER partition_live_number',
    'SELECT 1'
);
PREPARE dwd_first_hour_stmt FROM @dwd_first_hour_sql;
EXECUTE dwd_first_hour_stmt;
DEALLOCATE PREPARE dwd_first_hour_stmt;

-- 存量 di/df 表回填接入起始小时：取该表最早 ok/skipped 的 ODS 记录小时。
-- 该 key 已在分区时区，且精确复刻旧版运行时 query_ods_first_hour 的行为：
--   今天接入的表 → 最早记录=今天接入小时；稳态表 → 更早日期 → 模板判定仍从 0 点。
-- 仅回填 first_hour_key IS NULL 的行，可安全重复执行；新增表后续由后端按源表接入时刻初始化。
UPDATE cdc_dwd_table d
LEFT JOIN (
    SELECT src_instance, src_schema, src_table, MIN(biz_hour_key) AS first_hk
    FROM cdc_load_record
    WHERE layer = 'ods' AND status IN ('ok', 'skipped')
    GROUP BY src_instance, src_schema, src_table
) r
  ON r.src_instance = d.src_instance
 AND r.src_schema = d.src_schema
 AND r.src_table = d.src_table
SET d.first_hour_key = r.first_hk
WHERE d.table_mode IN ('di', 'df')
  AND d.deleted_at IS NULL
  AND d.first_hour_key IS NULL
  AND r.first_hk IS NOT NULL;
