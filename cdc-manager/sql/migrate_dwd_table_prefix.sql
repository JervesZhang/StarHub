-- ============================================================================
-- DWD 物理表前缀：dwd_ → ods_cdc_（同库 RENAME）
-- ============================================================================
-- 背景：业务侧 DWD 表前缀从 dwd_ 改为 ods_cdc_，避免与
--   * lute_edw 历史 MySQL 采集 ods_* 表
--   * ingestion_cdc 落地 ODS（ods_{schema}__{table}_{instance}_hi）
-- 重名。库名 / business_db 不变；cdc_dwd_table 不存物理表名，无需改 MySQL。
-- cdc_load_record.layer 仍为 dwd_{mode}，不要改。
--
-- 前提：
--   * 存量表无下游读写（可直接 RENAME，不必建兼容 VIEW）
--   * 暂停该 schema 的 cdc_dwd_load / cdc_schema_evolve
--   * RENAME 与 load / evolve / cdc-manager / 前端同窗口发布
--
-- StarRocks：ALTER TABLE db.old RENAME new_name（仅同库）
-- ============================================================================

-- 1) 列出待改名表（按库）
SELECT TABLE_SCHEMA, TABLE_NAME,
       CONCAT('ods_cdc_', SUBSTRING(TABLE_NAME, 5)) AS new_name
FROM information_schema.tables
WHERE TABLE_TYPE = 'BASE TABLE'
  AND TABLE_NAME REGEXP '^dwd_.+__.+_.+_(cur|chain|hi|di|hf|df)$'
ORDER BY TABLE_SCHEMA, TABLE_NAME;

-- 2) 生成 RENAME 语句（核对后在 FE 执行）
SELECT CONCAT(
         'ALTER TABLE `', TABLE_SCHEMA, '`.`', TABLE_NAME,
         '` RENAME `ods_cdc_', SUBSTRING(TABLE_NAME, 5), '`;'
       ) AS ddl
FROM information_schema.tables
WHERE TABLE_TYPE = 'BASE TABLE'
  AND TABLE_NAME REGEXP '^dwd_.+__.+_.+_(cur|chain|hi|di|hf|df)$'
ORDER BY TABLE_SCHEMA, TABLE_NAME;

-- 3) 逐表示例（替换库名与表名）
-- ALTER TABLE dw_trade.dwd_bigdata_test__orders_mysql_a_cur
-- RENAME ods_cdc_bigdata_test__orders_mysql_a_cur;

-- 4) 校验：旧前缀应为 0；新前缀应等于步骤 1 的行数
SELECT
  SUM(CASE WHEN TABLE_NAME REGEXP '^dwd_.+__.+_.+_(cur|chain|hi|di|hf|df)$' THEN 1 ELSE 0 END) AS old_prefix_cnt,
  SUM(CASE WHEN TABLE_NAME REGEXP '^ods_cdc_.+__.+_.+_(cur|chain|hi|di|hf|df)$' THEN 1 ELSE 0 END) AS new_prefix_cnt
FROM information_schema.tables
WHERE TABLE_TYPE = 'BASE TABLE';
