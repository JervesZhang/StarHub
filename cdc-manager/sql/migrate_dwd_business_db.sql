-- ============================================================================
-- DWD 目标库（business_db）迁移：已落地 DWD 表从旧库迁到新库
-- ============================================================================
-- 背景：business_db 由前端写死 ingestion_cdc 改为「下拉可配置、默认库置顶」。
-- 已落地 DWD 表的物理表仍位于旧库（默认 ingestion_cdc），若切换目标库，
-- 需同步完成两件事：
--   1) StarRocks 侧：把物理 DWD 表迁到新库；
--   2) 控制面 MySQL：更新 cdc_dwd_table.business_db。
--
-- 关键结论：
--   * StarRocks 不支持 ALTER TABLE ... RENAME 跨库（RENAME 仅限同库改名）。
--     跨库迁移须 SHOW CREATE TABLE（或 CREATE TABLE ... LIKE）重建 + INSERT 迁数据。
--   * 下游模板（cdc_schema_evolve / cdc_dwd_load / cdc_dwd_readiness）均从
--     cdc_dwd_table.business_db 动态读取目标库，改完元数据后无需改模板。
--   * cdc_load_record 只记 layer=dwd_{mode}，不含库名，无需迁移。
--   * 若目标库仍是默认库 ingestion_cdc，则无需任何迁移（默认值未变）。
--
-- 执行顺序：先 StarRocks（FE），校验数据一致后，再执行控制面 MySQL 更新。
-- DWD 物理表命名：ods_cdc_{src_schema}__{src_table}_{src_instance}_{mode}
--   （mode ∈ cur|chain|hi|di|hf|df）
-- 若库内仍是旧前缀 dwd_，先执行 migrate_dwd_table_prefix.sql 再跨库迁。
-- ============================================================================

-- ════════════════════════════════════════════════════════════════════════════
-- 第一部分：StarRocks FE 执行（物理表迁移）
-- ════════════════════════════════════════════════════════════════════════════

-- 0) 准备目标库
CREATE DATABASE IF NOT EXISTS dw_trade;

-- 1) 列出旧库中待迁 DWD 表
SELECT TABLE_NAME
FROM information_schema.tables
WHERE TABLE_SCHEMA = 'ingestion_cdc'
  AND TABLE_NAME LIKE 'ods_cdc_%'
ORDER BY TABLE_NAME;

-- 2) 每张表迁移（按上一步结果逐表执行；替换 {src_schema}/{table}/{instance}/{mode}）
--    用 LIKE 复制结构（含表达式分区、主键/模型、注释），数据由 INSERT 触发建分区。
CREATE TABLE dw_trade.ods_cdc_{src_schema}__{table}_{instance}_{mode}
LIKE ingestion_cdc.ods_cdc_{src_schema}__{table}_{instance}_{mode};

INSERT INTO dw_trade.ods_cdc_{src_schema}__{table}_{instance}_{mode}
SELECT * FROM ingestion_cdc.ods_cdc_{src_schema}__{table}_{instance}_{mode};

-- 3) 校验（新旧两库行数一致后再删旧表，可先保留观察）
SELECT
  (SELECT COUNT(*) FROM ingestion_cdc.ods_cdc_{src_schema}__{table}_{instance}_{mode}) AS old_rows,
  (SELECT COUNT(*) FROM dw_trade.ods_cdc_{src_schema}__{table}_{instance}_{mode})       AS new_rows;

-- 确认无误后删除旧表（谨慎执行；chain/cur 等有状态表建议迁移后停用 CDC 写入再切换）
-- DROP TABLE ingestion_cdc.ods_cdc_{src_schema}__{table}_{instance}_{mode};

-- ════════════════════════════════════════════════════════════════════════════
-- 第二部分：控制面 MySQL 执行（元数据更新）
-- ════════════════════════════════════════════════════════════════════════════
USE lute_cdc_metadata;

-- 4) 更新 business_db（按需限定 src_instance / src_schema / src_table / table_mode）
--    仅回填 business_db = 旧库且未删除的行，可安全重复执行。
UPDATE cdc_dwd_table
SET business_db = 'dw_trade',
    updated_at  = NOW()
WHERE deleted_at IS NULL
  AND business_db = 'ingestion_cdc';
-- 若只迁某实例/库，追加条件，例如：
--   AND src_instance = 'mysql_a'
--   AND src_schema   = 'bigdata_test';
