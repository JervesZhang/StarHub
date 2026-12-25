-- 已有库升级：SSO（飞书/钉钉扫码）关联 ERP 邮箱与 memberCode。新环境直接跑 mysql_schema.sql。
USE lute_cdc_metadata;

SET @cdc_user_email := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'cdc_user'
      AND COLUMN_NAME = 'email'
);
SET @cdc_user_email_sql := IF(
    @cdc_user_email = 0,
    'ALTER TABLE cdc_user ADD COLUMN email VARCHAR(256) NULL COMMENT ''ERP 邮箱'' AFTER display_name',
    'SELECT 1'
);
PREPARE cdc_user_email_stmt FROM @cdc_user_email_sql;
EXECUTE cdc_user_email_stmt;
DEALLOCATE PREPARE cdc_user_email_stmt;

SET @cdc_user_member := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'cdc_user'
      AND COLUMN_NAME = 'member_code'
);
SET @cdc_user_member_sql := IF(
    @cdc_user_member = 0,
    'ALTER TABLE cdc_user ADD COLUMN member_code VARCHAR(128) NULL COMMENT ''ERP memberCode'' AFTER email',
    'SELECT 1'
);
PREPARE cdc_user_member_stmt FROM @cdc_user_member_sql;
EXECUTE cdc_user_member_stmt;
DEALLOCATE PREPARE cdc_user_member_stmt;

SET @cdc_user_email_uk := (
    SELECT COUNT(*) FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'cdc_user'
      AND INDEX_NAME = 'uk_cdc_user_email'
);
SET @cdc_user_email_uk_sql := IF(
    @cdc_user_email_uk = 0,
    'ALTER TABLE cdc_user ADD UNIQUE INDEX uk_cdc_user_email (email)',
    'SELECT 1'
);
PREPARE cdc_user_email_uk_stmt FROM @cdc_user_email_uk_sql;
EXECUTE cdc_user_email_uk_stmt;
DEALLOCATE PREPARE cdc_user_email_uk_stmt;

SET @cdc_user_member_uk := (
    SELECT COUNT(*) FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'cdc_user'
      AND INDEX_NAME = 'uk_cdc_user_member_code'
);
SET @cdc_user_member_uk_sql := IF(
    @cdc_user_member_uk = 0,
    'ALTER TABLE cdc_user ADD UNIQUE INDEX uk_cdc_user_member_code (member_code)',
    'SELECT 1'
);
PREPARE cdc_user_member_uk_stmt FROM @cdc_user_member_uk_sql;
EXECUTE cdc_user_member_uk_stmt;
DEALLOCATE PREPARE cdc_user_member_uk_stmt;
