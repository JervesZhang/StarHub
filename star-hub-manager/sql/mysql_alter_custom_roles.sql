-- 仅手工执行；CREATE 定义与 mysql_schema.sql 对齐，但不会修改已有表；升级后仍须人工核对完整结构。
-- Add custom role maintenance and per-role resource permissions.
-- Compatible with MySQL 5.7 / 8.0 and safe to run repeatedly.
USE lute_cdc_metadata;

CREATE TABLE IF NOT EXISTS cdc_role (
    id           BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    role_key     VARCHAR(64)  NOT NULL COMMENT '角色唯一业务标识',
    name         VARCHAR(128) NOT NULL COMMENT '角色显示名称',
    description  VARCHAR(512) NOT NULL DEFAULT '' COMMENT '角色描述',
    builtin      TINYINT      NOT NULL DEFAULT 0 COMMENT '是否为内置角色：1=是，0=否',
    created_by   VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '创建人登录用户名',
    updated_by   VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '更新人登录用户名',
    created_at   DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at   DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_cdc_role_role_key (role_key)
) ENGINE=InnoDB COMMENT='CDC 系统角色定义';

-- Bring installations created with role_key as the primary key in line with the
-- table convention: a surrogate auto-increment id primary key and a stable unique role_key.
SET @has_role_id = (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'cdc_role' AND COLUMN_NAME = 'id'
);
SET @role_id_ddl = IF(
    @has_role_id = 0,
    'ALTER TABLE cdc_role ADD COLUMN id BIGINT NOT NULL AUTO_INCREMENT UNIQUE FIRST',
    'SELECT 1'
);
PREPARE role_id_stmt FROM @role_id_ddl;
EXECUTE role_id_stmt;
DEALLOCATE PREPARE role_id_stmt;

SET @has_role_key_unique = (
    SELECT COUNT(*) FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'cdc_role'
      AND COLUMN_NAME = 'role_key'
      AND NON_UNIQUE = 0
      AND INDEX_NAME <> 'PRIMARY'
);
SET @role_key_unique_ddl = IF(
    @has_role_key_unique = 0,
    'ALTER TABLE cdc_role ADD UNIQUE KEY uk_cdc_role_role_key (role_key)',
    'SELECT 1'
);
PREPARE role_key_unique_stmt FROM @role_key_unique_ddl;
EXECUTE role_key_unique_stmt;
DEALLOCATE PREPARE role_key_unique_stmt;

SET @role_primary_column = (
    SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX)
    FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'cdc_role' AND INDEX_NAME = 'PRIMARY'
);
SET @role_primary_ddl = IF(
    COALESCE(@role_primary_column, '') = '',
    'ALTER TABLE cdc_role ADD PRIMARY KEY (id)',
    IF(
        @role_primary_column <> 'id',
        'ALTER TABLE cdc_role DROP PRIMARY KEY, ADD PRIMARY KEY (id)',
        'SELECT 1'
    )
);
PREPARE role_primary_stmt FROM @role_primary_ddl;
EXECUTE role_primary_stmt;
DEALLOCATE PREPARE role_primary_stmt;

SET @role_id_extra = (
    SELECT EXTRA FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'cdc_role' AND COLUMN_NAME = 'id'
    LIMIT 1
);
SET @role_id_auto_ddl = IF(
    COALESCE(@role_id_extra, '') NOT LIKE '%auto_increment%',
    'ALTER TABLE cdc_role MODIFY COLUMN id BIGINT NOT NULL AUTO_INCREMENT',
    'SELECT 1'
);
PREPARE role_id_auto_stmt FROM @role_id_auto_ddl;
EXECUTE role_id_auto_stmt;
DEALLOCATE PREPARE role_id_auto_stmt;

SET @has_user_role = (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'cdc_user' AND COLUMN_NAME = 'role'
);
SET @user_role_length = (
    SELECT CHARACTER_MAXIMUM_LENGTH FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'cdc_user' AND COLUMN_NAME = 'role'
    LIMIT 1
);
SET @ddl = IF(
    @has_user_role = 0,
    'ALTER TABLE cdc_user ADD COLUMN role VARCHAR(64) NOT NULL DEFAULT ''user'' COMMENT ''role key'' AFTER member_code',
    IF(
        COALESCE(@user_role_length, 0) < 64,
        'ALTER TABLE cdc_user MODIFY COLUMN role VARCHAR(64) NOT NULL DEFAULT ''user'' COMMENT ''role key''',
        'SELECT 1'
    )
);
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

CREATE TABLE IF NOT EXISTS cdc_role_permission (
    id                BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    role              VARCHAR(64)  NOT NULL COMMENT 'role key',
    resource_key      VARCHAR(128) NOT NULL COMMENT '权限资源标识',
    visible           TINYINT      NOT NULL DEFAULT 1 COMMENT '资源是否可见：1=可见，0=不可见',
    requires_approval TINYINT      NOT NULL DEFAULT 0 COMMENT '资源变更是否需要审批：1=需要，0=不需要',
    updated_by        VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '更新人登录用户名',
    created_at        DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at        DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_role_permission_resource (role, resource_key),
    KEY idx_role_permission_role (role)
) ENGINE=InnoDB COMMENT='CDC 角色资源权限及审批配置';

SET @permission_role_length = (
    SELECT CHARACTER_MAXIMUM_LENGTH FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'cdc_role_permission' AND COLUMN_NAME = 'role'
    LIMIT 1
);
SET @permission_role_ddl = IF(
    COALESCE(@permission_role_length, 0) < 64,
    'ALTER TABLE cdc_role_permission MODIFY COLUMN role VARCHAR(64) NOT NULL COMMENT ''role key''',
    'SELECT 1'
);
PREPARE permission_role_stmt FROM @permission_role_ddl;
EXECUTE permission_role_stmt;
DEALLOCATE PREPARE permission_role_stmt;

INSERT INTO cdc_role (role_key, name, description, builtin, created_by, updated_by) VALUES
    ('admin', '系统管理员', '拥有全部资源权限，所有操作直接执行', 1, 'system', 'system'),
    ('user', '普通用户', '按资源权限配置访问，变更操作可配置审批', 1, 'system', 'system')
ON DUPLICATE KEY UPDATE builtin = 1;
