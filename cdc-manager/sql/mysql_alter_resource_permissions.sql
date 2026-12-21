-- 仅手工执行；CREATE 定义与 mysql_schema.sql 对齐，但不会修改已有表；升级后仍须人工核对完整结构。
-- Resource-level RBAC and configurable approvals (2026-09-18)
USE lute_cdc_metadata;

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

SET @permission_role_length := (
    SELECT CHARACTER_MAXIMUM_LENGTH
    FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'cdc_role_permission'
      AND COLUMN_NAME = 'role'
    LIMIT 1
);
SET @permission_role_ddl := IF(
    COALESCE(@permission_role_length, 0) < 64,
    'ALTER TABLE cdc_role_permission MODIFY COLUMN role VARCHAR(64) NOT NULL COMMENT ''role key''',
    'SELECT 1'
);
PREPARE permission_role_stmt FROM @permission_role_ddl;
EXECUTE permission_role_stmt;
DEALLOCATE PREPARE permission_role_stmt;

-- MySQL 5.7/8.0 compatible idempotent column migration.
SET @has_resource_key := (
    SELECT COUNT(*)
    FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'cdc_approval_request'
      AND COLUMN_NAME = 'resource_key'
);
SET @resource_key_ddl := IF(
    @has_resource_key = 0,
    'ALTER TABLE cdc_approval_request ADD COLUMN resource_key VARCHAR(128) NULL AFTER operation',
    'SELECT 1'
);
PREPARE resource_key_stmt FROM @resource_key_ddl;
EXECUTE resource_key_stmt;
DEALLOCATE PREPARE resource_key_stmt;
