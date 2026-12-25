-- 仅手工执行；CREATE 定义与 mysql_schema.sql 对齐，但不会修改已有表；升级后仍须人工核对完整结构。
-- 已有库升级：操作人 / 登录用户。新环境直接跑 mysql_schema.sql。
USE lute_cdc_metadata;

ALTER TABLE cdc_instance
    ADD COLUMN created_by VARCHAR(64) NOT NULL DEFAULT '' COMMENT '登录用户' AFTER extra_json,
    ADD COLUMN updated_by VARCHAR(64) NOT NULL DEFAULT '' AFTER created_by;

ALTER TABLE cdc_schema
    ADD COLUMN created_by VARCHAR(64) NOT NULL DEFAULT '' AFTER enabled,
    ADD COLUMN updated_by VARCHAR(64) NOT NULL DEFAULT '' AFTER created_by;

ALTER TABLE cdc_audit_log
    ADD COLUMN operator VARCHAR(64) NOT NULL DEFAULT '' COMMENT '登录 username；后台任务为 system' AFTER target,
    ADD KEY idx_operator (operator);

CREATE TABLE IF NOT EXISTS cdc_user (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    username        VARCHAR(64)  NOT NULL COMMENT '用户登录名',
    password_hash   VARCHAR(256) NOT NULL COMMENT '登录密码哈希',
    display_name    VARCHAR(128) NOT NULL COMMENT '用户显示名称',
    email           VARCHAR(256) NULL COMMENT 'ERP 邮箱',
    member_code     VARCHAR(128) NULL COMMENT 'ERP memberCode',
    role            VARCHAR(64)  NOT NULL DEFAULT 'user' COMMENT 'role key',
    enabled         TINYINT      NOT NULL DEFAULT 1 COMMENT '是否启用：1=启用，0=禁用',
    created_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_cdc_user_username (username),
    UNIQUE KEY uk_cdc_user_email (email),
    UNIQUE KEY uk_cdc_user_member_code (member_code)
) ENGINE=InnoDB COMMENT='CDC 系统用户及 ERP 身份关联';
