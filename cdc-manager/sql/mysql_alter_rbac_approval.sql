-- 仅手工执行；CREATE 定义与 mysql_schema.sql 对齐，但不会修改已有表；升级后仍须人工核对完整结构。
-- RBAC roles and operation approval queue.
USE lute_cdc_metadata;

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

CREATE TABLE IF NOT EXISTS cdc_approval_request (
    id                     BIGINT        NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    status                 VARCHAR(16)   NOT NULL DEFAULT 'pending' COMMENT 'pending|executing|approved|rejected|failed',
    operation              VARCHAR(128)  NOT NULL COMMENT '待审批操作标识',
    resource_key           VARCHAR(128)  NULL COMMENT '权限资源标识',
    target                 VARCHAR(512)  NOT NULL DEFAULT '' COMMENT '操作目标',
    requester              VARCHAR(64)   NOT NULL COMMENT '申请人登录用户名',
    requester_display      VARCHAR(128)  NOT NULL DEFAULT '' COMMENT '申请人显示名称',
    reviewer               VARCHAR(64)   NULL COMMENT '审批人登录用户名',
    review_comment         VARCHAR(512)  NULL COMMENT '审批意见',
    request_method         VARCHAR(16)   NOT NULL COMMENT '原始请求 HTTP 方法',
    request_path           VARCHAR(512)  NOT NULL COMMENT '原始请求路径',
    query_string           TEXT          NULL COMMENT '原始请求查询字符串',
    request_body_encrypted MEDIUMTEXT    NULL COMMENT 'Fernet encrypted original JSON body',
    fingerprint            VARCHAR(64)   NOT NULL COMMENT '请求指纹，用于识别重复申请',
    pending_key             VARCHAR(64)   NULL COMMENT 'fingerprint while status=pending/executing',
    result_json            JSON          NULL COMMENT '执行结果 JSON',
    error_message          VARCHAR(2048) NULL COMMENT '执行失败原因',
    requested_at           DATETIME      NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '申请时间 UTC',
    reviewed_at            DATETIME      NULL COMMENT '审批时间 UTC',
    execution_token        VARCHAR(64)   NULL COMMENT '审批执行租约令牌，防止过期执行者回写',
    execution_heartbeat_at DATETIME      NULL COMMENT '审批执行租约最近续期时间 UTC',
    executed_at            DATETIME      NULL COMMENT '操作执行时间 UTC',
    PRIMARY KEY (id),
    KEY idx_approval_status_requested (status, requested_at),
    KEY idx_approval_requester_requested (requester, requested_at),
    KEY idx_approval_fingerprint (fingerprint),
    UNIQUE KEY uk_approval_pending_key (pending_key)
) ENGINE=InnoDB COMMENT='CDC 操作审批申请及执行记录';

-- Configure at least one administrator explicitly for production.
-- UPDATE cdc_user SET role = 'admin' WHERE username = 'your-admin-user';

-- Existing approval tables: add resource linkage and a nullable unique key that
-- represents requests still pending or executing.
SET @has_approval_resource_key = (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'cdc_approval_request'
      AND COLUMN_NAME = 'resource_key'
);
SET @approval_resource_ddl = IF(
    @has_approval_resource_key = 0,
    'ALTER TABLE cdc_approval_request ADD COLUMN resource_key VARCHAR(128) NULL AFTER operation',
    'SELECT 1'
);
PREPARE approval_resource_stmt FROM @approval_resource_ddl;
EXECUTE approval_resource_stmt;
DEALLOCATE PREPARE approval_resource_stmt;

SET @has_approval_pending_key = (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'cdc_approval_request'
      AND COLUMN_NAME = 'pending_key'
);
SET @approval_pending_ddl = IF(
    @has_approval_pending_key = 0,
    'ALTER TABLE cdc_approval_request ADD COLUMN pending_key VARCHAR(64) NULL COMMENT ''fingerprint while status=pending/executing'' AFTER fingerprint',
    'SELECT 1'
);
PREPARE approval_pending_stmt FROM @approval_pending_ddl;
EXECUTE approval_pending_stmt;
DEALLOCATE PREPARE approval_pending_stmt;

UPDATE cdc_approval_request
SET pending_key = NULL
WHERE status NOT IN ('pending', 'executing') AND pending_key IS NOT NULL;

-- If legacy data contains multiple active rows with the same fingerprint, keep
-- an executing row first (it may already have changed downstream state), then
-- the oldest pending row. Mark all other active duplicates failed.
UPDATE cdc_approval_request duplicate_request
JOIN cdc_approval_request retained_request
  ON retained_request.fingerprint = duplicate_request.fingerprint
 AND retained_request.status IN ('pending', 'executing')
 AND (
      (retained_request.status = 'executing' AND duplicate_request.status = 'pending')
      OR (retained_request.status = duplicate_request.status AND retained_request.id < duplicate_request.id)
 )
SET duplicate_request.status = 'failed',
    duplicate_request.pending_key = NULL,
    duplicate_request.error_message = 'duplicate active request merged during schema migration'
WHERE duplicate_request.status IN ('pending', 'executing');

UPDATE cdc_approval_request
SET pending_key = fingerprint
WHERE status IN ('pending', 'executing');

SET @has_approval_pending_unique = (
    SELECT COUNT(*) FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'cdc_approval_request'
      AND INDEX_NAME = 'uk_approval_pending_key'
      AND NON_UNIQUE = 0
);
SET @approval_pending_unique_ddl = IF(
    @has_approval_pending_unique = 0,
    'CREATE UNIQUE INDEX uk_approval_pending_key ON cdc_approval_request (pending_key)',
    'SELECT 1'
);
PREPARE approval_pending_unique_stmt FROM @approval_pending_unique_ddl;
EXECUTE approval_pending_unique_stmt;
DEALLOCATE PREPARE approval_pending_unique_stmt;

