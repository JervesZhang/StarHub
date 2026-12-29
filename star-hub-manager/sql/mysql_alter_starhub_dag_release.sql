-- StarHub DAG 发布体系升级：DAG 实体、任务关系、异步发布任务、发布历史与统一审计。
-- 仅手工执行。执行前备份。部分 ALTER 在列/索引已存在时需人工跳过或拆分执行。
USE starhub_metadata;

ALTER TABLE hub_job
    ADD COLUMN release_status VARCHAR(32) NOT NULL DEFAULT 'pending_publish' COMMENT '任务聚合发布状态' AFTER enabled,
    ADD COLUMN release_error_code VARCHAR(64) NULL COMMENT '最近一次发布错误码' AFTER release_status,
    ADD COLUMN release_error_message VARCHAR(2048) NULL COMMENT '最近一次发布错误信息' AFTER release_error_code,
    ADD COLUMN actual_enabled TINYINT NOT NULL DEFAULT 0 COMMENT 'Airflow 聚合实际启用状态' AFTER release_error_message,
    ADD COLUMN airflow_ready TINYINT NOT NULL DEFAULT 0 COMMENT '关联必需 DAG 是否都已被 Airflow 识别' AFTER actual_enabled,
    ADD COLUMN last_release_task_id BIGINT NULL COMMENT '最近一次异步发布任务 ID' AFTER airflow_ready,
    ADD COLUMN last_release_requested_at DATETIME NULL COMMENT '最近一次发布请求时间 UTC' AFTER last_release_task_id,
    ADD COLUMN last_released_at DATETIME NULL COMMENT '最近一次发布成功时间 UTC' AFTER last_release_requested_at,
    ADD COLUMN last_synced_at DATETIME NULL COMMENT '最近一次状态同步时间 UTC' AFTER last_released_at,
    ADD KEY idx_hub_job_release_status (release_status, updated_at),
    ADD KEY idx_hub_job_last_release_task (last_release_task_id);

ALTER TABLE hub_dag
    MODIFY COLUMN job_id VARCHAR(256) NOT NULL DEFAULT '' COMMENT '兼容旧登记逻辑的任务业务键',
    ADD COLUMN ingest_type VARCHAR(16) NOT NULL DEFAULT '' COMMENT 'cdc|jdbc|api' AFTER job_id,
    ADD COLUMN template_name VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'DAG 模板名' AFTER run_kind,
    ADD COLUMN template_version VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'DAG 模板版本' AFTER template_name,
    ADD COLUMN dag_scope VARCHAR(16) NOT NULL DEFAULT 'job' COMMENT 'job|shared' AFTER template_version,
    ADD COLUMN config_bucket VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'MWAA DAG 配置 Bucket' AFTER schedule_json,
    ADD COLUMN config_current_key VARCHAR(1024) NOT NULL DEFAULT '' COMMENT '当前配置对象 key' AFTER config_bucket,
    ADD COLUMN config_version BIGINT NOT NULL DEFAULT 0 COMMENT '配置版本号' AFTER config_current_key,
    ADD COLUMN config_etag VARCHAR(128) NULL COMMENT '当前配置对象 ETag' AFTER config_version,
    ADD COLUMN config_sha256 VARCHAR(64) NULL COMMENT '当前配置 SHA256' AFTER config_etag,
    ADD COLUMN desired_schedule_json JSON NULL COMMENT '期望调度配置' AFTER config_sha256,
    ADD COLUMN actual_schedule_json JSON NULL COMMENT 'Airflow 实际调度配置' AFTER desired_schedule_json,
    ADD COLUMN desired_paused TINYINT NOT NULL DEFAULT 0 COMMENT '期望暂停状态' AFTER actual_schedule_json,
    ADD COLUMN actual_paused TINYINT NULL COMMENT 'Airflow 实际暂停状态' AFTER desired_paused,
    ADD COLUMN publish_status VARCHAR(32) NOT NULL DEFAULT 'pending' COMMENT 'DAG 发布状态' AFTER actual_paused,
    ADD COLUMN airflow_seen TINYINT NOT NULL DEFAULT 0 COMMENT 'Airflow 是否已识别到该 DAG' AFTER publish_status,
    ADD COLUMN last_seen_at DATETIME NULL COMMENT '最近一次在 Airflow 中可见时间 UTC' AFTER airflow_seen,
    ADD COLUMN last_publish_task_id BIGINT NULL COMMENT '最近一次处理该 DAG 的异步任务 ID' AFTER last_seen_at,
    ADD COLUMN last_published_at DATETIME NULL COMMENT '最近一次配置写入成功时间 UTC' AFTER last_publish_task_id,
    ADD COLUMN last_parsed_at DATETIME NULL COMMENT '最近一次解析确认时间 UTC' AFTER last_published_at,
    ADD COLUMN last_synced_at DATETIME NULL COMMENT '最近一次状态同步时间 UTC' AFTER last_parsed_at,
    ADD COLUMN last_error_code VARCHAR(64) NULL COMMENT '最近一次错误码' AFTER last_synced_at,
    ADD COLUMN last_error_message VARCHAR(2048) NULL COMMENT '最近一次错误信息' AFTER last_error_code,
    ADD COLUMN created_by VARCHAR(64) NOT NULL DEFAULT '' COMMENT '创建人' AFTER last_error_message,
    ADD COLUMN updated_by VARCHAR(64) NOT NULL DEFAULT '' COMMENT '更新人' AFTER created_by,
    ADD KEY idx_hub_dag_publish_status (publish_status, updated_at),
    ADD KEY idx_hub_dag_run_kind (run_kind, ingest_type),
    ADD KEY idx_hub_dag_last_publish_task (last_publish_task_id),
    ADD KEY idx_hub_dag_airflow_seen (airflow_seen, updated_at);

CREATE TABLE IF NOT EXISTS hub_job_dag (
    id                  BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    job_id              VARCHAR(256) NOT NULL COMMENT '任务业务键',
    dag_id              VARCHAR(256) NOT NULL COMMENT 'DAG 业务键',
    relation_type       VARCHAR(16)  NOT NULL DEFAULT 'primary' COMMENT 'primary|shared',
    required_for_enable TINYINT      NOT NULL DEFAULT 1 COMMENT '是否为任务启用必需 DAG',
    created_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_job_dag_job_dag (job_id, dag_id),
    KEY idx_hub_job_dag_job (job_id),
    KEY idx_hub_job_dag_dag (dag_id),
    KEY idx_hub_job_dag_required (job_id, required_for_enable)
) ENGINE=InnoDB COMMENT='任务与 DAG 多对多关系';

CREATE TABLE IF NOT EXISTS hub_release_task (
    id                  BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    task_type           VARCHAR(32)  NOT NULL COMMENT 'publish_job|enable_job|disable_job|update_schedule|sync_job|reconcile_dag',
    resource_type       VARCHAR(16)  NOT NULL COMMENT 'job|dag',
    job_id              VARCHAR(256) NULL COMMENT '关联任务',
    dag_id              VARCHAR(256) NULL COMMENT '关联 DAG',
    trace_id            VARCHAR(64)  NOT NULL COMMENT '链路 ID',
    request_id          VARCHAR(64)  NOT NULL COMMENT '请求 ID',
    approval_id         BIGINT       NULL COMMENT '审批单 ID',
    operator            VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '触发人',
    dedupe_key          VARCHAR(128) NULL COMMENT '幂等去重键',
    payload_json        JSON         NULL COMMENT '任务载荷',
    audit_context_json  JSON         NULL COMMENT '审批和请求身份上下文，不含凭据',
    status              VARCHAR(16)  NOT NULL DEFAULT 'pending' COMMENT 'pending|running|retry_wait|succeeded|failed|cancelled',
    attempt_count       INT          NOT NULL DEFAULT 0 COMMENT '已尝试次数',
    max_attempts        INT          NOT NULL DEFAULT 10 COMMENT '最大重试次数',
    priority            INT          NOT NULL DEFAULT 100 COMMENT '优先级',
    next_run_at         DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '下次可执行时间 UTC',
    lease_owner         VARCHAR(128) NULL COMMENT 'worker 标识',
    lease_expires_at    DATETIME     NULL COMMENT '租约过期时间 UTC',
    started_at          DATETIME     NULL COMMENT '开始执行时间 UTC',
    finished_at         DATETIME     NULL COMMENT '完成时间 UTC',
    error_code          VARCHAR(64)  NULL COMMENT '错误码',
    error_message       VARCHAR(2048) NULL COMMENT '错误信息',
    result_json         JSON         NULL COMMENT '结果摘要',
    created_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_release_task_dedupe (dedupe_key),
    KEY idx_hub_release_task_status_next (status, next_run_at, priority),
    KEY idx_hub_release_task_job (job_id, created_at),
    KEY idx_hub_release_task_dag (dag_id, created_at),
    KEY idx_hub_release_task_trace (trace_id, created_at),
    KEY idx_hub_release_task_lease (status, lease_expires_at)
) ENGINE=InnoDB COMMENT='异步发布与同步任务队列';

CREATE TABLE IF NOT EXISTS hub_dag_publish_log (
    id                  BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    dag_id              VARCHAR(256) NOT NULL COMMENT 'DAG ID',
    publish_version     BIGINT       NOT NULL COMMENT '发布版本号',
    attempt_no          INT          NOT NULL DEFAULT 1 COMMENT '同版本重试次数',
    action              VARCHAR(32)  NOT NULL COMMENT 'publish|pause|resume|reconcile|delete_config',
    trace_id            VARCHAR(64)  NOT NULL COMMENT '链路 ID',
    request_id          VARCHAR(64)  NOT NULL COMMENT '请求 ID',
    release_task_id     BIGINT       NULL COMMENT '异步任务 ID',
    approval_id         BIGINT       NULL COMMENT '审批单 ID',
    operator            VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '操作人',
    config_bucket       VARCHAR(128) NOT NULL DEFAULT '' COMMENT '配置 Bucket',
    config_key          VARCHAR(1024) NOT NULL DEFAULT '' COMMENT '配置 Key',
    config_etag         VARCHAR(128) NULL COMMENT '对象 ETag',
    config_sha256       VARCHAR(64)  NULL COMMENT '配置摘要',
    status              VARCHAR(32)  NOT NULL COMMENT 'prepared|uploaded|parse_confirmed|success|failed|rolled_back',
    error_code          VARCHAR(64)  NULL COMMENT '错误码',
    error_message       VARCHAR(2048) NULL COMMENT '错误信息',
    detail_json         JSON         NULL COMMENT '发布详情',
    created_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_dag_publish_ver_attempt (dag_id, publish_version, attempt_no),
    KEY idx_hub_dag_publish_release_task (release_task_id),
    KEY idx_hub_dag_publish_trace (trace_id, created_at),
    KEY idx_hub_dag_publish_log_status (status, created_at)
) ENGINE=InnoDB COMMENT='DAG 配置发布历史';

CREATE TABLE IF NOT EXISTS hub_api_audit_log (
    id                  BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    trace_id            VARCHAR(64)  NOT NULL COMMENT '链路 ID',
    request_id          VARCHAR(64)  NOT NULL COMMENT '请求 ID',
    parent_request_id   VARCHAR(64)  NULL COMMENT '父请求 ID',
    datacenter          VARCHAR(32)  NOT NULL DEFAULT '' COMMENT '数据中心',
    environment         VARCHAR(32)  NOT NULL DEFAULT '' COMMENT '环境',
    operator            VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '执行人',
    operator_role       VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '角色',
    caller_type         VARCHAR(32)  NOT NULL DEFAULT 'user' COMMENT 'user|approval|scheduler|system|service',
    source_ip           VARCHAR(64)  NULL COMMENT '来源 IP',
    http_method         VARCHAR(16)  NOT NULL COMMENT 'HTTP 方法',
    path                VARCHAR(512) NOT NULL COMMENT '请求路径',
    operation_type      VARCHAR(128) NOT NULL COMMENT '操作类型',
    resource_type       VARCHAR(64)  NULL COMMENT '资源类型',
    resource_key        VARCHAR(256) NULL COMMENT '资源键',
    job_id              VARCHAR(256) NULL COMMENT '任务业务键',
    approval_id         BIGINT       NULL COMMENT '审批单 ID',
    requester           VARCHAR(64)  NULL COMMENT '原申请人',
    reviewer            VARCHAR(64)  NULL COMMENT '审批人',
    request_summary_json JSON        NULL COMMENT '请求摘要',
    response_status     INT          NOT NULL COMMENT '响应状态码',
    result              VARCHAR(16)  NOT NULL COMMENT 'success|failed|accepted|rejected|partial',
    error_code          VARCHAR(64)  NULL COMMENT '错误码',
    error_message       VARCHAR(1024) NULL COMMENT '错误信息',
    duration_ms         INT          NOT NULL DEFAULT 0 COMMENT '耗时毫秒',
    created_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_api_audit_request_id (request_id),
    KEY idx_hub_api_audit_trace (trace_id, created_at),
    KEY idx_hub_api_audit_operator (operator, created_at),
    KEY idx_hub_api_audit_job (job_id, created_at),
    KEY idx_hub_api_audit_path (path(191), created_at),
    KEY idx_hub_api_audit_created (created_at)
) ENGINE=InnoDB COMMENT='平台入口 API 审计';

CREATE TABLE IF NOT EXISTS hub_component_call_log (
    id                  BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    trace_id            VARCHAR(64)  NOT NULL COMMENT '链路 ID',
    request_id          VARCHAR(64)  NOT NULL COMMENT '请求 ID',
    parent_request_id   VARCHAR(64)  NULL COMMENT '父请求 ID',
    release_task_id     BIGINT       NULL COMMENT '异步任务 ID',
    component_type      VARCHAR(32)  NOT NULL COMMENT 'airflow|s3|databricks|kafka_connect|jdbc',
    component_instance  VARCHAR(128) NOT NULL DEFAULT '' COMMENT '组件实例/环境名',
    action              VARCHAR(64)  NOT NULL COMMENT '调用动作',
    target              VARCHAR(512) NOT NULL COMMENT '调用目标',
    job_id              VARCHAR(256) NULL COMMENT '任务业务键',
    dag_id              VARCHAR(256) NULL COMMENT 'DAG ID',
    run_id              VARCHAR(256) NULL COMMENT '运行 ID',
    task_id             VARCHAR(256) NULL COMMENT '任务 ID',
    success             TINYINT      NOT NULL DEFAULT 0 COMMENT '是否成功',
    retry_count         INT          NOT NULL DEFAULT 0 COMMENT '已重试次数',
    duration_ms         INT          NOT NULL DEFAULT 0 COMMENT '耗时毫秒',
    status_code         VARCHAR(32)  NULL COMMENT '组件状态码',
    error_code          VARCHAR(64)  NULL COMMENT '错误码',
    error_message       VARCHAR(1024) NULL COMMENT '错误信息',
    external_request_id VARCHAR(256) NULL COMMENT '外部请求 ID',
    request_summary_json JSON        NULL COMMENT '请求摘要',
    response_summary_json JSON       NULL COMMENT '响应摘要',
    component_detail_json JSON       NULL COMMENT '组件专属详情',
    created_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    PRIMARY KEY (id),
    KEY idx_hub_component_trace (trace_id, created_at),
    KEY idx_hub_component_request (request_id, created_at),
    KEY idx_hub_component_release_task (release_task_id),
    KEY idx_hub_component_type (component_type, created_at),
    KEY idx_hub_component_job (job_id, created_at),
    KEY idx_hub_component_dag (dag_id, created_at),
    KEY idx_hub_component_external_req (external_request_id)
) ENGINE=InnoDB COMMENT='外部组件调用审计';

INSERT INTO hub_job_dag (job_id, dag_id, relation_type, required_for_enable, created_at, updated_at)
SELECT job_id, dag_id, 'primary', 1, created_at, updated_at
FROM hub_dag
WHERE job_id <> ''
ON DUPLICATE KEY UPDATE updated_at = VALUES(updated_at);

UPDATE hub_dag d
LEFT JOIN hub_job j ON j.job_id = d.job_id
SET d.ingest_type = COALESCE(NULLIF(d.ingest_type, ''), j.ingest_type, ''),
    d.template_name = CASE
        WHEN d.template_name <> '' THEN d.template_name
        WHEN COALESCE(j.ingest_type, d.ingest_type) = 'cdc' AND d.run_kind = 'schema_load' THEN 'cdc_schema_load'
        WHEN COALESCE(j.ingest_type, d.ingest_type) = 'cdc' AND d.run_kind = 'binlog_load' THEN 'cdc_binlog_load'
        WHEN COALESCE(j.ingest_type, d.ingest_type) = 'cdc' AND d.run_kind = 'ods_load' THEN 'cdc_ods_load'
        WHEN COALESCE(j.ingest_type, d.ingest_type) = 'jdbc' AND d.run_kind = 'ods_load' THEN 'jdbc_ods_load'
        WHEN COALESCE(j.ingest_type, d.ingest_type) = 'api' AND d.run_kind = 'ods_load' THEN 'collect_ods_load'
        ELSE d.template_name
    END,
    d.template_version = CASE WHEN d.template_version = '' THEN 'v1' ELSE d.template_version END,
    d.desired_paused = d.paused,
    d.desired_schedule_json = d.schedule_json,
    d.publish_status = CASE WHEN d.publish_status = 'pending' THEN 'pending' ELSE d.publish_status END;

-- Backfill ALL schemas referencing an instance-wide schema DAG, not only its legacy owner.
INSERT INTO hub_job_dag (job_id, dag_id, relation_type, required_for_enable, created_at, updated_at)
SELECT j.job_id, d.dag_id, 'shared', 1, j.created_at, j.updated_at
FROM hub_job j
JOIN hub_dag d ON d.dag_id = CONCAT(j.source_ref, '.schema') AND d.run_kind = 'schema_load'
WHERE j.ingest_type = 'cdc' AND j.deleted_at IS NULL
ON DUPLICATE KEY UPDATE relation_type = 'shared', required_for_enable = 1;

UPDATE hub_dag SET dag_scope = 'shared' WHERE ingest_type = 'cdc' AND run_kind = 'schema_load';
