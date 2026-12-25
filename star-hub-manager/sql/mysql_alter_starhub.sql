-- 已有 lute_cdc_metadata / starhub_metadata 升级：新增 StarHub 表、角色与 S3 Sink 模板。
-- 执行前备份。CREATE TABLE IF NOT EXISTS 不改已有表。
USE starhub_metadata;

-- StarHub 海外接入控制面表
CREATE TABLE IF NOT EXISTS hub_s3_source (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    name            VARCHAR(64)  NOT NULL COMMENT 'S3 源唯一名称',
    region          VARCHAR(64)  NOT NULL COMMENT 'Bucket 所在 AWS 区域',
    bucket          VARCHAR(128) NOT NULL COMMENT 'S3 Bucket 名称',
    auth_mode       VARCHAR(16)  NOT NULL DEFAULT 'iam_role' COMMENT 'iam_role|access_key',
    role_arn        VARCHAR(256) NULL COMMENT 'IAM Role ARN',
    access_key_id   VARCHAR(128) NULL COMMENT 'Access Key ID',
    secret_access_key VARCHAR(1024) NULL COMMENT 'Fernet 密文，API 不回传',
    expected_bucket_owner VARCHAR(32) NULL COMMENT '期望 Bucket Owner 账号',
    kms_key_arn     VARCHAR(256) NULL COMMENT 'KMS Key ARN',
    is_default_landing TINYINT   NOT NULL DEFAULT 0 COMMENT '是否默认本区 Landing：1=是，0=否',
    created_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '创建人登录用户名',
    updated_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '更新人登录用户名',
    created_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    deleted_at      DATETIME     NULL COMMENT '软删除 UTC；NULL=有效',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_s3_source_name (name)
) ENGINE=InnoDB COMMENT='已登记 S3 源';

CREATE TABLE IF NOT EXISTS hub_jdbc_instance (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    name            VARCHAR(64)  NOT NULL COMMENT 'JDBC 实例唯一名称',
    engine          VARCHAR(16)  NOT NULL COMMENT 'mysql|starrocks',
    host            VARCHAR(256) NOT NULL COMMENT '数据库主机地址',
    port            INT          NOT NULL DEFAULT 3306 COMMENT '数据库端口',
    created_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '创建人登录用户名',
    updated_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '更新人登录用户名',
    created_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    deleted_at      DATETIME     NULL COMMENT '软删除 UTC；NULL=有效',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_jdbc_instance_name (name)
) ENGINE=InnoDB COMMENT='JDBC 实例';

CREATE TABLE IF NOT EXISTS hub_jdbc_source (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    name            VARCHAR(64)  NOT NULL COMMENT 'JDBC 源唯一名称',
    instance_name   VARCHAR(64)  NOT NULL COMMENT '所属 JDBC 实例名称',
    database_name   VARCHAR(128) NOT NULL COMMENT '默认数据库名',
    db_user         VARCHAR(128) NOT NULL COMMENT '连接用户名',
    db_password     VARCHAR(1024) NOT NULL COMMENT 'Fernet 密文，API 不回传',
    created_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '创建人登录用户名',
    updated_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '更新人登录用户名',
    created_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    deleted_at      DATETIME     NULL COMMENT '软删除 UTC；NULL=有效',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_jdbc_source_name (name)
) ENGINE=InnoDB COMMENT='JDBC 源';

CREATE TABLE IF NOT EXISTS hub_sql_engine (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    engine_type     VARCHAR(32)  NOT NULL DEFAULT 'databricks_warehouse' COMMENT '引擎类型，一期仅 databricks_warehouse',
    workspace_url   VARCHAR(512) NOT NULL DEFAULT '' COMMENT 'Databricks Workspace URL',
    warehouse_id    VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'SQL Warehouse ID',
    token           VARCHAR(2048) NULL COMMENT 'Fernet 密文，API 不回传',
    updated_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '更新人登录用户名',
    updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    PRIMARY KEY (id)
) ENGINE=InnoDB COMMENT='湖仓引擎';

CREATE TABLE IF NOT EXISTS hub_job (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    job_id          VARCHAR(256) NOT NULL COMMENT '任务业务键；CDC 为 instance.schema',
    job_name        VARCHAR(256) NOT NULL COMMENT '任务显示名，S3/JDBC/API 等于 ODS 表名',
    ingest_type     VARCHAR(16)  NOT NULL COMMENT 'cdc|s3|jdbc|api',
    source_type     VARCHAR(16)  NULL COMMENT 'api|crawler',
    lifecycle       VARCHAR(32)  NOT NULL DEFAULT 'pending_classify' COMMENT 'pending_classify|pending_approval|enabled|disabled',
    enabled         TINYINT      NOT NULL DEFAULT 0 COMMENT '是否启用：1=启用，0=停用',
    source_ref      VARCHAR(128) NOT NULL DEFAULT '' COMMENT '数据源引用：实例名或源名',
    s3_source       VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '已登记 S3 源名称',
    create_lake     TINYINT      NOT NULL DEFAULT 1 COMMENT '是否入湖：1=入湖，0=仅落地',
    schema_name     VARCHAR(128) NULL COMMENT '源库或解析得到的 schema',
    table_name      VARCHAR(128) NULL COMMENT '源表或解析得到的表',
    landing_json    JSON         NULL COMMENT '落地路径与格式',
    schedule_json   JSON         NULL COMMENT '调度频率、运行时间与重试',
    ods_target_json JSON         NULL COMMENT '湖仓目标 catalog/schema/table',
    extract_json    JSON         NULL COMMENT 'JDBC 抽取配置',
    producer_json   JSON         NULL COMMENT 'API/Crawler 路径维度',
    payload_json    JSON         NULL COMMENT '提交时原始请求体',
    classify_deferred TINYINT    NOT NULL DEFAULT 0 COMMENT '是否延后标注：1=是，0=否',
    created_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '创建人登录用户名',
    updated_by      VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '更新人登录用户名',
    created_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    deleted_at      DATETIME     NULL COMMENT '软删除 UTC；NULL=有效',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_job_job_id (job_id)
) ENGINE=InnoDB COMMENT='统一接入任务';

CREATE TABLE IF NOT EXISTS hub_classify_task (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    task_id         VARCHAR(64)  NOT NULL COMMENT '标注任务业务键',
    job_id          VARCHAR(256) NOT NULL COMMENT '所属接入任务 job_id',
    table_name      VARCHAR(128) NOT NULL COMMENT '标注表名',
    table_level     VARCHAR(8)   NULL COMMENT '表分级 L1-L5',
    columns_json    JSON         NULL COMMENT '字段分级草稿',
    status          VARCHAR(16)  NOT NULL DEFAULT 'pending' COMMENT 'pending|partial|done',
    created_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_classify_task_id (task_id),
    KEY idx_hub_classify_job (job_id)
) ENGINE=InnoDB COMMENT='分级分类标注任务';

CREATE TABLE IF NOT EXISTS hub_job_schema_latest (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    job_id          VARCHAR(256) NOT NULL COMMENT '所属接入任务 job_id',
    version         BIGINT       NOT NULL DEFAULT 1 COMMENT '已注册 Schema 版本',
    columns_json    JSON         NOT NULL COMMENT '已注册列定义',
    registered_at   DATETIME     NOT NULL COMMENT '注册时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_job_schema_latest_job (job_id)
) ENGINE=InnoDB COMMENT='S3/JDBC/API 已注册 Schema';

CREATE TABLE IF NOT EXISTS hub_job_schema_history (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    job_id          VARCHAR(256) NOT NULL COMMENT '所属接入任务 job_id',
    version         BIGINT       NOT NULL COMMENT 'Schema 版本',
    columns_json    JSON         NOT NULL COMMENT '该版本列定义',
    registered_at   DATETIME     NOT NULL COMMENT '注册时间 UTC',
    PRIMARY KEY (id),
    KEY idx_hub_job_schema_history_job (job_id, registered_at)
) ENGINE=InnoDB COMMENT='S3/JDBC/API Schema 历史';

CREATE TABLE IF NOT EXISTS hub_dag (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    dag_id          VARCHAR(256) NOT NULL COMMENT 'Airflow DAG id',
    job_id          VARCHAR(256) NOT NULL COMMENT '所属接入任务 job_id',
    run_kind        VARCHAR(32)  NOT NULL COMMENT 'done_ready|schema_load|binlog_load|ods_load',
    ods_table       VARCHAR(256) NULL COMMENT '对应 ODS 表名',
    subtitle        VARCHAR(256) NULL COMMENT '运行列表副文',
    paused          TINYINT      NOT NULL DEFAULT 0 COMMENT '是否暂停：1=暂停，0=运行',
    schedule_json   JSON         NULL COMMENT '登记时的调度配置',
    created_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_dag_dag_id (dag_id),
    KEY idx_hub_dag_job (job_id)
) ENGINE=InnoDB COMMENT='已登记 Airflow DAG';

CREATE TABLE IF NOT EXISTS hub_done_observation (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    job_id          VARCHAR(256) NOT NULL COMMENT '所属接入任务 job_id',
    kind            VARCHAR(16)  NOT NULL DEFAULT 'data' COMMENT 'data|schema',
    ingest_type     VARCHAR(16)  NOT NULL DEFAULT '' COMMENT 'cdc|s3|jdbc|api',
    instance_name   VARCHAR(64)  NULL COMMENT 'CDC 实例名',
    schema_name     VARCHAR(128) NULL COMMENT '库名',
    table_name      VARCHAR(128) NOT NULL DEFAULT '' COMMENT '表名；Schema 目录可空串',
    partition_key   VARCHAR(16)  NOT NULL COMMENT '分区键，CDC 为小时键',
    status          VARCHAR(32)  NOT NULL DEFAULT 'waiting' COMMENT 'valid|empty_valid|waiting|missing|invalid|not_applicable',
    bucket          VARCHAR(128) NULL COMMENT '观测 Bucket',
    object_key      VARCHAR(1024) NULL COMMENT 'done.json 对象键',
    revision        INT          NULL COMMENT 'done.json revision',
    file_count      INT          NULL COMMENT '分区文件数',
    total_bytes     BIGINT       NULL COMMENT '分区总字节',
    completed_at    DATETIME     NULL COMMENT 'done 完成时间 UTC',
    timezone        VARCHAR(64)  NULL COMMENT 'done.json 时区',
    etag            VARCHAR(128) NULL COMMENT '对象 ETag',
    message         VARCHAR(1024) NULL COMMENT '观测说明',
    dag_id          VARCHAR(256) NULL COMMENT '关联 DAG id',
    run_id          VARCHAR(256) NULL COMMENT '关联 run id',
    observed_at     DATETIME     NOT NULL COMMENT '观测时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_done_obs (job_id, kind, partition_key, table_name),
    KEY idx_hub_done_partition (partition_key, kind)
) ENGINE=InnoDB COMMENT='S3 done 观测';

INSERT INTO cdc_role (role_key, name, description, builtin, created_by, updated_by) VALUES
    ('data_governance', '数据治理', '完成分级分类标注，默认不可发布接入', 1, 'system', 'system')
ON DUPLICATE KEY UPDATE builtin = 1;

INSERT INTO cdc_role_permission (role, resource_key, visible, requires_approval, updated_by) VALUES
    ('data_governance', 'module.govern', 1, 0, 'system'),
    ('data_governance', 'menu.classify', 1, 0, 'system'),
    ('data_governance', 'menu.classify.detail', 1, 0, 'system'),
    ('data_governance', 'action.classify.submit', 1, 0, 'system'),
    ('data_governance', 'action.classify.save', 1, 0, 'system'),
    ('data_governance', 'action.job.create', 0, 0, 'system'),
    ('data_governance', 'action.job.publish', 0, 0, 'system')
ON DUPLICATE KEY UPDATE visible = VALUES(visible);

UPDATE cdc_connector_template
SET name_pattern = 'kafka2s3-${instance_name}-${schema}',
    config_json = CAST('{"connector.class":"io.confluent.connect.s3.S3SinkConnector","tasks.max":"1","topics.regex":"cdc\\\\.${instance_name}\\\\.${schema}\\\\..*","topics.dir":"${workspace_name}/data_integration/cdc/${instance_name}/${schema}","flush.size":"20000","rotate.interval.ms":"60000","rotate.schedule.interval.ms":"120000","timezone":"${timezone}","locale":"zh-CN","schema.compatibility":"BACKWARD","enhanced.avro.schema.support":"true","connect.meta.data":"false","behavior.on.null.values":"ignore","storage.class":"io.confluent.connect.s3.storage.S3Storage","format.class":"io.confluent.connect.s3.format.parquet.ParquetFormat","partitioner.class":"io.confluent.connect.storage.partitioner.TimeBasedPartitioner","partition.duration.ms":"3600000","path.format":"''hr''=yyyyMMddHH","timestamp.extractor":"RecordField","timestamp.field":"source.ts_ms","store.kafka.keys":"false","s3.bucket.name":"${s3_bucket_name}","s3.region":"${s3_region}"}' AS JSON),
    remark = 'seeded from kafka2s3-${instance_name}-${schema}.json',
    updated_by = 'system'
WHERE name = 'sink' AND role = 'sink';

UPDATE cdc_connector_template
SET name_pattern = 'kafka2s3-schema_changes',
    config_json = CAST('{"connector.class":"io.confluent.connect.s3.S3SinkConnector","tasks.max":"1","topics.regex":"cdc\\\\.[^.]+","topics.dir":"${workspace_name}/data_integration/cdc/schema_changes","flush.size":"1","rotate.interval.ms":"60000","behavior.on.null.values":"ignore","timezone":"${timezone}","locale":"zh-CN","connect.meta.data":"false","storage.class":"io.confluent.connect.s3.storage.S3Storage","format.class":"io.confluent.connect.s3.format.json.JsonFormat","partitioner.class":"io.confluent.connect.storage.partitioner.TimeBasedPartitioner","partition.duration.ms":"3600000","path.format":"''hr''=yyyyMMddHH","timestamp.extractor":"RecordField","timestamp.field":"ts_ms","store.kafka.keys":"false","s3.bucket.name":"${s3_bucket_name}","s3.region":"${s3_region}"}' AS JSON),
    remark = 'seeded from kafka2s3-schema_changes.json',
    updated_by = 'system'
WHERE name = 'schema_sink' AND role = 'schema_sink';
