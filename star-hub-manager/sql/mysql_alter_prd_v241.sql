-- PRD v2.41 升级：公共数仓按 region、任务生命周期、只读加载记录、数据治理权限。
-- 仅手工执行。执行前备份。已有列/索引存在时跳过对应语句。
USE starhub_metadata;

ALTER TABLE hub_jdbc_source
    ADD COLUMN region VARCHAR(64) NOT NULL DEFAULT '' COMMENT '源数据中心 region，同一 Manager 唯一' AFTER name,
    ADD COLUMN engine VARCHAR(16) NOT NULL DEFAULT 'starrocks' COMMENT '引擎，一期固定 starrocks' AFTER region,
    ADD COLUMN host VARCHAR(256) NOT NULL DEFAULT '' COMMENT 'StarRocks 主机' AFTER engine,
    ADD COLUMN port INT NOT NULL DEFAULT 9030 COMMENT 'StarRocks 端口' AFTER host;

UPDATE hub_jdbc_source SET region = name WHERE region = '' OR region IS NULL;

ALTER TABLE hub_jdbc_source
    ADD UNIQUE KEY uk_hub_jdbc_source_region (region);

ALTER TABLE hub_job
    MODIFY COLUMN ingest_type VARCHAR(16) NOT NULL COMMENT 'cdc|jdbc|api',
    MODIFY COLUMN lifecycle VARCHAR(32) NOT NULL DEFAULT 'pending_approval' COMMENT 'pending_approval|rejected|enabled|disabled';

UPDATE hub_job SET lifecycle = 'pending_approval' WHERE lifecycle = 'pending_classify';
UPDATE hub_job SET ingest_type = 'api' WHERE ingest_type = 's3';
UPDATE hub_job SET create_lake = 1;

CREATE TABLE IF NOT EXISTS hub_load_record (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    job_id          VARCHAR(256) NOT NULL COMMENT '所属接入任务 job_id',
    ingest_type     VARCHAR(16)  NOT NULL COMMENT 'jdbc|api',
    ods_table       VARCHAR(256) NOT NULL DEFAULT '' COMMENT 'ODS 表名',
    layer           VARCHAR(16)  NOT NULL DEFAULT 'ods' COMMENT 'ods',
    partition_key   VARCHAR(16)  NOT NULL COMMENT 'yyyyMMddHH|yyyyMMdd|yyyyMM',
    status          VARCHAR(16)  NOT NULL COMMENT 'ok|failed|skipped',
    rows_hint       BIGINT       NULL COMMENT '成功加载行数；失败/跳过为空',
    dag_id          VARCHAR(256) NULL COMMENT '对应 DAG id',
    run_id          VARCHAR(256) NULL COMMENT '对应 DagRun id',
    loaded_at       DATETIME     NOT NULL COMMENT '加载完成时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_load_record_job_layer_part (job_id, layer, partition_key),
    KEY idx_hub_load_record_part (partition_key, ingest_type)
) ENGINE=InnoDB COMMENT='湖仓同步 / 二三方采集 ODS 加载记录';

UPDATE cdc_role
SET description = '配置本区唯一 S3 与各数据中心公共数仓，默认不可发布接入'
WHERE role_key = 'data_governance';

DELETE FROM cdc_role_permission
WHERE resource_key IN (
    'module.govern',
    'menu.classify',
    'menu.classify.detail',
    'action.classify.submit',
    'action.classify.save',
    'action.classify.auto',
    'action.classify.auto_post',
    'tab.task.classify',
    'tab.sources.jdbc.instance',
    'tab.sources.jdbc.source',
    'action.jdbc_instance.create',
    'action.jdbc_instance.update',
    'action.jdbc_instance.delete',
    'action.status.readiness_finalize',
    'action.status.load_delete',
    'action.s3_source.parse',
    'action.s3_source.parquet_schema'
);

DROP TABLE IF EXISTS hub_classify_task;
DROP TABLE IF EXISTS hub_jdbc_instance;

INSERT INTO cdc_role_permission (role, resource_key, visible, requires_approval, updated_by) VALUES
    ('data_governance', 'menu.sources', 1, 0, 'system'),
    ('data_governance', 'tab.sources.s3', 1, 0, 'system'),
    ('data_governance', 'tab.sources.jdbc', 1, 0, 'system'),
    ('data_governance', 'action.s3_source.create', 1, 1, 'system'),
    ('data_governance', 'action.s3_source.update', 1, 1, 'system'),
    ('data_governance', 'action.s3_source.delete', 1, 1, 'system'),
    ('data_governance', 'action.jdbc_source.create', 1, 1, 'system'),
    ('data_governance', 'action.jdbc_source.update', 1, 1, 'system'),
    ('data_governance', 'action.jdbc_source.delete', 1, 1, 'system'),
    ('data_governance', 'action.job.create', 0, 0, 'system'),
    ('data_governance', 'action.job.publish', 0, 0, 'system')
ON DUPLICATE KEY UPDATE visible = VALUES(visible), requires_approval = VALUES(requires_approval);
