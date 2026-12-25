-- 仅手工执行；CREATE 定义与 mysql_schema.sql 对齐，但不会修改已有表；升级后仍须人工核对完整结构。
-- 已有库：Dataphin 任务队列表。CREATE 可重复执行。
USE lute_cdc_metadata;

CREATE TABLE IF NOT EXISTS cdc_dataphin_task (
    id                BIGINT        NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    task_name         VARCHAR(256)  NOT NULL COMMENT 'Dataphin 任务名（唯一）',
    task_kind         VARCHAR(32)   NOT NULL COMMENT 'schema_ingestion|schema_evolve|ods_load|dwd_load|dwd_readiness（stg_load 仅存量）',
    src_instance      VARCHAR(64)   NOT NULL COMMENT '源实例',
    src_schema        VARCHAR(128)  NULL COMMENT '源库（实例级任务为空）',
    src_table         VARCHAR(128)  NULL COMMENT '源表（仅 dwd_readiness）',
    table_mode        VARCHAR(8)    NULL COMMENT 'DWD 形态（仅 dwd_readiness）',
    directory         VARCHAR(256)  NOT NULL COMMENT '菜单树目录',
    template_name     VARCHAR(64)   NOT NULL COMMENT '离线计算模板名',
    schedule_template VARCHAR(64)   NOT NULL COMMENT '调度模板名（后台固化 cron）',
    params_json       JSON          NULL COMMENT '模板参数（bizdate/bizhour 后台固化）',
    upstream_json     JSON          NULL COMMENT '上游任务名列表（同周期依赖）',
    status            VARCHAR(16)   NOT NULL DEFAULT 'pending' COMMENT 'pending|running|succeeded|failed|cancelled',
    ops_status        VARCHAR(16)   NULL COMMENT 'Dataphin 运维 published|paused|unpublished',
    ops_synced_at     DATETIME      NULL COMMENT '最近一次从 Dataphin 刷新运维状态 UTC',
    file_id           BIGINT        NULL COMMENT 'Dataphin FileId',
    node_id           VARCHAR(64)   NULL COMMENT 'Dataphin NodeId',
    submit_id         BIGINT        NULL COMMENT '待发布记录 Id',
    error_message     VARCHAR(1024) NULL COMMENT '执行失败原因',
    operator          VARCHAR(64)   NOT NULL DEFAULT '' COMMENT '操作人登录用户名',
    created_at        DATETIME      NOT NULL COMMENT '入队 UTC',
    updated_at        DATETIME      NOT NULL COMMENT '更新 UTC',
    finished_at       DATETIME      NULL COMMENT '结束 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_task_name (task_name),
    KEY idx_schema_status (src_instance, src_schema, status),
    KEY idx_status_created (status, created_at)
) ENGINE=InnoDB COMMENT='Dataphin 任务队列：新增库/新增 DWD 表入队，后台创建-提交-发布';