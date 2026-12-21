-- 仅手工执行；CREATE 定义与 mysql_schema.sql 对齐，但不会修改已有表；升级后仍须人工核对完整结构。
-- 已有库：库级接入队列表。CREATE 可重复执行。
USE lute_cdc_metadata;

CREATE TABLE IF NOT EXISTS cdc_schema_onboard_task (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    instance_name   VARCHAR(64)  NOT NULL COMMENT '源实例',
    schema_name     VARCHAR(128) NULL COMMENT '源库；实例共享 source 为空',
    kind            VARCHAR(32)  NOT NULL COMMENT 'create_schema|add_tables|trigger_snapshot',
    status          VARCHAR(16)  NOT NULL COMMENT 'pending|running|succeeded|failed|cancelled',
    tables_json     JSON         NOT NULL COMMENT '本次表：{tables:[]}',
    virtual_task    TINYINT      NOT NULL DEFAULT 0 COMMENT '1=新建库虚拟任务，不改 include.list',
    operator        VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '操作人登录用户名',
    error_message   VARCHAR(1024) NULL COMMENT '执行失败原因',
    result_json     JSON         NULL COMMENT '执行结果 JSON',
    created_at      DATETIME     NOT NULL COMMENT '入队 UTC',
    started_at      DATETIME     NULL COMMENT '开始执行 UTC',
    finished_at     DATETIME     NULL COMMENT '结束 UTC',
    PRIMARY KEY (id),
    KEY idx_schema_created (instance_name, schema_name, created_at),
    KEY idx_status_created (status, created_at)
) ENGINE=InnoDB COMMENT='库级接入队列：新建库/加表/初始化按操作时间串行，合并为 init connector 轮次执行';
