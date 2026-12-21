-- 仅手工执行；CREATE 定义与 mysql_schema.sql 对齐，但不会修改已有表；升级后仍须人工核对完整结构。
-- 已有库：新增告警持久化表。CREATE 可重复执行。
USE lute_cdc_metadata;

CREATE TABLE IF NOT EXISTS cdc_alert (
    id              BIGINT        NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    source          VARCHAR(64)   NOT NULL COMMENT '告警来源',
    level           VARCHAR(16)   NOT NULL COMMENT '告警级别',
    title           VARCHAR(512)  NOT NULL COMMENT '告警标题',
    message         MEDIUMTEXT    NOT NULL COMMENT '告警详细内容',
    extra_json      JSON          NULL COMMENT '业务附加字段',
    delivery_status VARCHAR(16)   NOT NULL DEFAULT 'pending' COMMENT 'pending|sent|skipped|failed',
    delivery_error  VARCHAR(1024) NULL COMMENT '跳过或推送失败原因',
    created_at      DATETIME      NOT NULL COMMENT '告警产生时间 UTC',
    delivered_at    DATETIME      NULL COMMENT '飞书推送成功时间 UTC',
    PRIMARY KEY (id),
    KEY idx_created (created_at),
    KEY idx_level_created (level, created_at),
    KEY idx_delivery_created (delivery_status, created_at)
) ENGINE=InnoDB COMMENT='CDC 告警记录及飞书投递状态';

-- 兼容已创建为 TEXT 的早期版本，避免较长告警正文落库失败。
ALTER TABLE cdc_alert MODIFY COLUMN message MEDIUMTEXT NOT NULL COMMENT '告警详细内容';
