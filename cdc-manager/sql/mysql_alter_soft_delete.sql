-- 已有库升级：配置表软删除 deleted_at。新环境直接跑 mysql_schema.sql。
USE lute_cdc_metadata;

ALTER TABLE cdc_instance ADD COLUMN deleted_at DATETIME NULL COMMENT '软删除 UTC；NULL=有效' AFTER updated_at;
ALTER TABLE cdc_schema ADD COLUMN deleted_at DATETIME NULL COMMENT '软删除 UTC；NULL=有效' AFTER updated_at;
ALTER TABLE cdc_table ADD COLUMN deleted_at DATETIME NULL COMMENT '软删除 UTC；NULL=有效' AFTER updated_at;
ALTER TABLE cdc_dwd_table ADD COLUMN deleted_at DATETIME NULL COMMENT '软删除 UTC；NULL=有效' AFTER updated_at;
ALTER TABLE cdc_connector ADD COLUMN deleted_at DATETIME NULL COMMENT '软删除 UTC；NULL=有效' AFTER updated_at;
ALTER TABLE cdc_connector_template ADD COLUMN deleted_at DATETIME NULL COMMENT '软删除 UTC；NULL=有效' AFTER updated_at;