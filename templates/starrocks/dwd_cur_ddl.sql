-- DWD 当前态镜像（SCD Type 1，后缀 _cur）
-- 无时间分区；同 PK 仅一行最新态。见入仓实践 4.4.1
CREATE TABLE IF NOT EXISTS ${business_project_db}.ods_cdc_${src_schema}__${table}_${src_instance}_cur (
    order_id        BIGINT       NOT NULL COMMENT '业务主键',
    amount          DECIMAL(18, 2) COMMENT '示例业务列',
    status          VARCHAR(32)  COMMENT '示例业务列',
    __cdc_op        VARCHAR(8)   COMMENT '最新事件 op',
    __cdc_ts        BIGINT       COMMENT '最新事件 ts_ms',
    __cdc_seq       VARCHAR(128) COMMENT '最新事件序',
    __is_deleted    TINYINT      NOT NULL DEFAULT '0' COMMENT '1=源端已删',
    __etl_ts        DATETIME     DEFAULT current_timestamp()
)
PRIMARY KEY (order_id)
DISTRIBUTED BY HASH(order_id) BUCKETS 16
PROPERTIES ("enable_persistent_index" = "true");
