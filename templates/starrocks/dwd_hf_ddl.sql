-- DWD 小时分区全量快照（后缀 _hf）
-- 每小时分区含截至该小时全部 PK（密集）；大表优先 _df。见入仓实践 4.4.4
CREATE TABLE IF NOT EXISTS ${business_project_db}.ods_cdc_${src_schema}__${table}_${src_instance}_hf (
    dh              DATETIME     NOT NULL COMMENT '快照小时分区',
    order_id        BIGINT       NOT NULL COMMENT '业务主键',
    amount          DECIMAL(18, 2) COMMENT '示例业务列',
    status          VARCHAR(32)  COMMENT '示例业务列',
    __cdc_op        VARCHAR(8)   COMMENT '产生该快照行的事件 op',
    __cdc_ts        BIGINT       COMMENT '事件 ts_ms',
    __cdc_seq       VARCHAR(128) COMMENT '事件序',
    __is_deleted    TINYINT      NOT NULL DEFAULT '0' COMMENT '1=源端已删',
    __etl_ts        DATETIME     DEFAULT current_timestamp()
)
PRIMARY KEY (dh, order_id)
PARTITION BY date_trunc('hour', dh)
DISTRIBUTED BY HASH(order_id) BUCKETS 16
PROPERTIES (
    "enable_persistent_index" = "true",
    "partition_live_number" = "720"
);
