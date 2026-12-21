-- DWD 历史拉链（SCD Type 2，后缀 _chain）
-- 无时间分区；勿与 _hf/_df 分区全量快照混淆。见入仓实践 4.4.2
CREATE TABLE IF NOT EXISTS ${business_project_db}.ods_cdc_${src_schema}__${table}_${src_instance}_chain (
    order_id        BIGINT       NOT NULL COMMENT '业务主键',
    amount          DECIMAL(18, 2) COMMENT '示例业务列',
    status          VARCHAR(32)  COMMENT '示例业务列',
    __cdc_op        VARCHAR(8)   NOT NULL COMMENT '产生该版本的事件 op',
    __cdc_ts        BIGINT       NOT NULL COMMENT '产生该版本的事件 ts_ms',
    __cdc_seq       VARCHAR(128) NOT NULL COMMENT '产生该版本的事件序',
    eff_start_ts    DATETIME     NOT NULL COMMENT '版本生效时间（含）',
    eff_end_ts      DATETIME     NOT NULL COMMENT '版本失效时间（不含）；当前行=哨兵',
    is_current      TINYINT      NOT NULL COMMENT '1=当前有效；0=历史',
    __row_hash      VARCHAR(32)  NULL COMMENT 'track_columns 的 md5；开链写入，关链比较不再现算业务列',
    __etl_ts        DATETIME     DEFAULT current_timestamp()
)
DUPLICATE KEY(order_id, eff_start_ts)
DISTRIBUTED BY HASH(order_id) BUCKETS 16;
