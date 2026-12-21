-- ============================================================
-- StarRocks CDC ODS 事件流 → DWD 每日增量表（后缀 _di；小时态为 _hi）
-- 模式：Daily Incremental — 每天独立分区，仅存当日变更 PK 的最新状态（稀疏）
-- 对应文档：[4.4.3 分区增量](../docs/MySQL%20CDC%20国内阿里云%20Dataphin%20StarRocks%20入仓实践.md)
-- 源表：iceberg_ods_catalog.ods.ods_lute_app__t_device_session_i003_hi
-- 目标：dw.ods_cdc_lute_app__t_device_session_di
-- 以 t_device_session（设备使用会话记录）为例 (PK = id)
-- ============================================================
--
-- ============================================================
-- 【设计说明】
-- 1. 分区字段：ds DATE = ODS 业务日期（__s3_part_dt），每天写入独立分区
-- 2. 幂等保证：Primary Key 模型 UPSERT 语义（数据层幂等）
--             相同 (ds, id) 重跑覆盖当日记录，不影响其他日期分区
--             注意：调度层防重跑（避免同一 ${p_dt} 被触发两次）由外部调度器负责
-- 3. 软删除：op='d' → __is_deleted=TRUE，下游视图过滤；不物理删除行
-- 4. 每日窗口内去重：ROW_NUMBER() 取每个 PK 在当日事件中的最新 op
-- 5. 回填/补跑：手动传入 p_dt 参数即可重跑任意历史日期
-- 6. 新增字段：
--      pt         DATETIME — ETL 写入时间（处理时间），每次写入取 NOW()
--      created_at DATETIME — 源表无此字段，由 __cdc_ts 转换补充
--      updated_at DATETIME — 源表无此字段，由 __cdc_ts 转换补充
-- 7. 与 03_snapshot / 01_cur / 05_chain 的区别：
--    • di/hi 每天（或每小时）仅含变更的 PK（稀疏），适合增量消费、事件审计
--    • df/hf 每天（或每小时）含全量 PK 快照（密集），适合回溯任意日期完整状态
--    • cur 无分区当前态；chain 为有效区间拉链
-- 8. 小时 _hi：将 ds 改为小时分区键，过滤改为单小时 __oss_part_ts / __s3_part_hr
-- ============================================================
--
-- 【调度参数】
-- ${p_dt}  = 待处理日期，格式 YYYY-MM-DD（如 2026-05-27）
--            • 正常调度：由调度器注入 yesterday
--            • 手动补跑：传入指定历史日期
-- ============================================================
--
-- 【字段类型覆盖】
-- 本 Demo 表覆盖以下 StarRocks 列类型：
--   DATE, BIGINT, INT, FLOAT, DOUBLE, DECIMAL(8,2),
--   VARCHAR(20/32/45/64), STRING, DATETIME, BOOLEAN
--
-- 【源表 timestamp 类型处理说明】
-- • start_time / end_time / last_active_time：
--   源表 Iceberg schema 类型为 timestamptz，StarRocks 自动映射为 DATETIME，
--   INSERT 时直接透传，无需 CAST
-- • create_time / update_time：
--   经 Debezium CDC 序列化后在 Iceberg 中存储为 STRING，
--   INSERT 时需显式 CAST(... AS DATETIME) 转换
-- ============================================================


-- ============ 第一步：创建 Iceberg External Catalog ============
-- （仅首次执行，已有则跳过；若已在 01_mirror_full_softdelete.sql 中创建可复用）
CREATE EXTERNAL CATALOG IF NOT EXISTS iceberg_ods_catalog
PROPERTIES (
    "type" = "iceberg",
    "iceberg.catalog.type" = "rest",
    "iceberg.catalog.uri" = "https://<databricks-workspace-url>/api/2.1/unity-catalog/iceberg",
    "iceberg.catalog.oauth2-server-uri" = "https://<databricks-workspace-url>/oidc/v1/token",
    "iceberg.catalog.credential" = "<client_id>:<client_secret>",
    "iceberg.catalog.warehouse" = "lute_edw"
);


-- ============ 第二步：建表 PRIMARY KEY = (ds, id)，按天分区 ============
-- PK = (ds, id)：同一业务主键在不同日期独立存储，支持分区级查询和裁剪
CREATE TABLE IF NOT EXISTS dw.ods_cdc_lute_app__t_device_session_di (
    ds                  DATE            COMMENT '数据日期分区（业务日期 = ODS __s3_part_dt）',
    id                  BIGINT          COMMENT '主键',
    app_id              VARCHAR(32)     COMMENT '应用标识',
    uid                 BIGINT          COMMENT '用户ID',
    device_id           BIGINT          COMMENT '设备ID',
    sn                  VARCHAR(64)     COMMENT '设备序列号',
    event_type          INT             COMMENT '事件类型 1=手动 2=自动 3=定时',
    usage_mode          VARCHAR(20)     COMMENT '使用模式',
    duration            INT             COMMENT '使用时长（秒）',
    left_volume         FLOAT           COMMENT '左侧容量 ml',
    right_volume        FLOAT           COMMENT '右侧容量 ml',
    temperature         DOUBLE          COMMENT '传感器温度 ℃',
    power_consumption   DECIMAL(8,2)    COMMENT '功耗 mWh',
    start_time          DATETIME        COMMENT '会话开始时间（源表 timestamptz，自动映射）',
    end_time            DATETIME        COMMENT '会话结束时间（源表 timestamptz，自动映射）',
    last_active_time    DATETIME        COMMENT '最后活跃时间（源表 timestamptz，自动映射）',
    ip_address          VARCHAR(45)     COMMENT '客户端IP（兼容 IPv6）',
    firmware_version    VARCHAR(32)     COMMENT '固件版本号',
    metadata            STRING          COMMENT '扩展信息（JSON）',
    status              INT             COMMENT '状态 0=未完成 1=正常结束 2=异常中断',
    deleted             BIGINT          COMMENT '源端软删除 0=正常 主键id=已删除',
    create_time         DATETIME        COMMENT '业务创建时间（源表 STRING，需 CAST）',
    update_time         DATETIME        COMMENT '业务更新时间（源表 STRING，需 CAST）',
    pt                  DATETIME        COMMENT 'ETL 写入时间（数据处理时间）',
    created_at          DATETIME        COMMENT '记录创建时间（由 __cdc_ts 转换补充）',
    updated_at          DATETIME        COMMENT '记录更新时间（由 __cdc_ts 转换补充）',
    __cdc_ts            BIGINT          COMMENT 'CDC 事件时间戳（毫秒）',
    __is_deleted        BOOLEAN         COMMENT '物理删除标记 TRUE=源端已DELETE',
    __deleted_at        BIGINT          COMMENT '物理删除时间戳（DELETE 事件的 __cdc_ts）'
) PRIMARY KEY (ds, id)
PARTITION BY RANGE (ds) (
    -- 动态分区自动创建，无需手动预建
)
DISTRIBUTED BY HASH(id) BUCKETS 8
PROPERTIES (
    "replication_num" = "3",
    "enable_persistent_index" = "true",
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.start" = "-90",
    "dynamic_partition.end" = "3",
    "dynamic_partition.prefix" = "p"
);


-- ============================================================
-- 第三步：每日增量写入主逻辑（每天 T+1 定时调度执行）
-- ${p_dt}：待处理日期，格式 YYYY-MM-DD
--
-- 注意事项：
-- 1. __cdc_seq 是 binlog 位点字符串，不可转 BIGINT，用字典序排序
-- 2. IFNULL(__cdc_seq, '0') 防御 NULL 值，确保排序确定性
-- 3. event_type/status/duration 源表已是 int，device_id/uid 已是 long，无需 CAST
-- 4. temperature 在 Iceberg 中是 double，StarRocks 自动映射为 DOUBLE
-- 5. power_consumption 源为 decimal，StarRocks 映射为 DECIMAL(8,2)
-- 6. dynamic_partition 开启时不允许手动 ADD PARTITION，需先禁用再添加再启用
-- 7. start_time/end_time/last_active_time 源表为 timestamptz，自动映射为 DATETIME，无需 CAST
-- 8. create_time/update_time 源表为 STRING（Debezium CDC 序列化），需显式 CAST 为 DATETIME
-- ============================================================

-- Step 1: 禁用动态分区（动态分区开启时不允许手动添加分区）
ALTER TABLE dw.ods_cdc_lute_app__t_device_session_di
SET ("dynamic_partition.enable" = "false");

-- Step 2: 手动补建当天分区
ALTER TABLE dw.ods_cdc_lute_app__t_device_session_di
ADD PARTITION IF NOT EXISTS p${p_dt}
VALUES [('${p_dt}'), (DATE_ADD('${p_dt}', INTERVAL 1 DAY)));

-- Step 3: 重新启用动态分区
ALTER TABLE dw.ods_cdc_lute_app__t_device_session_di
SET ("dynamic_partition.enable" = "true");

-- Step 4: 写入增量数据
INSERT INTO dw.ods_cdc_lute_app__t_device_session_di
    (ds, id, app_id, uid, device_id, sn, event_type, usage_mode, duration,
     left_volume, right_volume, temperature, power_consumption,
     start_time, end_time, last_active_time,
     ip_address, firmware_version, metadata,
     status, deleted, create_time, update_time,
     pt, created_at, updated_at, __cdc_ts, __is_deleted, __deleted_at)
WITH ranked_events AS (
    -- 仅扫描目标日期分区，降低 IO
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY id
               ORDER BY IFNULL(__cdc_seq, '0') DESC
           ) AS rn
    FROM   iceberg_ods_catalog.ods.ods_lute_app__t_device_session_i003_hi
    WHERE  __s3_part_dt = '${p_dt}'
      AND  id IS NOT NULL
),
latest_per_pk AS (
    -- 每个 PK 仅保留当日最新一条事件
    SELECT * FROM ranked_events WHERE rn = 1
)
SELECT '${p_dt}'                                                     AS ds,
       id, app_id, uid, device_id, sn, event_type, usage_mode, duration,
       left_volume, right_volume, temperature, power_consumption,
       start_time,                                                   -- timestamptz → DATETIME 自动映射
       end_time,                                                     -- timestamptz → DATETIME 自动映射
       last_active_time,                                             -- timestamptz → DATETIME 自动映射
       ip_address, firmware_version, metadata,
       status, deleted,
       CAST(create_time AS DATETIME)                                 AS create_time,   -- STRING → DATETIME
       CAST(update_time AS DATETIME)                                 AS update_time,   -- STRING → DATETIME
       NOW()                                                         AS pt,
       CASE WHEN __cdc_ts IS NOT NULL AND __cdc_ts > 0
            THEN FROM_UNIXTIME(__cdc_ts / 1000)
            ELSE NULL END                                            AS created_at,
       CASE WHEN __cdc_ts IS NOT NULL AND __cdc_ts > 0
            THEN FROM_UNIXTIME(__cdc_ts / 1000)
            ELSE NULL END                                            AS updated_at,
       __cdc_ts,
       CASE WHEN __cdc_op = 'd' THEN TRUE  ELSE FALSE END           AS __is_deleted,
       CASE WHEN __cdc_op = 'd' THEN __cdc_ts ELSE CAST(NULL AS BIGINT) END AS __deleted_at
FROM   latest_per_pk;


-- ============ 下游查询 / 视图 ============

-- 查询特定日期的有效增量数据（分区裁剪）
-- SELECT * FROM dw.ods_cdc_lute_app__t_device_session_di
-- WHERE ds = '${p_dt}'
--   AND __is_deleted = FALSE;

-- 过滤软删除行的视图（供跨日期分析使用）
-- CREATE OR REPLACE VIEW dw.v_ods_cdc_lute_app__t_device_session AS
-- SELECT * FROM dw.ods_cdc_lute_app__t_device_session_di
-- WHERE __is_deleted = FALSE;

-- 核验当日写入行数（调度后数据质量校验）
-- SELECT COUNT(*) AS written_rows
-- FROM dw.ods_cdc_lute_app__t_device_session_di
-- WHERE ds = '${p_dt}';


-- ============ 调度配置 ============
-- 触发时间：每天凌晨（如 02:00），待 ODS 当日数据就绪后执行
-- 参数注入：${p_dt} = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
-- 示例 (StarRocks 内置 Task):
-- SUBMIT TASK di_merge_device_session
-- SCHEDULE EVERY(INTERVAL 1 DAY)
-- AS <上述 INSERT 语句>;
--
-- 分区保留：dynamic_partition.start = -90，自动清理 90 天前的增量分区

-- ============ 补跑说明 ============
-- 手动补某一历史日期（以 2026-06-01 为例）：
--   1. 将 ${p_dt} 替换为 '2026-06-01'
--   2. 直接执行第三步的 Step 1-4
--   3. Primary Key (ds, id) UPSERT 语义保证幂等：重跑覆盖当日分区数据
