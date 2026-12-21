-- ============================================================
-- StarRocks CDC ODS 事件流 → DWD 周期全量快照（后缀 _df；小时态为 _hf）
-- 模式：Daily Full Snapshot — 每天存储完整镜像快照，可回溯任意历史日期全量状态
-- 对应文档：[4.4.4 分区全量快照](../docs/MySQL%20CDC%20国内阿里云%20Dataphin%20StarRocks%20入仓实践.md)
-- 源表：iceberg_ods_catalog.ods.ods_lute_app__t_device_session_i003_hi
-- 目标：dw.ods_cdc_lute_app__t_device_session_df
-- 以 t_device_session（设备使用会话记录）为例 (PK = id)
-- ============================================================
--
-- ============================================================
-- 【设计说明】
-- 1. 分区字段：ds DATE = 快照业务日期，每天写入独立分区
-- 2. 幂等保证：Primary Key 模型 UPSERT 语义（数据层幂等）
--             相同 (ds, id) 重跑覆盖当日分区数据，不影响其他日期分区
--             注意：调度层防重跑由外部调度器负责
-- 3. 软删除：op='d' → __is_deleted=TRUE，下游视图过滤；不物理删除行
-- 4. 每日快照构建：前一天快照 UNION 当天 ODS 新事件 → 按 PK 去重取最新 → 写入新分区
-- 5. 回填/补跑：手动传入 p_dt 参数即可重跑任意历史日期（须昨日分区已正确）
-- 6. 新增字段：
--      pt         DATETIME — ETL 写入时间（处理时间），每次写入取 NOW()
--      created_at DATETIME — 源表无此字段，today_events 由 __cdc_ts 转换；prev_snapshot 透传
--      updated_at DATETIME — 源表无此字段，today_events 由 __cdc_ts 转换；prev_snapshot 透传
-- 7. 与 02_di / 01_cur / 05_chain 的区别：
--    • df/hf 每天（或每小时）含全量 PK 快照（密集），适合回溯任意日期完整状态、维度表历史
--    • di/hi 每天（或每小时）仅含变更的 PK（稀疏），适合增量消费、事件审计
--    • cur 无分区当前态；chain 为有效区间拉链（勿把 _hf 当成 Type2）
-- 8. 小时 _hf：分区改为小时；基线取上一小时分区；大表优先 _df
-- ============================================================
--
-- 【调度参数】
-- ${p_dt}  = 待处理日期（快照目标日期），格式 YYYY-MM-DD（如 2026-05-27）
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
-- 设计思路：
--   每个分区 ds 存储截至该天 23:59:59 的完整镜像
--   增量构建：前一天快照 UNION 当天新增事件 → 按 PK 去重取最新 → 写入新分区
--   保留历史：可回溯任意一天的全量状态
CREATE TABLE IF NOT EXISTS dw.ods_cdc_lute_app__t_device_session_df (
    ds                  DATE            COMMENT '快照日期分区（业务日期）',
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
    "dynamic_partition.start" = "-30",
    "dynamic_partition.end" = "3",
    "dynamic_partition.prefix" = "p"
);


-- ============================================================
-- 第三步：增量快照构建（T+1 调度，次日凌晨执行）
-- ${p_dt} = 快照目标日期（即昨天）
-- 逻辑：前一天快照 + 当天 ODS 新事件 → 按 PK 去重 → 写入新分区
--
-- 注意事项：
-- 1. __cdc_seq 是 binlog 位点字符串，不可转 BIGINT，用字典序排序
-- 2. IFNULL(__cdc_seq, '0') 防御 NULL 值，确保排序确定性
-- 3. event_type/status/duration 源表已是 int，device_id/uid 已是 long，无需 CAST
-- 4. temperature 在 Iceberg 中是 double，StarRocks 自动映射为 DOUBLE
-- 5. power_consumption 源为 decimal，StarRocks 映射为 DECIMAL(8,2)
-- 6. 所有 UNION ALL 分支的列类型必须严格对齐（含 __cdc_seq_proxy 为 STRING）
-- 7. dynamic_partition 开启时不允许手动 ADD PARTITION，需先禁用再添加再启用
-- 8. start_time/end_time/last_active_time 源表为 timestamptz，自动映射为 DATETIME，无需 CAST
-- 9. create_time/update_time 源表为 STRING（Debezium CDC 序列化），需显式 CAST 为 DATETIME
-- ============================================================

-- Step 1: 禁用动态分区（动态分区开启时不允许手动添加分区）
ALTER TABLE dw.ods_cdc_lute_app__t_device_session_df
SET ("dynamic_partition.enable" = "false");

-- Step 2: 手动补建当天分区
ALTER TABLE dw.ods_cdc_lute_app__t_device_session_df
ADD PARTITION IF NOT EXISTS p${p_dt}
VALUES [('${p_dt}'), (DATE_ADD('${p_dt}', INTERVAL 1 DAY)));

-- Step 3: 重新启用动态分区
ALTER TABLE dw.ods_cdc_lute_app__t_device_session_df
SET ("dynamic_partition.enable" = "true");

-- Step 4: 写入快照数据
INSERT INTO dw.ods_cdc_lute_app__t_device_session_df
    (ds, id, app_id, uid, device_id, sn, event_type, usage_mode, duration,
     left_volume, right_volume, temperature, power_consumption,
     start_time, end_time, last_active_time,
     ip_address, firmware_version, metadata,
     status, deleted, create_time, update_time,
     pt, created_at, updated_at, __cdc_ts, __is_deleted, __deleted_at)
WITH
-- 1. 前一天的完整快照作为基线
prev_snapshot AS (
    SELECT id, app_id, uid, device_id, sn, event_type, usage_mode, duration,
           left_volume, right_volume, temperature, power_consumption,
           start_time, end_time, last_active_time,
           ip_address, firmware_version, metadata,
           status, deleted, create_time, update_time,
           created_at, updated_at,
           __cdc_ts, __is_deleted, __deleted_at,
           'u' AS __cdc_op,
           '0' AS __cdc_seq_proxy   -- 哨兵值：字典序低于任何真实 __cdc_seq
    FROM   dw.ods_cdc_lute_app__t_device_session_df
    WHERE  ds = DATE_SUB('${p_dt}', INTERVAL 1 DAY)
      AND  id IS NOT NULL
),
-- 2. 当天的 ODS 增量事件
--    start_time/end_time/last_active_time 源表为 timestamptz，自动映射无需 CAST
--    create_time/update_time 源表为 STRING（Debezium CDC 序列化），需显式 CAST
today_events AS (
    SELECT id, app_id, uid, device_id, sn, event_type, usage_mode, duration,
           left_volume, right_volume, temperature, power_consumption,
           start_time,                                               -- timestamptz → DATETIME
           end_time,                                                 -- timestamptz → DATETIME
           last_active_time,                                         -- timestamptz → DATETIME
           ip_address, firmware_version, metadata,
           status, deleted,
           CAST(create_time AS DATETIME) AS create_time,             -- STRING → DATETIME
           CAST(update_time AS DATETIME) AS update_time,             -- STRING → DATETIME
           CASE WHEN __cdc_ts IS NOT NULL AND __cdc_ts > 0
                THEN FROM_UNIXTIME(__cdc_ts / 1000)
                ELSE NULL END AS created_at,
           CASE WHEN __cdc_ts IS NOT NULL AND __cdc_ts > 0
                THEN FROM_UNIXTIME(__cdc_ts / 1000)
                ELSE NULL END AS updated_at,
           __cdc_ts,
           FALSE AS __is_deleted,
           CAST(NULL AS BIGINT) AS __deleted_at,
           __cdc_op,
           IFNULL(__cdc_seq, '0') AS __cdc_seq_proxy
    FROM   iceberg_ods_catalog.ods.ods_lute_app__t_device_session_i003_hi
    WHERE  __s3_part_dt = '${p_dt}'
      AND  id IS NOT NULL
),
-- 3. 合并 & 按 PK 去重取最新一条
unioned AS (
    SELECT *, 1 AS src_priority FROM today_events   -- 当天事件优先
    UNION ALL
    SELECT *, 0 AS src_priority FROM prev_snapshot  -- 前天快照兜底
),
ranked AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY id
               ORDER BY src_priority DESC, __cdc_seq_proxy DESC
           ) AS rn
    FROM   unioned
)
-- 4. 写入当天快照分区
SELECT '${p_dt}'                                                     AS ds,
       id, app_id, uid, device_id, sn, event_type, usage_mode, duration,
       left_volume, right_volume, temperature, power_consumption,
       start_time, end_time, last_active_time,
       ip_address, firmware_version, metadata,
       status, deleted, create_time, update_time,
       NOW()                                                         AS pt,
       created_at,
       updated_at,
       __cdc_ts,
       CASE WHEN __cdc_op = 'd' THEN TRUE  ELSE __is_deleted  END   AS __is_deleted,
       CASE WHEN __cdc_op = 'd' THEN __cdc_ts ELSE __deleted_at END AS __deleted_at
FROM   ranked
WHERE  rn = 1;


-- ============ 首次全量初始化 ============
-- 首次无前一天快照时，直接用全量 ODS 事件构建第一个分区：
-- 设 ${p_dt} = 接入首日，将 today_events 的 WHERE 改为:
--   __s3_part_dt <= '${p_dt}'
-- 即扫描全部历史事件去重后写入首个分区，后续走增量逻辑

-- ============ 查询特定历史日期的全量状态 ============
-- SELECT * FROM dw.ods_cdc_lute_app__t_device_session_df
-- WHERE ds = '2026-05-27'
--   AND __is_deleted = FALSE;

-- ============ 调度配置 ============
-- 触发时间：每天凌晨（如 04:00），待 ODS 数据就绪且 di 执行完毕后
-- 参数注入：${p_dt} = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
-- 示例 (StarRocks 内置 Task):
-- SUBMIT TASK df_snapshot_device_session
-- SCHEDULE EVERY(INTERVAL 1 DAY)
-- AS <上述 Step 1-4 语句>;
--
-- 分区保留：dynamic_partition.start = -30，自动清理 30 天前的快照分区

-- ============ 补跑说明 ============
-- 手动补某一历史日期（以 2026-06-01 为例）：
--   1. 将 ${p_dt} 替换为 '2026-06-01'
--   2. 直接执行第三步的 Step 1-4
--   3. Primary Key (ds, id) UPSERT 语义保证幂等：重跑覆盖当日分区数据
