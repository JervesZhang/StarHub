-- ============================================================
-- StarRocks CDC ODS 事件流 → DWD 当前态镜像（SCD Type 1，后缀 _cur）
-- 模式：Current Mirror — 无分区，同 PK 仅保留一行最新态（软删除）
-- 对应文档：入仓实践 4.4.1 当前态镜像
-- 源表：iceberg_ods_catalog.ods.ods_lute_app__t_device_session_i003_hi
-- 目标：dw.ods_cdc_lute_app__t_device_session_cur
-- 以 t_device_session（设备使用会话记录）为例 (PK = id)
-- ============================================================
--
-- ============================================================
-- 【四种 DWD 形态对照】
--   01 本文件 _cur   ：当前态镜像（SCD1），无时间分区
--   02 _di / 可推 _hi ：分区增量（稀疏，仅本周期变更 PK）
--   03 _df / 可推 _hf ：分区全量快照（密集，每分区含全部 PK）
--   05 _chain        ：历史拉链（SCD2），eff_start/end + is_current
--   04 _event_di     ：可选，分区内保留全部事件（接近 ODS，一般不必）
-- ============================================================
--
-- ============================================================
-- 【设计说明】
-- 1. 镜像表 = 源表的最终一致性副本，Primary Key 模型 UPSERT 自动覆盖旧行
-- 2. 无分区：PK = id，全表只维护一份最新状态（非拉链表、非分区快照）
-- 3. 软删除：op='d' → __is_deleted=TRUE, __deleted_at=__cdc_ts
--            下游查询过滤 __is_deleted=FALSE 即可；物理行保留以便审计
-- 4. 增量窗口：扫描 [incremental_start_dt, incremental_end_dt] 内全部事件
--             每个 PK 取 __cdc_seq 字典序最大的一条（最新状态）
-- 5. 幂等保证：同一批数据重跑结果一致（UPSERT 覆盖 + ROW_NUMBER 去重）
-- 6. 适用场景：
--    • 维度表同步（低频更新、需要最新全量状态）
--    • 查询侧需要最新快照的 OLAP 场景（非历史回溯）
-- ============================================================
--
-- 【调度参数】
-- ${incremental_start_dt}  = 增量起始日期，格式 YYYY-MM-DD
-- ${incremental_end_dt}    = 增量结束日期，格式 YYYY-MM-DD
-- 常规 T+1：start = end = yesterday
-- 批量回填：start/end 覆盖多天范围
-- ============================================================
--
-- 【字段类型覆盖】
-- 本 Demo 表覆盖以下 StarRocks 列类型：
--   BIGINT, INT, FLOAT, DOUBLE, DECIMAL(8,2),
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
-- （仅首次执行，已有则跳过）
CREATE EXTERNAL CATALOG IF NOT EXISTS iceberg_ods_catalog
PROPERTIES (
    "type" = "iceberg",
    "iceberg.catalog.type" = "rest",
    "iceberg.catalog.uri" = "https://<databricks-workspace-url>/api/2.1/unity-catalog/iceberg",
    "iceberg.catalog.oauth2-server-uri" = "https://<databricks-workspace-url>/oidc/v1/token",
    "iceberg.catalog.credential" = "<client_id>:<client_secret>",
    "iceberg.catalog.warehouse" = "lute_edw"
);


-- ============ 第二步：创建 StarRocks 镜像目标表（Primary Key 模型）============
-- Primary Key 模型天然支持 UPSERT（相同 PK 行自动覆盖）
-- 新增 __is_deleted / __deleted_at 用于软删除标记
CREATE TABLE IF NOT EXISTS dw.ods_cdc_lute_app__t_device_session_cur (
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
    __cdc_ts            BIGINT          COMMENT 'CDC 事件时间戳（毫秒）',
    __is_deleted        BOOLEAN         COMMENT '物理删除标记 TRUE=源端已DELETE',
    __deleted_at        BIGINT          COMMENT '物理删除时间戳（DELETE 事件的 __cdc_ts）'
) PRIMARY KEY (id)
DISTRIBUTED BY HASH(id) BUCKETS 8
PROPERTIES (
    "replication_num" = "3",
    "enable_persistent_index" = "true"
);


-- ============================================================
-- 第三步：增量合并（定时调度执行）
-- 统一用一条 INSERT INTO（UPSERT）处理所有 op 类型：
--   op IN ('c','r','u') → __is_deleted = FALSE
--   op = 'd'            → __is_deleted = TRUE, __deleted_at = __cdc_ts
--
-- 注意事项：
-- 1. __cdc_seq 是 binlog 位点字符串，不可转 BIGINT，用字典序排序
-- 2. IFNULL(__cdc_seq, '0') 防御 NULL 值，确保排序确定性
-- 3. event_type/status/duration 等源表已是 int/long，无需 CAST
-- 4. temperature 在 Iceberg 中是 double，StarRocks 自动映射为 DOUBLE
-- 5. power_consumption 源为 decimal，StarRocks 映射为 DECIMAL(8,2)
-- 6. 无分区表，重跑即全量覆盖对应 PK 行，天然幂等
-- 7. start_time/end_time/last_active_time 源表为 timestamptz，自动映射为 DATETIME，无需 CAST
-- 8. create_time/update_time 源表为 STRING（Debezium CDC 序列化），需显式 CAST 为 DATETIME
-- ============================================================

INSERT INTO dw.ods_cdc_lute_app__t_device_session_cur
    (id, app_id, uid, device_id, sn, event_type, usage_mode, duration,
     left_volume, right_volume, temperature, power_consumption,
     start_time, end_time, last_active_time,
     ip_address, firmware_version, metadata,
     status, deleted, create_time, update_time,
     __cdc_ts, __is_deleted, __deleted_at)
WITH ranked_events AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY id
               ORDER BY IFNULL(__cdc_seq, '0') DESC
           ) AS rn
    FROM   iceberg_ods_catalog.ods.ods_lute_app__t_device_session_i003_hi
    WHERE  __s3_part_dt >= '${incremental_start_dt}'
      AND  __s3_part_dt <= '${incremental_end_dt}'
      AND  id IS NOT NULL
),
latest_per_pk AS (
    SELECT * FROM ranked_events WHERE rn = 1
)
SELECT id, app_id, uid, device_id, sn, event_type, usage_mode, duration,
       left_volume, right_volume, temperature, power_consumption,
       start_time,                                                   -- timestamptz → DATETIME 自动映射
       end_time,                                                     -- timestamptz → DATETIME 自动映射
       last_active_time,                                             -- timestamptz → DATETIME 自动映射
       ip_address, firmware_version, metadata,
       status, deleted,
       CAST(create_time AS DATETIME)                                 AS create_time,   -- STRING → DATETIME
       CAST(update_time AS DATETIME)                                 AS update_time,   -- STRING → DATETIME
       __cdc_ts,
       CASE WHEN __cdc_op = 'd' THEN TRUE  ELSE FALSE END           AS __is_deleted,
       CASE WHEN __cdc_op = 'd' THEN __cdc_ts ELSE CAST(NULL AS BIGINT) END AS __deleted_at
FROM   latest_per_pk;


-- ============ 下游查询示例 ============

-- 查询当前有效记录（排除物理删除）
-- SELECT * FROM dw.ods_cdc_lute_app__t_device_session_cur
-- WHERE __is_deleted = FALSE;

-- 创建视图简化下游使用
-- CREATE VIEW dw.v_lute_app__t_device_session AS
-- SELECT * FROM dw.ods_cdc_lute_app__t_device_session_cur
-- WHERE __is_deleted = FALSE;


-- ============ 调度配置 ============
-- 触发时间：每天凌晨（如 03:00），待 ODS 数据就绪后执行
-- 参数注入：
--   incremental_start_dt = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
--   incremental_end_dt   = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
-- 批量回填示例：start='2026-01-01', end='2026-01-31' 一次追平一个月
--
-- 示例 (StarRocks 内置 Task):
-- SUBMIT TASK mirror_merge_device_session
-- SCHEDULE EVERY(INTERVAL 1 DAY)
-- AS <上述 INSERT 语句>;
