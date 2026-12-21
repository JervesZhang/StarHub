-- ============================================================
-- StarRocks CDC ODS 事件流 → DWD 每日增量归档表（Duplicate Key，可选）
-- 模式：Daily Incremental Archive — 保留全部 CDC 事件明细，不去重不覆盖
-- 对应文档：非标准四形态；接近 ODS，一般不必再建 DWD（见 4.4.3 说明）
-- 源表：iceberg_ods_catalog.ods.ods_lute_app__t_device_session_i003_hi
-- 目标：dw.ods_cdc_lute_app__t_device_session_event_di
-- 以 t_device_session（设备使用会话记录）为例 — 假设无业务主键
-- ============================================================
--
-- ============================================================
-- 【设计说明】
-- 1. 表模型：Duplicate Key（明细模型），非 Primary Key
--    • 所有写入行原样保留，不做 UPSERT 覆盖
--    • 适合保存完整 CDC 事件流（c/u/d 全部留存），支持事件溯源和审计
-- 2. 分区字段：ds DATE = ODS 业务日期（__s3_part_dt），每天写入独立分区
-- 3. 幂等保证：INSERT OVERWRITE 按分区覆盖写入
--    • 同一 ${p_dt} 重跑会整体替换该日分区数据，天然幂等
--    • 不同于 Primary Key 的行级 UPSERT，这里是分区级覆盖
-- 4. 无去重：不使用 ROW_NUMBER()，当天所有 CDC 事件全部保留
--    • 下游可按 __cdc_seq 回放完整变更历史
-- 5. 回填/补跑：手动传入 p_dt 参数即可重跑任意历史日期
-- 6. 与标准四形态的区别：
--    • 01 _cur / 02 _di / 03 _df / 05 _chain 为推荐 DWD 形态
--    • 本表保留全部 CDC 事件（不去重），与 ODS 高度重叠，仅审计/回放需要时选用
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
--
-- 【Init 与 Streaming 重叠去重说明】
-- CDC 场景下，流式接入过程中触发 full init（全量快照），ODS 同一天分区中会同时
-- 存在 streaming 事件（op='c'/'u'/'d'）和 init 记录（op='r'），导致数据重复。
--
-- 关键前提：
--   • __cdc_seq 是全局时序的（字典序 = 时间序），无论 init 还是 streaming
--   • Init 在某个 binlog 位点触发快照，所有 'r' 记录共享同一个 __cdc_seq
--   • 因此：init 'r' 的 __cdc_seq > 所有在 init 之前产生的 streaming 事件的 __cdc_seq
--
-- 去重策略（Step 4B）— 基于 __cdc_seq 时序，无需业务键：
--   • Init 是一致性快照 → 快照之前的 streaming 事件已被 init 完整包含
--   • 丢弃 __cdc_seq < init 边界的 streaming 事件（已被快照覆盖）
--   • 保留全部 init 'r' 记录（完整状态快照）
--   • 保留 __cdc_seq > init 边界的 streaming 事件（快照之后的新增变更）
--   • 优势：不依赖业务键，无主键表也可精确去重
--
-- Primary Key 模型（02_di / 03_df）为何无需此逻辑：
--   ROW_NUMBER() OVER (PARTITION BY id ORDER BY __cdc_seq DESC) 取最新一条，
--   init 的 'r' __cdc_seq > 历史 streaming → 自然胜出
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


-- ============ 第二步：建表 DUPLICATE KEY (__cdc_seq)，按天分区 ============
-- 【排序键设计思路】
--   • 本表为无业务主键场景（源表没有类 ID 字段）
--   • DUPLICATE KEY 定义物理存储排序，可省略（默认取前 3 列），
--     但显式指定 __cdc_seq 有以下收益：
--       - 分区内数据按事件时序物理排列
--       - 顺序回放查询（ORDER BY __cdc_seq）零额外排序开销
--       - Step 4B 的 >= boundary 过滤可利用有序性提前终止扫描
--   • DISTRIBUTED BY RANDOM：无业务键无法 HASH，使用随机分布均匀打散
--     避免数据倾斜（无键 HASH 所有行进同一桶）
--
-- 【关于 DUPLICATE KEY 的选型】
--   | 场景                    | DUPLICATE KEY 建议                        |
--   |------------------------|------------------------------------------|
--   | 有业务键（如 id）        | DUPLICATE KEY (id, __cdc_seq)            |
--   | 有高基数维度（如 uid）   | DUPLICATE KEY (uid, __cdc_seq)           |
--   | 完全无键                | DUPLICATE KEY (__cdc_seq) 或省略不写       |
--   | 省略不写                | 默认取建表列的前 3 列作为排序键             |
CREATE TABLE IF NOT EXISTS dw.ods_cdc_lute_app__t_device_session_event_di (
    ds                  DATE            COMMENT '数据日期分区（业务日期 = ODS __s3_part_dt）',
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
    __cdc_op            VARCHAR(4)      COMMENT 'CDC 操作类型 c=create r=read u=update d=delete',
    __cdc_seq           STRING          COMMENT 'CDC binlog 位点序列号（字符串，字典序排序）',
    __cdc_ts            BIGINT          COMMENT 'CDC 事件时间戳（毫秒）'
) DUPLICATE KEY (__cdc_seq)
PARTITION BY RANGE (ds) (
    -- 动态分区自动创建，无需手动预建
)
DISTRIBUTED BY RANDOM BUCKETS 8
PROPERTIES (
    "replication_num" = "3",
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.start" = "-90",
    "dynamic_partition.end" = "3",
    "dynamic_partition.prefix" = "p"
);


-- ============================================================
-- 第三步：每日增量归档（每天 T+1 定时调度执行）
-- ${p_dt}：待处理日期，格式 YYYY-MM-DD
--
-- 注意事项：
-- 1. 使用 INSERT OVERWRITE 按分区覆盖写入，保证幂等
--    • 重跑同一天：先清空该分区 → 重新写入全部事件，结果一致
-- 2. Step 4A（常规）：不去重，保留全部 CDC 事件（c/u/d/r）
--    Step 4B（Init 去重）：基于 __cdc_seq 时序，丢弃被 init 覆盖的历史 streaming
-- 3. __cdc_op / __cdc_seq 原样保留，下游可按序回放变更
-- 4. dynamic_partition 开启时不允许手动 ADD PARTITION，需先禁用再添加再启用
-- 5. start_time/end_time/last_active_time 源表为 timestamptz，自动映射为 DATETIME，无需 CAST
-- 6. create_time/update_time 源表为 STRING（Debezium CDC 序列化），需显式 CAST 为 DATETIME
-- ============================================================

-- Step 1: 禁用动态分区（动态分区开启时不允许手动添加分区）
ALTER TABLE dw.ods_cdc_lute_app__t_device_session_event_di
SET ("dynamic_partition.enable" = "false");

-- Step 2: 手动补建当天分区
ALTER TABLE dw.ods_cdc_lute_app__t_device_session_event_di
ADD PARTITION IF NOT EXISTS p${p_dt}
VALUES [('${p_dt}'), (DATE_ADD('${p_dt}', INTERVAL 1 DAY)));

-- Step 3: 重新启用动态分区
ALTER TABLE dw.ods_cdc_lute_app__t_device_session_event_di
SET ("dynamic_partition.enable" = "true");


-- ============================================================
-- Step 4A：常规模式 — 不去重，保留全部 CDC 事件
-- 适用：正常 streaming 接入，无 init 重叠
-- ============================================================
INSERT OVERWRITE dw.ods_cdc_lute_app__t_device_session_event_di
PARTITION (p${p_dt})
    (ds, app_id, uid, device_id, sn, event_type, usage_mode, duration,
     left_volume, right_volume, temperature, power_consumption,
     start_time, end_time, last_active_time,
     ip_address, firmware_version, metadata,
     status, deleted, create_time, update_time,
     pt, __cdc_op, __cdc_seq, __cdc_ts)
SELECT '${p_dt}'                                                     AS ds,
       app_id, uid, device_id, sn, event_type, usage_mode, duration,
       left_volume, right_volume, temperature, power_consumption,
       start_time,                                                   -- timestamptz → DATETIME 自动映射
       end_time,                                                     -- timestamptz → DATETIME 自动映射
       last_active_time,                                             -- timestamptz → DATETIME 自动映射
       ip_address, firmware_version, metadata,
       status, deleted,
       CAST(create_time AS DATETIME)                                 AS create_time,   -- STRING → DATETIME
       CAST(update_time AS DATETIME)                                 AS update_time,   -- STRING → DATETIME
       NOW()                                                         AS pt,
       __cdc_op,                                                     -- 原样保留操作类型
       __cdc_seq,                                                    -- 原样保留 binlog 位点
       __cdc_ts                                                      -- 原样保留事件时间戳
FROM   iceberg_ods_catalog.ods.ods_lute_app__t_device_session_i003_hi
WHERE  __s3_part_dt = '${p_dt}';


-- ============================================================
-- Step 4B：Init 去重模式 — 基于 __cdc_seq 时序丢弃被 init 覆盖的历史 streaming
-- 适用：流式接入过程中触发了 full init，同一分区中 streaming 与 init 事件重叠
--
-- 【核心思路】
-- __cdc_seq 是全局时序的（字典序 = 时间序）：
--   • Init 在某个 binlog 位点 P 触发全量快照
--   • 所有 'r' 记录共享同一个 __cdc_seq = P（快照位点）
--   • 快照之前的 streaming 事件 __cdc_seq < P → 已被 init 快照完整包含 → 冗余
--   • 快照之后的 streaming 事件 __cdc_seq > P → init 未覆盖 → 需保留
--
-- 【去重逻辑】
-- 1. 找到 init 边界：取任意一条 'r' 记录的 __cdc_seq（所有 'r' 共享同一值）
-- 2. 保留全部 'r' 记录（完整一致性快照）
-- 3. 保留 __cdc_seq > init 边界的 streaming 事件（快照之后的新增变更）
-- 4. 丢弃 __cdc_seq < init 边界的 streaming 事件（已被快照覆盖）
--    （注意：__cdc_seq = 边界值的 streaming 事件 ≈ 与 init 同时发生，保留更安全）
--
-- 【优势】
-- • 不依赖业务键 — 无主键表也可精确去重
-- • 逻辑清晰：init 是时间点快照，之前的增量全部冗余
-- • 性能好：仅需一次聚合子查询，无窗口函数
--
-- 【前提条件】
-- • __cdc_seq 必须是全局时序可比的（字典序 = 时间序）
-- • Init 所有 'r' 记录的 __cdc_seq 相同且大于之前的 streaming 事件
-- • 如果 CDC connector 对 init/streaming 使用不同命名空间的 __cdc_seq
--   （导致无法字典序比较），则此方案不适用，需回退到 4A
-- ============================================================
/*
INSERT OVERWRITE dw.ods_cdc_lute_app__t_device_session_event_di
PARTITION (p${p_dt})
    (ds, app_id, uid, device_id, sn, event_type, usage_mode, duration,
     left_volume, right_volume, temperature, power_consumption,
     start_time, end_time, last_active_time,
     ip_address, firmware_version, metadata,
     status, deleted, create_time, update_time,
     pt, __cdc_op, __cdc_seq, __cdc_ts)
WITH
-- 读取当天全部 ODS 事件
all_events AS (
    SELECT *
    FROM   iceberg_ods_catalog.ods.ods_lute_app__t_device_session_i003_hi
    WHERE  __s3_part_dt = '${p_dt}'
),
-- 确定 init 边界：取 'r' 记录的 __cdc_seq（所有 'r' 共享同一值）
-- 如果当天没有 'r' 记录（纯 streaming），boundary 为 NULL → 不过滤任何记录
init_boundary AS (
    SELECT MAX(__cdc_seq) AS boundary_seq    -- MAX/MIN 均可，'r' 的 __cdc_seq 全部相同
    FROM   all_events
    WHERE  __cdc_op = 'r'
)
-- 输出逻辑：
--   • 全部 'r' 记录 → 保留（完整快照）
--   • streaming (c/u/d) 且 __cdc_seq >= boundary → 保留（快照后新增变更）
--   • streaming (c/u/d) 且 __cdc_seq < boundary  → 丢弃（已被快照覆盖）
--   • 无 init（boundary IS NULL）→ 全部保留（等价于 4A）
SELECT '${p_dt}'                                                     AS ds,
       a.app_id, a.uid, a.device_id, a.sn, a.event_type,
       a.usage_mode, a.duration,
       a.left_volume, a.right_volume, a.temperature, a.power_consumption,
       a.start_time,                                                 -- timestamptz → DATETIME 自动映射
       a.end_time,                                                   -- timestamptz → DATETIME 自动映射
       a.last_active_time,                                           -- timestamptz → DATETIME 自动映射
       a.ip_address, a.firmware_version, a.metadata,
       a.status, a.deleted,
       CAST(a.create_time AS DATETIME)                               AS create_time,   -- STRING → DATETIME
       CAST(a.update_time AS DATETIME)                               AS update_time,   -- STRING → DATETIME
       NOW()                                                         AS pt,
       a.__cdc_op,
       a.__cdc_seq,
       a.__cdc_ts
FROM   all_events a
CROSS JOIN init_boundary b
WHERE  a.__cdc_op = 'r'                                              -- 全部 init 快照记录保留
   OR  b.boundary_seq IS NULL                                        -- 无 init → 全部保留（降级为 4A）
   OR  IFNULL(a.__cdc_seq, '0') >= b.boundary_seq;                   -- streaming 仅保留 >= init 边界的
*/


-- ============================================================
-- 【Step 4A vs 4B 选择指南】
--
-- | 场景                           | 使用版本 | 原因                                    |
-- |-------------------------------|---------|----------------------------------------|
-- | 正常 T+1 调度（纯 streaming）   | 4A      | 无重叠，保留全部事件                      |
-- | Init 触发当天                   | 4B      | 丢弃被 init 覆盖的历史 streaming          |
-- | Init 后续天（已恢复纯 streaming）| 4A      | init 影响仅在触发当天分区                  |
-- | 始终安全模式                    | 4B      | 无 init 时 boundary IS NULL，自动降级为4A |
--
-- 实践建议：
-- • 4B 在无 init 时自动降级为 4A（boundary IS NULL），因此可始终使用 4B
-- • 性能开销极低：仅多一次 MAX() 聚合，无窗口函数
-- • 前提：__cdc_seq 必须全局时序可比（字典序 = 时间序）
--
-- 【数据流时间线示意】
--
--   streaming c/u/d       Init 触发 (snapshot)       streaming c/u/d
--   ──────────────────────┤ boundary_seq ├──────────────────────→
--        __cdc_seq < P    │  'r' records  │    __cdc_seq > P
--        （已被快照覆盖    │  (all share   │   （快照后新增变更
--          → 丢弃）       │   same seq=P) │     → 保留）
--                         │  （全部保留）  │
--
-- ============================================================


-- ============ 下游查询 / 使用场景 ============

-- 场景1：按时序回放某天全部事件（排序键 __cdc_seq 使得物理有序，减少排序开销）
-- SELECT * FROM dw.ods_cdc_lute_app__t_device_session_event_di
-- WHERE ds = '2026-05-27'
-- ORDER BY __cdc_seq;

-- 场景2：统计每日各操作类型事件量（数据质量监控）
-- SELECT ds, __cdc_op, COUNT(*) AS event_count
-- FROM dw.ods_cdc_lute_app__t_device_session_event_di
-- WHERE ds = '${p_dt}'
-- GROUP BY ds, __cdc_op;

-- 场景3：查找被删除的记录（审计用途）
-- SELECT * FROM dw.ods_cdc_lute_app__t_device_session_event_di
-- WHERE ds = '${p_dt}'
--   AND __cdc_op = 'd';

-- 场景4：检测 init 重叠（验证是否触发了 init）
-- 如果 __cdc_op='r' 的记录数异常高，说明当天触发了 init
-- SELECT __cdc_op, COUNT(*) AS cnt
-- FROM dw.ods_cdc_lute_app__t_device_session_event_di
-- WHERE ds = '${p_dt}'
-- GROUP BY __cdc_op;

-- 场景5：查看 init 边界位点及被丢弃的历史 streaming 数量
-- WITH boundary AS (
--     SELECT MAX(__cdc_seq) AS boundary_seq
--     FROM iceberg_ods_catalog.ods.ods_lute_app__t_device_session_i003_hi
--     WHERE __s3_part_dt = '${p_dt}' AND __cdc_op = 'r'
-- )
-- SELECT b.boundary_seq,
--        COUNT(*) AS discarded_streaming_count
-- FROM iceberg_ods_catalog.ods.ods_lute_app__t_device_session_i003_hi a
-- CROSS JOIN boundary b
-- WHERE a.__s3_part_dt = '${p_dt}'
--   AND a.__cdc_op IN ('c','u','d')
--   AND IFNULL(a.__cdc_seq, '0') < b.boundary_seq;


-- ============ 调度配置 ============
-- 触发时间：每天凌晨（如 01:30），待 ODS 当日数据就绪后执行
-- 参数注入：${p_dt} = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
-- 示例 (StarRocks 内置 Task):
-- SUBMIT TASK archive_device_session_events
-- SCHEDULE EVERY(INTERVAL 1 DAY)
-- AS <上述 Step 1-4 语句>;
--
-- 分区保留：dynamic_partition.start = -90，自动清理 90 天前的事件归档分区

-- ============ 补跑说明 ============
-- 手动补某一历史日期（以 2026-06-01 为例）：
--   1. 将 ${p_dt} 替换为 '2026-06-01'
--   2. 直接执行第三步的 Step 1-4A 或 4B
--   3. INSERT OVERWRITE 按分区覆盖保证幂等：重跑替换该日全部事件数据

-- ============ 模型选择对比 ============
-- | 维度             | Primary Key (02_di)         | Duplicate Key (本文件)      |
-- |-----------------|-----------------------------|-----------------------------|
-- | 写入语义         | UPSERT（相同 PK 覆盖）       | APPEND / OVERWRITE（全量保留）|
-- | 排序键           | PRIMARY KEY (ds, id)        | DUPLICATE KEY (__cdc_seq)   |
-- | 数据分布         | DISTRIBUTED BY HASH(id)     | DISTRIBUTED BY RANDOM       |
-- | 去重             | ROW_NUMBER 取最新一条        | 不去重(4A) / __cdc_seq截断(4B)|
-- | Init 处理        | __cdc_seq 字典序天然淘汰      | 找 init 边界丢弃之前的streaming|
-- | 是否需要业务键    | 是（PARTITION BY id）        | 否（纯靠 __cdc_seq 时序）    |
-- | 幂等方式         | 行级覆盖                     | 分区级 INSERT OVERWRITE     |
-- | 适用场景         | 状态查询、维度表              | 事件审计、变更回放、数据血缘   |
-- | __cdc_op 保留    | 仅保留最终状态                | 全部保留（c/u/d 完整链路）   |
-- | 存储开销         | 较小（每 PK 仅一行）          | 较大（同 PK 多行事件）       |
