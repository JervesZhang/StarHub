-- ============================================================
-- StarRocks CDC ODS 事件流 → DWD 历史拉链（SCD Type 2，后缀 _chain）
-- 模式：SCD2 Chain — 无时间分区；同 PK 多版本 + eff_start/end + is_current
-- 对应文档：入仓实践 4.4.2 历史拉链
-- 源表：iceberg_ods_catalog.ods.ods_lute_app__t_device_session_i003_hi
-- 目标：dw.ods_cdc_lute_app__t_device_session_chain
-- 以 t_device_session（设备使用会话记录）为例 (PK = id)
-- ============================================================
--
-- ============================================================
-- 【四种 DWD 形态对照】
--   01 _cur          ：当前态镜像（SCD1），无时间分区
--   02 _di / 可推 _hi ：分区增量（稀疏）
--   03 _df / 可推 _hf ：分区全量快照（密集）；勿与本文件混淆
--   05 本文件 _chain ：历史拉链（SCD2）
-- ============================================================
--
-- 【设计说明】
-- 1. Duplicate Key(id, eff_start_ts)；左闭右开 [eff_start_ts, eff_end_ts)
-- 2. 当前行：eff_end_ts = 9999-12-31 23:59:59 且 is_current = 1
-- 3. 变更检测：row_hash(status, duration, usage_mode)，避免逐列 OR 漏判
-- 4. DELETE：仅关链，不插入 is_current=1 新行
-- 5. 补数须按时间升序；同窗口重跑先 DROP 临时表再建
-- ============================================================
--
-- 【调度参数】
-- ${incremental_start_dt} / ${incremental_end_dt} = YYYY-MM-DD
-- 常规 T+1：start = end = yesterday
-- ============================================================


CREATE EXTERNAL CATALOG IF NOT EXISTS iceberg_ods_catalog
PROPERTIES (
    "type" = "iceberg",
    "iceberg.catalog.type" = "rest",
    "iceberg.catalog.uri" = "https://<databricks-workspace-url>/api/2.1/unity-catalog/iceberg",
    "iceberg.catalog.oauth2-server-uri" = "https://<databricks-workspace-url>/oidc/v1/token",
    "iceberg.catalog.credential" = "<client_id>:<client_secret>",
    "iceberg.catalog.warehouse" = "lute_edw"
);


CREATE TABLE IF NOT EXISTS dw.ods_cdc_lute_app__t_device_session_chain (
    id                  BIGINT          COMMENT '主键',
    app_id              VARCHAR(32)     COMMENT '应用标识',
    uid                 BIGINT          COMMENT '用户ID',
    device_id           BIGINT          COMMENT '设备ID',
    sn                  VARCHAR(64)     COMMENT '设备序列号',
    event_type          INT             COMMENT '事件类型',
    usage_mode          VARCHAR(20)     COMMENT '使用模式',
    duration            INT             COMMENT '使用时长（秒）',
    status              INT             COMMENT '状态',
    __cdc_op            VARCHAR(8)      COMMENT '产生该版本的事件 op',
    __cdc_ts            BIGINT          COMMENT '产生该版本的事件 ts_ms',
    __cdc_seq           VARCHAR(128)    COMMENT '产生该版本的事件序',
    eff_start_ts        DATETIME        COMMENT '版本生效时间（含）',
    eff_end_ts          DATETIME        COMMENT '版本失效时间（不含）；当前行=哨兵',
    is_current          TINYINT         COMMENT '1=当前有效；0=历史',
    __etl_ts            DATETIME        DEFAULT CURRENT_TIMESTAMP
)
DUPLICATE KEY(id, eff_start_ts)
DISTRIBUTED BY HASH(id) BUCKETS 8
PROPERTIES ("replication_num" = "3");


-- ------------------------------------------------------------------
-- Step 0：本周期 ODS 增量（每 PK 一条）
-- ------------------------------------------------------------------
DROP TABLE IF EXISTS dw.tmp_device_session_ods_delta;
CREATE TABLE dw.tmp_device_session_ods_delta AS
SELECT
    id,
    app_id,
    uid,
    device_id,
    sn,
    event_type,
    usage_mode,
    duration,
    status,
    __cdc_op,
    __cdc_ts,
    __cdc_seq,
    FROM_UNIXTIME(__cdc_ts / 1000) AS event_ts,
    md5(concat(
        coalesce(cast(status AS VARCHAR), ''),
        '|',
        coalesce(cast(duration AS VARCHAR), ''),
        '|',
        coalesce(usage_mode, '')
    )) AS row_hash
FROM (
    SELECT
        id, app_id, uid, device_id, sn, event_type, usage_mode, duration, status,
        __cdc_op, __cdc_ts, __cdc_seq,
        ROW_NUMBER() OVER (PARTITION BY id ORDER BY IFNULL(__cdc_seq, '0') DESC) AS rn
    FROM iceberg_ods_catalog.ods.ods_lute_app__t_device_session_i003_hi
    WHERE __s3_part_dt >= '${incremental_start_dt}'
      AND __s3_part_dt <= '${incremental_end_dt}'
      AND id IS NOT NULL
) t
WHERE rn = 1;


-- ------------------------------------------------------------------
-- Step 1：关闭需失效的当前行
-- ------------------------------------------------------------------
UPDATE dw.ods_cdc_lute_app__t_device_session_chain
SET
    eff_end_ts = d.event_ts,
    is_current = 0,
    __etl_ts = CURRENT_TIMESTAMP()
FROM dw.tmp_device_session_ods_delta d
INNER JOIN dw.ods_cdc_lute_app__t_device_session_chain h
    ON h.id = d.id
   AND h.is_current = 1
WHERE d.__cdc_op = 'd'
   OR (
       d.__cdc_op IN ('c', 'u', 'r')
       AND md5(concat(
           coalesce(cast(h.status AS VARCHAR), ''),
           '|',
           coalesce(cast(h.duration AS VARCHAR), ''),
           '|',
           coalesce(h.usage_mode, '')
       )) <> d.row_hash
   );


-- ------------------------------------------------------------------
-- Step 2：插入新版本（不对 DELETE 插 is_current=1）
-- ------------------------------------------------------------------
INSERT INTO dw.ods_cdc_lute_app__t_device_session_chain (
    id, app_id, uid, device_id, sn, event_type, usage_mode, duration, status,
    __cdc_op, __cdc_ts, __cdc_seq,
    eff_start_ts, eff_end_ts, is_current, __etl_ts
)
SELECT
    d.id,
    d.app_id,
    d.uid,
    d.device_id,
    d.sn,
    d.event_type,
    d.usage_mode,
    d.duration,
    d.status,
    d.__cdc_op,
    d.__cdc_ts,
    d.__cdc_seq,
    d.event_ts AS eff_start_ts,
    CAST('9999-12-31 23:59:59' AS DATETIME) AS eff_end_ts,
    1 AS is_current,
    CURRENT_TIMESTAMP()
FROM dw.tmp_device_session_ods_delta d
LEFT JOIN dw.ods_cdc_lute_app__t_device_session_chain h
    ON h.id = d.id
   AND h.is_current = 1
WHERE d.__cdc_op IN ('c', 'u', 'r')
  AND (
      h.id IS NULL
      OR md5(concat(
          coalesce(cast(h.status AS VARCHAR), ''),
          '|',
          coalesce(cast(h.duration AS VARCHAR), ''),
          '|',
          coalesce(h.usage_mode, '')
      )) <> d.row_hash
  );


DROP TABLE IF EXISTS dw.tmp_device_session_ods_delta;


-- ============ 查询示例 ============
-- 当前有效行
-- SELECT * FROM dw.ods_cdc_lute_app__t_device_session_chain WHERE is_current = 1;
--
-- 某时刻 T 的有效版本（左闭右开）
-- SELECT *
-- FROM dw.ods_cdc_lute_app__t_device_session_chain
-- WHERE eff_start_ts <= '2026-05-27 10:30:00'
--   AND eff_end_ts > '2026-05-27 10:30:00';
