-- DWD _df 日全量滚动：昨日快照 ∪ 当日 ODS → 按 PK 取最新
-- 首次无昨日快照：将 today_events 谓词改为 __oss_part_ts < date_add(..., 1 DAY)
INSERT INTO ${business_project_db}.ods_cdc_${src_schema}__${table}_${src_instance}_df (
    ds, order_id, amount, status,
    __cdc_op, __cdc_ts, __cdc_seq, __is_deleted, __etl_ts
)
WITH prev_snapshot AS (
    SELECT
        order_id, amount, status, __cdc_op, __cdc_ts, __cdc_seq, __is_deleted,
        '0' AS __cdc_seq_proxy, 0 AS src_priority
    FROM ${business_project_db}.ods_cdc_${src_schema}__${table}_${src_instance}_df
    WHERE ds = date_sub(str_to_date('${bizdate}', '%Y%m%d'), INTERVAL 1 DAY)
),
today_events AS (
    SELECT
        order_id, amount, status, __cdc_op, __cdc_ts, __cdc_seq,
        CASE WHEN __cdc_op = 'd' THEN 1 ELSE 0 END AS __is_deleted,
        ifnull(__cdc_seq, '0') AS __cdc_seq_proxy,
        1 AS src_priority
    FROM (
        SELECT
            order_id, amount, status, __cdc_op, __cdc_ts, __cdc_seq,
            row_number() OVER (PARTITION BY order_id ORDER BY __cdc_seq DESC) AS rn
        FROM ingestion_cdc.ods_${src_schema}__${table}_${src_instance}_hi
        WHERE __oss_part_ts >= str_to_date('${bizdate}', '%Y%m%d')
          AND __oss_part_ts <  date_add(str_to_date('${bizdate}', '%Y%m%d'), INTERVAL 1 DAY)
    ) t
    WHERE rn = 1
),
ranked AS (
    SELECT *,
           row_number() OVER (
               PARTITION BY order_id
               ORDER BY src_priority DESC, __cdc_seq_proxy DESC
           ) AS rn
    FROM (
        SELECT * FROM today_events
        UNION ALL
        SELECT * FROM prev_snapshot
    ) u
)
SELECT
    str_to_date('${bizdate}', '%Y%m%d') AS ds,
    order_id, amount, status, __cdc_op, __cdc_ts, __cdc_seq, __is_deleted,
    current_timestamp()
FROM ranked
WHERE rn = 1;
