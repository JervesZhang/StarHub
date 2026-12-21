-- DWD _cur 增量 UPSERT（小时调度；Primary Key INSERT 即 Upsert）
-- 仅写入本小时 __cdc_seq >= 仓内已有值的行，避免乱序补数回退当前态
INSERT INTO ${business_project_db}.ods_cdc_${src_schema}__${table}_${src_instance}_cur (
    order_id, amount, status,
    __cdc_op, __cdc_ts, __cdc_seq, __is_deleted, __etl_ts
)
SELECT
    s.order_id,
    s.amount,
    s.status,
    s.__cdc_op,
    s.__cdc_ts,
    s.__cdc_seq,
    CASE WHEN s.__cdc_op = 'd' THEN 1 ELSE 0 END AS __is_deleted,
    current_timestamp()
FROM (
    SELECT
        order_id,
        amount,
        status,
        __cdc_op,
        __cdc_ts,
        __cdc_seq,
        row_number() OVER (PARTITION BY order_id ORDER BY __cdc_seq DESC) AS rn
    FROM ingestion_cdc.ods_${src_schema}__${table}_${src_instance}_hi
    WHERE __oss_part_ts = str_to_date('${bizdate}${bizhour}', '%Y%m%d%H')
) s
LEFT JOIN ${business_project_db}.ods_cdc_${src_schema}__${table}_${src_instance}_cur d
  ON d.order_id = s.order_id
WHERE s.rn = 1
  AND (d.order_id IS NULL OR s.__cdc_seq >= d.__cdc_seq);
