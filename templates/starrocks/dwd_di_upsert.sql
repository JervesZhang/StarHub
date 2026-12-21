-- DWD _di 日增量写入（T+1；窗口内按 PK 折叠为最新一条）
INSERT INTO ${business_project_db}.ods_cdc_${src_schema}__${table}_${src_instance}_di (
    ds, order_id, amount, status,
    __cdc_op, __cdc_ts, __cdc_seq, __is_deleted, __etl_ts
)
SELECT
    str_to_date('${bizdate}', '%Y%m%d') AS ds,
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
        order_id, amount, status, __cdc_op, __cdc_ts, __cdc_seq,
        row_number() OVER (PARTITION BY order_id ORDER BY __cdc_seq DESC) AS rn
    FROM ingestion_cdc.ods_${src_schema}__${table}_${src_instance}_hi
    WHERE __oss_part_ts >= str_to_date('${bizdate}', '%Y%m%d')
      AND __oss_part_ts <  date_add(str_to_date('${bizdate}', '%Y%m%d'), INTERVAL 1 DAY)
) s
WHERE s.rn = 1;
