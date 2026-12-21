-- DWD _chain 增量（同一任务内按序执行；补数须按小时升序）
-- 哨兵失效时间：9999-12-31 23:59:59；__row_hash 覆盖 track_columns（空则非主键业务列）
-- 比较优先读已落库 __row_hash；历史行尚未回填时 coalesce 回退现算

-- Step 0：本周期 ODS 增量（每 PK 一条）
DROP TABLE IF EXISTS ${business_project_db}.tmp_${table}_${src_instance}_ods_delta_${bizdate}${bizhour};
CREATE TABLE ${business_project_db}.tmp_${table}_${src_instance}_ods_delta_${bizdate}${bizhour} AS
SELECT
    order_id,
    amount,
    status,
    __cdc_op,
    __cdc_ts,
    __cdc_seq,
    from_unixtime(__cdc_ts / 1000) AS event_ts,
    md5(concat(
        coalesce(cast(amount AS VARCHAR), ''),
        '|',
        coalesce(status, '')
    )) AS row_hash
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
) t
WHERE rn = 1;

-- Step 1：关闭需失效的当前行
UPDATE ${business_project_db}.ods_cdc_${src_schema}__${table}_${src_instance}_chain
SET
    eff_end_ts = d.event_ts,
    is_current = 0,
    __etl_ts = current_timestamp()
FROM ${business_project_db}.tmp_${table}_${src_instance}_ods_delta_${bizdate}${bizhour} d
INNER JOIN ${business_project_db}.ods_cdc_${src_schema}__${table}_${src_instance}_chain h
    ON h.order_id = d.order_id
   AND h.is_current = 1
WHERE d.__cdc_op = 'd'
   OR (
       d.__cdc_op IN ('c', 'u', 'r')
       AND (
           (h.__row_hash IS NOT NULL AND h.__row_hash <> d.row_hash)
           OR (
               h.__row_hash IS NULL
               AND md5(concat(
                   coalesce(cast(h.amount AS VARCHAR), ''),
                   '|',
                   coalesce(h.status, '')
               )) <> d.row_hash
           )
       )
   );

-- Step 2：插入新版本（不对 DELETE 插 is_current=1）
INSERT INTO ${business_project_db}.ods_cdc_${src_schema}__${table}_${src_instance}_chain (
    order_id, amount, status,
    __cdc_op, __cdc_ts, __cdc_seq,
    eff_start_ts, eff_end_ts, is_current, __row_hash, __etl_ts
)
SELECT
    d.order_id,
    d.amount,
    d.status,
    d.__cdc_op,
    d.__cdc_ts,
    d.__cdc_seq,
    d.event_ts AS eff_start_ts,
    cast('9999-12-31 23:59:59' AS DATETIME) AS eff_end_ts,
    1 AS is_current,
    d.row_hash AS __row_hash,
    current_timestamp()
FROM ${business_project_db}.tmp_${table}_${src_instance}_ods_delta_${bizdate}${bizhour} d
LEFT JOIN ${business_project_db}.ods_cdc_${src_schema}__${table}_${src_instance}_chain h
    ON h.order_id = d.order_id
   AND h.is_current = 1
WHERE d.__cdc_op IN ('c', 'u', 'r')
  AND (
      h.order_id IS NULL
      OR (
          (h.__row_hash IS NOT NULL AND h.__row_hash <> d.row_hash)
          OR (
              h.__row_hash IS NULL
              AND md5(concat(
                  coalesce(cast(h.amount AS VARCHAR), ''),
                  '|',
                  coalesce(h.status, '')
              )) <> d.row_hash
          )
      )
  );

-- Step 3：清理临时表
DROP TABLE IF EXISTS ${business_project_db}.tmp_${table}_${src_instance}_ods_delta_${bizdate}${bizhour};
