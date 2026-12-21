-- GENERATED example. Must pass actual Databricks P0; not engine-validated.
-- Worker reorders to target physical order; source identity mismatch fails the load.
INSERT INTO `lute_edw`.`ods_binlog`.`ods_sales__orders_mysql_a_hi` REPLACE WHERE `__landing_hour`='2026121409'
SELECT
  CASE WHEN p.op='d' THEN CAST((p.`before`.`id`) AS BIGINT) ELSE CAST((p.`after`.`id`) AS BIGINT) END AS `id`,
  CASE WHEN p.op='d' THEN CAST((p.`before`.`value`) AS STRING) ELSE CAST((p.`after`.`value`) AS STRING) END AS `value`,
  '2026121409' AS `__landing_hour`,
  1 AS `__landing_revision`,
  1 AS `__source_epoch`,
  CASE WHEN p.source.file RLIKE '^mysql\\-bin\\.[0-9]+$' THEN CAST(regexp_extract(p.source.file,'([0-9]+)$',1) AS BIGINT) ELSE CAST(raise_error('source binlog lineage mismatch') AS BIGINT) END AS `__source_file_number`,
  CAST(p.source.pos AS BIGINT) AS `__source_pos`,
  CAST((p.source.row) AS BIGINT) AS `__source_row`,
  CASE WHEN p.source.name='cdc.mysql_a' AND p.source.db='sales' AND p.source.table='orders' THEN CAST(p.op AS STRING) ELSE CAST(raise_error('source identity mismatch') AS STRING) END AS `__cdc_op`,
  CAST(p.source.ts_ms AS BIGINT) AS `__cdc_ts_ms`,
  sha2(to_json(named_struct('payload',named_struct('after',p.`after`,'before',p.`before`,'op',p.`op`,'source',p.`source`),'physical_schema','{"fields":[{"name":"before","type":{"fields":[{"name":"id","type":"long"},{"name":"value","type":"string"}],"type":"struct"}},{"name":"after","type":{"fields":[{"name":"id","type":"long"},{"name":"value","type":"string"}],"type":"struct"}},{"name":"op","type":"string"},{"name":"source","type":{"fields":[{"name":"name","type":"string"},{"name":"db","type":"string"},{"name":"table","type":"string"},{"name":"file","type":"string"},{"name":"pos","type":"long"},{"name":"row","type":"integer"},{"name":"ts_ms","type":"long"}],"type":"struct"}}],"type":"struct"}','present_columns',CASE WHEN p.op='d' THEN array('id','value') ELSE array('id','value') END),map('ignoreNullFields','false')),256) AS `__payload_hash`,
  's3://example/workspace/data_integration/cdc/mysql_a/sales/cdc.mysql_a.sales.orders/hr=2026121409/cdc.mysql_a.sales.orders+0+1.parquet' AS `__input_file`,
  CASE WHEN p.op='d' THEN array('id','value') ELSE array('id','value') END AS `__present_columns`
FROM read_files('s3://example/workspace/data_integration/cdc/mysql_a/sales/cdc.mysql_a.sales.orders/hr=2026121409/cdc.mysql_a.sales.orders+0+1.parquet', format=>'parquet', schema=>'`before` STRUCT<`id`:BIGINT,`value`:STRING>,`after` STRUCT<`id`:BIGINT,`value`:STRING>,`op` STRING,`source` STRUCT<`name`:STRING,`db`:STRING,`table`:STRING,`file`:STRING,`pos`:BIGINT,`row`:INT,`ts_ms`:BIGINT>', mode=>'FAILFAST') AS p;
