-- GENERATED example. Replace identifiers/columns from verified metadata; never replay MySQL DDL.

-- Worker reorders SELECT to actual target physical order before dbt execution.

-- Requires complete retained ODS history from a certified baseline. Tombstones are retained.
-- Before INSERT, execute full-history event + warehouse_lifecycle_query guards.
-- First UPDATE per PK/source epoch, or UPDATE after DELETE without CREATE/READ, blocks.
-- This INSERT alone does not enforce prewrite guards or certify completeness.

INSERT INTO `lute_edw`.`ods_warehouse`.`ods_cdc_orders_cur` REPLACE WHERE true

WITH ranked AS (SELECT *,row_number() OVER (PARTITION BY `id`,`__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row` ORDER BY __landing_hour DESC,__landing_revision DESC,__input_file DESC) AS __duplicate FROM `lute_edw`.`ods_binlog`.`ods_sales__orders_mysql_a_hi`),

deduplicated AS (SELECT * FROM ranked WHERE __duplicate=1),

normalized AS (SELECT *,sum(CASE WHEN __cdc_op IN ('c','r') THEN 1 ELSE 0 END) OVER (PARTITION BY `id` ORDER BY `__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS __generation FROM deduplicated),

carried AS (SELECT (last_value(CASE WHEN array_contains(__present_columns,'id') THEN named_struct('value',`id`) END,true) OVER (PARTITION BY `id`,__generation ORDER BY `__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)).value AS `id`,

(last_value(CASE WHEN array_contains(__present_columns,'value') THEN named_struct('value',`value`) END,true) OVER (PARTITION BY `id`,__generation ORDER BY `__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)).value AS `value`,

`__landing_hour`,

`__landing_revision`,

`__source_epoch`,

`__source_file_number`,

`__source_pos`,

`__source_row`,

`__cdc_op`,

`__cdc_ts_ms`,

`__payload_hash`,

`__input_file`,

(__cdc_op='d') AS __is_deleted,

row_number() OVER (PARTITION BY `id` ORDER BY `__source_epoch` DESC,`__source_file_number` DESC,`__source_pos` DESC,`__source_row` DESC) AS __latest FROM normalized)

SELECT `id`,`value`,`__landing_hour`,`__landing_revision`,`__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row`,`__cdc_op`,`__cdc_ts_ms`,`__payload_hash`,`__input_file`,`__is_deleted` FROM carried WHERE __latest=1;

