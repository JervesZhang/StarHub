-- CANDIDATE CONTENT ONLY: CONTENT_ONLY_NOT_WIRED_NOT_AUTHORIZED.
-- UTC; example identifiers/hours only. Never execute this file directly.
-- Requires independently verified complete baseline/history, all responsible
-- done/revisions, schema/Managed target/physical column order and prewrite guard.
-- No previous-day di/df initialization op=r seed; no Cloud/runtime integration.
-- Keep tombstones. Empty SELECT must still replace the requested partition.
-- Read-only preflights must return ZERO rows before an authorized write:
-- preflight 1
SELECT 1 FROM (SELECT * FROM `c`.`binlog`.`orders` WHERE __landing_hour>='2026120100' AND __landing_hour<='2026121423') AS events WHERE `id` IS NULL OR __cdc_op IS NULL OR __cdc_op NOT IN ('c','u','d','r') OR `__source_file_number` IS NULL OR `__source_pos` IS NULL OR `__source_row` IS NULL OR `__source_epoch` IS NULL OR `__cdc_ts_ms` IS NULL OR `__payload_hash` IS NULL OR __source_epoch<1 OR `__source_file_number`<0 OR `__source_pos`<0 OR `__source_row`<0 OR `__cdc_ts_ms`<0 OR __present_columns IS NULL OR __landing_revision IS NULL OR __landing_revision<1;

-- preflight 2
SELECT 1 FROM (SELECT * FROM `c`.`binlog`.`orders` WHERE __landing_hour>='2026120100' AND __landing_hour<='2026121423') AS scoped_events GROUP BY `id`,__source_epoch,__source_file_number,__source_pos,__source_row HAVING count(DISTINCT __payload_hash)>1 UNION ALL SELECT 1 FROM (SELECT * FROM `c`.`binlog`.`orders` WHERE __landing_hour>='2026120100' AND __landing_hour<='2026121423') AS scoped_stream WHERE __cdc_op<>'r' GROUP BY __source_epoch,__source_file_number,__source_pos,__source_row HAVING count(DISTINCT __payload_hash)>1;

-- preflight 3
SELECT 1 FROM (SELECT __cdc_op,row_number() OVER (PARTITION BY `id`,__source_epoch ORDER BY __source_epoch,__source_file_number,__source_pos,__source_row) AS __epoch_first,lag(__cdc_op) OVER (PARTITION BY `id`,__source_epoch ORDER BY __source_epoch,__source_file_number,__source_pos,__source_row) AS __previous_op FROM (SELECT *,row_number() OVER (PARTITION BY `id`,__source_epoch,__source_file_number,__source_pos,__source_row ORDER BY __landing_hour DESC,__landing_revision DESC,__input_file DESC) AS __duplicate FROM (SELECT * FROM `c`.`binlog`.`orders` WHERE __landing_hour>='2026120100' AND __landing_hour<='2026121423') AS history_events) AS ranked_history WHERE __duplicate=1) AS lifecycle_history WHERE __cdc_op='u' AND (__epoch_first=1 OR __previous_op='d');

-- preflight 4
SELECT 1 FROM (
SELECT '2026121423' AS `dh`,`id`,`value`,`__landing_hour`,`__landing_revision`,`__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row`,`__cdc_op`,`__cdc_ts_ms`,`__payload_hash`,`__input_file`,`__is_deleted`
FROM (
WITH ranked AS (SELECT *,row_number() OVER (PARTITION BY `id`,`__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row` ORDER BY __landing_hour DESC,__landing_revision DESC,__input_file DESC) AS __duplicate FROM (SELECT * FROM `c`.`binlog`.`orders` WHERE __landing_hour>='2026120100' AND __landing_hour<='2026121423') AS fixed_history),
deduplicated AS (SELECT * FROM ranked WHERE __duplicate=1),
normalized AS (SELECT *,sum(CASE WHEN __cdc_op IN ('c','r') THEN 1 ELSE 0 END) OVER (PARTITION BY `id`,__source_epoch ORDER BY `__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS __generation FROM deduplicated),
carried AS (SELECT (last_value(CASE WHEN array_contains(__present_columns,'id') THEN named_struct('value',`id`) END,true) OVER (PARTITION BY `id`,__source_epoch,__generation ORDER BY `__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)).value AS `id`,
(last_value(CASE WHEN array_contains(__present_columns,'value') THEN named_struct('value',`value`) END,true) OVER (PARTITION BY `id`,__source_epoch,__generation ORDER BY `__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)).value AS `value`,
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
SELECT `id`,`value`,`__landing_hour`,`__landing_revision`,`__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row`,`__cdc_op`,`__cdc_ts_ms`,`__payload_hash`,`__input_file`,`__is_deleted` FROM carried WHERE __latest=1
) AS replay_state WHERE EXISTS (SELECT 1 FROM (SELECT * FROM `c`.`binlog`.`orders` WHERE __landing_hour>='2026121423' AND __landing_hour<='2026121423') AS changed WHERE changed.`id`=replay_state.`id`)
) AS candidate_state WHERE `id` IS NULL OR __cdc_op IS NULL OR __cdc_op NOT IN ('c','u','d','r') OR __is_deleted IS NULL OR __is_deleted<>(__cdc_op='d') UNION ALL SELECT 1 FROM (
SELECT '2026121423' AS `dh`,`id`,`value`,`__landing_hour`,`__landing_revision`,`__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row`,`__cdc_op`,`__cdc_ts_ms`,`__payload_hash`,`__input_file`,`__is_deleted`
FROM (
WITH ranked AS (SELECT *,row_number() OVER (PARTITION BY `id`,`__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row` ORDER BY __landing_hour DESC,__landing_revision DESC,__input_file DESC) AS __duplicate FROM (SELECT * FROM `c`.`binlog`.`orders` WHERE __landing_hour>='2026120100' AND __landing_hour<='2026121423') AS fixed_history),
deduplicated AS (SELECT * FROM ranked WHERE __duplicate=1),
normalized AS (SELECT *,sum(CASE WHEN __cdc_op IN ('c','r') THEN 1 ELSE 0 END) OVER (PARTITION BY `id`,__source_epoch ORDER BY `__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS __generation FROM deduplicated),
carried AS (SELECT (last_value(CASE WHEN array_contains(__present_columns,'id') THEN named_struct('value',`id`) END,true) OVER (PARTITION BY `id`,__source_epoch,__generation ORDER BY `__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)).value AS `id`,
(last_value(CASE WHEN array_contains(__present_columns,'value') THEN named_struct('value',`value`) END,true) OVER (PARTITION BY `id`,__source_epoch,__generation ORDER BY `__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)).value AS `value`,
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
SELECT `id`,`value`,`__landing_hour`,`__landing_revision`,`__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row`,`__cdc_op`,`__cdc_ts_ms`,`__payload_hash`,`__input_file`,`__is_deleted` FROM carried WHERE __latest=1
) AS replay_state WHERE EXISTS (SELECT 1 FROM (SELECT * FROM `c`.`binlog`.`orders` WHERE __landing_hour>='2026121423' AND __landing_hour<='2026121423') AS changed WHERE changed.`id`=replay_state.`id`)
) AS candidate_state GROUP BY `dh`,`id` HAVING count(*)>1;

-- Partition replacement (separate physical commit, not cross-table atomic).
INSERT INTO `c`.`warehouse`.`orders_hi` REPLACE WHERE `dh`='2026121423'
SELECT '2026121423' AS `dh`,`id`,`value`,`__landing_hour`,`__landing_revision`,`__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row`,`__cdc_op`,`__cdc_ts_ms`,`__payload_hash`,`__input_file`,`__is_deleted`
FROM (
WITH ranked AS (SELECT *,row_number() OVER (PARTITION BY `id`,`__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row` ORDER BY __landing_hour DESC,__landing_revision DESC,__input_file DESC) AS __duplicate FROM (SELECT * FROM `c`.`binlog`.`orders` WHERE __landing_hour>='2026120100' AND __landing_hour<='2026121423') AS fixed_history),
deduplicated AS (SELECT * FROM ranked WHERE __duplicate=1),
normalized AS (SELECT *,sum(CASE WHEN __cdc_op IN ('c','r') THEN 1 ELSE 0 END) OVER (PARTITION BY `id`,__source_epoch ORDER BY `__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS __generation FROM deduplicated),
carried AS (SELECT (last_value(CASE WHEN array_contains(__present_columns,'id') THEN named_struct('value',`id`) END,true) OVER (PARTITION BY `id`,__source_epoch,__generation ORDER BY `__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)).value AS `id`,
(last_value(CASE WHEN array_contains(__present_columns,'value') THEN named_struct('value',`value`) END,true) OVER (PARTITION BY `id`,__source_epoch,__generation ORDER BY `__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)).value AS `value`,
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
SELECT `id`,`value`,`__landing_hour`,`__landing_revision`,`__source_epoch`,`__source_file_number`,`__source_pos`,`__source_row`,`__cdc_op`,`__cdc_ts_ms`,`__payload_hash`,`__input_file`,`__is_deleted` FROM carried WHERE __latest=1
) AS replay_state WHERE EXISTS (SELECT 1 FROM (SELECT * FROM `c`.`binlog`.`orders` WHERE __landing_hour>='2026121423' AND __landing_hour<='2026121423') AS changed WHERE changed.`id`=replay_state.`id`);
