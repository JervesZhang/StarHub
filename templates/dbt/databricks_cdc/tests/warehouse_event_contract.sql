{{ config(severity='error') }}
-- Retain tombstones, including DELETE as the first observed event for a key.
select * from {{ ref('ods_warehouse') }}
where __cdc_op is null or __cdc_op not in ('c','r','u','d')
  or __is_deleted is null or __is_deleted <> (__cdc_op='d')
  or __cdc_ts_ms is null or __payload_hash is null
  or __source_epoch is null or __source_epoch < 1
  or __source_file_number is null or __source_file_number < 0
  or __source_pos is null or __source_pos < 0 or __source_row is null or __source_row < 0
  or __landing_hour is null or __landing_revision is null or __landing_revision < 1
