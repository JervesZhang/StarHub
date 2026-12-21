{{ config(severity='error') }}
-- Snapshot read rows share binlog coordinates across PKs; stream rows do not.
-- Full-history preflight remains mandatory before warehouse rebuild.
with scoped as (
  select * from {{ ref('ods_binlog') }} where __landing_hour = '{{ var('cdc_hour') }}'
), malformed as (
  select 1 as violation from scoped
  where __cdc_op is null or __cdc_op not in ('c','r','u','d')
    or __cdc_ts_ms is null or __payload_hash is null
    or __source_epoch is null or __source_epoch < 1
    or __source_file_number is null or __source_file_number < 0
    or __source_pos is null or __source_pos < 0 or __source_row is null or __source_row < 0
  {% for key in var('cdc_primary_keys') %}
    or {{ adapter.quote(key) }} is null
  {% endfor %}
), conflicts as (
  select 1 as violation from scoped
  group by {% for key in var('cdc_primary_keys') %}{{ adapter.quote(key) }},{% endfor %}
    __source_epoch,__source_file_number,__source_pos,__source_row
  having count(distinct __payload_hash)>1
), stream_conflicts as (
  select 1 as violation from scoped where __cdc_op <> 'r'
  group by __source_epoch,__source_file_number,__source_pos,__source_row
  having count(distinct __payload_hash)>1
)
select * from malformed union all select * from conflicts union all select * from stream_conflicts
