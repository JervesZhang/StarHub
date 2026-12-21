{% if var('cdc_load_model') == 'ods_binlog' %}
{% set cli = {} %}
{% for name in ['cdc_binding_sha256','cdc_region','cdc_hour','cdc_release_sha256','cdc_config_sha256','cdc_readiness_sha256','cdc_schema_sha256','cdc_generation','cdc_workspace_id','cdc_metastore_id','cdc_load_model','cdc_parent_run_id','cdc_task_run_id'] %}
  {% do cli.update({name: var(name)}) %}
{% endfor %}
{% set stage = adapter.cdc_hydrate_stage(cli) %}
{{ config(severity='error') }}
-- Snapshot read rows share binlog coordinates across PKs; stream rows do not.
-- Full-history preflight remains mandatory before warehouse rebuild.
with scoped as (
  select * from {{ ref('ods_binlog') }} where __landing_hour = '{{ stage['cdc_hour'] }}'
), malformed as (
  select 1 as violation from scoped
  where __cdc_op is null or __cdc_op not in ('c','r','u','d')
    or __cdc_ts_ms is null or __payload_hash is null
    or __source_epoch is null or __source_epoch < 1
    or __source_file_number is null or __source_file_number < 0
    or __source_pos is null or __source_pos < 0 or __source_row is null or __source_row < 0
  {% for key in stage['cdc_primary_keys'] %}
    or {{ adapter.quote(key) }} is null
  {% endfor %}
), conflicts as (
  select 1 as violation from scoped
  group by {% for key in stage['cdc_primary_keys'] %}{{ adapter.quote(key) }},{% endfor %}
    __source_epoch,__source_file_number,__source_pos,__source_row
  having count(distinct __payload_hash)>1
), stream_conflicts as (
  select 1 as violation from scoped where __cdc_op <> 'r'
  group by __source_epoch,__source_file_number,__source_pos,__source_row
  having count(distinct __payload_hash)>1
)
select * from malformed union all select * from conflicts union all select * from stream_conflicts
{% else %}
{{ config(enabled=false) }}
{% endif %}
