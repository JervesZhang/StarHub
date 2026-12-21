{% if var('cdc_load_model') == 'ods_warehouse' %}
{% set cli = {} %}
{% for name in ['cdc_binding_sha256','cdc_region','cdc_hour','cdc_release_sha256','cdc_config_sha256','cdc_readiness_sha256','cdc_schema_sha256','cdc_generation','cdc_workspace_id','cdc_metastore_id','cdc_load_model','cdc_parent_run_id','cdc_task_run_id'] %}
  {% do cli.update({name: var(name)}) %}
{% endfor %}
{% set stage = adapter.cdc_hydrate_stage(cli) %}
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
{% else %}
{{ config(enabled=false) }}
{% endif %}
