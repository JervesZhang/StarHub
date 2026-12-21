{% if var('cdc_load_model') == 'ods_warehouse' %}
{% set cli = {} %}
{% for name in ['cdc_binding_sha256','cdc_region','cdc_hour','cdc_release_sha256','cdc_config_sha256','cdc_readiness_sha256','cdc_schema_sha256','cdc_generation','cdc_workspace_id','cdc_metastore_id','cdc_load_model','cdc_parent_run_id','cdc_task_run_id'] %}
  {% do cli.update({name: var(name)}) %}
{% endfor %}
{% set stage = adapter.cdc_hydrate_stage(cli) %}
{% set target_parts = stage['cdc_target_table'].split('.') %}
{% if target_parts | length != 3 %}
  {{ exceptions.raise_compiler_error('cdc_target_table must be catalog.schema.table') }}
{% endif %}
{{ config(enabled=(stage['cdc_load_model'] == 'ods_warehouse'), materialized='cdc_replace', cdc_mode='cur_rebuild',
          database=target_parts[0], schema=target_parts[1], alias=target_parts[2]) }}

-- ODS (数仓), previously named DWD. Keep delete tombstones to reject late resurrection.

-- Full-history rebuild also removes state contributed by a corrected/empty old hour.

{{ stage['cdc_select_sql'] }}

{% else %}
{{ config(enabled=false) }}
{% endif %}
