{% if var('cdc_load_model') == 'ods_warehouse' %}
{% set cli = {} %}
{% for name in ['cdc_binding_sha256','cdc_region','cdc_hour','cdc_release_sha256','cdc_config_sha256','cdc_readiness_sha256','cdc_schema_sha256','cdc_generation','cdc_workspace_id','cdc_metastore_id','cdc_load_model','cdc_parent_run_id','cdc_task_run_id'] %}
  {% do cli.update({name: var(name)}) %}
{% endfor %}
{% set stage = adapter.cdc_hydrate_stage(cli) %}
{{ config(severity='error') }}
{% set keys = stage['cdc_primary_keys'] %}
{% if keys | length == 0 %}
  {{ exceptions.raise_compiler_error('nonempty source primary keys required') }}
{% endif %}
with malformed as (
  select 1 as violation from {{ ref('ods_warehouse') }} where false
  {% for key in keys %}
    or {{ adapter.quote(key) }} is null
  {% endfor %}
), duplicate_keys as (
  select 1 as violation from {{ ref('ods_warehouse') }}
  group by {% for key in keys %}{{ adapter.quote(key) }}{% if not loop.last %},{% endif %}{% endfor %}
  having count(*)>1
)
select * from malformed union all select * from duplicate_keys
{% else %}
{{ config(enabled=false) }}
{% endif %}
