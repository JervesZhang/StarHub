{% if var('cdc_load_model') == 'ods_binlog' %}
{% set cli = {} %}
{% for name in ['cdc_binding_sha256','cdc_region','cdc_hour','cdc_release_sha256','cdc_config_sha256','cdc_readiness_sha256','cdc_schema_sha256','cdc_generation','cdc_workspace_id','cdc_metastore_id','cdc_load_model','cdc_parent_run_id','cdc_task_run_id'] %}
  {% do cli.update({name: var(name)}) %}
{% endfor %}
{% set stage = adapter.cdc_hydrate_stage(cli) %}
{{ config(severity='error') }}
-- Empty is legitimate only after the external done/baseline contract; no fabricated nonempty check.
select * from {{ ref('ods_binlog') }}
where __landing_hour = '{{ stage['cdc_hour'] }}'
  and (__landing_revision is null or __landing_revision < 1
       or __input_file is null or __present_columns is null)
{% else %}
{{ config(enabled=false) }}
{% endif %}
