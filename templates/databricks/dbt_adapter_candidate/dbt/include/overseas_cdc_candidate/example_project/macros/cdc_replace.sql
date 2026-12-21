{% materialization cdc_replace, adapter='overseas_cdc_candidate' %}
{% set cli = {} %}
{% for name in ['cdc_binding_sha256','cdc_region','cdc_hour','cdc_release_sha256','cdc_config_sha256','cdc_readiness_sha256','cdc_schema_sha256','cdc_generation','cdc_workspace_id','cdc_metastore_id','cdc_load_model','cdc_parent_run_id','cdc_task_run_id'] %}
  {% do cli.update({name: var(name)}) %}
{% endfor %}
{% set stage = adapter.cdc_hydrate_stage(cli) %}
{% set parts = stage['cdc_target_table'].split('.') %}
{% if this.database != parts[0] or this.schema != parts[1] or this.identifier != parts[2] %}
  {{ exceptions.raise_compiler_error('actual model relation differs from fixed stage') }}
{% endif %}
{# No relation creation, session changes or SQL writes before the mandatory check. #}
{{ adapter.cdc_prewrite_content(cli, stage, this | string, sql) }}
{# Defense in depth: this content candidate NEVER becomes a writer even if a hook returns. #}
{{ exceptions.raise_compiler_error('CDC candidate materialization cannot authorize Delta writes') }}
{% endmaterialization %}
