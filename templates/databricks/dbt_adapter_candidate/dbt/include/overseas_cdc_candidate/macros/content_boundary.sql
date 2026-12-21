{# These are candidate APIs, not replacements for the bundled mandatory guard. #}
{% macro cdc_adapter_stage_candidate(cli_variables) %}
  {{ return(adapter.cdc_hydrate_stage(cli_variables)) }}
{% endmacro %}

{% macro cdc_adapter_prewrite_candidate(cli_variables, actual_variables, target_relation, compiled_sql) %}
  {{ adapter.cdc_prewrite_content(cli_variables, actual_variables, target_relation, compiled_sql) }}
{% endmacro %}
