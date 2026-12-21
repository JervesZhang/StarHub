{% macro cdc_remote_prewrite(target, compiled_sql, mode) %}
  {# Intentionally UNWIRED. No var()/config()/receipt can grant write permission. #}
  {# A future independently approved adapter must hydrate fixed inputs, revalidate #}
  {# original GetRun/lease, schema/physical targets, S3 freeze and baseline/barrier #}
  {# immediately before each write. Returning true is NOT such an integration. #}
  {{ exceptions.raise_compiler_error('CDC remote prewrite integration is UNWIRED; no Delta write authorized') }}
{% endmacro %}
