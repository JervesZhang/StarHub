{% set target_parts = var('cdc_target_table').split('.') %}
{% if target_parts | length != 3 %}
  {{ exceptions.raise_compiler_error('cdc_target_table must be catalog.schema.table') }}
{% endif %}
{{ config(enabled=(var('cdc_load_model') == 'ods_binlog'), materialized='cdc_replace', cdc_mode='hour',
          database=target_parts[0], schema=target_parts[1], alias=target_parts[2]) }}

-- Generated exact-file Parquet UNION ALL or a typed WHERE false select for zero files.

-- Preserve EVERY CDC event. No source-PK deduplication at this layer.

{{ var('cdc_select_sql') }}

