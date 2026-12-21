{% set target_parts = var('cdc_target_table').split('.') %}
{% if target_parts | length != 3 %}
  {{ exceptions.raise_compiler_error('cdc_target_table must be catalog.schema.table') }}
{% endif %}
{{ config(enabled=(var('cdc_load_model') == 'ods_warehouse'), materialized='cdc_replace', cdc_mode='cur_rebuild',
          database=target_parts[0], schema=target_parts[1], alias=target_parts[2]) }}

-- ODS (数仓), previously named DWD. Keep delete tombstones to reject late resurrection.

-- Full-history rebuild also removes state contributed by a corrected/empty old hour.

{{ var('cdc_select_sql') }}

