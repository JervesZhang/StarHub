{{ config(severity='error') }}
{% set keys = var('cdc_primary_keys') %}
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
