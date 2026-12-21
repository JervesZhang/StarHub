{{ config(severity='error') }}
-- Empty is legitimate only after the external done/baseline contract; no fabricated nonempty check.
select * from {{ ref('ods_binlog') }}
where __landing_hour = '{{ var('cdc_hour') }}'
  and (__landing_revision is null or __landing_revision < 1
       or __input_file is null or __present_columns is null)
