{% materialization cdc_replace, adapter='databricks' %}

  {# Do NOT rely on an adapter's undocumented replace_where dispatch or incremental merge. #}

  {% set parts = var('cdc_target_table').split('.') %}

  {% if parts | length != 3 %}

    {{ exceptions.raise_compiler_error('cdc_target_table must be catalog.schema.table') }}

  {% endif %}

  {# Tests/ref() resolve this, so writing a different relation is forbidden. #}
  {% if this.database | lower != parts[0] | lower or
        this.schema | lower != parts[1] | lower or
        this.identifier | lower != parts[2] | lower %}
    {{ exceptions.raise_compiler_error('dbt model/ref relation differs from cdc_target_table') }}
  {% endif %}

  {% set target = adapter.get_relation(database=parts[0], schema=parts[1], identifier=parts[2]) %}

  {% if target is none %}

    {{ exceptions.raise_compiler_error('Schema evolve must create and verify managed Delta target first') }}

  {% endif %}

  {% set mode = config.require('cdc_mode') %}

  {% if mode == 'hour' %}

    {% set h = var('cdc_hour') %}

    {% if h | length != 10 or not h.isdigit() %}

      {{ exceptions.raise_compiler_error('invalid fixed logical hour') }}

    {% endif %}

    {% set predicate = "`__landing_hour` = '" ~ h ~ "'" %}

  {% elif mode == 'cur_rebuild' and var('cdc_full_history_confirmed', false) is sameas true %}

    {% set predicate = 'true' %}

  {% else %}

    {{ exceptions.raise_compiler_error('cur rebuild requires certified complete ODS history') }}

  {% endif %}

  {% call statement('cdc_session_timezone', fetch_result=false, auto_begin=false) %}
    SET TIME ZONE 'UTC'
  {% endcall %}
  {% call statement('cdc_session_ansi', fetch_result=false, auto_begin=false) %}
    SET spark.sql.ansi.enabled=true
  {% endcall %}
  {# Column list omitted for DBR 12.2+ compatibility; worker reorders physical columns. #}

  {# Mandatory per-write boundary, not a CLI variable, receipt or startup flag. #}
  {# The bundled implementation fails closed until a trusted adapter is approved. #}
  {{ cdc_remote_prewrite(target, sql, mode) }}

  {% call statement('main', fetch_result=false, auto_begin=false) %}

    INSERT INTO {{ target }} REPLACE WHERE {{ predicate }}

    {{ sql }}

  {% endcall %}

  {{ return({'relations': [target]}) }}

{% endmaterialization %}
