-- Debezium incremental Source templates: schema_only -> no_data; safe to rerun.
-- Updates metadata templates only, preserving custom config and other snapshot modes.
-- Does NOT modify running Connector configs, offsets, or schema history.
-- Do not switch a running recovery Connector before confirming recovery completion.
USE lute_cdc_metadata;

UPDATE cdc_connector_template
SET config_json = JSON_SET(config_json, '$."snapshot.mode"', 'no_data'),
    updated_by = 'system',
    updated_at = UTC_TIMESTAMP()
WHERE role IN ('source', 'source_instance')
  AND deleted_at IS NULL
  AND JSON_UNQUOTE(JSON_EXTRACT(config_json, '$."snapshot.mode"')) = 'schema_only';
