-- Instance Source schema-history policy; safe to rerun.
-- Updates templates only. It does NOT repair history or modify Connect offsets/configs.
-- Existing Connectors must be updated through the control plane after a history audit.
USE lute_cdc_metadata;

UPDATE cdc_connector_template
SET config_json = JSON_SET(
        config_json,
        '$."schema.history.internal.store.only.captured.databases.ddl"', 'false',
        '$."schema.history.internal.store.only.captured.tables.ddl"', 'false',
        '$."include.schema.changes"', 'true'
    ),
    updated_by = 'system',
    updated_at = UTC_TIMESTAMP()
WHERE role = 'source_instance' AND deleted_at IS NULL;
