-- Source 模板副本数改为可渲染占位符 ${topic_replication_factor}；可重复执行。
-- 仅改元数据模板，不影响已运行 Connector 配置。
USE lute_cdc_metadata;

UPDATE cdc_connector_template
SET config_json = JSON_SET(
        config_json,
        '$."topic.creation.default.replication.factor"',
        '${topic_replication_factor}',
        '$."topic.creation.schema-group.replication.factor"',
        '${topic_replication_factor}'
    ),
    updated_by = 'system',
    updated_at = UTC_TIMESTAMP()
WHERE role IN ('source', 'source_instance', 'source_init')
  AND deleted_at IS NULL
  AND (
      COALESCE(
          JSON_UNQUOTE(JSON_EXTRACT(config_json, '$."topic.creation.default.replication.factor"')),
          ''
      ) <> '${topic_replication_factor}'
      OR COALESCE(
          JSON_UNQUOTE(JSON_EXTRACT(config_json, '$."topic.creation.schema-group.replication.factor"')),
          ''
      ) <> '${topic_replication_factor}'
  );
