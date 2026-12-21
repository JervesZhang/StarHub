-- 仅手工执行；CREATE 定义与 mysql_schema.sql 对齐，但不会修改已有表；升级后仍须人工核对完整结构。
-- Existing database migration: hybrid Source mode + globally unique MySQL server_id allocation.
-- Run while cdc-manager is stopped. This script intentionally fails on identity conflicts;
-- never repair a conflict by silently replacing an existing database.server.id.
USE lute_cdc_metadata;

ALTER TABLE cdc_instance
  ADD COLUMN instance_source_server_id BIGINT NULL COMMENT '实例级 Source database.server.id' AFTER extra_json,
  ADD UNIQUE KEY uk_instance_source_server_id (instance_source_server_id);

ALTER TABLE cdc_schema
  ADD COLUMN init_server_id BIGINT NULL COMMENT 'schema 初始化 Source database.server.id，由全局分配器生成' AFTER server_id,
  ADD COLUMN source_connector_mode VARCHAR(16) NOT NULL DEFAULT 'schema' COMMENT 'schema|instance' AFTER enabled;

CREATE TABLE IF NOT EXISTS cdc_server_id_allocation (
    id BIGINT NOT NULL AUTO_INCREMENT COMMENT '自增主键，同时作为全局分配的 Source database.server.id',
    purpose VARCHAR(256) NOT NULL COMMENT 'source/source_init/source_instance 的稳定业务键',
    connector_role VARCHAR(32) NOT NULL COMMENT 'source|source_init|source_instance',
    instance_name VARCHAR(64) NOT NULL COMMENT '源实例名称',
    schema_name VARCHAR(128) NULL COMMENT '源数据库名称',
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_server_id_allocation_purpose (purpose)
) ENGINE=InnoDB AUTO_INCREMENT=184000 COMMENT='所有 MySQL Source Connector 共用的 server id 全局分配器';

-- Deployed Connector config is the authoritative legacy identity. Keep the raw
-- value first so invalid or conflicting manually drifted identities fail fast.
DROP TEMPORARY TABLE IF EXISTS tmp_cdc_source_identity_raw;
CREATE TEMPORARY TABLE tmp_cdc_source_identity_raw (
  purpose VARCHAR(256) NOT NULL,
  connector_role VARCHAR(32) NOT NULL,
  instance_name VARCHAR(64) NOT NULL,
  schema_name VARCHAR(128) NULL,
  server_id_raw VARCHAR(64) NOT NULL
) ENGINE=InnoDB;

INSERT INTO tmp_cdc_source_identity_raw
  (purpose, connector_role, instance_name, schema_name, server_id_raw)
SELECT
  CASE
    WHEN role = 'source_instance' THEN CONCAT('instance_source:', instance_name)
    ELSE CONCAT(role, ':', instance_name, ':', schema_name)
  END,
  role,
  instance_name,
  schema_name,
  TRIM(JSON_UNQUOTE(JSON_EXTRACT(config_json, '$."database.server.id"')))
FROM cdc_connector
WHERE role IN ('source', 'source_init', 'source_instance')
  AND deleted_at IS NULL
  AND JSON_EXTRACT(config_json, '$."database.server.id"') IS NOT NULL;

DROP PROCEDURE IF EXISTS validate_cdc_source_id_migration;
DELIMITER $$
CREATE PROCEDURE validate_cdc_source_id_migration()
BEGIN
  IF EXISTS (
    SELECT 1
    FROM tmp_cdc_source_identity_raw
    WHERE server_id_raw NOT REGEXP '^[0-9]{1,10}$'
       OR CAST(server_id_raw AS UNSIGNED) NOT BETWEEN 1 AND 4294967295
  ) THEN
    SIGNAL SQLSTATE '45000'
      SET MESSAGE_TEXT = 'invalid historical Connector database.server.id';
  END IF;

  IF EXISTS (
    SELECT 1
    FROM tmp_cdc_source_identity_raw
    WHERE (connector_role IN ('source', 'source_init') AND schema_name IS NULL)
       OR (connector_role = 'source_instance' AND schema_name IS NOT NULL)
  ) THEN
    SIGNAL SQLSTATE '45000'
      SET MESSAGE_TEXT = 'invalid historical Connector source identity scope';
  END IF;

  IF EXISTS (
    SELECT 1
    FROM tmp_cdc_source_identity_raw
    GROUP BY purpose
    HAVING COUNT(DISTINCT CAST(server_id_raw AS UNSIGNED)) > 1
  ) THEN
    SIGNAL SQLSTATE '45000'
      SET MESSAGE_TEXT = 'conflicting historical Connector IDs for one source purpose';
  END IF;

  IF EXISTS (
    SELECT 1
    FROM tmp_cdc_source_identity_raw
    GROUP BY CAST(server_id_raw AS UNSIGNED)
    HAVING COUNT(DISTINCT purpose) > 1
  ) THEN
    SIGNAL SQLSTATE '45000'
      SET MESSAGE_TEXT = 'historical database.server.id is shared by multiple source purposes';
  END IF;
END$$
DELIMITER ;

CALL validate_cdc_source_id_migration();
DROP PROCEDURE validate_cdc_source_id_migration;

-- 1. Preserve IDs from actual active Connector configs, including non-standard
-- historical IDs. Duplicate purpose/ID conflicts are rejected by the primary and
-- unique keys instead of being overwritten.
INSERT INTO cdc_server_id_allocation
  (id, purpose, connector_role, instance_name, schema_name)
SELECT DISTINCT
  CAST(server_id_raw AS UNSIGNED), purpose, connector_role, instance_name, schema_name
FROM tmp_cdc_source_identity_raw;

DROP TEMPORARY TABLE tmp_cdc_source_identity_raw;

-- 2. Register schema incremental IDs not represented by an active Connector row.
INSERT INTO cdc_server_id_allocation
  (id, purpose, connector_role, instance_name, schema_name)
SELECT s.server_id, CONCAT('source:', s.instance_name, ':', s.schema_name),
       'source', s.instance_name, s.schema_name
FROM cdc_schema s
WHERE NOT EXISTS (
  SELECT 1 FROM cdc_server_id_allocation a
  WHERE a.purpose = CONCAT('source:', s.instance_name, ':', s.schema_name)
);

-- 3. Preserve standard legacy Init IDs only when no deployed Init config exists.
-- New allocations no longer use this fixed offset.
INSERT INTO cdc_server_id_allocation
  (id, purpose, connector_role, instance_name, schema_name)
SELECT COALESCE(s.init_server_id, s.server_id + 10000000),
       CONCAT('source_init:', s.instance_name, ':', s.schema_name),
       'source_init', s.instance_name, s.schema_name
FROM cdc_schema s
WHERE NOT EXISTS (
  SELECT 1 FROM cdc_server_id_allocation a
  WHERE a.purpose = CONCAT('source_init:', s.instance_name, ':', s.schema_name)
);

-- 4. Register an existing instance-level metadata ID when present.
INSERT INTO cdc_server_id_allocation
  (id, purpose, connector_role, instance_name, schema_name)
SELECT i.instance_source_server_id, CONCAT('instance_source:', i.name),
       'source_instance', i.name, NULL
FROM cdc_instance i
WHERE i.instance_source_server_id IS NOT NULL
  AND NOT EXISTS (
    SELECT 1 FROM cdc_server_id_allocation a
    WHERE a.purpose = CONCAT('instance_source:', i.name)
  );

-- Make metadata follow the preserved allocation. This does not call Kafka Connect
-- and therefore does not rename Connectors, reset offsets, or change history topics.
UPDATE cdc_schema s
JOIN cdc_server_id_allocation a
  ON a.purpose = CONCAT('source:', s.instance_name, ':', s.schema_name)
SET s.server_id = a.id;

UPDATE cdc_schema s
JOIN cdc_server_id_allocation a
  ON a.purpose = CONCAT('source_init:', s.instance_name, ':', s.schema_name)
SET s.init_server_id = a.id;

UPDATE cdc_instance i
JOIN cdc_server_id_allocation a
  ON a.purpose = CONCAT('instance_source:', i.name)
SET i.instance_source_server_id = a.id;

-- Safe to repeat for a partially applied deployment: MySQL never lowers the next
-- AUTO_INCREMENT value below MAX(id) + 1.
ALTER TABLE cdc_server_id_allocation AUTO_INCREMENT=184000;

ALTER TABLE cdc_schema
  MODIFY COLUMN server_id BIGINT NOT NULL COMMENT 'schema 增量 Source database.server.id，由全局分配器生成',
  MODIFY COLUMN init_server_id BIGINT NOT NULL COMMENT 'schema 初始化 Source database.server.id，由全局分配器生成',
  ADD UNIQUE KEY uk_init_server_id (init_server_id);

ALTER TABLE cdc_binlog_offset MODIFY COLUMN schema_name VARCHAR(128) NULL COMMENT '源库；实例共享 source 为空';
ALTER TABLE cdc_binlog_offset_history MODIFY COLUMN schema_name VARCHAR(128) NULL COMMENT '源库；实例共享 source 为空';
ALTER TABLE cdc_source_stall_guard MODIFY COLUMN schema_name VARCHAR(128) NULL COMMENT '源库；实例共享 source 为空';

-- 模板插入由 mysql_seed_templates.sql 提供；执行本迁移后请继续执行该文件。
