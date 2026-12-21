CREATE TABLE
  `ods_lute_app__t_device_i026_hi` (
    `__cdc_seq` VARCHAR(128) NOT NULL COMMENT "",
    `__oss_part_ts` datetime NOT NULL COMMENT "",
    `id` BIGINT (20) NULL COMMENT "主键",
    `sn` VARCHAR(160) NULL COMMENT "设备序列号",
    `model` VARCHAR(128) NULL COMMENT "设备型号",
    `extId` VARCHAR(256) NULL COMMENT "外部ID , 如 涂鸦设备ID",
    `device_type_id` BIGINT (20) NULL COMMENT "设备产品ID",
    `mac` VARCHAR(128) NULL COMMENT "设备mac地址",
    `productionId` VARCHAR(256) NULL COMMENT "涂鸦 生产 UUID",
    `device_info` json NULL COMMENT "设备信息，配置",
    `status` INT (11) NULL COMMENT "设备状态 1-空闲 2-已绑定 3-禁用",
    `product_key` VARCHAR(1020) NULL COMMENT "产品标识（三元组信息）",
    `device_name` VARCHAR(1020) NULL COMMENT "设备标识（三元组信息）",
    `create_time` datetime NULL COMMENT "创建时间",
    `update_time` datetime NULL COMMENT "更新时间",
    `device_name1` VARCHAR(1020) NULL COMMENT "",
    `last_online_time` datetime NULL COMMENT "最后一次上线时间",
    `first_bind_ip` VARCHAR(400) NULL COMMENT "",
    `last_bind_ip` VARCHAR(400) NULL COMMENT "",
    `node_type` tinyint (4) NULL COMMENT "设备类型(0 直连设备,1 网关设备,2 网关子设备)",
    `gateway_id` BIGINT (20) NULL COMMENT "网关ID，关联网关设备",
    `__cdc_op` VARCHAR(8) NOT NULL COMMENT "",
    `__cdc_ts` BIGINT (20) NOT NULL COMMENT "",
    `__ingest_ts` datetime NOT NULL COMMENT ""
  ) ENGINE = OLAP DUPLICATE KEY (`__cdc_seq`, `__oss_part_ts`) COMMENT "设备表"
PARTITION BY
  date_trunc ('hour', __oss_part_ts) DISTRIBUTED BY RANDOM PROPERTIES (
    "compression" = "LZ4",
    "datacache.enable" = "true",
    "enable_async_write_back" = "false",
    "partition_live_number" = "720",
    "replication_num" = "1",
    "storage_volume" = "builtin_storage_volume"
  );