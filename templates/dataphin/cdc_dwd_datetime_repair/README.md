# cdc_dwd_datetime_repair_{instance}_{schema}

## 元数据与部署约束

控制面 MySQL 是唯一 schema 元数据源；没有旧运行模式、authority 开关、双写或回退。StarRocks 仅负责业务表 DDL、加载与物理核验。先在测试环境完成真实 MySQL/StarRocks/Dataphin 验收及迁移预演，通过后统一上线与数据迁移，不混用新旧模板。

模板已内嵌共享 runtime，可单文件部署。修改共享契约后须运行 `python templates/dataphin/tools/bundle_schema_metadata.py` 和 `--check`；不得手改 generated block。安装/升级、审核导入和任务重发见[统一上线与验收手册](../../../cdc-manager/docs/schema_metadata_cutover_runbook.md)。

## 职责与安全边界

修复过去已按旧墙钟规则写入的 DWD DATETIME 数据，不改 Source、不重建目标、不作为 schema 演进或迁移自动步骤。仅在负责人审核范围和备份后执行；默认 DRY_RUN=true 输出 SQL，不实际 UPDATE。

绑定 binlog/本模式成功快照，使用本层已消费的 source_type 识别 DATETIME（含精度）和保留删除列；TIMESTAMP/DATE/技术时间列不平移。主键 DATETIME 跳过，避免改变行身份。未对齐、类型未知或目标缺失拒绝，不回退旧 latest 或物理类型猜测。

实际 UPDATE 后 fresh 重检成功快照；变更会报告失败，但**物理修复不会自动回滚**，须人工检查受影响行。重复执行可能二次平移，FORCE 不是成功门禁绕过，也不应作为通用自动重试。

## 参数

| 参数 | 说明 |
| --- | --- |
| SRC_INSTANCE / SRC_SCHEMA / SRC_TABLE | 实例、库及可选单表过滤 |
| MYSQL_* / MYSQL_DB | 控制面配置及成功快照 |
| SR_* / SR_DB | FE 与 ODS 库，业务目标来自配置 |
| DATETIME_SHIFT_HOURS | 默认 -8；与 DWD 加载纠偏一致 |
| DRY_RUN / FORCE | 默认只打印；实际执行须审核范围、备份并授权 |
| BEFORE_ETL_TS | 可选 yyyy-MM-dd HH:mm:ss 边界 |
| BEFORE_HOUR_KEY | 可选 yyyyMMddHH 边界 |
| CONTINUE_ON_TABLE_ERROR / READ_TIMEOUT_SEC | 失败策略与查询超时 |

先确认新 DWD load 已统一发布且使用正确纠偏，停止受影响模式加载，dry-run 核对 SQL/列/过滤条件，再批准实际运行。保存受影响行、源/目标版本、SQL 与备份证据，重验后恢复调度。成功退出 0，配置/修复失败退出 1；dry-run 通过不等于数据已修复。
