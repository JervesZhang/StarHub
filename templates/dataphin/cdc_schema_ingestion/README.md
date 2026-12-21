# cdc_schema_ingestion_{instance} 代码模板

## 职责与权威源

仅向 cdc-manager 控制面 MySQL 写入 `cdc_schema_history` / `cdc_schema_latest`。不配置或连接 StarRocks，不保留旧 writer、authority 参数、双写或失败回退。

- 从对象存储全局 schema_changes topic `cdc.{instance}` 读取当前小时的源事件，沿用既有 event_id 算法。
- 完整源列/主键/注释与原始参数保留；latest 仅由可信 binlog 文件数值后缀及位置推进，不按事件时间、history.id 或 hash 排序。
- 重放 event_id 幂等；迟到事件保留 history，不增 latest.version。DROP/表级 RENAME/不可比较或冲突不覆盖有效 latest。
- 只对 MySQL 1205/1213 重试整个短事务；连接会话 `time_zone=+00:00`，失败不写旧仓库。
- 不执行业务 DDL，不发布 binlog/DWD 成功五字段。

## 编排与参数

现行 DAG：`ingestion → (ODS load / DWD load)`。ODS/DWD 依赖同实例同周期 ingestion 成功后并行启动；演进在各自 load 内完成本层追齐。两层加载仍核验各层成功快照，DWD 另有逐表 ODS/前置模式账本门禁。

| 参数/变量 | 说明 |
| --- | --- |
| SRC_INSTANCE | instance_name；topic 固定 `cdc.{instance}` |
| BIZDATE / BIZHOUR | 与 partition_timezone 及 Sink `hr=` 对齐 |
| MYSQL_HOST / MYSQL_PORT / MYSQL_USER / MYSQL_PASSWORD / MYSQL_DB | 控制面连接，就绪查询与 writer 共用 |
| OSS_ENDPOINT / OSS_BUCKET / OSS_AK / OSS_SK | 对象存储参数；与 schema_changes Sink 一致 |
| STORAGE_TYPE / S3_REGION | auto/oss/s3；自定义 S3 endpoint 显式 region |
| SCHEMA_CHANGES_PREFIX | `{prefix}/cdc.{instance}/hr=`；须与 Sink topics.dir 一致 |
| READINESS_POLL_INTERVAL_SEC / READINESS_WAIT_TIMEOUT_SEC | 既有水位轮询与等待策略 |

沿用对象存储 SDK、Parquet 与 pymysql 依赖；不再需要 SR_* 凭据。凭据不写入仓库或验收日志。

## 测试、上线与迁移

先测试验收及导入预演，通过后在停止窗口安装/升级 MySQL 结构、部署后端、审核 JSON dry-run/apply、统一更新并重发全部模板/任务，再进行首次物理核验和恢复调度。不能只替换本 writer。旧 StarRocks 数据仅作导出参考，旧部署 SQL 已删除；不从 registry 或旧成功时间推断新成功状态。

详见[统一上线与验收手册](../../../cdc-manager/docs/schema_metadata_cutover_runbook.md)。本地测试不等于真实环境验收。
