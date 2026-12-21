# cdc_schema_evolve_{instance}_{schema}

## 元数据与部署约束

控制面 MySQL 是唯一 schema 元数据源；没有旧运行模式、authority 开关、双写或回退。StarRocks 仅负责业务表 DDL、加载与物理核验。先在测试环境完成真实 MySQL/StarRocks/Dataphin 验收及迁移预演，通过后统一上线与数据迁移，不混用新旧模板。

模板已内嵌共享 runtime，可单文件部署。修改共享契约后须运行 `python templates/dataphin/tools/bundle_schema_metadata.py` 和 `--check`；不得手改 generated block。安装/升级、审核导入和任务重发见[统一上线与验收手册](../../../cdc-manager/docs/schema_metadata_cutover_runbook.md)。

## 演进与成功发布

- 每轮捕获 MySQL 完整 latest，实际 CREATE/ADD/兼容加宽 ODS，再核验真实业务列和类型；列注释/表注释同步及核验仅记录告警，不作为失败门禁。只做超集演进，不 DROP、不收窄；已成功目标丢失或源主键改变拒绝自动重建。
- DDL 在元数据事务外；提交前/后等待异步任务，超时保存结构化 JobId。重试先恢复原任务，缺失/取消/歧义或非法 note 阻断，不重复 ALTER；失败 note 保留原始阻断原因。
- 结构核验成功后，短事务重检源版本并发布 `cdc_table` 五字段及本次可归因 history；comment 成败单独审计，不阻断发布和加载，未同步不得标为 `comment_synced=1`。迟到已覆盖 history 仅补结构审计、保留已有 comment 结果。
- **每轮独立枚举全部启用的 cur/chain/hi/di/hf/df 模式**，即使没有新源 DDL。每模式只消费 binlog 成功快照，在 `business_db` 和 `{business_db}_dev` 均物理核验后发布独立五字段及 `last_evolved_at`，不修改配置 `updated_at`。
- 删除源列保留最后可信 source_type；首次迁移从可靠 history 坐标恢复，无证据拒绝，不从 StarRocks DATETIME 猜 TIMESTAMP。
- 一个模式失败不影响本轮其他模式继续核验和独立发布成功快照；main 有独立失败返回 2。**本模板不再纳入现行 Dataphin 调度链**，仅作物理 helper / bundle 源码；ODS/DWD load 各自完成本层演进。存量 evolve 节点应下线/删除，load 上游改为 ingestion。

## 运行参数与物理表

| 参数 | 说明 |
| --- | --- |
| SRC_INSTANCE / SRC_SCHEMA / SRC_TABLES | 实例、源库、有效表集合 |
| MYSQL_* / MYSQL_DB | 控制面；必填连接 |
| SR_HOST / SR_PORT / SR_USER / SR_PASSWORD / SR_DB | FE 与 ODS 库，默认 ingestion_cdc；不存 schema 元数据 |
| SCHEMA_CHANGE_WAIT_TIMEOUT_SEC | 每个前/后等待阶段硬上限，默认 7200 秒 |
| SCHEMA_CHANGE_WARN_AFTER_SEC | 慢任务告警阈值，默认 1800 秒，须小于硬上限 |
| FAIL_ON_UNKNOWN_TYPE | 默认 true；未知类型不发布成功 |
| REPLICATION_NUM | 默认 1；存算一体须按集群显式设置（如 3） |
| ODS_PARTITION_LIVE_NUMBER | 默认 720 小时 |

Dataphin 小写参数与同名环境变量按现有解析规则读取；执行器总超时须覆盖多表、多条 ALTER 和各阶段等待。只重试短元数据事务的 1205/1213，不重放物理操作。

ODS 命名 `ods_{schema}__{table}_{instance}_hi`；不再建/演进 STG。DWD 命名 `ods_cdc_{schema}__{table}_{instance}_{mode}`；小时/天分区使用表达式分区和配置的 partition_live_number。_dev 仅建表/演进，不加载业务数据。实际依赖仅为同实例 ingestion。

## 部署与验证

控制面新装用 `cdc-manager/sql/mysql_schema.sql`，升级用 `mysql_alter_schema_metadata.sql`，均须人工核对。旧 StarRocks meta_ddl.sql 已移除，不执行旧元数据建表。统一更新已有任务代码、参数和依赖并重发，普通历史同步可能跳过已发布任务。

回归：`python -m pytest templates/dataphin/cdc_schema_evolve/tests -q -p no:cacheprovider`。真实双库六模式、DDL/加载并发推进和单模式失败隔离须另行环境验收。
