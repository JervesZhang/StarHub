# cdc_ods_load_{instance}_{schema}

## 元数据与部署约束

控制面 MySQL 是唯一 schema 元数据源；没有旧运行模式、authority 开关、双写或回退。StarRocks 仅负责业务表 DDL、加载与物理核验。先在测试环境完成真实 MySQL/StarRocks/Dataphin 验收及迁移预演，通过后统一上线与数据迁移，不混用新旧模板。

模板已内嵌共享 runtime，可单文件部署。修改共享契约后须运行 `python templates/dataphin/tools/bundle_schema_metadata.py` 和 `--check`；不得手改 generated block。安装/升级、审核导入和任务重发见[统一上线与验收手册](../../../cdc-manager/docs/schema_metadata_cutover_runbook.md)。

## 加载契约

从对象存储 Parquet envelope 经 StarRocks FILES() 打平到 ODS 小时分区。业务列列表、顺序及源类型只来自 `cdc_table.target_columns_json` 的完整成功快照，不再读取旧 registry/latest。

- 在查询已加载账本、landing_ready 或空小时跳过之前，逐表演进本层；写入前要求 binlog 五字段与当前 latest 完整一致，绑定一次一致成功快照；未对齐表失败，不用表存在、时间戳或总 evolve 结果当成功。
- 完成物理加载后 fresh 重检；写 `cdc_load_record(layer=ods)` 的短事务再锁定有效 source/latest 并重检。源推进、禁用或快照改变转 failed，保留既有有效 KEEP/前置账本规则。
- 超集保留的删除列使用最后可信 source_type；TIMESTAMP 按 ODS_TIMESTAMP_TIMEZONE 转换为目标 DATETIME。DATETIME 不走 TIMESTAMP 转换，不从物理 DATETIME 猜源语义。
- 目标时区预检在任何表写入前执行；修改时区不自动回填历史分区。同名列源语义曾改变的历史文件须专门审核，不能直接套当前快照。
- 不创建 STG；在本表 load 中先 CREATE / 超集 ALTER ODS、等待结构异步 DDL、核验业务列/类型，尽力同步注释，再原子发布 binlog 成功快照。结构演进失败禁止本表加载；comment 修改/读取/核验失败仅记录，不阻断发布或加载，不影响其他表进入各自流程；1205/1213 仅重试短元数据/账本事务，不重复物理演进或加载。

## 编排、参数与部署

现行 DAG：`ingestion → (ODS load / DWD load)`。本任务依赖同实例同周期 ingestion 成功，与 DWD load 并行启动；加载前完成本层 binlog/ODS 演进并核验成功快照。独立调度的 `schema_evolve` 已下线。

| 参数 | 说明 |
| --- | --- |
| SRC_INSTANCE / SRC_SCHEMA / SRC_TABLES | 实例、源库、有效表集合 |
| BIZDATE / BIZHOUR | 目标小时；与对象存储分区及 __oss_part_ts 对齐 |
| MYSQL_* / MYSQL_DB | 控制面及加载账本连接 |
| SR_* / SR_DB | FE 与 ODS 物理库 |
| OSS_* / STORAGE_TYPE / S3_REGION | FILES() 对象存储与区域配置 |
| ODS_TIMESTAMP_TIMEZONE | TIMESTAMP 目标时区；须与真实环境一致 |
| CONTINUE_ON_TABLE_ERROR / MAX_WORKERS | 逐表失败策略及并发 |

沿用原小时重载、INSERT OVERWRITE 分区、空表/空窗口与账本语义；不自动清除历史成功账本或重建业务表。依赖 pymysql 和相应对象存储库。测试：`python -m pytest templates/dataphin/tests templates/dataphin/cdc_ods_load/tests -q -p no:cacheprovider`。

## 加载端追加演进（2026-12-15）

独立调度的 `schema_evolve` 已从 DAG 移除；模板仍作为物理 helper 源码。ODS load 负责本表 binlog/ODS 演进，不枚举或演进 DWD。当前版本已对齐时沿用幂等短路；需补齐时复用同一套类型映射、超集 ALTER、JobId 恢复、异步等待、物理核验和原子发布。已成功目标丢失禁止自动重建，失败不覆盖旧成功快照。

物理 helper 由 `../tools/bundle_schema_metadata.py` 从当前 `schema_evolve` AST 抽取，编排来自 `../schema_load_evolution.py`，内嵌到发布模板，不依赖运行环境导入仓库模块。不要手改 generated block；修改共享实现后生成并执行 `--check`。

新增任务参数须与 evolve 保持一致：`replication_num=1`、`ods_partition_live_number=720`、`schema_change_wait_timeout_sec=7200`、`schema_change_warn_after_sec=1800`；均要求正数，告警时间须小于硬超时。若集群需 3 副本，应在 evolve / ODS / DWD 三任务统一配置。

## 分层演进边界（2026-12-16）

按 `ods` 层单独打包物理 runtime，仅包含 binlog 演进入口和对应 DDL helper，不内嵌数仓演进入口或 `DwdTableConfig`。ODS load 不枚举 `cdc_dwd_table`，只对 `SR_DB` 下本源表的 binlog 目标演进。

两层均先完成自己的结构演进、核验与原子发布，再加载。这里的数仓表沿用现有 `business_db` 及物理命名，不改变加载 SQL 或原 DAG；`schema_evolve` 继续保持最新两层完整实现，comment 失败仍只记录、不阻断。
