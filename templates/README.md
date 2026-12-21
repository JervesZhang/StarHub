# CDC 模板目录索引

本目录保存国内既有模板与海外新增候选模板。目录说明于 **2026-12-15** 补充；不改变历史封存记录，也不是生产启用批准。

## 目录导航

| 目录 | 用途 | 说明入口 |
| --- | --- | --- |
| `kafka-connector/` | CDC → Kafka、Kafka → OSS/S3 Connector 配置模板 | [配置目录](kafka-connector/) |
| `dataphin/` | 国内 OSS → StarRocks 小时加载、Schema 演进及表级就绪 | [ODS 加载](dataphin/cdc_ods_load/README.md)、[DWD 多模式加载](dataphin/cdc_dwd_load/README.md)、[Schema 演进](dataphin/cdc_schema_evolve/README.md) |
| `starrocks/` | 国内 StarRocks 相关模板 | [README](starrocks/README.md) |
| `airflow/` | 海外 Airflow 3 managed Cloud 小时编排候选；保留旧本地原型作参考 | [README](airflow/README.md) |
| `databricks/` | 海外 Schema 演进、Delta SQL、远程 Job、适配器和验证工具候选 | [README](databricks/README.md) |
| `dbt/` | 海外 ODS（binlog）/ODS（数仓）dbt 项目候选 | [README](dbt/README.md) |

推荐阅读顺序：架构与移交文档 → Airflow 编排 → Databricks 内容生成器/SQL → dbt 模型 → 测试与未接线边界。

## 海外架构约束

- 保留 CDC → Kafka → S3，新增 Airflow 3 managed Cloud 按小时调度的 S3 → Databricks Job dbt Tasks → SQL Warehouse 路径。
- 分层为 **S3 Landing → ODS（binlog）→ ODS（数仓，旧 DWD 名称）**。后两层使用 Unity Catalog Delta Managed Table；无 STG Delta，无表级 `LOCATION`。
- 业务 Landing 目标格式为 Parquet。单 `done.json` 与数据同目录；不新增 Landing `manifest.json` 或独立控制目录。现有海外业务 Sink 仍需按切换方案改造，不能据本说明认定已经完成。
- 业务和 Schema 事件各自的目录就绪均由 Airflow 检测，不依赖 cdc-manager 就绪状态表/API；Schema 事件 JSON 旁路不等于另一份业务 Avro 存储。
- Schema 元数据参考国内 latest/history 两表设计；数仓模式进度复用 `cdc_dwd_table.evolved_schema_version`，不新增第三张 Schema progress 表。
- dbt `manifest.json` 是构建产物，与 Landing 控制协议无关。

## ODS（数仓）模式

国内模式定义见 [DWD README](dataphin/cdc_dwd_load/README.md)。海外现有端到端内容路径仍只实现 `cur`；本次另增 `hi/di/hf/df` **独立 SQL 内容候选**，不修改现有远程发布或 `cur` 许可边界。

| 模式 | 语义 | 海外当前范围 |
| --- | --- | --- |
| `cur` | 按主键维护当前态，保留删除标记 | 既有全历史重建候选，生产未接线 |
| `hi` / `di` | 小时/日窗口内发生变更的主键增量 | 新增内容生成器、SQL 示例和专项测试；未接入 dbt/Cloud |
| `hf` / `df` | 小时/日边界的全量状态快照 | 同上；候选保守地重放完整 ODS 历史，不依赖上一目标分区 |
| `chain` | 拉链 | 国内既有；本次不新增海外实现 |

详细窗口、初始化、空窗口、回补和质量限制见 [模式专项说明](databricks/sql/README.md#warehouse-modes)。

## 状态与验收边界

海外目录均为候选，默认生产入口保持 `UNWIRED` / 失败关闭。真实 Cloud **G1–G10 PENDING、I01–I07 OPEN、整体 NOT_ACCEPTED**；远程 SUCCESS、SDK Stubber、编译成功或本地测试通过均不是生产验收。

历史本地封存 1226 PASS 与封存后汇总模块 14 项专项日志不可相加宣称当前全量通过。本次 README 和模式增量改变当前源码清单，旧指纹/旧 wheel 不覆盖新增文件；需下一阶段独立新回归、构建、安装及真实环境验收。不同表各自提交，不承诺跨表事务。

## 方案与移交

- [海外实现方案](../docs/MySQL%20CDC%20海外%20S3%20Airflow%20dbt%20Databricks%20实现方案.md)
- [Airflow 3 Cloud 采购与实施基线](../docs/海外CDC-Airflow3-Cloud采购与实施基线.md)
- [官方文档复核记录（历史）](../docs/海外CDC-Airflow3-Databricks-官方文档复核-20261214.md)
- [阶段验收](../docs/海外CDC-阶段验收-20261215.md)
- [阶段结束与移交](../docs/海外CDC-阶段结束与移交-20261215.md)
