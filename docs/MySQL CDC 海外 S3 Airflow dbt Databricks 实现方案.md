# MySQL CDC 海外 S3、Airflow 与 Databricks 实现方案

> 文件名保留 dbt 以兼容已有链接。旧 Worker/dbt 原型与 2026-12-15 阶段证据见[阶段移交](./海外CDC-阶段结束与移交-20261215.md)及 Git 版本 5cc7342。本文描述 StarHub Factory，验收要求以[海外入湖契约与实施计划](./海外入湖契约与实施计划.md)为准。

## 1. 运行边界

- Manager 审批后编排 Connector，通过发布队列向 DAG 配置桶写版本化 JSON，检查 Airflow 解析版本和调度。代码由[独立流水线](../templates/airflow/STARHUB_DEPLOYMENT.md)交付。
- Connect 将业务 Parquet 和 Schema Change JSON 分开落到本区 S3。Manager 依据表 landing_ready 和实例 is_ready 分别关闭目录。调度器从 S3 读取 done，不直接查询 Manager 就绪表作为放行条件。
- Airflow Factory 为每个 DAG 创建一个运行 Operator。固定 Databricks Job 处理 Schema、Delta 写入与质量核验。业务表为 Unity Catalog 管理的 Delta 表，无独立 STG Delta。
- 新装 StarHub 使用[统一建库脚本](../star-hub-manager/sql/mysql_schema.sql)。Schema 历史和当前版本在 MySQL cdc_schema_history 与 cdc_schema_latest，旧 Delta 注释元仓不适用于此链路。

## 2. 每小时的依赖与分区

```text
<workspace>/data_integration/cdc/schema_changes/cdc.<instance>/hr=<yyyyMMddHH>/
  事件 JSON + done.json
<workspace>/data_integration/cdc/<instance>/<schema>/<topic>/hr=<yyyyMMddHH>/
  业务 Parquet + done.json
```

Sink、Manager、Airflow 和运行包统一使用本区分区时区，海外默认 Asia/Singapore。部署的 landings 配置与 Topic 目录、hr= 前缀和生产者名单一致。每个目录只允许一次发布，revision 固定 1。禁止迟到更正、撤销重发或用新文件替换已冻结输入。

| DAG | 责任 | 成功与下游 |
| --- | --- | --- |
| `{instance}.schema` | 按实例 H 校验 JSON 目录，排除 done，幂等入元仓 | 发布该实例 H 的有效成功证明。无 DDL 仍须完成空小时，空小时不能建立首次基线 |
| `ods_{schema}__{table}_{instance}_hi` | 表 H 业务 done 和实例 H 的 Schema 成功证明同时有效才执行 binlog_load | 绑定元数据版本，核验物理表，写入事件分区并确认 Delta 版本 |
| `ods_cdc_{schema}__{table}_{instance}_{mode}` | ods_load 验证所需 Binlog 发布历史，固定读取 Delta 版本 | 生成 cur、chain、hi、hf、di、df 对应结果，验证上游未漂移和本次目标提交 |

di/df 在本区午夜加调度分钟延迟处理前一自然日，全部 24 个 Binlog 小时含空小时均需证明。其他模式为小时。每个小时的 Schema 依赖都必须在对应业务加载时满足。仅有 Schema 文件、done 或最新版本不足以放行。

## 3. 成功判定与恢复

1. Databricks 校验 Schema 与业务数据，确认实际 Delta commit，统计本次写入范围行数，输出 KMS 签名回执及产物摘要。
2. Airflow 校验执行身份、目标、区间、版本、签名和产物，完成 S3 分区发布。运行证明位于执行存储，不能混入 Landing。
3. **已确定，回写待实施**　数据成功以 Delta Commit 和经核验的 S3 签名回执为准。MySQL 账本用于运营查询、统计与对账。binlog_load、ods_load 最终 Task 必须收到 Manager 对本次成功结果的持久化确认才能成功。回写中断时复用原证明，仅补账，不重做业务加载。
4. 上游明确失败或证明缺失时阻断业务加载，按原责任小时恢复。远程提交结果不确定时按[恢复手册](../templates/airflow/STARHUB_DEPLOYMENT.md)确认原运行，避免重复提交。

## 4. 上线缺口

当前已具备分目录发布、冻结输入、元数据核验和签名回执。仍须补齐同实例同小时 Schema 成功的强制依赖、标记首次创建保护和最终 Task 回写。新接入须与[平台架构](./数据集成平台架构设计.md)、[账号权限](./组件对接与账号权限配置指导.md)及[验收用例](./MySQL%20CDC%20全链路测试用例文档.md)一起核对。仓库实现和历史离线结果不能代替真实云端验收。
