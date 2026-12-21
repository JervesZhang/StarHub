# 海外 CDC dbt 模板索引

- [databricks_cdc 项目说明](databricks_cdc/README.md)：ODS（binlog）和 ODS（数仓）模型、覆盖 materialization、阻断质量测试。
- [独立 adapter 候选](../databricks/dbt_adapter_candidate/README.md)：profile type 为 `overseas_cdc_candidate`，不是 stock `databricks`。
- [多表 Job workflow 候选](../databricks/job_workflow_candidate/README.md)：远程任务图与运行/产物内容核验。

主路径是 Airflow → Databricks Job dbt Tasks → SQL Warehouse，不是 Airflow Worker-local dbt。当前项目默认前写门禁失败关闭，不可通过删除门禁、调用 run 替代 build 或修改配置开关上线。

现有数仓模型仍限 `cur`。`hi/di/hf/df` 新增的是 [独立 SQL 内容候选](../databricks/sql/README.md#warehouse-modes)，尚未进入本 dbt 模型、adapter、workflow 或发布验收。dbt `manifest.json` 是构建产物，不是 S3 Landing 控制文件。

整体状态和后续验收边界见 [模板总索引](../README.md)。
