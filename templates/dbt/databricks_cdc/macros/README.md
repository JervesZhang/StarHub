# dbt 宏与前写门禁

- [cdc_replace.sql](cdc_replace.sql)：stock `databricks` materialization，验证目标 relation 与 FQN、目标已存在，再生成小时/cur 条件覆盖；不使用未经验证的 adapter 条件覆盖 dispatch。
- [cdc_remote_prewrite.sql](cdc_remote_prewrite.sql)：每次写入前的必经边界，目前始终拒写 `UNWIRED`。返回 true、CLI flag 或 receipt 都不能替代可信运行时核验。
- [generate_schema_name.sql](generate_schema_name.sql)：保持明确配置的目标 schema，避免 dbt 默认拼接导致目标漂移。

禁止删除前写宏或改为无条件成功以启用 Cloud。`hi/di/hf/df` 的分区覆盖 materialization 未在这里接线；独立 SQL 生成不等于本项目已支持。更多固定参数、profile 和构建边界见 [项目 README](../README.md)。
