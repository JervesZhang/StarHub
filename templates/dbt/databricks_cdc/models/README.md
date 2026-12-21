# dbt 模型

| 模型 | 语义 |
| --- | --- |
| [ods_binlog.sql](ods_binlog.sql) | exact-file typed Parquet UNION ALL 或合法空小时 typed SELECT；保留每条 CDC 事件，不在本层按源 PK 去重 |
| [ods_warehouse.sql](ods_warehouse.sql) | 旧 DWD 对应的 ODS（数仓）`cur`；基于完整 ODS 历史重建当前态，保留 delete tombstone 防止迟到复活 |

两者由可信 `cdc_select_sql` 输入投影，使用 `cdc_replace` materialization；不自行读取原始 MySQL DDL，也不自动建表。模型 FQN 必须与固定目标一致，实际 SELECT 需按物理列序排列。

`hi/di/hf/df` 尚未进入本目录。新增候选见 [SQL 模式说明](../../../databricks/sql/README.md#warehouse-modes)。执行与认证边界见 [项目 README](../README.md)。
