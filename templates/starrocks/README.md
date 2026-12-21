# StarRocks SQL Templates（DWD）

对应文档：[MySQL CDC 国内阿里云 Dataphin StarRocks 入仓实践 §4.4](../../docs/MySQL%20CDC%20国内阿里云%20Dataphin%20StarRocks%20入仓实践.md#44-dwd-层四种消费形态镜像--拉链--分区增量--分区全量)。

可执行 Demo（Iceberg 源示例）：[`starrocks-demo/`](../../starrocks-demo/)。

## 目录

| 文件 | 形态 | 说明 |
| --- | --- | --- |
| `dwd_cur_ddl.sql` / `dwd_cur_upsert.sql` | `_cur` | SCD Type 1 当前态镜像（无时间分区） |
| `dwd_chain_ddl.sql` / `dwd_chain_upsert.sql` | `_chain` | SCD Type 2 历史拉链（无时间分区） |
| `dwd_hi_ddl.sql` / `dwd_hi_upsert.sql` | `_hi` | 小时分区增量（稀疏） |
| `dwd_di_ddl.sql` / `dwd_di_upsert.sql` | `_di` | 日分区增量（稀疏） |
| `dwd_hf_ddl.sql` / `dwd_hf_upsert.sql` | `_hf` | 小时分区全量快照（密集） |
| `dwd_df_ddl.sql` / `dwd_df_upsert.sql` | `_df` | 日分区全量快照（密集） |

四种形态正交，**按需择一或并存，不要默认全建**。

## 占位符

| 占位符 | 含义 | 示例 |
| --- | --- | --- |
| `${business_project_db}` | DWD 业务库 | `dw_trade` |
| `${src_schema}` | MySQL 库名 | `bigdata_test` |
| `${table}` | 表名 | `orders` |
| `${src_instance}` | Instance | `mysql_a` |
| `${bizdate}` | 业务日 `yyyyMMdd` | `20260420` |
| `${bizhour}` | 业务小时 `HH` | `01` |

ODS 源表约定：`ingestion_cdc.ods_${src_schema}__${table}_${src_instance}_hi`。
DWD 目标表：`${business_project_db}.ods_cdc_${src_schema}__${table}_${src_instance}_{形态}`（前缀 `ods_cdc_`，避免与落地 ODS、lute_edw 历史 `ods_` 撞名）。

业务列（示例 `order_id` / `amount` / `status`）与主键按实际表替换；拉链 `__row_hash` 覆盖 `track_columns`（空则非主键业务列），开链写入、关链比较读该列。

分区：`hi/hf` 用 `PARTITION BY date_trunc('hour', dh)`，`di/df` 用 `PARTITION BY date_trunc('day', ds)`，均配 `partition_live_number`（小时表默认 720 / 天表默认 90）。**不要用 dynamic_partition**：会预建空分区；表达式分区随 INSERT 建分区、无数据不建。保留期由 cdc-manager `cdc_dwd_table.partition_live_number` 管理。

## 使用

1. 复制对应形态的 `*_ddl.sql`，替换占位符与业务列，在 StarRocks 建表。
2. 将 `*_upsert.sql` 粘贴为 Dataphin StarRocks SQL 任务（任务名建议 `cdc_dwd_${table}_${形态}`）。
3. 调度频率与 ODS 就绪判定见入仓实践 [4.6 节](../../docs/MySQL%20CDC%20国内阿里云%20Dataphin%20StarRocks%20入仓实践.md#46-dataphin-任务编排)。
