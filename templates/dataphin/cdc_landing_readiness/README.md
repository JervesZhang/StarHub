# cdc_landing_readiness / cdc_partition_readiness

对齐《MySQL CDC 表分区数据就绪判定方案（Dataphin StarRocks）》。**只调 cdc-manager HTTP API**，禁止再探 Kafka Connect REST。

`bizdate` / `bizhour` 与 cdc-manager **`PARTITION_TIMEZONE`**、OSS `hr=`、Sink `timezone` 为同一 IANA 时区（国内常用 `Asia/Shanghai`，美东 `America/New_York`）。不要写死 UTC 或东八区。

## 文件

| 文件 | 任务名示例 | 时机 |
| --- | --- | --- |
| `cdc_landing_readiness_template.py` | `cdc_landing_readiness_mysql_a_bigdata_test` | evolve 之后、`cdc_ods_load` 之前；默认只探活并打印快照。未就绪表由 ODS 按表轮询；`missing_tables` 非空不再默认失败。设 `require_all_landing_ready=true` 可恢复整库闸门 |
| `cdc_partition_readiness_template.py` | `cdc_partition_readiness_mysql_a_bigdata_test` | `cdc_ods_load` 之后、DWD 之前 |

## 编排

```text
cdc_schema_ingestion_{instance}
  → cdc_schema_evolve_{instance}_{schema}
  → cdc_landing_readiness_{instance}_{schema}     # GET readiness 探活；默认不要求 all_landing_ready
  → cdc_ods_load_{instance}_{schema}              # 按表 landing_ready 优先加载，未就绪轮询
  → cdc_partition_readiness_{instance}_{schema}   # POST finalize（Signal③）
  → cdc_dwd_load_{instance}_{schema}
```

表级消费 DAG 独立编排，见 [`../cdc_dwd_readiness/`](../cdc_dwd_readiness/)，不要并入上链。

落地检查由 `cdc_ods_load` 按表等待 `landing_ready`（默认轮询 30s、最长 30 分钟）。若仍用本任务做整库闸门，设 `require_all_landing_ready=true`，并保留任务级重跑 **6 次 × 5 分钟**。

## 参数

| 变量 | 示例 | 说明 |
| --- | --- | --- |
| `CDC_MANAGER_URL` | `http://cdc-manager:8080` | 控制面 |
| `SRC_INSTANCE` / `SRC_SCHEMA` | `mysql_a` / `bigdata_test` | |
| `BIZDATE` / `BIZHOUR` | `20260420` / `14` | 与 PARTITION_TIMEZONE 日历小时一致 |
| `HTTP_TIMEOUT_SEC` | `30` | |
| `REQUIRE_ALL_LANDING_READY` | `false` | `true` 时恢复旧行为：`all_landing_ready=0` 或 `missing_tables` 非空则失败重跑 |

`cdc_partition_readiness` 可配 `SRC_TABLES`；若提供则必须与控制面 `cdc_table` enabled 清单一致。未提供时按 GET `/status/readiness` 的 enabled 表 finalize。无就绪行时先 POST evaluate。finalize 时 cdc-manager 读 MySQL `cdc_load_record` 回写行数与 `loaded_at`，不再连 StarRocks COUNT/MAX。
