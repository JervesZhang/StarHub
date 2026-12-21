# cdc_dwd_readiness_{instance}_{schema}_{table}_{mode}

**表级**闸门。直连 cdc-manager MySQL，只核一张 DWD 表本小时 `cdc_load_record` 成功记录。与**同表** DWD 衍生 / ADS 组成独立 DAG，**不要**挂进整库入仓任务组，也**不要**一张任务扫全库 DWD。

判定与 `cdc_dwd_load` 单表口径一致：`layer=dwd_{mode}` 且 `status in (ok, skipped)`，且 `loaded_at` **不早于** 同小时同表 `layer=ods` 成功记录。**单次判定，不轮询**：未就绪立即失败、不挂起调度实例；失败信息带 `reason`（`dwd_record_missing` / `dwd_status=failed` / `ods_record_missing` / `dwd_loaded_at_before_ods` 等），由任务级重跑等待就绪。

`bizdate` / `bizhour` 与 cdc-manager **`PARTITION_TIMEZONE`**、OSS `hr=`、Sink `timezone` 为同一 IANA 时区。

## 文件

| 文件 | 任务名示例 |
| --- | --- |
| `cdc_dwd_readiness_template.py` | `cdc_dwd_readiness_mysql_a_bigdata_test_orders_cur` |

同一源表多种 `table_mode`（如 `cur` / `chain`）各建一个任务、各一条 DAG，互不依赖。

## 编排

入仓仍是 Schema 级，到 DWD 加载为止；**消费侧按表闭环**：

```text
# 入仓 DAG（整库，不含下游消费）
cdc_ods_load_{instance}_{schema}
  → cdc_dwd_load_{instance}_{schema}          # 写 cdc_load_record layer=dwd_*

# 表级消费 DAG（每表独立；用本任务单次核 MySQL，不要产出物依赖整库 dwd_load）
cdc_dwd_readiness_{instance}_{schema}_{table}_{mode}
  → 同表 DWD 衍生 / ADS / 报表
```

禁止：

```text
cdc_dwd_load_{instance}_{schema}
  → cdc_dwd_readiness_{instance}_{schema}     # 整库闸门
  → 所有表的 ADS                              # 会把全库 DWD 绑成一个大 DAG
```

`cdc_dwd_table` 不存在、未启用、软删，或源表/库/实例无效时，记录 INFO 日志、输出 `SKIPPED=1` 并成功退出（退出码 `0`）；不再查询加载记录，也不输出 `DWD_READY=1`。有效启用表仍按上述口径判定 readiness，未就绪、控制面查询失败或配置非法仍失败。

## 参数

| 变量 | 示例 | 说明 |
| --- | --- | --- |
| `SRC_INSTANCE` / `SRC_SCHEMA` | `mysql_a` / `bigdata_test` | |
| `SRC_TABLE` | `orders` | **必填**；只核这一张源表 |
| `TABLE_MODE` | `cur` | **必填**；`cur\|chain\|hi\|di\|hf\|df`，对应 `layer=dwd_{mode}` |
| `BIZDATE` / `BIZHOUR` | `20260420` / `14` | 与 PARTITION_TIMEZONE 日历小时一致；`di`/`df` 仍按该小时键查记录，须与写入该日快照的 `cdc_dwd_load` 实例同一 `biz_hour_key` |
| `MYSQL_HOST` / `MYSQL_PORT` / `MYSQL_USER` / `MYSQL_PASSWORD` | | cdc-manager 控制面；**必填** |
| `MYSQL_DB` | `lute_cdc_metadata` | 控制面库名 |

任务运行时限可设很短（单次查询），**不留挂起**；就绪靠任务级重跑：建议重跑 **6 次 × 5 分钟**，覆盖本表 DWD 晚于消费任务启动的情况。
