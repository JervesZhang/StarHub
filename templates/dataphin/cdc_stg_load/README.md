# cdc_stg_load（已下线）

仓内不再落 StarRocks `stg_*_hi`。OSS `hr=*.parquet` 即 Landing / STG，
`cdc_ods_load` 直接 `FILES(parquet)` 打平写入 ODS。

本目录模板为空跑成功，仅兼容尚未下线的存量 Dataphin 节点。

请：

1. 把任务依赖改为 `cdc_schema_evolve_*` → `cdc_ods_load_*`
2. 下线 / 取消发布 `cdc_stg_load_*`
3. 存量 `stg_*` 表确认无补数依赖后 `DROP`

加载说明见 [`../cdc_ods_load/README.md`](../cdc_ods_load/README.md)。
