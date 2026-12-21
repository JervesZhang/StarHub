# 海外 Delta 与执行元数据 SQL 模板

这里的 SQL 是**生成内容示例，不是可直接执行的迁移/上线脚本**。示例 FQN、小时、基线、S3 URI 均须由可信固定输入生成并验证；物理目标须为 Unity Catalog Delta Managed Table，不加表级 `LOCATION`。

## 文件清单

| 文件 | 用途 |
| --- | --- |
| [ods_binlog_hour.sql](ods_binlog_hour.sql) | 逐 exact-file Parquet `read_files` + explicit schema / FAILFAST；按 `__landing_hour` 整小时条件覆盖 |
| [ods_binlog_empty_hour.sql](ods_binlog_empty_hour.sql) | 已证明合法空小时的 typed SELECT WHERE false，仍覆盖清理旧小时 |
| [ods_warehouse_cur.sql](ods_warehouse_cur.sql) | cur 完整历史重建，`REPLACE WHERE true` 有全表影响；保留删除 tombstone |
| [ods_warehouse_hi.sql](ods_warehouse_hi.sql) | 新增小时增量独立候选 |
| [ods_warehouse_di.sql](ods_warehouse_di.sql) | 新增日增量独立候选 |
| [ods_warehouse_hf.sql](ods_warehouse_hf.sql) | 新增小时全量快照独立候选 |
| [ods_warehouse_df.sql](ods_warehouse_df.sql) | 新增日全量快照独立候选 |
| [cloud_execution_ledger_mysql.sql](cloud_execution_ledger_mysql.sql) | 独立区域执行库 run 与 target lease 显式迁移候选 |
| [cloud_schedule_slot_mysql.sql](cloud_schedule_slot_mysql.sql) | 独立执行库持久小时 slot，在提交前冻结输入绑定 |

## 前提与安全

先通过 schema_evolve 创建/核验目标，再按**真实物理列序**生成 SELECT。示例无前写身份/lease/物理核验，不能复制到 Warehouse 执行。目录 403、异常或缺 done 不等于空窗口；完整历史与生命周期 preflight 不能省略。不同目标分别提交，不承诺跨表事务；旧 partition 被修正或变空仍需覆盖，不能跳过而遗留旧数据。

<a id="warehouse-modes"></a>

### ODS（数仓） hi/di/hf/df 候选

定义对齐 [国内 DWD 模式](../../dataphin/cdc_dwd_load/README.md)，物理层归属 ODS（数仓），不恢复 STG 或增加第四层。

| 模式 | 窗口/输出 | 分区与覆盖 | 调度 |
| --- | --- | --- | --- |
| `hi` | 当前小时发生变更的 PK；输出其窗口末状态，非原始事件明细 | STRING `dh=yyyyMMddHH`；仅覆盖该 dh | 每小时 |
| `di` | 当天责任小时发生变更的 PK；输出日末状态 | STRING `ds=yyyyMMdd`；仅覆盖该 ds | 常规仅日终 23 小时结束且全责任小时已就绪后 |
| `hf` | 截至小时边界全部已知 PK 的全量状态，含 tombstone | STRING `dh=yyyyMMddHH`；仅覆盖该 dh | 每小时 |
| `df` | 截至日终边界全部已知 PK 的全量状态，含 tombstone | STRING `ds=yyyyMMdd`；仅覆盖该 ds | 常规仅日终且全责任小时已就绪后 |

接口见 [warehouse_modes_candidate.py](../overseas_cdc/warehouse_modes_candidate.py)。当前只支持已批准的 **UTC Landing 小时契约**；不能对其他时区简单替换字符串。日增量起点为当日 00 点与明确源接入基线小时的较晚者；早于源责任小时不生成计划。非日终请求 di/df 会报错，而不是生成半天快照或伪造成功。

算法保守地读取**基线至所请求边界的完整 ODS 历史**，在排名/字段 carry 之前限制小时上界，复用 cur 的坐标去重、epoch/generation、缺字段与显式 NULL 区分，再按窗口内变更 PK 的 EXISTS 集合筛选增量或输出全量；不按获胜行的 Landing 小时筛选，避免遗漏窗口内到达的较旧坐标事件。相较国内上一快照算法，避免直接依赖旧目标快照，但增加全历史成本；需要独立历史/保留证明，不能只传 `complete_history=True`。

四个示例包含事件合法性、坐标冲突、生命周期、输出主键/删除标记与 `(dh|ds, PK)` 唯一性只读 preflight SQL；必须实际执行并返回零行。保留 `__is_deleted`，消费者显式过滤活跃行。合法空历史/空增量仍执行当前分区覆盖；完整快照无新事件也需输出既有状态，不能误判为空。

**初始化与回补限制：**

- 国内 di/df 首次接入用当小时 `op=r` 补昨日 ds；本候选尚未实现该补分区步骤，不视为完整国内模式等价实现。snapshot 必须由独立基线协议认证，不能把 r 自动当成任意历史时点的快照。
- 修正历史小时：hi 重建该小时，di 重建所属日；hf 重建受影响小时及之后已发布快照，df 重建所属日及之后已发布日快照。先重建 ODS，再按序重建快照并重新核验；不并发覆盖同一目标。
- 多模式配置继续参考 `cdc_dwd_table.table_mode` 和每模式 `evolved_schema_version`；四模式 Managed 建表/分区/进度、固定 run 身份、dbt materialization/tests、workflow 与发布**尚未接线**。现有 cur 校验保持不变，chain 不在本次范围。
- ODS 历史被裁剪、日责任小时缺失、版本漂移或基线未认证时不得生成可发布快照。partition retention、空分区与历史补数规则需真实环境单独验收。

本轮只有生成内容与本地专项测试，不证明 `read_files`、`REPLACE WHERE`、混合 Schema、SQL Warehouse、供应商/provider/adapter 或物理提交兼容；新文件未进入旧封存包。

## MySQL 执行库迁移

`cdc_cloud_run` / `cdc_cloud_target_lease` 与 `cdc_cloud_schedule_slot` 位于独立区域 MySQL 8 InnoDB 执行库，不是 Airflow 平台元库、业务 Schema 元仓或 Manager readiness 表。由审批迁移流程建表，不自动 DDL；先准备 run/lease ledger，再准备 schedule slot。

slot 与 run 绑定不能通过重试删除/改绑；不允许 TTL 自动解锁、失败自动释放或用取消/repair 新 run 代替原身份。Schema latest/history 与国内共享迁移不由这些文件定义。更多内容见 [模块 README](../overseas_cdc/README.md)。
