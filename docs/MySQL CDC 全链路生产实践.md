# MySQL CDC 全链路生产实践

> **历史方案 / 背景资料**　原流式 Pipeline、STG 和 checkpoint 流程不适用于当前 Factory。 现行入口见[文档导航](./README.md)。

> 最后修订：2026-09-23
> 生产主线：`MySQL → Debezium/Kafka Connect → Kafka + Schema Registry → S3 → Databricks Lakeflow Declarative Pipelines → STG Delta → ODS Delta → DWD/下游`
> 参考基线：本文复用《[MySQL CDC 国内阿里云 Dataphin StarRocks 入仓实践](./MySQL%20CDC%20国内阿里云%20Dataphin%20StarRocks%20入仓实践.md)》中已经验证的双 Source Connector、接入队列、初始化冷启动、位点采集和两阶段 readiness 设计；**入仓实现仍以 Databricks 为准**，不把国内链路的调度引擎和数仓引擎替换进本文。

## 1. 生产基线与核心结论

本文统一定义 MySQL CDC 从接入、初始化、增量采集、S3 落地、Databricks 入仓、分区就绪、重跑补数到运维治理的生产契约。

核心结论：

1. **增量与初始化拆成两个 Debezium Source Connector。**增量 Source 使用 `snapshot.mode=schema_only` 持续消费 Binlog；初始化 Source 使用 `snapshot.mode=initial_only`，一轮全量完成后停止。
2. **增量 Source 采用 schema/instance 混合模式。**每个 schema 在新建或重新启用时独立选择；实例共享只是减少重复 Binlog IO 的补充能力，不能在实例层统一强制。高表量、高变更吞吐或反压风险库优先库级独立 Source，小库和中低流量库可加入实例共享 Source。
3. **Kafka 使用 Confluent Avro + Schema Registry，S3 使用 Avro 文件。**STG 通过 Auto Loader 读取 S3，保留完整 Debezium Envelope。
4. **S3 是 Landing，不等于仓内 STG。**Databricks 主线保留 `STG Delta`，用于原始事件留存、重放、Schema 演进隔离和问题审计。
5. **ODS 是 CDC 事件层，不是当前态镜像。**一条 Debezium 事件对应一条 ODS 记录；DELETE 使用 `coalesce(after, before)` 保留删除前业务字段；不在 ODS 使用 `apply_changes` 抹平事件历史。
6. **当前态由 DWD 构建。**按业务主键和 `__cdc_seq`（必要时再结合 `__cdc_ts`、批次或行哈希）收敛重复快照与增量事件。
7. **就绪分为 Landing 闭合与 ODS 消费完成两个阶段。**控制面先锁存 `landing_ready`，Databricks 完成目标小时后记录 ODS 加载结果，再锁存 `is_ready`。
8. **对象存储 LIST、STG 最大摄入时间和 Pipeline Run 成功都不是单独的完整性证明。**最终判断必须满足统一的位点门闸和加载时序。
9. **时间语义必须统一。**`PARTITION_TIMEZONE`、S3 Sink `timezone`、路径 `hr=yyyyMMddHH`、Databricks 作业参数和 `biz_hour_key` 必须使用同一 IANA 时区。
10. **控制面与数据面分离。**`cdc-manager` 管配置、位点、初始化轮次、readiness 和加载记录；Databricks 负责 S3 → STG → ODS → DWD 的计算和 Delta 状态。

## 2. 总体架构与职责边界

```mermaid
flowchart TB
  CM["CDC Manager<br/>目录 · Connector · 初始化 · 位点 · Readiness · 审计"]

  subgraph SOURCE["① MySQL 与 Debezium Source"]
    MYSQL[(MySQL)]
    INC["增量 Source<br/>schema 级独立 / instance 级共享<br/>schema_only"]
    INIT["初始化 Source<br/>initial_only"]
    MYSQL --> INC
    MYSQL --> INIT
  end

  subgraph KAFKA["② Kafka + Schema Registry"]
    DATA["业务 Topic<br/>cdc.{instance}.{schema}.{table}"]
    SCH["Schema Change Topic<br/>cdc.{instance}"]
    SR[(Schema Registry)]
    SR -. Avro Schema .-> DATA
  end

  subgraph LANDING["③ Kafka Connect S3 Sink"]
    DSINK["业务 S3 Sink<br/>Avro"]
    SSINK["Schema S3 Sink<br/>JSON"]
    S3[("S3 Landing<br/>hr=yyyyMMddHH")]
  end

  subgraph DBX["④ Databricks Lakehouse"]
    AL["Auto Loader / Lakeflow Pipeline"]
    STG[("STG Delta<br/>完整 Envelope")]
    ODS[("ODS Delta<br/>一行一 CDC 事件")]
    FIN["ODS hour finalizer<br/>写 cdc_load_record"]
    DWD[("DWD 当前态 / 历史态")]
    AL --> STG --> ODS --> FIN --> DWD
  end

  INC --> DATA
  INIT --> DATA
  INC --> SCH
  DATA --> DSINK --> S3
  SCH --> SSINK --> S3
  S3 --> AL
  CM -. 配置与状态 .-> INC
  CM -. 配置与状态 .-> INIT
  CM -. 位点采集 .-> DSINK
  CM -. landing_ready .-> AL
  FIN -. ODS 完成记录 .-> CM
```

### 2.1 组件职责

| 组件 | 负责 | 不负责 |
| --- | --- | --- |
| `cdc-manager` | 实例/库/表目录、Connector 模板和期望状态、接入队列、初始化轮次、Kafka/Binlog 位点、分区就绪、加载记录、告警、RBAC、审批和审计 | 不执行 Databricks 业务 SQL，不以自身数据库替代 Delta 数据层 |
| Kafka Connect Source | MySQL 快照和 Binlog 采集、Debezium Envelope 生成 | 不判断 S3 小时完整，不判断 ODS 完成 |
| Kafka + Schema Registry | 事件缓冲、分区顺序、Avro Schema 管理 | 不提供业务小时最终就绪结论 |
| Kafka Connect S3 Sink | 消费业务 Topic 并写 S3 Avro；Schema Change Topic 写 S3 JSON | 不通过文件数量声明完整性 |
| S3 Landing | 保存可重放的原始文件和路径分区 | 不等同于 STG Delta，不是最终 readiness 事实源 |
| Databricks Pipeline | Auto Loader 摄入、STG/ODS Delta 建表与演进 | 不重建 Kafka/Binlog 门闸算法 |
| Databricks Job finalizer | 在目标小时确实被处理后写 `cdc_load_record` 并触发/等待 finalize | 不能只凭 Job 成功就宣告任意小时完成 |
| DWD/下游 | 按业务主键构建当前态、拉链或指标 | 不直接依赖未闭合 Landing 小时 |

### 2.2 数据层语义

| 层 | 载体 | 语义 | 典型用途 |
| --- | --- | --- | --- |
| Kafka | Avro 消息 | Debezium 原始事件、按 Topic Partition 有序 | 缓冲、重放、削峰 |
| S3 Landing | Avro 文件 | 对象存储落地，目录按事件时间小时组织 | 长周期回放、审计、灾备 |
| STG Delta | Streaming Table | 完整 Debezium Envelope + 摄入元数据 | Schema 隔离、重放、问题定位 |
| ODS Delta | Streaming Table | 展开后的事件流，一行一事件 | 统一 CDC 消费入口 |
| DWD | Delta 表/视图 | 按业务规则收敛后的当前态或历史态 | 报表、指标、服务层 |

## 3. 命名、路径与时间契约

### 3.1 全局唯一标识

全链路主键必须至少包含：

```text
src_instance + src_schema + src_table
```

推荐约定：

| 对象 | 约定 | 示例 |
| --- | --- | --- |
| 库级增量 Source | `cdc2kafka-{instance}-{schema}` | `cdc2kafka-i002-sales` |
| 实例共享增量 Source | `cdc2kafka-{instance}` | `cdc2kafka-i002` |
| 初始化 Source | `cdc2kafka-init-{instance}-{schema}` | `cdc2kafka-init-i002-sales` |
| 业务 Topic | `cdc.{instance}.{schema}.{table}` | `cdc.i002.sales.orders` |
| Schema history topic | `schema-changes.{instance}.{schema}` | `schema-changes.i002.sales` |
| S3 Sink | `kafka2s3-{instance}-{schema}` | `kafka2s3-i002-sales` |
| STG 表 | `stg_{schema}__{table}_{instance}_rt` | `stg_sales__orders_i002_rt` |
| ODS 表 | `ods_{schema}__{table}_{instance}_hi` | `ods_sales__orders_i002_hi` |

Databricks 标识符中的连字符、点号等必须通过稳定 slug 规则转换，并在控制面保存映射；不得由不同作业各自临时转换。

### 3.2 S3 路径

业务数据模板：`templates/kafka-connector/kafka2s3-${instance_name}-${schema}.json`。

```text
s3://{bucket}/{workspace}/data_integration/cdc/{instance}/{schema}/
  cdc.{instance}.{schema}.{table}/hr=yyyyMMddHH/*.avro
```

Schema Change 模板：`templates/kafka-connector/kafka2s3-schema_changes.json`。

```text
s3://{bucket}/{workspace}/data_integration/cdc/schema_changes/
  cdc.{instance}/hr=yyyyMMddHH/*.json
```

Auto Loader 必须读取 Topic 根目录，不能固定读取某一个 `hr=` 子目录；Checkpoint 和 schemaLocation 必须按环境、实例、库、表隔离。

### 3.3 时间语义

- `source.ts_ms`：数据库变更时间，用于 S3 小时分区。
- `__s3_part_dt`、`__s3_part_hr`：从文件路径 `hr=yyyyMMddHH` 解析出的业务分区。
- `__ingest_ts`：文件进入 STG Delta 时的 Databricks 时间，仅用于观测，不证明上游完整。
- `__cdc_ts`：ODS 中透传的 `source.ts_ms`。
- `biz_hour_key`：`PARTITION_TIMEZONE` 下的 `yyyyMMddHH`，是控制面 readiness 和加载记录的统一小时键。
- 控制面数据库中的普通 `DATETIME` 统一按 UTC 保存；展示时再转分区时区。

### 3.4 各段数据契约

| 链路段 | 契约 |
| --- | --- |
| MySQL → Kafka | Key 通常是主键结构；Value 是包含 `before/after/source/op/ts_ms` 的 Debezium Envelope，并由 Schema Registry 管理版本 |
| Kafka → S3 | 业务 Topic 写 Avro 容器文件；Envelope 字段位于 Avro 根结构，不额外包装 JSON `payload` |
| S3 → STG | 保留完整 Envelope，仅增加摄入时间和路径分区字段 |
| STG → ODS | 业务字段展开到顶层，CDC 元字段统一加 `__cdc_` 前缀，一行对应一个事件 |

当前 S3 Sink 设置 `store.kafka.keys=false`，因此下游不能依赖对象文件中的 Kafka Key。源表主键必须能从 `before/after` 业务列恢复；若某类 DELETE 事件无法保留主键，应在上线前调整 Source/Sink 数据契约。

## 4. Kafka Connector 生产契约

Connector 运行配置以控制面保存的模板和已部署配置为准，仓库 JSON 用于生成、评审和回归验证。

### 4.1 增量 Source：schema/instance 混合模式

系统同时提供两个增量模板：

- 库级独立：`templates/kafka-connector/cdc2kafka-${instance_name}-${schema}.json`，名称 `cdc2kafka-{instance}-{schema}`；
- 实例级共享：`templates/kafka-connector/cdc2kafka-${instance_name}.json`，名称 `cdc2kafka-{instance}`。

每个 schema 在**新建或重新启用**时独立选择 `source_connector_mode=schema|instance`，默认 `schema`。已启用库禁止在线切换模式；如需切换，先停用，再按新模式重新启用并重新选择表。实例级不是实例全局开关，也不能强制该实例所有库共享一个 Source。

共享 Source 的 `database.include.list` / `table.include.list` 只聚合控制面中 `enabled=1 AND source_connector_mode='instance'` 的库表；同实例的 schema 模式库继续使用各自独立 Source。因此混合模式下同一 MySQL 实例仍可能存在多个 replication client，这是隔离高吞吐库与降低普通库重复 IO 之间的有意权衡。

两种增量 Source 均遵守：

- `snapshot.mode=schema_only`、`include.schema.changes=true`、`include.schema.comments=true`；
- `binary.handling.mode=base64`、`tombstones.on.delete=false`、`heartbeat.interval.ms=10000`；
- `table.include.list` 只包含控制面已启用表；
- 首次创建后必须确认 offsets 已持久化，不能仅凭 Connector/Task 为 `RUNNING` 就开始初始化。

实例共享 Source 额外约束：

- 固定 `tasks.max=1`；其 `database.server.id` 与 schema increment、schema init 一样，由 `cdc_server_id_allocation` 从 184000 起统一全局分配，不再使用实例独立号段；
- Debezium MySQL Connector 的 Binlog 流由单个 task 顺序读取，调大 `tasks.max` 不会把表分摊给多个 task，也不会形成 Binlog 并行消费或负载均衡；
- `table.include.list` 没有可据此制定架构的“2000 张表”官方固定上限，不能因为列表能容纳 2000+ 表就全面采用实例模式；选型还必须压测配置大小、启动/恢复时间、schema history、峰值变更吞吐、下游反压与故障域；
- 共享 Source 一旦反压或故障，会同时影响全部共享成员。预计表多、热点明显、恢复窗口严格的 schema 应保持库级独立 Source。
- 停用 instance 模式成员时只刷新聚合清单并保留实例级 offsets；最后一个共享成员停用时删除共享 Connector，但仍保留 offsets，避免重新启用实例共享模式时丢失实例级 Binlog 位点。若控制面数据库事务回滚，则按删除前 Kafka Connect 实际配置重建 Connector。

### 4.2 初始化 Source

模板：`templates/kafka-connector/cdc2kafka-init-${instance_name}-${schema}.json`。

关键约束：

- `snapshot.mode=initial_only`；
- 与增量 Source 使用相同业务 Topic 前缀；
- `include.schema.changes=false`；
- 使用独立 Schema history topic；
- 每库固定名称串行复用，一轮只处理本轮表集合；
- 一轮完成后由控制面停止，不作为长期健康检查对象。

每轮初始化必须严格冷启动：

```text
stop 旧 init connector
→ DELETE connector offsets
→ 确认 offsets 为空
→ 若 connector 已删除但 offsets topic 仍残留，则写 tombstone 并再次确认
→ DELETE 旧 connector
→ POST 同名 initial_only connector
```

禁止从上轮半截 offsets 恢复“新一轮”初始化。初始化 `r` 事件和增量 `c/u/d` 事件可进入同一 Topic；重复由 DWD 的确定性排序和幂等逻辑收敛。

### 4.3 S3 Sink

关键配置：

- `format.class=...AvroFormat`；
- `partitioner.class=...TimeBasedPartitioner`；
- `partition.duration.ms=3600000`；
- `path.format='hr'=yyyyMMddHH`；
- `timestamp.extractor=RecordField`；
- `timestamp.field=source.ts_ms`；
- `rotate.schedule.interval.ms=120000`；
- `timezone=${PARTITION_TIMEZONE}`。

`flush.size` 和滚动参数影响文件大小及可见延迟，但不参与完整性判定。S3 Sink 的 consumer group 位点才是 Landing 门闸事实之一。

### 4.4 消息大小、压缩与整链一致性

单行大字段会同时穿过 MySQL Connector、Kafka Broker、Source producer、Sink consumer 和 S3 Writer。以下上限必须按“最大 CDC Envelope + Avro 开销”统一评估：

```text
Broker/topic max message bytes
>= Source producer max.request.size
并确保 Sink consumer fetch.max.bytes / max.partition.fetch.bytes 足够读取该消息
```

实际配置还受 Connect Worker 级 `producer.*`、`consumer.*` 和云服务上限影响。上线前必须用最大预期行宽做 `c/u/d/r` 四类事件测试；不能只提升某一个组件的上限。压缩可降低网络和存储成本，但不能修复不一致的消息上限。

## 5. 接入、加表与初始化

### 5.1 接入队列

同一实例、同一库的操作必须串行：

- `create_schema`：新库接入；
- `add_tables`：已有库加表；
- `trigger_snapshot`：已接入表重新初始化。

队头执行时可以合并同库仍为 `pending` 的表，减少反复修改 `table.include.list` 和重复启动初始化 Source。不同库可并行，但仍受 Kafka Connect、MySQL 和 Databricks 配额约束。

### 5.2 新库接入

1. 在控制面登记实例、库、表、`first_hour_key`，并为该 schema 选择 `source_connector_mode`；默认 `schema`，只有中低流量库才建议选择 `instance`。
2. 创建业务 Topic，并校验分区数、副本数、保留策略和消息上限。
3. 创建增量 Source，等待其产生持久化 offsets。
4. 创建 S3 Sink，确认 consumer group 为 `STABLE`。
5. 在 Databricks 注册表中登记表，并准备 Catalog/Schema、External Location/Volume、权限、Checkpoint 和 Pipeline 参数。
6. 启动一轮 `initial_only` 初始化。
7. 验证 S3、STG、ODS 和控制面加载记录，再开放 DWD/下游依赖。

### 5.3 已有库加表

安全顺序：

```text
确认增量 Source 已有持久化位点 P1
→ 预建 Topic
→ 更新该库的 effective Source table.include.list（库级或实例共享）
→ 启动新增表初始化，取得快照点 P2
→ 保证 P1 <= P2
→ 更新 Databricks 表注册和 Pipeline
```

仅看到 effective Source 为 `RUNNING` 不足以继续。若新 Source 尚未 flush offsets，本轮任务保持等待，不产生一半成功的 Connect 副作用。

### 5.4 初始化门闸

若初始化轮次的开始时间不晚于目标小时结束，则该库尚未锁存的目标小时不得新产生 `landing_ready`。已经锁存的历史小时不回退。这样可避免 ODS 在全量 `r` 事件仍写入时把该小时误判为闭合。

## 6. Schema 采集与演进

### 6.1 分层策略

| 位置 | 策略 |
| --- | --- |
| Debezium | 采集 Schema Change；业务消息保持 Debezium Envelope |
| Schema Registry | 管理 `<topic>-value` 版本和兼容性 |
| S3 | 业务 Avro、Schema Change JSON 分开落地 |
| STG | `cloudFiles.schemaEvolutionMode=addNewColumnsWithTypeWidening`，保留嵌套结构 |
| ODS | Delta 流式读取 `mergeSchema=true`，展开 `after/before` |
| DWD | 显式处理业务类型、主键和历史模型变化 |

加列和可安全拓宽类型可以自动演进；删列、重命名、类型收窄、主键变化、时间精度变化必须走评审、兼容窗口、回放/重建和下游验收。Schema Change 文件是审计依据，不能代替真实数据文件的 Avro Schema 和 Delta 表结构检查。

### 6.2 变更发布顺序

1. 评估 Registry 兼容性、Databricks 类型映射和 DWD 影响。
2. 先让 STG/ODS 代码兼容新旧 Schema。
3. 执行 MySQL DDL。
4. 观察 Schema Change Topic/S3、Registry 新版本和 Auto Loader 演进。
5. 验证 STG 嵌套字段、ODS 顶层字段及历史分区查询。
6. 对非 additive 变更执行受控重放或重建，不直接对生产 Pipeline 做无评估 Full Refresh。

## 7. Databricks 入仓

### 7.1 调度模式

| 模式 | 适用场景 | Readiness 要求 |
| --- | --- | --- |
| Continuous | 低延迟持续摄入 | 另设小时 finalizer；不能把 Pipeline 持续运行视为某小时完成 |
| Triggered | 按固定周期批量推进 | Job 应在目标小时 `landing_ready=1` 后启动，或证明本次处理完成时间晚于 `landing_ready_at` |
| File Arrival | 文件到达触发、降低空跑 | 仍需处理空小时和漏触发；文件到达不等于小时闭合 |

推荐以 `(instance, schema)` 为一个 Pipeline/Job 单元，表清单由注册表驱动。若表数、吞吐或 Schema 演进压力过大，再按表组拆分。

### 7.2 STG：S3 → Delta

实现参考：`cdc-ingestion-pipeline-template/transformations/stg_ingestion.py`。

生产要求：

- `spark.readStream.format("cloudFiles")`；
- `cloudFiles.format=avro`；
- `cloudFiles.schemaEvolutionMode=addNewColumnsWithTypeWidening`；
- 使用 Managed File Events 或独立通知队列，不能多个流共享错误的 Checkpoint；当前模板从 `stg_cdc_table_registry` 读取表清单，并通过 Unity Catalog Volume 映射到 S3 Landing；
- 从 `_metadata.file_path` 提取 `__s3_part_dt`、`__s3_part_hr`；
- 增加 `__ingest_ts=current_timestamp()`；
- 保留 `before`、`after`、`source`、`op` 等完整 Envelope；
- 表属性开启 `delta.enableTypeWidening=true`；`cloudFiles.maxFileAge` 会影响旧文件发现，当前模板的 `14 days` 不适合直接承担更早历史重放，历史补数应使用专用 Checkpoint/参数和隔离验收；
- 按 `__s3_part_dt`、`__s3_part_hr` 分区。

目录不存在或为空时可以暂不注册该表，但这只是避免 Pipeline 构建失败，**不能据此认定该小时为空**。

### 7.3 ODS：STG Delta → 事件层

实现参考：`cdc-ingestion-pipeline-template/transformations/stg_to_ods.py`。

推荐投影：

```text
__s3_part_dt
__s3_part_hr
__cdc_op      <- op
__cdc_ts      <- source.ts_ms
__cdc_seq     <- concat(source.file, lpad(source.pos, 20, '0'))
业务列         <- coalesce(after, before).*
__ingest_ts
```

约束：

- 流式读取 STG 使用 `mergeSchema=true`；
- ODS 继续按 `__s3_part_dt`、`__s3_part_hr` 分区；
- INSERT/UPDATE 取 `after`，DELETE 在 `after` 为空时取 `before`；
- 不使用 `apply_changes` 将 ODS 变成唯一当前态；
- 对同一业务键出现多条 `r/c/u/d` 记录视为正常事件历史；
- `__cdc_seq` 必须处理 Binlog 文件名排序、空位点和快照事件的兼容情况，生产 DWD 不应只按字符串自然排序盲目取最大。

### 7.4 DWD 当前态

DWD 应显式定义：

- 业务主键；
- 事件排序键和并列裁决规则；
- DELETE 过滤或软删除表达；
- 初始化 `r` 与增量事件重复时的幂等策略；
- 旁路全量批次与 Binlog `__cdc_seq` 的可比规则。

旁路 JDBC 全量没有同一 Debezium `source.file/source.pos`，不得直接和 Binlog 序列拼接比较。若必须旁路补数，应增加独立批次域和明确优先级。

## 8. Databricks 与控制面 Readiness 集成

### 8.1 两阶段状态

```text
LANDING_READY   = Signal⓪ ∧ Signal① ∧ Signal②
PARTITION_READY = LANDING_READY ∧ Signal③
```

- Signal⓪：增量 Source 和 S3 Sink Connector/Task 健康。
- Signal①：Source Binlog 跨小时、无初始化阻塞、S3 Sink consumer group 稳定且所有 Kafka partition 越过门闸 offset。
- Signal②：当前时间超过 `hour_end + QUIET_WINDOW_SEC`。
- Signal③：Databricks ODS 在 Landing 闭合后完成目标小时消费，并留下有效加载记录。

完整算法见《[MySQL CDC 表分区数据就绪判定方案](./MySQL%20CDC%20表分区数据就绪判定方案.md)》。

### 8.2 推荐 Job DAG

```text
cdc-manager 位点采集与 landing readiness
→ wait_landing_ready（按表或按本次表集合）
→ Databricks Pipeline：Auto Loader → STG Delta → ODS Delta
→ ods_hour_finalize
    1. 校验 Pipeline Run 成功
    2. 校验目标表目标小时已处理
    3. 写 cdc_load_record(layer='ods', status='ok'|'skipped')
    4. 调用 /api/v1/status/readiness/{instance}/{schema}/{table}/{hour}/finalize
→ DWD / 下游
```

当前 `post_pipeline_update_cdc_status.ipynb` 的作业级同步时间可继续作为运维观测，但它不是按表、按小时的 Signal③ 证据。应新增或改造 `ods_hour_finalize`，将每个目标小时写入控制面。

### 8.3 ODS 完成记录

Signal③只接受：

```text
landing_ready = 1
AND cdc_load_record.layer = 'ods'
AND cdc_load_record.status IN ('ok', 'skipped')
AND cdc_load_record.loaded_at >= landing_ready_at
```

`rows_hint` 是观测值，不是完整性条件。空小时必须先确认 `landing_ready=1`，再验证该小时确无输入并写 `status='skipped'`；禁止在 Landing 未闭合时把“暂时没有文件”当作空小时。

## 9. 重跑、补数与数据校正

### 9.1 ODS 小时重跑

1. 暂停目标表的 DWD/下游消费。
2. 删除目标小时的 ODS 加载记录；控制面应清除 `ods_consumed/is_ready/ready_at`，保留 `landing_ready`。
3. 按设计选择覆盖目标 Delta 分区、删除后重放，或使用隔离表重建后交换。
4. 从 STG 重放目标小时到 ODS，完成数据质量校验。
5. 写新的 `cdc_load_record`；其 `loaded_at` 必须晚于 `landing_ready_at`。
6. 调用 finalize 或等待周期评估，再恢复下游。

### 9.2 Landing 重放

若 S3 文件损坏或需要从 Kafka 重放：

- 先冻结目标 Topic/表的自动下游；
- 明确 S3 覆盖、追加和重复文件策略；
- 使用新 Checkpoint 或显式重置范围，避免 Auto Loader 将已处理文件静默跳过；
- 允许 STG/ODS 出现重复事件，但 DWD 必须可幂等收敛；
- 若修复改变了历史 Landing 完整性边界，走审批校正，不能直接伪造 `landing_ready`。

### 9.3 Full Refresh 风险

Lakeflow/DLT Full Refresh 可能重建整张流表并放大 S3 扫描、计算成本和下游变化。除非完成影响评估、备份、回滚和窗口审批，否则优先使用小时范围重放或隔离表校正。

## 10. 可观测、告警与治理

至少监控：

| 指标/状态 | 典型告警 |
| --- | --- |
| Source/Sink Connector 与 Task | FAILED、非预期 STOPPED、重启风暴 |
| Source Binlog | 长时间不前进、处于 snapshot、落后 master 超阈值 |
| Kafka consumer | group 非 `STABLE`、Lag 持续增长、分区缺样本 |
| S3 Sink | 写入失败、滚动异常、权限或 KMS 错误 |
| Auto Loader | backlog 增长、文件通知失效、Checkpoint 异常 |
| Pipeline | Run failed、持续无 progress、Schema 演进失败 |
| Readiness | `landing_ready` 超时、`landing_ready=1/is_ready=0` 超时 |
| Delta | 小文件、分区倾斜、写冲突、表历史异常增长 |

运维操作必须记录操作者、原因、目标实例/库/表/小时、前后状态和审批单。生产凭据进入 Secret Scope/密钥管理，不写入 Notebook、Connector 模板或日志。

## 11. 生产验收清单

### 11.1 上游与 Landing

- [ ] 增量 Source 使用 `schema_only`，初始化 Source 使用 `initial_only`；每个 schema 的 `source_connector_mode` 与实际 effective Source 一致。
- [ ] 实例共享 Source 固定 `tasks.max=1`、使用独立 server ID，聚合清单只包含启用且选择 instance 模式的库表。
- [ ] 已验证共享 Source 的反压故障域；高吞吐/大表量库保持 schema 模式，不以“2000 张表”为硬阈值。
- [ ] 初始化重跑经过严格 offsets 清理和空值确认。
- [ ] Topic、Subject、S3 路径包含实例维度，不发生同名库表冲突。
- [ ] S3 为 Avro，路径小时和 `biz_hour_key` 使用同一时区。
- [ ] Source/Sink 位点采集可持续写入控制面。
- [ ] 低流量和空小时不依赖 S3 LIST 也可闭合。

### 11.2 Databricks

- [ ] Auto Loader 使用独立 Checkpoint/schemaLocation，能从 Topic 根目录持续摄入。
- [ ] STG 保留完整 Envelope 和 `__ingest_ts/__s3_part_dt/__s3_part_hr`。
- [ ] ODS 为一行一事件，DELETE 业务列正确，未用 `apply_changes` 抹平。
- [ ] 加列可贯穿 Registry、Avro、STG 和 ODS；复杂 DDL 有人工流程。
- [ ] Triggered、Continuous、File Arrival 各模式均有对应小时 finalizer。
- [ ] 空小时在 Landing 闭合后写 `skipped`。

### 11.3 Readiness 与恢复

- [ ] `landing_ready` 和 `is_ready` 正常锁存，不因瞬时故障回退。
- [ ] 初始化运行期间不会新放行受影响小时。
- [ ] ODS 旧成功记录早于 `landing_ready_at` 时不能放行。
- [ ] 删除 ODS 加载记录只重置 Signal③，不清除 Landing 历史闭合事实。
- [ ] Auto Loader backlog、Pipeline 失败、Checkpoint 卡住均不会误放行。
- [ ] 小时重跑、S3 重放和 Full Refresh 均完成演练与审计。

## 12. 实现索引与差异说明

| 主题 | 当前实现/参考 |
| --- | --- |
| 库级增量 Source 模板 | `templates/kafka-connector/cdc2kafka-${instance_name}-${schema}.json` |
| 实例共享增量 Source 模板 | `templates/kafka-connector/cdc2kafka-${instance_name}.json` |
| 初始化 Source 模板 | `templates/kafka-connector/cdc2kafka-init-${instance_name}-${schema}.json` |
| S3 业务 Sink | `templates/kafka-connector/kafka2s3-${instance_name}-${schema}.json` |
| S3 Schema Sink | `templates/kafka-connector/kafka2s3-schema_changes.json` |
| STG Pipeline | `cdc-ingestion-pipeline-template/transformations/stg_ingestion.py` |
| ODS Pipeline | `cdc-ingestion-pipeline-template/transformations/stg_to_ods.py` |
| Databricks 作业状态观测 | `cdc-ingestion-pipeline-template/post_pipeline_update_cdc_status.ipynb`、`reconcile_cdc_ingestion_status.py` |
| 初始化与接入 | `cdc-manager/app/services/onboard_tasks.py`、`init_connector.py`、`connect_offsets.py` |
| Source 选型与聚合 | `cdc-manager/app/services/source_connectors.py`、`cdc-manager/app/services/catalog.py` |
| 位点与 readiness | `cdc-manager/app/services/binlog_progress.py`、`offsets.py`、`readiness.py`；按 effective Source 处理并按 Connector 去重 |
| API | `cdc-manager/app/routers/status.py` |
| 控制面表 | `cdc-manager/sql/mysql_schema.sql` |

当前仓库的控制面和部分模板同时服务国内链路，因此某些模块仍含另一套调度/存储实现。本文的 Databricks 生产主线只复用其通用控制面算法；Databricks Job/Pipeline 的部署、鉴权和 `ods_hour_finalize` 必须按本节契约单独落实。文档、代码和实际部署不一致时，不得静默选择其一：应记录差异、补齐实现并执行回归验收。
