# MySQL CDC 系统架构

> 最后修订：2026-09-23
> 实现基线：`cdc-manager/`、`templates/`、[MySQL CDC 国内阿里云 Dataphin + StarRocks 入仓实践](./MySQL%20CDC%20国内阿里云%20Dataphin%20StarRocks%20入仓实践.md)、[MySQL CDC 表分区数据就绪判定方案（Dataphin + StarRocks）](./MySQL%20CDC%20表分区数据就绪判定方案（Dataphin%20StarRocks）.md)。如文档与运行环境不一致，以当前代码、控制面数据库中的 Connector 模板及已发布 Dataphin 模板为准。

## 1. 架构结论

国内阿里云默认链路为：

```text
MySQL binlog
  → Debezium / Kafka Connect
  → Kafka（Confluent Avro + Schema Registry）
  → OSS Parquet Landing（hr=yyyyMMddHH）
  → Dataphin Python 编排
  → StarRocks ODS 事件层
  → StarRocks ODS（数仓）消费层（物理实现为 DWD 六种模式）
```

核心设计如下：

1. **增量与初始化分离。**增量 Source 使用 `schema_only` 持续消费 Binlog；初始化 Source 使用 `initial_only` 执行一次性全量快照。
2. **OSS 即 Landing/STG。**新链路不再建设仓内 `stg_*`；ODS 直接通过 `FILES(format='parquet')` 读取 OSS。
3. **数据与 Schema 分路。**业务事件写 Parquet；Schema Change 写 JSON，再进入 StarRocks Schema 元数据表。
4. **控制面 MySQL 是配置与运行状态 SoR。**目录、Connector 期望配置、接入/初始化/Dataphin 队列、位点、就绪、加载记录、告警、审批与审计均以 `lute_cdc_metadata` 为准。
5. **Dataphin 按控制面清单运行。**Schema evolve、ODS、DWD 读取 `cdc_table` / `cdc_dwd_table`，不再维护静态 `SRC_TABLES`。
6. **就绪按表、按小时判定。**ODS 逐表等待 `landing_ready`；DWD/ADS 以 ODS/DWD 加载记录形成消费闭环，默认不采用整库硬闸。
7. **CDC Manager 负责控制面编排。**除管理 Connector 外，当前实现还能通过 Dataphin OpenAPI 创建、提交、发布、同步、重试和下线任务；但不执行仓内业务 SQL。

## 2. 适用范围与设计前提

| 项目 | 约束 |
| --- | --- |
| 运行环境 | 国内阿里云；Dataphin 项目绑定 StarRocks 计算源，不依赖 EMR/Hadoop |
| StarRocks | 当前基线为 3.3.x；使用 `FILES(parquet)`，不依赖 `FILES(avro)` |
| Kafka 契约 | Confluent Avro + Schema Registry，兼容级别 `BACKWARD` |
| 调度粒度 | 默认小时批；低延迟 Flink SQL / SeaTunnel 属于旁路方案，不在本文主链路内 |
| ODS 语义 | 打平业务列，一行一个 CDC 事件，不在 ODS 做主键最终态合并 |
| 时区 | `PARTITION_TIMEZONE`、Sink `timezone`、OSS `hr=`、Dataphin `bizdate/bizhour` 必须一致；国内通常使用 `Asia/Shanghai` |
| 控制面时间 | MySQL 控制面普通 `DATETIME` 按 UTC 保存；业务分区键按 `PARTITION_TIMEZONE` 解释 |
| 多实例 | 每个 MySQL 实例使用独立 `topic.prefix=cdc.{instance}`，不得共用 |
| Schema 演进 | 自动路径只做加列和兼容类型加宽；不删列、不收窄、不自动修改主键 |

### 2.1 事实来源与兼容变体

当资料存在差异时，按以下优先级解释：

1. **运行时事实**：CDC Manager 控制面配置、数据库状态和动态 Dataphin 模板。
2. **架构语义**：本文、入仓实践与就绪判定方案。
3. **操作说明**：各模板目录中的 README。
4. **示例资产**：`templates/starrocks/*.sql` 等静态 SQL 仅用于手工参考，不覆盖动态 evolve/load 模板；例如静态示例中的固定 `BUCKETS` 不代表生产建表默认值。

主文只描述国内 OSS + Dataphin + StarRocks 基线。`templates/kafka-connector/` 中的 S3 兼容模板属于部署变体，不表示主链同时依赖 OSS 与 S3。`cdc_stg_load` 及遗留 STG SQL 仅作存量兼容，不应作为新接入依据。

## 3. 总体架构

系统分为控制面、采集面、计算编排面和存储消费面；Schema 旁路横跨采集与计算。

```mermaid
flowchart TB
  subgraph CONTROL["控制面"]
    UI["cdc-manager-front\n配置 · 运行 · Schema · 审批"]
    API["cdc-manager\nFastAPI"]
    META[("MySQL lute_cdc_metadata\n配置与状态 SoR")]
    DPO["Dataphin OpenAPI\n创建 · 提交 · 发布 · 下线"]
    UI --> API --> META
    API --> DPO
  end

  subgraph SOURCE["采集面"]
    MYSQL[("MySQL\nbinlog ROW")]
    INC["增量 Source\nschema_only"]
    INIT["初始化 Source\ninitial_only"]
    DATA_TOPIC[("业务 Topic\ncdc.{instance}.{schema}.{table}")]
    SCHEMA_TOPIC[("Schema Topic\ncdc.{instance}")]
    REG[("Schema Registry\nBACKWARD")]
    BSINK["业务 OSS Sink\nParquet"]
    SSINK["全局 Schema Sink\nJSON"]
    MYSQL --> INC
    MYSQL --> INIT
    INC --> DATA_TOPIC
    INIT --> DATA_TOPIC
    INC --> SCHEMA_TOPIC
    REG -. Avro 契约 .-> INC
    DATA_TOPIC --> BSINK
    SCHEMA_TOPIC --> SSINK
  end

  subgraph OSS["OSS Landing"]
    DATA["业务 Parquet\nhr=yyyyMMddHH"]
    SCHEMA["Schema Change JSON\nhr=yyyyMMddHH"]
    BSINK --> DATA
    SSINK --> SCHEMA
  end

  subgraph COMPUTE["Dataphin 推荐完整编排（辅助节点可选）"]
    ING["Schema ingestion"]
    EVO["Schema evolve"]
    LREADY["Landing readiness\n可选辅助任务"]
    OLOAD["ODS load\n逐表等待 landing"]
    PREADY["Partition readiness\n可选辅助任务"]
    DLOAD["DWD load"]
    DREADY["表级 DWD readiness\n独立消费 DAG 根"]
    SCHEMA --> ING --> EVO --> LREADY --> OLOAD --> PREADY
    EVO --> DLOAD
    OLOAD -. 表级 ODS 加载记录 .-> DLOAD
  end

  subgraph WAREHOUSE["StarRocks"]
    SMETA[("ingestion_cdc\nSchema history/latest/registry")]
    ODS[("ODS 事件层\nods_*_hi")]
    DWD[("ODS（数仓）\ncur/chain/hi/di/hf/df")]
    DOWN["同表衍生 · ADS · 报表"]
    ING --> SMETA
    EVO --> ODS
    DATA --> OLOAD --> ODS
    ODS --> DLOAD --> DWD
    DWD --> DOWN
    DREADY -. 调度闸门 .-> DOWN
  end

  DPO -. 部署 / 发布 / 同步 .-> ING
  API -. Connector CRUD / 状态 / Topic 预建 .-> INC
  API -. 初始化轮次 .-> INIT
  LREADY -. GET readiness .-> API
  PREADY -. POST finalize .-> API
  META -. 表清单 / 加载记录 .-> OLOAD
  META -. 模式清单 / 加载记录 .-> DLOAD
  DLOAD -. 写入 dwd_* 加载记录 .-> META
  META -. 单表模式就绪 .-> DREADY
```

边界原则：

- Kafka Connect 负责采集与落 OSS，不负责仓内建模。
- Dataphin 负责调度模板执行和 StarRocks SQL，不直接调用 Kafka Connect REST。
- CDC Manager 负责资源目录、Connector、初始化、就绪、任务编排与治理，不代替 Dataphin 执行业务数据加载。
- StarRocks 保存 Schema 元数据、ODS 事件和消费态数据；敏感连接凭据只保存在控制面 MySQL。

## 4. 采集链路与 Connector 契约

### 4.1 增量 Source

模板：`templates/kafka-connector/cdc2kafka-${instance_name}-${schema}.json`

| 配置 | 约定 |
| --- | --- |
| Connector 名 | `cdc2kafka-{instance}-{schema}` |
| `topic.prefix` | `cdc.{instance}` |
| `snapshot.mode` | `schema_only` |
| `include.schema.changes` | `true` |
| `include.schema.comments` | `true` |
| `binary.handling.mode` | `base64` |
| `heartbeat.interval.ms` | `10000`，也是空闲库停滞识别的前提 |
| Schema history topic | `schema-changes.{instance}.{schema}` |

业务 Topic 固定为 `cdc.{instance}.{schema}.{table}`，由 CDC Manager 在接入前预建；当前默认单分区、复制因子 3，以保证单表顺序、减少 OSS 小文件，并让空表也具有可判定的 Topic。预建失败时不得留下半成品 Connector 配置。增量 `database.server.id` 由控制面分配，初始化 Source 使用对应库级值加 `10_000_000`，避免两类 Source 冲突。

### 4.2 初始化 Source

模板：`templates/kafka-connector/cdc2kafka-init-${instance_name}-${schema}.json`

| 配置 | 约定 |
| --- | --- |
| Connector 名 | `cdc2kafka-init-{instance}-{schema}`，每轮复用固定名称 |
| `snapshot.mode` | `initial_only` |
| `include.schema.changes` | `false` |
| `topic.prefix` | 与增量 Source 相同，快照 `r` 事件进入同一业务 Topic |
| Schema history topic | `schema-changes.init.{instance}.{schema}` |

初始化不再向运行中的增量 Connector 发送 blocking/incremental Snapshot Signal。双 Connector 可能让 `r` 与 `c/u/d` 同时进入同一 Topic，因此系统依靠 DWD 主键、`__cdc_seq` 和 `__row_hash` 收敛，而不是假设上游绝不重复。

### 4.3 OSS Sink

| Sink | 名称 | 输入 | 输出 |
| --- | --- | --- | --- |
| 业务 Sink | `kafka2oss-{instance}-{schema}` | `cdc.{instance}.{schema}.*` | Parquet，`hr=yyyyMMddHH`，时间字段 `source.ts_ms` |
| Schema Sink | `kafka2oss-schema_changes` | 各实例 `cdc.{instance}` Schema Topic | JSON，`hr=yyyyMMddHH`，时间字段 `ts_ms` |

业务 Sink 默认 `rotate.schedule.interval.ms=120000`、`schema.compatibility=BACKWARD`；Schema Sink `flush.size=1`，每个环境只部署一个全局实例。

## 5. 接入与初始化状态机

CDC Manager 用 `cdc_schema_onboard_task` 串行同一实例/库的变更，任务类型包括 `create_schema`、`add_tables`、`trigger_snapshot`，状态为 `pending | running | succeeded | failed | cancelled`。队头可合并同库后续待执行表清单。

### 5.1 新库或加表顺序

新库首次接入时：

```text
登记实例 / 库 / 表并设置 first_hour_key
  → 预建本批业务 Topic
  → 创建增量 Source、业务 Sink，并确保全局 Schema Sink 存在
  → 将 create_schema 初始化任务入队
  → 等待增量 Source 产生持久化 offsets
  → 严格冷启动 initial_only Connector
  → 监控完成并主动 stop
  → 触发就绪回扫
```

已接入库加表或手工重新初始化时：

```text
将 add_tables / trigger_snapshot 任务入队
  → 队列执行前确认既有增量 Source offsets 已持久化
  → 加表场景预建新 Topic 并 PUT 增量 Source include.list
  → 严格冷启动 initial_only Connector
  → 监控完成并主动 stop
  → 触发就绪回扫
```

关键不变量是先取得增量位点 P1，再取得初始化快照点 P2，保证 `P1 <= P2`。仅看到 Connector `RUNNING` 不等价于 offsets 已经持久化。加表队列若尚无增量 offset，会退回等待，并且在该轮不提前预建 Topic 或修改 Connect；新库的增量 Source 和 Sink 则已在初始化任务入队前创建。

### 5.2 严格冷启动

每轮初始化没有 resume 语义，必须执行：

```text
stop 旧 init connector
  → DELETE connector offsets
  → 确认 offsets 已清空
  → DELETE connector
  → POST 同名 initial_only connector
```

若 Connector 已不存在但 offsets topic 仍有残留，控制面按原始 key/partition 写 tombstone 并再次确认。未确认清空时禁止开始新轮次。

默认每 60 秒检查初始化状态，至少观察 120 秒；本轮已产生 offsets 且不再带 `snapshot=true` 才判成功。Debezium 完成后未自动停止时，控制面主动 stop。失败轮次排障后重新冷启动，不从半截快照续跑。

初始化进行中会阻止同库尚未锁存的小时新增 `landing_ready`，但不会回收历史已锁存结果。

## 6. Schema 旁路与超集演进

```mermaid
flowchart LR
  SRC["增量 Debezium Source\ninclude.schema.changes=true"]
  TOPIC["Schema Topic\ncdc.{instance}"]
  SINK["全局 Schema JSON Sink"]
  OSS["OSS schema_changes/{topic}/hr="]
  ING["cdc_schema_ingestion_{instance}"]
  HIST[("mysql_schema_history\nmysql_schema_latest")]
  EVO["cdc_schema_evolve_{instance}_{schema}"]
  REG[("cdc_column_registry")]
  ODS["ODS CREATE / ADD / MODIFY"]
  DWD["已启用 DWD CREATE / ADD / MODIFY"]

  SRC --> TOPIC --> SINK --> OSS --> ING --> HIST --> EVO
  EVO --> REG
  EVO --> ODS
  EVO --> DWD
```

| 任务 | 粒度 | 职责 |
| --- | --- | --- |
| `cdc_schema_ingestion_{instance}` | Instance | 读取本小时和下一小时的 Schema JSON；写 `mysql_schema_history/latest`；按 `event_id` 幂等 |
| `cdc_schema_evolve_{instance}_{schema}` | Schema | 从 `cdc_table(enabled=1)` 取表；维护 ODS、`cdc_column_registry` 和已启用 DWD 的超集结构 |

演进规则：

- 列权威来源是 Schema Change JSON 的 `columns[]`；`DESC FILES` 仅用于加载时交叉校验和兼容旧文件。
- 自动执行新增列、兼容类型加宽和 Comment 同步。
- 不自动 DROP、不收窄、不修改主键；未知类型默认失败并阻断 ODS。
- `mysql_schema_history.columns_json`、`ddl_sql` 使用 `VARCHAR(1048576)`，避免宽表 Schema 事件被截断。
- evolve 同步生产业务库及 `${business_db}_dev` 的结构；开发库只做 DDL，不写业务数据。

## 7. 两级就绪模型

```text
LANDING_READY   = Signal⓪ ∧ Signal① ∧ Signal②
PARTITION_READY = LANDING_READY ∧ Signal③
```

| 信号 | 判定 | 说明 |
| --- | --- | --- |
| Signal⓪ | 增量 Source 与业务 Sink 的 Connector/Tasks 健康 | 全局 Schema Sink 故障单独告警，不阻断业务表 landing |
| Signal① | Sink consumer 已推进、group 为 `STABLE`、增量 Source 已越过目标小时水位 | 只读 Kafka 元数据和 offsets，不读取业务消息体，不依赖 Avro 解码 |
| Signal② | `now >= hour_end + QUIET_WINDOW_SEC` | 当前实现不 LIST OSS，也不读取对象 `LastModified` |
| Signal③ | ODS `cdc_load_record` 为 `ok/skipped`，且 `loaded_at >= landing_ready_at` | finalize 与周期评估均以控制面加载记录为准，不再到 StarRocks 做 `COUNT/MAX` |

### 7.1 责任小时与初始化门闸

- 表仅对 `first_hour_key` 为空或 `first_hour_key <= biz_hour_key` 的小时负责；接入前历史小时不形成缺口。
- 存在有效 init 轮次且轮次开始不晚于目标小时结束时，**仅本轮表清单内**尚未落地的表不得新增 `landing_ready`；同库未进清单的表可照常锁存。不整库强制 `all_*`。
- `all_landing_ready` / `all_partition_ready` 的分母包含全部责任表；缺少 readiness 行的表进入 `missing_tables`。

### 7.2 水位、锁存与重跑

- Source 水位满足以下任一条件：offset `ts_sec` 已越过小时结束；与 master 同文件且 behind 小于容差；或位点越过小时结束加 quiet window 时采集的 master file/pos。
- 跨 binlog 文件的 behind 使用源实例实时 `max_binlog_size` 估算，不写死固定文件大小。
- `landing_ready` 首次变为 1 后锁存，不因后续 Connector/lag 波动或新初始化轮次回退。
- 删除 ODS 加载记录只清除 `ods_consumed/is_ready`，保留 `landing_ready/landing_ready_at`；随后必须重跑 ODS，再重新 finalize/评估。

### 7.3 默认周期

| 配置 | 默认值 | 用途 |
| --- | ---: | --- |
| `STATUS_INTERVAL_SEC` | 30 秒 | 采集 Connector 状态 |
| `OFFSET_INTERVAL_SEC` | 300 秒 | 采集 Kafka/Binlog 位点，提交后立即评估 |
| `QUIET_WINDOW_SEC` | 300 秒 | 小时结束后的落地宽限 |
| `READINESS_EVAL_START_MINUTE` | 5 | 每小时从第 5 分钟开始评估上一小时 |
| `READINESS_EVAL_INTERVAL_MIN` | 0 | 每个位点采集节拍均评估 |
| `OFFSET_HISTORY_RETENTION_DAYS` | 30 天 | 位点历史保留 |

## 8. Dataphin 编排

### 8.1 推荐完整链与当前自动创建链

模板目录提供的完整辅助编排：

```text
cdc_schema_ingestion_{instance}
  → cdc_schema_evolve_{instance}_{schema}
      ├─ cdc_landing_readiness_{instance}_{schema}
      │    → cdc_ods_load_{instance}_{schema}
      │    → cdc_partition_readiness_{instance}_{schema}
      └─ cdc_dwd_load_{instance}_{schema}   # 按表等待 ODS 和前置 DWD 加载记录
```

当前 CDC Manager 通过 OpenAPI 自动创建的 schema 级链为：

```text
cdc_schema_ingestion_{instance}
  → cdc_schema_evolve_{instance}_{schema}
      ├─ cdc_ods_load_{instance}_{schema}
      └─ cdc_dwd_load_{instance}_{schema}   # 按表等待 ODS 加载记录
```

原因与补偿机制：

- `cdc_landing_readiness` 和 `cdc_partition_readiness` 仍保留为可选辅助模板，但当前没有对应自动创建模板 ID。
- 未部署 landing 辅助任务时，`cdc_ods_load` 自己逐表轮询 `landing_ready`。
- 未部署 partition 辅助任务时，`cdc_dwd_load` 自己等待 ODS `cdc_load_record`，CDC Manager 周期评估也会据此锁存 Signal③。
- 两个 load 任务共同依赖 evolve、可并行启动；DWD 按表就绪，不依赖整库 ODS 任务成功或 partition finalize 完成。DWD 默认每 30 秒轮询，累计等待预算 1800 秒（不包含实际加载耗时），应覆盖并行启动后的 ODS 等待与加载延迟。
- 因此不能把“自动链没有两个辅助节点”或“移除整库 ODS → DWD 调度依赖”解释为绕过就绪控制。
- 同表同小时强制重载仍须失效旧记录并按 ODS → DWD 串行执行；已发布任务需重新提交并发布才能更新 DAG。

CDC Manager 的 `cdc_dataphin_task` 队列负责创建、提交、发布、同步、重试和下线。创建前会反查已存在的文件/节点并复用 `file_id`，避免重复创建；上游未发布成功时下游保持待执行。

### 8.2 任务职责

| 模板 | 粒度 | 关键职责 |
| --- | --- | --- |
| `cdc_schema_ingestion_template` | Instance | Schema JSON 入仓；每实例仅一个 |
| `cdc_schema_evolve_template` | Schema | ODS/DWD 建表与超集演进 |
| `cdc_landing_readiness_template` | Schema | 默认探活与打印快照；设 `REQUIRE_ALL_LANDING_READY=true` 才启用整库硬闸 |
| `cdc_ods_load_template` | Schema | 按责任表等待 landing；`FILES(parquet)` 打平写 ODS；写 `layer=ods` 加载记录 |
| `cdc_partition_readiness_template` | Schema | ODS 后批量 finalize Signal③ |
| `cdc_dwd_load_template` | Schema | 按 `cdc_dwd_table` 加载六种模式；逐表等待 ODS 加载记录 |
| `cdc_dwd_readiness_template` | 表 + 模式 | 单次核验 `dwd_{mode}` 记录，作为同表下游独立 DAG 根 |
| `cdc_dwd_datetime_repair` | 表/批次 | 对历史 DWD DATETIME 偏差执行受控修复 |
| `cdc_stg_load` | 兼容存量 | 已下线空跑模板；新链路不得新增 |

### 8.3 ODS 加载

- 表范围：`cdc_table.enabled=1` 且当前小时属于其责任小时。
- 每表先查 `landing_ready=1`；默认每 30 秒轮询，最长 1800 秒，超时必须失败。
- OSS 无文件只在 Landing 已闭合后写 `skipped`；“尚未就绪”不得当作空小时。
- `FILES()` 读取混合 Schema 文件时逐文件 `DESC FILES`，缺列填 `NULL`；投影列来自 `cdc_column_registry`。
- 通过文件数/字节阈值切批；成功后写 `cdc_load_record(layer=ods)`。
- 已有 `ok/skipped` 且 `loaded_at >= landing_ready_at` 才能幂等跳过。

### 8.4 DWD 加载与表级消费

DWD 有四类逻辑形态、六个物理模式：

| 逻辑形态 | 模式 | 分区/模型 | 语义 |
| --- | --- | --- | --- |
| 当前态镜像 | `cur` | 无分区，Primary Key | 每个业务 PK 的最新状态；DELETE 软删；`__cdc_seq` 防乱序回退 |
| 历史拉链 | `chain` | 无分区，Duplicate Key | 同一 PK 多版本与有效区间；`__row_hash` 判断变化 |
| 分区增量 | `hi` / `di` | 小时/天，PK `(pt, pk)` | 本周期发生变化的 PK |
| 分区全量 | `hf` / `df` | 小时/天，PK `(pt, pk)` | 截至该周期的完整快照 |

补充约束：

- 同一源表可启用多个模式；不应默认全部创建。
- `di/df` 仅在 `bizhour=23` 真正加载，其他小时写 `skipped`；日终检查接入起始小时至 23 点的 ODS 记录。
- `chain` 成功小时默认禁止重复执行；强制重跑须先删除记录并按小时升序补跑。
- 小时模式默认保留 720 个分区，天模式默认 90 个分区；均使用表达式分区，不使用动态分区。
- MySQL `DATETIME` 默认在 DWD 写入时通过 `DATETIME_SHIFT_HOURS=-8` 做墙钟纠偏；ODS 保留 CDC 原值，主键 DATETIME 不转换。

下游 ADS 不应依赖 schema 级 `cdc_dwd_load`。每个表、每种模式使用独立任务：

```text
任务逻辑名：cdc_dwd_readiness_{instance}_{schema}_{table}_{mode}
当前自动任务名：ods_cdc_{schema}__{table}_{instance}_{mode}
```

该任务以 `upstreams=()` 作为独立 DAG 根，单次读取 MySQL `cdc_load_record`；仅当对应 `dwd_{mode}` 为 `ok/skipped`，且 DWD `loaded_at` 不早于同小时 ODS 成功记录时放行同表 ADS。未就绪立即失败，由调度重跑，不在任务内长时间轮询。

## 9. StarRocks 分层与数据模型

```text
OSS Landing / STG
  └─ Avro Envelope 的 Parquet 物化，按 hr 保存

StarRocks ingestion_cdc
  ├─ mysql_schema_history
  ├─ mysql_schema_latest
  ├─ cdc_column_registry
  └─ ods_{schema}__{table}_{instance}_hi

StarRocks ${business_db}
  └─ ods_cdc_{schema}__{table}_{instance}_{mode}
```

| 层 | 数据模型 | 保留与用途 |
| --- | --- | --- |
| OSS Landing | 对象存储 Parquet/JSON | 原始可重放介质；生命周期必须覆盖仓内重建窗口 |
| ODS 事件层 | Duplicate Key；小时表达式分区 | 保存打平 CDC 事件，默认 `partition_live_number=720` |
| ODS（数仓） | 按模式使用 Primary/Duplicate Key | 面向 ADS、报表和业务消费；分区保留按 `cdc_dwd_table` 配置 |

ODS 使用 `DISTRIBUTED BY RANDOM` 且不显式指定 `BUCKETS`；DWD Primary Key 模型仍按业务主键 HASH 分布。`replication_num` 在存算分离环境通常为 1，存算一体应显式按集群要求配置。表数 × 分区数 × 副本数是 FE 元数据规模的重要约束。

## 10. 控制面职责与状态存储

### 10.1 功能边界

| 能力 | CDC Manager 的职责 |
| --- | --- |
| 目录管理 | 实例、Schema、源表、数仓模式及软删除 |
| Connector | 从 `cdc_connector_template` 渲染配置；创建、更新、启停、重启、状态采集 |
| Topic | 接入前预建业务 Topic |
| 接入初始化 | 串行接入队列、严格冷启动 init 轮次、完成/失败监控 |
| 就绪 | 采集 Kafka/Binlog 进度；计算并锁存 Landing/Partition 状态 |
| Dataphin | OpenAPI 任务队列；创建、提交、发布、同步、重试、下线和控制台深链 |
| 运维 | Source 停滞检测、自愈、Binlog 保留保护、告警 |
| 治理 | 登录/SSO、RBAC、资源可见性、审批重放、审计 |

### 10.2 主要 SoR 表

| 表组 | 主要表 | 用途 |
| --- | --- | --- |
| 目录与模型 | `cdc_instance`、`cdc_schema`、`cdc_table`、`cdc_dwd_table` | 接入范围、责任小时、DWD 模式与业务库 |
| Connector | `cdc_connector`、`cdc_connector_template`、`cdc_connector_status` | 期望配置、模板、运行健康 |
| 进度与自愈 | `cdc_consumer_offset`、`cdc_binlog_offset`、`cdc_binlog_offset_history`、`cdc_source_stall_guard` | Kafka/Binlog 证据、历史与停滞处置 |
| 就绪与幂等 | `cdc_partition_readiness`、`cdc_load_record` | 两级闸门、ODS/DWD 加载记录与重跑控制 |
| 工作队列 | `cdc_schema_onboard_task`、`cdc_dataphin_task` | 接入/初始化及 Dataphin OpenAPI 编排 |
| 治理 | `cdc_user`、`cdc_role`、`cdc_role_permission`、`cdc_approval_request`、`cdc_audit_log` | 身份、授权、审批与追踪 |
| 告警 | `cdc_alert` | 告警内容与 `pending/sent/skipped/failed` 投递结果 |

`cdc_schema_snapshot_hold` 已废弃；初始化门闸由正在运行的 init 轮次驱动。可选的 StarRocks `ods_cdc_partition_readiness` 只是只读副本，不取代 MySQL SoR。

### 10.3 API 边界

| 分组 | 路径 | 主要职责 |
| --- | --- | --- |
| 认证 | `/api/v1/auth` | 本地登录、ERP/SSO 登录、当前用户 |
| 实例与接入 | `/api/v1/instances` | 实例、库、表、接入队列、初始化与 DWD 配置 |
| Connector | `/api/v1/connectors` | Connector CRUD、启停、重启与操作能力 |
| 运行状态 | `/api/v1/status` | Connector、offset、readiness、load record 与统计 |
| Schema | `/api/v1/schema` | 源表、仓内结构、Schema history 与差异查询 |
| Dataphin | `/api/v1/dataphin` | 任务同步、创建、发布、重试、下线与运维状态 |
| 治理 | `/api/v1/users`、`/roles`、`/permissions`、`/approvals`、`/audit`、`/alerts` | 身份、授权、审批、审计和告警 |
| 探活 | `/health`、`/` | 服务状态与分区时区 |

`/api/v1/status` 路由（包括显式 evaluate/finalize）需要 Bearer 鉴权。变更接口还受 RBAC 与可配置审批策略约束；需要审批时先返回 HTTP 202，审批通过后才由后端执行原请求。

### 10.4 后台循环与部署约束

CDC Manager 启动后在 FastAPI 进程内运行以下后台职责：

- Connector 状态采集；
- Kafka offsets 与 Source Binlog progress 采集，并在提交后立即执行 readiness 评估；
- 接入任务队列；
- Dataphin 任务队列；
- 初始化轮次监控；
- Source 停滞监控与受保护的单次自动重启；
- offsets/binlog 历史清理。

Source 默认连续 10 分钟位点不推进进入停滞流程，每 60 秒检查，同一停滞周期最多自动重启一次。重启前若位点早于源库当前 Binlog 保留起点，则拒绝盲目重启并产生严重告警。恢复推进并经过复位窗口后，才清除本轮自愈状态。`run.py` 与当前启停脚本按单 worker、单活动调度实例运行；在未增加分布式锁或 leader election 前，不应直接扩为多个同时活动的 Web 进程，否则每个进程都会启动同一组后台循环。

## 11. 控制、数据与状态交互

```mermaid
sequenceDiagram
  participant U as 用户/控制台
  participant M as CDC Manager
  participant C as Kafka Connect
  participant K as Kafka
  participant O as OSS
  participant P as Dataphin
  participant S as StarRocks
  participant DB as 控制面 MySQL

  U->>M: 新建库/加表/配置数仓模式
  M->>K: 预建业务 Topic
  M->>C: 创建或更新增量 Source + Sink
  M->>DB: 写接入任务（pending → running）
  C-->>M: 增量 Source offsets 已持久化
  M->>C: 清理旧 init 状态并创建 initial_only Source
  C-->>K: 快照 r + 增量 c/u/d
  K-->>O: Parquet / Schema JSON
  M->>DB: 采集健康、Kafka/Binlog 进度并评估 landing
  M->>P: OpenAPI 创建、提交、发布任务
  P->>S: Schema ingestion/evolve
  par ODS 分支（依赖 evolve）
    P->>DB: 查询逐表 landing_ready
    P->>S: FILES(parquet) 写 ODS
    P->>DB: 逐表写 layer=ods 加载记录
    opt 可选 finalize / 控制面周期评估
      P->>M: 可选 POST finalize
      M->>DB: 锁存 ods_consumed/is_ready
    end
  and DWD 分支（依赖 evolve，不依赖 finalize）
    loop 按表等待加载记录
      P->>DB: 查询本小时 ODS 与前置 DWD 就绪记录
    end
    P->>S: 加载已就绪表 → 六种 DWD 模式
    P->>DB: 写 layer=dwd_{mode} 加载记录
  end
  P->>DB: 表级 readiness 核验
  P-->>U: 同表 ADS/报表可消费
```

## 12. 命名、目录与所有权

| 对象 | 约定 |
| --- | --- |
| 业务 Topic | `cdc.{instance}.{schema}.{table}` |
| Schema Topic | `cdc.{instance}` |
| 增量 Source | `cdc2kafka-{instance}-{schema}` |
| 初始化 Source | `cdc2kafka-init-{instance}-{schema}` |
| 业务 Sink | `kafka2oss-{instance}-{schema}` |
| Schema Sink | `kafka2oss-schema_changes` |
| OSS 业务路径 | `{workspace}/data_integration/cdc/{instance}/{schema}/.../hr=yyyyMMddHH` |
| OSS Schema 路径 | `{workspace}/data_integration/cdc/schema_changes/{topic}/hr=yyyyMMddHH` |
| ODS 事件表 | `ingestion_cdc.ods_{schema}__{table}_{instance}_hi` |
| 数仓消费表 | `{business_db}.ods_cdc_{schema}__{table}_{instance}_{mode}` |
| schema 级任务目录 | `{DATAPHIN_INGESTION_DIR}/cdc-{instance}/{schema}` |
| 表级 readiness 目录 | `{DATAPHIN_READINESS_DIR}/cdc-{instance}/{schema}` |

## 13. 安全与治理

- 源库密码和 Connector secret 字段在 MySQL 中以 Fernet 加密，格式前缀为 `enc:v1:`；API 返回值脱敏，不同步到 StarRocks。
- 用户通过登录/SSO 进入控制台；前端按资源权限隐藏入口，后端执行最终鉴权。
- 需要审批的写操作返回待审批状态，审批通过后由后端按原 method/path/query/body 重放；执行使用 heartbeat lease 防止重复提交。
- 所有关键写操作和自动处置写入 `cdc_audit_log`。
- 告警先写 `cdc_alert`，再按配置发送飞书；未配置通知渠道时保留 `skipped` 记录。

## 14. 故障域与恢复策略

| 故障 | 影响 | 恢复原则 |
| --- | --- | --- |
| 增量 Source/Sink FAILED | 新小时不能锁存 Landing | 修复 Connector；不要由 Dataphin 绕过 CDC Manager 直接操作 Connect |
| Source 位点停滞 | Binlog 水位不推进 | 控制面最多自动重启一次；先检查 Binlog 是否已被 PURGE |
| init 失败或残留 offsets | 全量不可信、Landing 新锁存受阻 | 清理旧 offsets 后重新执行完整 `initial_only` 轮次 |
| Schema Sink/ingestion 失败 | 新列无法进入 registry/ODS | 单独告警并恢复 Schema 旁路；业务 landing 不因此直接判失败 |
| ODS 在 Landing 前执行 | 旧加载记录不能满足 Signal③ | 删除对应 `layer=ods` 记录，重提 ODS，再 finalize/等待周期评估 |
| DWD 单表失败 | 对应模式下游不可消费 | 删除/修复对应 `dwd_{mode}` 记录并重跑；`chain` 按小时升序 |
| Dataphin OpenAPI 队列失败 | 任务未创建、提交或发布 | 在控制面重试；复用已有 `file_id/node_id`，避免重复建任务 |

辅助排障脚本：

- `cdc-manager/scripts/monitor_mysql_binlog_dump.sh`：观察 MySQL Binlog dump/复制会话。
- `cdc-manager/scripts/monitor_mysql_large_trx.sh`：定位可能阻塞或拖慢 CDC 的大事务。

## 15. 架构不变量与验收

上线和变更时至少验证：

1. 增量 Source 与业务 Sink 正常，初始化结束后 init Source 已 stop。
2. 初始化前增量 Source offsets 已持久化；每轮 init 的旧 offsets 已严格清空。
3. Schema JSON 已进入 `mysql_schema_history/latest`，evolve 已完成兼容 CREATE/ALTER。
4. 每张责任表的目标小时 `landing_ready=1`；不能以“某个 OSS 文件已出现”替代。
5. ODS `cdc_load_record` 为 `ok/skipped`，且不早于 `landing_ready_at`。
6. `ods_consumed=1`、`is_ready=1` 后才允许依赖分区就绪的下游继续。
7. DWD 对应模式有新鲜的 `dwd_{mode}` 加载记录；`di/df` 非 23 点为 `skipped` 属正常行为。
8. ADS 使用表级 DWD readiness，不把全库 DWD 绑定成单一消费 DAG。
9. 时区、命名、OSS 前缀和 `business_db` 与控制面登记一致。
10. 权限、审批、审计、告警和 Dataphin 发布状态均可追溯。

## 16. 明确废弃的旧设计

以下描述不再适用于当前实现：

- 单个增量 Connector 同时承担初始全量与持续增量。
- 控制台向增量 Connector 发送 blocking/incremental Snapshot Signal 作为默认初始化路径。
- 仓内再建设一层 `stg_*`。
- Signal② 通过 LIST OSS 或对象 `LastModified` 判断静默。
- Dataphin 直接调用 Kafka Connect REST。
- landing 任务默认做整库硬闸。
- finalize 连接 StarRocks 执行 `COUNT/MAX`。
- CDC Manager 不参与 Dataphin 任务创建与发布。
- ADS 统一依赖 schema 级 `cdc_dwd_load`。

## 17. 实现与文档索引

| 主题 | 位置 |
| --- | --- |
| 控制面说明与 API | `cdc-manager/README.md`、`cdc-manager/app/routers/` |
| 接入与初始化 | `cdc-manager/app/services/onboard_tasks.py`、`cdc-manager/app/services/init_connector.py` |
| 位点与就绪 | `cdc-manager/app/services/connect_offsets.py`、`cdc-manager/app/services/binlog_progress.py`、`cdc-manager/app/services/readiness.py` |
| Dataphin OpenAPI 编排 | `cdc-manager/app/services/dataphin.py`、`cdc-manager/app/services/dataphin_tasks.py` |
| 告警与自愈 | `cdc-manager/app/services/alert.py`、`cdc-manager/app/services/source_stall.py` |
| Connector 模板 | `templates/kafka-connector/` |
| Dataphin 模板 | `templates/dataphin/` |
| StarRocks DWD 示例 SQL | `templates/starrocks/`（手工示例/算法参考，非运行时建表规范） |
| 入仓实现细节 | [MySQL CDC 国内阿里云 Dataphin + StarRocks 入仓实践](./MySQL%20CDC%20国内阿里云%20Dataphin%20StarRocks%20入仓实践.md) |
| 就绪判定细节 | [MySQL CDC 表分区数据就绪判定方案（Dataphin + StarRocks）](./MySQL%20CDC%20表分区数据就绪判定方案（Dataphin%20StarRocks）.md) |

现有交互图位于 [`docs/canvas/mysql-cdc-dataphin-starrocks-architecture.html`](./canvas/mysql-cdc-dataphin-starrocks-architecture.html)。该 HTML 为辅助视图；如其内容与本文或当前实现不一致，以本文开头列出的实现基线为准。
