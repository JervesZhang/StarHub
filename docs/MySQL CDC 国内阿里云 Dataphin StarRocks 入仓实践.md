# MySQL CDC 国内阿里云 Dataphin + StarRocks 入仓实践

> 最后修订：2026-12-15（schema 元数据重构代码基线）
> 实现基线：`cdc-manager/`、`cdc-manager-front/`、`templates/` 当前代码。若本文与运行代码冲突，以代码、控制面数据库中的 Connector 模板和已发布 Dataphin 模板为准。

## 1. 适用范围与核心结论

本文描述国内阿里云环境的链路及当前重构代码基线。schema 元数据已在代码中统一迁至控制面 MySQL，
不保留旧兼容模式、StarRocks 元数据读写、双写或 authority 开关。**真实测试环境验收、上线和数据迁移尚未执行**；
先完成测试验收及迁移预演，再按[统一上线与验收手册](../cdc-manager/docs/schema_metadata_cutover_runbook.md)授权切换。
这里的“当前实现”不表示存量生产任务已经更新。业务 DDL、加载、物理结构核验仍使用 StarRocks。

业务数据链路：

```text
MySQL
  → Debezium / Kafka Connect
  → Kafka（Confluent Avro + Schema Registry）
  → OSS Parquet Landing（hr=yyyyMMddHH）
  → Dataphin Python 编排
  → StarRocks ODS 事件层
  → StarRocks ODS（数仓）消费层（物理实现仍为 DWD 六形态）
```

核心约束：

1. **增量与初始化使用两个 Source Connector。**增量 Connector 使用 `schema_only`，初始化 Connector 使用 `initial_only`；控制台不向增量 Connector 发送 Snapshot Signal。
2. **增量 Source 支持 schema/instance 混合模式。**每个 schema 在新建或重新启用时独立选择，默认库级独立；实例共享仅用于合并中低流量库的 Binlog 读取，不能在实例层统一强制。
3. **OSS 就是 Landing/STG。**新链路不再建设仓内 `stg_*`，ODS 直接通过 `FILES(format='parquet')` 读取 OSS。
4. **Schema evolve、ODS、DWD 由模板任务读取控制面清单。**Schema ingestion 按实例读取全局 Schema Change 的 OSS 落地，不读取 `cdc_table`；不再手工维护 Dataphin `src_tables`。
5. **落地就绪按表判定。**完整辅助编排中的 landing 任务默认只探活；无论是否部署该辅助任务，`cdc_ods_load` 都会自己按表等待 `landing_ready`，整库硬闸不是默认值。
6. **前端“ODS（数仓）”是产品名称。**其控制面表仍叫 `cdc_dwd_table`，物理表仍是 `${business_db}.ods_cdc_*_{mode}`。

## 2. 总体架构

```mermaid
flowchart TB
  CM["CDC Manager<br/>配置 · 编排 · 状态 · 就绪 · 告警 · 审批"]

  subgraph SOURCE["① 数据源"]
    MYSQL[("MySQL")]
  end

  subgraph SRC_CONNECT["② Kafka Connect · Source"]
    direction LR
    INC["增量 Source<br/>schema 级独立 / instance 级共享<br/>schema_only"]
    INIT["初始化 Source<br/>initial_only"]
  end

  subgraph KAFKA["③ Kafka + Schema Registry"]
    direction LR
    DATA["业务 CDC Topic<br/>cdc.{instance}.{schema}.{table}"]
    SCH["Schema Change Topic<br/>cdc.{instance}"]
  end

  subgraph SINK_CONNECT["④ Kafka Connect · OSS Sink"]
    direction LR
    SINK["业务数据 Sink"]
    SSINK["全局 Schema Sink"]
  end

  subgraph OSS["⑤ OSS Landing"]
    direction LR
    PQ["业务 Parquet<br/>hr=yyyyMMddHH"]
    SJ["Schema JSON<br/>hr=yyyyMMddHH"]
  end

  subgraph WAREHOUSE["⑥ Dataphin 编排 + StarRocks 入仓"]
    direction TB
    ING["Schema ingestion"]
    META[("控制面 MySQL<br/>cdc_schema_history / cdc_schema_latest")]
    EVO["Schema evolve"]
    LP["Landing readiness"]
    OLOAD["ODS load"]
    ODS[("ODS 事件层<br/>ingestion_cdc.ods_*_hi")]
    FIN["Partition readiness"]
    DLOAD["DWD load"]
    DWD[("ODS（数仓）六形态<br/>cur / chain / hi / di / hf / df")]
    DR["表级 DWD readiness<br/>独立 DAG 根"]
    DOWN["同表衍生 / ADS / 报表"]

    SJ --> ING --> META
    ING --> EVO
    EVO --> OLOAD --> ODS --> FIN
    EVO --> DLOAD --> DWD
    PQ --> LP
    LP -. 表级 landing_ready .-> OLOAD
    EVO -. 本层成功快照 .-> OLOAD
    EVO -. 本模式成功快照 .-> DLOAD
    OLOAD -. 表级 ODS 加载记录 .-> DLOAD
    DLOAD -. 读取加载记录 .-> DR --> DOWN
  end

  MYSQL --> INC
  MYSQL --> INIT
  INC --> DATA
  INIT --> DATA
  INC --> SCH
  DATA --> SINK --> PQ
  SCH --> SSINK --> SJ

  CM -. Connector 配置与状态 .-> INC
  CM -. 表清单与编排状态 .-> LP

  classDef control fill:#fff7e6,stroke:#c76a00,color:#6b3a00;
  classDef source fill:#eef6ff,stroke:#1769aa,color:#102a43;
  classDef landing fill:#eefaf5,stroke:#14825b,color:#0b5d42;
  classDef store fill:#f4f0ff,stroke:#7656b5,color:#3f2b68;
  class CM control;
  class MYSQL,INC,INIT,DATA,SCH,SINK,SSINK source;
  class PQ,SJ,ING,EVO,LP,OLOAD,FIN,DLOAD,DR landing;
  class META,ODS,DWD,DOWN store;
```

> 图中按数据流向自上而下分层展示，以提高文档预览时的可读性。实线表示数据流或调度依赖，虚线表示控制面配置、状态读取或非调度依赖。Landing / Partition 为可选辅助节点；DWD 直接依赖 evolve，读取 ODS 表级加载记录，不依赖 Partition finalize 完成。

### 2.1 控制面与数据面边界

| 模块 | 职责 |
| --- | --- |
| `cdc-manager` | 实例/库/表目录、Connector 期望配置、接入队列、初始化轮次、Connector 状态、Kafka/Binlog 进度、就绪判定、加载记录、Dataphin OpenAPI 队列、告警、审批、RBAC、审计 |
| `cdc-manager-front` | 上述控制面的可视化和操作入口；菜单、Tab、按钮受资源权限控制 |
| Kafka Connect | 采集 MySQL、写 Kafka、落 OSS；不承担仓内建模 |
| Dataphin | 定时执行 Schema ingestion/evolve、ODS/DWD 加载及 readiness 回写 |
| StarRocks | Schema 元数据、ODS 原始事件、面向消费的六种数仓形态 |

控制面 MySQL `DATETIME` 按 UTC 保存；`biz_hour_key`、Sink `timezone`、OSS `hr=`、Dataphin `bizdate`/`bizhour` 必须统一使用 `PARTITION_TIMEZONE`，国内通常为 `Asia/Shanghai`。

## 3. Kafka Connector 契约

Connector 配置以控制面表 `cdc_connector_template` 为运行时 SoR，仓库模板用于生成和核对种子配置。

### 3.1 增量 Source：schema/instance 混合模式

| 模式 | 模板与名称 | 适用场景 |
| --- | --- | --- |
| `schema`（默认） | `templates/kafka-connector/cdc2kafka-${instance_name}-${schema}.json`；`cdc2kafka-{instance}-{schema}` | 高表量、高变更吞吐、反压风险高或需要独立故障域的库 |
| `instance` | `templates/kafka-connector/cdc2kafka-${instance_name}.json`；`cdc2kafka-{instance}` | 同实例下的小库、中低流量库，用一个 replication client 降低重复 Binlog IO |

选择粒度是 schema：新建或重新启用时提交 `source_connector_mode=schema|instance`，已启用期间不在线切换。共享 Source 只聚合 `enabled=1 AND source_connector_mode='instance'` 的库表；schema 模式库仍保留独立 Source，因此同实例混合部署时仍可能有多个 replication client。

共同配置包括 `topic.prefix=cdc.{instance}`、`snapshot.mode=schema_only`、`snapshot.locking.mode=none`、`include.schema.changes=true`、`include.schema.comments=true`、`binary.handling.mode=base64`、`heartbeat.interval.ms=10000`。实例共享模板固定 `tasks.max=1`。schema increment、schema init、instance increment 的 server ID 全部由 `cdc_server_id_allocation` 从 184000 起统一全局分配，不再使用独立号段或固定偏移；历史 ID 升级时原值注册。

Debezium MySQL Source 的 Binlog 读取实际由单个 task 承担；把 `tasks.max` 调大不会按库/表拆 task，也不会增加 Binlog 消费并发。`table.include.list` 也没有可直接当成容量结论的“2000 张表”固定上限。是否共享应通过压测评估配置长度、启动/恢复耗时、schema history、峰值吞吐、下游反压和故障域；共享 Source 反压会影响所有共享库，大库和热点库应优先使用 schema 模式。

### 3.2 初始化 Source

模板：`templates/kafka-connector/cdc2kafka-init-${instance_name}-${schema}.json`

| 配置 | 当前值/语义 |
| --- | --- |
| 名称 | `cdc2kafka-init-{instance}-{schema}`，同库各轮复用固定名称 |
| `snapshot.mode` | `initial_only`：只执行本轮全量，结束后由监控主动 stop |
| `topic.prefix` | 与增量 Source 相同，快照 `r` 事件写入同一业务 Topic |
| `include.schema.changes` | `false`，避免初始化轮次重复写 Schema Change 旁路 |
| Schema history | 独立的 `schema-changes.init.{instance}.{schema}` |
| 其他编码约束 | 与增量 Source 一致，包括 `base64`、单线程快照和无锁模式 |

双 Connector 会让全量 `r` 事件与增量 `c/u/d` 事件同时进入同一 Topic。ODS 保留事件流；DWD 通过 PK、`__cdc_seq` 或 `__row_hash` 收敛，而不是要求上游完全没有重复。

### 3.3 业务 OSS Sink

模板：`templates/kafka-connector/kafka2oss-${instance_name}-${schema}.json`

- 格式：Parquet。
- 分区：`hr=yyyyMMddHH`。
- 时间字段：`source.ts_ms`。
- 定时关文件：`rotate.schedule.interval.ms=120000`。
- `timezone` 由控制面强制覆盖为 `PARTITION_TIMEZONE`。

### 3.4 全局 Schema Sink

模板：`templates/kafka-connector/kafka2oss-schema_changes.json`

- 名称：`kafka2oss-schema_changes`。
- `topics.regex=cdc\.[^.]+`，消费各实例 Schema Change Topic。
- JSON 格式，时间字段 `ts_ms`。
- 每个环境只需一个全局 Schema Sink。

## 4. 接入与全量初始化

### 4.1 接入队列

同一实例、同一库的接入任务串行执行，任务类型为：

- `create_schema`：新库接入；
- `add_tables`：已有库加表；
- `trigger_snapshot`：对已接入表重新初始化。

状态为 `pending | running | succeeded | failed | cancelled`。队头执行时会合并该库仍为 `pending` 的表清单，减少重复改配置和重复启动初始化 Connector。

### 4.2 加表的安全顺序

1. 确认增量 Source 存在，且已经写出**持久化 offsets**；仅看到 `RUNNING` 不足以继续。
2. 为新增表预建业务 Topic。
3. PUT 该库 effective Source（库级独立或实例共享）的 `table.include.list`；共享模式下按全部启用共享成员重新聚合，仅加表不做额外 restart。
4. 将本批表纳入一次初始化轮次。

必须先确认增量位点 P1 已落盘，再取得初始化快照点 P2，从而满足 `P1 <= P2`。如果增量 Connector 刚创建但位点尚未 flush，本轮保持 `pending`，下一次队列 tick 再尝试，不产生部分 Connect 副作用。

### 4.3 初始化轮次的严格冷启动

初始化轮次没有 resume 语义，一轮要么成功，要么失败。每轮复用固定名称，但必须清除旧状态：

```text
stop 旧 init connector
→ DELETE connector offsets
→ 通过 REST 确认 offsets 为空
→ DELETE connector
→ POST 同名 initial_only connector
```

若 Connector 已不存在但 `connect-offsets` 仍有残留，控制面会扫描 offsets topic；发现残留时按原始 key/partition 写 tombstone，并再次确认清空。未确认 offsets 为空时禁止创建新轮次，否则 Debezium 可能把上一轮的完成位点当成本轮位点而跳过快照。

### 4.4 完成、失败与最小观察期

- 默认监测间隔：`INIT_MONITOR_INTERVAL_SEC=60`。
- 默认最小观察期：`INIT_MONITOR_MIN_AGE_SEC=120`。
- 成功条件：本轮清空之后产生了 offsets，且 offsets 不再带 `snapshot=true`。
- 不要求监控线程曾看到 `snapshot=true`，以免很快完成的小表漏判。
- Debezium 2.5.4 可能完成后仍不自动停止，控制面判定成功后主动 stop。
- Connector/Task 明确 FAILED 时立即判失败，不受最小观察期限制。
- STOPPED 但没有本轮位点、或位点仍带 snapshot 标记，判为失败。
- 失败不会自动从半截位置续跑；排障后重新触发一轮严格冷启动。

初始化进行中，该库不会为尚未锁存的小时新增 `landing_ready`；历史已经锁存的小时不回收。

## 5. Dataphin 任务、推荐编排与自动创建范围

当前重构的 schema 级自动创建链（统一重发后生效）：

```text
cdc_schema_ingestion_{instance}
  └─ cdc_schema_evolve_{instance}_{schema}
       ├─ cdc_ods_load_{instance}_{schema}  # 本层成功快照 + 按表 landing_ready
       └─ cdc_dwd_load_{instance}_{schema}  # 本模式成功快照 + 按表 ODS/前置 DWD 加载记录
```

保留原调度 DAG：ingestion → evolve → ODS/DWD load。evolve 依赖同实例、同周期 ingestion；两个 load 都依赖对应库的同周期 evolve 成功，不改为直接依赖 ingestion。evolve 内部仍逐模式独立核验和发布，失败不撤销其他模式已发布的成功快照，但任务失败会阻断两个下游。
调度成功不能替代本层门禁：成功快照不完整、未追齐或加载期间变化时，本表仍阻断。DWD 不整库依赖 ODS 任务，保留逐表账本等待。

`cdc_landing_readiness` 与 `cdc_partition_readiness` 是模板目录中的可选辅助任务，当前配置没有对应的自动创建模板 ID，
不会由上述 OpenAPI 队列创建，也不是默认整库调度前置。ODS 自己逐表轮询 `landing_ready`，DWD 自己等待 ODS
`cdc_load_record`；Signal③由 cdc-manager 的周期 readiness 评估根据 ODS 加载记录锁存。

evolve 成功后 ODS/DWD 并行启动，需检查 DWD 的等待预算（默认每 30 秒轮询、累计等待 1800 秒，不包含实际加载耗时）。
同表同小时强制重载仍需失效旧记录、按 ODS → DWD 串行执行，避免旧成功记录提前放行。
存量任务必须统一更新模板、参数和依赖并重新提交发布；不混用新旧模板，也不通过开关回退。

下游 ADS 不应整库依赖 `cdc_dwd_load`。模板将这一逻辑角色称为 `cdc_dwd_readiness_{instance}_{schema}_{table}_{mode}`；当前 CDC Manager 实际自动创建的 Dataphin `task_name` 为 `ods_cdc_{schema}__{table}_{instance}_{mode}`，模板名为 `cdc_dwd_readiness_template`。该任务是 `upstreams=()` 的独立表级消费 DAG 根，通过读取 `cdc_load_record` 等待对应模式完成，再连接同表 DWD 衍生、ADS 或报表；不要把它追加到 schema 级整库入仓 DAG。

### 5.1 Schema ingestion

- 每实例一个任务；读取 `schema_changes/{topic}/hr=`，不按 schema 过滤。
- 仅写控制面 MySQL `cdc_schema_history` 和 `cdc_schema_latest`，不创建 StarRocks 客户端。
- 完整原始载荷写 JSON；幂等采集、可靠 binlog 坐标排序及 latest version 均由 MySQL 契约维护。
- 新装使用 `cdc-manager/sql/mysql_schema.sql`，存量升级使用 `mysql_alter_schema_metadata.sql`，均须人工核对。
- 只落 Schema 元数据，不负责创建 ODS/DWD。

### 5.2 Schema evolve

- 每 schema 一个任务，表清单读取控制面 MySQL `cdc_table`。
- ODS：`ingestion_cdc.ods_{schema}__{table}_{instance}_hi`。
- 数仓消费表：`${business_db}.ods_cdc_{schema}__{table}_{instance}_{mode}`。
- Dataphin 开发环境同步 `${business_db}_dev`，只做 DDL，不写业务数据。
- 只做超集演进：新增列、兼容的类型加宽、Comment；不 DROP、不收窄、不自动更改主键。
- 每轮枚举全部启用模式，不依赖新源 DDL 或更新时间；双库物理结构完整核验且一致后（注释同步失败或差异仅记录、不阻断），
  MySQL 短事务重检并独立发布 `cdc_table` / `cdc_dwd_table` 五字段成功快照及 history 审计。
- 失败不覆盖成功；超时重试先核对原 JobId，缺失/取消/歧义阻断，已成功目标丢失不自动重建。
- ODS 使用随机分桶，不显式指定 `BUCKETS`，默认 `partition_live_number=720`。

### 5.3 Landing readiness

`cdc_landing_readiness` 默认 `REQUIRE_ALL_LANDING_READY=false`，只负责调用 cdc-manager 探活并打印当前快照。未就绪表由后续 ODS 任务逐表等待。仅在确实需要整库硬闸时才设置为 `true`，并配置 Dataphin 失败重跑。

Dataphin 代码任务不得再直接调用 Kafka Connect REST；Connector 健康和位点判定只由 cdc-manager 负责。

### 5.4 ODS load

- Schema 级 Python 任务，表清单来自 `cdc_table`。
- 责任小时：`enabled=1`，且 `first_hour_key` 为空或不晚于当前 `biz_hour_key`。
- 每张表先检查 `landing_ready=1`；默认每 30 秒轮询，最长 1800 秒。
- 未就绪不能被解释为空小时；等待超时必须失败。
- 直接用 `FILES(parquet)` 写 ODS 小时分区：`PARTITION BY date_trunc('hour', __oss_part_ts)`。
- 已存在 `ok/skipped` 记录，且 `loaded_at >= landing_ready_at` 时才跳过。
- 已落地且 OSS 无文件时写 `skipped`；强制重跑需先删除对应 `layer=ods` 加载记录。
- 混合 Schema 文件逐文件 `DESC FILES`；旧文件缺列填 `NULL`。
- 投影列及源语义来自控制面 `cdc_table` 的本层成功快照，不读取旧 StarRocks registry。
- 加载前绑定完整成功快照，加载后 fresh 重检，在账本短事务内再锁定源/latest/模式重检；漂移不记成功。

### 5.5 Partition finalize

`cdc_partition_readiness` 在 ODS 后调用 finalize。服务端直接读取 MySQL `cdc_load_record` 的状态、行数和 `loaded_at`，不再连接 StarRocks 执行 `COUNT/MAX`。只有 ODS `ok/skipped` 且 `loaded_at >= landing_ready_at`，才锁存 `ods_consumed=1` 和 `is_ready=1`。

### 5.6 DWD load：六种物理形态

| 模式 | 语义 | 关键实现 |
| --- | --- | --- |
| `cur` | 当前态/SCD1 | PK UPSERT；`__cdc_seq` 防止乱序补数把当前态回退 |
| `chain` | 拉链/SCD2 | 临时表、关链 UPDATE、开链 INSERT；用 `__row_hash` 判断变化 |
| `hi` | 小时增量 | 窗口内按 PK 折叠；默认保留 720 个分区 |
| `di` | 日增量 | 仅 `bizhour=23` 真加载，其余小时写 `skipped`；默认保留 90 天 |
| `hf` | 小时全量快照 | 上一快照并当前窗口后按 PK 取最新；默认保留 720 个分区 |
| `df` | 日全量快照 | 日终生成；默认保留 90 天 |

- 同一源表可以并存多个模式。
- `di/df` 日终检查从 `first_hour_key` 起当日所有责任小时 ODS 均为 `ok/skipped`。
- 首次接入时，`di/df` 可使用当前小时的 `r` 事件补昨日分区。
- `chain` 已成功小时默认跳过；强制重跑先删记录，并按小时升序补跑。
- MySQL `DATETIME` 默认在 DWD 写入时按 `DATETIME_SHIFT_HOURS=-8` 纠偏；ODS 保持 CDC 原值，主键 DATETIME 不转换。已有错误数据使用 `cdc_dwd_datetime_repair` 修复。

## 6. 就绪语义

```text
LANDING_READY   = Signal⓪ ∧ Signal① ∧ Signal②
PARTITION_READY = LANDING_READY ∧ Signal③
```

| 信号 | 含义 |
| --- | --- |
| Signal⓪ | 增量 Source 与业务 Sink Connector/Task 健康 |
| Signal① | Consumer progress、consumer group STABLE、源 Binlog 小时水位通过 |
| Signal② | 已越过小时结束后的静默宽限；当前实现不再 LIST OSS |
| Signal③ | ODS 在 `landing_ready_at` 之后完成该小时 `ok/skipped` |

默认参数：`OFFSET_INTERVAL_SEC=300`、`QUIET_WINDOW_SEC=300`、`READINESS_EVAL_START_MINUTE=5`。每轮先采集并 commit Kafka/Binlog 进度，再立即评估上一小时，并回扫历史 `is_ready=0` 行。Kafka 采样只读取 topic/partition 元数据、consumer group offsets 与 earliest/high watermark，不回读业务消息体，也不依赖 Schema Registry 解码；下文“水位”均指 Source Binlog 小时水位。

Signal① 的源进度满足以下任一条件即可：

1. 增量 Source offset 中的 `ts_sec` 已达到目标小时结束；
2. 同一 binlog 文件内 behind 小于容差；
3. 消费位点越过目标小时结束加 quiet window 时采集的源库 master file/pos。

跨 binlog 文件估算使用源实例实时采集的 `max_binlog_size`。`landing_ready` 一旦为 1 即锁存。删除 ODS 加载记录会解除 `ods_consumed/is_ready`，但保留 `landing_ready`。

## 7. 控制台与后台自动化

### 7.1 前端导航

- CDC：控制台、实例、接入任务、ODS（数仓）。
- CDC 运行：Connector、落地就绪、消费延迟、加载记录、告警通知。
- CDC Schema：源表结构、仓内结构、变更历史。
- 系统：操作审批、角色与权限、Connector 模板、审计日志、服务健康。

独立 Dataphin 任务菜单已下线；必要的 Dataphin 创建/提交/发布/重试状态嵌入接入详情和 ODS（数仓）流程。仓内结构包含“ODS（Binlog）”和“ODS（数仓）”两个 Tab；`/schema/diff` 是仓内结构行内“对照源表”子页面。

### 7.2 Dataphin OpenAPI

配置 `DATAPHIN_*` 与模板 ID 后，新库会自动入队创建、提交、发布 schema ingestion/evolve、ODS、DWD 任务；新建或重新启用数仓模式会自动入队 `task_kind=dwd_readiness` 的表级任务，实际任务名为 `ods_cdc_{schema}__{table}_{instance}_{mode}`。landing/partition 辅助任务不在当前自动创建链中。前端没有独立菜单不代表后端自动化已删除。

### 7.3 RBAC 与审批

- `admin` 拥有管理员能力；普通及自定义角色可配置资源 `visible` 与 `requires_approval`。
- 前端隐藏无权限菜单、Tab 和按钮；后端执行最终鉴权。
- 需要审批的写操作返回 HTTP `202` 和 `approval_required`，此时尚未执行。
- 审批单保存原请求 method/path/query/body；管理员通过后由后端重放。
- 复合接入与 ODS 计划只产生一张完整审批单。
- 状态：`pending | executing | approved | rejected | failed`；执行有 heartbeat lease，同一审批不会重复执行。

### 7.4 告警与停滞自愈

告警先写 MySQL `cdc_alert`，再按配置投递飞书；投递状态为 `pending | sent | skipped | failed`。顶栏展示近 24 小时严重告警或投递失败。

增量 Source 默认停滞 10 分钟触发自愈检查，每 60 秒巡检，同一停滞周期最多自动重启 1 次；重启前检查位点是否已滑出源库 binlog 保留范围，已滑出则拒绝盲目重启并告警。

## 8. 运维与补数 SOP

### 8.1 新库/加表

1. 新建实例或选择已有实例。
2. 新建接入并选择库表与 Source 模式；默认 schema，大库/热点库保持独立，小库可选择 instance 共享；可在同一请求中配置 ODS（数仓）计划，默认 `di`，“无”表示只接入。
3. 观察接入队列和 init 轮次。
4. 检查 ingestion/evolve、ODS / DWD 加载记录，以及 finalize 或控制面周期评估锁存的分区就绪。
5. 下游 ADS 挂表级 DWD readiness。

### 8.2 强制重跑某小时

1. 避开目标小时的正常调度，在“加载记录”按既有 SOP 失效相关 ODS / DWD 旧记录；不删除仓内数据。
2. Dataphin 重提对应小时任务。
3. ODS 成功后串行重跑 DWD；可选执行 finalize，或等待控制面周期评估恢复分区就绪，finalize 不是 DWD 的调度前置。
4. `chain` 按小时升序；`hf/df` 先确认前一快照分区正确。

### 8.3 数据校正

现网主路径仍是双 Connector `initial_only` 轮次。Blocking/Incremental Snapshot 只作为人工评估后的备选，不是控制台默认路径。

## 9. 验收清单

| 检查点 | 验收标准 |
| --- | --- |
| Connector | effective 增量 Source 与 Sink 运行；初始化完成后 init Source 被 stop；共享 Source 按 Connector 去重检查 |
| 混合 Source | shared Source 固定 `tasks.max=1`、三类 Source server ID 全局唯一、聚合范围正确；未以 2000 表作为强制切换阈值 |
| Offset 安全 | 初始化前增量 offsets 已落盘；每轮 init offsets 已严格清空 |
| Schema | 控制面 `cdc_schema_history/latest` 完整；evolve 物理核验通过，两层独立成功快照追齐 |
| Landing | 目标小时每张责任表 `landing_ready=1` |
| ODS | `layer=ods` 为 `ok/skipped`，且 `loaded_at >= landing_ready_at` |
| Partition | `ods_consumed=1`、`is_ready=1` |
| DWD | 对应模式成功；`di/df` 非 23 点 skipped 属正常 |
| 下游 | ADS 按表依赖独立 DWD readiness；当前自动任务名为 `ods_cdc_*` |
| 安全 | 资源可见性与审批策略符合角色配置 |
| 告警 | `cdc_alert` 可查，投递状态符合预期 |

## 10. 实现索引

- Kafka Connector：`templates/kafka-connector/`（含库级 `cdc2kafka-${instance_name}-${schema}.json` 与实例共享 `cdc2kafka-${instance_name}.json`）
- Dataphin：`templates/dataphin/`
- Source 模式与共享聚合：`cdc-manager/app/services/source_connectors.py`、`cdc-manager/app/services/catalog.py`
- 初始化轮次：`cdc-manager/app/services/init_connector.py`
- 接入队列：`cdc-manager/app/services/onboard_tasks.py`
- 就绪判定：`cdc-manager/app/services/readiness.py`、`cdc-manager/app/services/binlog_progress.py`
- 前端路由与菜单：`cdc-manager-front/src/router/index.ts`、`cdc-manager-front/src/layouts/DefaultLayout.vue`


### 10.1 共享 Source 停用与监控约束

停用一个 instance 模式 schema 时，先从控制面禁用该库并刷新共享 Source 的聚合清单，不删除共享 offsets；最后一个共享成员停用后删除 `cdc2kafka-{instance}`，但仍保留实例级 offsets。若控制面数据库事务回滚，则按删除前 Kafka Connect 实际配置重建 Connector。重新启用时可重新选择模式。Connector 状态、Binlog progress、readiness 与 stall 检测均解析该 schema 的 effective Source，并在实例共享场景按 Connector 名去重，避免重复采集、重复重启或重复告警。

### 加载端演进补充（2026-12-15）

保留 `schema_evolve` 当前完整演进逻辑及原 ingestion → evolve → ODS/DWD load DAG；ODS / DWD load 额外在各自加载前演进、核验并发布本层成功快照。ODS 不演进 DWD，DWD 不抢 binlog 演进职责；双库/单模式失败独立处理，已加载、空小时、日内跳过及回填不得绕过本层门禁。原 evolve 任务失败仍由调度器阻断下游。任务演进参数与 evolve 统一，测试环境完整验收与迁移预演后再上线。
