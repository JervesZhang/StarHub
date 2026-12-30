# MySQL CDC 表分区数据就绪判定方案

> **历史方案 / 背景资料**　原 STG Pipeline 判定只供复盘。国内执行 Dataphin 专篇，海外执行分区 done 与发布证明契约。 现行入口见[文档导航](./README.md)。

> 最后修订：2026-09-23
> 适用主线：`MySQL → Debezium → Kafka → S3 Landing → Databricks STG Delta → ODS Delta`
> 设计来源：复用国内 CDC 链路已经落地的控制面位点算法和双 Connector 初始化门闸；Signal③、编排和异常处理按 Databricks 入仓重新定义。

## 1. 适用范围与核心结论

### 1.1 判定目标

本文回答一个严格问题：

> 对某个 `src_instance + src_schema + src_table + biz_hour_key`，如何判定该业务小时的上游数据已经完整落到 S3，并且 Databricks ODS 已经消费完成，可以安全触发 DWD 或其他下游？

判定粒度固定为：

```text
(src_instance, src_schema, src_table, biz_hour_key)
```

不使用“整个 Pipeline 成功”“某张表有数据”“S3 目录出现文件”替代该粒度的结论。

### 1.2 两阶段公式

```text
LANDING_READY   = Signal⓪ ∧ Signal① ∧ Signal②
PARTITION_READY = LANDING_READY ∧ Signal③
```

| 阶段 | 字段 | 含义 |
| --- | --- | --- |
| Landing 闭合 | `landing_ready` | 上游健康、Source 已跨小时、S3 Sink 已消费过门闸且宽限已过；该小时可以交给 Databricks 处理 |
| 最终分区就绪 | `is_ready` | Landing 已闭合，且 Databricks ODS 在闭合后完成该小时消费 |

两者必须分开。`landing_ready=1` 只说明可以开始/完成 Databricks 目标小时处理，不说明 ODS 已经完成；`is_ready=1` 才允许 DWD 和业务下游消费。

### 1.3 四个信号

- **Signal⓪：Connector 健康。**增量 Source 与业务 S3 Sink 的 Connector/Task 都处于健康状态。
- **Signal①：端到端进度跨小时。**Source Binlog 跨过目标小时；没有初始化轮次阻塞；S3 Sink consumer group 为 `STABLE`；所有 Kafka partition 已跨过门闸 offset。
- **Signal②：时间宽限。**当前时间达到 `hour_end + QUIET_WINDOW_SEC`。
- **Signal③：Databricks ODS 消费确认。**目标小时在 Landing 闭合之后被 Databricks 处理并写入有效 ODS 加载记录。

### 1.4 不可混淆的语义

1. S3 是 Landing，Databricks 中仍有 STG Delta。
2. Landing readiness 不依赖 STG/ODS 内容反推，但最终 readiness 必须有 ODS 完成证据。
3. `MAX(__ingest_ts)` 只描述已到达记录的最大摄入时间，无法证明没有迟到文件。
4. S3 LIST 可用于闭合后的“是否有工作量”检查，不能用于证明闭合。
5. Pipeline Run 成功只证明本次运行成功，不自动证明目标小时是在 `landing_ready` 之后完整处理。
6. Triggered/File Arrival 模式下 Signal③不能恒为 true。
7. 控制面 MySQL 是 readiness 状态事实源；Delta 中的状态表可作展示或分析副本，但不能形成第二套互相冲突的判断逻辑。

## 2. 判定对象、时间与责任小时

### 2.1 小时边界

`biz_hour_key` 使用 `PARTITION_TIMEZONE` 下的 `yyyyMMddHH`。例如：

```text
biz_hour_key = 2026092308
hour_start   = 2026-09-23 08:00:00 Asia/Shanghai
hour_end     = 2026-09-23 09:00:00 Asia/Shanghai
```

计算时必须将 `hour_start/hour_end` 转成 UTC 与控制面时间比较；不得把无时区字符串直接与 UTC `loaded_at` 比较。

以下配置必须一致：

- `PARTITION_TIMEZONE`；
- S3 Sink `timezone`；
- S3 路径 `hr=yyyyMMddHH`；
- Databricks Job 的目标小时参数；
- `cdc_partition_readiness.biz_hour_key`；
- `cdc_load_record.biz_hour_key`。

### 2.2 `first_hour_key` 与无责任小时

表首次接入时记录 `first_hour_key`。若：

```text
biz_hour_key < first_hour_key
```

则该表对该小时无责任：

- 不应被计入 missing table；
- 不应阻塞 `all_landing_ready` 或 `all_partition_ready`；
- 不应生成虚假的空小时加载记录；
- 历史补接是否回填由单独补数任务决定。

`first_hour_key` 必须在接入时确定，不能每次评估根据“第一条数据时间”漂移。

### 2.3 表级与整库闸门

默认使用表级闸门。整库聚合仅在明确要求同库原子放行时使用：

```text
all_landing_ready   = 所有责任表 landing_ready=1
all_partition_ready = 所有责任表 is_ready=1
```

初始化门闸只挡本轮 `tables_json` 清单内表的逐表新锁存，**不再**整库强制把上述聚合闸打成 false；未落地表自然使聚合为 false。

如果责任表尚未产生 readiness 行，应作为 missing 阻塞，不能因查询结果为空而误判“全部通过”。

## 3. 状态机与锁存规则

### 3.1 状态转换

```mermaid
stateDiagram-v2
  [*] --> Evaluating
  Evaluating --> Evaluating: 任一 Signal⓪/①/② 未通过
  Evaluating --> LandingReady: Signal⓪ ∧ Signal① ∧ Signal②
  LandingReady --> LandingReady: 等待 Databricks ODS
  LandingReady --> PartitionReady: Signal③
  PartitionReady --> PartitionReady: 常规重复评估
  PartitionReady --> LandingReady: 删除 ODS 加载记录/强制 ODS 重跑
```

### 3.2 Landing 锁存

`landing_ready` 一旦从 `0` 变为 `1`，常规评估不得回退。原因：

- 它表示历史小时已经经过一次完整的 Source/Sink 位点闭合；
- 后续 Connector 瞬时故障不应改变历史事实；
- ODS 重跑通常只需要重置消费阶段，不需要重新证明 Landing。

只有确认历史 Landing 数据本身被破坏、重写或重新定义边界时，才允许走审批后的人工校正。

### 3.3 Partition 锁存

`is_ready` 一旦为 `1`，常规评估不回退。以下操作例外：

- 删除该表该小时 `layer='ods'` 的加载记录；
- 发起明确的强制 ODS 重跑；
- 经审批执行历史状态校正。

删除 ODS 加载记录时必须：

```text
ods_consumed = 0
is_ready = 0
ready_at = NULL
last_ods_ingest_ts = NULL
landing_ready 保持不变
landing_ready_at 保持不变
```

## 4. 信号输入与事实源

| 信号/信息 | 事实源 | 关键字段 |
| --- | --- | --- |
| Connector 健康 | Kafka Connect REST + 控制面期望状态 | connector state、task state、role |
| Source 进度 | Debezium Connector offsets + MySQL master status | file、pos、gtids、`ts_sec`、snapshot 标记 |
| Sink 消费进度 | Kafka Admin consumer group | committed、high watermark、lag、group state、采集时间 |
| 初始化阻塞 | 控制面初始化轮次 | started/finished/status、目标表集合 |
| 时间宽限 | 控制面时钟 | `hour_end`、`QUIET_WINDOW_SEC` |
| ODS 消费完成 | `cdc_load_record` | layer、status、rows_hint、loaded_at |
| 最终状态 | `cdc_partition_readiness` | 各 Signal、锁存时间、notes |

S3 对象、STG/ODS 行数和 Databricks 状态表用于诊断与核对，但不替代上述事实源。

## 5. Signal⓪：Connector 健康

目标表所在库必须同时满足：

- 增量 Source Connector 为期望运行状态；
- 增量 Source 的所有 Task 健康；
- 业务 S3 Sink Connector 为期望运行状态；
- S3 Sink 的所有 Task 健康。

初始化 Source 不要求长期 `RUNNING`：它按轮次启动，完成后停止。初始化是否阻塞由 Signal①中的初始化门闸判断。

未锁存小时在 Connector/Task FAILED、非预期 STOPPED、状态不可获取时不得产生新的 `landing_ready`。已经锁存的历史小时不回退，但应单独告警当前链路故障。

## 6. Signal①：Source、初始化与 Kafka 消费进度

Signal①由三个子条件组成：

```text
source_progressed
AND init_not_blocked
AND consumer_progressed
AND group_stable
```

### 6.1 Source Binlog 小时水位

目标：证明增量 Source 已经读取到目标小时之后，而不是仅证明 Connector 正在运行。

当 offset 带 `snapshot=true` 时，Source 进度不通过。非 snapshot 状态可按以下优先级判断：

1. **事件时间证据**

   ```text
   source_offset.ts_sec >= hour_end
   ```

2. **同一 Binlog 文件的近实时证据**

   ```text
   source.binlog_file == master.binlog_file
   AND estimated_behind_bytes <= implementation_tolerance
   ```

   该分支用于空闲库：没有目标小时业务事件时，heartbeat 和当前 master 位点仍可证明 Source 没有明显落后。

3. **冻结 master 位点证据**

   在 `hour_end + quiet_window` 后采集一份 master file/pos 作为该小时门闸；若 Source file/pos 已达到或越过该冻结位置，则通过。

Binlog 文件名比较必须解析数字序号，不能直接依赖普通字符串排序；GTID 模式下可增加 GTID 集合比较，但不能与 file/pos 结果矛盾时静默放行。

### 6.2 初始化门闸

若存在运行中的初始化轮次，且：

```text
init_round.started_at <= hour_end
```

则该 schema 的目标小时被阻塞，不能新锁存 `landing_ready`。如果初始化只覆盖部分表，控制面可按轮次表集合收窄阻塞范围；无法可靠取得表集合时应保守按库阻塞。

规则：

- 初始化结束后，后续评估可以继续推进；
- 已锁存的历史 `landing_ready` 不回退；
- 初始化失败不会自动从半截位置继续，应修复后重新执行严格冷启动；
- 初始化期间产生的 `r` 事件与增量事件由后续 DWD 幂等收敛。

### 6.3 Kafka consumer progress

对目标业务 Topic 的每个 partition 定期采集：

```text
committed_offset
high_watermark
low_watermark
offset_lag = high_watermark - committed_offset
group_state
collect_ts
```

所有 partition 的最新样本必须满足 `group_state=STABLE`。

#### 情况 A：最新 `lag == 0`

门闸后的一份有效样本即可通过：

```text
latest.collect_ts >= gate_time
AND latest.committed_offset >= latest.high_watermark
```

其中 `gate_time` 至少不早于用于 Source 小时水位的证据时间。

#### 情况 B：最新 `lag > 0`

必须有至少两份有效样本，并证明 consumer 跨过了观察窗口开始时的 high watermark：

```text
first  = 有效窗口内首份样本
latest = 有效窗口内最新样本

latest.committed_offset >= first.high_watermark
```

这表示 Sink 已经消费完窗口开始时已存在的消息。最新 lag 仍可能大于 0，因为目标小时之后的新消息还在持续进入；不能机械要求所有活跃 Topic 永远 `lag=0`。

#### 多 Partition 汇总

任何一个 partition 缺样本、group 非 `STABLE` 或未跨过门闸 offset，整张表的 `consumer_progressed` 都不通过。分区新增、Topic 重建和 consumer group 变化必须重新建立观察窗口，不能沿用旧分区证据。

### 6.4 为什么不读取 Kafka 业务消息

当前方案不再读取 committed offset 附近的业务消息并反序列化 `source.ts_ms`，原因包括：

- 增加对 Schema Registry、Avro 解码和权限的耦合；
- 空 Topic、压缩、保留清理和 offset 边界处理复杂；
- 读取业务数据本身可能形成额外消费和故障面；
- Source Binlog 水位已经提供事件时间/位点证据，Sink consumer offset 用于证明落地消费进度。

因此 Signal①只读取 Connector offsets、MySQL master 位点和 Kafka group offset 元数据。

## 7. Signal②：时间宽限

```text
quiet_window_passed = now >= hour_end + QUIET_WINDOW_SEC
```

默认：

```text
QUIET_WINDOW_SEC=300
```

宽限用于吸收：

- S3 Sink 定时滚动和关闭文件；
- 对象存储提交与通知延迟；
- 位点采集和调度抖动。

Signal②只是保守时间门闸，必须与 Signal⓪、Signal①联合使用。它不等价于“最后一个文件修改后静默 5 分钟”。当前算法不以 S3 LIST 判断完整性，因此：

- `last_oss_modified_ts`、`oss_object_count` 为兼容字段，不参与判定；
- `last_stg_ingest_ts`、`stg_row_count` 可记录 Databricks 观测结果，但不参与 Landing 闸门；
- 不得仅按 `MAX(__ingest_ts)` 推断上游无迟到数据。

## 8. Signal③：Databricks ODS 消费确认

### 8.1 判定公式

Signal③使用控制面 `cdc_load_record`：

```text
landing_ready = 1
AND layer = 'ods'
AND status IN ('ok', 'skipped')
AND (
  landing_ready_at IS NULL
  OR loaded_at >= landing_ready_at
)
```

通常 `landing_ready_at` 不应为空；该兼容逻辑只用于历史存量记录。

有效记录字段建议：

| 字段 | 说明 |
| --- | --- |
| `src_instance/src_schema/src_table` | 目标表 |
| `biz_hour_key` | 被确认的目标小时，不是 Job 启动小时 |
| `layer` | 固定 `ods` |
| `status` | `ok`、`skipped` 或 `failed` |
| `clear_mode` | `insert`、`overwrite`、`skip`、`exists` 等幂等语义 |
| `rows_hint` | 处理行数；未知可为 `-1`，不作为 readiness 必要条件 |
| `message` | Pipeline Run ID、Checkpoint/版本、校验摘要、失败原因 |
| `loaded_at` | 完成时间，控制面按 UTC 保存 |

### 8.2 为什么要求 `loaded_at >= landing_ready_at`

如果 ODS 在 Landing 闭合前运行成功，它只处理了当时可见的文件；之后 S3 Sink 仍可能提交属于目标小时的文件。因此旧成功记录不能证明完整，必须在闭合后重新运行/确认并产生新的完成时间。

同理：

- Job 成功时间早于 `landing_ready_at`：Signal③失败；
- File Arrival 在第一批文件到达时触发，但小时尚未闭合：Signal③失败；
- Continuous Pipeline 一直运行，但没有闭合后的小时确认：Signal③失败。

### 8.3 Triggered 模式

推荐强契约：

```text
等待目标表 landing_ready=1
→ 启动或继续一个可把当前可用输入处理到完成的 Pipeline Update
→ Pipeline 成功
→ 校验目标小时 ODS 分区/处理清单
→ 写 cdc_load_record
```

Job 参数必须携带 `biz_hour_key`。同一 Run 可处理多个小时，但 finalizer 必须逐表、逐小时写记录，不能把一个作业级完成时间批量映射给未验证的所有小时。

### 8.4 File Arrival 模式

文件到达触发只用于降低启动延迟，不能承担闭合语义。必须增加闭合后的补偿路径：

```text
File Arrival 提前摄入
+ landing_ready 后的 Triggered catch-up/finalize
```

若通知丢失、目录为空或触发发生在闭合前，周期扫描任务仍应在 `landing_ready=1` 后启动一次 catch-up 或执行等价的 checkpoint 追平验证。

### 8.5 Continuous 模式

Continuous Pipeline 需要独立小时 finalizer。可选实现：

1. 在 `landing_ready_at` 之后观察到新的 Streaming Query progress；
2. 确认 Auto Loader/流查询没有目标源的待处理 backlog，或执行一次隔离的 available-now catch-up；
3. 确认目标小时已纳入 ODS 处理范围；
4. 写 ODS 加载记录。

仅检查 ODS 中存在目标小时记录不够，因为空小时没有记录；仅检查最新 `__ingest_ts` 也不够，因为无法证明未处理文件不存在。

### 8.6 空小时

空小时处理顺序：

```text
landing_ready=1
→ 在闭合后检查目标 S3 小时是否存在业务文件/待处理输入
→ 确认 Pipeline 对当前输入边界已追平
→ 写 layer='ods', status='skipped', rows_hint=0
```

这里允许在闭合后使用 S3 LIST 判断“是否需要处理”，因为完整性已经由 Signal⓪/①/②证明；LIST 结果本身仍不是闭合证据。

### 8.7 finalize

推荐调用：

```text
POST /api/v1/status/readiness/{instance}/{schema}/{table}/{biz_hour_key}/finalize
```

finalize 只负责重新读取控制面 ODS 加载记录并应用统一时序规则。调用方提交的 `ods_consumed=true` 不能绕过 `cdc_load_record` 校验。接口应位于受控网络内，使用服务身份认证并保留调用审计。

## 9. 后台采集与评估调度

### 9.1 默认配置

```text
OFFSET_INTERVAL_SEC=300
QUIET_WINDOW_SEC=300
READINESS_EVAL_START_MINUTE=5
READINESS_EVAL_INTERVAL_MIN=0
OFFSET_HISTORY_RETENTION_DAYS=30
```

语义：

- 每 300 秒采集一次 Kafka/Binlog 进度；
- 每小时第 5 分钟起允许评估上一小时；
- `READINESS_EVAL_INTERVAL_MIN=0` 表示每次位点采集提交后都可评估；
- 位点历史默认保留 30 天，超过窗口的历史重算不能假设证据仍完整。

### 9.2 每轮执行顺序

```text
1. 刷新/读取 Connector 与 Task 状态
2. 采集增量 Source Binlog offset 和 master 位点
3. 采集 S3 Sink consumer group 各 partition offset
4. 提交本轮位点快照
5. 计算目标小时与需回扫的 is_ready=0 历史小时
6. 计算 Signal⓪/①/②并锁存 landing_ready
7. 读取 cdc_load_record 计算 Signal③
8. 锁存 is_ready
9. 生成延迟、缺样本、初始化阻塞和失败告警
```

位点采集和 readiness 评估应在同一逻辑节拍中保持“先落证据、后评估”。若采集失败，不应使用过期的单份样本误放行。

### 9.3 名义时延

默认配置下，Landing 最早通常在小时结束后约 5～10 分钟锁存，实际取决于：

- Source heartbeat/Binlog 推进；
- Sink 滚动文件周期；
- 位点采集节拍；
- consumer lag；
- 控制面调度抖动。

最终 `is_ready` 还需叠加 Databricks 排队、Pipeline 运行和 finalizer 时间。SLO 应分别统计：

```text
landing_ready_at - hour_end
ready_at - landing_ready_at
```

## 10. 控制面数据模型

### 10.1 `cdc_consumer_offset`

每轮每 Topic Partition 追加一行，至少包含：

```text
src_instance, src_schema, src_table
topic, partition_id, group_id, group_state
committed_offset, high_watermark, low_watermark, offset_lag
collect_ts
```

保留时序样本是计算“跨过首份 high watermark”的前提，不能只保存最新状态。

### 10.2 `cdc_binlog_offset` 与 history

最新表/历史表至少保存：

```text
connector_name, instance_name, schema_name, connector_role
binlog_file, binlog_pos, gtids, ts_sec
snapshot_in_progress
master_file, master_pos, master_binlog_file_bytes
collect_ts
```

最新表用于状态展示，历史表用于目标小时证据和审计。清理历史时必须遵守 `OFFSET_HISTORY_RETENTION_DAYS`。

### 10.3 `cdc_partition_readiness`

核心字段分组：

| 分组 | 字段示例 |
| --- | --- |
| 对象 | `src_instance/src_schema/src_table/biz_hour_key` |
| Signal⓪ | `connector_healthy`、notes |
| Signal① | `source_progressed`、`consumer_progressed`、`group_stable`、`watermark_passed` |
| Signal② | `quiet_window_passed`、`quiet_window_sec` |
| Landing | `landing_ready`、`landing_ready_at` |
| Databricks 观测 | `last_stg_ingest_ts`、`stg_row_count`、`last_ods_ingest_ts`、`ods_row_count` |
| Signal③ | `ods_consumed` |
| 最终状态 | `is_ready`、`ready_at`、`check_ts`、`check_count` |

`last_oss_modified_ts`、`oss_object_count` 是停用兼容字段；`last_stg_ingest_ts/stg_row_count` 是观测字段。它们都不构成 Landing 闸门。

### 10.4 `cdc_load_record`

主键：

```text
(src_instance, src_schema, src_table, layer, biz_hour_key)
```

Databricks 至少写 `layer='ods'`。如果同时记录 STG，可写 `layer='stg'`，但 Signal③只读取 ODS。重复执行使用 UPSERT/MERGE 覆盖同一主键，`loaded_at` 取本次完成时间。

## 11. API 与 Databricks 集成契约

### 11.1 查询 readiness

```text
GET /api/v1/status/readiness
```

常用过滤条件：`instance`、`schema`、`table`、`biz_hour_key/from_hour/to_hour`、`landing_ready`、`is_ready`。

返回应包含：

- 表级 readiness 行；
- `missing_tables`；
- `all_landing_ready`；
- `all_partition_ready`；
- `snapshot_in_progress` 和相关初始化轮次。

Databricks Job 优先按本次表集合查询表级 `landing_ready`，不要默认让一张异常表阻塞整库健康表。

### 11.2 立即评估

```text
POST /api/v1/status/readiness/evaluate
```

用于运维触发或 Job 前置检查。它不能跳过证据要求，也不能把未到起评时间的小时强行置为 ready。

### 11.3 加载记录写入

生产实现应提供受控服务方法或 API 写 `cdc_load_record`，不要让 Notebook 使用共享数据库管理员账号直接执行任意 SQL。写入接口必须：

- 校验实例、库、表和小时；
- 仅允许白名单 layer/status；
- 使用幂等主键 UPSERT；
- 记录调用身份和 Run ID；
- `loaded_at` 由可信服务端生成或严格校验；
- 写入 `failed` 时不触发 Signal③。

### 11.4 ODS finalize

Databricks finalizer 写入加载记录后调用表级 finalize。即使重复调用，也应保持幂等。若不主动调用，后台周期评估也会读取新记录，但延迟会增加一个采集节拍。

## 12. Databricks 推荐编排

### 12.1 Triggered / File Arrival

```mermaid
flowchart LR
  A["控制面采集位点"] --> B["锁存 landing_ready"]
  B --> C["wait_landing_ready"]
  C --> D["Lakeflow Pipeline<br/>S3 → STG → ODS"]
  D --> E["ods_hour_finalize"]
  E --> F["写 cdc_load_record"]
  F --> G["readiness finalize"]
  G --> H["DWD / 下游"]
```

建议：

- `wait_landing_ready` 设置有限超时，由 Databricks Job 重试策略处理，不在 Notebook 无限 sleep；
- File Arrival 负责早摄入，闭合后仍由周期任务补偿；
- Pipeline 和 finalizer 共享显式 `biz_hour_key`；
- finalizer 逐表输出 `ok/skipped/failed`；
- 只有 `is_ready=1` 才触发该表该小时 DWD。

### 12.2 Continuous

```text
Continuous ingestion Pipeline
并行：每小时 readiness collector/evaluator
→ landing_ready 后 hour-finalizer 等待流进度跨过闭合边界
→ 写 ODS load record
→ finalize
→ 下游
```

Continuous 模式不能依赖“Pipeline 仍在 RUNNING”。必须能定位目标流、Checkpoint 和闭合后 progress；无法证明时保持 `is_ready=0` 并告警。

### 12.3 当前仓库实现差距

现有：

- `stg_ingestion.py` 已完成 S3 Avro → STG Delta；
- `stg_to_ods.py` 已完成 STG → ODS 事件流；
- `post_pipeline_update_cdc_status.ipynb` 和 `reconcile_cdc_ingestion_status.py` 记录作业级同步时间。

需要补齐：

- 按 `biz_hour_key` 的 `ods_hour_finalize`；
- 控制面加载记录安全写入接口/客户端；
- Continuous 与 File Arrival 的闭合后补偿；
- 空小时 `skipped`；
- Run ID、Checkpoint/progress 和目标小时校验摘要。

在这些能力落地前，作业级 `last_ods_sync_time` 只能用于观测，不能直接映射为 `is_ready=1`。

## 13. 正常时序示例

以 `2026092308` 为例：

```text
09:00:00  目标小时结束
09:00~09:04 Source heartbeat/业务事件推进，S3 Sink 继续消费并滚动文件
09:05:00  quiet window 通过，控制面采集新一轮 Source/Sink 位点
09:05~09:10 Signal⓪/①/② 全部通过，锁存 landing_ready_at
09:10+     Databricks Job 在闭合后执行 catch-up，STG/ODS 完成
09:xx      finalizer 写 layer=ods,status=ok 或 skipped
09:xx      finalize 锁存 is_ready/ready_at，DWD 获准运行
```

若 08 点无业务事件，Source 仍可通过 heartbeat/位点接近 master 证明跨小时；Sink group 通过稳定 offset 证明无积压；Landing 闭合后 Databricks 写 `skipped`。

## 14. 异常诊断矩阵

| 现象 | 可能原因 | 处理 |
| --- | --- | --- |
| `connector_healthy=0` | Source/Sink Task FAILED、非预期停止、REST 不可达 | 先修 Connector，再观察新位点；不人工置 ready |
| `source_progressed=0` | Source 处于 snapshot、heartbeat 失效、Binlog 停滞、master 对比失败 | 查 Source offsets、MySQL master、心跳配置和权限 |
| 初始化阻塞 | `initial_only` 轮次仍 running 或残留 offsets | 检查轮次、严格冷启动和 stop/cleanup 状态 |
| `group_stable=0` | consumer rebalance、成员反复重启 | 查 Sink Task、网络、分区分配和 group 状态 |
| `consumer_progressed=0` | Lag 持续、样本不足、某 partition 未跨门闸 | 查 Sink 吞吐、错误、Kafka retention 和采集历史 |
| `quiet_window_passed=0` | 尚未到闭合时间 | 等待，不补写状态 |
| `landing_ready=0` 但 S3 有文件 | 文件只是部分结果，上游尚未闭合 | 按 Signal 顺序排查，不能按文件放行 |
| `landing_ready=1,is_ready=0` | Databricks 未启动、Run 失败、旧加载记录过早 | 查 Job/Pipeline/finalizer 和 `cdc_load_record` |
| Auto Loader backlog 增长 | 计算不足、文件过多、通知异常 | 扩容/调参，修复通知或执行 catch-up；不 finalize |
| Pipeline Run failed | Schema、权限、代码、资源或 Delta 冲突 | 修复后在 Landing 闭合基础上重跑 |
| Checkpoint 卡住/损坏 | 状态不一致、路径复用、存储问题 | 评估新 Checkpoint 重放范围和重复影响 |
| File Arrival 未触发 | 通知丢失、过滤错误、空小时 | 周期补偿扫描并在闭合后触发 |
| STG 已到但 ODS 未消费 | ODS 流失败、Schema 演进失败、Pipeline 未完成 | 修复 ODS 流，重跑并重新写加载记录 |
| ODS 有成功记录但 Signal③失败 | `loaded_at < landing_ready_at` | 闭合后重新运行/确认并覆盖记录 |
| 空小时长期未 ready | finalizer 没有写 `skipped` | Landing 闭合后执行空小时检查和记录 |
| 历史小时无法重算 | 位点证据已超保留期 | 使用原锁存、加载审计、S3/Delta 对账和审批补数 |

排查顺序固定为：

```text
Signal⓪ → Source 水位 → 初始化门闸 → Kafka partition → quiet window
→ Databricks Run/Checkpoint → cdc_load_record → finalize
```

## 15. 重跑与补数 SOP

### 15.1 ODS 强制重跑

1. 确认目标小时的 `landing_ready=1`。
2. 暂停该表该小时的 DWD/下游。
3. 删除 ODS 加载记录，使 `ods_consumed/is_ready/ready_at` 清零。
4. 清理或覆盖目标 ODS 分区；若从 STG 重放，明确重复和 DELETE 语义。
5. 运行 Databricks Pipeline/修复 Job。
6. 校验目标小时行数、操作类型、主键抽样和 Delta 版本。
7. 写新的 ODS 加载记录并 finalize。
8. `is_ready=1` 后恢复下游。

不要清除 `landing_ready`，除非本次修复同时改变了 Landing 完整性边界。

### 15.2 Landing 数据修复

如果 S3 文件缺失、损坏或需从 Kafka 重放：

- 冻结相关下游；
- 记录原对象清单、Topic offset 范围和 Checkpoint；
- 明确重放输出是覆盖还是追加；
- 使用隔离前缀或隔离表验证；
- 处理 Auto Loader 已见文件不会再次消费的问题；
- 重新校验 STG/ODS/DWD；
- 通过审批修正受影响小时状态。

### 15.3 Full Refresh

Full Refresh 不是普通小时重跑手段。它可能：

- 重扫大量 S3 历史文件；
- 重建 STG/ODS；
- 产生重复或长时间不可用；
- 改变下游读取的 Delta 版本和历史。

必须先完成范围评估、资源预算、备份、回滚、下游停写和验收计划。

## 16. 告警与 SLO

建议分层设置：

| 告警 | 建议维度 |
| --- | --- |
| Landing 超时 | `landing_ready_at - hour_end` |
| ODS 消费超时 | `ready_at - landing_ready_at` |
| Connector 故障 | instance/schema/role/task |
| Source 停滞 | Source 与 master 距离、最后进度时间 |
| Sink 积压 | topic/partition/group lag 与增长率 |
| Databricks 积压 | Pipeline、flow、backlog、最后 progress |
| Finalizer 缺失 | Landing 已闭合但无 ODS load record 的持续时间 |
| Schema 演进失败 | 表、字段、旧/新类型、Pipeline Run ID |

SLO 至少分开统计 Landing P95/P99 和 ODS P95/P99，避免把上游闭合慢与 Databricks 处理慢混成一个指标。

## 17. 生产验收清单

### 17.1 时间与配置

- [ ] `PARTITION_TIMEZONE` 是合法 IANA 时区，并与 S3 Sink、路径和 Databricks 参数一致。
- [ ] 控制面 UTC 时间与 Databricks UTC 时间可正确比较。
- [ ] `first_hour_key` 在接入时设置，无责任小时不会阻塞。

### 17.2 Signal⓪/①/②

- [ ] 暂停 Source 或 Sink 后不会新锁存 `landing_ready`。
- [ ] Source 处于 snapshot 时 `source_progressed=0`。
- [ ] 初始化运行时受影响小时不会放行。
- [ ] 多 Partition 任一分区未越过门闸时不放行。
- [ ] group 非 `STABLE` 时不放行。
- [ ] 最新 lag 为 0 与大于 0 两种路径均有测试。
- [ ] 低流量/空小时无需读取 Kafka 消息体即可闭合。
- [ ] S3 LIST、对象数和 STG 最大摄入时间不参与 Landing 判定。

### 17.3 Signal③

- [ ] Databricks Run 早于 `landing_ready_at` 时不能放行。
- [ ] Triggered 模式在闭合后运行并逐小时写记录。
- [ ] Continuous 模式有独立 finalizer 和 progress 边界。
- [ ] File Arrival 丢事件或提前触发时有周期补偿。
- [ ] 空小时只在 Landing 闭合后写 `skipped`。
- [ ] `failed` 记录不产生 `ods_consumed`。
- [ ] 删除 ODS 加载记录会重置最终就绪但保留 Landing 锁存。

### 17.4 恢复与审计

- [ ] Auto Loader backlog、Checkpoint 卡住、Schema 失败均演练过。
- [ ] 小时重跑不会误清历史 Landing 事实。
- [ ] 历史证据超保留期时有审批补数流程。
- [ ] 所有手工状态修改都有操作者、原因、时间和前后值。

## 18. 从旧版方案迁移

旧版实现如存在以下逻辑，应按本方案迁移：

| 旧逻辑 | 新逻辑 |
| --- | --- |
| 读取 Kafka 消息体取得 watermark | Source Binlog 水位 + Sink consumer offset 元数据 |
| 仅看 S3 文件或最后修改时间 | Signal⓪/①/② 联合闭合 |
| 仅看 `MAX(__ingest_ts)` | 只作为观测，不作为 Landing 完整性证明 |
| Triggered 模式 Signal③恒 true | 闭合后 ODS 加载记录 |
| Pipeline 成功即所有小时 ready | finalizer 按表、按小时验证和写入 |
| 单一 Delta readiness 表 | 控制面为事实源，Delta 可作只读副本 |
| 整库默认硬闸 | 表级等待，整库原子需求才启用聚合闸门 |

迁移期间不得同时运行两套会写同一 readiness 主键但判定规则不同的 evaluator。

## 19. 实现索引

| 主题 | 路径 |
| --- | --- |
| Readiness evaluator | `cdc-manager/app/services/readiness.py` |
| Source Binlog 采集与小时水位 | `cdc-manager/app/services/binlog_progress.py` |
| Kafka consumer offset 采集 | `cdc-manager/app/services/offsets.py` |
| Connect offsets 清理 | `cdc-manager/app/services/connect_offsets.py` |
| 接入与初始化队列 | `cdc-manager/app/services/onboard_tasks.py`、`init_connector.py` |
| 加载记录 | `cdc-manager/app/services/load_records.py` |
| 状态 API | `cdc-manager/app/routers/status.py` |
| 控制面表结构 | `cdc-manager/sql/mysql_schema.sql` |
| STG Auto Loader | `cdc-ingestion-pipeline-template/transformations/stg_ingestion.py` |
| ODS 事件流 | `cdc-ingestion-pipeline-template/transformations/stg_to_ods.py` |
| Databricks 状态观测 | `cdc-ingestion-pipeline-template/post_pipeline_update_cdc_status.ipynb`、`reconcile_cdc_ingestion_status.py` |

本文定义的是 Databricks 入仓主线。国内参考方案中的控制面算法可继续复用，但任何面向其他调度或数仓引擎的加载脚本、表模型和完成信号都不能直接替代本文的 Databricks Signal③。
