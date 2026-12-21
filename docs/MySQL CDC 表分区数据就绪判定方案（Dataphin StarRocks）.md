# MySQL CDC 表分区数据就绪判定方案（Dataphin + StarRocks）

> 最后修订：2026-09-20
> 实现基线：`cdc-manager/app/services/readiness.py`、`cdc-manager/app/services/binlog_progress.py`、`cdc-manager/app/main.py`，以及 `templates/dataphin/cdc_landing_readiness/`、`templates/dataphin/cdc_ods_load/`、`templates/dataphin/cdc_dwd_load/`、`templates/dataphin/cdc_dwd_readiness/`。

## 1. 目标与边界

Kafka Connect 将多个 TopicPartition 异步写入 OSS，而 Dataphin 按小时批量加载。任务“启动成功”、Connector “RUNNING”或某个 `hr=` 已出现文件，都不能单独证明该小时已经完整。

本方案定义两级状态：

```text
LANDING_READY   = Signal⓪ ∧ Signal① ∧ Signal②
PARTITION_READY = LANDING_READY ∧ Signal③
```

- `landing_ready=1`：该表该小时可以开始 ODS 加载。
- `is_ready=1`：ODS 已在 Landing 闭合之后消费完成，可以驱动 DWD/ADS。

新链路中 OSS 即 Landing/STG，仓内不再建设 `stg_*`。Signal③ 指 ODS 消费完成，不是 STG 完成。

## 2. 时区与责任小时

`biz_hour_key` 格式为 `yyyyMMddHH`，采用 `PARTITION_TIMEZONE`。以下配置必须一致：

- cdc-manager `PARTITION_TIMEZONE`；
- OSS Sink `timezone` 与 `hr=`；
- Dataphin `bizdate`、`bizhour`；
- 控制台展示的业务分区时间。

控制面数据库中的普通 `DATETIME` 仍按 UTC 保存。

表只对 `first_hour_key` 为空或 `first_hour_key <= biz_hour_key` 的小时负责。接入起始小时之前属于无责任小时，服务端直接视为就绪，避免新表阻断历史小时回扫和整库汇总。

## 3. 四个信号

### 3.1 Signal⓪：Connector Health

由 cdc-manager 的状态采集循环完成，不由 Dataphin 直接探测 Kafka Connect。

判定对象：

- 增量 Source：`cdc2kafka-{instance}-{schema}`；
- 业务 Sink：`kafka2oss-{instance}-{schema}`；
- Connector 和其 Tasks 均处于可运行状态。

全局 Schema Sink 不阻断业务表落地，它影响 Schema ingestion/evolve，应单独告警。

增量 Source 还受停滞自愈监控保护：默认最近 10 分钟 binlog file/pos 未推进时进入停滞流程，每 60 秒检查，同一停滞周期最多自动重启 1 次。重启前若发现消费位点已滑出源库 Binlog 保留范围，则拒绝盲目重启并告警。该机制依赖 Source 的 `heartbeat.interval.ms=10000`，否则空闲库可能被误判。

### 3.2 Signal①：Consumer Progress + Group Stable + Source Watermark

Signal① 同时包含三类证据：

1. 业务 Sink consumer group 已有消费进展；
2. consumer group 状态为 `STABLE`；
3. 增量 Source 已越过目标小时的源库水位。

#### 3.2.1 Kafka 采样

每轮采集：

- topic partition 的 earliest/high/committed；
- lag；
- consumer group state；
- 增量 Source Connector offset 中的 binlog file/pos/`ts_sec`；
- 源库 master file/pos、`max_binlog_size`、binlog 保留秒数。

Kafka 侧采样只调用 Admin API 读取元数据、consumer group offsets 与 earliest/high watermark，不读取业务消息体，也不依赖 Schema Registry 或 Avro 反序列化。`watermark_passed` 专指增量 Source 的 Binlog 小时水位判定，不是 Kafka 消息时间水位。

`OFFSET_INTERVAL_SEC` 默认 300 秒。采集事务 commit 后立即执行 readiness 评估，避免再等待一个独立评估周期。

#### 3.2.2 源库小时水位 3.1

对目标小时 H，源进度满足以下任一条件即可：

1. 增量 Source offset 中的 `ts_sec` 已达到 H 的结束时刻；
2. Source 与 master 在同一 binlog 文件，behind 小于同文件容差；
3. Source 位点已越过 H 结束加 `QUIET_WINDOW_SEC` 时采集的 master file/pos。

第 3 条通常对应默认 `:05` 水位。不能简单要求 Source 追到“现在”的 master，否则持续有写入的库永远无法证明历史小时已经闭合。

跨 binlog 文件的 behind bytes 使用每个源实例实际采集的 `max_binlog_size` 推算，不能写死 1GB 或假定各实例相同。

#### 3.2.3 Lag 采样下界

仅使用源水位通过之后、且最近一次初始化轮次结束之后采集的 Kafka offsets 样本，避免用过早样本误判。

尚未产生提交位点的空 Topic/分区，以 `committed_offset < 0` 且按 earliest/high 计算得到 `lag=0` 作为零流量兜底；初始化轮次运行期间关闭该兜底，防止快照尚未完成时提前放行。

#### 3.2.4 初始化门闸

双 connector 下增量不停 streaming。若存在运行中的 init 轮次，且轮次开始时间不晚于目标小时结束：

- **仅**对本轮 `tables_json` 清单内、尚未落地的表挡新锁存 `landing_ready`（并关闭空 topic lag=0 兜底）；
- **不**再整库 / 整实例强制 `all_landing_ready` / `all_partition_ready=false`；同库未进清单的表可照常锁存；
- lag 采样下界按**表**取「该表最近一次参与的已结束 init」的 `finished_at`（合并收尾同刻多任务并集表清单；后续其它表的 init 不抹掉本表下界）；
- API 表级 `snapshot_in_progress` 与查询结束小时门闸同口径；返回 `init_rounds`（含表清单）；
- 历史已锁存的 `landing_ready=1` 不回收。

### 3.3 Signal②：小时结束后的静默宽限

当前实现不再 LIST OSS 对象，也不读取 `LastModified`。判定为：

```text
now >= hour_end + QUIET_WINDOW_SEC
```

默认 `QUIET_WINDOW_SEC=300`。该时间覆盖业务 Sink 默认 `rotate.schedule.interval.ms=120000` 及额外缓冲。

Signal② 只提供时间预算，不能证明 Sink 没有堆积；因此必须与 Signal⓪、Signal①共同使用。若 Sink FAILED、group 不稳定或位点未推进，`landing_ready` 仍不会通过。

### 3.4 Signal③：ODS 在闭合后完成

Signal③ 的唯一权威是控制面 MySQL `cdc_load_record`：

```text
layer = 'ods'
status in ('ok', 'skipped')
loaded_at >= landing_ready_at
```

- `ok`：该小时 OSS 文件已通过 `FILES(parquet)` 写入 ODS。
- `skipped`：Landing 已闭合且该小时没有文件，空小时可视为消费完成。
- `loaded_at < landing_ready_at`：说明 ODS 曾在 Landing 闭合前运行，不能作为 Signal③。

`cdc_partition_readiness` 调用 finalize；服务端从 `cdc_load_record` 读取状态、行数和时间，不再连接 StarRocks 做 `COUNT/MAX`。

## 4. 锁存与重跑语义

### 4.1 Landing 锁存

`landing_ready` 首次由 0 变 1 后锁存：

- 后续 Connector 瞬时故障不回收；
- 后续 lag 波动不回收；
- 新一轮初始化不回收历史已落地小时；
- 重新评估会保留最初的 `landing_ready_at`；已锁存行的三个 Signal① 状态保持为通过，不再保存 Kafka 消息时间水位。

这样可避免已经开始或完成 ODS 的历史小时因运行态波动被重新阻塞。

### 4.2 Partition 锁存

`ods_consumed` 与 `is_ready` 正常评估/finalize 时只从 0 变 1。`ready_at` 记录首次完成时刻。

### 4.3 删除加载记录

控制台删除 `layer=ods` 的加载记录时：

- 仅删除控制面幂等键，不删除 StarRocks 数据；
- 清除对应 readiness 行的 `ods_consumed` 与 `is_ready`；
- 保留 `landing_ready` 与 `landing_ready_at`。

同表同小时强制重载前，应暂停或避开该小时的正常调度，按既有 SOP 失效相关 ODS / DWD 旧加载记录，再串行重提 ODS → DWD。ODS 记录缺失时 DWD 会按表等待；清除 `is_ready` 本身不能阻止 DWD，不能用 finalize 充当 DWD 调度闸门。ODS 成功后可执行 finalize，或由控制面周期评估恢复分区就绪。

## 5. 评估调度

默认参数：

| 配置 | 默认值 | 含义 |
| --- | ---: | --- |
| `STATUS_INTERVAL_SEC` | 30 | Connector 状态采集 |
| `OFFSET_INTERVAL_SEC` | 300 | Kafka/Binlog 进度采集；提交后立即评估 |
| `QUIET_WINDOW_SEC` | 300 | 小时结束后的宽限 |
| `READINESS_EVAL_START_MINUTE` | 5 | 分区时区每小时从第 5 分钟起评上一小时 |
| `READINESS_EVAL_INTERVAL_MIN` | 0 | 0 表示每个采集节拍都评 |
| `OFFSET_HISTORY_RETENTION_DAYS` | 30 | offsets 与 binlog 历史保留 |

周期行为：

1. 采集 Kafka offsets 与 Binlog progress；
2. commit 最新样本；
3. 到达起评分钟后评估上一小时；
4. 同时回扫历史 `is_ready=0` 行；
5. 上一小时整库已落地后，本小时不再重复评估该整库落地状态；
6. 显式 API 评估、初始化结束后的评估不受周期等待限制。

如果 `READINESS_EVAL_START_MINUTE * 60 < QUIET_WINDOW_SEC`，系统会警告；虽然允许配置，但会先写出 `quiet_window_passed=0` 的中间态。

## 6. Dataphin 推荐编排与自动创建范围

`templates/dataphin/` 提供的含可选辅助任务编排：

```text
cdc_schema_ingestion_{instance}
  → cdc_schema_evolve_{instance}_{schema}
      ├─ cdc_landing_readiness_{instance}_{schema}
      │    → cdc_ods_load_{instance}_{schema}
      │    → cdc_partition_readiness_{instance}_{schema}
      └─ cdc_dwd_load_{instance}_{schema}   # 按表等待 ODS 和前置 DWD 加载记录
```

当前 CDC Manager OpenAPI 的 schema 级自动创建链只有：

```text
cdc_schema_ingestion_{instance}
  → cdc_schema_evolve_{instance}_{schema}
      ├─ cdc_ods_load_{instance}_{schema}
      └─ cdc_dwd_load_{instance}_{schema}   # 按表等待 ODS 加载记录
```

`cdc_landing_readiness` 与 `cdc_partition_readiness` 是可选辅助任务，当前配置没有对应的自动创建模板 ID，不会被 OpenAPI 队列自动创建。未部署它们时，ODS 仍会逐表等待 `landing_ready`，DWD 会逐表等待 ODS `cdc_load_record`，cdc-manager 周期评估也会根据 ODS 加载记录锁存 Signal③。

ODS / DWD 的调度上游均为 evolve；DWD 可在 ODS 加载期间按表读取就绪记录，不等待整库 ODS 任务成功。并行启动后应检查 DWD 等待预算。同表同小时重载仍需失效旧记录并串行执行 ODS → DWD；当前 DWD 不校验 ODS 记录相对新 `landing_ready_at` 的有效性。

### 6.1 Landing 任务

默认 `REQUIRE_ALL_LANDING_READY=false`：

- 调 cdc-manager API 做服务探活；
- 打印该 schema 的 readiness 快照；
- 不因部分表仍未 landing ready 而让整库任务失败。

需要旧式整库硬闸时才设置为 `true`。

### 6.2 ODS 按表等待

`cdc_ods_load` 对每张责任表独立检查：

- 已 `landing_ready`：继续加载或按已有新鲜加载记录跳过；
- 未就绪：默认每 30 秒轮询；
- 默认最长等待 1800 秒；
- 超时写 failed，不得把“尚未就绪”解释成“空小时”。

因此慢表不会要求所有表在 landing 任务执行瞬间同时就绪，但也不会被静默漏载。

### 6.3 DWD 与 ADS

`cdc_dwd_load` 与 `cdc_ods_load` 共同依赖 schema evolve，可并行启动；即使部署 partition finalize 辅助任务，DWD 也不以其完成作为调度上游，而是逐表轮询 ODS `cdc_load_record`，并保留各模式的前置 DWD / 日终完整性检查。默认每 30 秒轮询，累计等待预算 1800 秒（不包含实际加载耗时）；超时将未就绪项记为 failed，不把未加载误判为空小时。下游 ADS 不应只依赖 schema 级 `cdc_dwd_load`，而应按表、按模式使用：

```text
模板逻辑名：cdc_dwd_readiness_{instance}_{schema}_{table}_{mode}
当前自动任务名：ods_cdc_{schema}__{table}_{instance}_{mode}
```

当前自动任务使用 `cdc_dwd_readiness_template`，由 ODS（数仓）配置新建或重新启用时入队，是 `upstreams=()` 的独立消费 DAG 根，不追加到 schema 级整库入仓 DAG。它单次读取 MySQL `cdc_load_record`，要求：

- 对应 DWD layer 为 `ok/skipped`；
- DWD `loaded_at` 不早于同小时 ODS 成功记录。

它不做长轮询，未满足时失败并由调度重跑。

## 7. API 与数据字段

常用接口：

| 接口 | 用途 |
| --- | --- |
| `GET /api/v1/status/readiness` | 查询表/库/小时就绪、`missing_tables`、`init_rounds` |
| `POST /api/v1/status/readiness/evaluate` | 显式触发评估 |
| `POST /api/v1/status/readiness/{instance}/{schema}/{table}/{hour}/finalize` | ODS 后锁存 Signal③ |
| `GET /api/v1/status/connectors` | Signal⓪ 状态 |

核心字段：

| 字段 | 含义 |
| --- | --- |
| `connector_healthy` | Signal⓪ |
| `consumer_progressed` | Kafka 已有足够消费进展 |
| `group_stable` | consumer group 稳定 |
| `watermark_passed` | 源 Binlog 小时水位已通过 |
| `quiet_window_passed` | 已越过小时结束加宽限 |
| `landing_ready` / `landing_ready_at` | Landing 闭合及首次锁存时间 |
| `ods_consumed` | ODS 新鲜加载记录已满足 Signal③ |
| `is_ready` / `ready_at` | 分区可供 DWD/下游消费 |
| `notes` | 当前阻塞或特殊处理原因 |

`all_landing_ready` 的分母包含该小时有责任的全部已启用表；没有 readiness 行的表会进入 `missing_tables` 并阻断整库值，防止新表漏检。

## 8. 诊断顺序

### 8.1 `landing_ready=0`

依次检查：

1. 是否仍有 init 轮次；
2. Source/Sink Connector 与 Tasks 是否健康；
3. consumer group 是否 `STABLE`；
4. committed/high/lag 是否正常；
5. 增量 Source offset 的 `ts_sec`、file/pos 是否越过目标小时水位；
6. 当前时间是否已超过 `hour_end + quiet_window`；
7. 采集样本是否早于初始化结束或源水位通过时间。

### 8.2 `landing_ready=1`、`is_ready=0`

检查：

1. `cdc_load_record layer=ods` 是否存在；
2. 状态是否为 `ok/skipped`；
3. `loaded_at` 是否不早于 `landing_ready_at`；
4. `cdc_partition_readiness` 是否在 ODS 后执行；
5. 是否刚删除了 ODS 加载记录但尚未重提。

### 8.3 整库未就绪但大部分表已完成

查看 `missing_tables` 和逐表状态。默认 ODS 会按表等待，不应为了单个慢表把 `cdc_landing_readiness` 改成错误的“全部放行”。只有业务明确需要全库原子闸门时才启用 `REQUIRE_ALL_LANDING_READY=true`。

## 9. 告警建议

区分两类超时：

- `landing_ready=0`：采集、Kafka、Sink、源水位或初始化阻塞；
- `landing_ready=1 AND is_ready=0`：ODS 未加载、加载失败、加载记录过旧或 finalize 未执行。

建议对以下事件告警：

- Connector/Task FAILED；
- Source 位点停滞、自愈重启、重启后仍未恢复；
- 位点已滑出 Binlog 保留窗口；
- 目标小时 H+30 仍未 `is_ready`；
- `missing_tables` 长时间不为空；
- 告警投递失败。

告警先写 `cdc_alert`，飞书未配置时投递状态为 `skipped`，仍可在“告警通知”页面查看。

## 10. 验收用例

| 场景 | 期望 |
| --- | --- |
| 正常有数据小时 | ⓪①②通过后 landing 锁存；ODS 后 ③通过 |
| 正常空小时 | 心跳/位点证明源已越界，ODS 在 landing 后写 skipped，最终 ready |
| Sink FAILED | ⓪不通过，不锁存新的 landing |
| group 非 STABLE | ①不通过 |
| 初始化运行中 | 新 landing 被阻断，API 返回 init round；历史 landing 不回退 |
| ODS 提前运行 | 加载时间早于 landing，③不通过，需删除记录并重跑 |
| 删除 ODS 记录 | landing 保留，ods_consumed/is_ready 清零 |
| 加表后的历史小时 | `biz_hour_key < first_hour_key` 不形成责任缺口 |
| 跨 binlog 文件 | 使用实例实际 `max_binlog_size` 估算，仍能正确越界 |

## 11. 与旧方案的差异

以下旧描述不再适用：

- Signal② 通过 LIST OSS 和对象 `LastModified` 判断静默；当前只用小时结束加宽限，并由 ⓪①兜底。
- Dataphin 代码任务自行调用 Connect REST；当前统一调用 cdc-manager。
- landing 任务默认整库硬闸；当前默认只探活，ODS 按表等待。
- finalize 连接 StarRocks做 `COUNT/MAX`；当前读取 `cdc_load_record`。
- 仓内 STG 加载完成作为 Signal③；当前新链路没有仓内 STG。
