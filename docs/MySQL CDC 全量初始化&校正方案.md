# MySQL CDC 全量初始化 & 校正方案

> 复核基线为 oversea @ 5cc7342。下文描述仓库新装默认值，存量环境以实际发布配置为准。
> 仓库默认路径：增量 `no_data` Source + 独立 `initial_only` Source。Incremental/Blocking Snapshot 仅作为人工备选，不是控制台执行路径。

## 1. 目标

本文回答三个问题：

1. `snapshot.locking.mode=none` 有什么一致性边界；
2. 新库、新表和数据校正如何通过双 Connector 完成；
3. 初始化后如何安全重跑 ODS/DWD，并避免把半截快照当成成功。

实现依据：

- `templates/kafka-connector/cdc2kafka-${instance_name}-${schema}.json`
- `templates/kafka-connector/cdc2kafka-init-${instance_name}-${schema}.json`
- `cdc-manager/app/services/onboard_tasks.py`
- `cdc-manager/app/services/init_connector.py`
- `cdc-manager/app/services/readiness.py`

## 第一部分：无锁快照的一致性边界

## 2. 为什么使用 `snapshot.locking.mode=none`

生产 MySQL/RDS 常无法授予全局锁相关权限，或者不能接受快照期间的业务阻塞。因此两个 Source 模板均使用：

```json
{
  "snapshot.locking.mode": "none",
  "snapshot.max.threads": "1"
}
```

无锁不等于“完全没有一致性”。Debezium 仍在事务快照和 Binlog 位点之间建立关系，但必须接受跨表时点不一致及极端并发窗口风险，并依赖持续增量流收敛。

## 3. 风险分类

### 3.1 跨表不一致

多张表是顺序扫描的，不代表同一个业务时点。需要跨表一致快照的对账，不应直接把一轮无锁快照当作财务或业务结算快照。

### 3.2 表内并发变化

快照扫描期间发生 INSERT/UPDATE/DELETE，可能同时表现为快照 `r` 与增量 `c/u/d`，也可能形成短暂顺序交错。当前链路允许这些重复/交错：

- ODS 保留一行一 CDC 事件；
- `cur/hi/di/hf/df` 按 PK 和序列收敛；
- `chain` 按小时顺序、`__row_hash` 和生效区间收敛。

### 3.3 Binlog 过期

这是最需要防范的实际风险。若初始化或追赶时间超过 `binlog_expire_logs_seconds`，增量位点可能被 purge，最终无法恢复。初始化前应估算：

- 表数据量与扫描吞吐；
- 初始化期间业务写入量；
- Kafka/Sink 积压恢复时间；
- 源库 Binlog 保留窗口。

### 3.4 适用结论

`none + 单线程快照 + 持续增量 Connector + 下游幂等收敛` 是当前环境的务实默认值，但不提供跨表同一时点的强一致保证。若业务要求严格一致，应选择只读副本、停写窗口或专用一致性导出方案。

## 第二部分：现网双 Connector 主路径

## 4. 两个 Source 的职责

### 4.1 增量 Source

```text
名称：cdc2kafka-{instance}-{schema}
snapshot.mode=no_data
include.schema.changes=true
topic.prefix=cdc.{instance}
```

职责：

- 建立并维护 Schema history；
- 持续读取 Binlog；
- 输出 `c/u/d` 与 Schema Change；
- 长期运行。

### 4.2 初始化 Source

```text
名称：cdc2kafka-init-{instance}-{schema}
snapshot.mode=initial_only
include.schema.changes=false
topic.prefix=cdc.{instance}
```

职责：

- 只对本轮指定表输出全量 `r` 事件；
- 数据写到与增量 Source 相同的业务 Topic；
- 使用独立 Schema history topic：`schema-changes.init.{instance}.{schema}`；
- 本轮完成后由控制面主动 stop。

初始化 Source 关闭 Schema Change 输出，避免同一轮全量重复进入全局 Schema 旁路。

## 5. 为什么必须先有增量持久化位点

设：

- P1：增量 Source 已持久化的 Binlog 起点；
- P2：初始化快照建立的读取时点。

不丢数的必要条件是：

```text
P1 <= P2
```

仅看到增量 Connector 为 `RUNNING` 不足以证明 P1 已固定。Connector 刚启动但 offsets 尚未 flush 时，重启或异常可能使实际起点后移；此时若已开始 P2 快照，P1 与 P2 之间可能形成空洞。

因此队列在任何预建 Topic、PUT include list 或创建 init Connector 之前，先确认增量 Source 已有持久化 offsets。条件不满足时任务回到 `pending`，等待下一次队列 tick。

## 6. 接入队列与批次合并

同库任务类型：

- `create_schema`
- `add_tables`
- `trigger_snapshot`

状态：

- `pending`
- `running`
- `succeeded`
- `failed`
- `cancelled`

同一实例/库一次只运行一轮。队头开始执行时，会把该库其他 pending 任务的表清单合并到当前批次：

1. 确认增量 offsets 已落盘；
2. 应用新增表：预建 Topic、PUT 增量 `table.include.list`；
3. 汇总本轮需要全量的表；
4. 严格冷启动 init Connector；
5. 将任务与轮次结果一并收尾。

加表 API 返回成功只表示任务已入队，不表示全量已经完成。应在“接入任务详情 → 接入队列”查看最终状态。

## 7. 严格冷启动流程

同名 `initial_only` Connector 如果保留旧 offsets，Debezium 可能认为快照已经完成并直接跳过。因此每轮必须执行：

```text
A. 旧 Connector 存在
   stop
   → DELETE /connectors/{name}/offsets
   → GET /connectors/{name}/offsets 确认为空
   → DELETE /connectors/{name}
   → POST /connectors（同名、新 table.include.list）

B. Connector 不存在但可能有残留
   扫描 connect-offsets
   → 若命中，按原始 key/partition 写 tombstone
   → 再次扫描确认为空
   → POST /connectors
```

禁止简化为“DELETE Connector 后直接重建”，因为删除 Connector 配置不等于删除 offsets。禁止在无法确认 offsets 为空时继续创建。

## 8. 完成判据

### 8.1 为什么不只看 Connector 状态

Debezium 2.5.4 的 `initial_only` 完成后可能仍未自动进入 STOPPED；反过来，STOPPED 也可能是失败或半截退出。因此 `state` 不是充分条件。

### 8.2 权威判据

控制面用本轮清空 offsets 之后的新位点判断：

```text
本轮 offsets 已存在
AND offsets 不再带 snapshot=true
```

注意：

- 不要求监控线程曾观察到 `snapshot=true`；小表可能在两个监控 tick 之间完成。
- `INIT_MONITOR_MIN_AGE_SEC` 默认 120 秒，最小观察期内不判成功。
- 完成后控制面主动 stop init Connector。
- Connector 或 Task 明确 FAILED 时立即失败，不等待观察期。
- STOPPED 但无本轮位点、或仍带 snapshot 标记，判失败。

### 8.3 一轮不续跑

初始化轮次不提供 resume：

- 成功：整轮成功并释放就绪门闸；
- 失败：整轮失败并收尾；
- 重新执行：再次清 offsets，从头开始新轮。

这避免“半轮成功 + 残留 offsets + 重建跳过”的不可审计状态。

## 9. 与增量事件的重叠和收敛

初始化 `r` 和增量 `c/u/d` 进入同一 Topic。可能出现：

- 同一主键先 `r` 后 `u`；
- 同一主键的 `r` 与并发增量交错；
- 重新校正时重复产生 `r`。

处理原则：

| 层/模式 | 收敛方式 |
| --- | --- |
| ODS | Duplicate Key 事件层，保留原始事件；小时重跑使用分区 OVERWRITE |
| `cur` | Primary Key UPSERT，并用 `__cdc_seq` 防止较旧事件覆盖新状态 |
| `chain` | `__row_hash` 判断属性变化；关链/开链；按小时升序执行 |
| `hi/di` | 窗口内按 PK 折叠，写目标分区 |
| `hf/df` | 上一快照与当前窗口合并后按 PK 取最新 |

初始 `r` 事件可能共享相同 Binlog 位点，因此 `__cdc_seq` 不是全局事件唯一键。幂等依赖 PK、分区覆盖和业务行内容，而不是把 `__cdc_seq` 当唯一 ID。

## 10. Readiness 联动

初始化轮次运行期间：

- **仅本轮表清单内**尚未落地的表不再新锁存 `landing_ready`（并关闭其空 Topic `lag=0` 兜底）；
- **不**再整库强制 `all_landing_ready` / `all_partition_ready=false`；同库未进清单的表可照常锁存；
- API 表级 `snapshot_in_progress` 与结束小时门闸同口径，并返回 `init_rounds`（含表清单）；
- 历史已锁存的 landing 不回收。

轮次完成后会触发即时评估，不必等待完整的周期调度。

## 11. 新库、新表与校正操作

### 11.1 新库

1. 创建增量 Source 与业务 Sink 的期望配置。
2. 等待增量 Source 写出持久化 offsets。
3. 接入队列合并本库表，启动 init 轮次。
4. Schema ingestion 和加载前演进 建立元数据和 ODS/DWD 结构。
5. ODS 按表等待 landing 并加载。

### 11.2 新表

1. 在接入详情“管理接入表”选择新表；可同时提交 ODS（数仓）计划。
2. `add_tables` 入队。
3. 队列预建 Topic，PUT 增量 include list。
4. 本表进入下一轮 init Connector。
5. 观察接入队列、Connector、落地就绪与加载记录。

不要在控制台之外直接改 `table.include.list` 后遗漏初始化，否则只能收到后续增量，缺少存量数据。

### 11.3 已接入表重新初始化/校正

1. 先确认源库 Binlog 保留窗口和预计耗时。
2. 在接入列表、详情或表行触发初始化。
3. 等待 `trigger_snapshot` 任务和 init 轮次结束。
4. 按目标小时检查 ODS/DWD；需要强制重跑时删除加载记录并重提 Dataphin。
5. 对账最终状态和删除语义。

## 12. Dataphin 重跑顺序与自动创建范围

国内人工整库重跑前先处理旧账本，建议按以下顺序恢复：

```text
schema_ingestion（如涉及 DDL）
→ cdc_ods_load（本层演进、按表等待 landing_ready）
→ 可选 finalize 或周期评估
→ cdc_dwd_load（本模式演进、核对 ODS 账本）
```

当前 CDC Manager OpenAPI 自动创建的 schema 级 DAG 为 `schema_ingestion → (cdc_ods_load ∥ cdc_dwd_load)`，不自动创建 landing/partition 辅助任务。未部署辅助任务时，ODS 自己逐表等待 `landing_ready`，DWD 自己等待 ODS `cdc_load_record`，Signal③由 cdc-manager 周期评估锁存。

正常小时调度的 ODS / DWD 可并行启动，但同表同小时的强制重载仍按上述顺序串行执行：按既有 SOP 失效旧加载记录、完成 ODS 后再重跑 DWD，且不与同小时正常调度并发。DWD 当前只检查 ODS 成功记录，不能靠分叉 DAG 防止旧记录提前放行。

表级 DWD readiness 不属于上述整库重跑链。模板逻辑名为 `cdc_dwd_readiness_{instance}_{schema}_{table}_{mode}`；当前 CDC Manager 在 ODS（数仓）配置新建或重新启用时自动入队，实际 Dataphin 任务名为 `ods_cdc_{schema}__{table}_{instance}_{mode}`，并使用 `cdc_dwd_readiness_template`。它是无上游的独立 DAG 根，单次读取 MySQL `cdc_load_record`；未满足时失败并依靠任务级重跑等待 DWD 记录。完成整库 DWD 重跑后，应检查或重跑对应的表级 readiness，再放行同表下游。

模式注意事项：

- `cur`：允许乱序补数，但仍建议小时升序，`__cdc_seq` 会阻止状态回退。
- `chain`：必须先删对应 `dwd_chain` 加载记录，再按小时升序补跑。
- `hi/di`：目标分区内按 PK 收敛。
- `hf/df`：依赖上一快照；修某日时先确认前一分区正确。
- `di/df`：只在 `bizhour=23` 真加载，其他小时 `skipped` 正常；日终要求从 `first_hour_key` 起 ODS 小时完整。
- 删除 `layer=ods` 加载记录会清除 `ods_consumed/is_ready`，但保留 `landing_ready`。

## 第三部分：人工备选方案

## 13. Incremental Snapshot

Incremental Snapshot 可在增量流不中断的情况下按 chunk 读取指定表，适合大表平滑校正。但它不是当前控制台主路径，且 Debezium MySQL 的水印机制通常需要源库 signal table 或匹配的信号配置。

若人工采用，必须单独评审：

- Connector 版本与 signal channel 配置；
- 源库 signal table 权限及清理；
- `table.include.list` 已包含目标表；
- 与当前 init 队列互斥；
- 完成判据、审计记录和 readiness 解锁方式；
- 下游重复 `r` 的收敛与重跑窗口。

不要把人工发 Signal 的成功响应等同于控制面初始化任务成功。

## 14. Blocking Snapshot

Blocking Snapshot 会暂停同一增量 Connector 的 streaming，再完成指定表快照，适合可接受短暂停流的小表场景。它同样不是控制台主路径。

主要风险：

- 快照期间增量 DML 与 Binlog DDL 都不向下游推进；
- 长快照会形成明显 lag，并增加 Binlog 过期风险；
- Schema Change JSON 与业务 Parquet 可能落入不同小时；
- 现有接入队列、init monitor 和 readiness 挡闸不会自动把外部手工 Signal 当成标准轮次管理。

因此不得将“现网加表默认 Blocking”写入 SOP，也不应让日常用户在控制台中直接发送 Blocking Signal。

## 15. 方案选择

| 场景 | 推荐 |
| --- | --- |
| 新库首次接入 | 现网双 Connector |
| 已有库加表 | 现网 `add_tables` 队列 + 双 Connector |
| 已接入表全量校正 | 现网 `trigger_snapshot` + 双 Connector |
| 大表且不能接受增量暂停 | 经专项评审的 Incremental Snapshot 或离线校正 |
| 小表且可接受短暂停流 | 经专项评审的 Blocking Snapshot |
| 跨表强一致快照 | 只读副本、停写窗口或专用一致性导出，不依赖无锁快照 |

## 16. 故障处理

| 现象 | 处理 |
| --- | --- |
| 任务长期 pending | 查增量 Source 是否存在且 offsets 已落盘；不要只看 RUNNING |
| init 创建后立即“完成”但无数据 | 查是否真的在建连前清空并确认 offsets；扫描 `connect-offsets` 残留 |
| init 长期 running | 查 Connector/Task 状态、源库权限、表大小、网络、Binlog 保留 |
| init STOPPED 但任务失败 | 查本轮 offsets 是否不存在或仍带 snapshot 标记 |
| 新表只有增量没有存量 | 确认该表是否进入成功的 init 轮次；重新触发初始化 |
| ODS 未放行 | 查 init_rounds、Signal⓪①②和 `landing_ready` |
| ODS 已加载但分区未 ready | 查 `loaded_at >= landing_ready_at`，必要时删记录重跑 |
| DWD 对账不一致 | 按模式检查 PK、`__cdc_seq`、`__row_hash`、执行顺序和前一快照 |

## 17. 上线验收

- [ ] 增量 Source 为 `no_data`，初始化 Source 为 `initial_only`。
- [ ] init `include.schema.changes=false`，使用独立 init schema history topic。
- [ ] 加表前增量 offsets 已持久化。
- [ ] 每轮按 stop → 删除 offsets → 确认为空 → 删除 Connector → 重建执行。
- [ ] 完成判据基于本轮 offsets 已存在且 snapshot 标记消失。
- [ ] 最小观察期和 FAILED 快速失败生效。
- [ ] 初始化期间 readiness 新锁存被阻断，历史锁存不回收。
- [ ] ODS/DWD 能收敛重复 `r` 和增量交错。
- [ ] Blocking/Incremental Snapshot 被明确标为人工备选。
- [ ] 补数按 ODS → finalize → DWD 顺序执行。
