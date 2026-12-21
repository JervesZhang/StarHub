# MySQL CDC Blocking Snapshot 与 Schema 演进时序方案（Dataphin + StarRocks）

> **状态：TODO（未落地）**，且 **blocking 已降级为手工备选**：控制面不再发 `execute-snapshot`，加表 / 校正走 **init 轮次**（删除同名 init connector 与位点后重建，冷启动 `initial_only` 快照，见《全量初始化 & 校正方案》第 7 节）。  
> 本文保留 **手工 blocking** 场景下的 Schema 变更时序风险与待做项，**不改** ingestion / evolve / 落地闸门 / ods_load 代码。手工执行按 [第 7 节](#7-落地前人工sop)；实现以 [第 6 节](#6-todo清单) 为准。

前置依赖：

- 《[MySQL CDC 国内阿里云 Dataphin StarRocks 入仓实践](./MySQL%20CDC%20国内阿里云%20Dataphin%20StarRocks%20入仓实践.md)》[4.0.1](./MySQL%20CDC%20国内阿里云%20Dataphin%20StarRocks%20入仓实践.md#401-schema-前置任务ingestion--evolve) / [4.2](./MySQL%20CDC%20国内阿里云%20Dataphin%20StarRocks%20入仓实践.md#42-oss-landingfilesparquet-读-envelope) / [5.3.3](./MySQL%20CDC%20国内阿里云%20Dataphin%20StarRocks%20入仓实践.md#533-自动演进时序与任务组对齐)
- 《[MySQL CDC 全量初始化 & 校正方案](./MySQL%20CDC%20全量初始化%26校正方案.md)》第 9 节 Blocking Snapshot
- 《[MySQL CDC 表分区数据就绪判定方案（Dataphin StarRocks）](./MySQL%20CDC%20表分区数据就绪判定方案（Dataphin%20StarRocks）.md)》`snapshot_in_progress`

---

## 0. 写法约定

| 标记 | 含义 |
| --- | --- |
| **〔官方〕** | Debezium / Connect / StarRocks 文档或源码行为 |
| **〔现网〕** | 本仓库模板与入仓实践（以代码为准） |
| **〔本方案〕** | 本文要做、尚未写进代码的规则 |

---

## 1. 问题定义

现网控制面加表 / 校正 **不再发** `"type":"blocking"` 信号：改走 init 轮次冷启动快照〔现网：`cdc-manager` `catalog.py` / `services/init_connector.py`，[`docs/新增表接入指导.md`](./新增表接入指导.md)〕。若人工在 Connect 上发 blocking（手工备选），它会暂停 **整条 binlog streaming**，DDL 与 DML 同源，因此 **Schema Change 旁路也会被推迟**。

要回答的问题：

> blocking 结束后，推迟入仓的 Schema JSON 若晚于「含新列的业务 Parquet」被 `cdc_ods_load` 读取，会不会让 ODS 带着旧列继续处理，造成 schema 不一致？

结论（现象已确认，自动化未做）：

- **现网 ODS 直读 OSS。** `cdc_ods_load` 按 registry / ODS 顶层列投影；Parquet 多出、ODS 尚未 evolve 的嵌套字段**不会写入 ODS**（不是仓内 STRUCT 缺字段即失败）。
- **会在「两个 `hr=` 对不齐」时漏新列。** Schema JSON 与业务 Parquet 用不同时间字段分区；ingestion 每个周期只扫 **当前小时 + 下一小时**。blocking 跨过 ≥2 个小时后，推迟的 DDL 可能落在扫描窗之外，本小时 evolve 不 ALTER，随后 ODS 按旧列打平。
- **evolve 成功后的后续小时是超集兼容的**；必须把 **漏列小时按序补跑**，否则是空洞 / 缺新列，不是后续一直写错结构。

本文目标：把上述缺口收成可验收 TODO，避免只靠人工记得「快照完了再重跑」。

---

## 2. 现网行为

### 2.1 Blocking 停的是整条 streaming

〔官方：Debezium Blocking Snapshots〕收到 `execute-snapshot` 且 `"type":"blocking"` 后：停止 streaming → 按 initial 同一套流程快照指定表 → 再恢复 streaming。

〔现网〕库级 Source `cdc2kafka-{instance}-{schema}`，`include.schema.changes=true`。同一 task 读 binlog，同时写：

| 产出 | Topic | OSS 分区字段 |
| --- | --- | --- |
| 行事件 `c/u/d`、快照 `op=r` | `cdc.{instance}.{schema}.{table}` | Parquet：`source.ts_ms`（库端） |
| Schema Change | `cdc.{instance}` | JSON：顶层 `ts_ms`（Connect 写出时刻） |

因此：

- 暂停期间：**该库** DML 与 **binlog DDL** 都不进 Kafka（不只被快照的那几张表）。
- 暂停期间源库仍执行的 ALTER/CREATE **留在 binlog**，恢复后按位点补发，**不丢事件**。
- 快照阶段仍可能按当前表结构往 schema change topic 打 **CREATE 形态** 事件（给被快照表），新表 evolve 建 ODS 常靠这条。
- `kafka2oss-schema_changes` **不停**，只是这段时间几乎没有新消息。
- `"type":"incremental"` **不停** streaming，DDL 不停；大表 / 不可中断增量应走 incremental 或 `initial_only` 双 Connector，而不是 blocking。

### 2.2 恢复后两个 `hr=` 会错开

```text
小时 H     blocking 开始，streaming 停
小时 H     源库 ALTER ADD COLUMN，随后有 DML（均在 binlog，尚未被 Debezium 读）
小时 H+N   快照结束，streaming 恢复，补读 binlog

业务 Parquet  → source.ts_ms = 库端变更时间 → 仍进 hr=H
Schema JSON  → ts_ms = Connect 写出时间     → 进 hr=H+N
```

〔现网〕入仓实践 4.0.1 已承认正常 Connect 滞后时 JSON 可能比 Parquet **晚 1 个小时**，所以 ingestion 扫 `${bizhour}` **和下一小时**。该窗口 **盖不住** blocking 跨多个小时。

### 2.3 任务编排不检查「schema 是否已赶上 Parquet」

```text
cdc_schema_ingestion_{instance}
  → cdc_schema_evolve_{instance}_{schema}
      ├─ cdc_ods_load               # 按表等待 landing_ready，不判 schema_evolved
      └─ cdc_dwd_load               # 按表等待 ODS 加载记录，不依赖整库 ODS 任务
```

`cdc_landing_readiness_*` 为可选辅助任务（当前 OpenAPI 不自动创建），只判 Kafka/OSS 落地；即使部署，也不能证明 `schema_evolved` 已追上目标小时。上述分叉不会改变本文讨论的 DDL 晚到风险。

| 环节 | 〔现网〕 | 与本问题的关系 |
| --- | --- | --- |
| ingestion | 只 LIST `hr={biz}` 与 `hr={biz+1}` | H+N（N≥2）的 JSON 本周期看不到 |
| evolve | `schema_evolved=0` 跨周期继续消费 | **晚到的** DDL 会在 JSON 入仓的那个小时 ALTER；**早到的** 含新列 Parquet 等不及 |
| 落地闸门 | `snapshot_in_progress` 只挡住快照进行中 | 快照结束后 watermark 放开，**不检查** ODS 是否已含文件里的新字段 |
| ods_load | 按 ODS / registry 列投影 | evolve 未赶上时新列不进 ODS（旧列仍可写入）；混 schema 回退 DESC FILES + NULL-fill |

---

## 3. 失败语义（避免误判「不一致」）

| 场景 | 结果 | 是否「后续一直 schema 错」 |
| --- | --- | --- |
| Parquet 有新列，ODS 尚未 ADD | 新列不投影；旧列仍写入 | 否；该小时缺新列，不是写进错误结构 |
| evolve 已 ADD，后续小时旧 Parquet 缺列 | 缺列当 NULL | 否；超集兼容 |
| 新表 ODS 尚未 CREATE | 加载失败 / 跳过 | 否；缺表，不是写进错误结构 |
| `continue_on_table_error=true` 跳过失败表 | 该小时该表空洞 | 是空洞，不是静默错 schema |
| evolve 成功后未补跑漏列小时 | 那些小时一直缺新列 | 空洞；**后续小时**在 ALTER 之后是一致的 |

关键约束仍成立〔现网：入仓实践 5.3.3〕：**含新 schema 的 Parquet 被 ODS `FILES` 读取之前，evolve 必须已完成。** blocking 把这条约束从「最多差 1 小时」放大成「差 N 小时」。

---

## 4. 缺口（相对已有缓解）

已有、仍不够：

1. ingestion 扫下一小时 —— 只覆盖 Connect 常规滞后，不覆盖长 blocking。
2. `schema_evolved=0` 跨周期 —— 只保证 **晚到的 JSON 最终会 evolve**，不保证 **早到的 Parquet 小时** 在 ALTER 前不被加载。
3. `snapshot_in_progress` —— 快照结束后 lag 追平，旧小时 Parquet 会被判落地就绪。
4. ods 重试 —— 若当小时 JSON 仍不在扫描窗内，重试仍按旧列投影，新列要等 evolve。

---

## 5. 本方案目标（落地后）

〔本方案〕在 **不改变**「小时 OVERWRITE、ingestion → evolve → landing → ods」主链路的前提下，做到：

1. **闸门**：含新字段的 Parquet 小时，在对应 DDL 已 `schema_evolved=1`（或 DESC FILES 证明 ODS 已超集）之前，**不得**放行 `cdc_ods_load`。
2. **入仓窗**：推迟写出的 Schema JSON 不依赖「刚好落在 bizhour 或 +1 小时」才能被当小时 ingestion 看到。
3. **补跑**：evolve 补上之后，能列出并重跑因 schema 失败的小时（OVERWRITE），而不是只修后续小时。
4. **选型**：长耗时快照默认不走 blocking，避免把 N 放大到扫描窗以外。

不在范围内：改 Debezium 让 Schema JSON 改用 binlog 时间分区（消息无 `source.ts_ms`）；自动 DROP/收窄；DWD 跟 evolve 加列。

---

## 6. TODO 清单

实现时按序，可分 PR；未勾选前生产仍走 [第 7 节](#7-落地前人工sop)。

### T0 文档与默认策略（本文件）

- [x] 独立文档：问题、现网行为、失败语义、人工 SOP
- [x] ~~`cdc-manager` 加表 / 手动 snapshot API：blocking 预计耗时超过 **1 小时** 返回 `warnings[]`（`blocking_over_scan_window`）~~ **已废弃**：控制面不再发 blocking，`warnings[]` 随之移除；耗时风险由 init 轮次自行评估
- [ ] 《新增表接入指导》Dataphin 段：blocking 结束后须确认 `schema_evolved` 再补跑失败小时（与第 7 节对齐）

### T1 Schema JSON 入仓窗

- [ ] `cdc_schema_ingestion`：在「仅扫 bizhour 与 +1」之外，增加可配置回看（例如 `SCHEMA_INGEST_LOOKAHEAD_HOURS`，默认 ≥ 快照可接受上限），或对 `schema_changes/{topic}/` 按对象 `LastModified` 扫尚未 ingest 的 JSON（仍按 `event_id` 幂等）
- [ ] 文档：回看上限与 `binlog_expire_logs_seconds`、最大 blocking 时长一起写进运维约定

### T2 落地闸门增加 schema 前置

- [x] `cdc_landing_readiness` / cdc-manager readiness：**init 轮次进行中或 Source lag 未回落** 时 `all_landing_ready=0`（`snapshot_in_progress` / `init_rounds`；不新锁存、已落地小时不回收；追平前不要因「旧小时文件已齐」或 `lag=0` 空表豁免放行）
- [ ] 增加 schema 闸：本库本小时将加载的表，若 Parquet/`DESC FILES` 出现 ODS 没有的字段，或 `mysql_schema_history` 仍有相关 `schema_evolved=0` 的 CREATE/ALTER，则阻断 ODS
- [ ] 闸门失败信息写清：`schema_behind_parquet` vs `snapshot_in_progress` vs Kafka lag，避免和「文件未刷完」混告

### T3 ODS 漏列可诊断、可补跑

- [ ] `cdc_ods_load`：把「Parquet 有、ODS/registry 没有」从泛化 `FILES` 错误中区分出来，写入 `cdc_load_record`（如 `notes=schema_mismatch`）
- [ ] evolve 成功后：按 instance/schema 列出 `schema_mismatch` 且尚未成功 OVERWRITE 的 `biz_hour_key`，作为补跑清单（API 或任务日志均可）
- [ ] 补跑顺序：失败小时升序；每小时仍 `ingestion → evolve → landing → ods`（与入仓实践 4.6 一致）

### T4 测试

- [ ] 短 blocking（&lt;1h）+ 暂停期间 ADD COLUMN：同周期或 +1 小时 evolve 后 ODS 含新列
- [ ] 长 blocking（跨 ≥2h）+ 暂停期间 ADD COLUMN：未落地前应闸门挡住或记下 schema_mismatch；T1+T2 落地后应先 evolve 再放行，漏列小时补跑后该 `hr=` 有新列
- [ ] 新表 blocking：快照 CREATE JSON 入仓后 evolve CREATE ODS，再加载 `op=r`；JSON 晚到时不得在无表时当成功
- [ ] incremental snapshot：streaming 不中断，上述跨小时 schema 闸不应误伤

---

## 7. 落地前人工 SOP

**手工 blocking 备选路径**（控制面已不发 signal，仅在明确选择 blocking 时按下列顺序）：

1. **选型**：预估快照耗时。超过约 1 小时（或业务不能接受整库增量停）→ **不要 blocking**，走控制面 init 轮次，或用 incremental / `initial_only` 双 Connector（《全量初始化 & 校正方案》第 7 / 8 节）。
2. **手工发 blocking 后**：盯 Source 日志 `Blocking snapshot … finished` 与 `MilliSecondsBehindSource` 回落；未完成前不要当该库小时已闭合。
3. **确认 schema**：OSS `schema_changes/…` 有对应 JSON；`mysql_schema_history` 已 ingest；目标表 `schema_evolved=1`；`DESC` ODS 含新列（新表则 ODS 已 CREATE）。
4. **补跑**：对 ODS 失败、漏列或未跑的 `${bizdate}${bizhour}`，按小时升序重跑 `ingestion → evolve → landing → ods`（小时 PARTITION OVERWRITE）。
5. **不要**为躲失败把 `continue_on_table_error` 打开后当成功；缺的是该小时数据，不是「先将就旧 schema」。

---

## 8. 关联

| 文档 / 代码 | 关系 |
| --- | --- |
| 入仓实践 4.0.1 / 5.3.3 | JSON 与 Parquet `hr=` 差 1 小时的既有缓解；本文覆盖 **差 N 小时** |
| 全量初始化第 9 节 | 手工 blocking：暂停 streaming、lag、适用小中型表；本文补 **DDL 旁路与 FILES 超集** |
| 表分区就绪方案 3.1.3 | `snapshot_in_progress` / `init_rounds`（init 轮次驱动）；本文要求追平后仍要 schema 闸（T2） |
| [`cdc_schema_ingestion_template.py`](../templates/dataphin/cdc_schema_ingestion/cdc_schema_ingestion_template.py) | T1 扫描窗 |
| [`cdc_schema_evolve_template.py`](../templates/dataphin/cdc_schema_evolve/cdc_schema_evolve_template.py) | 超集演进；不在此改语义 |
| [`cdc_ods_load_template.py`](../templates/dataphin/cdc_ods_load/cdc_ods_load_template.py) | T3 `schema_mismatch` |
| [`cdc-manager/app/services/init_connector.py`](../cdc-manager/app/services/init_connector.py) | init 轮次（控制面默认全量路径，替代 blocking） |
| [`cdc-manager/app/services/catalog.py`](../cdc-manager/app/services/catalog.py) | 加表入队 init 轮次 |

**官方**

- [Debezium Blocking Snapshots](https://debezium.io/documentation/reference/stable/connectors/mysql.html#mysql-blocking-snapshots)
- [Debezium MySQL `include.schema.changes`](https://debezium.io/documentation/reference/stable/connectors/mysql.html#mysql-property-include-schema-changes)
