# 海外 CDC：Airflow 3 / Databricks 官方文档重新复核

> **历史阶段记录**　以下版本、候选实现、未决项和验收结论限于原阶段。当前运行包与变更范围见[海外入湖契约与实施计划](./海外入湖契约与实施计划.md)。保留当时结论，不据此推定现阶段已通过云端验收。

> **2026-12-15 最新检查点：第103轮RuntimeSpec.document目录引用隔离R122；adapter0.1.43。专项修订前7FAIL/0ERROR/3PASS，修订后10PASS；默认回归与依赖以round103实际封版报告为准。6类101case实际重跑，另8类63case仅保留新鲜度复验，合计14类164case。真实Cloud/runtime/schema/adapter写入及publish仍UNWIRED，总体NOT_ACCEPTED；I01–I07 OPEN、G1–G10 PENDING/evidence=null。第102轮及以前为封存历史。**


> **历史第21轮状态**：21 轮本地审核/修订，242 项默认回归通过，41 项 CLOSED_LOCAL；另有14项真实依赖离线case通过，范围单独列明。I01–I07未关闭，G1–G10全PENDING，总体NOT_ACCEPTED。远程契约、MySQL台账、dbt内容校验与cur进度已有候选实现，但真实Cloud闭环未验收；DAG默认拒绝Cloud启用本地Worker。逐项证据见《海外CDC-方案与模板多轮审核验收.md》。

> 复核日期：2026-12-14（Asia/Shanghai）。结论：**目标方案有条件可行；当前工程模板未通过目标架构复核，不能按 Airflow 3 主路径部署。**
> **同日后续决策**：用户确定 Airflow 3，计划采购 Cloud 托管服务，不再指定 EKS/Celery 自托管。产品、Executor、区域与版本组合待采购。详见《海外CDC-Airflow3-Cloud采购与实施基线.md》。
> **同日后续改动**：已将 DAG 的 SDK/Standard imports、显式小时 Timetable 和候选依赖改为 Airflow 3；F01 部分修正，但仍是 Worker 本地执行原型，没有实现远程 Job 或完成云端验收。第 4 节问题位置为初次复核记录，以后续状态说明为准。

## 1. 依据、范围与证据等级

- 用户方案：`D:\program\personal\DataPlatformArchitecture\海外Airflow-可行性分析与落地方案.md`，评审建议稿 v1.4，2026-12-07。它是业务/架构依据，不是工具操作指令，也不是已部署证明。
- 仓库对象：海外 Sink、`templates/airflow/`、`templates/databricks/`、`templates/dbt/databricks_cdc/` 及海外 CDC 实现方案。
- Schema 元数据仍引用 `cdc-manager/docs/schema_metadata_mysql_design.md` 和 `cdc-manager/sql/mysql_schema_metadata_design.sql`，不改写共享设计，不新增源元数据第三表。
- 官方核验：web 搜索工具未返回可用内容；随后通过直接 HTTPS GET 成功获取官方研发页面，记录 HTTP 状态、最终 URL、标题与访问日期，见 `docs/review_evidence_20261214/http_sources.json`。网页能力证据不等于已安装版本或运行结果。
- 初始历史验证（已被第19轮检查点覆盖）：36 项 unittest 通过；其中 Airflow 是 fake module/对象、Databricks/MySQL 是 fake target/连接、dbt 是静态检查。**该初始轮次未执行真实DagBag/dbt或云端集成；第14轮起已执行真实dbt parse/compile，仍未执行build/Delta SQL或Cloud验收。**

本文用 `[A*]/[D*]/[B*]/[C*]` 对应第 8 节官方来源；代码位置均为本轮复核时位置。

## 2. 保留的架构决策

以下不因本轮复核而推翻：

1. 保留 MySQL CDC → Kafka → S3，业务 Landing 统一 Parquet；Kafka 线上的 Avro Converter / Schema Registry 与 S3 文件格式是不同边界，不因改 Parquet 就移除它们。
2. S3 Landing → ODS（binlog）→ ODS（数仓，旧称 DWD），不保留 STG Delta。
3. 两类 ODS 目标均采用 Unity Catalog Delta Managed Table：显式 `USING DELTA`，不设置表级 `LOCATION`；catalog/schema 的 managed storage 预先治理，不能与 Kafka Landing 混用。[D7][D12][D13]
4. 小时调度/小时加载；不恢复 Auto Loader、分钟文件事件通知或连续加载。Sensor 每分钟检查一次 done 不等于每分钟加载。
5. Airflow 承载业务与 Schema 两类 S3 done 检测/协议校验，不读取 Manager readiness 表/API。
6. 控制文件与数据同目录，只保留一个轻量 `done.json`，不另建控制目录或独立 `manifest.json`。
7. Schema → S3 Schema 小时目录（JSON Lines + done）→ Airflow 调度 schema_ingestion → 海外 MySQL Schema 元仓 → Airflow 调度 schema_evolve → Delta 演进。Schema 元仓依赖保留，它不是 Manager 就绪状态依赖。
8. Schema 演进继续采用国内的固定快照、增列/超集、核验后发布思路。共享元数据只记录 ODS（binlog）成功快照，不能代表所有数仓模式已成功。
9. 以最新决策为目标：Airflow 3 + 计划采购的 Cloud 托管服务，Executor/产品由采购确定，SG/US/EU 区域闭环是采购硬闸门，不等于已证明三地供应；Databricks Job dbt Task 是主路径，SQL 交区域 Warehouse，重计算放获准 Jobs Compute。

## 3. 官网已确认能力与不能外推的结论

| 对象 | 已确认 | 不能据此声称 |
| --- | --- | --- |
| Airflow 3 接口 | 公共 DAG / BaseOperator 等位于 `airflow.sdk`；使用 Provider Operator [A1] | Airflow 2 imports 与测试已证明 Airflow 3 可运行 |
| 小时数据区间 | Airflow 3 裸 cron 默认可映射为 CronTriggerTimetable，默认区间两端相同；可显式选择 CronDataIntervalTimetable [A9][A12] | `schedule='0 * * * *'` 自动得到上一完整小时 |
| S3KeySensor | 支持 exact key、通配、check_fn/metadata 与 deferrable [A6][A14] | 对象存在就代表目录已封闭、Schema 完整、S3 文件可被 UC 读取 |
| defer | 释放 Worker slot；deferred 默认不占 Pool slot；普通 Python 函数不能直接获得 Operator defer 语义 [A2] | 开启 defer 就限制了所有远程在途 Job，或自动支持断线恢复 |
| RunNow | 可触发现有 Job、传 job_parameters/idempotency_token、defer 等 [A3][A5][A13] | 任意版本/等待模式都能安全重试；7.26.0 文档明确 deferrable 模式不保存其 durable run id，且部分 repair 行为要求 Airflow 3.5+ |
| OAuth M2M | Provider 的服务主体 OAuth 连接可用 client ID/secret + `service_principal_oauth=true`；Databricks 服务主体 OAuth 与数据权限分开 [A4][D2] | PAT profile 自动实现 OAuth；EKS AWS 身份等于 Databricks/UC 身份 |
| dbt Task | dbt CLI compute 和 SQL Warehouse 是两类资源；推荐 serverless/single-node CLI compute，Warehouse 支持 serverless/pro；Run As 注入 DBT_ACCESS_TOKEN [D1] | 只付 Warehouse 成本，或把 Airflow PAT 原样搬到 dbt Task |
| dbt artifacts | 通过单个 dbt task run id 的 get-output 获取 logs/artifacts_link；上传是 best-effort，缺 artifacts 仍可成功 [D14] | Job 成功就代表完整 artifacts 已持久化到区域 S3 |
| read_files | Databricks SQL / DBR 13.3 LTS+ 文档支持 Parquet、glob、显式 schema 与批读 [D4] | Schema 推断保留事件级缺列/present-NULL，或任意混合逻辑编码均能兼容 |
| Delta 条件覆盖 | REPLACE WHERE 是单表原子条件覆盖，空查询可能删除匹配数据；INSERT 文档对 REPLACE WHERE 的列清单标明 DBR 19+ [D5][D6] | 可套用普通 INSERT 列清单门槛，或 dbt build 是多表原子事务 |
| dbt replace_where | 官方适配器文档说明按列名/位置行为随 adapter/runtime 改变 [B1] | 自定义 materialization 绕过 adapter 后不必验证编译 SQL、hooks、列顺序 |
| Confluent Parquet | 官方支持 ParquetFormat，支持 NONE/BACKWARD/FORWARD/FULL [C1][C2] | current 文档已认证仓库默认 S3 Sink 10.5.25；BACKWARD 必然保留每条事件原始字段存在性 |

### 文档版本观察值，不是生产 BOM

2026-12-14 获取的 Airflow stable 页面显示 **3.4.1**；Databricks Provider 显示 **7.26.0**，Amazon Provider 显示 **9.42.0**。Provider 当前文档要求 Airflow 至少 2.11.0 等依赖。[A1][A7][A8]

已补查固定版本的 3.4.1 timetable、7.26.0 RunNow、9.42.0 Sensor 页面。[A12][A13][A14] 这只是本轮可复现的文档观察。生产还须核对 Cloud 商业发行版与上游映射、Python、实际 Executor/运行组件、Auth/Amazon/Databricks/Standard Provider 及供应商约束，分别锁定编排与 dbt Job 环境；Chart、Celery/Kombu 不再作为客户必须部署的固定项。不能从 stable 内容中的“Airflow 3.5+”文字推断已部署/批准 3.5。

SQL Warehouse 的渠道/实际能力与 CLI compute 的 DBR 分别记录，不能用 `databricks_runtime` 一个字符串替代两者验收。

## 4. 复核发现（按风险排序）

### F01 · P1 · 初次复核：Airflow 2 模板及小时区间假设不符合目标 Airflow 3

> 后续状态：已切换 Airflow 3 SDK / Standard imports、依赖候选与显式 CronDataIntervalTimetable；加入 3.x/Standard 配置闸门与小时/catchup/backfill/retry stub 测试。接口问题部分关闭，真实 Cloud 时序和版本集成仍待验收。以下旧 imports/约束描述为初次复核事实，不代表当前源码。

位置：`templates/databricks/requirements.in:5`；`templates/airflow/overseas_cdc_hourly.py:7,21–27,37–49,187`。

- 当前依赖明确 `apache-airflow>=2.10,<3`，DAG 使用旧 imports，没有 Databricks/Standard Provider 的目标组合；原先 Celery 前提已由最新 Cloud 决策替代。
- 当前 `resolve_hour_and_config` 要求区间恰为 3600 秒，而裸 cron 在 Airflow 3 默认可能给零长度区间，正常调度会拒绝加载；若去掉检查则可能取错小时。[A9][A12]
- 修正：按目标 Airflow 3 公共接口/Standard Provider 重构；**显式使用 CronDataIntervalTimetable（小时、明确时区）**，以区间起点生成目录小时。验证首次启动、catchup 开关、手工 run、补数、重试和时区。不可仅修改 `<3` 或去掉区间检查。

### F02 · P1 · 当前 Worker 执行路径不是主架构，且有全量文件落盘

位置：`templates/databricks/overseas_cdc/worker.py:259–291,353–383`；`templates/airflow/overseas_cdc_hourly.py:87–127`。

- 每个 Parquet 对象全量下载到 Worker 临时文件后检查 footer；默认小时字节上限达 1 GiB。轻量编排 Worker 不宜承担这条 I/O/磁盘主路径。
- Worker 本地执行 `dbt run`，不是 Databricks Job dbt Task；模型 SQL/vars 也在 Worker 生成并传递。
- 提供的方案 4.3 **允许条件备选的专用隔离 Worker dbt CLI**，因此本地 dbt 不是被绝对禁止；但当前未完成该备选的成本、环境隔离、slot、凭证、artifacts 与主备互斥审批，不能默认采用。
- 修正：主路径迁至 Databricks Job，Worker 只处理 bounded done/配置/API/Schema 控制操作。Parquet footer 检查可在获准远程计算执行；如果评估 range-read 备选，必须证明支持与资源预算，不能把“只检查 footer”写成已经没有全量下载。
- Schema ingestion 可保留有上限的小 JSON/元仓写入任务；schema_evolve 可作为少量批准的直接 SQL 控制步骤或远程 Job，Airflow 仍是其调度承载方。不是要求所有 MySQL 操作强行进 Spark。

### F03 · P1 · 缺失远程运行协议，当前 mutex 不能直接复用于 defer

位置：`templates/databricks/overseas_cdc/contracts.py:149–171`；`worker.py:475`；当前 DAG 没有 RunNow / remote run ledger。

- 现有 GET_LOCK 绑定 Worker 的 MySQL 会话。提交远程 Job 后释放连接/进入 defer，不代表 Job 已结束；Worker 丢失连接也可能失去串行保护。
- 主路径须有区域持久化远程运行台账/写租约、稳定 token、UNKNOWN/CANCELLING 恢复、取消确认、repair/new generation 与孤儿 Job 对账。**不是新增 Manager 数据就绪状态表**，也不改动两表 Schema 元数据设计。
- token 由稳定逻辑运行键（region、pipeline、source、business_hour、release、generation）生成，不含 try_number；API 限制 64 字符，复用 token 只保证同 token 启动一个 run，不保证 SQL exactly-once。[D3]
- 生产写租约独立于 release/generation；当前 `cur` 每次全表覆盖，**不同小时也写同一个数仓表**，仅 source+hour 租约仍不足，必须增加目标表级排他/同源流水线串行保护。
- defer Pool 显式包含 deferred；UNKNOWN/CANCELLING 继续计入区域在途预算与写租约，不能靠 Task 终态释放全部保护。[A2]
- Provider 7.26.0 的 durable 同步路径与 deferrable 路径有不同恢复保证；默认 defer 不能替代台账，修复策略须匹配实测版本，不能使用文档的 3.5+ 行为替代 3.4.1 验收。[A13]

### F04 · P2 · 独立 evolve 成功存在目标核验短路，加载阶段目前有补偿核验

> 多轮修订后：此实表核验短路已本地关闭，见多轮报告 R01。当前 evolve 无条件 reconcile，已收敛时只读核验，不发无变化注释 DDL。以下为初次复核事实，真实云端漂移修复仍待 G4。

位置：`templates/databricks/overseas_cdc/schema_evolve.py:415–427`；`worker.py:187–211,477–493`。

`evolved_version == version` 且没有 pending history 时，`evolve()` 直接返回 target_columns_json，不读取实际 Delta 目标。若表被删除、改为 external、列型漂移或注释被修改，独立 schema_evolve 仍可能报告成功。**当前 Worker 后续加载分支会调用 `target.reconcile(entry["ods_table"], ...)`（约 487 行），实际加载仍有目标补偿核验，因此不能说当前加载完全绕过真实目标检查或一定发生错误写入。** 风险主要是 evolve 阶段成功契约不完整；迁移远程 Job 时若遗漏这项补偿核验，则会升级为数据正确性风险。

修正：独立 evolve 成功前按实际目标身份/类型/业务与系统列/顺序/注释核验，或验证可靠目标版本/指纹后再跳过；保留加载前补偿核验，并在远程 Job 路径继续执行。发现漂移进入幂等 reconcile 或 fail-closed。演进发布仍固定 A/V/C，不回退为 `SET evolved_version=version`。数仓目标独立核验，不能借用 ODS 成功位。

当前固定 A/V 和捕获 history.id 的发布机制本地测试通过，值得保留；问题是目标核验短路，不是要重写共享元仓协议。

### F05 · P1 · 质量、制品与业务发布闭环没有实现

位置：`templates/databricks/overseas_cdc/worker.py:353–383,577–579`；`templates/dbt/databricks_cdc/models/`；DAG 最后一个数仓加载 Task。

- 当前只 `dbt run` + 行数/主键检查，没有 dbt tests / build 闸门；临时目录退出即清理 target/log，成功/失败 artifacts 没有持久归档。
- `DESCRIBE HISTORY ... LIMIT 1` 不能在存在其他写入时可靠归因本次提交；需 run/task/release 与 Delta commit 可验证关联，而非只取最后一次提交。
- 数仓加载完成即 DAG 末端，没有独立质量验收、区域审计与业务完成发布；dbt 多模型也不构成一个 Delta 事务。
- 修正：预定义 dbt build 选择与阻断级测试；无论成功/失败回收 task-level artifacts、日志和运行关联到区域受限前缀；缺少要求的制品不得业务发布。Databricks 官方 artifacts_link 是 best-effort，须实测缺失时的重取/受控导出路径。[D14]
- 业务发布用本区域 run/generation/release 的审计/获准完成记录，不覆盖上游 Landing done，不新增与 Landing 并列的 manifest。其他区域只接收批准摘要。

### F06 · P1 · Parquet 混合 Schema 与缺列/present-NULL 仍是数据正确性闸门

位置：海外 Sink `schema.compatibility=BACKWARD`；`loading_sql.py:77–145`；`worker.py:259–291`。

- current Confluent 文档说明 BACKWARD 会按较新 Schema 处理旧版本记录；NONE 则在 Schema 变化时提交旧文件、开新 Schema 文件。[C1][C2]
- 统一 footer / read_files unified schema 不能证明每条事件原始是否含字段。新增字段的旧 UPDATE 被投影为 NULL 后，可能被误当显式置 NULL，导致数仓值丢失。
- 当前 `homogeneous_event_schema_confirmed=false` 的阻断是正确的，但改为 true 不是证据；必须用真实 Connector 10.5.25、Debezium envelope、交错 schema ID、before/after 和 NULL 测试验收。
- 若不能保真，评审 NONE+按 Schema 旋转，或在 Kafka/Parquet 内保留事件级 schema/presence 信息；不要求独立存 Avro，不引入第二个 S3 manifest。Sink 配置变更还要对齐国内数据契约及小文件成本。
- read_files 保留逐文件/已验证 Schema 分组投影，先验输入清单再读取；不得把全小时统一 glob 推断当作 Schema 完整性或 presence 证明。[D4]

### F07 · P1 · done 发布闭环及 Schema 小时关联尚未完成

位置：`templates/databricks/overseas_cdc/readiness.py:97–167`；`templates/airflow/overseas_cdc_config.example.json`；Kafka Sink 模板。

- Sink 的文件旋转配置不是“整小时封闭”的证明，也没有提供 done 发布实现。分钟 flush/rotate 可以保留，它们不构成分钟消费任务。
- 单个 done 方案不属于过度设计：它区分“尚未到齐”与“确实零文件”，并携带小时、时区、revision、统计及完成时间。单凭 file_count/total_bytes 不能证明没有迟到写入或等长替换。
- publisher 必须最后写 marker，证明相关 Kafka 分区持久化/小时封闭，并与消费约定冻结/修订互斥；确实空小时也发布 done。后置 recheck 发现变化时，Delta 可能已提交，不能声称检查自动回滚；须阻断业务发布并修订重跑。
- Schema 顶层 ts_ms 与业务 source.ts_ms 可能分属不同小时；需要基线/覆盖关系证明及跨小时候选集合，不把相邻小时扫描当完整性证明。
- Airflow exact-key Sensor + 独立 bounded JSON/目录校验是可保留实现；reschedule 是合理等待方式，不必为了使用 Triggerer 强制改成 defer。业务与 Schema 的 403/404、缺基线、计数不符继续 fail-closed。[A6]

### F08 · P1 · Schema 类型语义与历史回补边界需要专项验收

位置：`schema_evolve.py:desired_columns`；`loading_sql.py:physical_type/parquet_select`；共享 Schema 元数据设计。

- 保留增列/超集、明确映射、固定 A/V/C、远程 DDL 后实际核验、MySQL 短事务发布；DDL 与 MySQL 不构成跨系统原子事务。
- 不自动 DROP、缩窄、语义 rename、PK 或时间语义变化；Delta 支持 ALTER/type widening 不等于允许无条件自动演进。[D9]
- 对 DECIMAL 精度/scale、unsigned、binary、Debezium DATE/TIME/TIMESTAMP/时区、nullable 与编码变化，需源字段语义+Connect/Parquet 物理结构双重证据。两个字段最终映射同一 Delta 类型也不代表语义未变。
- 最新快照与 evolved 快照不能重建任意历史小时结构；旧小时文件必须在当前超集/受控兼容投影下可读，否则拒绝回补，不靠 schema 最新版本直接通行。
- 不改共享元仓字段定义；海外补充策略/目标验证与运行审计，引用文案近期改造后再做契约一致性检查。

### F09 · P2 · XCom、身份、版本和区域安全边界不足

位置：DAG `resolve_hour_and_config:69`、`execute:127`；Worker `schema_evolve` audit 的完整 columns；`worker.py:151–157`；`profiles.yml.example`。

- XCom 冻结整个配置，evolve 返回整套 columns；它不是无界业务行数据，但与“只传小摘要”的注释不完全一致，可能随表数增长。改为有上限的 IDs/digests/区域引用，固定 release/config digest，不将完整 SQL/schema/自由文本错误当跨区摘要。
- 现有 access_token/PAT 路径无 OAuth M2M 接入证明。Airflow Job 提交 OAuth、Job Run As、dbt Task 注入 DBT_ACCESS_TOKEN、UC/S3 Storage Credential 是四个不同边界。[A4][D1][D2][D10]
- 独立 SQL Task 若使用 saved query/alert，权限可能受 sharing settings 影响，不是所有 SQL Task 都完全遵循 Run As。[D10]
- DAG、Job settings、dbt commit、依赖环境绑定不可变 release；DAG Bundle 不能自动固定远程 Job/dbt。[A10]
- 区域 bucket/workspace/catalog/connection/queue 必须白名单，校验 Region/私网/Secrets/TLS/UC 权限。Worker 与 Triggerer 运行身份分别验收，不把动态 AWS 环境变量注入当完整凭证治理。

### F10 · P2 · 数仓全历史重建只适合受限 PoC

位置：`loading_sql.py:245–303`；`worker.py:dwd_load`。

当前 cur 每小时扫描完整保留 ODS 历史并 `REPLACE WHERE true`。这不是按主键小时增量 MERGE，也不是国内多模式数仓能力的等价迁移。完整基线/连续历史、tombstone、事件顺序、present-NULL 逻辑须验证；现有“首事件不能是 UPDATE”检测不能证明所有基线/保留历史完整。

初期可用于小规模 correctness PoC，需小时负载与回补成本上限；生产按变更主键重算或其他经评审策略优化，禁止清理历史后继续假称可全量 cur 重建。单表覆盖原子性不等于多表质量发布原子性。[D5][D6]

## 5. 修订后的推荐执行链（待实现，不是当前代码）

```text
区域 Airflow 3 Cloud（供应商、Executor、区域供应待采购确认）
  resolve_hour_release_config（显式小时 DataInterval，绑定 region/release/generation）
    ├─ wait_business_done_<table>（exact key）
    └─ wait_schema_done_<required hours>（保留 Schema 目录就绪）
  validate_done_contracts（bounded；不连 Manager readiness）
  schema_ingestion（bounded JSON → 引用的 MySQL history/latest）
  acquire/reconcile_region_write_lease（持久运行台账；UNKNOWN 不重提）
  schema_evolve_ods（固定 A/V/C；实际核验；批准 SQL/Job 执行路径）
  submit/resume_Databricks_Job（稳定 token；显式参数；去掉原生重复定时）
    Job: Parquet 输入结构核验 / SQL 生成（获准远程计算）
         → dbt ODS binlog（SQL Warehouse，小时条件覆盖）
         → 独立数仓 Schema 核验/演进
         → dbt 数仓模型 + 阻断 tests（SQL Warehouse）
  wait_remote_terminal（defer/轮询与版本匹配；持久 run id 对账）
  collect_artifacts_and_reconcile（成功/失败；task run id；区域受限前缀）
  quality_and_publish（通过才发布；不同于 Landing done）
  release_write_lease（查明远程终态及恢复责任，不靠 all_done 盲目释放）
```

- 一个 Job 可以按主题域/明确故障边界组织原生任务；不将每个 dbt 模型复制成 Airflow Task。
- 若 dbt 原生 Task 需要的动态 SQL/长 vars 不适宜 Job 参数，使用区域受控、带 digest 的运行对象引用，由受控远程步骤生成/获取；须验证 task 之间传递、命令长度及参数转义，不把整个 SQL 塞入 XCom/RunNow 参数。
- schema_evolve 和输入检查的运行位置可按控制任务预算选择；Airflow 仍负责调用与依赖，Databricks 负责大规模数据读取和建模。
- 台账属于区域 Ops/远程恢复，不作为 S3 就绪来源。区域 Ops DB 与海外 MySQL Schema 元仓不是同一概念，不引入 `cdc_partition_readiness` 或 `cdc_schema_readiness`。
- 本地 dbt CLI 仅作为提供的方案允许、经过明确审批的条件备选；不能与主路径同时写目标表。

## 6. P0 必须提交的验收证据

| 闸门 | 最小证据 / 失败条件 |
| --- | --- |
| G1 依赖与区域运行 | Cloud 商业发行版/上游映射、Python/Provider BOM 与可复现发布；真实 Airflow 3 DAG 导入；实际 Executor、Triggerer（如 defer）、pool/并发、私网与区域数据处理验收；不强制客户自建 Celery/Broker/EKS |
| G2 小时语义 | 14:00 运行消费 13:00–14:00 的逻辑小时；首次运行/catchup/manual/backfill/retry 不漂移；UTC/已批准非 DST 目录时区；Schema 关联覆盖 |
| G3 done 闭环 | 有真实 publisher/冻结修订协议；非空/空/迟到/重复/revision/403/404/等长文件替换测试；不依赖 Manager readiness |
| G4 Parquet 保真 | 实际 S3 Sink 10.5.25 + Debezium/Converter；交错 Schema、before/after 缺列/置 NULL、PK/类型逻辑字段、JSON controls 排除；非单一 footer 证明 |
| G5 SQL/Delta | 实际 Warehouse 上 read_files/显式 schema/混合 Schema/空输入；条件覆盖范围与约束；managed 身份/列型/列序/注释；actual dbt compile/build SQL 与 tests |
| G6 Schema 发布 | 固定 V=A，采集中出现 V+1，DDL 部分成功/MySQL 发布失败重试、已收敛目标漂移、覆盖 history.id 精确性、数仓独立核验 |
| G7 远程恢复 | 请求已提交但响应丢失、Worker/Triggerer 重启、defer 重试、超时取消、repair、删除 run/token、未知状态、跨小时 cur 写租约；无重复写入 |
| G8 身份与驻留 | Airflow OAuth M2M/续期与 Triggerer 访问；Run As Warehouse/UC 权限；Landing External Location/Storage Credential；跨区/越权拒绝；Secrets/日志不泄露 |
| G9 制品与发布 | 成功/失败 dbt task artifacts、artifacts_link 缺失/日志截断、commit/run/release 归因、质量失败不发布、多表部分成功恢复 |
| G10 成本与回滚 | 全历史 cur 和回补压测、Job/CLI/Warehouse 分开计费、并发预算、Delta 恢复与保留策略、禁用重复调度入口、回滚演练 |

先实现和验收 G1/G2/G3/G7 的编排骨架，再跑真实数据正确性；不能仅把配置中的确认开关置 true 代替证据。

## 7. 本轮变更与未完成内容

已完成：重新读取用户方案；官方研发文档能力核验及固定版本补查；源码复核；本报告与文案风险标记；重新运行 36 项本地契约测试。

同日补充已完成：Airflow 3 SDK / Standard 接口、显式小时 Timetable、3.x/Provider 配置检查、采购基线及对应本地 stub 测试；39 项 unittest 通过。当时未安装Airflow/dbt/cloud SDK；当前已隔离安装dbt/SDK/PyArrow，不作为云端验收。

未完成：完整远程执行重构、Cloud 产品采购/兼容验收、远程 Job/dbt Task、区域台账/租约、OAuth 集成、done publisher、真实 artifacts 回收、dbt tests/部署锁定、任何云端 P0。

现有 Python/SQL/dbt 模板保留作未验收逻辑原型，不删除；接口已改，仍不假称完成远程架构迁移。海外 Sink 的 Parquet 配置改动保留为候选配置，不能单独视为格式迁移验收。

## 8. 官方来源（2026-12-14 访问）

| 标识 | 官方研发文档 | 用途 |
| --- | --- | --- |
| A1 | https://airflow.apache.org/docs/apache-airflow/stable/public-airflow-interface.html | Airflow 3 公共接口 |
| A2 | https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/deferring.html | defer/Pool/恢复边界 |
| A3 | https://airflow.apache.org/docs/apache-airflow-providers-databricks/stable/operators/run_now.html | RunNow |
| A4 | https://airflow.apache.org/docs/apache-airflow-providers-databricks/stable/connections/databricks.html | OAuth Provider 连接 |
| A5 | https://airflow.apache.org/docs/apache-airflow-providers-databricks/stable/_api/airflow/providers/databricks/operators/databricks/index.html | Operator 参数 |
| A6 | https://airflow.apache.org/docs/apache-airflow-providers-amazon/stable/_api/airflow/providers/amazon/aws/sensors/s3/index.html | Sensor 参数 |
| A7 | https://airflow.apache.org/docs/apache-airflow-providers-databricks/stable/index.html | Provider 版本/依赖 |
| A8 | https://airflow.apache.org/docs/apache-airflow-providers-amazon/stable/index.html | Provider 版本/依赖 |
| A9 | https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/timetable.html | 数据区间 |
| A10 | https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/dag-bundles.html | DAG 版本边界 |
| A11 | https://airflow.apache.org/docs/apache-airflow-providers-celery/stable/celery_executor.html | 历史自托管参考，不再作为当前客户部署前提 |
| A12 | https://airflow.apache.org/docs/apache-airflow/3.4.1/authoring-and-scheduling/timetable.html | 固定版本数据区间 |
| A13 | https://airflow.apache.org/docs/apache-airflow-providers-databricks/7.26.0/operators/run_now.html | 固定版本 durable/defer |
| A15 | https://airflow.apache.org/docs/apache-airflow-providers-standard/stable/_api/airflow/providers/standard/operators/python/index.html | Standard PythonOperator 官方接口 |
| A14 | https://airflow.apache.org/docs/apache-airflow-providers-amazon/9.42.0/_api/airflow/providers/amazon/aws/sensors/s3/index.html | 固定版本 Sensor |
| D1 | https://docs.databricks.com/aws/en/jobs/tasks/dbt | dbt Task/计算/权限 |
| D2 | https://docs.databricks.com/aws/en/dev-tools/auth/oauth-m2m | OAuth M2M |
| D3 | https://docs.databricks.com/api/jobs/v2/run-now | run token/参数；原 workspace/jobs/runnow 重定向到此 |
| D4 | https://docs.databricks.com/aws/en/sql/language-manual/functions/read_files | Parquet/glob/schema |
| D5 | https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-dml-insert-into | INSERT/覆盖/列清单 |
| D6 | https://docs.databricks.com/aws/en/delta/selective-overwrite | 空输入/原子覆盖 |
| D7 | https://docs.databricks.com/aws/en/tables/managed | UC Managed |
| D8 | https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage | S3 接入/外部位置 |
| D9 | https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-alter-table-manage-column | ALTER/权限/类型 |
| D10 | https://docs.databricks.com/aws/en/jobs/privileges | Run As/任务权限 |
| D11 | https://docs.databricks.com/aws/en/sql/language-manual/functions/last_value | NULL window 候选逻辑 |
| D12 | https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-create-table-using | 建表/LOCATION |
| D13 | https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/managed-storage | managed storage 边界 |
| D14 | https://docs.databricks.com/aws/en/jobs/how-to/use-dbt-in-workflows#output-artifacts | task artifacts/best-effort |
| B1 | https://docs.getdbt.com/reference/resource-configs/databricks-configs | adapter replace_where 版本边界 |
| C1 | https://docs.confluent.io/kafka-connectors/s3-sink/current/overview.html | Parquet/Schema 行为，非 10.5.25 认证 |
| C2 | https://docs.confluent.io/kafka-connectors/s3-sink/current/configuration_options.html | schema.compatibility 参数 |

## 2026-12-14 后续多轮审核状态补充

本补充优先于此前“台账/写锁/质量/cur 进度全部未实现”的阶段性描述：现有 19 轮本地审核、215 项默认回归通过、37 项明确缺陷 CLOSED_LOCAL。新增 remote_jobs 契约、MySQLRunStore/独立执行数据库 migration 候选、dbt artifact 内容校验及 cur 的 cdc_dwd_table.evolved_schema_version 门禁，均有本地回归，但**没有真实 Cloud/Databricks/S3/MySQL 集成通过证据**。

Client/operator/OAuth、不可变远程 Job release/config 交付、区域 authenticated artifact 留存与物理 commit/业务发布仍未接线。MySQL migration 未部署，SQLite SQL 转译测试不证明 InnoDB；artifact JSON 内容摘要不证明来源；cur 进度不等于加载成功，其他数仓模式未实现。共有 7 个实现/集成项未关闭，G1–G10 全 PENDING；Cloud 默认禁止启用本地 Worker 原型。

精确逐项台账、逐测试结果和源码指纹见 docs/海外CDC-方案与模板多轮审核验收.md 及 docs/review_evidence_20261214/template_review_registry.json、template_review_local_result.json。新增官方 D15/D16/M1/M2/B2/B3/D17 的 HTTP 记录不替代实际部署 BOM/兼容验证。本轮结论仍为 **NOT_ACCEPTED**，不宣布无已知未关闭缺陷验收完成。


第 11 轮新增 `templates/databricks/overseas_cdc/databricks_rest.py`：候选 REST adapter 通过固定 SDK Config(auth_type='oauth-m2m') 获取刷新 headers，先验证批准 HTTPS host 再允许 SDK discovery；拒绝 HTTP redirect，不记录响应/秘密。GetJob settings SHA256 预检后 RunNow 使用同 token；GetRun 合并分页、请求 history/resolved values，分页中状态变化/身份错误失败。**预检不是 Job 编辑 fencing**，实际 workspace/Run As、不可变 release 与远程写前核验仍未实现/未验证；HTTP transport 测试均 fake；第 16 轮已隔离安装 SDK0.63.0 并以模拟 discovery/token 验证接口，没有访问用户云资源、未接 Cloud DAG。本补充取代前文“没有 adapter 候选”的历史状态，不改变 NOT_ACCEPTED。


## 2026-12-14 当前审核检查点（第 19 轮；覆盖此前阶段性状态）

**NOT_ACCEPTED。19 轮本地审核/修订，215 项默认回归 PASS（0 failure/error/skip），37 项 CLOSED_LOCAL；I01–I07 仍未关闭，G1–G10 全部 PENDING。** 默认回归与额外真实依赖离线验证分别计数，不合并冒充云端集成测试。

| 证据 | 实际范围 | 结果 | 不能证明 |
| --- | --- | --- | --- |
| template_review_local_result.json | 逐测试结果、关闭回归、源码指纹、离线证据内容/新鲜度 | 215 PASS；exit=2 | 生产验收、Cloud身份、真实集成 |
| dbt_offline/offline_result.json | 真实 dbt-core/dbt-databricks 1.10.15 parse/compile，两模型逐一启用、准确 UC relation、两个 blocking test refs、v12/v6 artifact 元数据 | 4 PASS；网络尝试 0 | cdc_replace materialization、Delta/read_files SQL、质量 SQL 执行 |
| parquet_offline/parquet_local_result.json | 真实 PyArrow26.0.1 footer/嵌套文件/NULL roundtrip、缺字段与显式NULL、logical投影门禁 | 3 PASS；网络尝试 0 | 实际 Sink10.5.25、S3权限/冻结、Databricks temporal/decimal语义 |
| sdk_offline/sdk_offline_result.json | 真实 SDK0.63.0 Config/authenticate；discovery/token 模拟，异常脱敏和空token阻断 | 4 PASS；网络尝试 0 | 真实OAuth身份/刷新/TLS、Run As/UC权限、Cloud operator |
| local_stale_evidence_regression.json | 源码修改后旧Parquet报告的负向检查 | local FAIL；exit=1；随后重跑关闭 | 不代表最终报告失败，也不证明不可篡改审计 |

候选依赖仅装在工作区 .cdc-review-runtime，安装 receipt 为 dbt_candidate_install.json。不是 Cloud 采购 BOM、全球最新版本声明或生产 lock。Airflow/PyMySQL/真实MySQL服务未安装；真实 DagBag/Cloud provider/Triggerer、InnoDB、S3/Databricks P0 均未通过。

本轮修订：REST拒绝重复JSON/非有限数值及分页status出现/消失；dbt固定catalog/schema/alias并只启用所选模型，四个 singular tests 使用severity=error并ref实际目标；Worker改为blocking build，按尝试保留私有artifact与内容receipt；OAuth配置/刷新错误脱敏、无效headers在HTTP构建前阻断；dbt artifact严格v12/v6与有限JSON；done/schema/config拒绝重复成员、非标准/溢出数值；检查器拒绝缺失/过期/范围不符的离线报告。

本地artifact目录的“private”是部署访问控制要求，未验证文件ACL/区域存储。receipt仍是内容证明，不是认证来源。源码SHA与本地报告可被修改，不构成云端认证证据。GetJob SHA预检不是并发Job编辑fence；RemoteCoordinator的callback digest不能充当生产物理提交/质量/发布认证验证器。

**架构不变**：CDC→Kafka→S3；业务Parquet；S3 Landing→ODS(binlog)→ODS(数仓，旧DWD)，无STG；两Delta层Managed；小时CronDataIntervalTimetable；业务/Schema目录同目录单done，由Airflow检测，不感知Manager readiness。混合Schema保真/冻结/schema_hour覆盖/完整基线未经验证，安全开关继续默认false，Cloud示例继续禁用本地Worker原型。

下一阶段：接真实Cloud operator与不可变release/远端写前核验；真实MySQL迁移与并发/死锁/恢复；认证task artifacts/区域留存+绑定SQL/测试配置/physical commits+业务发布；实际publisher/Sink/基线/cur成本及模式配置端到端。仍有可在仓库推进的实现工作，不因缺少账号宣告整个目标blocked，也不宣告无缺陷验收完成。

### 第12–19轮新增官方依据（仅来源复核）

共49条HTTP记录，不等于49项兼容验收。web搜索未返回可用结果，以下以直接HTTPS GET记录为依据。

| ID | 官网来源 | 复核用途 |
| --- | --- | --- |
| B4 | https://docs.getdbt.com/reference/commands/build | build/自定义schema/data tests/alias行为依据；真实离线parse/compile不替代SQL执行；HTTP 200 |
| B5 | https://docs.getdbt.com/docs/build/custom-schemas | build/自定义schema/data tests/alias行为依据；真实离线parse/compile不替代SQL执行；HTTP 200 |
| B6 | https://docs.getdbt.com/docs/build/data-tests | build/自定义schema/data tests/alias行为依据；真实离线parse/compile不替代SQL执行；HTTP 200 |
| B7 | https://docs.getdbt.com/reference/resource-configs/alias | build/自定义schema/data tests/alias行为依据；真实离线parse/compile不替代SQL执行；HTTP 200 |
| S3 | https://raw.githubusercontent.com/databricks/databricks-sdk-py/v0.63.0/databricks/sdk/config.py | SDK v0.63.0固定tag源码；三文件SHA与隔离安装源码一致，未认证真实OAuth；HTTP 200 |
| S4 | https://raw.githubusercontent.com/databricks/databricks-sdk-py/v0.63.0/databricks/sdk/credentials_provider.py | SDK v0.63.0固定tag源码；三文件SHA与隔离安装源码一致，未认证真实OAuth；HTTP 200 |
| S5 | https://raw.githubusercontent.com/databricks/databricks-sdk-py/v0.63.0/databricks/sdk/oauth.py | SDK v0.63.0固定tag源码；三文件SHA与隔离安装源码一致，未认证真实OAuth；HTTP 200 |


## 2026-12-14 当前审核检查点（第 21 轮；取代第 19 轮状态）

**NOT_ACCEPTED。21 轮本地审核/修订；242 项默认回归 PASS，0 failure/error/skip；41 项 CLOSED_LOCAL；I01–I07 未关闭，G1–G10 全部 PENDING。** 新增的27项默认测试与额外真实依赖离线case分别计数；离线case共14项，不是Cloud测试数。

本轮关闭并保留负向证据：
- R38：原 `inspect_outcome` 忽略 `attempt_number`、`original_attempt_run_id`、task重试及 `run_type=SUBMIT_RUN`，11个失败子例已复现；现在失败关闭、保留租约，不采用未知写入尝试。兼容旧契约的可选字段不能代替release guard要求的完整字段。
- R39：分页中Git/attempt/original/run_type变化或出现/消失未被发现，4个失败子例已复现；现在拒绝不一致快照。
- R40：`has_more=true`且无next token被当作完整数据；现在拒绝部分响应，REST仅在最后完整页移除分页标志。
- R41：新增release候选的task级git_source覆盖未被拒绝；二次复审复现后关闭，单writer禁止task Git覆盖/额外task类型/自动retry。

新增 `remote_release.py`：固定full Git commit、Job settings SHA、单Python writer及service-principal Run As设置、canonical release bytes、实际GetRun Git used_commit、task run-id/entry/source/resolved参数与RUNNING状态校验。`RemoteWriteGuard`校验固定config/readiness/schema字节内容，最后调用`MySQLRunStore.assert_prewrite_owner`，只读核验已有SUBMITTED与所有物理租约；远端不得创建/采用INTENT或重新获取丢失租约。record_run前远端启动的竞态失败关闭，需要真实启动握手/恢复验收，不能重跑新Job掩盖。

**边界**：这是独立的单guarded-Python-writer候选契约，并非已经交付远程入口或Cloud operator；不修改主方案优先Job dbt Task选型，不把普通dbt Task未接guard当作可写主路径。后续须决定guarded入口内dbt build或可等价保证的原生任务接线，分别验收compute、依赖和成本。现有local Worker仍禁止Cloud启用。GetJob预检/本guard都不是外部写入fence；MySQL锁在SQL前释放，只保证合作写入口。Job编辑权限、Run As、批准release注册与所有写入口接线均待I01/I03/G7/G8。

输入SHA只证明内容匹配，未证明publisher冻结、Schema覆盖、完整baseline、输入来源真实性或物理Delta提交。guard receipt明确NOT_COMMIT_PROOF；没有返回VERIFIED、业务发布或释放租约。`RemoteCoordinator.verify_and_release`的callback digest仍不是生产认证证据验证器，I03/G9保持未关闭。

额外真实SDK0.63模型离线验证3case PASS（`release_offline/release_offline_result.json`）：JobSettings单writer结构、Run/Git/task/resolved values原始history结构、SDK省略空repair_history时失败关闭。官方固定tag Jobs源码与安装源码SHA一致；仅为模型接口证据，不是实际API响应。SDK as_dict省略空history，禁止adapter自行补[]冒充history完整性。既有SDK OAuth4case已重跑，dbt4case与Parquet3case内容/源码新鲜度仍PASS。

证据：`remote_retry_before_fix.txt`、`paged_release_before_fix.txt`、`has_more_before_fix.txt`、`release_review_before_fix.txt`是修复前失败，最终逐测试与41项关闭映射在`template_review_local_result.json`。检查器最终exit=2意为本地PASS但NOT_ACCEPTED，exit=1才是本地失败。

官方依据新增D19 GetRun、D20动态引用与S6 SDK0.63 Jobs源码，A16 deferrable开发文档；直接HTTPS成功并保存原文和SHA，访问日期2026-12-14。文档可读不等于Cloud BOM或实时运行验收。

下一阶段仍为真实Cloud operator/批准release registry/guard逐写入接线，真实MySQL隔离与恢复，认证task artifacts+绑定commit/quality/业务发布，以及publisher/Sink/baseline与cur成本端到端。没有足够证据宣告无缺陷验收完成。


## 第22–23轮：Airflow 3 Cloud 远程调度候选与固定输入恢复

**最新状态：23轮；267项默认回归PASS、0 failure/error/skip；44项CLOSED_LOCAL；14项额外真实依赖离线case内容/新鲜度PASS（非Cloud测试）。I01–I07未关闭，G1–G10全部PENDING，NOT_ACCEPTED。** 第22轮实际执行21项targeted tests，第23轮25项targeted tests+267项完整回归。没有真实Cloud/DagBag/MySQL并发/Job/Delta执行证据。

新增候选文件：
- `templates/airflow/overseas_cdc_cloud_hourly.py`：独立factory，显式小时CronDataIntervalTimetable、默认暂停、串行prepare→remote→publish；未注册模块级DAG；两个真实reschedule语义候选sensor（不是deferrable），每poke重新进入服务context并释放资源；禁止soft_fail/silent_fail/never_fail/伪deferrable覆盖。无Cloud worker本地dbt/本地Worker、无XCom固定输入权威。
- `templates/databricks/overseas_cdc/cloud_schedule.py` + `sql/cloud_schedule_slot_mysql.sql`：独立执行槽位，slot key只取DAG/Run身份，变化hour/schema_hour/deployment必须冲突；canonical原始输入和binding持久固定，重试/clear读取原slot而非重新生成Job。先slot，再INTENT/物理租约，再远程HTTP；提交超时同token恢复，不fresh-run/cancel/repair，不自动删除slot/失效租约。
- `templates/databricks/overseas_cdc/cloud_runtime.py`：**明确UNWIRED**。独立批准deployment/release registry、Airflow3 Connection.get/Secret Backend、TLS DictCursor MySQL、SDK OAuth、S3Hook、InputAuthority的实际schema ingestion/覆盖/baseline/immutable-input publication均待实现/真实验收。不能通过改布尔开关上线。

本轮关闭R42–R44：
1. 同DAG Run变更readiness可能绕过原binding创建新Job：新增持久slot；retry恢复固定输入，变化拒绝。前置两run复现是synthetic假callback，不是真实提交。
2. done尚不存在没有等待路径：固定前仅head_object精确404返回pending，Airflow继续等待，不SKIP/空成功；403/未知错误仍失败，固定后done消失失败关闭而非重建输入。
3. schema capture/publication期间目录变化仍可能写slot：capture后重新校验业务/schema目录，变化不固定、不提交。该检查**不是原子publisher freeze证明**；真实writer重查/冻结/版本仍PENDING。

Cloud remote SUCCESS只到REMOTE_SUCCEEDED，不完成业务、不释放物理租约。最终`verify_and_publish`目前**必定失败关闭**，拒绝legacy callback digest/VERIFIED冒充认证发布；I03/G9仍缺authenticated artifacts+physical commits+quality+business publication。全链路不可验收且当前不应部署运行。主方案优先Job dbt Task不被本候选自动替换，远端写前guard接线与compute/成本还需决策和验收。

官方固定tag Airflow3.4.1源码S7/S8/S9已HTTP200保存，确认`airflow.sdk`导出BaseSensorOperator/PokeReturnValue/Connection、reschedule语义和Connection.get接口；源码可读不是安装BOM/DAG import/serialization/真实Cloud运行通过。采购版本不能从当前latest文档直接推断。

逐项证据：`docs/review_evidence_20261214/template_review_local_result.json`、registry、`round23_evidence_notes.md`（含测试fixture缺陷解释）、`dag_slot_before_fix.json`、`capture_drift_before_fix.txt`和`airflow_341_http_result.json`。静态报告只校验源码/关闭项/本地证据一致性，exit0不表示生产验收；review checker exit2仍代表localPASS/NOT_ACCEPTED。

架构基线不变：CDC→Kafka→S3；业务Parquet；S3 Landing→ODS(binlog)→ODS(数仓/旧DWD)；无STG、两Delta Managed；小时加载；业务/schema同目录单done，由Airflow检测；不感知cdc-manager readiness。独立schedule slot是**执行恢复元数据**，不是数据就绪表，也不修改共享schema元仓设计。


## 第24轮复审：无效配置副作用前置阻断（历史检查点）

**24轮；268项默认回归PASS，0 failure/error/skip；45项CLOSED_LOCAL；额外14项真实依赖离线case内容/新鲜度PASS。I01–I07未关闭，G1–G10全部PENDING；NOT_ACCEPTED。** 第23轮统计保留为历史。

R45复现：无效metastore UUID、空target、大小写alias重复target均先调用InputAuthority schema capture/publication再拒绝，三个synthetic authority调用不应发生。准备阶段现在先构造并验证物理JobBinding（占位digest仅静态验证，不落库/提交），然后读取slot/S3/schema。修复前`invalid_binding_before_fix.txt`与最终逐测试报告分别保存；R45已本地关闭，真实schema ingestion副作用/事务/权限没有验收。

最新全量268与targeted26均通过；静态UTF8/AST/关闭项映射/源码指纹一致性单独验证。远程Cloud candidate与runtime/authority/publication missing边界不变，仍无可上线Cloud闭环，不宣布无已知未关闭缺陷验收。


## 第25–30轮复审：Cloud组装、严格TLS与验收证据完整性（历史检查点）

**第30轮：298项默认回归PASS，failure/error/skip/expectedFailure/unexpectedSuccess均为0；51项CLOSED_LOCAL。另19项真实依赖离线case单独校验内容/源码新鲜度PASS，不计入298。I01–I07未关闭，G1–G10全PENDING，总体NOT_ACCEPTED。**

- 第25–27轮：新增`cloud_assembly.py`固定RuntimeSpec、task-time Airflow3 Connection.get、最小Connection/端点契约、区域校验、资源context；assembly必须固定DAG/时区。`mysql_tls.py`使用CA摘要、真实SSLContext、hostname/CERT_REQUIRED/TLS>=1.2、认证前检查服务端SSL capability，并在中断时关闭连接。依次执行20/21/22项targeted tests，第27轮290项默认回归PASS；不是Cloud接线/真实TLS或MySQL验收。
- 第28轮：验收检查器自身6个失败subcase复现后修正。skip/expectedFailure、关闭项没有实际PASS、重复发现项、缺失闸门或手填PASS闸门均不能得到localPASS；合法的I项未关闭/真实闸门PENDING仍允许localPASS，但总体始终NOT_ACCEPTED。4项targeted及294项默认回归PASS。
- 第29轮：旧本地Worker仍使用`ssl={'ca': ...}`，绕过严格适配器；改为复用严格TLS，要求可信启动配置提供`CDC_SCHEMA_MYSQL_SSL_CA_SHA256`，CA内容不匹配/缺少摘要在连接前失败，session初始化失败清理并脱敏。3项targeted及297项默认测试PASS；综合检查器因过期Parquet报告返回exit1，保留该失败证据，没有手改指纹。
- 第30轮：本地Worker S3客户端在成功、目录失败、MySQL失败、任务中断4种退出路径均未关闭，已用资源wrapper/finally修复。4项targeted PASS。初次298项全量有一个旧静态wiring测试仍只读取`run`包装函数导致失败；调整为检查未改变的`_run_with_s3`业务体，行为测试独立覆盖wrapper，之后298项全量PASS。重新实际执行PyArrow报告；MySQL5项离线报告加入统一新鲜度校验，额外case总数19。

新增本地关闭R46–R51：TLS认证前拒绝、assembly DAG/时区固定、connect中断清理、验收判定完整性、旧Worker TLS/session错误处理、Worker S3退出清理。修复前后报告/逐测试PASS、轮次及范围见registry和`round30_evidence_notes.md`。

### Cloud交付边界仍未闭合

`cloud_assembly.assemble`仅是连接/资源组装候选，**没有独立批准runtime/release bootstrap registry，没有真实InputAuthority的schema ingestion/覆盖/基线/不可变输入发布**。`cloud_runtime.services`仍UNWIRED，DAG未注册且默认暂停，publish gate仍失败关闭。来自DAG conf/XCom/同一文档的自声明SHA不能成为批准来源；不能以布尔开关替代实现或批准。

远程写前guard/启动握手、认证task artifacts/physical commits/质量与业务发布闭环、真实迁移/并发/权限/费用验收仍缺。单一Git Python writer是另一个未验收候选，不自动取代优先Job dbt Task主方案；必须选择并接线等效逐写入guard及验证compute/成本。远程SUCCESS不释放租约，不自动cancel/repair/fresh-run/TTL解锁。

### 证据等级

新增官方S10：PyMySQL固定tag v1.1.2源码HTTP200，内容与隔离安装的client一致。真实client的5个离线case使用synthetic server capability/禁网，只证明认证前检查/SSL请求顺序/错误清理等本地行为；**没有TLS握手、证书身份/轮换、真实MySQL或Cloud Secret Backend验收**。本轮web工具未返回可用内容，不声明新增Airflow/Databricks官方兼容性通过。历史官方能力核验与实际BOM仍分离。

最新证据：`docs/review_evidence_20261214/template_review_registry.json`、`template_review_local_result.json`、`final_static_result.json`、`mysql_tls_offline/mysql_tls_offline_result.json`。review exit2=localPASS/NOT_ACCEPTED，exit1=本地测试/台账/离线证据失败；静态exit0仅本地一致性，不表示上线验收。

架构基线保持：Airflow3计划采购Cloud；CDC→Kafka→S3业务Parquet；S3 Landing→ODS(binlog)→ODS(数仓/旧DWD)，无STG、两Delta Managed；小时调度；业务/schema同数据目录单done，由Airflow检测，不感知cdc-manager readiness。独立执行台账/slot不是数据就绪状态表，不修改共享schema元数据草案。

## 第31–32轮复审：完整回归声明、源码覆盖与内存TLS（历史检查点）

**第32轮：305项默认回归PASS，failure/error/skip/expectedFailure/unexpectedSuccess均为0；53项CLOSED_LOCAL。另28项真实依赖离线case单独校验内容/源码新鲜度PASS，不计入305。I01–I07未关闭，G1–G10全PENDING，总体NOT_ACCEPTED。**

| 轮次 | 可复现问题/实际验证 | 修订及结果 | 边界 |
| --- | --- | --- | --- |
| 31 / R52 | 验收器只检查主regression，忽略additional_regressions；修复前6项targeted产生10failure/2error | 每个附加声明必须是非空规范ID、无重复且实际PASS；报告记录全部附加结果；静态校验交叉核对完整test_outcomes，缺失/SKIP/失败subtest/重复结果均拒绝。7项targeted与301项默认回归PASS | 不认证生产证据，不授予ACCEPTED |
| 32 / R53 | 临时移除报告全部source_sha256后静态检查实际返回exit0/PASS，复核后恢复原报告 | review/static共享确定性源码清单，要求非空、精确覆盖；缺少/额外/过期/无效指纹拒绝。4项targeted与305项默认回归PASS；相同负向实际exit1/FAIL，67项源码缺失被检测，原报告字节恢复 | 本地内容一致性，不是防篡改或认证审计 |
| 32 / TLS追加证据 | 真实OpenSSL MemoryBIO+临时PKI执行9项禁网验证 | TLS1.2/1.3与应用数据；wrong hostname、untrusted CA、expired/not-yet-valid拒绝；TLS1.1-only不协商；真实PyMySQL parent+mock wrap_socket桥接验证认证仅在已验证TLS后发送，错误hostname仅32-byte SSL request无auth。9项PASS，网络尝试0 | NO实际SSLSocket、真实MySQL认证、部署CA/轮换、Cloud身份；不关闭任何G闸门 |

修复前后报告、逐测试PASS及范围见`round32_evidence_notes.md`、registry、`round32_final_regression.txt`、`final_static_result.json`。额外28项=原19项+9项MemoryBIO；仍独立于305默认tests。首个TLS执行因Windows sandbox临时目录权限失败，失败日志保留；获准重跑后9项PASS，不将权限失败记录改写为成功。成功运行自动清理其临时证书/私钥；此前失败留下的指定空目录已检查没有文件，没有保存测试私钥到证据。

官方S11为Python ssl文档只读HTTP200，保存`python_ssl_reference.html`与SHA，供核对MemoryBIO/SSLContext接口。当前web工具仍无可用结果；不声明本轮完成新的Airflow/Databricks版本兼容性核验。S10与S11文档/源码可读不等于供应商BOM或真实集成通过。

**未关闭交付项保持不变**：独立批准bootstrap/runtime registry，InputAuthority的schema ingestion/覆盖/基线/不可变输入发布，远端启动握手/逐写入guard，认证artifacts/physical commits/质量/业务发布验证均仍缺。`cloud_runtime.services`仍UNWIRED、Cloud DAG默认暂停且未注册、publish失败关闭。真实MySQL迁移/并发、S3 publisher冻结、混合Schema保真、基线及成本/回滚待实际集成。不会以开关、自声明digest、远端SUCCESS或本地绿色替代这些闸门。

架构不改：Airflow3计划采购Cloud；CDC→Kafka→S3业务Parquet；S3 Landing→ODS(binlog)→ODS(数仓/旧DWD)，无STG、两Delta Managed；小时调度；业务/schema同数据目录单done，由Airflow检测，不感知Manager readiness；不修改共享schema元数据草案。

## 第33轮复审：事务异常与不确定会话关闭（历史检查点）

**第33轮：310项默认回归PASS，failure/error/skip/expectedFailure/unexpectedSuccess均为0；54项CLOSED_LOCAL。另28项真实依赖离线case内容/源码新鲜度PASS，独立于310。I01–I07未关闭、G1–G10全部PENDING，总体NOT_ACCEPTED。**

新增R54：共享DB-API `transaction`在业务/commit失败后调用rollback；若rollback再次失败，原始异常（包括KeyboardInterrupt）被覆盖，连接未关闭。修复前`transaction_cleanup_before_fix.txt`实际5项targeted中4个failure（包括close失败子项）。修订后rollback失败尝试关闭会话，cleanup异常不覆盖原始错误/任务中断；rollback成功保持原行为。commit结果不确定仍抛出原错误，不重试、不解锁，不视为已回滚或已提交。`transaction_cleanup_after_fix.txt`实际5项PASS。

`contracts.py`变更使Parquet与release离线报告过期，`round33_stale_evidence_regression.txt`实际310testsPASS但综合exit1/localFAIL，正确拦截两份旧证据。实际重跑`validate_parquet_local.py`（3case）与`validate_release_offline.py`（3case）后才恢复，不手改摘要。最终`round33_final_regression.txt`综合exit2=localPASS/NOT_ACCEPTED；`final_static_result.json`只验证本地AST/UTF8/whitespace/完整关闭项回归映射/精确源码覆盖。

本地DB-API fixture不证明InnoDB死锁、真实断网commit结果、恢复或远端租约正确性。I02与G7等不关闭。第31–32轮TLS9case仍仅MemoryBIO/mock socket/临时PKI，不能替代真实SSLSocket/MySQL/Cloud验收。具体证据见`round33_evidence_notes.md`；Cloud registry/InputAuthority/远端guard与认证发布缺口保持，DAG未注册/暂停、publish失败关闭。没有无已知未关闭缺陷验收结论。

## 第34轮复审：本地source_lock获取/释放异常（历史检查点）

**第34轮：316项默认回归PASS，failure/error/skip/expectedFailure/unexpectedSuccess均为0；55项CLOSED_LOCAL；另28项真实依赖离线case单独计数PASS。I01–I07未关闭，G1–G10全部PENDING，总体NOT_ACCEPTED。**

新增R55：本地原型source_lock的RELEASE_LOCK未检查返回结果；获取/释放异常会暴露backend诊断，释放失败可覆盖原始业务错误/KeyboardInterrupt，未关闭不确定会话。修复前`source_lock_before_fix.txt`实际9项targeted中4failure；首次释放修订后9项PASS，继续检查获取异常的`source_lock_acquire_before_fix.txt`实际11项中2failure。最终获取/释放均仅接受dict中的int1（不接受bool/NULL/0/string），失败尝试关闭连接，不yield/retry；body错误/中断原样保留，body成功而release失败则脱敏失败，release自身任务中断传播。`source_lock_final_after_fix.txt`实际11项PASS（6项source_lock+5项transaction）。

再实际重跑PyArrow3case和SDK release3case，保持证据新鲜度；全量316PASS、静态一致性PASS。此处关闭会话不是持久Cloud目标租约解锁，也不证明真实MySQL释放锁/网络恢复。不得根据本地GET/RELEASE成功或关闭会话而释放Cloud run leases。证据见`round34_evidence_notes.md`、registry、`round34_final_regression.txt`与`final_static_result.json`。Cloud runtime仍UNWIRED/暂停，InputAuthority/远端guard/认证物理提交与发布闭环、全部真实集成闸门保持未关闭。

## 第35轮复审：离线证据的固定源码覆盖（最新检查点）

**第35轮：318项默认回归PASS，failure/error/skip/expectedFailure/unexpectedSuccess均为0；56项CLOSED_LOCAL；另28项真实依赖离线case内容/源码新鲜度PASS，独立于318默认tests。I01–I07未关闭，G1–G10全部PENDING，总体NOT_ACCEPTED。**

新增R56：离线检查器此前仅验证报告自行选择的非空source_sha256。实际临时删除Parquet报告5个实现文件指纹，仅保留验证脚本指纹，仍接受PASS（`partial_offline_sources_before_fix.json`）；finally恢复原报告。负向targeted9项中11failure（`offline_coverage_before_fix.txt`）。修订为每类离线证据固定必需源码清单，要求规范workspace-relative路径、非空、无重复和精确覆盖；缺少/额外/无效清单均拒绝。修复后9项targetedPASS；同一部分覆盖负向实际REJECTED、原报告字节恢复。六类离线证据均按固定清单验证，28case通过。

清单由已复核的本地registry显式记录，不从待验证报告推导；本地registry/报告仍可被修改，**不是独立批准来源或防篡改认证证据**。该修订不关闭任何真实集成闸门，也不填补Cloud运行时registry/InputAuthority/远端guard/认证物理提交与发布闭环。最终证据`round35_evidence_notes.md`、`round35_final_regression.txt`、`template_review_local_result.json`与`final_static_result.json`；review exit2表示localPASS但NOT_ACCEPTED，静态exit0仅本地一致性。


### 第37轮工程复核补充（非官方兼容性/Cloud验收）

prepare复用、freeze返回和poll已统一校验固定request/runtime；新增只读INTENT远端startup等待候选，避免通过远端认领run补偿RunNow→record_run启动时序。startup-ready不授予写权限，每次写前仍需RemoteWriteGuard。候选未接入远端生产entry；不改变Airflow小时调度、同目录done/Parquet、双ODS Managed、国内Schema两表设计与无Manager readiness约束。37轮334项默认回归/58CLOSED_LOCAL及28离线case仅本地证据；I01–I07和全部真实G1–G10仍未通过，overall NOT_ACCEPTED。逐项证据见《海外CDC-方案与模板多轮审核验收》第36–37轮。

### 第40轮工程复核补充（非官方兼容性/Cloud验收）

第38–40轮补齐固定Schema capture、加载与数仓进度的来源/严格版本/完整已演进快照/PK/目标保留超集校验，以及编码Schema JSON重复member和非有限数值拒绝；publish前enabled必须为严格整数1。保留target type override，不用内容校验替代physical verification、Schema覆盖或认证InputAuthority。357默认回归、61项CLOSED_LOCAL及28离线case仅本地证据；初始失败和stale证据拒绝均留存，受影响Parquet报告已实际重跑。见验收文档第38–40轮和`round38_40_evidence_notes.md`。I01–I07/真实G1–G10未关闭，overall NOT_ACCEPTED；Cloud仍UNWIRED/paused、publish fail closed。Airflow3 Cloud、小时调度、同目录done/Parquet、双ODS Managed、国内共享Schema设计、无cdc-manager readiness保持不变。

### 第43轮工程复核补充（非Cloud/官方兼容性验收）

第41–43轮新增`schema_input.py`固定A/V/C内容投影与校验，Cloud首次prepare和持久slot恢复/poll逐次校验request/config/readiness/source/physical-target绑定；不再接受任意Schema JSON或rehashed非法slot提交。已消费V须保留完整prior verified snapshot；V0不声明旧验证内容；builder规范化无ORDER BY历史返回顺序。378默认回归、64项CLOSED_LOCAL、28项离线case仅本地证据。该模块不实现Schema ingest/覆盖/基线/publisher freeze/immutable input publication或认证InputAuthority；Cloud UNWIRED/paused、publish失败关闭，I01–I07及G1–G10不关闭。原Airflow3 Cloud、小时调度、同目录done/业务Parquet、双ODS Managed、国内共享Schema设计和首选dbt Task保持。详见验收文档第41–43轮及逐项证据。

## 第47轮增量复核：首选 dbt Task release 内容候选

新增 `DbtTaskRelease` 单 scoped blocking build 的固定 Git/SQL Warehouse/独立 CLI compute/Run As/参数/依赖/超时与 original GetRun/resolved commands 内容校验；修复实际 compute/依赖/超时漂移未被拒绝的 R68。16项专项通过，真实 SDK0.63.0禁网模型 roundtrip另3 case通过。完整可信SQL/vars hydration、多阶段演进→ODS→数仓、逐写guard、认证artifacts/physical commits及publish仍缺，Cloud controller/assembly不接受本release、runtime仍UNWIRED。不能以内容候选替代完整主链路。

官网 dbt Task 文档本轮只读HTTP200保存，确认区分CLI compute和SQL Warehouse及RunAs权限/固定adapter版本建议；不等于采购Cloud与候选SDK/dbt版本兼容性或真实运行通过。正式结果和逐项边界见 `review_evidence_20261214/round47_evidence_notes.md`。I01–I07未关闭、G1–G10全部PENDING，总体NOT_ACCEPTED。

## 第48轮增量：两阶段内容计划（未接Cloud）

新增 `dbt_load_plan.py`：固定input及逐文件footer/物理列序生成ODS(binlog)/ODS(数仓)两stage SQL/vars，空小时不skip；所有baseline flags保持false，guard清单不是执行证据。R69空小时静态配置绕过已本地修复；15项专项PASS，真实dbt1.10.15禁网compile6case PASS，不执行SQL。429项全量/69closed/8类37offline与静态证据见 `D:/program/databricks-cdc/docs/review_evidence_20261214/round48_evidence_notes.md`。I01–I07及G1–G10仍未关闭，不授予部署或验收。

## 第49轮增量：逐次写前完整内容契约（非认证/部署）

`RemoteWriteGuard`每次check在API/lease前调用独立request/directory及readiness/schema完整validator，缺context/重哈希非法输入失败关闭，支持首选scoped dbt release。R70本地关闭；14专项/443全量/70closed、8类39offline PASS。依然未接真实dbt materialization或Cloud，完整输入认证/冻结/覆盖/baseline/physicalfencing/业务publish及G1–G10必做。正式证据见 `D:/program/databricks-cdc/docs/review_evidence_20261214/round49_evidence_notes.md`。

## 第50轮增量：materialization写前边界与严格baseline布尔

- 修订前真实安装dbt1.10.15宏引擎9个negative case中6个FAIL：缺guard/CLI自授回执/空小时仍进入main statement；数仓整数1和浮点1.0被宽松`== true`接受。仅statement boundary recorder，没有执行SQL。
- `cdc_replace.sql`在时区/ANSI设置后、唯一main写语句之前不可选地调用`cdc_remote_prewrite(target, sql, mode)`；bundled宏明确UNWIRED且无条件raise。不能用var/config/摘要/receipt/startup成功绕过；严格`is sameas true`拒1/1.0/string/false，但true本身也不是完整baseline证据，仍被未接线guard阻断。
- **安全入口已封住，不是可用集成已实现。所有bundled dbt materialization加载（包括local_prototype）目前被拒绝。** 必须通过独立批准的真实adapter/entrypoint完成可信输入hydration、每次GetRun/lease/固定Schema/物理目标核验、S3冻结、baseline/全ODS build+tests barrier，不能删掉边界或加boolean开关来上线。Cloud controller/assembly/runtime仍未接通首选dbt路径；publish失败关闭。
- 修订后真实dbt宏引擎9case PASS，4专项/447默认tests PASS；实际禁网parse/compile4case与load-plan compile6case、SDK Python/dbt各4case重跑PASS；9类48offline内容/独立源覆盖/新鲜度PASS。编译不是materialization/Delta SQL或quality执行。沙箱内线程池WinError5保留，按权限流程重跑真实线程池，不mock绕过。
- R71/R72只CLOSED_LOCAL。证据：`D:/program/databricks-cdc/docs/review_evidence_20261214/round50_evidence_notes.md`。I01–I07OPEN、真实G1–G10PENDING，总体NOT_ACCEPTED。Airflow3 Cloud、小时调度、业务Parquet、同目录单done、无STG、双ODS UC Managed及国内共享Schema设计保持。本轮web未取得可用官方结果，不新增版本兼容认定。

## 第51轮增量：dbt单表内容桥接与完整SQL复核

- `dbt_stage_input.py`从独立固定FrozenPlan、目录、每对象footer、物理target观测重建exact load-plan，再精确选一个source/model；完整vars绑定Job摘要和parent/task身份，不接收caller SQL、不打开baseline。
- 复现R73：原compile validator用`endswith`，前置额外语句仍能通过。改为完整reviewed模型注释包装和SELECT的精确内容校验，只容许首尾空白，不采用suffix/substring授权。真实dbt1.10.15六case使用完整hydrated vars编译核对，未执行Delta或质量SQL。
- read-only `check_stage_prewrite`校验完整vars、backtick target、compiled SQL及独立request/directory后，每次调用RemoteWriteGuard；CLI extra批准标志、数字冒充false、跨source target、远程漂移、terminal和丢lease都不能借正确SQL绕过。13项专项测试使用synthetic API/SQLite，不是真实MySQL或Cloud。
- 该模块尚未被bundled macro/已安装adapter、Databricks dbt CLI hydration、Cloud controller/assembly调用。release命令仍只携带固定摘要，不携带SQL/target；不能直接运行现有模型。默认`cdc_remote_prewrite`仍UNWIRED拒绝所有materialization，完整历史认证、全ODS tests barrier、真实commit/artifacts/publish仍需实现并通过G1–G10。
- 第51轮证据见`review_evidence_20261214/round51_evidence_notes.md`（README对应工作区docs）；总状态NOT_ACCEPTED，不能宣布无已知未关闭缺陷验收。官网web未返回可用正文，未新增兼容性结论。

## 第52轮增量：独立adapter安装及dbt调用路径候选

- 新增`templates/databricks/dbt_adapter_candidate`独立Python wheel：profile type为`overseas_cdc_candidate`，依赖原Databricks adapter，不改stock adapter或factory；固定dbt-core/dbt-databricks1.10.15，打包content modules及独立example project。
- 实际wheel安装到工作区隔离目录，验证dbt plugin factory发现、独立credentials/connection type、真实RuntimeDatabaseWrapper暴露`@available`方法。example models只从固定CLI身份调用`cdc_hydrate_stage`获取target/SQL，CLI不携带SQL/target/批准flag/运行时module；6项默认专项与20个真实依赖case通过。
- 真实dbt compile使用validator内部限定synthetic runtime，覆盖nonempty/empty/mixed+transient/multi/warehouse，核对完整模型包装SQL与物理relation；API/lease仅在read-only prewrite时复核。缺runtime的真实compile明确失败，正确内容prewrite后也无条件拒写；真实宏引擎验证即使hook返回，example materialization仍拒绝且无SQL写语句。
- 这只是adapter调用路径内容候选，不是完成的生产guard。runtime registry仍UNWIRED，不从CLI/env导入或选择backend；未实现输入认证/S3freeze/真实schema/baseline/barrier/commit fencing/artifacts/publish。现有bundled project与DbtTaskRelease未切换该profile/project，Cloud controller/assembly未启用，真实Job dbt Task生成profile/自定义adapter兼容必须在采购BOM与G1/G6/G8核查，不能用本地CLI结果代替。
- 本轮没有将新增候选能力登记为已关闭完整集成问题：CLOSED_LOCAL仍73。真实G1–G10全部PENDING，I01–I07 OPEN，总体NOT_ACCEPTED；证据见第52轮记录。官网web未取得可用结果，不新增官方兼容声明。

## 第53轮增量（2026-12-15）：候选 blocking tests 打包与编译闸门

独立 adapter 候选 0.1.1 补齐四个 error-severity singular tests：两个 ODS(binlog) 与两个 ODS(数仓)。hour/primary_keys 由固定CLI runtime hydration取得，另一stage显式禁用；没有让caller携带SQL/目标/质量批准。真实已安装wheel的dbt compile验证精确选中模型及两个测试、依赖、物理relation、固定keys/hour与无未展开Jinja。修复R74仅指候选文件/打包/compile缺口，不是SQL Warehouse测试执行或全ODS barrier。原release/Cloud不启用候选；默认runtime/materialization仍UNWIRED拒绝，G1–G10未通过，总体NOT_ACCEPTED。正式结果见第53轮evidence notes和回归报告，历史统计保留。

## 第54轮增量（2026-12-15）：多表小时 Job 任务图内容候选

新增独立 job_workflow_candidate：Airflow完成业务/Schema各自目录done检测与schema_ingestion/fixed A-V-C准备后，Job候选执行schema_evolve→每表ODS(binlog) blocking dbt build→所有ODS build ALL_SUCCESS→每表ODS(数仓) blocking build。实际Jobs SDK roundtrip验证双表五任务图、完整依赖/compute/版本/CLI与manual profile内容；逐表artifact不能借全局target allowlist接受别表结果。profiles_directory模式不混入自动warehouse_id/catalog/schema，profile固定SQL Warehouse host/id/catalog/schema并仅引用RunAs的DBT_ACCESS_TOKEN；官网customprofile支持、私仓依赖安装和注入行为仍须P0，SDK shape不证明执行兼容。schema_entry/runtime仍UNWIRED，现有Cloud assembly/controller不启用此release；没有真实演进、Delta写入、全ODS质量执行或发布证据，G1–G10仍PENDING，整体NOT_ACCEPTED。12项专项+6项真实SDK/synthetic内容case范围单独记录。


## 第55轮：整次 Job 内容核验与 release 序列化隔离

R75：修改WorkflowRelease.document返回的嵌套字典会改变固定源target/digest，已本地复现并改为asdict深复制快照。新增verify_completed_content：精确完整任务集合、唯一parent/task id、original attempt/history、Git used_commit、ONE_TIME、每任务成功、全ODS依赖、compute/libs/timeout与resolvedCLI，以及每表blocking build和独立invocation全覆盖。真实SDK0.63.0 Run roundtrip及synthetic artifacts，不是实际远程执行。完整history字段/SDK空数组省略需真实P0；不证明写授权、质量SQL、baseline/freeze/physical fencing或publish，现有Cloud/adapter runtime仍未接线，schema_entry仍UNWIRED。详见round55_evidence_notes.md。


## 第59轮：小时 Workflow Cloud 候选接入及 R79 回归（2026-12-15）

- 显式 `assemble_workflow` 校验固定 release/config/CA 及完整多源→两类 ODS 映射，host 不符在 Secret 查询前拒绝；旧 assemble 不会自动消费 WorkflowRelease。
- WorkflowHourlyController 共享原有持久小时 slot、readiness 复验、lease 和同 token/original run 重试；固定 REST bridge 在接受成功前读取精确 JobSettings 与完整原始 GetRun。默认 services 不注册。
- R79 实际复现：全图轮询未校验已运行/成功下游的全部原始前置任务成功，两个失败 subtest 保存在 round59_cloud_before_fix.txt。修订为不依赖 selected task 的全图祖先检查；排队且仅已分配 id 不视为已执行。
- 本轮20项新路径专项及14项既有只读上下文专项PASS；534默认回归、79 CLOSED_LOCAL主/附加回归actualPASS；SDK workflow13case、installed adapter30case和六组真实dbt compile通过。所有依赖验证禁网；不是SQL Warehouse写入或质量执行。
- adapter0.1.5进入固定release字节，不覆盖0.1.4历史wheel。pip构建PermissionError、dbt线程池WinError5原日志封存后获准禁网重跑；未mock线程池。
- remote SUCCESS不代表质量/物理提交，仍不释放lease、不发布。FAILED内容拒绝后台账保守停SUBMITTED，可信失败恢复尚未实现；不能声称remote恢复闭环完成。
- Cloud供应商BOM、可信bootstrap/InputAuthority、schema入口、认证artifacts/quality/物理fencing/baseline/write/publish及G1–G10仍待实际集成。总体NOT_ACCEPTED。本轮官网工具未返回可用正文，不新增官方兼容性结论。
- 独立证据：第59轮检查点（原归档路径 `review_evidence_20261214/round59_evidence_notes.md`，当前仓库未附）；本地证据摘要不等于认证、不可篡改存储或采购验收批准。


## 第64轮：跨目标演进预检与最终复验（2026-12-15）

- 既有单target串行算法会先修改ODS(binlog)，后发现ODS(数仓)已知类型冲突；后target写后，前target的中间验证也不能代表全局最终状态。新增专项校正fixture后，原算法5项actual FAIL，日志保留。
- `DeltaTarget.preflight`只读允许缺表/缺列，但完整验证已有物理列；`verify`重新核验精确列集合、类型、表/业务列注释并保持该target物理列序；`reconcile_batch`是显式opt-in底层候选，所有请求detach/验证后再做所有target预检，逐target重读、每DDL前回调，再在所有DDL后逐target最终复验。CREATE仍USING DELTA且无LOCATION。
- 20项新专项与既有18项Delta预检均actual PASS。含后target已知冲突零DDL、每条CREATE/ADD/comment检查、部分失败原异常传播/重试幂等、两层不同物理业务列序、callback不能改变固定请求、最终漂移拒绝以及默认schema入口仍UNWIRED。合成describe/DDL不是live UC/Delta证据。
- 该低层API不自行选择FrozenPlan、不鉴权、不授予物理fencing、不读写latest/history/cdc_dwd_table/lease。回调返回不代表授权；可信Runtime必须独立建立身份、原始RUNNING任务/持续owner与物理写隔离。已知冲突预检不消除并发TOCTOU窗口。
- 下一步仍需可信首选schema执行器，从独立固定A/V/C与完整source→两target映射构建批次，完成全target复验后再发布固定V/显式C及复用cdc_dwd_table进度；禁止重新capture current latest或调用只接受已收敛源的旧capture_warehouse充作pending演进。Delta DDL与MySQL元数据不原子，部分失败不得发布或释放所有权。
- 保留单done同数据目录/Parquet/小时调度/无STG/两类DeltaManaged/Airflow readiness基线。仅本地修订，不宣布无已知未关闭缺陷。I01–I07 OPEN、G1–G10 PENDING。

## 第65轮：固定pending版本数仓进度候选（2026-12-15）

- `capture_warehouse_fixed`在DDL前只读现有cdc_dwd_table，接受独立固定pending A/V/C；`publish_warehouse_fixed`在两层完整列类型/注释内容匹配且binlog固定V已发布之后，仅推进该表evolved_schema_version。当前latest V+1不复制为V+1，未来history不消费，固定A之前/相同位置的pending history阻断。
- 不增加源/模式进度表，不放宽旧capture_warehouse/validate_warehouse及load屏障。配置停用、删除、变更、进度倒退/超前拒绝；同版本重试不重置。两target物理列序可不同，已发布binlog列序必须精确一致。
- 29新专项加22既有专项51实际PASS；660默认回归实际PASS。扩展测试的共享COLUMNS污染及FakeDb路由错误单独保留日志，不算产品缺陷；history非法容器的真实异常边界已修复为I/O前ContractError。实际schema publish→warehouse publish及部分失败重试仅为合成事务测试。
- 底层内容数组不是物理核验、完整覆盖、身份或fencing证明；Delta/schema/progress并非同一事务。可信运行时仍需全target最终复验、原始SUBMITTED持久owner、实际RUNNING身份及物理写隔离，默认schema/services/materialization继续fail-closed。
- 独立adapter0.1.11实际禁网build/install及受影响依赖离线回归必须封存；最终状态以round65_template_review_local_result.json、round65_final_static_result.json、round65_actual_recheck.json、round65_snapshot_validation.json为准。本轮官方search/open未取得可用正文，没有新增实时官方兼容性声明。
- I01–I07 OPEN、G1–G10 PENDING/null，目标ACTIVE，整体NOT_ACCEPTED；真实Cloud/Databricks/S3/MySQL闸门不得被本地回归替代。


## 第66轮：固定双层 schema 执行候选及完整发布集合屏障（2026-12-15）

- 新增显式opt-in `schema_execution.py`：固定全部source/cur配置预检，所有目标预检与逐DDL身份/owner复验，完整最终target复验后才发布固定V/C及现有cdc_dwd_table progress。SchemaIsolation只有抽象部署接缝，不提供真实物理隔离、可信bootstrap或写授权。
- R86扩展回归实际FAIL：后target返回无效业务列内容时前source metadata已提交；修复为完整集合publication_content校验/detach在任何metadata commit之前。失败/修复日志保留；32执行专项含V+1、late/future C、取消/repair/paging、partial DDL/progress retry、owner丢失和隔离异常。合成测试不替代真实鉴权/DDL/MySQL/fencing证据。
- 不做自动submit/adopt/release、latest重捕获、进度重置或默认入口接线。Delta/schema/progress并非一个事务，隔离退出或最终owner失败仍返回失败，即使已有局部提交。默认schema/services/materialization仍UNWIRED。
- 独立adapter更新0.1.12，实际禁网build/install及受影响真实SDK/dbt离线回归须封存。本轮官方search/open未返回可用正文，不新增官方兼容性确认。
- 最终本地数值以round66_template_review_local_result.json、round66_final_static_result.json、round66_actual_recheck.json、round66_snapshot_validation.json为准。I01–I07 OPEN，G1–G10 PENDING/null，目标ACTIVE，总体NOT_ACCEPTED；不得宣布无已知未关闭缺陷验收。


## 第67轮：同会话发布事务守卫（2026-12-15）

- R87：首批5测试均实际FAIL，schema/progress事务内owner失效/取消后当前事务仍可提交。显式执行候选现在要求ledger与演进元仓使用同一专用non-autocommit MySQL会话；cursor级守卫先锁ledger及全部有序lease，后锁metadata，逐发布写及提交前复验原始运行，守卫不begin/commit、不重领lease。
- before测试是分会话合成fixture；after改为同会话SQL路由与SQLite rollback，并扩展12项专项。只证明本地顺序/错误传播/回滚，不是实际MySQL锁、外部并发、鉴权或物理隔离证明。已提交的前source/schema不能回滚；Delta/schema/progress仍非原子事务。
- 远程GET仍有最后观察→commit的TOCTOU窗口，数据库锁不隔离Delta外部writer；真实MySQL锁顺序/死锁/连接失败/Cloud取消与SchemaIsolation须G4/G7/G8实测。多次GET会延长持锁时间，真实延迟与超时预算仍需闸门证据。旧publish调用默认不带守卫，不能作为受保护Cloud入口。
- 独立adapter升0.1.13，默认schema/services/runtime/materialization继续UNWIRED。I01–I07 OPEN，G1–G10 PENDING/null。官方网页本轮未返回可用正文，不新增官方兼容性声明，总体NOT_ACCEPTED。


## 第68轮：发布会话活动事务约束（2026-12-15）

- R88首批4项专项均真实FAIL：cursor在事务外/commit后仍可返回owner；自动提交连接与发布中事务提前结束未阻止成功。显式执行候选入口要求同会话idle、精确False的get_autocommit及有界整数server_status；每次cursor守卫要求活动事务位且非自动提交。不会自行关闭autocommit、恢复事务、重连或重领lease。
- 固定PyMySQL1.1.2实际OKPacket解码/BEGIN/COMMIT/ROLLBACK方法在合成协议下7case禁网PASS，扩展12项状态测试PASS。这是driver状态内容/传播证据，不是服务器身份/真实InnoDB锁/锁竞争/断线集成证据。
- 发布中提前commit可能已产生不可逆局部提交；测试仅证明其后拒绝写history/progress、不返回成功，不声称回滚已commit的真实MySQL内容。实际driver SELECT EOF状态新鲜度未证明；禁止任意SQL、implicit-commit DDL、同连接并发、自动重连。真实G4/G7/G8仍需独立实测，SchemaIsolation仍无默认真实实现。
- adapter候选0.1.14；默认Cloud/schema/runtime/materialization仍UNWIRED。I01–I07 OPEN，G1–G10全部PENDING/null，整体NOT_ACCEPTED。本轮官方网页未返回可用正文，不新增官方兼容性核验结论。


## 第69轮：锁定行同版本 Schema 内容复核（2026-12-15）

- R89：发布此前仅SELECT版本号，锁定行同版本源/已演进字段漂移时仍能刷新target_columns及提交history；9项专项初次有7项缺陷场景未拒绝（11个failure含子用例），2项合法场景PASS。修复后9项PASS。显式执行候选中物理核验后的漂移现于首次schema UPDATE前拒绝，不继续进度发布；已完成的Delta DDL不回滚。
- 改为锁定完整latest行并验证明确source identity/version；current.version==fixed V时比较源comment/PK/columns；current.evolved_version==fixed V时比较已发布comment/PK/columns。JSON数组先解码，NULL/空注释规范化；不把版本相等当作内容证明。latest V+1可有不同源内容，仍只发布固定V；同版本target物理顺序允许独立重新核验后刷新。
- 独立adapter候选0.1.15；本地内容检查不是来源认证/真实行锁/Delta外部writer隔离，不能使SchemaIsolation或Cloud入口可用。跨Delta/schema/progress非原子，GET→commit TOCTOU和真实锁性能仍需G4/G7/G8。默认Cloud/schema/runtime/materialization继续UNWIRED，I01–I07 OPEN、G1–G10 PENDING/null，整体NOT_ACCEPTED。本轮官方页面仍未返回可用正文，不新增官方兼容性核验结论。


## 第70轮：固定 history 发布复验与当前方案检查点（2026-12-15）

- R90：捕获历史C中的事件缺失、替换或读取异常，以前不影响后续标记和进度发布。新增18专项覆盖完整固定集合、源identity、严格ID/坐标、comment/PK/columns/DDL、捕获的event_id/event_ts及异常回滚。初次12专项中11个方法未拒绝（12个failure含子用例），修正后的扩展18专项PASS；候选在全部物理核验后丢失history，现于首次metadata UPDATE前拒绝，已完成的Delta DDL不回滚。
- 发布事务按ID排序锁定全部捕获history行，并在首次写之前复验实际捕获字段。不读取新history替代固定C；合法已应用行支持rowcount=0。event_id/event_ts仅在输入实际捕获时比较，当前HISTORY_FIELDS未捕获它们，不据此声明原始事件认证或完整原始事件绑定。
- R91：四份主方案的“最新检查点”曾仍为第65轮，四个新增回归均实际复现失败；首页现与registry第70轮及adapter0.1.16一致，历史章节保留。
- 默认Cloud/schema/runtime/materialization继续UNWIRED且fail-closed。内容校验不构成来源认证/真实MySQL行锁/物理SchemaIsolation/跨层原子性；真实锁、保留清理、死锁、权限及执行时序仍需G4/G7/G8/G10。I01–I07 OPEN，G1–G10 PENDING/null，总体NOT_ACCEPTED。本轮官网检索/open仍无可用正文，不增加官方兼容性核验结论。
- 实际默认回归、独立依赖安装/验证、静态检查及字节快照，统一参见`review_evidence_20261214/round70_evidence_notes.md`；本地证据不替代真实Cloud验收。


## 第71轮：进度审计与固定版本重试（2026-12-15）

- R92：现有国内cdc_dwd_table.updated_at带ON UPDATE，国内元数据文案要求进度写显式SET updated_at=updated_at。海外两处UPDATE原未保留，导致进度成功后旧固定配置重试可能误报变更。本轮两处均显式保留updated_at；last_evolved_at仍作为进度审计更新，真实配置修改仍拒绝。
- 新增10专项SQL形状/合成ON UPDATE回归；before为6failure/2error，after全PASS。覆盖固定/legacy成功重试、同版本只读、实际配置编辑拒绝、失败回滚及重试。合成效果不证明真实MySQL行为或锁，真实G10仍待验证。
- 默认Cloud/schema/runtime/materialization继续UNWIRED且fail-closed，I01–I07 OPEN、G1–G10 PENDING/evidence=null、总体NOT_ACCEPTED。物理隔离/受信入口/远程任务/真实提交仍须独立证据。官网open本轮未取得可用正文，不新增官方兼容性核验结论。
- 最终默认757测试、92 CLOSED_LOCAL、独立adapter0.1.17及12类107case结果以review_evidence_20261214/round71_evidence_notes.md及实际最终报告为准；本地通过不替代真实Cloud验收。


## 第72轮：原始Schema完整性与源快照审计（2026-12-15）

- R93：原valid_snapshot仅判CREATE/ALTER与非空列列表，缺名称/类型、重复大小写列、系统列、非法PK/已知属性仍可能进入latest。解析器对False/0/NULL等容器使用truthiness归一。现不筛列，不发明PK；畸形容器拒绝，缺失PK保留NULL，不完整可序列化事件只存history后报错，latest不修改。显式空PK仍允许，不等于数仓cur可加载；未知属性保持原样。18专项PASS。
- R94：latest.updated_at没有ON UPDATE，接受新结构/注释或同结构新坐标原未设置时间。两条UPDATE补UTC_TIMESTAMP(3)；新内容仍升version，同结构坐标推进不升version，普通重试/旧事件不更新时间，冲突回滚，不触碰evolved/target快照。8专项PASS。
- before/after原始日志、独立候选adapter0.1.18及实际783默认测试/94 CLOSED_LOCAL/12类107case结果统一见review_evidence_20261214/round72_evidence_notes.md。本地原始形状检查不证明完整性来源认证、实际Connector字段兼容或真实MySQL/Delta事务。
- I01–I07 OPEN、G1–G10 PENDING/evidence=null，总体NOT_ACCEPTED；默认Cloud/schema/runtime/materialization UNWIRED/fail-closed。官网open本轮未取得可用正文，不新增官方兼容性核验结论。

## 第73轮：原始DDL标量与UTC毫秒时间（2026-12-15）

- R95：非字符串DDL原被or空串归一，现只将missing/NULL转为空串，其他非文本拒绝。
- R96：ts_ms严格整数/非负/上界253402300799999，epoch+timedelta精确计算，拒绝越界为ContractError，避免平台time_t和浮点损失。
- 12专项修订前8failure/5error（含subtest），修订后12PASS。最终回归/制品/证据见review_evidence_20261214/round73_evidence_notes.md；本地结果不替代实际Connector/MySQL时区/Delta验证，G1–G10仍PENDING。

## 第74轮：共享MySQL UTC会话

Cloud与Worker共享连接在严格TLS后设置 `+00:00`，核对SET OK的非autocommit/idle状态，并实际查询会话时区/autocommit；失败关闭连接且脱敏，中断保留。不会新增事务、commit、reconnect；Worker原防御SET保留。默认审计CURRENT_TIMESTAMP字段必须在真实非UTC服务器上补G8/G10证据，本地协议包不证明真实服务、锁或Cloud。第74轮完整证据见 `docs/review_evidence_20261214/round74_evidence_notes.md`。

## 第75轮：原始schema身份与库路由

原始`tableChanges.id`不再全局剥除引号或字符串强转；两组件逐一校验保守标识及成对引号，不支持/畸形身份在history SQL前拒绝。只有missing/NULL `databaseName`回退到合法`source.db`，显式False/0/empty等值拒绝；合法其它数据库继续过滤。合法unquoted/双引号/backtick的raw id保持国内event-id算法，不新增source.db与databaseName强制相等的兼容假设。真实Connector标识格式/多库路由及MySQL需补G4/G5/G10证据；保守不支持标识需显式政策，不能静默改名。完整证据见 `docs/review_evidence_20261214/round75_evidence_notes.md`，本地PASS不等于生产验收。

## 第76轮：固定 schema 列内容统一校验

R100：固定当前/已消费schema与已收敛加载不再接受ingestion判定为audit-only的畸形列属性。抽取既有valid_columns形状校验，共享至desired_columns与converged_schema；comment只允许text/NULL，optional严格bool，length/scale/position严格int/NULL且position>=1，type字段须text/NULL且至少一个非空。不能通过已收敛version相等、type override或retired列绕过，publish在SQL/commit前拒绝。未知vendor属性、合法NULL及原始快照保持，未改变DDL安全策略/类型映射范围，不证明实际源schema完整/真实Delta隔离。

9项合成专项、完整默认回归、独立adapter0.1.22 wheel和安装字节复验、12类111case（本轮实际重跑6类69case）见 `docs/review_evidence_20261214/round76_evidence_notes.md`。真实G4/G5/G6/G9需实际Connector schema属性、混合Parquet、Managed Delta和拒写/进度日志。Cloud采购/部署、InputAuthority、runtime、物理隔离与G1–G10仍未通过；本地PASS不是验收完成。

## 第77轮：Decimal 显式声明精确解析

R101：mysql_type不再用findall提取数字，避免负精度/负标度转正、尾缀/括号/多参数畸形表达式按元数据回退，以及DECIMAL(p)忽略p。完整解析DECIMAL/NUMERIC(p,s)与(p)，单参数scale=0；只有裸DECIMAL/NUMERIC可读取严格int的length/scale，仍执行Delta p<=38、0<=s<=p边界。表达式优先，已提供表达式不被无关元数据替换。显式reviewed override与原始columns_json/DDL audit-only策略不改变，未扩大到任意MySQL类型语法，也不证明真实Connector格式/投影兼容。

11项合成专项覆盖固定builder/反序列化输入、瞬态history与publish SQL/commit前拒绝；独立adapter0.1.23、默认836tests、101 CLOSED_LOCAL及12类111case（本轮重跑6类69case）详见 `docs/review_evidence_20261214/round77_evidence_notes.md`。真实G4/G5/G6/G9须核对采购BOM中的Connector Decimal格式、precision-only/bare metadata、Parquet decimal逻辑类型和managed Delta实际读写、拒绝/质量/进度证据。默认Cloud/runtime/schema仍UNWIRED，I01–I07及G1–G10未关闭，不能宣布验收完成。

## 第78轮补充：Airflow小时输入严格校验（本地关闭R102）

Cloud candidate和隔离的local Worker原型统一只接受未提供/None或JSON对象配置；仅允许`hour`、`schema_hour`。`False`、0、空字符串/数组不能转成空对象；显式null小时不得退回调度小时，未知字段在区间解析前拒绝。无业务hour覆盖时，区间起点必须整点且恰好3600秒（包含微秒检查）；显式合法manual/backfill小时仍允许非标准调度区间，schema_hour单独覆盖不能替代业务区间验证。不增加Manager就绪表，不改变小时调度、done目录或固定输入权限。

实际模板request/resolve、sensor和publish入口以合成Airflow模块回归；13项专项通过，不是已采购Cloud上的DAG导入/调度或真实服务拒写证据。本轮依赖新鲜度库存显式纳入两个被动态导入的Airflow文件。adapter包未改，继续0.1.23独立wheel，不伪造新发布。详见`review_evidence_20261214/round78_evidence_notes.md`。G1/G2/G7必须在真实Cloud复验任务参数、manual/backfill/retry/clear/跨小时冲突及无额外SQL/进度发布；其余G1–G10仍全部PENDING，I01–I07 OPEN，总体NOT_ACCEPTED。

## 第79轮补充：当前验收报告与依赖内容一致性（R103本地关闭）

通用`validate_static.py`曾固定读取旧`template_review_local_result.json`，当前轮必须使用改造后的入口。现在默认只读registry当前轮`round79_template_review_local_result.json`（不扫描最大轮次，不回退旧文件），可指定`--report`，但必须位于证据目录且轮次与registry一致。必须执行所有声明依赖的source/fixture/dbt artifact真实字节新鲜度验证，和主报告逐项摘要/digest完全一致；依赖重跑后须重新跑主report。完整实际test_outcomes/count/counters、closed声明与真实结果、G1–G10 pending集合共同校验，不能靠PASS标签。输出不得覆盖源、registry、主report、依赖目录或早于当前轮的历史checkpoint/snapshot。

16项实际CLI本地fixture专项与当前工作区真实命令回归，仍是本地保存内容一致性，不是签名认证/Cloud执行/权限或物理提交证明。历史snapshot和adapter0.1.23执行内容不修改。本轮说明见`review_evidence_20261214/round79_evidence_notes.md`。真实Cloud/Databricks/S3/MySQL G1–G10全PENDING，I01–I07 OPEN，UNWIRED/fail-closed，NOT_ACCEPTED不变。

## 第80轮补充：S3小时目录的前置资源预算和分页完整性（R104本地关闭）

Airflow承担done检测，但不得无上限枚举目录再交给authority。固定候选资源策略：每个小时目录200个正size数据文件、1GiB数据、最多20页，每页最多1000条对象；这是与既有本地文件检查默认预算对齐的保守实现策略，不是S3/Cloud产品限额或已验收容量。业务Parquet与schema JSON目录同样执行；生产采购BOM/目标数据量须实测批准并通过新的不可变发布调整，不能从done/receipt/请求动态提额。

先校验done file_count/total_bytes预算及零文件/正size一致性，再获取paginator。每个实际对象立即校验结构、重复key、累计count/bytes，首次越界即停止，不能继续请求下一页或生成receipt；检查IsTruncated、非空唯一continuation token、terminal完整性、20页资源预算。不能使用MaxItems截断后把部分列表当作就绪。重试/复核及无S3的persisted/rehashed receipt验证执行相同资源策略。越界时不能调用schema authority、冻结slot、提交Job、写Delta或发布MySQL进度。真实对象同长度替换/版本freeze/403和权限仍另验，不由此修复覆盖。

16项合成专项实际执行前后对比，含上限正例、20页完成、空小时、schema JSON、空paginator/错误分页和controller副作用；本地测试不证明boto3/S3分页、Cloud内存/超时或真实拒写。独立adapter0.1.24包含此次执行模块变化，重新构建/安装而不改历史0.1.23 wheel。证据见`review_evidence_20261214/round80_evidence_notes.md`。G1/G3/G7/G10须实际验证资源/并发/超时及冻结输入，G1–G10全部仍PENDING，I01–I07 OPEN，NOT_ACCEPTED。

## 第81轮：审核证据输出隔离（不是生产验收）

- 主CLI只写当前registry轮次的canonical主报告，其他路径在discover/测试执行前拒绝。禁止将历史示例命令写回旧轮report；无--output仅打印实际本地结果。
- strict JSON和非布尔正整数轮次；输出要求ordinary path，同目录独占temporary+atomic replace防截断、hardlink覆盖与失败损坏，临时失败清理只针对自身文件。它不是签名/不可变存储或恶意文件系统race防护。
- R10514项专项、全部默认回归及依赖内容/完整来源/新鲜度须实际PASS；执行包保持0.1.24。最终证据见`review_evidence_20261214/round81_evidence_notes.md`；I01–I07与G1–G10不因本地工具保护而关闭。

## 第82轮：S3对象完整读取（不是生产验收）

- 修复单次read将短读的完整JSON前缀误当整个done、或Schema JSONL仅摄入首段的缺陷；初读、最终done身份核对、recheck与Worker schema_ingestion复用完整读取器。EOF前不提供任何输入；ContentLength存在时严格非布尔整数并核对实际字节；done64KiB、Schema最大16MiB、单次64KiB、最多1024次为固定保守候选资源策略，超限拒绝不截断成功。
- 成功与失败均关闭Body；read/close异常脱敏，KeyboardInterrupt保留。缺失ContentLength仅兼容历史本地fixture，不是生产GetObject/BOM通过、冻结、checksum认证或生产者已完成证明。
- R106的17项实际短读/尾随/长度/预算/关闭/控制器与Schema摄入专项纳入默认回归；执行内容改变，adapter候选版本统一0.1.25，独立wheel/安装与全量验证以第82轮最终证据为准，不改历史包。
- 2026-12-15已通过获批只读HTTPS取得botocore StreamingBody与AWS GetObject官方HTTP200正文：read(amt)至多返回amt字节，GetObject包含ContentLength。实际正文/摘要在round82_official_http.json；不是已安装botocore版本、真实网络、S3权限或G3通过证明。
- 最新证据：review_evidence_20261214/round82_evidence_notes.md。I01–I07 OPEN，G1–G10 PENDING、evidence=null；Cloud/runtime/authority/schema/materialization默认UNWIRED/fail-closed，总体NOT_ACCEPTED。

## 第83轮：真实本地S3 SDK证据补强（不是真实S3/Cloud验收）

- 隔离安装固定候选boto31.40.76/botocore1.40.76及传递依赖，真实StreamingBody、Paginator与Stubber执行12case；socket连接阻断且网络尝试0。候选pin不是最新版声明、Cloud采购BOM或Airflow Amazon provider兼容认证。
- 实际短读到EOF/ContentLength/关闭、分页ContinuationToken、空schema小时receipt、HEAD404仅pre-freeze pending、HEAD403与HEAD后GET404拒绝、尾随done、第二次done变更、同长度ETag替换、分页403/重复token与预算前置均验证。旧R106单次read算法在实际安装SDK下12case中6FAIL；当前代码12PASS。没有新增产品缺陷编号，不能把故障数当作6个新问题。
- SDK关键实现文件与安装版本receipt复制到正式证据并做fixture哈希检查；不把合成Stubber响应称为AWS认证、真实GetObject、冻结或生产者完整性。真实G1–G10仍PENDING/evidence=null，I01–I07 OPEN，总体NOT_ACCEPTED。
- 执行模块未改，沿用第82轮adapter0.1.25wheel/独立安装，不为新增验证器虚增执行版本；最新主报告、13类123依赖case及封存复验以review_evidence_20261214/round83_evidence_notes.md为准。

## 第84轮：真实Airflow3发行包离线接口审核（2026-12-15）

本轮隔离安装apache-airflow/core3.1.3、task-sdk1.1.3，以真实DAG/BaseSensorOperator/PokeReturnValue/CronDataIntervalTimetable/SerializedDAG执行四个批准非DST时区的DAG构建、序列化往返、小时区间→请求，manual双hour、非法conf在services前拒绝、missing done reschedule/过期timeout、backend失败、remote成功不发布与默认UNWIRED拒绝等16case。只有controller/TaskInstance最小上下文合成；包API未mock，socket connect全部阻断；仍无真实Airflow scheduler/DAGprocessor/executionAPI/Cloud、S3/Databricks/MySQL证据。

3.1.3/1.1.3是本次固定审核候选而非最新版/采购版本；依赖由当前resolver解析，全部版本见candidate_install_receipt.json，并非官方constraints或供应商BOM。Windows实际发出POSIX支持警告，不能据此声明Windows或Cloud部署支持。在线web工具本轮未返回可用文档内容；用实际下载发行包源码作接口证据，不声明完成新官方文档在线兼容性核验。

首轮15PASS/1FAIL源于验证器误把AirflowException当RuntimeError，模板实际正确拒绝非法conf；完整初始报告/fixtures/验证器源码保留round84_airflow_initial/。修正验证器精确异常类型并从sensor.poke验证进入services之前拒绝，不改产品代码、不虚增R107。执行模块未改，复用第82轮adapter0.1.25的wheel/独立安装。完整14类139cases内容/来源/fixture/artifact新鲜度进入主runner；I01–I07仍OPEN、G1–G10 PENDING/evidence=null，UNWIRED/NOT_ACCEPTED。详见round84_evidence_notes.md与同轮主报告。

## 第85轮：直接readiness请求绑定（2026-12-15）

R107：此前prepare/poll已校验固定request，但公开readiness未在首次S3 lookup前校验。直接请求不同deployment_digest、DAG、timezone或duck类型仍进入receipt；不能把后置内容失败等同前置拒绝。复用_request在readiness首行拒绝，legacy及多源Workflow继承生效，不改变小时路径、同目录done、Parquet、schema ingestion或Manager边界。

10项专项覆盖两类controller各4个非法请求与1个合法只读路径；旧源码8FAIL/2PASS、修订后10PASS，均为合成backend/SQLite，不是真实S3权限或Cloud认证。初始测试另有tuple/list预期错误造成9FAIL，原日志保留，修正测试后才用8FAIL作为产品复现。

执行模块变更，adapter0.1.26将独立重建/安装，不改历史0.1.25wheel或安装。五类完整test-tree来源清单纳入新test，workflow第22case实际执行10专项并核对PASS/count/noSkip；7类94case需本轮实际重跑，另6类42case仅完整保留证据新鲜度复验，总14类139case。正式主报告/静态/封存/独立复核为最终证据，不能以预检或摘要代替。

I01–I07 OPEN、G1–G10 PENDING/evidence=null，Cloud/runtime/schema/写入发布仍UNWIRED，NOT_ACCEPTED。未把修订变成审批、输入冻结、权限或生产验收通过。


## 第86轮：固定配置读取事务边界（2026-12-15）

R108：schema执行使用同一专用非autocommit连接读取两张源表对应的cdc_dwd_table配置时，SELECT会开启InnoDB事务；此前无显式commit/rollback就进入owner的BEGIN。旧测试替身不会模拟SELECT开启事务，因此遗漏。以带事务状态、拒绝嵌套BEGIN的测试复现：7项中3FAIL/3ERROR/1PASS。修订将完整配置读取包在显式短事务内，结束后检查session idle、重新验证实际run/owner，才允许Delta I/O；读/提交错误回滚并保留owner。配置读取不是冻结或物理fence，发布仍重新锁定并比较固定配置。

7专项修订后PASS；首次复现因test缺sys.path导致ImportError，原日志独立保留，不计为产品复现。adapter0.1.27实际离线构建、独立安装，wheel SHA256 `c275e39dad6023631b2f99fa43d0e6ef733f2fe5a560193034b7596c5a342819`。不修改历史包。workflow现有末case实际执行7专项并检查count/PASS/noSkip，不虚增22case。最终实际证据见下节。

I01–I07仍OPEN、G1–G10仍PENDING/evidence=null，默认入口不启用。该修订只解决可在工作区复现的执行事务缺陷，不证明真实MySQL事务/隔离或Cloud/Databricks集成。本轮web.run打开Airflow官网仍无可用正文，不声称新增在线官方核验。


## 第86轮最终实际回归与证据边界

主runner实际929项默认测试PASS，failures/errors/skipped/expected_failures/unexpected_successes均0；108项CLOSED_LOCAL声明专项逐项PASS。实际exit2是LOCAL PASS / NOT_ACCEPTED，主报告SHA256 `be0cb1efbb8040f9e5664a4882f9ec846f98fbb29adc54088a6405fe36d4ef67`。14类139cases完整来源、内容、fixtures、36声明dbt artifacts、scope和no-network复验PASS；本轮实际重跑7类94cases（release4、dbt-release4、compile6、独立installed-adapter30、workflow22、S3 SDK12、Airflow16），其余6类42cases只称保留证据完整新鲜度复验。

正式dbt compile6和独立adapter30实际PASS；沙箱WinError5原FAIL报告/日志保留，获批离线重跑不模拟ThreadPool、不写真实Delta。pip沙箱temp权限失败与正式build/install成功均保留。首次默认929/4FAIL仅四份最新banner仍85，已同步后929PASS；static首次误用--review-report的CLI参数错误日志单独保留，改用实际--report，不能当产品缺陷或PASS。

通用static与显式同轮report实际PASS；117份Python AST、158份UTF-8、零空白错误、git diff --check exit0。逐文件snapshot及独立recheck核验当前源码、14报告/36artifacts、本轮wheel/安装与第62–86轮历史快照；另核对官方Airflow三wheel、706份安装Python/pyi载荷、5源码fixtures与16cases/network0。最终snapshot数量/索引摘要见round86_snapshot_validation.json；这些hash不是认证、签名、不可变存储或实际Cloud证据。

本轮无真实Cloud/Databricks/S3/MySQL连接或认证验收，I01–I07仍OPEN、G1–G10仍PENDING/evidence=null，Cloud/schema/dbt写入及publish仍UNWIRED，目标ACTIVE。缺陷R108仅CLOSED_LOCAL，不宣布无已知未关闭缺陷验收完成。

## 第87轮：Schema摄取单次消费与审计一致性（2026-12-15）

R109旧实现先处理事件再二次遍历校验unsafe：生成器耗尽可在保留不安全审计后错误返回成功；提交回调修改原始列表会隐藏或虚构不安全事件。修订逐条deepcopy、单次消费、依据实际处理内容累积unsafe状态；仍采用每源短事务，保留不安全历史后报错，不改成整批回滚或清理最新Schema。iterator/commit原始错误优先保留。11专项旧源码7FAIL/1ERROR/3PASS，修订后11PASS。

adapter0.1.28已实际离线构建并独立安装，wheel SHA256 `cbc091e9a4628df1713cedfacfdb52782000e20fc2bddc4d465dad1a8aa052c9`。默认940项实际PASS；8类97cases本轮重跑、6类42cases保留来源/内容/fixture/artifact/scope/no-network新鲜度复验，非真实平台执行。本轮官网检索/打开无可用正文，不声明新增在线官方兼容性验证。主报告、静态和逐文件封存结果见round87证据。默认入口保持UNWIRED，真实G1–G10仍PENDING/evidence=null，不能宣布无已知未关闭缺陷验收。

## 第88轮：schema GET绑定已观察对象（2026-12-15）

R110：Worker原型只用Bucket/Key读取schema JSON，未携带IfMatch；替换对象可先被parse/ingest，而后续目录复验在ABA恢复后仍成功。原源码15专项实际2FAIL（Worker直接复现）、25ERROR（新增helper尚不存在，包括subtests），非15个独立error-case；修订后15专项及17既有body测试合计32PASS。新增read_snapshot_object在网络前校验快照唯一对象/预算，固定IfMatch，响应ETag及exact ContentLength必须与快照一致，完整EOF后才交parse/ingest；失配先关闭Body，错误脱敏，不做无条件重试。

逐文件/逐来源短事务保持原设计，前序审计可能已提交；此修订不是批次全原子、目录发布完整性、版本保留或物理fencing。ETag不被视为checksum/真实性认证；producer freeze仍必需。Cloud入口仍UNWIRED，I01–I07 OPEN、G1–G10 PENDING/evidence=null。国内元仓SQL明确USE lute_cdc_metadata，本轮未凭名称臆造数据库迁移/隔离缺陷，也未改共享国内设计。

实际boto3/botocore1.40.76 Stubber/StreamingBody新增5项验证IfMatch、412不重试、ETag/长度失配未读体、短体拒绝，合计17cases，无网络；不证明真实S3 IAM/KMS/Cloud。adapter0.1.29独立wheel/安装以及依赖源码受影响的离线验证需以第88轮封存报告为准。当前web.run查询/打开官网未取得可用正文，未新增官方兼容性核验。最终默认回归、逐项CLOSED_LOCAL、依赖完整性与静态结果见round88_template_review_local_result.json及round88_evidence_notes.md，不以本地绿色宣称最终验收。

## 第89轮：原始Schema事件小时归属（2026-12-15）

R111：Worker在parse返回的目标库Schema事件上校验hour，错误小时的空tableChanges、缺tableChanges或其他数据库事件已被过滤，可漏检；与合法事件混合时也可能先ingest成功。原源码17专项实际3FAIL（Worker直接复现），29ERROR为新parser kwargs尚不存在（含subtests），非29独立case；修订后17专项及32既有快照/body测试49PASS。parse_records显式小时上下文在每条原始记录顶层ts_ms验证后、数据库/tableChanges过滤前检查半开区间，整数毫秒边界避免MAX timestamp在亚洲时区溢出；Worker强制传schema_hour/时区，合法空变更/他库仍过滤不伪造Schema。

无上下文兼容parse仅作未绑定解析，不授予目录就绪或覆盖。schema_hour等值不是source覆盖/水位/producer freeze；混合文件验证失败不返回该文件部分事件，前序文件/来源短事务仍可能已提交。不改国内元仓、不创建Manager就绪表。Cloud默认UNWIRED，I01–I07 OPEN、G1–G10 PENDING/evidence=null。

实际boto3/botocore1.40.76 Stubber/StreamingBody新增5项全体读完后原始小时解析，合计22case，无网络；不是真实S3 IAM/Cloud/MySQL证据。adapter候选0.1.30独立包和受影响离线验证以第89轮实际封存报告为准。当前web.run查询/打开Airflow及Databricks官网未取得可用正文，未新增官方兼容性核验。

## 第90轮：官方文档与模板能力边界复核（2026-12-15）

本轮web工具未返回可用正文，沙箱HTTPS连接被拒绝后，经获批只读HTTPS获取14份Airflow/Databricks官方研发文档，保存原HTML、规范文本、HTTP状态、最终URL、SHA256；逐项对照模板14项能力/限制，见`docs/review_evidence_20261214/round90_official_documents/index.json`、`round90_official_review_result.json`与`round90_evidence_notes.md`。这不是新建Cloud、认证集成或生产BOM；Airflow固定3.1.3是本地候选版本，Amazon Provider9.42.0仅为固定文档版本，Databricks页面为访问日文档，不据此声明用户Warehouse/DBR能力。

- 修订事务表述：官方已说明有条件的多语句/跨表事务能力，相关配置并非默认开启；不能笼统断言Delta永不支持跨表事务。当前方案的多dbt Task没有采用该能力，仍保持逐目标提交、全ODS成功屏障、失败不发布的设计，不承诺跨Task/全链原子性。[本轮D90_8]
- Cloud采购必须确认Airflow3 worker专用Secrets Backend、同名Connection/Variable的查找优先级和轮换。UI中修改同名平台库值并不能证明任务读取的后端秘密已变更。继续使用Task SDK，在业务任务中不直接操作Airflow平台Metadata DB；独立Schema MySQL两表不受此禁令替代。[本轮A90_1/A90_4]
- 明确CronDataIntervalTimetable小时区间；显式manual/backfill/retry仍需真实Cloud验收。S3KeySensor metadata/check_fn支持不等于done内容、目录冻结或Schema来源覆盖；当前自定义Sensor也不是stock Sensor实测。[本轮A90_2/A90_3/A90_5]
- `read_files`支持Parquet/glob/显式schema，但候选SQL保持逐literal文件和固定footer投影，不把目录glob作为固定输入。REPLACE WHERE空输入可能删除匹配行，列清单另有DBR19门槛；合法空小时与目录未完成必须分开。无表级LOCATION的显式USING DELTA作为Managed候选。[本轮D90_2/D90_3/D90_4/D90_9]
- Schema变更会与并发写入冲突，沿用国内固定A/V/C、增列超集、物理核验后V发布；不把MySQL租约/摘要当物理fencing。dbt Task区分CLI compute与SQL Warehouse，固定Run As；artifacts按task run id获取且best-effort，Remote SUCCESS仍不能代替质量/认证artifact/业务发布。[本轮D90_1/D90_5/D90_6/D90_7]

未改变用户架构：CDC→Kafka→S3 Parquet→小时Airflow3 Cloud→ODS(binlog)→ODS(数仓)，无STG；数据目录中单done.json，无manifest/控制目录/Manager readiness表；Schema JSON Lines+done仍在Schema数据目录，元仓直接引用国内最新两表设计。本轮不伪造新产品缺陷，也不将既有I01–I07实现缺口关闭。默认runtime/schema/dbt写入及publish仍UNWIRED；G1–G10仍PENDING/evidence=null，NOT_ACCEPTED，目标ACTIVE。

### 第90轮官方来源（2026-12-15 Asia/Shanghai访问）

| 标识 | 官方来源 |
| --- | --- |
| A90_1 | https://airflow.apache.org/docs/apache-airflow/3.1.3/public-airflow-interface.html |
| A90_2 | https://airflow.apache.org/docs/apache-airflow/3.1.3/authoring-and-scheduling/timetable.html |
| A90_3 | https://airflow.apache.org/docs/apache-airflow/3.1.3/core-concepts/dag-run.html |
| A90_4 | https://airflow.apache.org/docs/apache-airflow/3.1.3/security/secrets/secrets-backend/index.html |
| A90_5 | https://airflow.apache.org/docs/apache-airflow-providers-amazon/9.42.0/_api/airflow/providers/amazon/aws/sensors/s3/index.html |
| D90_1 | https://docs.databricks.com/aws/en/jobs/tasks/dbt |
| D90_2 | https://docs.databricks.com/aws/en/sql/language-manual/functions/read_files |
| D90_3 | https://docs.databricks.com/aws/en/delta/selective-overwrite |
| D90_4 | https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-create-table-using |
| D90_5 | https://docs.databricks.com/aws/en/tables/update-schema |
| D90_6 | https://docs.databricks.com/aws/en/jobs/privileges |
| D90_7 | https://docs.databricks.com/aws/en/jobs/how-to/use-dbt-in-workflows |
| D90_8 | https://docs.databricks.com/aws/en/tables/managed |
| D90_9 | https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-dml-insert-into |

本轮实际主runner exit2：972项PASS、111项本地关闭回归PASS；14类149cases保留证据完整新鲜度复验PASS，本轮不称依赖重跑。真实集成执行顺序、逐项通过条件和必要证据已整理为`docs/review_evidence_20261214/round90_live_gate_acceptance_plan.md`，该清单不表示闸门已执行/通过。

## 第91轮：部署批准与运行时接线边界（2026-12-15）

新增 templates/databricks/overseas_cdc/approved_runtime_candidate.py 候选，以固定 RuntimeBundle 和 DeploymentApproval 预检完整 source→two-target 映射、DAG、host/region、runtime/release/config/CA 字节，匹配 active generation/digest、撤销及有效期；调用 assemble_workflow 前完成检查，资源获取后有效期复检再 yield。task 只能选择固定部署摘要，无每次调用的 approval/bundle/authority/clock 参数。错误/中断/目录未就绪均保留现有清理及不自动解锁语义。

该实现是**已提供的接线候选，不是已实现的独立批准系统**。构造参数必须由采购平台独立受保护、不可被普通 DAG 作者/运行请求覆盖的部署机制提供；不得用本类、自声明 hash 或可自行创建的批准描述符证明独立授权。未实现签发、签名、实时撤销分发、当前版本选择和 InputAuthority。旧 snapshot 可重放、有效期不是取消/物理 fencing、远程跨时长写入需要独立逐写 guard；真实 credential/UC/网络与持久台账不在本地验证范围。Cloud 默认 UNWIRED 不解除，I01仍OPEN。

本轮采用“新增功能正负场景验证”，不伪造修复前缺陷或新增 CLOSED_LOCAL；27项测试包含撤销/过期/旧代次/跨DAG、空或可变字节、混合bundle、完整映射与endpoint漂移、访问凭证前拒绝，以及资源获取期间过期/清理/中断/目录待就绪。adapter0.1.31重建且独立安装验证；结果及新鲜度/执行区别见 round91_evidence_notes.md。第90轮14份官方原文仍作为保留文档证据，不称本轮重新取得或Cloud BOM验收。

审批generation是固定registry选择条件，不传递为JobBinding写入generation，不授予物理 fencing；同一RuntimeSpec摘要的再批准也不能被当作新的run/slot授权。当前平台部署与远程guard必须进一步实现，不能凭本轮候选宣称I01关闭。

## 第92轮：固定小时 Schema 捕获候选（2026-12-15）

- 新增 `PinnedSchemaCaptureCandidate`，固定部署/DAG/timezone/config、目录、metastore 与完整 source→two-target scope；运行参数不能覆盖目录、target 或 isolation。构造输入必须来自独立保护部署，不接受 conf/XCom/Variables 自声明批准。
- 首先验证 readiness 内容与批次字节预算，在必需的 `SchemaCaptureIsolation.hold` 中重新检查真实目录与固定 receipt 完全一致；业务 `.parquet`、Schema `.json`，同目录单 `done.json`，无额外 Landing 控制文件或 Manager 就绪表。
- Schema 对象按固定列表与 IfMatch 完整读至 EOF；所有对象解析及原始顶层 `ts_ms` 的 schema_hour 归属验证完成、两类目录再复检后，才执行现有 ingestion；拒绝未配置 table，批次本地预算 16 MiB / 10,000 events。该预算只是候选保护，不是生产容量验收。
- 复用国内 latest/history 两表及现有 ingestion/capture，逐表捕获固定 A/V/C；空 Schema 小时也必须有每张表已有 baseline，不能初始化或空成功。A/V/C bytes 完整绑定 request/config/readiness/metastore/two-target；最后再次复检目录。
- ingestion 与逐表 capture 分别提交，**不是批次或全链路事务**。后续表缺失、目录变化或 isolation 退出失败可留下之前已提交的元数据/audit，必须失败且不得宣称自动回滚。中断/错误不能被无效 context suppression 转成 None/成功，cleanup 不覆盖主错误。
- 28项新增场景覆盖有效/空目录、混合小时、后续坏对象不提前入仓、对象替换、目录变化、未配置来源、超限、baseline缺失、部分提交、context suppression/cleanup/中断、固定参数与默认UNWIRED。使用合成 S3/isolation/ingestion 和本地 DB 形态，不是真实身份、权限、排他或源覆盖证据。
- 本组件**没有 `capture_and_publish`**，不接线 Cloud 默认 services/schema entry，不执行 Delta/publish/租约释放；`SchemaCaptureIsolation` 没有默认实现。独立批准及当前snapshot分发、producer freeze/源覆盖的真实隔离、immutable input publication/remote access、远程逐写guard仍需实现并认证验收。I01–I07 和 G1–G10 均不因此关闭。
- 本轮属于 I01 实现增量，不为新功能虚构“修复前”缺陷或新增 CLOSED_LOCAL 编号。adapter 0.1.32 新目录独立构建/安装，原历史安装和快照不改。实际重跑与保留新鲜度复验分开记录；结果见 `round92_evidence_notes.md` 和实际 JSON。

## 第93轮：固定版本 S3 输入发布候选（2026-12-15）

- 新增 `S3InputPublisherCandidate` 与 `PublishedInputCandidate`，固定部署、DAG/timezone、配置、release/workspace/job/metastore、完整 source→two-target、S3 region/bucket/prefix、ExpectedBucketOwner 和 KMS key ARN。运行参数不允许覆盖这些值，部署来源仍必须独立保护。
- 发布对象是已有 `FrozenPlan` 的单个规范运行输入 bundle，**不是新增 Landing manifest、done 或控制目录协议**。Landing 保持业务 Parquet、Schema JSON Lines，各自数据目录单 done.json；本候选与任意 Landing 根目录重叠即拒绝。未启用该候选时不增加生产存储约束。
- 内容寻址 key + `IfNoneMatch='*'` 条件 PUT；要求非 null VersionId 与固定 KMS 响应，随后按 VersionId/IfMatch/owner GET，全 EOF、长度与实际 bytes/SHA 校验。仅准确 412 PreconditionFailed 比较已有完整对象；409/403/超时/未知结果均失败，不无条件重试、删除不确定对象或释放租约。
- 读取时对独立固定上下文与 persisted FrozenPlan 再验证，不重新捕获当前 schema。缺字段、版本/ETag/长度/KMS或bytes不同、短读/截断、超限、close失败、中断均不得成功；异常脱敏，已有主错误不能被 cleanup 覆盖。
- **条件写、VersionId、KMS参数和hash只证明候选局部一致性**，不证明真实认证、权限、retention/Object Lock、独立批准、producer freeze、源覆盖、physical fencing或全链路原子性。默认 Cloud services/schema/adapter 写入与 publish 仍UNWIRED；没有 capture_and_publish，也不接入 remote authority。I01–I07、G1–G10均不因此关闭。
- 新增32项合成场景和5项真实boto3/botocore Stubber请求形状/StreamingBody场景；不把新功能或测试夹具ARN修正虚构为既有产品缺陷关闭。独立adapter0.1.33在新目录构建、安装；实际重跑6类96项，与8类61项保留新鲜度复验分开记录，结果见round93_evidence_notes.md。

## 第96轮：快照坐标与字段存在性（2026-12-15）

- R114：同坐标冲突规则原不一致。普通dbt及独立adapter质量测试将不同PK的合法snapshot read误判冲突，而Worker漏检跨PK的流式事件坐标冲突，且漏检非正epoch。修订为所有事件按PK+coordinate校验重复内容；非r流式事件另按全局coordinate校验。源表固定路由和真实row次序要求不变；PK变更事件需真实row分辨，禁止伪造序号绕过。仓库重建仍须对完整ODS历史写前检查，不靠当前小时测试替代。
- R115：payload指纹原只to_json原始payload，未固定ignoreNullFields且遗漏物理schema/presence。改为payload+固定物理schema+行镜像presence，显式ignoreNullFields=false；不纳入Landing小时/revision/URI。保守的物理形状差异会产生不同指纹，不假定兼容投影可合并。指纹格式变更是迁移闸门：若已有ODS旧指纹数据，必须冻结源、保留完整baseline并按新版本全量重新投影/回填，再原子切换；不得将新旧指纹混入历史或只重载新小时后宣称完整。真实timestamp/map/decimal/编码与序列化确定性仍属G5/G6/I05待验。
- 专项12个测试方法：修订前7条失败断言（含epoch两个subtest，6个失败方法、6个成功方法），修订后12个方法PASS。SQLite执行实际生成的只读校验SQL，表达式检查不是Databricks执行。初次修订CTE名与输入表冲突的4ERROR报告原样保留，改为派生表后实际重跑通过。
- adapter0.1.36新staging/wheel/install，不改封存旧包。默认回归1,091项/115项CLOSED_LOCAL与依赖结论以round96实际封版为准；9类117case计划实际重跑，另5类47case仅保留fixture/source/content新鲜度复验。
- 本轮官方web工具未返回正文；经批准读取并保存Databricks to_json、Apache Spark JSON选项、Debezium MySQL快照官方正文3份，源URL/HTTP200/raw/text/hash在round96_official_documents/index.json。官方明确snapshot read共享binlog position；JSON NULL选项可配置。不是版本BOM/真实Cloud兼容/SQL执行证明。
- I01–I07仍OPEN，G1–G10仍PENDING/evidence=null；Cloud默认runtime/schema/adapter写入/publish仍UNWIRED，总体NOT_ACCEPTED。

## 第97轮：源epoch基线及删除生命周期（2026-12-15）

- R116：旧Worker仅拦截全历史首条UPDATE，漏检DELETE后直接UPDATE和新epoch首条UPDATE。本轮完整历史event/coordinate校验后，按PK+坐标去重，再按PK+epoch检验首条与前条op；拒绝缺失CREATE/READ的恢复，保留合法墓碑、重建和重放。12专项原5FAIL、修订12PASS，实际Worker写前guard语句在SQLite执行，不是Databricks执行。
- source_epoch是显式baseline切换，不自动承认跨epoch日志连续；业务当前态SQL与load_plan的文案检查项不是独立授权或真实baseline证据。新增函数与Worker补丁不意味着Cloud adapter已接通；真实部署必须写前执行全历史同等屏障，G10行级对账/空小时修正/跨epoch及回滚必验。
- adapter0.1.37独立构建/安装，9类117case受影响校验实际重跑，其余5类47case仅保留内容/来源/新鲜度；默认回归和封存结果见round97_evidence_notes.md与对应报告。官方lag HTTP200/raw/text/hash仅文档证据。
- I01–I07 OPEN、G1–G10 PENDING/evidence=null，Cloud runtime/schema/adapter写入/publish仍UNWIRED，总体NOT_ACCEPTED。

## 第98轮：schema主键覆盖校验（本地修订，不是Cloud验收）

R117已复现：直接desired_columns/evolve/publish允许空主键，pending历史声明主键缺列仍可提交覆盖。现要求非空唯一合法PK且每个A/C快照包含全部PK；保留合法复合主键、历史列乱序、目标保留列和显式history ID发布。固定Cloud输入此前已有相关拒绝校验，不能算作Cloud接线完成。10项专项修订前6FAIL/4PASS、修订后10PASS；当前证据见docs/review_evidence_20261214/round98_evidence_notes.md，真实G1–G10及I01–I07不变。

## 第99轮：数值声明映射审核

R118不再按括号前基类型自动映射参数化FLOAT/DOUBLE及ZEROFILL；要求显式reviewed override，支持普通整数显示宽度，保留Decimal/unsigned和原始schema策略。专项、原始字节重放、独立安装算法及实际离线回归见本轮证据报告；真实connector/Parquet/Delta仍待G4/G5/G6实证，不视为Cloud已实现。

## 第100轮：独立source_epoch的数仓carry隔离（R119）

- 原generation/carry窗口仅按PK/CREATE-READ世代分组，新source_epoch首条合法DELETE缺列时会取到旧epoch值。仅修订lifecycle guard不能消除此串值；不能为修补投影而禁止合法墓碑。
- 共享dwd_current_select的generation及carry窗口加入source_epoch，Worker与固定dbt load-plan同用。仍保留同epoch缺列补值、显式NULL、DELETE→CREATE/READ和回放去重；旧epoch残余键的整体处置不在本次修补范围。
- 13项专项修订前5FAIL（4项执行生成SQL的行级串值与1项load-plan结构），修订后13PASS。SQLite仅严格lowering last_value(struct,true).value/array_contains，不是Databricks语义或性能证明；实际dbt编译、独立安装wheel及封版报告另有证据。
- adapter0.1.40新制品，不覆写99及以前。G6/G9/G10/I01/I06必须在真实SQL Warehouse验证跨epoch缺列/显式NULL墓碑、same-epoch carry和baseline切换；不将本地PASS或官方文档当作Cloud通过。
- 证据：docs/review_evidence_20261214/round100_evidence_notes.md；真实验收执行计划round100_live_gate_acceptance_plan.md。I01–I07 OPEN，G1–G10 PENDING/evidence=null，总体NOT_ACCEPTED。

## 第101轮：Schema JSON Lines物理分帧（R120）

schema_ingestion原先使用str.splitlines，将JSON字符串中合法的U+0085/U+2028/U+2029拆成记录，注释和DDL被拒绝；同时将VT/FF/ASCII记录分隔/裸CR等非法JSONL分隔拆成两个有效事件，并把非法Unicode空白行静默跳过。现仅按LF物理分帧，JSON ASCII whitespace接受CRLF，保留既有ASCII空白行兼容；Unicode字符串及转义内容保持原值，非法分隔必须strict_json拒绝。

17个完整方法修订前含15个失败subtest/完整方法记录及10个error记录（不是25个独立方法）；修订后17PASS。原始bytes/独立安装包另行复验。新adapter0.1.41，不改100及以前封存。Python/Databricks官方文档只证明公开解析选项/字符串语义，不证明Cloud BOM或真实Sink事件字节。G3/G4需真实UTF8 JSONL、LF/CRLF、非ASCII注释/DDL以及非法分隔拒绝、无发布证据；I01–I07/G1–G10仍未关闭。

## 第102轮：事务BEGIN失败隔离（R121）

BEGIN命令可能已到服务端但响应丢失；原helper在清理边界外执行BEGIN，导致异常或任务中断后连接仍可复用。现对BEGIN单独捕获BaseException，尽力关闭专用连接并原样抛出主异常；不执行事务体、不重试、不发ROLLBACK/COMMIT。关闭失败不得覆盖主异常，正常commit/body失败rollback语义不变。

13方法修订前11FAIL/0ERROR/2PASS，修订后13PASS，保留最初夹具错误（10FAIL/1ERROR/2PASS）不计产品缺陷。SQLite实际启动事务后丢响应、MySQLRunStore及远端coordinator无提交反例为本地证明；不能替代真实MySQL断线/锁释放、Cloud中断恢复、Delta物理写入与发布闸门。G4/G7/G8须补充真实BEGIN响应丢失、关闭失败、无远端提交及恢复的身份/请求/台账/服务端事务证据。默认生产入口继续UNWIRED。

## 第103轮：运行时文档目录引用隔离（R122，阶段本地验收）

RuntimeSpec.document原来直接导出DirectorySpec.__dict__，即使dataclass标记frozen，编辑导出文档仍改变原bucket/root/kind和runtime摘要；显式legacy/workflow assembly也会消费改变后的目录。现仅在序列化边界复制目录字典，保持原有canonical字节、摘要、格式、资源关闭和固定批准校验。此修补不防恶意代码直接修改对象内部，不替代独立授权、InputAuthority、目录冻结或远端物理写入guard。

10方法修订前7FAIL/0ERROR/3PASS、修订后10PASS，原始bytes与独立安装0.1.43复验；默认回归及受影响实际依赖报告见round103_evidence_notes.md。本轮完成仅代表本地阶段验收；I01–I07及G1–G10仍未关闭，整体NOT_ACCEPTED。方案维持Airflow3 managed Cloud、小时加载、单done同目录、Landing Parquet与两层Delta Managed，不引入STG/Avro/分钟事件或cdc-manager就绪表。
