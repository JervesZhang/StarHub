# MySQL CDC 海外 S3 → Airflow + dbt → Databricks Delta 实现方案

> **2026-12-15 最新检查点：第103轮RuntimeSpec.document目录引用隔离R122；adapter0.1.43。专项修订前7FAIL/0ERROR/3PASS，修订后10PASS；默认回归与依赖以round103实际封版报告为准。6类101case实际重跑，另8类63case仅保留新鲜度复验，合计14类164case。真实Cloud/runtime/schema/adapter写入及publish仍UNWIRED，总体NOT_ACCEPTED；I01–I07 OPEN、G1–G10 PENDING/evidence=null。第102轮及以前为封存历史。**


> **历史第21轮状态**：21 轮本地审核/修订，242 项默认回归通过，41 项 CLOSED_LOCAL；另有14项真实依赖离线case通过，范围单独列明。I01–I07未关闭，G1–G10全PENDING，总体NOT_ACCEPTED。远程契约、MySQL台账、dbt内容校验与cur进度已有候选实现，但真实Cloud闭环未验收；DAG默认拒绝Cloud启用本地Worker。逐项证据见《海外CDC-方案与模板多轮审核验收.md》。

> **2026-12-14 最新决策（优先于参考文档旧部署前提）**：直接使用 **Airflow 3，计划采购 Cloud 托管版**；不再强制区域 EKS 自托管或 CeleryExecutor。产品、Executor、地域和 BOM 尚待采购确认。优先 Airflow → Databricks Job dbt Task → SQL Warehouse。DAG 已改为 Airflow 3 接口与显式小时 Timetable，但执行仍为 Worker 本地 dbt 原型，未完成远程主路径改造，不能上线。
> 显式小时 DataInterval 已补入接口原型，真实时序集成验收、远程 run/token/租约恢复、真实 Delta 目标核验、OAuth/Run As、质量与 artifacts/发布闭环仍需补齐。Landing/两类 ODS、单 done、Parquet、Schema 元仓与无 Manager readiness 约束保留。
> 最新部署与采购职责见同目录《海外CDC-Airflow3-Cloud采购与实施基线.md》，官方复核见《海外CDC-Airflow3-Databricks-官方文档复核-20261214.md》。第 8 节为本轮前已生成原型的事实记录，不是 Airflow 3 生产验收结论；本文各 P0 项须按新复核修订后执行。

> 修订日期：2026-12-14。
> 状态：待评审文案；初稿仅修改文档；同日多轮审核已修订本地templates和测试，尚未修改线上配置或执行真实数据库迁移。
> 已确定：**S3 Landing → ODS（binlog）→ ODS（数仓），两层均为 Delta Managed Table；小时调度；业务文件统一 Parquet；Airflow 分别检测业务/Schema 目录同目录 done；Schema 元数据引用最新 MySQL 设计；不依赖 CDC Manager 就绪表。**
> 简化结论：**每个责任小时目录只保留一个轻量 done.json，不建设独立 manifest.json，不拆分该目录的控制文件和数据文件；业务目录与 Schema 事件目录分别就绪。**

## 1. 架构与职责

业务数据链路仍是三层，不新增 STG：

```text
MySQL → Debezium / Kafka Connect → Kafka → S3 Landing（Parquet + 同目录 done.json）
  → Airflow 检测业务责任小时目录就绪
  → dbt / Databricks 加载 ODS（binlog）Delta Managed Table
  → dbt 加载 ODS（数仓）Delta Managed Table（本文 DWD）
```

Schema 链路引用国内 ingestion/evolve 分工，元数据引用最新 MySQL 设计：

```text
MySQL Schema 事件 → Kafka Schema Change Topic → S3 Schema 事件小时目录（JSON + done.json）
  → Airflow 检测 Schema 事件目录就绪
  → Airflow 调度 schema_ingestion → 海外 MySQL Schema 演进元仓
  → Airflow 调度 schema_evolve → 演进并核验 Databricks ODS（binlog）
  → 对已启用 ODS（数仓）模型按已核验 ODS Schema 演进并独立核验
```

Schema 元仓是控制元数据，不属于业务 Landing / ODS（binlog）/ ODS（数仓）分层。两条链路在业务加载前汇合：**业务目录就绪 + 所需 Schema 已采集、目标已核验**，才允许加载；不能只凭一侧成功放行。

- **CDC Manager**：实例、库表配置、Connector 生命周期、初始化与采集监控，可发布配置；其海外 MySQL 可承载 Schema 演进元仓，但 Manager 的就绪状态表/API 不作加载前提。
- **完成发布方**：分别确认业务小时和 Schema 事件小时已完成持久化、相关初始化/基线已完成，最后在各自目录写 done。
- **Airflow**：小时调度、两类 done 检测/校验、schema_ingestion/schema_evolve、加载依赖、重试、补数、超时和告警。
- **海外 MySQL Schema 元仓**：沿用引用设计保存 Schema 事件、当前/成功快照与核验后目标字段；不承载业务行数据或业务小时就绪。
- **Databricks 演进执行器**：把允许的 Schema 差异转换为 Delta DDL，执行、核验并按引用设计发布结果；不直接回放 MySQL 原始 DDL。
- **dbt / Databricks**：按已核验字段映射批读 Parquet、展开 CDC 事件、写 ODS、构建 DWD、测试与提交验证。

不创建 STG Delta，不使用文件事件通知、分钟级加载、连续 Pipeline 或 Auto Loader checkpoint。短间隔检测 done 不等于短间隔加载。

## 2. 与国内统一及现有资产处理

| 项目 | 国内 | 海外目标 |
| --- | --- | --- |
| Landing 业务格式 | OSS Parquet | S3 Parquet |
| 分层 | Landing → ODS → DWD | Landing → ODS Delta → DWD Delta |
| 调度 | Dataphin 小时任务 | Airflow 小时任务 |
| ODS 输入 | 直接读取 OSS | 直接读取 S3，不经 STG |
| 就绪 | 国内既有 Manager 机制 | Airflow 检测 S3 done |
| 原始回放 | Landing 文件 | S3 Landing 文件 |

### 2.1 Kafka 和 S3 的格式边界

业务数据在 S3 只落 Parquet，不额外保存一份 Avro，不引入“Avro Landing → Parquet Landing”的二次转换。Kafka 消息仍可沿用现有 Avro + Schema Registry 契约；消息编码不等于 S3 文件存储格式。

计划将 `templates/kafka-connector/kafka2s3-${instance_name}-${schema}.json` 的业务 `format.class` 从 Avro 改为与国内模板一致的：

```text
io.confluent.connect.s3.format.parquet.ParquetFormat
```

保留原 `topics.dir`、小时 `hr=`、分区时区和 `source.ts_ms` 契约，压缩与国内基线对齐。Schema Change JSON 旁路继续保留，这是 Schema 事件而非另一份业务数据。

当前国内 `kafka2oss` 模板已使用 Parquet，海外 `kafka2s3` 业务模板仍为 Avro；本次只记录后续改动，不修改模板。线上历史 Avro 如存在，需确定切换小时和历史回放办法；新链路默认不扫描或自动双读历史 Avro，更不能直接删除存量对象。

### 2.2 复用与非复用

- 参考国内 `templates/dataphin/cdc_ods_load/` 的责任小时、直接读文件、事件展开、混合 Schema、整小时重跑语义。
- Schema 复用国内 schema_ingestion → schema_evolve 的职责和超集演进策略；元数据定义以第 6.3 节引用的最新 MySQL 设计为准，不复制旧 StarRocks 三表或 readiness 回写。
- 旧 `stg_ingestion.py` 不作为新链路依赖；旧 `stg_to_ods.py` 只复用事件映射逻辑。
- 国内 `readiness.py`、Dataphin 队列和加载记录不变；海外 DAG 不调用其就绪判断或 finalize。
- 旧 STG/分钟级文档与模板在实施时标注历史用途，不自动删表或清理线上数据。

## 3. 小时调度与目录布局

### 3.1 小时数据区间

Airflow 每个正常 DagRun 处理一个明确业务小时 `[start, end)`。UTC 下 2026-12-14 10:00 的运行处理 `[09:00, 10:00)`，对应 `hr=2026121409`，不按实际任务启动时间推算分区。

小时结束后等待 done，再完整加载该小时，不提前加载部分文件。迟到 done 仍属于原小时运行；超时失败告警，不转为空小时。历史补数显式指定小时范围。

同一表各小时首期串行，同表同小时正常调度、重试、补数和完成版本更新互斥；不同表限流并行。跨表 DWD 等待其实际 ODS 依赖。

技术分区建议 UTC；已有 Sink 使用其他时区时先遵循实际路径契约。Sink、done、Airflow 数据区间、dbt 参数必须一致，不只修改 Manager 的配置。

### 3.2 数据与 done 同目录

不新增 `cdc_control`、manifest 目录或 revision 子目录，继续沿用业务 Topic 的小时目录：

```text
<workspace>/data_integration/cdc/<instance>/<schema>/<topic>/hr=<yyyyMMddHH>/
  ├─ <topic>+<partition>+<offset>.parquet
  ├─ <topic>+<partition>+<offset>.parquet
  └─ done.json
```

该目录既是业务输入范围，也是完成标记范围。Schema Change 保留其原有 Topic 路径，不因 done 另拆一套控制目录。

ODS 必须明确指定 `format=parquet` 并按 `*.parquet` 筛选。不能不加筛选地读取整个目录，否则 JSON 控制文件可能进入格式推断或业务读取。

候选 SQL 示意（类型、列投影和权限需在 PoC 完善）：

```sql
SELECT *
FROM read_files(
  's3://<bucket>/<hour-prefix>/*.parquet',
  format => 'parquet'
);
```

这只是普通批读，不使用 STREAM、流式表、文件到达触发或通知。读取路径固定为目标表/小时，避免递归读入其他小时。

### 3.3 Schema 事件目录也保留目录就绪

**保留第 3.2 节及第 4 节的业务数据目录就绪文案，并将相同的同目录 done 约定用于 Schema 事件目录。**不以定时列举 JSON 替代 Schema 目录完成判断，不恢复 Manager schema_readiness 依赖。

沿用现有 Schema Change Topic 的落地路径，示意：

```text
<workspace>/data_integration/cdc/schema_changes/cdc.<instance>/hr=<yyyyMMddHH>/
  ├─ cdc.<instance>+<partition>+<offset>.json
  ├─ cdc.<instance>+<partition>+<offset>.json
  └─ done.json
```

这里的 `schema_changes` 是已有独立事件 Topic 的数据目录，不是将业务控制文件从业务目录拆出去。业务 Parquet 和 Schema JSON 各自与其 done 同目录；每个目录一个 done，首期均无 manifest。

Schema 目录的 done 沿用小时、时区、revision、file_count、total_bytes、completed_at；统计对象为 Schema 事件 JSON，必须排除 done.json。schema_ingestion 也必须排除 done.json，不能直接把目录内全部 `*.json` 当 Schema 事件解析。

责任小时无 DDL 也由可靠发布方发布零事件 done；缺 done、无权限、初始 Schema 基线未完成均不能解释为“无 Schema 变化”。首次接入需要完整有效基线，仅有空小时标记不能初始化目标表。

Schema 事件目录通常按事件顶层 ts_ms 分区，业务目录按 source.ts_ms 分区；所需 Schema 小时由实际时间/来源契约解析，不机械假定二者同小时。若依赖下一小时等额外目录，必须检测相应 done 后采集；不能靠“扫描本小时和下一小时”本身证明事件完整。依赖边界尚无法证明时等待/失败，不静默放行。

数据目录 done 不代替 Schema 目录 done，Schema done 也不证明业务小时完整。两侧分别适用可靠完成后发布、冻结、修订互斥与加载前后复核的要求。

## 4. 单 done 方案与过度设计评估

### 4.1 首期不需要双控制文件

对于“同一表、同一小时、完整读取目录、原子覆盖 ODS 小时”的主场景，独立 `manifest.json` 加 `done.json` 属于可简化的设计：它引入额外对象、关联校验和发布步骤，但在小时目录可冻结的前提下，首期并不需要持久化逐文件清单。

推荐：**一个轻量 done.json + Airflow 检测到有效 done 后枚举该小时 Parquet**。done 表示上游完成，目录表示输入范围；不在 done 中塞入全量路径、逐文件哈希、源位点列表或复杂协议。

独立 manifest 只有在以下明确需求下再评估：目录无法冻结但要求固定快照、选择部分文件、跨目录输入、多个消费者须共享相同文件集合、逐文件审计/重放。即使需要文件名单，小规模也可先内嵌到同目录 done；只有名单很大且确有独立管理需求时才考虑同目录 manifest。首期不实现这些扩展。

### 4.2 轻量 done 内容

建议必需字段：

- `hour`：目标业务小时，防止错误标记放错目录。
- `timezone`：分区时区。
- `revision`：该小时完成版本，首次为 1，修订递增，不等于任务重试次数。
- `file_count`：该小时业务 Parquet 对象数量。
- `total_bytes`：这些对象的总字节数，排除 done 和其他非业务文件。
- `completed_at`：完成发布时间，使用带时区时间。

示例：

```json
{
  "hour": "2026121409",
  "timezone": "UTC",
  "revision": 1,
  "file_count": 12,
  "total_bytes": 73400320,
  "completed_at": "2026-12-14T10:05:00Z"
}
```

实例、库、表身份由固定路径和配置确定，不必每个文件重复。done 对象存在且内容校验通过就代表 complete，不额外重复 `status=complete`。首期不增加独立摘要文件、协议版本表或复杂修订目录。

相比零字节标记，这些轻量字段支持空小时、误放、目录变化和重跑版本校验。若已有可靠上游只发 `_DONE`，可按既有协议适配，不强制同时保留两个标记；是否减少统计字段须明确接受更弱的消费校验。

**文件数与总字节数只是粗粒度一致性检查，不是逐文件内容校验，也不能证明源库绝对无漏。** 相同数量/大小的对象替换可能无法被它们识别，因此发布方仍必须保证完成版本的数据不被覆写。

### 4.3 生成责任与顺序

done 必须由真正掌握完成边界的发布方生成：确认源小时范围和相关初始化完成 → 确认 Sink 数据已持久化 → 统计小时 Parquet → 最后写 done。

当前 S3 Sink 模板没有配置这套 done 发布协议，不能假定仅改 Parquet 就会自动生成所需标记。优先接现有可靠生成方；若不存在，补独立 Landing finalizer，可由独立 Airflow 生产任务承载，但不得通过 Manager readiness 状态表/接口决定完成。

加载 DAG 只检测并消费 done，不能用“小时结束、目录存在、暂时没新文件、lag 为零”自证完成并写 done。不能以定时 touch 替代完成判断。无法证明源边界、持久化和相关初始化结束时，不发布。

### 4.4 单文件简化的必要前提

- 数据先于 done 完整持久化；done 发布后，该完成版本的业务对象不再增删或覆写。
- 正常加载期间，发布方和修订任务不得修改目标小时目录。
- Airflow 在加载前记录 done 的内容/revision及对象版本或 ETag；加载后再检查标记未改变及目录统计一致，变化时不发布下游成功。
- ETag/VersionId 仅用于识别标记变化，不宣称是通用内容哈希。

S3 多个业务对象加 done 不是一个原子目录事务。前后检查是辅助保护，不能替代发布方冻结与修订互斥。若这些前提无法满足，单 done 加目录扫描不足以保证固定输入；应先修复发布流程，或再升级到固定文件名单/版本快照，而不是在消费端假装已完整。

### 4.5 空小时、迟到与修订

责任小时无事件也发布 done，`file_count=0`、`total_bytes=0`。无目录、无权限、缺失 done 和初始化未完成不能被当作空小时。接入前无责任小时由配置判定为 `not_applicable`。

正常任务重试沿用同一 revision；迟到/更正要受控更新整个小时：阻止新消费并等待已有加载退出 → 撤销有效 done → 补齐/更正数据 → 发布 revision+1 的 done → 显式重跑 ODS/DWD。

“撤销 done”是修订发布动作，不是消费者失败重试时随意删除控制文件；具体权限、互斥和恢复流程需落实。一个同目录 done 不承诺保留历史原始快照；如需恢复旧 revision，另行保留 S3 版本或业务备份，不误用旧成功记录。

发现 done 后新增数据但没有新 revision 时，应判为协议异常并告警，不静默把新增文件塞入原批次。已有 ODS 为空修订时必须原子清空旧小时，而非仅写 skipped 留下旧数据。

## 5. Airflow 就绪与执行 DAG

```text
resolve_hour_and_config_snapshot
  ├─ wait_s3_schema_done → validate_schema_done_and_json_stats
  │    → schema_ingestion（S3 JSON → 海外 MySQL 元仓）
  │    → schema_evolve_ods_binlog（Delta DDL + 核验 + 元数据发布）
  └─ wait_s3_data_done → validate_data_done_and_parquet_stats
          ↓ 两侧成功后汇合
      validate_parquet_against_verified_schema
        → run_dbt_ods_binlog
        → validate_ods_and_recheck_done
        → schema_evolve_ods_warehouse（按已核验 ODS；自身独立核验）
        → run_dbt_ods_warehouse（本文 DWD）
        → validate_dwd_and_archive_result
```

Schema 采集为实例级，演进按库/表分组；可用同一 DAG 的任务组或多个 DAG 表达上述依赖。不重复并发采集同一实例小时、不并发演进同一源表、不用两个固定启动时间代替成功依赖。业务逐表放行，不要求无关表演进失败阻断全部实例。

候选为版本匹配的 `S3KeySensor`，长等待采用受支持的 deferrable/reschedule 模式；分别检测两类目录的精确 done key，随后读取内容、枚举相应事件/业务文件，校验小时/时区/revision/文件数/总大小和访问权限。加载与 Schema 采集都排除控制文件。

不为首期检测任务持久化 manifest，也不将全量文件列表放 XCom。XCom/任务产物只传小时、目录、revision、done 身份、统计和本轮使用的 Schema 版本/核验结果引用；文件与完整字段列表留执行上下文、元仓和现有运行产物，不新增上游协议文件。

done 缺失等待；格式错误、统计不符或不可读失败。Schema 采集后和业务加载后分别复核对应 done；标记变化时不把该 attempt 作为新修订成功。ODS 成功只放行对应小时/revision 的数仓加载，并要求数仓目标 Schema 自身已核验；跨表依赖绑定其实际输入。
### 与 CDC Manager 解耦

海外 DAG/dbt 不读写 `cdc_partition_readiness`，不使用 `landing_ready/is_ready/ods_consumed`，不调用 readiness/evaluate/finalize，不以 `cdc_load_record` 作跳过或下游放行条件。

Manager 可以提供库表/主键/类型配置，但运行使用已发布配置，Sensor 不检查 Manager 就绪状态。两类 done 和所需目标 Schema 均已核验时，即使 Manager 就绪模块/状态表不可用，也能完成 ODS/DWD。Schema 元仓的 MySQL 是 schema_ingestion/schema_evolve 的明确依赖：读写 Schema 元数据和演进发布进度不等于感知业务小时就绪；不承诺整个 MySQL 元仓不可用时仍完成 Schema 采集与演进。

运行事实归 Airflow，加载证据归 dbt artifacts、Delta 提交和可选运维审计。前端可展示外部运行链接，不另造海外就绪 SoR，也不要求新增 Manager 就绪/执行表。

## 6. ODS / DWD 与数据治理

### 6.0 表类型与产品命名

明确采用 **S3 Landing → ODS（binlog）→ ODS（数仓）** 三层；ODS（数仓）对应本文 DWD 消费层及国内产品名称，不在既有三层之外新增一层。

| 层次 | 存储与表类型 | 责任 |
| --- | --- | --- |
| S3 Landing | 上游管理的 Parquet 业务文件 + 同目录 done.json | 原始落地与回放，不建立 STG Delta |
| ODS（binlog） | Unity Catalog 下的 Delta Managed Table | CDC 事件历史，完整小时幂等加载 |
| ODS（数仓） / 本文 DWD | Unity Catalog 下的 Delta Managed Table | 按消费形态构建当前态或历史数据 |

Delta 是表格式，Managed 是管理方式，二者都须明确；使用 Delta 格式不自动代表 Managed。目标表建表指定 `USING DELTA`，不指定表级 `LOCATION`；dbt 不配置使目标表变成 External Table 的显式存储路径，并在建表后核验实际表类型。

Managed 表的数据仍存储在云对象存储中，由 Unity Catalog 管理存储位置和生命周期；不复用或覆写 Kafka Sink 的 Landing 小时目录。前述“不拆控制目录和数据目录”仅针对 Landing 的 Parquet 与 done 同目录，不要求 Landing 与仓内 Delta 表共用物理目录。

两层之间由 Airflow 调度 dbt 批处理，使用目录表名读写，不以手工管理目标 S3 文件的方式实现，不恢复 STG 或分钟级文件事件加载。Managed Table 本身不代替小时幂等、CDC 排序、删除和迟到修订逻辑。

### 6.1 ODS 事件层

直接批读 Parquet，混合 Schema 显式合并/投影，旧文件缺列填 NULL。必要辅助 Spark 批处理也直接写 ODS，不落持久化原始中间表。

- `c/u/r` 取 `after`，`d` 取 `before`，保留操作码和可用源位点。
- 在结构体级选择 `after/before`，不逐字段 coalesce，避免恢复 UPDATE 主动设置的 NULL。
- 一条有效输入事件对应一条 ODS 记录，不按业务主键只留最后一行。
- tombstone 不当业务删除，未知操作/损坏文件/类型错误不得静默忽略。
- 保留源标识、事件时间/位点、S3 路径、落地小时、revision/加载批次等技术字段；完整原始事件留 S3 Parquet。

首期完整小时确定性转换后，以 Delta 单事务条件覆盖 ODS 该小时。候选 dbt `replace_where` + 小时条件，需验证 adapter 生成 SQL、首次建表、列顺序、空输入和边界。

禁止 append 重跑造成重复、按主键 MERGE ODS 抹平历史、无事务 DELETE 后 INSERT。空 done 也要验证目标为空；若有旧数据，完成原子清空后才成功。

### 6.2 DWD 与迟到保护

首期支持 `cur`，后续扩展历史模型。按业务主键和同源谱系的可验证 binlog file/position/row/事务序号收敛，不只看时间戳/文件到达顺序。保存已应用位点，删除保留标记或位点账本，防止旧 UPDATE 复活删除行。

源切换、binlog 重置、重复快照需明确关联；无法可靠排序时限制当前态发布。更正如果撤销先前错误事件，防旧 MERGE 不能自动撤销旧结果，须重算受影响主键/范围。

### 6.3 Schema 演进：引用最新元数据设计，仅补海外适配

元数据设计来源为 [评估 schema 元数据迁至 cdc_manager](codex://threads/01a26355-a0f5-7933-9b2f-13ef93deebcc)。文案和 DDL 以共享工作区的最新设计为准：

- [CDC Schema 元数据 MySQL 最小迁移设计](D:/program/databricks-cdc/cdc-manager/docs/schema_metadata_mysql_design.md)
- [MySQL Schema 元数据设计 DDL](D:/program/databricks-cdc/cdc-manager/sql/mysql_schema_metadata_design.sql)

用户将近期改造该设计文案；海外方案只引用，不另维护元数据 DDL、字段清单或不同版本的成功发布协议。**当前设计为 cdc_schema_history + cdc_schema_latest 两表，字段注册表合并到 latest.target_columns_json，不新增独立 cdc_column_registry。**引用内容当前仍是设计草案，不能当成已部署能力。

#### schema_ingestion：目录就绪后采集，写海外 MySQL

复用国内按实例采集 Schema Change JSON 的分工，但入口改为 Airflow 检测 S3 Schema 事件目录 done，不调用 Manager 的 cdc_schema_readiness 或 readiness 接口。按引用设计幂等写 history、接受有效完整源快照并更新 latest；采集不覆盖已发布成功快照或核验后的目标字段。

可靠源顺序用于防止旧事件回退当前快照；普通重试不递增元数据版本。Debezium 内部 schema history、Kafka Schema Registry、MySQL 演进元仓各有职责，元仓不替代前两者，业务 Parquet 物理 Schema 也不替代源类型/主键/时间语义。

#### schema_evolve：固定快照 → Delta DDL → 核验 → 发布

1. 按引用设计挑选待办表，固定本轮源快照和 version，不逐条执行 history.ddl_sql。
2. 将源类型/列定义映射到 Databricks Delta，目标不存在时创建 Managed Table；目标存在时与实际结构比较，执行允许的差异。
3. 读取实际目标结构及执行结果核验，成功后按引用设计发布 target_columns_json、成功源快照/evolved_version 与本轮可归属历史审计；不能仅凭 DDL 已提交判成功。
4. 新版本在执行期间到达时，只发布本轮固定版本，不将当前 latest 直接复制为“已成功”。MySQL 发布与 Delta DDL 非跨系统事务；响应丢失/发布失败依据实际结构和已有运行证据幂等对账，不要求或另建跨库事务。
5. ODS（数仓）按已核验 ODS（binlog）字段及其模型配置演进，并独立核验。latest.evolved_version 表示引用设计中的单 ODS 目标进度，不证明所有数仓消费表成功；数仓成功依赖由 Airflow、实际目标检查及现有配置/运行证据表达，不扩展该设计为多目标状态平台。

同一源表演进、业务加载和补数避免并发修改 Schema。目录 done.revision、元仓 version/evolved_version 和 Delta 提交版本各自独立，不用任意一个版本号替代另外两个。

#### 演进策略与数据读写边界

沿用国内“只加不减、超集演进”的安全策略；以下为海外执行策略，不声称数据库自动支持所有变更：

| 源变化 | 首期处理 |
| --- | --- |
| 新增列 / 新表 | 有有效完整基线和可映射类型时自动处理；新增目标列允许历史缺值，旧文件缺列显式 NULL |
| 类型兼容加宽 | 仅白名单且目标版本实测支持时自动处理；否则审批后转换/重建，不全局开启任意自动类型演进 |
| 源删列 | 不自动 DROP 目标，保留超集列；按缺列规则处理，不自动清除已有历史值 |
| 源收窄 | 不收窄目标；能安全写入既有较宽类型时明确保留并记录，语义不兼容则阻断 |
| 重命名 / 主键 / 时间语义 / 不兼容类型变化 | 不按列集合猜测映射；审批、显式规则和必要回填/重建后发布 |
| DROP / TRUNCATE | 记录源事件并走明确退役/清空策略；不自动删除或清空两层 Delta 表 |

同一小时可含多种 Parquet Schema，按物理 Schema 分组/显式投影到已核验目标字段；不能指望单次宽松推断、SELECT * 或 Delta 自动加列解决类型冲突。字段存在但值为 NULL 不等于字段缺失，UPDATE 主动设置 NULL 不得被旧值/default 覆盖。新列的历史业务值不会因加列自动回填。

首期将兼容超集场景映射到已核验目标；历史 Parquet 仍作为输入结构证据。引用设计面向最新结构收敛，不承诺只靠 latest 或按时间清理的 history 还原任意历史小时语义。历史遇到重命名、同名列语义重用或 TIMESTAMP/DATETIME 改变等，须恢复可证明的历史映射或受控重建，不能套最新 source_type 猜测旧数据，也不为此预建另一套历史版本表。

### 6.4 失败、对账与补数

Delta 提交、测试和 Airflow 状态不是同一事务。已提交但响应/归档失败时，依据小时、revision、所用 Schema、代码、run、提交和测试证据对账，不确定则幂等重跑；测试失败不放行 DWD。

历史补数逐小时检测对应业务 done 和所需 Schema 目录 done，使用已核验映射；历史缺 done 由可靠发布方补发，不由消费者伪造。全量重建为 S3 → 影子 ODS → 影子 DWD。S3 留存/归档覆盖最长恢复窗口，超出窗口先恢复对象或重新初始化。

## 7. 工程范围、分期和验收

| 范围 | 拟实施内容 |
| --- | --- |
| 海外 S3 业务 Sink 模板 | 改 Parquet，与国内保持小时分区/格式语义；不双存 Avro |
| 完成发布方 / 可选 finalizer | 业务及 Schema 目录各自同目录 done、空小时、可靠完成、修订互斥；均无 manifest |
| `templates/airflow/` | 小时 DAG、两类 done Sensor、schema_ingestion/schema_evolve、统计/Schema 校验、dbt 调用、补数与告警 |
| `templates/dbt/databricks_cdc/` | S3 Parquet → ODS、ODS → DWD、小时覆盖、Schema 宏和测试 |
| `templates/databricks/` | Delta 演进执行器、批处理 Job、核验/对账辅助，无 STG/分钟级 Pipeline |
| 海外 MySQL Schema 元仓 | 直接按引用设计改造和部署，不在本方案重定义表结构 |
| Manager / 前端 / 文档 | 海外接入参数、配置和外部运行入口；国内 readiness 保持兼容 |

明确不做：独立控制目录、首期 manifest、双格式业务 Landing、STG、分钟级加载、Manager readiness 同步/finalize、依赖 MySQL 业务小时加载成功记录的消费闸门；Schema 元数据及演进成功核验仍是必要依赖。

- **P0**：验证两类 done 生成方与小时关联、目录冻结/修订互斥、引用元数据设计与海外部署适配、Delta 演进核验/发布、Parquet 混合 Schema、控制 JSON 排除、小时原子覆盖/空输入、版本和权限。
- **P1**：两类小时 done 检测、Schema JSON → MySQL ingestion、Delta evolve 与直接 ODS、执行归档和告警。任一责任目录无可靠 done 发布不能验收就绪。
- **P2**：DWD、迟到/更正、历史补数、对账、资源限流和影子重建，不恢复分钟链路。

必测：Schema JSON 与 done 同目录且控制文件不参与采集；空 Schema 小时和缺基线区别；业务/Schema 两侧独立就绪；采集失败/演进未核验不放行；元仓版本并发到达与幂等发布；ODS 演进成功不冒充数仓演进成功；同目录 Parquet 和 done 仅业务文件被读取；不生成独立 manifest；空小时与无权限区别；统计不符/标记变化不放行；发布前数据未完成不发 done；同修订不可覆写；修订和加载互斥；同小时重跑/空修订清旧数据；混合 Schema 与 UPDATE NULL/DELETE；DWD 迟到/更正/重复快照；Manager readiness 不可用仍可运行；国内回归不变。

## 8. 待确认项与技术依据

已确定：三层、小时批、Parquet、同目录、两类目录由 Airflow 检测、Schema S3 → MySQL 元仓 → Delta evolve、直接引用最新元数据设计、Manager 就绪解耦。建议首期每个责任目录只保留一个轻量 done，不生成独立 manifest。待确认：引用设计近期改造的发布基线与海外部署、两类 done 生成责任方及可靠闭合证据、冻结/修订协调、已有 Avro 切换点、分区时区、S3 留存、部署身份和版本、DWD 首期范围、文件数量/SLO/资源预算。

仓库复核（2026-12-14）：国内 S3/OSS Sink 已为 `ParquetFormat`；本次海外业务 Sink 模板由 AvroFormat 改为同一 ParquetFormat，不新增 Avro 业务存储。Dockerfile 默认 Confluent 7.7.0、S3 Sink 10.5.25、Debezium 2.7.4.Final，不等同于线上实际版本。此前搜索工具未取得内容；本轮经批准直接 HTTPS 访问官方站点，已核对当前官方文档能力，但**没有完成实际版本组合或云端集成认证**。

文档参考名称：Confluent S3 Sink Configuration Reference、Databricks read_files table-valued function、Airflow Amazon provider S3 sensors。单 done 是否足够属于本方案的工程取舍，不是这些工具自动提供的端到端完整性保证。Delta DDL/类型加宽及 dbt Schema 处理也须按实际版本验证；元数据设计未实施前不宣称 Schema 链路可运行。

### 8.1 本次生成的工程模板与官方复核

工程入口 `templates/databricks/README.md`；当前官方文档复核摘要与官方地址记录于 `templates/databricks/official_doc_review.json`。新增：

- `templates/databricks/overseas_cdc/schema_ingestion.py`：Schema JSON Lines → 引用的两表元仓，保留国内 event_id 算法；短事务、防可靠源坐标回退；无 Manager readiness。
- `templates/databricks/overseas_cdc/schema_evolve.py`：固定 A/V/C、Delta Managed 加列/注释及超集、物理核验、固定版本发布和明确 history.id 审计；不自动类型加宽或语义迁移。
- `templates/databricks/sql/`：实际生成的 ODS 小时 SQL、空小时 SQL、ODS（数仓）cur SQL 示例；动态生成器为 `loading_sql.py`。
- `templates/dbt/databricks_cdc/`：两模型与 `cdc_replace` 自定义 materialization，直接生成 `INSERT ... REPLACE WHERE`，不依赖 adapter 默认增量策略。
- `templates/airflow/overseas_cdc_hourly.py`：小时 DAG Factory / Stage Operator、两类 exact-key done Sensor、目录首次固定及跨阶段复核；默认 reschedule，不使用 deferrable/check_fn 作为兼容假设。
- `templates/databricks/tests/test_overseas_cdc.py`：本地契约测试；不代表 Airflow/dbt/Databricks/S3 集成已验收。

官方当前文档确认 ParquetFormat 与 BACKWARD 等配置；`read_files` 支持 Parquet/glob/schema（DBR 13.3 LTS+）；Delta `REPLACE WHERE` 原子条件覆盖（12.2 LTS+，column list 19+）；`S3KeySensor` API；dbt Databricks 内置 replace_where 行为依赖 adapter/runtime。模板采用 exact-object 逐文件 footer 检查与显式投影、不用 glob 合并推断、不使用 REPLACE WHERE column list；dbt 显式 materialization 需 P0 检查实际生成 SQL。空输入清旧小时虽有官方语义依据，仍须实际 warehouse 验证。

**新增必须确认的部署阻断条件：**

1. done 发布方未实现；外部目录冻结/修订与所有消费阶段互斥，统计摘要不能取代事务快照。
2. Schema 顶层 ts_ms 与业务 source.ts_ms 的小时关联和基线覆盖必须证明；默认同小时仅为候选映射，可显式补数 schema_hour，不声称扫描相邻目录就能证明完成。
3. Sink BACKWARD 若将缺列补为 NULL，footer 无法证明事件级 presence，必须验证旋转/同 Schema 文件保真或补充事件级证据；模板默认阻止加载，不能仅打开配置绕过。
4. 数仓首期为保留完整 ODS 历史的 `cur` 全历史重建（按源位置排序、present-NULL struct、CREATE/READ 代际、DELETE tombstone、原子全表替换）。解决更正/空旧小时残留，但依赖完整基线与未被清理的连续历史，不适合作为未经成本验证的长期大规模优化方案；其他模式与受影响 PK 增量重建待后续。
5. 示例配置版本和所有安全开关默认未确认；依赖清单是候选范围非测试 lock。旧原型的 Airflow 2.x 组合不再作为海外主路径批准基线。须先按 Airflow 3 Cloud / Databricks Job dbt Task 重构，核对供应商的 core/Python/Provider BOM，分别锁定编排和 Job/adapter 环境及 SQL Warehouse 能力，并完成全部集成验收；不允许仅替换版本后启用。

工程模板不改写共享元数据设计、不新增 readiness/load-record 表、不生成 STG/分钟 Pipeline。更多运行、秘密变量、补数、失败恢复与 P0 事项见工程 README。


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
- 独立证据：[第59轮检查点](review_evidence_20261214/round59_evidence_notes.md)；本地证据摘要不等于认证、不可篡改存储或采购验收批准。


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
