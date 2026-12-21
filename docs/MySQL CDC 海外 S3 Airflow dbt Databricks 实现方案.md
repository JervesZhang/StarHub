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