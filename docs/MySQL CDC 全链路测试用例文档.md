# MySQL CDC 与 StarHub 全链路验收

下面是现行验收要求，尚未执行。海外用例按[海外入湖契约与实施计划](./海外入湖契约与实施计划.md)执行。记录环境、配置版本、任务、责任区间、运行 ID、输入对象、提交版本、发布证明和账本结果。缺少实现时标为阻断，不能据此登记通过。

## 海外验收矩阵

| 编号 | 操作与故障注入 | 必须观察到的结果 |
| --- | --- | --- |
| H01 | 发布、改调度、停用共享实例的一项引用 | 区分审批和发布 202，追踪版本、cron 和暂停状态，其他有效引用不受影响 |
| H02 | JDBC 表与 SQL 各跑全量、增量，覆盖跨时区、日周月边界 | 按责任窗口写分区 Parquet，统计无误后首次发布 done，加载读取 Landing。只有执行快照时不放行 |
| H03 | JDBC 中断在文件写完但未发布、已发布但未加载两个时点 | 未关闭不消费，已关闭只复用，无重复抽取覆盖 |
| H04 | 旧基线存在且本小时加列，业务先到。分别模拟 Schema 缺失、失败、隔小时和错实例 | 均不得写业务目标。原小时 Schema 成功后才能按新列加载 |
| H05 | 无 DDL、无业务数据、初次无基线分别测试 | 合法空小时仍有对应标记和成功证明。缺基线、无权限、漏文件不得当作空成功 |
| H06 | 两次并发关闭、重复评估、迟到 push、升版、额外对象、统计不一致 | 首次关闭后原 ETag 和时间保持不变，冲突拒绝并告警，不能通过撤销重发恢复 |
| H07 | di/df 的 24 小时中缺一个或签名错误 | 阻断日加载，补齐合法上游证明后原日恢复 |
| H08 | Databricks 返回成功但缺提交、签名、产物或质量核验 | 不发布成功，不允许账本写 ok |
| H09 | CDC 两层、JDBC、采集分别正常执行、明确失败、空输入 | 最终 Task 向 Manager 上报。层级、模式、分区、行数与证明一致，失败不记零行成功 |
| H10 | Delta 提交且 S3 签名回执核验通过后，断开 Manager 或丢弃已提交回写的应答，再走完成快速返回或 repair | 数据成功证明保留。未收到持久化确认前 Task 不得成功，重试耗尽时失败。恢复只补账，收到同一成功结果的确认后 Task 才成功。Delta 版本、done 和统计不重复，旧失败不覆盖成功 |
| H11 | 错误服务身份、跨中心、错目标和重复回执 | 非授权或不匹配结果拒绝并留审计，同一合法执行重复回写返回原结果 |
| H12 | 重复快照、更新为 NULL、DELETE、删除后重建、注释变更 | 事件层与各模式按原主键及顺序语义收敛，物理结构及注释逐层核验 |

## 国内验收矩阵

| 编号 | 场景 | 必须观察到的结果 |
| --- | --- | --- |
| C01 | 库级与共享 Source 加表、位点未持久化、init 重跑 | 增量 no_data 与 initial_only 分离，未确认增量位点不得开始快照，只清本轮 init 位点 |
| C02 | 新建 Dataphin 任务，模拟 ingestion 失败 | 两层直接依赖实例 ingestion，无独立 evolve 前置。上游失败两层均阻断 |
| C03 | 新列、加宽、主键变化、Comment、单模式演进失败 | MySQL 历史与当前版本可核对，加载前核验 StarRocks，各层成功快照独立，失败不覆盖成功 |
| C04 | ODS 延迟、空小时、重载 | DWD 按表等待 ODS 账本，周期评估或 finalize 锁存。重载失效旧记录后按 ODS、DWD 顺序恢复 |

## 历史用例库（2026 年 5 月）

以下原编号用于追溯场景。STG、Auto Loader、Delta 元仓、旧参数和手工信号用例不参与现行通过率。需要复用时按上表重新定义输入和预期。

> **关联文档**：《MySQL CDC 全链路生产实践》《Mysql CDC 全量初始化&校正方案》《MySQL CDC Schema Comment 同步方案》《Confluent Schema Registry 兼容性策略详解》  
> **测试范围**：MySQL binlog → Debezium → Kafka（Avro + Schema Registry）→ S3 → Databricks Lakeflow Spark Declarative Pipelines STG → ODS  
> **测试环境基线**：`instance = mysql-a`，`database = bigdata_test`，`topic.prefix = cdc.mysql_a`  
> **编写日期**：2026-05-06  
> **最近修订**：2026-05-13

---

## 目录

1. [测试前置条件](#1-测试前置条件)
2. [阶段 A 测试用例：Binlog 采集（Debezium → Kafka → S3）](#2-阶段-a-测试用例binlog-采集debezium--kafka--s3)
3. [阶段 B 测试用例：STG层（S3 → Delta）](#3-阶段-b-测试用例stg层s3--delta)
4. [阶段 C 测试用例：ODS层（STG → 事件流投影）](#4-阶段-c-测试用例ods层stg--事件流投影)
5. [全量初始化/增量校正及方案验证用例](#5-全量初始化增量校正及方案验证用例)
6. [Schema 演进测试用例](#6-schema-演进测试用例)
7. [异常与恢复测试用例](#7-异常与恢复测试用例)
8. [端到端集成测试用例](#8-端到端集成测试用例)
9. [性能与稳定性测试用例](#9-性能与稳定性测试用例)
10. [Schema Comment 同步与元数据链路用例](#10-schema-comment-同步与元数据链路用例)
11. [附录 A：测试数据准备 SQL](#附录-a测试数据准备-sql)
12. [附录 B：验证 SQL 模板（Databricks 侧）](#附录-b验证-sql-模板databricks-侧)
13. [附录 C：测试结果记录模板](#附录-c测试结果记录模板)
14. [附录 D：测试用例统计](#附录-d测试用例统计)

---

## 新增修订要点（2026-05-13）

* 新增双 Connector 全量初始化、Connector 复用、offset 清理相关用例
* 新增 Schema Comment 侧链路与元数据同步用例
* STG / ODS 分区统一修订为 `__s3_part_dt` + `__s3_part_hr` 二级分区
* 补充 External Location / External Volume、权限、路径一致性验证
* 补充 Schema Registry 高级兼容策略、409 恢复、预检 API、subject 级覆盖用例
* 补充类型加宽、破坏性 DDL、Full Refresh、异常恢复场景
* 新增 Blocking Snapshot（阻塞式快照）测试用例，覆盖零侵入信号触发、streaming 暂停恢复、一致性保证

---

## 0. 测试执行说明

### 0.1 优先级定义

| 优先级 | 定义 | 执行建议 |
| --- | --- | --- |
| P0 | 核心主链路、上线阻断项、数据正确性与可恢复性关键路径 | 每次版本变更必测 |
| P1 | 高价值增强场景、典型异常恢复、常见扩展能力 | 每次回归建议执行 |
| P2 | 低频场景、兼容性补充、长稳与运维增强项 | 里程碑或专项测试执行 |

### 0.2 推荐执行批次

| 批次 | 覆盖范围 | 建议包含用例 |
| --- | --- | --- |
| Smoke | 快速验证主链路是否可用 | P-01 ~ P-12、A-SC-01 ~ A-SC-05、A-SK-01 ~ A-SK-03、B-AL-01 ~ B-AL-07、C-EP-01 ~ C-EP-09、C-OP-01 ~ C-OP-05、E2E-01 ~ E2E-06 |
| Regression | 版本发布前完整回归 | 全部 P0 + 关键 P1（Schema 演进、全量初始化、异常恢复） |
| Extended | 大版本、架构调整、专项验证 | 全量用例 + P2 + 长稳/性能/Schema Comment 侧链路 |

### 0.3 通用验收口径

* 除非用例明确允许重复，默认以“无丢失、无错序、无异常失败”为通过标准
* 对 ODS 事件流类用例，不以“同主键仅一行”为通过条件，而以“事件完整保留、排序可追溯”为准
* 对全量初始化、增量校正、重复快照类用例，ODS 允许出现重复语义事件；最终一致性应以下游 DWD 或当前态校验为准
* 对 Schema 演进类用例，应同时检查上游注册、S3 文件、STG 演进、ODS 投影四个层面，不仅检查单点结果
* 对异常恢复类用例，除检查状态恢复外，还应补充“恢复期间是否丢数、是否重复、是否需要人工介入”三项结论

### 0.4 术语约定

| 术语 | 含义 |
| --- | --- |
| 全量 connector | 指 `snapshot.mode=initial_only` 的临时 connector |
| 增量 connector | 指 `snapshot.mode=initial` 的长期运行 connector，负责捕获 binlog 增量 |
| STG | 原生 CDC 事件落地层，保留 `before/after/op/source` 嵌套结构 |
| ODS | 事件流投影层，业务列打平，不做主键合并 |
| 最终一致 | 允许中间重复，但不允许最终丢失 |

---

## 1. 测试前置条件

### 1.1 环境准备检查表

| 序号 | 检查项 | 验证方法 | 预期结果 |
| --- | --- | --- | --- |
| P-01 | MySQL 实例可达，binlog 格式为 ROW | `SHOW VARIABLES LIKE 'binlog_format'` | 返回 `ROW` |
| P-02 | MySQL 存储引擎为 InnoDB | `SHOW TABLE STATUS` | 目标表为 InnoDB |
| P-03 | MySQL CDC 用户权限完备 | `SHOW GRANTS FOR 'cdc_user'@'%'` | 包含 SELECT、REPLICATION SLAVE、REPLICATION CLIENT |
| P-04 | Kafka 集群可达，Broker 消息上限配置就绪 | 检查 `message.max.bytes`、`replica.fetch.max.bytes`、`socket.request.max.bytes` | 三值对齐 |
| P-05 | Schema Registry 可用 | `GET /subjects` | HTTP 200 |
| P-06 | Kafka Connect Worker 启动且 Avro 转换器配置正确 | `GET /connectors` | HTTP 200；无 converter 报错 |
| P-07 | S3 Bucket 存在且 Source / Sink 有访问权限 | `aws s3 ls s3://your-bucket/cdc/` | 无权限错误 |
| P-08 | Databricks Workspace 可达，Unity Catalog 可用 | `SHOW CATALOGS` / 测试查询 | 正常返回 |
| P-09 | External Location 已配置 | `DESCRIBE EXTERNAL LOCATION` | 配置可读 |
| P-10 | External Volume 已配置 | `SHOW VOLUMES` | 目标 Volume 存在 |
| P-11 | 测试库表已创建 | `SHOW TABLES IN bigdata_test` | 包含 `orders`、`event_log` |
| P-12 | 测试数据已插入 | `SELECT COUNT(*) FROM bigdata_test.orders` | ≥ 2 |

---

## 2. 阶段 A 测试用例：Binlog 采集（Debezium → Kafka → S3）

### 2.1 命名约定验证

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| A-NM-01 | Topic 命名符合规范 | Source Connector 已启动 | 1. `kafka-topics --list` 过滤 `cdc.mysql_a` | Topic 为 `cdc.mysql_a.bigdata_test.orders`、`cdc.mysql_a.bigdata_test.event_log` | P0 |
| A-NM-02 | Schema Registry Subject 命名正确 | Topic 有数据写入 | 1. `GET /subjects` | 包含 `cdc.mysql_a.bigdata_test.orders-value`、`cdc.mysql_a.bigdata_test.event_log-value` | P0 |
| A-NM-03 | S3 路径含实例段与库段 | S3 Sink 运行 | 1. `aws s3 ls s3://your-bucket/cdc/mysql-a/bigdata_test/` | 路径形如 `.../mysql-a/bigdata_test/cdc.mysql_a.bigdata_test.orders/hr=yyyyMMddHH/` | P0 |
| A-NM-04 | 多实例同名库不冲突 | 另建 `mysql-b` 实例，同有 `bigdata_test` 库 | 1. 部署 `topic.prefix = cdc.mysql_b` 的 Source 2. 检查 Topic/S3 路径 | mysql-a 与 mysql-b 命名完全隔离 | P1 |

### 2.2 Debezium Source Connector

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| A-SC-01 | Connector 正常启动 | MySQL 可达，Connect Worker 运行 | 1. POST Source Connector 2. 查询 status | connector 与 task 均为 RUNNING | P0 |
| A-SC-02 | `snapshot.mode=initial` 产生 `r` 事件 | 首次启动，无历史 offset | 1. 消费最早消息 2. 检查 `op` 字段 | 快照阶段消息 `op='r'` | P0 |
| A-SC-03 | 快照完成后切换为 binlog 增量 | 快照已结束 | 1. 源端 INSERT 2. 消费最新消息 | 新消息 `op='c'` | P0 |
| A-SC-04 | UPDATE 产生正确 Envelope | 增量模式运行 | 1. UPDATE `orders` 2. 检查 `before/after` | `op='u'`，前后值正确 | P0 |
| A-SC-05 | DELETE 产生正确 Envelope | 增量模式运行 | 1. DELETE `event_log` 2. 检查消息 | `op='d'`，`before` 非空、`after` 为空 | P0 |
| A-SC-06 | 主键表 Key 正确序列化 | `orders` 有数据 | 反序列化 Topic Key | Key 中包含 `order_id` | P1 |
| A-SC-07 | 无主键表 Key 为 null | `event_log` 有数据 | 反序列化 Topic Key | Key 为 null | P1 |
| A-SC-08 | schema history topic 含实例隔离 | Connector 启动 | 过滤 `schema-changes` 相关 topic | 存在 `schema-changes.mysql_a.bigdata_test`，不与其它实例共用 | P0 |
| A-SC-09 | 多种 MySQL 类型映射正确 | `orders` 含多类型字段 | 消费消息检查 schema | Decimal、Datetime、JSON、Enum、Varbinary 等映射符合预期 | P1 |
| A-SC-10 | `tasks.max=1` 下仅单 task 运行 | Connector 已部署 | `GET /tasks` | 仅 task-0 存在 | P2 |
| A-SC-11 | `schema_only` 模式不产出历史 r 行 | 部署 `snapshot.mode=schema_only` connector | 启动后直接检查 topic | 不产出历史数据行，仅后续增量进入 topic | P0 |
| A-SC-12 | `when_needed` 在位点失效后可触发恢复 | 模拟旧位点 binlog 丢失 | 重启 connector 并观察恢复策略 | 根据配置进入恢复/再快照流程 | P1 |
| A-SC-13 | `include.schema.comments=true` 生效 | 已开启 schema comments | 执行带 COMMENT 的 DDL 并检查 schema change topic | comment 信息存在于 schema change 消息中 | P1 |

### 2.3 S3 Sink Connector

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| A-SK-01 | S3 Sink 正常启动 | Topic 有数据 | POST S3 Sink 并检查状态 | RUNNING，无 ERROR | P0 |
| A-SK-02 | 文件格式为 Avro | Sink 运行一段时间 | 下载对象并用 avro-tools 解析 | 文件为 `.avro` 且可正常解析 | P0 |
| A-SK-03 | 时间分区目录为 `hr=yyyyMMddHH` | Sink 运行 | 查看 S3 路径结构 | 小时单层目录正确 | P0 |
| A-SK-04 | 时间戳使用 `source.ts_ms` | 已知 INSERT 时间 | 检查文件落入目录小时 | 与数据库变更时间对应 | P1 |
| A-SK-05 | `flush.size` 控制单文件大小 | 配置 `flush.size=20000` | 批量写入 > 20000 行 | 单文件记录数受控 | P1 |
| A-SK-06 | `rotate.interval.ms` 控制时间轮转 | 低频写入 | 等待 > 60s | 超时后生成新文件 | P1 |
| A-SK-07 | `rotate.schedule.interval.ms` 生效 | 已配置 schedule rotate | 停止写入并等待 | 有缓冲数据时按计划轮转 | P2 |
| A-SK-08 | `behavior.on.null.values=ignore` 生效 | DELETE 后含 tombstone | 检查 S3 文件 | tombstone 不落地 | P1 |
| A-SK-09 | `topics.regex` 自动覆盖新增表 Topic | 新增表已被 Source 覆盖 | 新建表并写入数据 | 新表数据落入 S3 | P1 |
| A-SK-10 | `schema.compatibility=BACKWARD` 与 Registry 策略协同 | Sink 运行中 | 检查 Sink 配置与日志 | 写入正常，无 schema 轮转异常 | P1 |
| A-SK-11 | S3 对象路径与 Databricks Volume 根一致 | External Volume 已创建 | 对比 `topics.dir` 与 `/Volumes/...` 根路径 | Databricks 读取根与 S3 路径对齐 | P0 |

### 2.4 Schema Registry 验证

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| A-SR-01 | Subject 注册成功 | Source Connector 运行 | `GET /subjects/.../versions` | 至少存在 version 1 | P0 |
| A-SR-02 | Schema 含 Debezium Envelope 结构 | Subject 已注册 | 查询最新 schema | 含 `before`、`after`、`op`、`source`、`ts_ms` | P0 |
| A-SR-03 | 兼容性策略为 BACKWARD | Registry 已配置 | `GET /config/<subject>` | subject 级或全局为 BACKWARD | P0 |
| A-SR-04 | ADD COLUMN 后新版本注册成功 | 原 schema 已存在 | ADD COLUMN 并写入新数据 | 新 version 注册成功 | P0 |
| A-SR-05 | subject 级覆盖优先于全局 | 全局与 subject 兼容策略不同 | 分别查询 global 与 subject config | subject 级生效 | P0 |
| A-SR-06 | 兼容性预检 API 正常工作 | 构造新 schema | 调 `/compatibility/.../latest` | 返回 `is_compatible=true/false` | P1 |
| A-SR-07 | 409 错误体包含 errorType | 制造不兼容 schema | 观察 409 响应 | 可见 `TYPE_MISMATCH`、`READER_FIELD_MISSING_DEFAULT_VALUE` 等明细 | P1 |
| A-SR-08 | 临时设为 NONE 后可恢复注册 | 发生 409 失败 | 1. PUT subject=NONE 2. 重启 connector 3. 恢复 BACKWARD | schema 成功注册，链路恢复 | P0 |

---

## 3. 阶段 B 测试用例：STG层（S3 → Delta）

### 3.1 Auto Loader 与 Volume 基础功能

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| B-AL-01 | STG 表正常创建 | Lakeflow Spark Declarative Pipelines 启动 | 检查 Catalog | 存在 `stg_bigdata_test__orders_mysql_a_rt` | P0 |
| B-AL-02 | Avro 文件正确摄入 STG | S3 上有 Avro 文件 | 查询 STG 行数 | 行数与落地记录相符 | P0 |
| B-AL-03 | 保留原生 CDC Envelope 嵌套结构 | STG 有数据 | `DESCRIBE` / 抽样查询 | 顶层保留 `before`、`after`、`op`、`source` 等 | P0 |
| B-AL-04 | `__ingest_ts` 字段存在 | STG 有数据 | 查询字段值 | 为合理 timestamp | P0 |
| B-AL-05 | `__s3_part_dt` 由路径正确解析 | STG 有数据 | 查询 distinct dt | 日期与 `hr=yyyyMMddHH` 前 8 位对应 | P0 |
| B-AL-06 | `__s3_part_hr` 由路径正确解析 | STG 有数据 | 查询 distinct hr | 小时与 `hr=yyyyMMddHH` 后 2 位对应 | P0 |
| B-AL-07 | STG 按 `__s3_part_dt`,`__s3_part_hr` 分区 | STG 已创建 | `DESCRIBE DETAIL` | `partitionColumns=["__s3_part_dt","__s3_part_hr"]` | P0 |
| B-AL-08 | load 路径指向 Topic 根目录 | 检查 Pipeline 代码 | 验证 `.load()` 目标路径 | 不直接指向某个 `hr=` 子目录 | P0 |
| B-AL-09 | `cloudFiles.format=avro` 生效 | 检查 Pipeline 代码 | 检查 Auto Loader 配置 | format 为 avro | P0 |
| B-AL-10 | 新增 S3 文件可增量消费 | 首批数据已入 STG | 再写入新文件并等待下一批次 | STG 中新增对应记录 | P0 |
| B-AL-11 | `maxFilesPerTrigger` 限制单批文件量 | 配置 `1000` | 一次性写入 >1000 文件 | 单批处理不超过配置值 | P2 |
| B-AL-12 | External Volume 权限与路径一致 | Volume 已创建 | 使用 `/Volumes/...` 查询 | Databricks 通过 Volume 可稳定读取数据 | P1 |

### 3.2 STG 数据完整性

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| B-DI-01 | INSERT 事件完整性 | 源端已 INSERT | 检查 STG | 存在 `op='c'` 行，业务值正确 | P0 |
| B-DI-02 | UPDATE 事件完整性 | 源端已 UPDATE | 检查 STG | 存在 `op='u'` 行，前后值正确 | P0 |
| B-DI-03 | DELETE 事件完整性 | 源端已 DELETE | 检查 STG | 存在 `op='d'` 行 | P0 |
| B-DI-04 | 快照事件 `op='r'` 正确摄入 | 已做初始快照 | 查询 STG | 存在 `op='r'` 行 | P0 |
| B-DI-05 | `source.ts_ms` 有效 | STG 有数据 | 查询 `source.ts_ms` | 为合理毫秒时间戳 | P1 |
| B-DI-06 | `source.file`、`source.pos` 有效 | STG 有增量数据 | 查询 source 元字段 | file 非空，pos 为正整数 | P1 |
| B-DI-07 | ADD COLUMN 后 `after/before` 嵌套结构扩展 | 已完成加列测试 | 查询 STG schema | `after` / `before` 内新增字段出现 | P0 |
| B-DI-08 | Auto Loader 类型加宽配置生效 | 已开启 `addNewColumnsWithTypeWidening` | 进行类型加宽并观察 STG | STG 可吸收可兼容加宽变更 | P1 |

### 3.3 Lakeflow Spark Declarative Pipelines 运行模式

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| B-PM-01 | Continuous 模式持续推进 | STG Pipeline 为 Continuous | 观察多批次推进 | 连续消费，无人工触发 | P0 |
| B-PM-02 | Triggered 模式按 checkpoint 消费增量 | STG Pipeline 为 Triggered | 两次触发 Run 并写入新数据 | 第二次 Run 消费首次 Run 后增量 | P0 |
| B-PM-03 | Triggered + Jobs cron 调度稳定 | 已配置 cron | 等待多次调度 | 每次 Run 成功，数据不丢失 | P1 |
| B-PM-04 | 两次 Triggered Run 之间无数据丢失 | Triggered 模式 | Run1→写新数据→Run2 | Run2 含全部新增数据 | P1 |
| B-PM-05 | Full Refresh 后 STG 可重建 | 允许执行 Full Refresh | 触发 Full Refresh | 以 S3 全量重建 STG | P1 |

---

## 4. 阶段 C 测试用例：ODS层（STG → 事件流投影）

### 4.1 事件流投影基础

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| C-EP-01 | ODS 表正常创建 | ODS Pipeline 启动 | 检查 ODS Schema | 存在 `ods_bigdata_test__orders_mysql_a_rt` | P0 |
| C-EP-02 | 业务列打平到顶层 | ODS 有数据 | `DESCRIBE` | 顶层含 `order_id`、`order_no`、`status` 等业务列 | P0 |
| C-EP-03 | 元数据列命名正确 | ODS 有数据 | 检查列名 | 含 `__cdc_op`、`__cdc_ts`、`__cdc_seq`、`__ingest_ts`、`__s3_part_dt`、`__s3_part_hr` | P0 |
| C-EP-04 | `__cdc_op` 值正确 | 各操作类型已产生 | 查询 distinct | 包含 `r/c/u/d` | P0 |
| C-EP-05 | `__cdc_ts` 取自 `source.ts_ms` | STG/ODS 有数据 | 对比 STG 与 ODS | 数值一致 | P0 |
| C-EP-06 | `__cdc_seq` 由 `file+pos` 构造 | ODS 有增量数据 | 查询 `__cdc_seq` | 格式正确，可排序 | P0 |
| C-EP-07 | `__s3_part_dt` 自 STG 透传 | STG/ODS 均有数据 | 对比同一事件分区日期 | 值一致 | P0 |
| C-EP-08 | `__s3_part_hr` 自 STG 透传 | STG/ODS 均有数据 | 对比同一事件分区小时 | 值一致 | P0 |
| C-EP-09 | ODS 按 `__s3_part_dt`,`__s3_part_hr` 分区 | ODS 表已创建 | `DESCRIBE DETAIL` | 二级分区正确 | P0 |

### 4.2 INSERT / UPDATE / DELETE 投影正确性

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| C-OP-01 | INSERT 业务列来自 `after` | STG 有 `op='c'` | 查询 ODS | 字段值与源 INSERT 一致 | P0 |
| C-OP-02 | UPDATE 业务列来自 `after` | STG 有 `op='u'` | 查询 ODS | 字段值为更新后值 | P0 |
| C-OP-03 | DELETE 业务列来自 `coalesce(after,before)` | STG 有 `op='d'` | 查询 ODS | 业务列保留被删行值 | P0 |
| C-OP-04 | 同一主键可有多行历史 | 对同一主键多次 UPDATE | 查询同键记录数 | 行数 > 1 | P0 |
| C-OP-05 | ODS 不执行 `apply_changes` | ODS Pipeline 代码可检查 | 代码检查 + 查询同键多行 | 保留完整事件流 | P0 |
| C-OP-06 | 无主键表在 ODS 可正常落地 | `event_log` 有变更 | 检查 ODS | 无主键约束错误 | P0 |

### 4.3 流式读 STG 验证

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| C-RS-01 | `readStream.format("delta")` 读取 STG 正常 | STG 已存在 | 启动 ODS Pipeline | ODS 可稳定消费 STG | P0 |
| C-RS-02 | `mergeSchema=true` 配置存在 | 检查 ODS 代码 | 验证读取选项 | 配置存在 | P0 |
| C-RS-03 | ODS 只读取本实例 STG | 多实例 STG 存在 | 检查表 FQN | 不混读其它实例 | P0 |
| C-RS-04 | STG 演进后 ODS 能接住新增列 | 已发生加列 | 检查 ODS schema | 新列自动出现在 ODS | P0 |

---

## 5. 全量初始化/增量校正及方案验证用例

### 5.1 双 Connector 全量初始化

**方案说明**：

* **增量 connector**（主 connector）：`snapshot.mode=initial`，长期运行，负责捕获首次全量快照与后续 binlog 增量
* **全量 connector**（辅助 connector）：`snapshot.mode=initial_only`，仅在以下场景临时启用：
  * 新增表接入：需要补齐历史全量数据
  * 数据修正场景：需要重新同步部分表的历史数据
* 两个 connector 必须使用不同的 `schema.history.internal.kafka.topic` 和 `database.server.id`，避免冲突


| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| I-FULL-01 | `initial_only` 产出完整 `r` 行 | 已部署增量 connector | 启动 `initial_only` 并检查 S3/STG/ODS | 全部存量行以 `r` 事件进入链路 | P0 |
| I-FULL-02 | 增量 connector 与全量 connector 使用不同 `schema.history` / `server.id` | 两 connector 均已配置 | 同时启动并观察运行状态 | 无 schema history / replication 冲突 | P0 |
| I-FULL-03 | 全量与增量覆盖区间最终一致 | full init + 增量并行运行 | 对比重叠区间事件、DWD 当前态 | 无丢失，允许重复，最终一致 | P0 |
| I-FULL-04 | `initial_only` 完成后清理 connector 不影响数据完整性 | 快照已完成 | 确认日志后删除 connector | 已写入数据保留完整 | P0 |
| I-FULL-05 | Debezium 2.5.4 下未自动 STOPPED 也可安全处理 | 测试 2.5.4 | 日志完成但 state 仍 RUNNING 时手动 DELETE | 不影响数据完整性 | P1 |
| I-FULL-06 | `snapshot.locking.mode=none` 下最终自愈成立 | 增量 connector 先启动 | 在快照期间写入新增数据并校验 | 可能重复但不丢失，最终一致 | P1 |

### 5.2 Connector 复用与清理

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| I-REUSE-01 | 同名 `initial_only` connector 重建前必须清 offset | Connect ≥ 3.6 | `stop -> delete offsets -> 确认位点为空 -> delete -> recreate` | 同名重建后可重新触发快照；第 3 步确认读到 `{"offsets":[]}` | P1 |
| I-REUSE-02 | 未清 offset 时同名重建会跳过快照 | 存在历史 offset | 直接重建同名 connector | Debezium 发现已有 offset 而跳过快照，**位点形态与「真正完成」无法区分**（故控制面强制建连前确认为空） | P1 |
| I-REUSE-03 | 清空确认必须早于 delete connector | Connect ≥ 3.6 | 按 `stop → delete offsets → 确认 → delete` 顺序执行 | 确认时 `GET .../offsets` 仍是权威答案（毫秒级）；先删 connector 只剩 404，只能退化扫 `connect-offsets` topic | P1 |
| I-REUSE-04 | cdc-manager 对残留位点自动写 tombstone | connector 已被绕过控制面删除、offsets topic 仍有条目 | 触发接入队列建轮次 | 按扫描读到的原始 key 字节与分区重放 tombstone，写后再次确认，确认为空才建连；仍为空失败则本轮判失败重试 | P1 |
| I-REUSE-05 | Kafka Connect <3.6 使用唯一名称策略 | 低版本 Connect | 用新名称重建 init connector | 可避免 offsets API 不可用问题（cdc-manager 侧则有 tombstone 兜底） | P1 |

### 5.3 Blocking Snapshot（阻塞式快照，手工备选）

> **控制面已不再发送 blocking 信号**：加表 / 校正默认走 init 轮次（见 5.2 节 I-REUSE 用例）。本节保留 Debezium 原生 blocking 用例，供**手工运维备选**或排查时执行。

**方案说明**：

* Debezium 2.0+ 开源功能，通过 Kafka Signal Channel 向已运行的增量 connector 发送 `"type":"blocking"` 信号触发阻塞式全量快照
* Streaming 暂停 → 全表快照（`op=r`）→ 恢复 streaming；因暂停期间无并发 binlog 变更，**无需水印去重**
* **不需要源库 signal table**——零侵入；**不需要额外 connector**——向已有 connector 发信号即可
* 代价：快照期间增量流完全暂停，CDC lag 增长；适合小中型表快速全量刷新，不适合大表长时间快照
* 详见《Mysql CDC 全量初始化&校正方案》第 9 节

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| I-BLK-01 | Signal Topic 已创建且 connector 已配置 `signal.enabled.channels=kafka` | 增量 connector 运行中 | 1. 检查 signal topic 存在 2. 检查 connector config 含 signal channel 配置 | signal topic 单分区存在；connector 配置含 `signal.enabled.channels`、`signal.kafka.topic` | P0 |
| I-BLK-02 | 发送 blocking 信号后 streaming 暂停并执行快照 | Signal Channel 已配置 | 1. 发送 `{"type":"execute-snapshot","data":{"data-collections":["bigdata_test.orders"],"type":"blocking"}}` 2. 观察日志 | 日志出现 "Blocking snapshot for ... started"，streaming 暂停 | P0 |
| I-BLK-03 | Blocking 快照产出完整 `op=r` 行 | 快照已触发 | 1. 等待快照完成 2. 检查 Topic / S3 / STG / ODS | 全表行数以 `op=r` 事件完整进入链路，与源端 `SELECT COUNT(*)` 对齐 | P0 |
| I-BLK-04 | 快照完成后 streaming 自动恢复 | 快照已完成 | 1. 确认日志 "Blocking snapshot for ... finished" 2. 源端 INSERT 新行 3. 检查增量事件 | 新增 `op=c` 事件正常出现在 Topic 中，streaming 恢复 | P0 |
| I-BLK-05 | 快照与增量流无重叠——不需要去重 | 快照已完成且增量已恢复 | 1. 对比快照最大 `source.ts_ms` 与恢复后首条增量 `source.ts_ms` 2. 检查 ODS 同主键事件 | 无重叠窗口，同主键不出现重复 `op=r` + `op=c` 并存的时间重叠 | P0 |
| I-BLK-06 | 不需要源库 signal table（零侵入验证） | connector 未配置 `signal.data.collection` | 1. 确认 connector config 无 `signal.data.collection` 2. 发送 blocking 信号 3. 观察执行结果 | 快照正常完成，不报 signal table 缺失错误 | P0 |
| I-BLK-07 | 多表同时触发 blocking snapshot | 多表已在 `table.include.list` | 1. `data-collections` 指定多表 2. 观察日志与数据 | 所有指定表均完成全量快照，事件完整 | P1 |
| I-BLK-08 | 快照期间 CDC lag 持续增长且恢复后回落 | 监控已就绪 | 1. 记录快照前 lag 2. 快照期间观察 lag 3. 恢复后观察 | 快照期间 `MilliSecondsBehindSource` 增长；恢复后快速回落 | P1 |
| I-BLK-09 | 快照中途 connector 重启后需重新发送信号 | 快照执行中 | 1. 强制重启 connector 2. 观察恢复行为 3. 重新发送 blocking 信号 | 重启后从暂停点恢复 streaming（不自动重试快照），需重新发信号触发 | P1 |
| I-BLK-10 | 大表快照耗时评估与 lag 影响可预判 | 大表 >100 万行 | 1. 估算 `COUNT(*) / snapshot.fetch.size` × 网络往返 2. 执行并记录实际耗时与 lag 峰值 | 实际耗时与估算偏差 <50%，lag 峰值可接受 | P2 |

---

## 6. Schema 演进测试用例

### 6.1 加列（Additive Change）

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| S-AC-01 | MySQL ADD COLUMN 后 Registry 注册新版本 | 全链路运行中 | ADD COLUMN 并写入新数据（SQL 见 A.2.1/A.2.2） | subject 新增 version | P0 |
| S-AC-02 | S3 新文件 schema 含新列 | 新文件已落地 | 下载并查看 schema（SQL 见 A.2.1/A.2.2） | Avro 中包含新列 | P0 |
| S-AC-03 | STG `after/before` 嵌套结构自动演进 | 新文件已消费 | `DESCRIBE STG`（SQL 见 A.2.1/A.2.2） | 嵌套 struct 出现新列 | P0 |
| S-AC-04 | ODS `mergeSchema` 吸收新列 | STG 已演进 | `DESCRIBE ODS`（SQL 见 A.2.1/A.2.2） | ODS 顶层新增业务列 | P0 |
| S-AC-05 | 加列前历史数据新列为 null | 旧数据存在 | 查询加列前事件（SQL 见 A.2.1/A.2.2） | 新列为 null | P0 |
| S-AC-06 | 加列后新数据新列有值 | 新数据已写入 | 查询新事件（SQL 见 A.2.1/A.2.2） | 新列值正确 | P0 |
| S-AC-07 | 可 NULL 字段在 BACKWARD 下兼容 | 新加列可为 NULL | 执行加列并写入数据（SQL 见 A.2.1） | schema 注册成功 | P1 |
| S-AC-08 | `NOT NULL DEFAULT x` 字段在 BACKWARD 下兼容 | 新加列有 default | 执行加列并写入（SQL 见 A.2.2） | schema 注册成功 | P1 |

### 6.2 类型加宽（Type Widening）

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| S-TW-01 | 数值类型加宽在 Registry 侧可兼容 | 如 `INT -> BIGINT` | 执行类型加宽并写新数据（SQL 见 A.2.10） | schema 注册成功 | P0 |
| S-TW-02 | STG `delta.enableTypeWidening` 生效 | 表属性已开启 | 观察 STG 写入（SQL 见 A.2.10） | STG 接受类型加宽 | P0 |
| S-TW-03 | ODS 透传加宽字段类型 | STG 已成功演进 | 检查 ODS 列类型（SQL 见 A.2.10） | ODS 中类型同步加宽 | P1 |
| S-TW-04 | 下游查询无精度意外丢失 | 已加宽字段有大值 | 查询对比源值（SQL 见 A.2.10） | 数值不截断 | P1 |

### 6.3 破坏性 DDL 与兼容性恢复

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| S-BC-01 | 删列导致 Registry BACKWARD 拒绝 | subject 为 BACKWARD | DROP COLUMN 并写入数据（SQL 见 A.2.4/A.2.5） | 触发 409，task 失败 | P0 |
| S-BC-02 | 改名列导致 BACKWARD 拒绝 | subject 为 BACKWARD | CHANGE COLUMN 并写入（SQL 见 A.2.8/A.2.9） | 触发 409，task 失败 | P0 |
| S-BC-03 | 新增 `NOT NULL` 且无 default 字段导致拒绝 | subject 为 BACKWARD | ADD COLUMN NOT NULL 无 default（SQL 见 A.2.3） | 触发 `READER_FIELD_MISSING_DEFAULT_VALUE` | P0 |
| S-BC-04 | 收窄类型导致兼容性失败 | 如 `BIGINT -> INT` | 执行类型收窄（SQL 见 A.2.11） | 触发 `TYPE_MISMATCH` | P0 |
| S-BC-05 | 临时 subject=NONE 后可恢复写入 | 已失败 | PUT subject=NONE → restart → 恢复 BACKWARD（SQL 见 A.2.14） | connector 恢复 RUNNING | P0 |
| S-BC-06 | STG 对删列后的历史列保持兼容 | 已通过 NONE 恢复 | 查询新旧数据（SQL 见 A.2.4/A.2.5） | 旧列不会自动物理删除，新数据该列可为 null | P1 |
| S-BC-07 | 复杂破坏性 DDL 后可能需要 Full Refresh | 发生 rename/drop/shrink | 观察 STG/ODS 行为（SQL 见 A.2.8/A.2.9/A.2.11） | 按预期需要人工治理或重建 | P1 |
| S-BC-08 | Registry 409 错误类型可用于定位根因 | 已制造失败 | 分析 409 response（SQL 见 A.2.3/A.2.11/A.2.14） | 能定位到具体 errorType/path | P1 |

---

## 7. 异常与恢复测试用例

### 7.1 Debezium Source 异常

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| E-DS-01 | MySQL 短暂不可达后自动恢复 | Connector 运行中 | 停止 MySQL 30s 后恢复 | task 自动重试恢复 | P0 |
| E-DS-02 | binlog 被清理后 connector 失败 | connector 停止超过保留期 | 重启 connector | 无法找到位点，需人工介入 | P0 |
| E-DS-03 | 小于 Broker 上限的大消息正常通过 | 已设置消息上限 | 写入大行但未超上限 | 不出现 `RECORD_TOO_LARGE` | P0 |
| E-DS-04 | 超 Broker 上限消息被拒绝 | 单条 > `message.max.bytes` | 写入超大行 | 任务报错，需调参或拆分 | P1 |
| E-DS-05 | 增量 connector 启动后无历史全量可识别 | 误判需要全量 | 校验 STG/ODS 数据量 | 无历史 `r` 行，可明确定位配置错误 | P1 |
| E-DS-06 | `when_needed` 恢复策略可观测 | 位点失效场景 | 重启并观察日志 | 日志可见恢复/补快照动作 | P1 |

### 7.2 S3 Sink 异常

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| E-SS-01 | S3 权限丢失导致 Sink 失败 | Sink 运行中 | 临时移除写权限 | task FAILED，日志报权限错误 | P0 |
| E-SS-02 | 权限恢复后 Sink 可继续续传 | 权限已恢复 | 重启 task | 从上次消费位点继续 | P0 |
| E-SS-03 | Schema Registry 短暂不可达时 Sink 可重试 | Sink 运行中 | 暂停 Registry 30s 后恢复 | Sink 最终恢复正常 | P1 |
| E-SS-04 | S3 写入延迟不应造成重复文件风暴 | 注入临时写入抖动 | 观察文件产出与日志 | 无失控重复写入 | P1 |

### 7.3 DLT Pipeline 异常

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| E-DL-01 | S3 无新文件时 STG 产生空批次但不报错 | STG 运行中 | 停止上游写入 | Pipeline 正常空跑 | P0 |
| E-DL-02 | Pipeline 重启后从 checkpoint 续消费 | Pipeline 运行后停止 | 停止→写新文件→重启 | 不丢停止期间数据 | P0 |
| E-DL-03 | STG 表缺失时 ODS 给出明确错误 | STG 表不可读 | 启动 ODS Pipeline | 报错清晰可定位 | P0 |
| E-DL-04 | Full Refresh 后 ODS 重建符合预期 | 允许重建 | 触发 Full Refresh | ODS 从 STG 重新构建 | P1 |
| E-DL-05 | 分区字段异常解析时可定位问题 | 路径格式异常 | 写入异常目录文件 | 可在日志或数据中快速定位异常分区文件 | P1 |

---

## 8. 端到端集成测试用例

### 8.1 全链路数据一致性

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| E2E-01 | INSERT 端到端 | 全链路运行 | MySQL INSERT → 检查 ODS | ODS 新增 `__cdc_op='c'` 行 | P0 |
| E2E-02 | UPDATE 端到端 | 全链路运行 | MySQL UPDATE → 检查 ODS | ODS 新增 `__cdc_op='u'` 行 | P0 |
| E2E-03 | DELETE 端到端 | 全链路运行 | MySQL DELETE → 检查 ODS | ODS 新增 `__cdc_op='d'` 行 | P0 |
| E2E-04 | 多表并行 CDC | `orders` + `event_log` 同时写入 | 同时执行多表 DML | 两表各自独立入湖 | P0 |
| E2E-05 | 多类型字段端到端准确性 | 含多种字段类型 | 插入完整样例数据 | 精度、时间、JSON、ENUM、bytes 均正确 | P0 |
| E2E-06 | 同一业务键事件顺序一致 | 对同一行多次操作 | 按 `__cdc_seq` 排序 | 顺序与源端操作一致 | P0 |
| E2E-07 | NULL 值正确传递 | 插入 NULL 字段 | 查询 ODS | 对应列为 null | P1 |
| E2E-08 | 全量 + 增量 + 校正后最终一致 | 执行 full init 与 incremental snapshot | 对比源、ODS、DWD 当前态 | 最终一致 | P1 |

### 8.2 端到端延迟验证

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| E2E-L-01 | Continuous 模式端到端延迟 | Continuous Pipeline | 记录 T0/T1 计算延迟 | 延迟满足 SLA | P1 |
| E2E-L-02 | Triggered 模式端到端延迟 | Triggered + cron | 插入数据并等待下一次调度 | 延迟 ≤ 调度间隔 + Run 耗时 | P1 |

### 8.3 特殊场景

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| E2E-S-01 | 无主键表端到端 | `event_log` 有数据 | 插入并检查 ODS | 正常入湖 | P0 |
| E2E-S-02 | JSON 字段端到端 | `meta_json` 有值 | 插入后检查 ODS | JSON 内容正确 | P1 |
| E2E-S-03 | VARBINARY 字段端到端 | `bin_payload` 有值 | 插入后检查 ODS | bytes 值正确 | P1 |
| E2E-S-04 | ENUM 字段端到端 | `status` 为 ENUM | 插入后检查 ODS | 字符串值正确 | P1 |
| E2E-S-05 | 大批量写入端到端 | 批量 INSERT 10000 行 | 等待全链路完成并核对 | 无明显丢失 | P0 |
| E2E-S-06 | 多实例同名表并行端到端 | mysql-a/mysql-b 均有 `orders` | 同时写入并核对两套 ODS | 数据严格隔离 | P1 |

---

## 9. 性能与稳定性测试用例

### 9.1 吞吐量与积压

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| PF-01 | Kafka Consumer Lag 不持续恶化 | 全链路运行 | 持续写入并监控 lag | lag 在合理范围波动 | P1 |
| PF-02 | S3 Sink 吞吐满足写入速率 | 持续高频写入 | 对比 source 产出与 sink 消费速率 | sink 稳态可追平 | P1 |
| PF-03 | STG Auto Loader 不产生长期积压 | 大量文件进入 S3 | 观察批次进度 | 积压可逐步清空 | P1 |
| PF-04 | Triggered 模式积压时单次 Run 可完成 | 长间隔后积压大量文件 | 触发一次 Run | Run 在合理时间完成 | P1 |

### 9.2 长时间运行稳定性

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| PF-06 | Debezium Source 连续运行 72h 稳定 | 生产级环境 | 持续监控 72h | 无 task FAILED / OOM | P1 |
| PF-07 | DLT Pipeline 连续运行 72h 稳定 | Continuous 模式 | 监控批次与错误 | 无持续失败批次 | P1 |
| PF-08 | S3 文件数量增长后 Auto Loader 性能无明显退化 | 长期运行 | 对比前后批次耗时 | 无显著性能恶化 | P2 |
| PF-09 | Schema Comment 侧链路长时间运行稳定 | 已启用 comment 同步 | 持续执行 DDL/comment 更新 | 元数据链路稳定 | P1 |

---

## 10. Schema Comment 同步与元数据链路用例

| 用例 ID | 用例名称 | 前置条件 | 测试步骤 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| M-COM-01 | DDL 改 Table Comment 自动捕获 | Debezium schema change 侧链路已部署 | 执行 `ALTER TABLE ... COMMENT`，检查 schema change 落地与入仓 | 表 comment 正确落地 | P0 |
| M-COM-02 | DDL 改 Column Comment 自动捕获 | schema comments 已开启 | 执行 `ALTER TABLE ... MODIFY COLUMN ... COMMENT` | 列 comment 正确落地 | P0 |
| M-COM-03 | `mysql_schema_history` 保留完整历史 | schema change pipeline 运行中 | 连续执行多次 DDL | history 表保留完整事件序列 | P0 |
| M-COM-04 | `mysql_schema_latest` 仅保留最新快照 | latest 视图/表已构建 | 多次变更同表 comment | latest 仅保留最终 comment | P0 |
| M-COM-05 | 多实例 comment 隔离 | 多实例均已采集 | 分别修改各实例 comment | 不同实例元数据不串扰 | P1 |
| M-COM-06 | comment 同步延迟补偿 | 模拟延迟同步 | 先堆积 DDL 再处理 | 最新 comment 最终收敛正确 | P1 |
| M-COM-07 | 外部回写 `comment_synced` 不影响下游 latest 流 | 使用 `skipChangeCommits=true` | 回写状态后检查 latest/消费流 | latest 不受 history update 干扰 | P1 |
| M-COM-08 | history TTL / 清理后 latest 仍可读取当前 comment | 超过保留窗口 | 清理旧记录并检查 latest | latest 保留当前有效注释 | P2 |

---

## 附录 A：测试数据准备 SQL

参考《MySQL CDC 全链路生产实践》第 4 节，完整 DDL 与 DML 如下：

### A.1  基础建表 DDL 与 DML 测试 SQL

```sql
CREATE DATABASE IF NOT EXISTS bigdata_test
  DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

USE bigdata_test;

CREATE TABLE IF NOT EXISTS orders (
  order_id           BIGINT NOT NULL COMMENT '主键',
  order_no           VARCHAR(64) NOT NULL,
  user_id            INT NULL,
  amount             DECIMAL(18, 4) NOT NULL DEFAULT 0.0000,
  qty                DOUBLE NULL,
  is_paid            TINYINT(1) NOT NULL DEFAULT 0,
  order_date         DATE NULL,
  created_at         DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at         TIMESTAMP(3) NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  meta_json          JSON NULL,
  status             ENUM('NEW','PAID','SHIPPED','DONE') NOT NULL DEFAULT 'NEW',
  remark             TEXT NULL,
  bin_payload        VARBINARY(128) NULL,
  PRIMARY KEY (order_id),
  UNIQUE KEY uk_order_no (order_no)
) ENGINE=InnoDB COMMENT='订单事实表';

CREATE TABLE IF NOT EXISTS event_log (
  event_time         DATETIME(3) NOT NULL,
  source_sys         VARCHAR(32) NOT NULL,
  event_type         VARCHAR(32) NOT NULL,
  payload            VARCHAR(1024) NULL,
  extra_json         JSON NULL,
  score              FLOAT NULL
) ENGINE=InnoDB COMMENT='事件日志表';

ALTER TABLE orders ADD COLUMN region_code CHAR(2) NULL COMMENT '区域编码' AFTER remark;
ALTER TABLE event_log MODIFY COLUMN payload VARCHAR(2048) NULL COMMENT '扩容后的载荷';

INSERT INTO orders (order_id, order_no, user_id, amount, qty, is_paid, order_date, meta_json, status, remark, bin_payload, region_code)
VALUES
  (1001, 'ORD-2026-001', 501, 199.9900, 2.0, 1, '2026-04-15', JSON_OBJECT('channel', 'web', 'coupon', NULL), 'PAID', '首单', UNHEX('DEADBEEF'), 'CN'),
  (1002, 'ORD-2026-002', 502, 88.5000, 1.0, 0, '2026-04-15', JSON_OBJECT('channel', 'app'), 'NEW', NULL, NULL, 'CN');

INSERT INTO event_log (event_time, source_sys, event_type, payload, extra_json, score)
VALUES
  ('2026-04-15 10:00:00.123', 'crm', 'LOGIN', 'user=502', JSON_OBJECT('ip', '10.0.0.1'), 0.5),
  ('2026-04-15 10:05:00.456', 'crm', 'CLICK', 'item=SKU-1', JSON_OBJECT('page', '/p1'), 1.0);

UPDATE orders
SET status = 'SHIPPED', remark = '已发货', updated_at = CURRENT_TIMESTAMP(3)
WHERE order_id = 1001;

UPDATE event_log
SET score = 0.9
WHERE event_time = '2026-04-15 10:00:00.123'
  AND source_sys = 'crm';
```

### A.2 Schema Registry 变更兼容性 DDL 测试 SQL

> 以下 DDL 覆盖《Confluent Schema Registry 兼容性策略详解》第 3 章「常见变更兼容性速查表」中列出的全部变更类型。
> 每条 DDL 后需写入数据以触发 Debezium schema 注册；注释标注了在各兼容性策略下的预期结果。
>
> **Debezium 场景下"有默认值"的定义**：
> - 可 NULL 字段（如 `VARCHAR(50)`）→ Avro 中含 `"default": null` → **有默认值**
> - `NOT NULL DEFAULT x` 字段 → Avro 中含 `"default": x` → **有默认值**
> - `NOT NULL` 且无 DEFAULT 字段 → Avro 中无 `default` 属性 → **无默认值**

```sql
-- ============================================================
-- A.2.1 加字段（有默认值）— 可 NULL
-- 预期: BACKWARD ✓ | FORWARD ✓ | FULL ✓
-- ============================================================
ALTER TABLE orders ADD COLUMN discount_rate DECIMAL(5,2) NULL COMMENT '折扣率（可NULL，Avro有默认值null）';

INSERT INTO orders (order_id, order_no, user_id, amount, qty, is_paid, order_date, status, discount_rate)
VALUES (1003, 'ORD-2026-003', 503, 50.0000, 1.0, 1, '2026-04-16', 'PAID', 0.15);

-- ============================================================
-- A.2.2 加字段（有默认值）— NOT NULL DEFAULT x
-- 预期: BACKWARD ✓ | FORWARD ✓ | FULL ✓
-- ============================================================
ALTER TABLE orders ADD COLUMN priority TINYINT NOT NULL DEFAULT 0 COMMENT '优先级（NOT NULL DEFAULT 0，Avro有默认值0）';

INSERT INTO orders (order_id, order_no, user_id, amount, qty, is_paid, order_date, status, priority)
VALUES (1004, 'ORD-2026-004', 504, 320.0000, 3.0, 0, '2026-04-16', 'NEW', 2);

-- ============================================================
-- A.2.3 加字段（无默认值）— NOT NULL 且无 DEFAULT
-- 预期: BACKWARD ✗ (READER_FIELD_MISSING_DEFAULT_VALUE) | FORWARD ✓ | FULL ✗
-- ============================================================
ALTER TABLE orders ADD COLUMN warehouse_code VARCHAR(16) NOT NULL COMMENT '仓库编码（NOT NULL无DEFAULT，Avro无默认值）';

INSERT INTO orders (order_id, order_no, user_id, amount, qty, is_paid, order_date, status, warehouse_code)
VALUES (1005, 'ORD-2026-005', 505, 100.0000, 1.0, 1, '2026-04-17', 'PAID', 'WH-SH-01');

-- ============================================================
-- A.2.4 删字段（有默认值）— 删除可 NULL 字段
-- 预期: BACKWARD ✓ | FORWARD ✓ | FULL ✓
-- ============================================================
ALTER TABLE orders DROP COLUMN discount_rate;

INSERT INTO orders (order_id, order_no, user_id, amount, qty, is_paid, order_date, status, warehouse_code)
VALUES (1006, 'ORD-2026-006', 506, 75.0000, 2.0, 0, '2026-04-17', 'NEW', 'WH-BJ-01');

-- ============================================================
-- A.2.5 删字段（无默认值）— 删除 NOT NULL 且无 DEFAULT 字段
-- 预期: BACKWARD ✓ | FORWARD ✗ (READER_FIELD_MISSING_DEFAULT_VALUE) | FULL ✗
-- ============================================================
ALTER TABLE orders DROP COLUMN warehouse_code;

INSERT INTO orders (order_id, order_no, user_id, amount, qty, is_paid, order_date, status)
VALUES (1007, 'ORD-2026-007', 507, 200.0000, 1.0, 1, '2026-04-18', 'PAID');

-- ============================================================
-- A.2.6 重命名字段（新旧均有默认值）— 旧字段可NULL，新字段可NULL
-- 预期: BACKWARD ✓ | FORWARD ✓ | FULL ✓
-- 说明: Schema Registry 不识别"重命名"语义，等价于删旧字段+加新字段
-- ============================================================
ALTER TABLE orders CHANGE COLUMN remark order_remark VARCHAR(512) NULL COMMENT '订单备注（重命名，新旧均可NULL，Avro均有默认值）';

INSERT INTO orders (order_id, order_no, user_id, amount, qty, is_paid, order_date, status, order_remark)
VALUES (1008, 'ORD-2026-008', 508, 150.0000, 2.0, 0, '2026-04-18', 'NEW', '重命名测试');

-- ============================================================
-- A.2.7 重命名字段（仅新字段有默认值）— 旧字段 NOT NULL 无 DEFAULT，新字段可 NULL
-- 预期: BACKWARD ✓ | FORWARD ✗ | FULL ✗
-- 说明: 分解为删 NOT NULL 无DEFAULT旧字段(BACKWARD✓/FORWARD✗) + 加可NULL新字段(均✓)
-- ============================================================
ALTER TABLE event_log CHANGE COLUMN source_sys origin_sys VARCHAR(32) NULL COMMENT '来源系统（旧NOT NULL无DEFAULT→新可NULL）';

INSERT INTO event_log (event_time, origin_sys, event_type, payload, extra_json, score)
VALUES ('2026-04-18 12:00:00.000', 'billing', 'CHARGE', 'amt=100', JSON_OBJECT('currency', 'CNY'), 0.8);

-- ============================================================
-- A.2.8 重命名字段（仅旧字段有默认值）— 旧字段可 NULL，新字段 NOT NULL 无 DEFAULT
-- 预期: BACKWARD ✗ (READER_FIELD_MISSING_DEFAULT_VALUE) | FORWARD ✓ | FULL ✗
-- 说明: 分解为删可NULL旧字段(均✓) + 加NOT NULL无DEFAULT新字段(BACKWARD✗/FORWARD✓)
-- ============================================================
ALTER TABLE event_log CHANGE COLUMN score risk_score FLOAT NOT NULL COMMENT '风险分数（旧可NULL→新NOT NULL无DEFAULT）';

INSERT INTO event_log (event_time, origin_sys, event_type, payload, extra_json, risk_score)
VALUES ('2026-04-18 13:00:00.000', 'risk', 'EVAL', 'user=509', JSON_OBJECT('model', 'v2'), 0.95);

-- ============================================================
-- A.2.9 重命名字段（均无默认值）— 旧字段 NOT NULL 无DEFAULT，新字段 NOT NULL 无DEFAULT
-- 预期: BACKWARD ✗ | FORWARD ✗ | FULL ✗
-- 说明: 分解为删NOT NULL无DEFAULT旧字段(BACKWARD✓/FORWARD✗) + 加NOT NULL无DEFAULT新字段(BACKWARD✗/FORWARD✓)
-- ============================================================
ALTER TABLE event_log CHANGE COLUMN event_type action_type VARCHAR(32) NOT NULL COMMENT '操作类型（均NOT NULL无DEFAULT，全策略不兼容）';

INSERT INTO event_log (event_time, origin_sys, action_type, payload, extra_json, risk_score)
VALUES ('2026-04-18 14:00:00.000', 'audit', 'EXPORT', 'file=report.csv', JSON_OBJECT('rows', 1000), 0.1);

-- ============================================================
-- A.2.10 类型拓宽 (INT -> BIGINT)
-- 预期: BACKWARD ✓ | FORWARD ✗ (TYPE_MISMATCH) | FULL ✗
-- ============================================================
ALTER TABLE orders MODIFY COLUMN user_id BIGINT NULL COMMENT '用户ID（INT→BIGINT类型拓宽）';

INSERT INTO orders (order_id, order_no, user_id, amount, qty, is_paid, order_date, status)
VALUES (1009, 'ORD-2026-009', 2147483648, 500.0000, 5.0, 1, '2026-04-19', 'PAID');

-- ============================================================
-- A.2.11 类型收窄 (BIGINT -> INT)
-- 预期: BACKWARD ✗ (TYPE_MISMATCH) | FORWARD ✓ | FULL ✗
-- 注意: 实际生产中不推荐执行类型收窄，此处仅为兼容性验证
-- ============================================================
ALTER TABLE orders MODIFY COLUMN user_id INT NULL COMMENT '用户ID（BIGINT→INT类型收窄）';

INSERT INTO orders (order_id, order_no, user_id, amount, qty, is_paid, order_date, status)
VALUES (1010, 'ORD-2026-010', 510, 60.0000, 1.0, 0, '2026-04-19', 'NEW');

-- ============================================================
-- A.2.12 ENUM 增加枚举值（Union 增加 branch 等效）
-- 预期: BACKWARD ✓ (MISSING_UNION_BRANCH on revert) | FORWARD ✗ | FULL ✗
-- 说明: Debezium 将 MySQL ENUM 映射为 Avro string，但此处验证 ENUM DDL 的 schema 变更行为
-- ============================================================
ALTER TABLE orders MODIFY COLUMN status ENUM('NEW','PAID','SHIPPED','DONE','CANCELLED','REFUNDED') NOT NULL DEFAULT 'NEW' COMMENT '订单状态（增加枚举值）';

INSERT INTO orders (order_id, order_no, user_id, amount, qty, is_paid, order_date, status)
VALUES (1011, 'ORD-2026-011', 511, 88.0000, 1.0, 0, '2026-04-20', 'CANCELLED');

-- ============================================================
-- A.2.13 ENUM 移除枚举值（Union 移除 branch 等效）
-- 预期: BACKWARD ✗ (MISSING_ENUM_SYMBOLS) | FORWARD ✓ | FULL ✗
-- ============================================================
ALTER TABLE orders MODIFY COLUMN status ENUM('NEW','PAID','SHIPPED','DONE') NOT NULL DEFAULT 'NEW' COMMENT '订单状态（移除枚举值）';

INSERT INTO orders (order_id, order_no, user_id, amount, qty, is_paid, order_date, status)
VALUES (1012, 'ORD-2026-012', 512, 120.0000, 2.0, 1, '2026-04-20', 'DONE');

-- ============================================================
-- A.2.14 409 恢复流程验证 SQL（配合临时 NONE 策略）
-- 用于 S-BC-05 用例，执行顺序见注释
-- ============================================================
-- 步骤1: 制造不兼容变更（如加 NOT NULL 无 DEFAULT 字段）
ALTER TABLE orders ADD COLUMN trace_id VARCHAR(64) NOT NULL COMMENT '链路追踪ID（触发409）';
-- 步骤2: 确认 connector task FAILED，查看 409 errorType
-- 步骤3: PUT subject 兼容性为 NONE
-- 步骤4: 重启 connector，确认 schema 注册成功
-- 步骤5: 恢复 subject 兼容性为 BACKWARD
-- 步骤6: 写入数据验证链路恢复
INSERT INTO orders (order_id, order_no, user_id, amount, qty, is_paid, order_date, status, trace_id)
VALUES (1013, 'ORD-2026-013', 513, 250.0000, 1.0, 1, '2026-04-21', 'PAID', 'trace-abc-123');
-- 步骤7: 可选 — 删除该字段回退 schema（验证 schema lookup 机制）
ALTER TABLE orders DROP COLUMN trace_id;

INSERT INTO orders (order_id, order_no, user_id, amount, qty, is_paid, order_date, status)
VALUES (1014, 'ORD-2026-014', 514, 30.0000, 1.0, 0, '2026-04-21', 'NEW');
```

### A.3 变更兼容性速查对照表

> 引自《Confluent Schema Registry 兼容性策略详解》第 3 章，供测试时快速查阅 DDL 预期结果。
> 字段重命名 = 删除旧字段 AND 新增新字段，需同时满足两个操作的兼容性要求。

| 变更类型 | 对应测试 SQL | BACKWARD | FORWARD | FULL |
| --- | --- | --- | --- | --- |
| 加字段（有默认值） | A.2.1 / A.2.2 | 通过 | 通过 | 通过 |
| 加字段（无默认值） | A.2.3 | 失败 | 通过 | 失败 |
| 删字段（有默认值） | A.2.4 | 通过 | 通过 | 通过 |
| 删字段（无默认值） | A.2.5 | 通过 | 失败 | 失败 |
| 重命名（新旧均有默认值） | A.2.6 | 通过 | 通过 | 通过 |
| 重命名（仅新字段有默认值） | A.2.7 | 通过 | 失败 | 失败 |
| 重命名（仅旧字段有默认值） | A.2.8 | 失败 | 通过 | 失败 |
| 重命名（均无默认值） | A.2.9 | 失败 | 失败 | 失败 |
| 类型拓宽 (INT→BIGINT) | A.2.10 | 通过 | 失败 | 失败 |
| 类型收窄 (BIGINT→INT) | A.2.11 | 失败 | 通过 | 失败 |
| Union 增加 branch / ENUM 加值 | A.2.12 | 通过 | 失败 | 失败 |
| Union 移除 branch / ENUM 减值 | A.2.13 | 失败 | 通过 | 失败 |

---

## 附录 B：验证 SQL 模板（Databricks 侧）

```sql
-- STG 表结构检查
DESCRIBE EXTENDED catalog.stg_schema.stg_bigdata_test__orders_mysql_a_rt;

-- STG 数据抽样
SELECT op,
       after.order_id,
       after.status,
       __ingest_ts,
       __s3_part_dt,
       __s3_part_hr
FROM catalog.stg_schema.stg_bigdata_test__orders_mysql_a_rt
ORDER BY __ingest_ts DESC
LIMIT 20;

-- ODS 表结构检查
DESCRIBE EXTENDED catalog.ods_schema.ods_bigdata_test__orders_mysql_a_rt;

-- ODS 数据验证
SELECT __cdc_op,
       __cdc_ts,
       __cdc_seq,
       order_id,
       status,
       __s3_part_dt,
       __s3_part_hr
FROM catalog.ods_schema.ods_bigdata_test__orders_mysql_a_rt
ORDER BY __cdc_seq DESC
LIMIT 20;

-- 各操作类型统计
SELECT __cdc_op, COUNT(*) AS cnt
FROM catalog.ods_schema.ods_bigdata_test__orders_mysql_a_rt
GROUP BY __cdc_op;

-- 同主键多行验证
SELECT order_id, COUNT(*) AS event_cnt
FROM catalog.ods_schema.ods_bigdata_test__orders_mysql_a_rt
GROUP BY order_id
HAVING COUNT(*) > 1;

-- 分区对齐验证
SELECT DISTINCT __s3_part_dt, __s3_part_hr
FROM catalog.stg_schema.stg_bigdata_test__orders_mysql_a_rt
INTERSECT
SELECT DISTINCT __s3_part_dt, __s3_part_hr
FROM catalog.ods_schema.ods_bigdata_test__orders_mysql_a_rt;
```

---

## 附录 C：测试结果记录模板

| 用例 ID | 执行日期 | 执行人 | 结果（PASS/FAIL/BLOCK） | 实际结果描述 | 缺陷编号 | 备注 |
| --- | --- | --- | --- | --- | --- | --- |
| A-NM-01 | | | | | | |
| A-NM-02 | | | | | | |
| A-NM-03 | | | | | | |
| A-NM-04 | | | | | | |
| A-SC-01 | | | | | | |
| A-SC-02 | | | | | | |
| A-SC-03 | | | | | | |
| A-SC-04 | | | | | | |
| A-SC-05 | | | | | | |
| A-SC-06 | | | | | | |
| A-SC-07 | | | | | | |
| A-SC-08 | | | | | | |
| A-SC-09 | | | | | | |
| A-SC-10 | | | | | | |
| A-SC-11 | | | | | | |
| A-SC-12 | | | | | | |
| A-SC-13 | | | | | | |
| A-SK-01 | | | | | | |
| A-SK-02 | | | | | | |
| A-SK-03 | | | | | | |
| A-SK-04 | | | | | | |
| A-SK-05 | | | | | | |
| A-SK-06 | | | | | | |
| A-SK-07 | | | | | | |
| A-SK-08 | | | | | | |
| A-SK-09 | | | | | | |
| A-SK-10 | | | | | | |
| A-SK-11 | | | | | | |
| A-SR-01 | | | | | | |
| A-SR-02 | | | | | | |
| A-SR-03 | | | | | | |
| A-SR-04 | | | | | | |
| A-SR-05 | | | | | | |
| A-SR-06 | | | | | | |
| A-SR-07 | | | | | | |
| A-SR-08 | | | | | | |
| B-AL-01 | | | | | | |
| B-AL-02 | | | | | | |
| B-AL-03 | | | | | | |
| B-AL-04 | | | | | | |
| B-AL-05 | | | | | | |
| B-AL-06 | | | | | | |
| B-AL-07 | | | | | | |
| B-AL-08 | | | | | | |
| B-AL-09 | | | | | | |
| B-AL-10 | | | | | | |
| B-AL-11 | | | | | | |
| B-AL-12 | | | | | | |
| B-DI-01 | | | | | | |
| B-DI-02 | | | | | | |
| B-DI-03 | | | | | | |
| B-DI-04 | | | | | | |
| B-DI-05 | | | | | | |
| B-DI-06 | | | | | | |
| B-DI-07 | | | | | | |
| B-DI-08 | | | | | | |
| B-PM-01 | | | | | | |
| B-PM-02 | | | | | | |
| B-PM-03 | | | | | | |
| B-PM-04 | | | | | | |
| B-PM-05 | | | | | | |
| C-EP-01 | | | | | | |
| C-EP-02 | | | | | | |
| C-EP-03 | | | | | | |
| C-EP-04 | | | | | | |
| C-EP-05 | | | | | | |
| C-EP-06 | | | | | | |
| C-EP-07 | | | | | | |
| C-EP-08 | | | | | | |
| C-EP-09 | | | | | | |
| C-OP-01 | | | | | | |
| C-OP-02 | | | | | | |
| C-OP-03 | | | | | | |
| C-OP-04 | | | | | | |
| C-OP-05 | | | | | | |
| C-OP-06 | | | | | | |
| C-RS-01 | | | | | | |
| C-RS-02 | | | | | | |
| C-RS-03 | | | | | | |
| C-RS-04 | | | | | | |
| I-FULL-01 | | | | | | |
| I-FULL-02 | | | | | | |
| I-FULL-03 | | | | | | |
| I-FULL-04 | | | | | | |
| I-FULL-05 | | | | | | |
| I-FULL-06 | | | | | | |
| I-REUSE-01 | | | | | | |
| I-REUSE-02 | | | | | | |
| I-REUSE-03 | | | | | | |
| I-REUSE-04 | | | | | | |
| I-BLK-01 | | | | | | |
| I-BLK-02 | | | | | | |
| I-BLK-03 | | | | | | |
| I-BLK-04 | | | | | | |
| I-BLK-05 | | | | | | |
| I-BLK-06 | | | | | | |
| I-BLK-07 | | | | | | |
| I-BLK-08 | | | | | | |
| I-BLK-09 | | | | | | |
| I-BLK-10 | | | | | | |
| S-AC-01 | | | | | | |
| S-AC-02 | | | | | | |
| S-AC-03 | | | | | | |
| S-AC-04 | | | | | | |
| S-AC-05 | | | | | | |
| S-AC-06 | | | | | | |
| S-AC-07 | | | | | | |
| S-AC-08 | | | | | | |
| S-TW-01 | | | | | | |
| S-TW-02 | | | | | | |
| S-TW-03 | | | | | | |
| S-TW-04 | | | | | | |
| S-BC-01 | | | | | | |
| S-BC-02 | | | | | | |
| S-BC-03 | | | | | | |
| S-BC-04 | | | | | | |
| S-BC-05 | | | | | | |
| S-BC-06 | | | | | | |
| S-BC-07 | | | | | | |
| S-BC-08 | | | | | | |
| E-DS-01 | | | | | | |
| E-DS-02 | | | | | | |
| E-DS-03 | | | | | | |
| E-DS-04 | | | | | | |
| E-DS-05 | | | | | | |
| E-DS-06 | | | | | | |
| E-SS-01 | | | | | | |
| E-SS-02 | | | | | | |
| E-SS-03 | | | | | | |
| E-SS-04 | | | | | | |
| E-DL-01 | | | | | | |
| E-DL-02 | | | | | | |
| E-DL-03 | | | | | | |
| E-DL-04 | | | | | | |
| E-DL-05 | | | | | | |
| E2E-01 | | | | | | |
| E2E-02 | | | | | | |
| E2E-03 | | | | | | |
| E2E-04 | | | | | | |
| E2E-05 | | | | | | |
| E2E-06 | | | | | | |
| E2E-07 | | | | | | |
| E2E-08 | | | | | | |
| E2E-L-01 | | | | | | |
| E2E-L-02 | | | | | | |
| E2E-S-01 | | | | | | |
| E2E-S-02 | | | | | | |
| E2E-S-03 | | | | | | |
| E2E-S-04 | | | | | | |
| E2E-S-05 | | | | | | |
| E2E-S-06 | | | | | | |
| PF-01 | | | | | | |
| PF-02 | | | | | | |
| PF-03 | | | | | | |
| PF-04 | | | | | | |
| PF-06 | | | | | | |
| PF-07 | | | | | | |
| PF-08 | | | | | | |
| PF-09 | | | | | | |
| M-COM-01 | | | | | | |
| M-COM-02 | | | | | | |
| M-COM-03 | | | | | | |
| M-COM-04 | | | | | | |
| M-COM-05 | | | | | | |
| M-COM-06 | | | | | | |
| M-COM-07 | | | | | | |
| M-COM-08 | | | | | | |

---

## 附录 D：测试用例统计

| 测试阶段 | 用例数 | P0 | P1 | P2 |
| --- | --- | --- | --- | --- |
| 阶段 A：命名约定 | 4 | 3 | 1 | 0 |
| 阶段 A：Source Connector | 13 | 7 | 5 | 1 |
| 阶段 A：S3 Sink | 11 | 4 | 6 | 1 |
| 阶段 A：Schema Registry | 8 | 6 | 2 | 0 |
| 阶段 B：Auto Loader / Volume | 12 | 10 | 1 | 1 |
| 阶段 B：数据完整性 | 8 | 5 | 3 | 0 |
| 阶段 B：Pipeline 模式 | 5 | 2 | 3 | 0 |
| 阶段 C：事件流投影 | 9 | 9 | 0 | 0 |
| 阶段 C：操作正确性 | 6 | 6 | 0 | 0 |
| 阶段 C：流式读 STG | 4 | 4 | 0 | 0 |
| 全量初始化：双 Connector | 6 | 4 | 2 | 0 |
| 全量初始化：复用与清理 | 4 | 0 | 4 | 0 |
| 全量初始化：Blocking Snapshot | 10 | 6 | 3 | 1 |
| Schema 演进：加列 | 8 | 6 | 2 | 0 |
| Schema 演进：类型加宽 | 4 | 2 | 2 | 0 |
| Schema 演进：破坏性 DDL | 8 | 5 | 3 | 0 |
| 异常恢复：Source | 6 | 3 | 3 | 0 |
| 异常恢复：S3 Sink | 4 | 2 | 2 | 0 |
| 异常恢复：DLT | 5 | 3 | 2 | 0 |
| 端到端：一致性 | 8 | 6 | 2 | 0 |
| 端到端：延迟 | 2 | 0 | 2 | 0 |
| 端到端：特殊场景 | 6 | 2 | 4 | 0 |
| 性能与稳定性 | 8 | 0 | 7 | 1 |
| Schema Comment 与元数据链路 | 8 | 4 | 3 | 1 |
| **合计** | **167** | **99** | **62** | **6** |
