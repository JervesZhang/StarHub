# CDC 入湖保留STG层的建议

> **历史方案 / 背景资料**　STG Delta 为旧选型。本期使用 Landing 与两层 CDC ODS。 现行入口见[文档导航](./README.md)。

> **适用范围：海外 Databricks Delta Lake。**  
> 国内阿里云 Dataphin + StarRocks 路径以 OSS `hr=*.parquet` 为 Landing/STG，仓内不再建 `stg_*`；见《[MySQL CDC 国内阿里云 Dataphin StarRocks 入仓实践](./MySQL%20CDC%20国内阿里云%20Dataphin%20StarRocks%20入仓实践.md)》。本文论证的是 **Delta STG**（治理后的可查询中转），不是 StarRocks Envelope 表。

在设计 MySQL CDC 到 Databricks Delta Lake 的数据同步架构时，一个常见的疑问是：**既然在 S3 (Auto Loader) 或 Kafka 中已经有了全量的 CDC 原始数据，是否可以删除STG层，直接从数据源消费并多路复用输出到ODS层的分表物理表中？**

理论上这是完全可行的。直接从 S3 或 Kafka 消费数据，在 `foreachBatch` 中动态解析并多路复用写入ODS层），可以节省一份 Delta Lake 的存储成本，并减少一次流转的延迟（通常是 1 分钟左右的攒批延迟）。

然而，在实际生产架构（尤其是 Databricks 推荐的 Medallion 奖牌架构）中，**强烈建议保留STG层，不要跨层直连。** 跳过STG层会带来诸多运维、性能和架构上的隐患。以下是保留STG层的核心原因：

## 1. 极高的数据回放（Replay）与回填效率

- **无STG层的情况**：Kafka 通常有保留时间限制（如 7 天），过期数据会丢失。如果是 S3 上的原始 CDC 文件，它们通常是海量的、零碎的小文件（JSON 格式）。如果后续需要重构某张ODS层表，或者修复某个 Bug 需要回放几个月前的数据，直接从 S3 重新读取和解析海量小文件将极其缓慢且耗费计算资源。
- **有STG层的情况**：STG层是 Delta Lake 格式，配置了自动合并（Auto Compact）和写入优化。这意味着海量的 S3 小文件已经被高效压缩成了大的 Parquet 文件，并且具备了索引。当需要回放或重跑数据时，从STG层读取速度比直接读 S3 原始小文件快数十倍。

## 2. 解耦“摄入（Ingestion）”与“计算（Processing）”

- **无STG层的情况**：将“从 S3/Kafka 读取数据”与“动态推断 Schema、解析 JSON、执行复杂的 MERGE INTO 更新操作”耦合在了一个流任务中。一旦ODS层的复杂计算逻辑出错（例如某张表的 Schema 发生不兼容变更导致任务崩溃），**整个 CDC 数据链路都会停滞**，甚至可能影响到 Kafka 的积压。
- **有STG层的情况**：STG层任务是一个“只追加（Append-Only）”的哑管道（Dumb Pipe），逻辑极简，几乎永远不会失败。它确保 CDC 数据第一时间安全落地到数据湖。即使下游ODS层的复杂多路复用逻辑崩溃，STG层依然在持续、稳定地接收变更日志。

## 3. 提供统一且高效的原始数据排查接口

- **无STG层的情况**：当ODS层某张表的数据出现异常，需要排查源头 CDC 数据时，如果直接查 S3 上的 Avro 文件或 Kafka 会非常困难。无法用标准的 SQL 高效地检索特定时间段、特定主键的原始变更记录。
- **有STG层的情况**：STG层保留了完整的原生 CDC Envelope（如 `after`、`before` 等嵌套结构），并提供了一个标准的 SQL 接口。结合按日期/小时划分的物理分区（`__s3_part_dt`/`__s3_part_hr`），可以非常快速地执行诸如 `SELECT * FROM stg_bigdata_test__orders_mysql_a_rt WHERE __s3_part_dt = '2026-04-15' and __s3_part_hr = '10' AND after.order_id = 123` 的查询，这在日常数据验证和 Bug 排查时是无价的。

## 4. 避免对同一数据源的重复读取（Read Once 原则）

如果未来有其他业务线，或者有独立的流任务也需要订阅这些 CDC 原始数据（例如某些机器学习特征抽取直接需要原始的变更事件日志）：

- **无STG层的情况**：这些新任务要么去挤占 Kafka 的带宽，要么去重新扫描 S3 上的海量 Avro 小文件，增加存储 API 调用成本和解析开销。
- **有STG层的情况**：STG层作为一个高效的、支持并发读取的统一数据总线（Delta 格式），可以轻松满足多个下游任务（如 ODS 层、其他独立作业）的订阅需求。下游可以直接利用 Delta 的流式读取（`readStream`）和小时分区（`__s3_part_hr`）进行高效增量消费，而不会对源端（Kafka/S3）造成额外压力。

## 总结

虽然云存储（S3）里已经有一份数据，但它是**未经治理的原始格式**。Delta Lake STG层的作用是将这些松散的、格式各异的数据转化为**高性能、可查询、带事务、永久保留的统一格式**。

由于 S3 的对象存储成本非常低廉，多存储一份STG层 Delta 数据的成本通常可以忽略不计。相比之下，它为你带来的**容错性、排查便利性、解耦能力和数据回溯性能**是极其巨大的。因此，在构建企业级数据湖时，保留STG层是保障数据架构稳健性的最佳实践。
