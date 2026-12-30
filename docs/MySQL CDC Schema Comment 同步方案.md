# MySQL CDC 全链路 Schema Comment 同步方案

> **历史方案 / 背景资料**　旧 Delta 注释元仓仅用于设计追溯。当前在 MySQL 管理源 Schema，加载前协调目标表与列注释。 现行入口见[文档导航](./README.md)。

## 1. 背景与适用范围

* 本方案解决的是 **MySQL Schema Comment 在 Databricks ODS 层的同步问题**，不是替代主业务 CDC 链路。
* 当前项目中，**Schema Change 旁路**采用的是 `Debezium Schema Change Topic → Kafka Connect S3 JSON Sink → S3 → Unity Catalog Volume → Lakeflow Spark Declarative Pipelines（SDP）`。
* 主业务数据链路可能仍包含 Avro、业务 ODS 打平等处理，但 **Comment 同步本身依赖的是独立的 Schema Change JSON 旁路**。
* 若仓库源码与某次历史运行日志存在差异，应优先以当前仓库源码为准；运行参数差异应由部署版本单独确认。

在当前的 MySQL CDC 数仓链路中，表注释（Table Comment）和列注释（Column Comment）不会随着业务数据自动进入 Databricks Unity Catalog 中的 ODS 表。即使源端已经在 MySQL 中维护了完善的注释体系，经过 CDC、序列化、落地、打平后，这些元数据也会丢失。

主要原因包括：

1. **Schema 元数据与业务数据天然分离**：表注释、列注释属于结构元数据，不会像普通字段一样稳定地出现在业务 CDC 数据流中。
2. **Spark 读取链路不会自动保留注释语义**：即使上游工具解析了注释，Databricks 在读取 JSON / Avro / Struct 时也不会自动把这些注释映射为 Unity Catalog 表字段注释。
3. **ODS 层存在字段投影与打平**：业务 ODS 表通常是对 CDC 数据做标准化命名和字段展开后的结果，原始 Schema Metadata 不会自然继承。
4. **Streaming Table 的列注释更新受限**：对于由 Lakeflow Spark Declarative Pipelines 管理的 Streaming Table，不能直接依赖 `ALTER TABLE ALTER COLUMN COMMENT` 完成列注释修改。

因此，需要建设一条与业务数据解耦、但又与数仓 ODS 表保持映射关系的 **Schema Comment 旁路同步链路**。

## 2. 架构约束与设计原则

在方案设计前，需要先明确当前项目遵守的约束：

1. **Databricks 仅通过 S3 接入外部数据**：Databricks 不直连 Kafka 或 MySQL，统一通过 S3 Landing Zone 与 Unity Catalog Volume 接入。
2. **Schema 信息要资产化**：MySQL 的库、表、列、类型、主键、注释等元数据需要以结构化 Delta 表形式持久保存，而不是一次性消费。
3. **Comment 同步必须独立运行**：注释应用逻辑不能耦合到业务 ODS 管道中，而应作为单独 Job 增量处理。
4. **多实例统一接入**：新增 MySQL 实例后，不应要求 Databricks 侧复制多套代码或新增多条流。
5. **允许外部进程回写状态**：Comment 同步任务会回写 `mysql_schema_history` 的状态字段，因此下游物化快照流必须显式处理这些 update commit。

基于以上约束，方案遵循以下设计原则：

* S3 落地优先
* Volume 统一访问
* Schema 元数据结构化入仓
* Comment 同步任务独立编排
* 用状态字段实现增量幂等处理
* 用临时流视图隔离外部更新对下游流的影响

## 3. 方案选型与对比

### 方案一：Databricks 直连 MySQL 定时拉取 `information_schema`

通过 Databricks Job 定时 JDBC 连接 MySQL，直接拉取 `information_schema.tables` 与 `information_schema.columns` 的注释信息。

* 劣势：
  1. 违反“仅通过 S3 接入”的架构约束。
  2. 需要维护数据库账号、网络、权限、白名单等额外依赖。
  3. 难以与实际 CDC 覆盖范围保持一致。
  4. 无法天然形成 Schema 变更事件历史。

### 方案二：在 DDL 发布平台通过 Webhook 直接调用 Databricks API

在数据库变更平台执行 DDL 时，直接通知 Databricks 写入表注释与列注释。

* 劣势：
  1. 依赖上游必须有成熟的 DDL 发布平台。
  2. 注释直接写目标表，缺乏独立元数据资产沉淀。
  3. 无法补偿漏发、重放、历史回溯等问题。

### 方案三：Schema Change 事件经 S3 落地后入仓，再驱动 Comment 同步（最终选型）

使用 Debezium 的 Schema Change Topic 捕获 DDL 变更，再通过 Kafka Connect S3 Sink 将 JSON 事件落地到 S3，Databricks 通过 Volume 接入并写入 `mysql_schema_history`，最终由独立 Job 读取未完成事件，把 Comment 应用到 ODS 表。

* 优势：
  1. 符合现有接入边界，无需 Databricks 直连 MySQL 或 Kafka。
  2. 形成独立、可查询、可审计的 MySQL Schema 元数据资产。
  3. 新增实例时，Databricks 侧通常无需改代码。
  4. Comment 同步任务天然具备重试、幂等和状态跟踪能力。
  5. 可以保留完整 DDL 演进历史，并派生“最新快照表”。

因此，项目最终采用方案三。

---

## 4. 核心方案设计

### 4.1 整体架构与数据流向

```text
MySQL DDL 变更（多实例：i001, i002, i003, ...）
    ↓
Debezium
  include.schema.changes = true
  include.schema.comments = true
    ↓
Kafka Schema Change Topic（JSON）
  例如：cdc.i002
    ↓
Kafka Connect S3 Sink Connector
  TimeBasedPartitioner，按小时目录写入
    ↓
S3 Landing Zone
  s3://.../landing/schema_changes/{topic}/{YYYYMMddHH}/
    ↓
Unity Catalog External Volume
  /Volumes/{catalog}/stg/mysql_schema_changes/
    ↓
Lakeflow Spark Declarative Pipelines（SDP）
  Auto Loader 单流接入所有实例文件
    ↓
stg.mysql_schema_history
  Streaming Table
  保存完整 Schema Change 历史与 comment 同步状态
    ↓
mysql_schema_history_stream
  temporary view
  skipChangeCommits = true
    ↓
stg.mysql_schema_latest
  通过 AUTO CDC / APPLY CHANGES 语义保留最新快照
    ↓
Comment Sync Job（独立 Job / Notebook）
  扫描 TTL 窗口内 comment_synced = false 的事件
  增量同步表注释与列注释到 ODS 表
  并回写 mysql_schema_history 状态
    ↓
ODS 表注释更新完成
```

项目实现中有两个关键落地点：

1. `mysql_schema_history` 是由 SDP 自动创建和维护的 Streaming Table。
2. `mysql_schema_latest` **不是直接读取 `mysql_schema_history`**，而是通过 `mysql_schema_history_stream` 临时视图，并启用 `skipChangeCommits=true`，避免 Comment 同步任务对 history 表的 `UPDATE` 影响下游流消费。

### 4.2 各层职责详述

#### 4.2.1 Debezium 侧

Debezium 负责从 MySQL binlog 中捕获 DDL，并将完整表结构变化写入 Schema Change Topic。

需要开启的关键参数：

* `include.schema.changes = true`
* `include.schema.comments = true`

其中：

* `source.name` 对应 Debezium connector 的 `topic.prefix`，例如 `cdc.i002`
* `tableChanges[].table.columns[].comment` 保存列注释
* `tableChanges[].table.comment` 保存表注释

> 全库 Schema 捕获说明
>
> Debezium 的 Schema Change Topic 以数据库粒度捕获 DDL，不只覆盖 `table.include.list` 中做数据 CDC 的表。也就是说，某个数据库只要被 connector 纳入范围，该数据库中的所有 DDL 都可能进入 Schema Change Topic。
>
> 这在本方案中是有益的：
>
> * 可以沉淀完整数据库元数据资产
> * 无需维护额外的 schema 白名单
> * ODS Comment 同步任务会通过 ODS 表存在性检查自然过滤掉非 CDC 表

#### 4.2.2 Kafka Connect S3 Sink

项目方案中，Schema Change Topic 不是被 Databricks 直接消费，而是先落到 S3。

建议配置特征如下：

* 使用 `io.confluent.connect.s3.S3SinkConnector`
* 使用 JSON 格式落盘
* 使用 `TimeBasedPartitioner` 按小时分区
* `flush.size = 1`，让单条 DDL 尽快落盘
* **`timestamp.extractor = RecordField`** + **`timestamp.field = ts_ms`**（Schema Change JSON **无** `source.ts_ms`，勿与业务 Avro Sink 的 `source.ts_ms` 混用；**勿用 `Wallclock`**）

示例：

```json
{
  "name": "s3-sink-schema-changes-i002",
  "config": {
    "connector.class": "io.confluent.connect.s3.S3SinkConnector",
    "topics": "cdc.i002",
    "s3.bucket.name": "your-bucket",
    "s3.region": "ap-southeast-1",
    "topics.dir": "landing/schema_changes",
    "format.class": "io.confluent.connect.s3.format.json.JsonFormat",
    "storage.class": "io.confluent.connect.s3.storage.S3Storage",
    "flush.size": 1,
    "rotate.interval.ms": 60000,
    "partitioner.class": "io.confluent.connect.storage.partitioner.TimeBasedPartitioner",
    "partition.duration.ms": 3600000,
    "path.format": "'YYYYMMddHH'",
    "locale": "en-US",
    "timezone": "Asia/Shanghai",
    "timestamp.extractor": "RecordField",
    "timestamp.field": "ts_ms"
  }
}
```

落地目录示例：

```text
s3://your-bucket/landing/schema_changes/
├── cdc.i002/
│   ├── 2025011510/
│   │   └── cdc.i002+0+0000000000.json
│   └── 2025011511/
│       └── cdc.i002+0+0000000001.json
├── cdc.i003/
│   ├── 2025011510/
│   │   └── cdc.i003+0+0000000000.json
│   └── ...
```

#### 4.2.3 Unity Catalog External Volume

Databricks 通过 Unity Catalog Volume 暴露 S3 Landing Zone 中的 schema change 文件。

示例：

```sql
CREATE EXTERNAL LOCATION IF NOT EXISTS landing_s3
URL 's3://your-bucket/landing/'
WITH (STORAGE CREDENTIAL your_s3_credential);

CREATE EXTERNAL VOLUME IF NOT EXISTS {catalog}.stg.mysql_schema_changes
LOCATION 's3://your-bucket/landing/schema_changes/';
```

项目中的读取根路径为：

```python
CATALOG_NAME = "{catalog}"
META_SCHEMA = "stg"
VOLUME_ROOT = f"/Volumes/{CATALOG_NAME}/{META_SCHEMA}/mysql_schema_changes/"
```

Volume 接入的好处：

* 权限治理统一由 Unity Catalog 管控
* 代码只依赖 `/Volumes/...` 抽象路径
* 底层 S3 路径迁移时，上层读取代码改动更小

#### 4.2.4 Databricks 侧：Schema 元数据入仓

项目采用 **单个 Auto Loader 流** 统一读取所有实例的 Schema Change JSON 文件。

关键设计点：

* `cloudFiles.format = json`
* `cloudFiles.includeExistingFiles = true`
* 显式提供 `schema_change_schema`
* 对 `tableChanges` 做 `explode`
* 通过 `regexp_extract(source.name, '^cdc\.(.+)$', 1)` 提取 `instance_name`
* 通过 `regexp_extract(change.id, '"([^"]+)"$', 1)` 提取 `table_name`

单流方案的优势：

* Databricks 侧不维护实例列表
* 新增实例时，只要 S3 落地到同一 Volume 根目录即可自动被发现
* 只有一条 Streaming Query，资源占用和运维复杂度更低

### 4.3 Debezium Schema Change 消息结构

当 MySQL 执行如下 DDL：

```sql
ALTER TABLE orders ADD COLUMN region_code CHAR(2) COMMENT '区域编码';
```

Debezium 输出到 Schema Change Topic 的核心结构类似：

```json
{
  "source": {
    "name": "cdc.i002",
    "server_id": 184055,
    "db": "bigdata_test",
    "table": "orders",
    "file": "mysql-bin.000003",
    "pos": 12345,
    "snapshot": "false"
  },
  "ts_ms": 1705305600000,
  "databaseName": "bigdata_test",
  "ddl": "ALTER TABLE orders ADD COLUMN region_code CHAR(2) COMMENT '区域编码';",
  "tableChanges": [
    {
      "type": "ALTER",
      "id": "\"bigdata_test\".\"orders\"",
      "table": {
        "defaultCharsetName": "utf8mb4",
        "primaryKeyColumnNames": ["order_id"],
        "comment": "订单事实表",
        "columns": [
          {
            "name": "order_id",
            "typeName": "BIGINT",
            "typeExpression": "BIGINT",
            "jdbcType": -5,
            "length": 20,
            "scale": 0,
            "position": 1,
            "optional": false,
            "autoIncremented": true,
            "generated": false,
            "comment": "主键",
            "defaultValueExpression": null,
            "enumValues": null
          },
          {
            "name": "region_code",
            "typeName": "CHAR",
            "typeExpression": "CHAR",
            "jdbcType": 1,
            "length": 2,
            "scale": 0,
            "position": 2,
            "optional": true,
            "autoIncremented": false,
            "generated": false,
            "comment": "区域编码",
            "defaultValueExpression": null,
            "enumValues": null
          }
        ]
      }
    }
  ]
}
```

说明：

* 消息字段位于 JSON 顶层，没有 `payload` 包裹。
* **`source` 块不含 `ts_ms`**（与业务 Envelope 不同）；事件时间取顶层 **`ts_ms`**。
* `source.name` 就是 connector 的 `topic.prefix`。
* `change.id` 格式为 `"database"."table"`。
* 每次 Schema Change 事件中的 `columns` 都是 **DDL 执行后的完整表结构**，因此后续可以直接覆盖式维护最新快照。

### 4.4 元数据资产表设计

### 4.4.1 `mysql_schema_history` 的逻辑字段模型

`mysql_schema_history` 保存完整 Schema 事件历史，同时承载 Comment 同步状态。

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `event_id` | STRING | 事件唯一标识，代码中通过 `uuid()` 生成 |
| `event_ts` | TIMESTAMP | 事件时间，来自顶层 **`ts_ms`**（`timestamp_millis(ts_ms)`）；Schema Change 消息无 `source.ts_ms` |
| `ingested_at` | TIMESTAMP | 入仓时间 |
| `instance_name` | STRING | 从 `source.name` 解析出的实例标识，如 `i002` |
| `database_name` | STRING | MySQL 数据库名 |
| `table_name` | STRING | 从 `change.id` 提取出的表名 |
| `ddl_type` | STRING | `CREATE` / `ALTER` |
| `ddl_sql` | STRING | 原始 DDL |
| `table_comment` | STRING | 表注释 |
| `primary_keys` | ARRAY<STRING> | 主键列列表 |
| `charset` | STRING | 默认字符集 |
| `columns` | ARRAY<STRUCT<...>> | 完整列定义，包含类型、长度、默认值、comment 等 |
| `comment_synced` | BOOLEAN | Comment 是否已完成同步 |
| `comment_synced_at` | TIMESTAMP | 最近一次同步时间 |
| `comment_sync_note` | STRING | JSON 字符串，记录表注释、列注释、missing 列和错误信息 |

其中 `comment_sync_note` 的当前格式约定为：

```json
{
  "table_comment_synced": true,
  "synced_columns": ["id", "name"],
  "missing_columns": ["legacy_col"],
  "errors": []
}
```

### 4.4.2 `mysql_schema_history` 的实际建表方式

该表不是通过手工 `CREATE TABLE` 维护，而是由 SDP 中的 `@dp.table` 自动创建。项目中的实际实现如下：

```python
from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col, explode, current_timestamp, lit, expr, regexp_extract
)
from pyspark.sql.types import *

# ============ 配置参数 (从 pipeline configuration 引入) ============
CATALOG_NAME = spark.conf.get("catalog")
STG_SCHEMA = spark.conf.get("stg_schema")
ODS_SCHEMA = spark.conf.get("ods_schema")

# External Volume 路径 - 覆盖所有实例, 新增实例无需修改此处
VOLUME_ROOT = f"/Volumes/{CATALOG_NAME}/{STG_SCHEMA}/mysql_schema_changes/"

# ============ Schema Change JSON 的解析 Schema ============
# 注意: Debezium schema change 消息的字段在顶层，无 payload 包裹
schema_change_schema = StructType([
    StructField("source", StructType([
        StructField("name", StringType()),
        StructField("ts_ms", LongType()),
        StructField("server_id", LongType()),
        StructField("db", StringType()),
        StructField("table", StringType()),
        StructField("file", StringType()),
        StructField("pos", LongType()),
        StructField("snapshot", StringType())
    ])),
    StructField("ts_ms", LongType()),
    StructField("databaseName", StringType()),
    StructField("ddl", StringType()),
    StructField("tableChanges", ArrayType(StructType([
        StructField("type", StringType()),
        StructField("id", StringType()),
        StructField("table", StructType([
            StructField("defaultCharsetName", StringType()),
            StructField("primaryKeyColumnNames", ArrayType(StringType())),
            StructField("comment", StringType()),
            StructField("columns", ArrayType(StructType([
                StructField("name", StringType()),
                StructField("typeName", StringType()),
                StructField("typeExpression", StringType()),
                StructField("jdbcType", IntegerType()),
                StructField("length", IntegerType()),
                StructField("scale", IntegerType()),
                StructField("position", IntegerType()),
                StructField("optional", BooleanType()),
                StructField("autoIncremented", BooleanType()),
                StructField("generated", BooleanType()),
                StructField("comment", StringType()),
                StructField("defaultValueExpression", StringType()),
                StructField("enumValues", ArrayType(StringType()))
            ])))
        ]))
    ])))
])


# ============ Streaming Table: stg_mysql_schema_history_rt ============
@dp.table(
    name="stg_mysql_schema_history_rt",
    cluster_by=["instance_name", "database_name", "event_ts"],
    table_properties={
        # "delta.deletedFileRetentionDuration": "180 days",
        # "delta.logRetentionDuration": "180 days"
    }
)
def stg_mysql_schema_history_rt():
    # Auto Loader 单流读取 Volume 根目录
    df_raw = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("cloudFiles.maxFilesPerTrigger", "1000")
        .option("cloudFiles.maxFileAge", "14 days")
        .option("cloudFiles.useManagedFileEvents", "true")
        #.option("cloudFiles.useNotifications", "true")
        #.option("cloudFiles.backfillInterval", "1 day")
        .option("multiLine", "false")
        .schema(schema_change_schema)
        .load(VOLUME_ROOT)
    )

    # 解析、展平、从 source.name 提取 instance_name
    # source.name 示例: "cdc.i002" → 去掉 "cdc." 前缀得到 "i002"
    # change.id 示例: "bigdata_test"."orders" → 提取最后一对引号内的表名
    df_parsed = (
        df_raw
        .select(
            explode("tableChanges").alias("change"),
            col("source"),
            col("databaseName"),
            col("ddl"),
            col("ts_ms"),
            col("_metadata.file_path").alias("file_path")
        )
        .filter(col("change.type").isin("CREATE", "ALTER"))
        .select(
            expr("uuid()").alias("event_id"),
            expr("timestamp_millis(coalesce(source.ts_ms, ts_ms))").alias("event_ts"),
            current_timestamp().alias("ingested_at"),
            # 从 source.name 提取 instance_name: "cdc.i002" → "i002"
            regexp_extract(
                col("source.name"),
                r"^cdc\.(.+)$", 1
            ).alias("instance_name"),
            col("databaseName").alias("database_name"),
            # 从 change.id 提取纯表名，去除库名前缀和引号:
            # "bigdata_test"."orders" → orders | "bigdata_test.orders" → orders
            regexp_extract(
                col("change.id"),
                r'["\.]([^"\.]+)"?\s*$', 1
            ).alias("table_name"),
            col("change.type").alias("ddl_type"),
            col("ddl").alias("ddl_sql"),
            col("change.table.comment").alias("table_comment"),
            col("change.table.primaryKeyColumnNames").alias("primary_keys"),
            col("change.table.defaultCharsetName").alias("charset"),
            # 列信息直接使用 Debezium 结构化数据 (需 connector 配置 include.schema.comments=true)
            col("change.table.columns").alias("columns"),
            lit(False).alias("comment_synced"),
            lit(None).cast("timestamp").alias("comment_synced_at"),
            lit(None).cast("string").alias("comment_sync_note"),
        )
    )

    return df_parsed

```

### 4.4.3 `mysql_schema_latest` 的实际实现

项目通过 `mysql_schema_history_stream` 临时视图给下游最新快照流提供输入：

```python
# ============ ODS 层: ods_mysql_schema_latest_hi (物化最新快照) ============
# 从 stg_mysql_schema_history_rt 事件流合并，按 (instance_name, database_name, table_name) 保留最新完整 schema
# 物化持久存储，不受 history 表生命周期管理影响

# Intermediate view to skip UPDATE commits from external processes (e.g. comment sync)
@dp.temporary_view()
def mysql_schema_history_stream():
    return (
        spark.readStream
        .option("skipChangeCommits", "true")
        .table("stg_mysql_schema_history_rt")
    )


ODS_TABLE_FQN = f"{CATALOG_NAME}.{ODS_SCHEMA}.ods_mysql_schema_latest_hi"

dp.create_streaming_table(
    name=ODS_TABLE_FQN,
    table_properties={
        "delta.columnMapping.mode": "name",
        "delta.universalFormat.enabledFormats": "compatibility",
        "delta.universalFormat.compatibility.location": f"s3://bigdata-sg-cdc/iceberg_compat/{ODS_SCHEMA}/ods_mysql_schema_latest_hi"
    },
    comment="MySQL 各表最新 schema 快照 - 物化持久存储，按 (instance, db, table) 合并保留最新"
)

dp.create_auto_cdc_flow(
    target=ODS_TABLE_FQN,
    source="mysql_schema_history_stream",
    keys=["instance_name", "database_name", "table_name"],
    sequence_by="event_ts",
    except_column_list=["comment_synced", "comment_synced_at", "comment_sync_note"]
)

```

设计说明：

1. `mysql_schema_latest` 以 `(instance_name, database_name, table_name)` 为 key 保留最新记录。
2. `except_column_list` 排除了 Comment 同步状态字段，只保留纯 Schema 元数据。
3. 因为独立 Comment Job 会对 `mysql_schema_history` 执行 `UPDATE`，所以必须使用 `skipChangeCommits=true`，否则下游流可能被外部更新影响。
4. 由于 Debezium 事件中包含变更后的完整列定义，因此这里采用覆盖式“最新快照”即可，不需要做跨事件列级 merge。

### 4.5 Comment 同步逻辑（独立 Job，增量状态驱动）

Comment 同步不在 SDP 管道内执行，而是由独立 Notebook Job 周期性运行。其职责是：

* 扫描 `mysql_schema_history` 中尚未完成的事件
* 对已存在的 ODS 表应用表注释与列注释
* 把处理结果回写到 `comment_synced`、`comment_synced_at`、`comment_sync_note`

### 4.5.1 关键规则

| 场景 | 行为 | 状态更新 |
| --- | --- | --- |
| ODS 表不存在 | 跳过，等待后续重试 | 不改状态 |
| 表注释成功 | 执行 `COMMENT ON TABLE` | `table_comment_synced=true` |
| 列注释成功 | 通过 UC REST API PATCH 批量写回 | 追加到 `synced_columns` |
| ODS 中不存在该列 | 不报错阻塞 | 追加到 `missing_columns` |
| 全部可处理项完成 | 标记事件完成 | `comment_synced=true` |
| 超过 TTL 仍未完成 | 标记过期 | `comment_synced=true`，记录过期错误 |

### 4.5.2 ODS 表命名映射

当前项目中，Comment 任务映射出的 ODS 表名规则为：

```python
ods_table_fqn = f"{CATALOG_NAME}.{ODS_SCHEMA}.ods_{database_name}__{table_name}_{instance_name}_hi"
```

### 4.5.3 Comment 同步任务示例代码

```python
import json
import requests
from pyspark.sql.functions import col, current_timestamp, lit, expr
from datetime import datetime, timedelta

# ============ 配置参数 ============
CATALOG_NAME = dbutils.widgets.get("catalog")
STG_SCHEMA = dbutils.widgets.get("stg_schema")
ODS_SCHEMA = dbutils.widgets.get("ods_schema")
META_TABLE = f"{CATALOG_NAME}.{STG_SCHEMA}.stg_mysql_schema_history_rt"

# 事件处理窗口: 仅处理最近 1 天内的事件，超出则强制过期
EVENT_TTL_HOURS = 24

# UC REST API 凭据
API_HOST = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiUrl().get()
API_TOKEN = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()
API_HEADERS = {"Authorization": f"Bearer {API_TOKEN}", "Content-Type": "application/json"}

# ============ 辅助函数 ============
def parse_sync_note(note_str):
    """解析 comment_sync_note JSON，返回进度字典"""
    if not note_str:
        return {
            "table_comment_synced": False,
            "synced_columns": [],
            "missing_columns": [],
            "errors": []
        }
    try:
        return json.loads(note_str)
    except (json.JSONDecodeError, TypeError):
        # 兼容旧格式的纯文本 note
        return {
            "table_comment_synced": False,
            "synced_columns": [],
            "missing_columns": [],
            "errors": [note_str] if note_str else []
        }


def get_ods_columns(spark, ods_table_fqn):
    """获取 ODS 表的实际列名集合"""
    try:
        fields = spark.table(ods_table_fqn).schema.fieldNames()
        return set(fields)
    except Exception:
        return set()


def sync_column_comments_via_api(table_fqn, column_comments_map):
    """
    通过 Unity Catalog REST API 批量设置列注释 (绕过 Streaming Table 的 ALTER 限制)
    
    Args:
        table_fqn: 完全限定表名 (catalog.schema.table)
        column_comments_map: {col_name: comment} 需要设置的列注释
    
    Returns:
        (synced_cols, failed_cols, error_msg)
    """
    synced = []
    failed = []
    
    # GET 当前表的列信息
    resp = requests.get(
        f"{API_HOST}/api/2.1/unity-catalog/tables/{table_fqn}",
        headers=API_HEADERS
    )
    if resp.status_code != 200:
        return synced, list(column_comments_map.keys()), f"GET table failed: {resp.status_code}"
    
    table_info = resp.json()
    columns = table_info.get("columns", [])
    
    # 更新需要设置注释的列
    col_name_set = set()
    for c in columns:
        col_name_set.add(c["name"])
        if c["name"] in column_comments_map:
            c["comment"] = column_comments_map[c["name"]]
            synced.append(c["name"])
    
    # 记录 ODS 表中不存在的列
    for col_name in column_comments_map:
        if col_name not in col_name_set:
            failed.append(col_name)
    
    if not synced:
        return synced, failed, None
    
    # PATCH 更新
    patch_resp = requests.patch(
        f"{API_HOST}/api/2.1/unity-catalog/tables/{table_fqn}",
        headers=API_HEADERS,
        json={"columns": columns}
    )
    
    if patch_resp.status_code != 200:
        return [], list(column_comments_map.keys()), f"PATCH failed: {patch_resp.status_code} {patch_resp.text[:200]}"
    
    return synced, failed, None


print(f"[CONFIG] META_TABLE = {META_TABLE}")
print(f"[CONFIG] ODS_SCHEMA = {CATALOG_NAME}.{ODS_SCHEMA}")
print(f"[CONFIG] EVENT_TTL_HOURS = {EVENT_TTL_HOURS}")
print(f"[CONFIG] API approach: UC REST API for column comments (bypasses ST restriction)")

# ============ Step 1: 过期处理 - 超过 TTL 的事件强制标记为已处理 ============
expired_note = json.dumps({
    "table_comment_synced": False,
    "synced_columns": [],
    "missing_columns": [],
    "errors": ["expired: event exceeded 24h TTL without full sync"]
}, ensure_ascii=False)

# 使用 SQL UPDATE (兼容 SDP 管理的 Streaming Table)
spark.sql(f"""
    UPDATE {META_TABLE}
    SET comment_synced = true,
        comment_synced_at = current_timestamp(),
        comment_sync_note = '{expired_note}'
    WHERE comment_synced = false
      AND event_ts < current_timestamp() - INTERVAL {EVENT_TTL_HOURS} HOURS
""")

print(f"[INFO] Expired events (>{EVENT_TTL_HOURS}h) marked as processed.")

# ============ Step 2: 扫描近 1 天内未完成的事件 ============
df_pending = (
    spark.read.table(META_TABLE)
    .filter(
        (col("comment_synced") == False) &
        (col("event_ts") >= expr(f"current_timestamp() - INTERVAL {EVENT_TTL_HOURS} HOURS"))
    )
    .orderBy("event_ts")  # 按时序处理，确保先 CREATE 后 ALTER
)

records = df_pending.collect()
print(f"[INFO] Found {len(records)} pending events within last {EVENT_TTL_HOURS}h to process.")

# ============ Step 3: 逐条增量处理 ============

# 设置 catalog 上下文
spark.sql(f"USE CATALOG {CATALOG_NAME}")


def table_exists(table_fqn):
    """检查表是否存在（兼容 Unity Catalog 3-part 名称）"""
    try:
        spark.sql(f"DESCRIBE TABLE {table_fqn}")
        return True
    except Exception:
        return False


processed_count = 0
for row in records:
    instance_name = row.instance_name
    database_name = row.database_name
    table_name = row.table_name
    event_id = row.event_id

    # 跳过 table_name 包含异常字符的记录 (如带数据库前缀 "db.table")
    if '.' in table_name:
        print(f"[SKIP] Invalid table_name '{table_name}' (contains dot). Skipping.")
        continue

    # 映射到 ODS 表名规范
    ods_table_fqn = f"{CATALOG_NAME}.{ODS_SCHEMA}.ods_{database_name}__{table_name}_{instance_name}_hi"

    # ---- 检查 ODS 表是否存在 ----
    if not table_exists(ods_table_fqn):
        # ODS 表尚未创建: 不修改任何状态，下次调度重试
        print(f"[SKIP] ODS table {ods_table_fqn} not exists. No state change.")
        continue

    # ---- 解析已有同步进度 ----
    progress = parse_sync_note(row.comment_sync_note)
    synced_columns = set(progress.get("synced_columns", []))
    missing_columns = set(progress.get("missing_columns", []))
    errors = list(progress.get("errors", []))
    table_comment_synced = progress.get("table_comment_synced", False)

    # ---- 同步表注释 (COMMENT ON TABLE 对 Streaming Table 有效) ----
    if not table_comment_synced and row.table_comment:
        safe_comment = row.table_comment.replace("'", "\\'")
        try:
            spark.sql(f"COMMENT ON TABLE {ods_table_fqn} IS '{safe_comment}（Mysql Binlog 事件表，已打平业务字段）'")
            table_comment_synced = True
        except Exception as e:
            errors.append(f"Table comment failed: {e}")

    # ---- 同步列注释 (通过 UC REST API, 绕过 Streaming Table ALTER 限制) ----
    columns_with_comment = []
    columns_to_sync = {}  # {col_name: comment} 本次需要同步的列

    if row.columns:
        for col_info in row.columns:
            col_name = col_info.name
            col_comment = col_info.comment
            if not col_comment:
                continue  # 无注释的列不需要处理

            columns_with_comment.append(col_name)

            # 跳过已成功同步的列
            if col_name in synced_columns:
                continue

            # 跳过已确认不存在的列 (避免重复请求 API)
            if col_name in missing_columns:
                continue

            columns_to_sync[col_name] = col_comment

    # 批量通过 UC API 同步列注释
    if columns_to_sync:
        api_synced, api_missing, api_error = sync_column_comments_via_api(
            ods_table_fqn, columns_to_sync
        )
        synced_columns.update(api_synced)
        missing_columns.update(api_missing)
        if api_error:
            errors.append(api_error)

    # ---- 判断是否全部完成 ----
    all_columns_handled = all(
        c in synced_columns or c in missing_columns
        for c in columns_with_comment
    )
    table_comment_handled = table_comment_synced or not row.table_comment
    is_fully_synced = table_comment_handled and all_columns_handled

    # ---- 回写状态 (使用 SQL UPDATE) ----
    new_note = json.dumps({
        "table_comment_synced": table_comment_synced,
        "synced_columns": sorted(list(synced_columns)),
        "missing_columns": sorted(list(missing_columns)),
        "errors": errors[-10:]  # 只保留最近 10 条错误
    }, ensure_ascii=False)

    # 转义 note 中的单引号
    escaped_note = new_note.replace("'", "\\'")
    spark.sql(f"""
        UPDATE {META_TABLE}
        SET comment_synced = {str(is_fully_synced).lower()},
            comment_synced_at = current_timestamp(),
            comment_sync_note = '{escaped_note}'
        WHERE event_id = '{event_id}'
    """)

    processed_count += 1
    status = "[DONE]" if is_fully_synced else "[PARTIAL]"
    synced_count = len(synced_columns)
    total_count = len(columns_with_comment)
    print(f"{status} {ods_table_fqn} | table_comment={'OK' if table_comment_synced else 'N/A'} | columns={synced_count}/{total_count} synced, {len(missing_columns)} missing")

print(f"\n[DONE] Comment sync completed. Processed {processed_count}/{len(records)} events.")

```

### 4.5.5 关键实现说明

1. **表注释通过 SQL 更新**：`COMMENT ON TABLE` 对 Streaming Table 可用。
2. **列注释通过 UC REST API 更新**：当前方案绕过了 Streaming Table 对 `ALTER TABLE ALTER COLUMN COMMENT` 的限制。
3. **以事件状态驱动增量处理**：`synced_columns` 与 `missing_columns` 避免对同一列重复发起 PATCH。
4. **按事件时间顺序处理**：`orderBy(event_ts)` 确保 CREATE / ALTER 基本按时序执行。
5. **通过 `DESCRIBE TABLE` 判断 ODS 表是否存在**：兼容 Unity Catalog 三段式表名。
6. **允许回写 history 表**：这是项目当前设计的一部分，因此才需要下游 latest 流使用 `skipChangeCommits=true`。

## 5. 元数据查询与运维示例

### 5.1 查询某表最新 Schema 快照

```sql
SELECT table_name, col.name, col.typeExpression, col.comment
FROM {catalog}.stg.mysql_schema_latest
LATERAL VIEW explode(columns) AS col
WHERE instance_name = 'i002'
  AND database_name = 'bigdata_test'
  AND table_name = 'orders';
```

### 5.2 查询某表 Schema 演进历史

```sql
SELECT event_ts, ddl_type, ddl_sql, table_comment
FROM {catalog}.stg.mysql_schema_history
WHERE instance_name = 'i002'
  AND database_name = 'bigdata_test'
  AND table_name = 'orders'
ORDER BY event_ts DESC;
```

### 5.3 查询待同步积压事件

```sql
SELECT instance_name, database_name, table_name, ddl_type, event_ts, comment_sync_note
FROM {catalog}.stg.mysql_schema_history
WHERE comment_synced = false
  AND event_ts >= current_timestamp() - INTERVAL 24 HOURS
ORDER BY event_ts;
```

### 5.4 查询存在 missing 列的事件

```sql
SELECT instance_name, database_name, table_name,
       comment_synced, comment_synced_at, comment_sync_note
FROM {catalog}.stg.mysql_schema_history
WHERE comment_sync_note LIKE '%missing_columns%'
  AND comment_sync_note NOT LIKE '%"missing_columns": []%'
ORDER BY comment_synced_at DESC;
```

### 5.5 统计实例 / 库级覆盖情况

```sql
SELECT instance_name,
       database_name,
       COUNT(DISTINCT table_name) AS total_schema_tables,
       COUNT(DISTINCT CASE WHEN comment_synced = true THEN table_name END) AS synced_tables
FROM {catalog}.stg.mysql_schema_history
GROUP BY instance_name, database_name;
```

## 6. 任务编排

### 6.1 设计动机：按时效性拆分为两个独立 Job

接入和注释更新的时效性需求不同，因此拆为两个独立调度的 Job，而非单 Job 内的 Task 依赖：

| 关注点 | Schema 接入（SDP Pipeline） | Comment 同步（Notebook Job） |
| --- | --- | --- |
| 时效性要求 | 高——元数据变更应尽快落仓，对下游可查询 | 低——注释属于辅助信息，最终一致即可 |
| 运行模式 | 流式 / Triggered，随文件到达即处理 | 周期调度，按需重试 |
| 一致性保证 | Exactly-once（Auto Loader + Streaming Table） | 状态驱动幂等重试 + TTL 过期兜底 |
| 失败影响 | 阻塞元数据可见性 | 不影响数据可用性，仅延迟注释更新 |

拆分后，Schema 接入可以独立运行不受注释同步状态或失败的影响；Comment 同步可以安全地按自身节奏重试，不必绑定到流式管道的调度周期。

### 6.2 Job 1：Schema Ingest（SDP Pipeline）

```text
Job: CDC Schema Ingest
Type: Pipeline Task（SDP）
触发方式: Continuous / Triggered（根据成本策略选择）

职责:
  * Auto Loader 单流读取 Volume 下所有实例文件
  * 写入 stg.mysql_schema_history（Streaming Table）
  * 通过 mysql_schema_history_stream (skipChangeCommits=true)
    更新 ods.mysql_schema_latest（AUTO CDC 物化快照）
```

该 Job 独立运行，不依赖其他任务。SDP Pipeline 本身具备 checkpoint 和 exactly-once 语义，重启即续跑。

### 6.3 Job 2：Comment Apply（Notebook Job）

```text
Job: CDC Comment Apply
Type: Notebook Task
触发方式: 定时调度（如每小时 / 每日），或手动按需触发

职责:
  * 扫描 mysql_schema_history 中 TTL 窗口内 comment_synced = false 的事件
  * 对已存在的 ODS 表应用表注释与列注释
  * 回写 comment_synced / comment_synced_at / comment_sync_note
```

关键特性：

* **不要求实时**：注释属于元数据辅助信息，延迟数小时不影响业务查询。
* **重试安全**：任务通过 `comment_synced` 状态 + `synced_columns` / `missing_columns` 增量记录实现幂等，重复执行不会产生副作用。
* **TTL 过期兜底**：超过 `EVENT_TTL_HOURS` 仍未完成的事件会被强制标记过期，避免无限积压。
* **ODS 表不存在时静默跳过**：不修改任何状态，等待下次调度自然重试。

### 6.4 两个 Job 之间的隐式依赖

两个 Job 之间没有硬依赖（不需要 Task 级 `depends_on`），而是通过数据状态松耦合：

1. **Schema Ingest 先行**：只有 `mysql_schema_history` 中写入了事件，Comment Apply 才能扫描到待处理记录。
2. **ODS 业务表就绪**：Comment Apply 依赖 ODS 表已由业务 SDP 管道创建并完成 schema evolution。若未就绪则跳过，等下次调度重试。

因此，推荐的调度节奏为：

* Schema Ingest：持续运行或高频触发（如每 5~10 分钟）。
* Comment Apply：低频周期调度（如每小时或每日），在业务 ODS SDP 完成更新之后执行效果最佳。

这样可以减少以下问题：

* Schema 事件已到，但 ODS 表尚未创建
* 表已创建，但新列尚未完成 schema evolution
* PATCH 注释时找不到对应字段，导致进入 `missing_columns`

## 7. 注意事项与风险点

1. **全库 DDL 事件多于实际 CDC 表**

   * Debezium Schema Change Topic 会带来整个数据库的 DDL，不只局限于做业务 CDC 的表。
   * 这是预期行为。
   * Comment 同步任务会通过 ODS 表是否存在自然过滤无关表。

2. **`mysql_schema_history` 会被外部 Job 更新**

   * 当前设计中，Comment 同步任务会 `UPDATE {catalog}.stg.mysql_schema_history`。
   * 因此 `mysql_schema_latest` 的来源不能直接是 `spark.readStream.table("mysql_schema_history")`。
   * 必须通过 `skipChangeCommits=true` 隔离这类外部更新。

3. **当前项目使用 `cluster_by`，不是静态分区表**

   * `mysql_schema_history` 当前使用 `cluster_by=["instance_name", "database_name", "event_ts"]`。
   * 文档中不应再写成 `PARTITIONED BY (instance_name, database_name)` 的既定实现。

4. **ODS 表命名规则必须与实际项目一致**

   * 当前项目中采用 `_hi` 后缀：
     `ods_{database_name}__{table_name}_{instance_name}_hi`
   * 如果未来 ODS 命名规则调整，Comment 同步逻辑要同步修改。

5. **Streaming Table 列注释不能直接用 ALTER COLUMN COMMENT**

   * 这是当前方案采用 UC REST API PATCH 的直接原因。
   * 表级注释依然可通过 `COMMENT ON TABLE` 处理。

6. **`missing_columns` 代表时序问题或命名差异**

   * 可能是 ODS 表尚未完成 schema evolution。
   * 也可能是 ODS 对字段做了重命名或裁剪。
   * 该字段不应简单视为失败，更应作为运维排查信号。

7. **TTL 应与运维策略保持一致**

   * 当前源码默认 `EVENT_TTL_HOURS = 24`。
   * 若生产上希望更长的等待窗口，应统一到部署版本，不建议让文档、源码、任务参数三者长期不一致。

8. **单流读取带来统一性，也带来单点影响面**

   * 某个实例如果持续产生坏文件或异常 JSON，可能影响整条流。
   * 建议补充 bad records 处理策略，例如 rescue mode 或坏文件隔离。

## 8. 结论

当前方案已经形成一条完整闭环：

* 上游用 Debezium 采集 Schema Change 与 Comment
* 中间通过 Kafka Connect S3 Sink 落盘到 S3
* Databricks 通过 Volume + SDP 单流接入并沉淀为 `mysql_schema_history`
* 再通过 `mysql_schema_history_stream + skipChangeCommits=true` 维护 `mysql_schema_latest`
* 最后由独立 Comment Job 把表注释与列注释增量同步到 ODS
