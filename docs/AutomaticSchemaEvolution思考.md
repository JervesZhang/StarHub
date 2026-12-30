# AutomaticSchemaEvolution 思考

> **历史方案 / 背景资料**　自动合并仅供选型研究。当前按登记 Schema 和物理核验演进。 现行入口见[文档导航](./README.md)。

在构建基于 Databricks 的 MySQL CDC (Change Data Capture) 多路复用同步架构时，面对源端数据库发生的表结构变更（DDL，例如 `ALTER TABLE ADD COLUMN`），我们的代码逻辑并没有选择去直接提取和执行这些 DDL 语句，而是**将其仅仅作为一个“信号（Signal）”，转而去扫描紧随其后的真实 DML 数据以触发 Spark 的安全推断（Schema Inference）**。

这一设计是流处理与数据湖架构中经过实战检验的最佳实践，主要基于以下四大核心考量：

## 1. 规避 SQL 方言的“巴别塔”灾难（解析成本极高且易错）

Debezium 等 CDC 工具捕获到的 DDL 记录，通常包含的是 MySQL 原生的 SQL 字符串。例如：
`ALTER TABLE user_info ADD COLUMN age INT(11) DEFAULT 0 COMMENT '年龄' AFTER name;`

MySQL 的 DDL 语法与 Databricks / Delta Lake 的 SQL 语法（基于 Spark SQL）**存在巨大的方言差异**。如果在流任务中尝试去解析这句 DDL 并翻译成 Delta 的语法去执行：

- **开发成本极高**：你需要编写一个极其复杂的 SQL 解析器（Parser）来提取表名、操作类型、字段名和数据类型。
- **脆弱性**：你需要处理各种 MySQL 特有的关键字（如 `AFTER`、`CHARSET`、特定存储引擎指令等）。一旦业务侧发送了一条带有生僻语法的 DDL，流任务的正则表达式或解析逻辑就会崩溃，直接导致整个 CDC 同步链路中断。

## 2. 借力打力：充分利用 Delta Lake 强大的 Schema Auto-Merge

Databricks 的 Delta Lake 原生自带了非常强大的 Schema 自动演进（Auto-Merge）能力。通过在流任务或集群配置中全局开启该特性：

```scala
spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
```

有了这个特性，**我们根本就不需要去显式地向目标表发送 `ALTER TABLE` 指令**。
Delta 引擎的底层逻辑是：只要写入的 DataFrame 比目标表现有的 Schema 多出了新的列，Delta 在执行 `MERGE INTO` 或 `APPEND` 落盘时，会**自动在底层帮目标表把新列建好**。因此，我们的核心任务不是处理 DDL 语句，而是确保“把带有正确新列的 DataFrame 喂给 Delta”。

## 3. 所见即所得（WYSIWYG）：用真实数据推断最稳健

DDL 只是“元数据宣告”，而我们真正要存盘的是业务数据（DML JSON 载荷）。

我们的架构做法是：当探测到本微批有 DDL 发生时（意味着表结构可能发生了变化），我们不去解析那个复杂的 DDL 字符串，而是**直接去扫描微批中真实的业务变更数据（DML）**。
利用 Spark 原生的 JSON 推断能力：

```scala
val currentBatchJsonSchema = spark.read.json(dmlJsonDF).schema
```

Spark 会自动扫描一遍真实的 JSON 载荷，并立刻发现新增的字段及其数据类型。我们拿着这个真实推断出的 Schema 去解析 JSON 并落盘，Delta 就能自动完成演进。这种**数据驱动（Data-Driven）**的方式实现了与源端 SQL 方言的 100% 解耦。

## 4. 极致的容错性：天然免疫破坏性或无用的 DDL

在生产环境中，业务人员在源端 MySQL 经常会执行各种各样的 DDL 操作，例如：

- `CREATE INDEX ...` (建索引，对数仓无意义)
- `ALTER TABLE ... COMMENT ...` (修改表备注)
- `DROP COLUMN ...` (删除列)
- `TRUNCATE TABLE ...` (清空表数据)

如果代码试图去直接处理 DDL，就必须编写极其臃肿的 `if-else` 分支去判断：哪些 DDL 能在数仓执行？哪些要忽略？一旦判断失误就会引发灾难。

而采用**“安全推断”**策略，我们完全无视这些 DDL 的内容，只把它当成一个**“触发重新推断的信号”**：

- 如果 DBA 只是加了个索引，DML 数据结构没变，我们的推断结果也跟缓存一样，安全度过。
- 如果 DBA 删除了一个字段（数仓通常不轻易删字段以保留历史），推断出的新 Schema 拿掉了这个字段，但与我们的本地缓存合并（`.merge()` 取超集）后，依然会保留该字段（新数据中该字段值为 null），天然防止了由于源端删列导致的下游数仓逻辑雪崩。

---

## 总结

在 CDC 到 Delta Lake 的同步链路中，**不直接处理 DDL，而是利用 `is_ddl = true` 作为一个“信号枪”去触发对真实数据的重新推断**，是以极低的开发和维护成本，换取了对源端数据库变化的最高级别免疫力和健壮性。这一设计有效避免了流任务崩溃，保障了数据湖 ODS 层的极高稳定性。
