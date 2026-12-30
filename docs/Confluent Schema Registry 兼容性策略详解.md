# Confluent Schema Registry 兼容性策略详解

> 兼容性规则可独立参考。Auto Loader 示例限历史流式链路，海外批加载按[平台架构](./数据集成平台架构设计.md)核验。

> `schema.compatibility.level` 控制新 schema 版本注册时与已有版本的校验规则。

---

## 1. 兼容性级别总览

| 策略 | 校验方向 | 含义 | 允许的变更 |
| --- | --- | --- | --- |
| `BACKWARD`（默认） | 新 schema 能读旧数据 | 新消费者兼容旧消息 | 删字段、加带默认值的字段、拓宽类型、重命名（新字段有默认值） |
| `BACKWARD_TRANSITIVE` | 新 schema 能读**所有**旧版本数据 | 同上，但跨所有历史版本 | 同上，更严格 |
| `FORWARD` | 旧 schema 能读新数据 | 旧消费者兼容新消息 | 加字段、删带默认值的字段、重命名（旧字段有默认值） |
| `FORWARD_TRANSITIVE` | 旧 schema 能读**所有**新版本数据 | 同上，跨所有历史版本 | 同上，更严格 |
| `FULL` | 双向兼容（最近两版） | 新旧消费者互通 | 仅加/删带默认值的字段、重命名（新旧字段均有默认值） |
| `FULL_TRANSITIVE` | 双向兼容（所有版本） | 最严格 | 同上，跨全版本 |
| `NONE` | 不校验 | 任意变更 | 任何变更都允许 |
| `DISABLED` | 禁用注册 | 不允许注册新 schema | 无 |

---

## 2. 各策略详细说明

> **重命名的本质**：Schema Registry 不识别"重命名"语义，字段改名等价于**删除旧字段 + 新增新字段**的 AND 操作。
> 是否通过兼容性校验取决于新旧字段各自是否有默认值。

### 2.1 BACKWARD（默认）

- **语义**：使用新 schema 的消费者可以读取使用旧 schema 写入的数据
- **校验对象**：新 schema（reader） vs 上一版本（writer）
- **典型用法**：消费者先升级，生产者后升级
- **允许**：
  - 删除字段（reader 忽略 writer 的多余字段）
  - 添加带默认值的字段（读旧数据时用默认值填充）
  - 类型拓宽（如 `int` -> `long`）
  - 重命名字段（新字段有默认值）— 分解为：删旧字段 ✓ + 加新字段（有默认值）✓
- **禁止**：
  - 添加无默认值的必填字段
  - 类型收窄（如 `long` -> `int`）
  - 重命名字段（新字段无默认值）— 分解为：删旧字段 ✓ + 加新字段（无默认值）✗

### 2.2 BACKWARD_TRANSITIVE

- 与 `BACKWARD` 相同的语义，但新 schema 必须能读取**所有**历史版本的数据
- 防止出现 V1->V2 兼容、V2->V3 兼容但 V1->V3 不兼容的情况

### 2.3 FORWARD

- **语义**：使用旧 schema 的消费者可以读取使用新 schema 写入的数据
- **校验对象**：旧 schema（reader） vs 新 schema（writer）
- **典型用法**：生产者先升级，消费者后升级
- **允许**：
  - 添加字段（旧消费者忽略新字段）
  - 删除带默认值的字段（旧 reader 用自身 default 填充缺失字段）
  - 类型收窄（如 `long` -> `int`，旧 reader 用宽类型读窄数据）
  - 重命名字段（旧字段有默认值）— 分解为：删旧字段（有默认值）✓ + 加新字段 ✓
- **禁止**：
  - 删除无默认值的字段
  - 类型拓宽
  - 重命名字段（旧字段无默认值）— 分解为：删旧字段（无默认值）✗ + 加新字段 ✓

### 2.4 FORWARD_TRANSITIVE

- 与 `FORWARD` 相同的语义，但所有旧版本 schema 都必须能读取新 schema 写入的数据

### 2.5 FULL

- **语义**：新旧 schema 双向兼容
- **校验对象**：新 schema vs 上一版本（双向）
- **允许**：
  - 添加或删除**带默认值**的字段
  - 重命名字段（新旧字段均有默认值）— BACKWARD 要求新字段有默认值 + FORWARD 要求旧字段有默认值
- **禁止**：
  - 类型变更
  - 无默认值的字段增删
  - 重命名字段（任一方无默认值）

### 2.6 FULL_TRANSITIVE

- 最严格策略，新 schema 必须与**所有**历史版本双向兼容

### 2.7 NONE

- 不做任何兼容性检查
- 适用于开发环境或 schema 频繁变更的场景

### 2.8 DISABLED

- 完全禁止注册新 schema 版本
- 用于锁定 schema，防止任何变更

---

## 3. 常见变更兼容性速查表

> 字段重命名 = 删除旧字段 AND 新增新字段，需同时满足两个操作的兼容性要求。

| 变更类型 | BACKWARD | FORWARD | FULL |
| --- | --- | --- | --- |
| 加字段（有默认值） | 通过 | 通过 | 通过 |
| 加字段（无默认值） | 失败 | 通过 | 失败 |
| 删字段（有默认值） | 通过 | 通过 | 通过 |
| 删字段（无默认值） | 通过 | 失败 | 失败 |
| 重命名（新旧均有默认值） | 通过 | 通过 | 通过 |
| 重命名（仅新字段有默认值） | 通过 | 失败 | 失败 |
| 重命名（仅旧字段有默认值） | 失败 | 通过 | 失败 |
| 重命名（均无默认值） | 失败 | 失败 | 失败 |
| 类型拓宽 (int->long) | 通过 | 失败 | 失败 |
| 类型收窄 (long->int) | 失败 | 通过 | 失败 |
| Union 增加 branch | 通过 | 失败 | 失败 |
| Union 移除 branch | 失败 | 通过 | 失败 |

**Debezium 场景下的"默认值"定义**：

本文中"有默认值"和"无默认值"指的是 **Avro schema 中是否存在 `default` 属性**，而非 MySQL 层面的概念。
Debezium 会将 MySQL 的列属性映射为 Avro schema 的 `default`，规则如下：

| MySQL 字段定义 | Avro schema 表示 | Avro default | 本文分类 |
| --- | --- | --- | --- |
| 可 NULL（如 `VARCHAR(50)`） | `{"type": ["null", "string"], "default": null}` | `null` | **有默认值** |
| `NOT NULL DEFAULT x`（如 `INT NOT NULL DEFAULT 0`） | `{"type": "int", "default": 0}` | `x` | **有默认值** |
| `NOT NULL` 无 DEFAULT | `{"type": "int"}`（无 default 属性） | 无 | **无默认值** |

因此：
- **"无默认值"仅指 `NOT NULL` 且未设置 `DEFAULT` 的字段**
- 可 NULL 字段和 `NOT NULL DEFAULT x` 字段在兼容性校验中均视为"有默认值"，加/删/重命名均不受阻

---

## 4. Transitive vs Non-Transitive

```text
假设 schema 演进历史：V1 -> V2 -> V3

Non-Transitive (BACKWARD):
  仅校验 V3 vs V2 -> 可能出现 V3 无法读 V1 数据的问题

Transitive (BACKWARD_TRANSITIVE):
  校验 V3 vs V2 AND V3 vs V1 -> 保证 V3 能读所有历史数据
```

**推荐**：消费者需要回溯历史数据时使用 Transitive；仅关心最新数据流时 Non-Transitive 足够。

---

## 5. 配置方式

### 5.1 全局默认

```bash
# 查看全局兼容性
curl -X GET http://<schema-registry>:8081/config

# 设置全局兼容性
curl -X PUT -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"compatibility": "BACKWARD"}' \
  http://<schema-registry>:8081/config
```

### 5.2 Subject 级别（优先级高于全局）

```bash
# 查看 subject 级别兼容性
curl -X GET http://<schema-registry>:8081/config/<subject-name>

# 设置 subject 级别兼容性
curl -X PUT -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"compatibility": "NONE"}' \
  http://<schema-registry>:8081/config/<subject-name>

# 删除 subject 级别配置（回退到全局）
curl -X DELETE http://<schema-registry>:8081/config/<subject-name>
```

### 5.3 优先级

```text
Subject 级别 > 全局级别
```

如果 subject 未设置，则继承全局配置。

---

## 6. 兼容性预检 API

注册前可先测试兼容性，避免 409 错误：

```bash
# 测试新 schema 是否与 latest 版本兼容
curl -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"schema": "{...}"}' \
  http://<schema-registry>:8081/compatibility/subjects/<subject-name>/versions/latest

# 测试新 schema 是否与指定版本兼容
curl -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"schema": "{...}"}' \
  http://<schema-registry>:8081/compatibility/subjects/<subject-name>/versions/<version>
```

响应：
```json
{"is_compatible": true}
```

---

## 7. 409 错误结构与 errorType 详解

### 7.1 HTTP 409 与 errorType 的关系

- **409 (Conflict)** 是 Schema Registry 拒绝注册时返回的 HTTP 状态码，表示"兼容性校验未通过"
- **`errorType`** 是 409 响应体中的具体不兼容原因，一个 409 可包含**多个** errorType

### 7.2 409 响应体结构

```json
{
  "error_code": 409,
  "message": "Schema being registered is incompatible with an earlier schema for subject '<subject-name>', details: [
    {errorType:'MISSING_UNION_BRANCH', description:'...', additionalInfo:'...'},
    {errorType:'TYPE_MISMATCH', description:'...', additionalInfo:'...'},
    {oldSchemaVersion: 8},
    {oldSchema: '{...}'},
    {validateFields: 'false', compatibility: 'BACKWARD'}
  ]"
}
```

### 7.3 常见 errorType 说明

| errorType | 含义 | 典型触发场景 |
| --- | --- | --- |
| `MISSING_UNION_BRANCH` | 新 schema 的 union 缺少旧 schema 中存在的 branch | 字段类型收窄导致 Envelope 的 before/after Record 结构变化 |
| `READER_FIELD_MISSING_DEFAULT_VALUE` | 新增字段无默认值，旧数据无法填充 | 新增 NOT NULL 字段无 default |
| `TYPE_MISMATCH` | 字段类型不兼容 | `long` -> `int`、`double` -> `float` |
| `MISSING_ENUM_SYMBOLS` | ENUM 移除了已有枚举值 | MySQL ENUM 类型删减值 |
| `INCOMPATIBLE_FIELD` | 字段结构不兼容（通用） | 复合类型结构变更 |

### 7.4 errorType 路径解读

错误信息中的 `path` 表示 schema 中不兼容的具体位置：

```text
/fields/0/type/1  ->  Envelope.fields[0] (before) .type[1] (Record branch in union)
/fields/1/type/1  ->  Envelope.fields[1] (after)  .type[1] (Record branch in union)
```

对于 Debezium 的 Envelope schema：
- `fields[0]` = `before`（变更前数据）
- `fields[1]` = `after`（变更后数据）
- `type[0]` = `null`
- `type[1]` = `Record`（Value record）

---

## 8. 设置 NONE 恢复各 errorType 的可行性

### 8.1 结论：全部可恢复

`schema.compatibility.level = NONE` 的语义是**跳过所有兼容性检查**，直接注册新 schema。
无论触发 409 的 errorType 是什么，设为 NONE 后都不再校验，注册必定成功。

| errorType | 设 NONE 能否恢复 | 原因 |
| --- | --- | --- |
| `MISSING_UNION_BRANCH` | 能 | 不再检查 union 结构 |
| `READER_FIELD_MISSING_DEFAULT_VALUE` | 能 | 不再检查默认值 |
| `TYPE_MISMATCH` | 能 | 不再检查类型兼容 |
| `MISSING_ENUM_SYMBOLS` | 能 | 不再检查枚举值 |
| `INCOMPATIBLE_FIELD` | 能 | 不再做任何校验 |

### 8.2 恢复后的下游风险评估

设 NONE 让 schema 注册成功后，需要评估下游消费者的影响：

| errorType | 下游风险 | 说明 |
| --- | --- | --- |
| `MISSING_UNION_BRANCH` | 中 | 旧消费者遇到新消息时缺少 branch 解析，可能反序列化失败 |
| `TYPE_MISMATCH` | 低-中 | 旧消费者按宽类型读窄数据通常无问题；反之可能溢出 |
| `READER_FIELD_MISSING_DEFAULT_VALUE` | 高 | 旧消费者读新消息时该字段无值可填，反序列化失败 |
| `MISSING_ENUM_SYMBOLS` | 中 | 旧消费者遇到未知枚举值时抛异常 |
| `INCOMPATIBLE_FIELD` | 高 | 结构性不兼容，旧消费者大概率失败 |

### 8.3 使用 Auto Loader（cloudFiles）消费时的特殊性

如果下游通过 Auto Loader 读取 S3 Avro 文件（而非直接从 Kafka topic 消费），则：
- Auto Loader 按文件独立解析 schema，不依赖 Schema Registry
- 配合 `cloudFiles.schemaEvolutionMode = addNewColumnsWithTypeWidening` + `delta.enableTypeWidening = true`
- **所有 errorType 对应的 schema 变更均可安全消费，下游零风险**

### 8.4 Schema 去重机制（Schema Lookup）对恢复后兼容性校验的影响

> **待确认**：以下分析基于 Confluent 文档描述的 schema lookup 机制，实际观察到的行为与该机制一致，但尚未通过 API 验证（如对比返回的 schema ID）。

#### 8.4.1 机制说明

Schema Registry 在接收注册请求时，**先执行 schema lookup，再决定是否做兼容性校验**：

```text
注册请求进入
  ↓
Schema Lookup：该 subject 下是否已存在内容完全相同（normalize 后）的 schema？
  ├── 是 → 直接返回已有 schema ID，不创建新版本，不执行兼容性校验
  └── 否 → 执行兼容性校验 → 通过则注册为新版本，失败则返回 409
```

这意味着：**兼容性校验仅对该 subject 下从未出现过的 schema 生效。**

#### 8.4.2 对 NONE 恢复流程的影响

典型场景（FULL 策略下新增 NOT NULL 无 DEFAULT 字段）：

```text
步骤1：V1 已注册（原始 schema）
步骤2：DDL 新增 NOT NULL 无 DEFAULT 字段 → schema V2 注册失败（FULL 熔断）
步骤3：设置 subject 兼容性为 NONE
步骤4：V2 注册成功（跳过校验）→ 版本历史：V1, V2
步骤5：恢复 subject 兼容性为 FULL（或删除 subject 级配置回退全局）
步骤6：DDL 删除该字段 → schema 回退到与 V1 相同的结构
```

**步骤6 的实际行为**：

| 操作 | 新 schema 是否已注册过 | 是否触发兼容性校验 | 结果 |
| --- | --- | --- | --- |
| 删除步骤2新增的字段（回退 V1） | 是（与 V1 相同） | 否（schema lookup 命中） | 返回 V1 的 schema ID，不熔断 |
| 新增另一个 NOT NULL 无 DEFAULT 字段 | 否（全新 schema） | 是（FULL 校验 vs V2） | 熔断（409） |
| 删除其它 NOT NULL 无 DEFAULT 字段 | 否（全新 schema） | 是（FULL 校验 vs V2） | 熔断（409） |

#### 8.4.3 验证方法

```bash
# 1. 查看 subject 的版本列表 — 确认删除字段后是否新增了版本
curl -X GET http://<schema-registry>:8081/subjects/<subject-name>/versions

# 2. 对比返回的 schema ID — 如果与 V1 的 ID 相同，说明 lookup 命中
curl -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"schema": "<V1-schema-json>"}' \
  http://<schema-registry>:8081/subjects/<subject-name>

# 响应中的 "id" 字段即为全局 schema ID，若与 V1 一致则确认为 lookup 命中
```

#### 8.4.4 注意事项

- Schema lookup 基于 **normalize 后的 schema 内容**比对，字段顺序、空白、注释等不影响判定
- 该机制是 subject 维度的：同一 schema 内容在不同 subject 下有独立的版本历史
- 对于 Debezium 场景：DDL 回滚后 Source Connector 生成的 Envelope schema 是否与历史版本完全一致，取决于 Debezium 的 schema 生成逻辑是否确定性（通常是确定性的）
- 如果 schema 因为 Debezium 版本升级或配置变更导致生成结构有微小差异（如 `connect.name`、`doc` 字段不同），则 lookup 不会命中，兼容性校验仍会触发

---

## 9. S3 Sink Connector 的 `schema.compatibility` 区别

> **注意**：S3 Sink Connector 的 `schema.compatibility` 与 Schema Registry 的兼容性策略是**完全不同的机制**。

### 9.1 机制对比

| 对比项 | Schema Registry | S3 Sink Connector |
| --- | --- | --- |
| 作用 | 注册时校验（硬拦截） | 写入时文件轮转策略 |
| 失败行为 | 返回 409，拒绝注册 | 切换到新文件，**不报错** |
| 配置位置 | SR 服务端 / subject 级别 | Connector JSON 配置 |
| 影响范围 | 整个 subject 的 schema 演进 | 单个 Connector 的输出文件策略 |

### 9.2 S3 Sink 各策略的行为

| S3 Sink `schema.compatibility` | 行为 |
| --- | --- |
| `NONE` | 任何 schema 变更立即切新文件 |
| `BACKWARD` | 兼容时继续写同一文件（projection）；不兼容时 rotate 新文件 |
| `FORWARD` | 兼容时继续写同一文件；不兼容时 rotate 新文件 |
| `FULL` | 双向兼容时继续写同一文件；否则 rotate 新文件 |

**核心结论：S3 Sink 永远不会因 schema 不兼容而导致 task FAILED。**

### 9.3 S3 Sink 对各 errorType 的处理

当 Schema Registry 放行后，消息进入 Kafka topic，S3 Sink Connector 消费时：

**第一步：反序列化（永远成功）**

按消息头中的 schema ID 从 Schema Registry 拉取对应 schema 做反序列化。
只要消息已经成功写入 Kafka（即 SR 已接受该 schema），Sink 一定能反序列化。

**第二步：文件写入（只做 rotate，不报错）**

| errorType | S3 Sink 行为 | 是否需要重启 |
| --- | --- | --- |
| `MISSING_UNION_BRANCH` | rotate 新文件 | 否 |
| `READER_FIELD_MISSING_DEFAULT_VALUE` | rotate 新文件 | 否 |
| `TYPE_MISMATCH` | rotate 新文件 | 否 |
| `MISSING_ENUM_SYMBOLS` | rotate 新文件 | 否 |
| `INCOMPATIBLE_FIELD` | rotate 新文件 | 否 |

### 9.4 S3 Sink 需要重启的场景

仅以下情况需要重启 S3 Sink Connector：
- Sink 自身配置了 `value.subject.name.strategy` + 独立的兼容性校验（极少见）
- Sink 因其他原因（如网络、权限）已经 FAILED

检查 Sink 状态：
```bash
curl -X GET http://<connect>:8083/connectors/<s3-sink-name>/status
```

---

## 10. 完整恢复操作流程

### 10.1 标准场景（S3 Sink 未配置独立兼容性校验）

```bash
# 1. Schema Registry: 临时关闭该 subject 的兼容性
curl -X PUT -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"compatibility": "NONE"}' \
  http://<schema-registry>:8081/config/<subject-name>

# 2. 重启 Source Connector（让新 schema 注册 + 消息落入 topic）
curl -X POST http://<connect>:8083/connectors/<source-connector>/restart?includeTasks=true

# 3. 确认 Source Connector 恢复 RUNNING
curl -X GET http://<connect>:8083/connectors/<source-connector>/status

# 4. S3 Sink — 无需操作，自动消费新消息并 rotate 新文件

# 5. 恢复 Schema Registry 兼容性策略（删除 subject 级别配置，回退到全局）
curl -X DELETE http://<schema-registry>:8081/config/<subject-name>
```

### 10.2 Databricks Pipeline 侧 — 无需任何操作

配置了以下参数的 Pipeline 可自动适配所有 schema 变更：
- `cloudFiles.schemaEvolutionMode = "addNewColumnsWithTypeWidening"` — Auto Loader 只拓宽不收窄
- `delta.enableTypeWidening = "true"` — Delta 表支持类型宽化存储
- `readStream.option("mergeSchema", "true")` — 下游 ODS 层平滑传播

类型收窄时，新 Avro 文件中的窄类型值安全向上转型为 Delta 表已有的宽类型。

---

## 11. 长期预防建议

| 措施 | 说明 |
| --- | --- |
| DDL 变更前做兼容性预检 | 使用 `/compatibility` API 在 ALTER TABLE 前验证 |
| 高频 DDL 表设 subject 级 NONE | 避免每次 DDL 都阻塞链路 |
| 列改名用 `CHANGE COLUMN` 替代 `RENAME COLUMN` | `RENAME COLUMN` 在 Debezium DDL Parser 中非幂等，offset/schema-history 脱节时重复应用会触发 `ParsingException`；`CHANGE COLUMN` 幂等，重复应用不报错（实测验证） |
| Source Connector 配置 `schema.history.internal.skip.unparseable.ddl = true` | 跳过无法解析的 DDL |
| 考虑 JsonConverter 替代 AvroConverter | 牺牲压缩率换取 schema 灵活性 |
| 建立 DDL 变更通知机制 | DBA 变更前通知数据平台团队 |

---

## 12. 参考链接

- [Schema Registry Compatibility Types](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)
- [Schema Registry API Reference](https://docs.confluent.io/platform/current/schema-registry/develop/api.html)
- [Debezium Schema Evolution](https://debezium.io/documentation/reference/stable/configuration/avro.html)
- [S3 Sink Connector Configuration](https://docs.confluent.io/kafka-connectors/s3-sink/current/configuration_options.html)
