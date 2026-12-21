# 实例级 Source 新增库：Schema 缺失修复与上线边界

## 两种不同的 Schema 缺失

1. **Debezium 内部历史缺失**：Source task 报表结构未知、schema 不在 history 中等错误。共享 Source 的初次快照没有收录后续接入的库/表，后续仅 PUT include list 不会重新进行结构快照。
2. **下游结构缓存缺失**：Source 正常，但 evolve 报 `cdc_schema_latest 快照缺失` / `missing columns for new table`。实例 Source 已有位点，新库接入不会自动产生 CREATE schema；旧 init 模板又关闭了 schema change 输出。

用户日志尚未提供，不能将这两种故障混为一谈。分别检查 Source task trace 与下游 evolve 日志。

## 本次代码修复

- `templates/kafka-connector/cdc2kafka-${instance_name}.json` 明确设置：

  ```json
  {
    "schema.history.internal.store.only.captured.databases.ddl": "false",
    "schema.history.internal.store.only.captured.tables.ddl": "false",
    "include.schema.changes": "true"
  }
  ```

- 同样的策略在共享 Source 创建、更新、409 复用和通用 Connector 配置 API 中强制归一化。旧的数据库模板即使缺少这些字段，也会在渲染/更新时补齐；仍保留目录管理的 `database.include.list` / `table.include.list`，**不扩大业务行数据采集范围**。
- 从首次快照开始记录账号可访问的全部非系统库/表结构，后续继续保留 DDL。要求 CDC 账号在首次快照时就能读取潜在接入库的结构；后来才授予访问权限的已有库不保证有完整历史。
- 实例模式的独立 init 快照启用 `include.schema.changes=true`，并把 schema 捕获限定为本轮所选库/表。库模式仍沿用原模板的行为。
- init 继续使用独立 server ID、`snapshot.mode=initial_only` 和独立内部历史 topic `schema-changes.init.{instance}.{schema}`；外部结构事件输出到 `cdc.{instance}`，由全局 schema Sink 处理。
- 不重置共享 Source offsets、不切换 `recovery`、不更换共享历史 topic、不新增恢复监测线程。原配置回滚/404 隐式创建/409 复用及 topic 预建逻辑保持不变。

**注意：init 输出的是下游所需的外部结构事件，不会补写共享 Source 的内部 history。跨 topic/Sink 的落地是异步的，不能仅凭 init 已开始/结束就断言下游结构缓存已就绪。**

## 数据库模板更新

运行时模板来自 `cdc_connector_template`，不是直接读取仓库 JSON。

- 新环境：三份生成的种子 SQL 已同步新配置。
- 已有环境：`mysql_seed_templates.sql` 的 `ON DUPLICATE KEY UPDATE name=name` 不覆盖已有模板。可审查并执行 `cdc-manager/sql/mysql_alter_instance_schema_history.sql`，仅更新存活的 `source_instance` 模板中的三个策略字段，保留其他自定义字段。
- 该 SQL 不更新 Connect 中的配置、不修改 connector 元数据配置、更不会回填历史。既有 Source 需通过控制台配置保存（`PUT /api/v1/connectors/{name}/config`）同步；代码正常的成员变更也会归一化配置。

## 已经运行过的旧 Source：不能只改配置就宣布修复

如果最初使用了库级/表级 history 过滤，后来才设为 `false`，Debezium 不会追溯补齐缺失的 CREATE 结构。
即使下一次成员 PUT 已带两个 `false`，首次快照前已经存在但未收录的库仍可能报错。首次安装修复前，应先审计已有共享 Source 的 history 覆盖范围。

### A. 内部历史覆盖完整，只缺下游外部 schema

1. 部署新版 cdc-manager，确认共享 Source task 正常、位点有效、内部 history 已有目标表结构。
2. 按正常接入队列启动/重试目标库初始化；本轮 init 将发送所选表结构。
3. 确认 `cdc.{instance}` 的 schema Sink 正常、结构事件已落地且 schema ingestion 已消费，目标表 控制面 MySQL `cdc_schema_latest.columns_json` 完整且位点可信后再重试 evolve。

### B. 共享内部历史已缺失

- **不要删除共享 offsets，也不要让 init 与共享 Source 共写内部 history。** 清位点可能跳过已有库尚未消费的增量；直接拼接当前结构也不一定与旧 binlog 位点处的结构一致。
- 最稳妥的临时接入方式是将新库改为库级 `source_connector_mode=schema`，使用独立 Source/history/位点和正常全量初始化。已启用目录不能直接切模式，需要通过控制面停用再启用；先核查下游引用与停用影响，勿绕过其保护。保留原共享 Source 的位点与其他成员。
- 若必须保留共享实例 Source，可由运维评估受控历史重建：备份真实配置、已提交位点和内部 history；排除缺失成员后让已有库追平 binlog；冻结 DDL 并确认位点与现有结构一致，再停 Source，按 Debezium 2.7 的受控 recovery 流程重建内部历史。确认新快照真正完成、结构覆盖和原位点延续后，恢复正常快照模式再接入新库。
- **不能确认历史位点与当前结构一致、或停机后发生过 DDL，就不能自动执行 recovery。** 本次没有提供自动恢复入口，也没有执行生产重建。保留历史备份，交由运维设计可验证的迁移/回放流程。

## 回归与生产验收

本地测试覆盖策略归一化、旧 DB 模板、新库合并、409 复用、通用 API、实例/库级 init 分流和生成种子一致性；既有混合接入测试继续验证配置补偿、缺失 Connect 重建、共享成员停用、server ID 和位点保留。

上线前在真实 MySQL + Kafka Connect（仓库部署版本为 Debezium 2.7.4.Final）验证：

1. 在首次 Source 快照前创建两个业务库，首次只接入库 A，确认内部 history 已包含 B 的表结构；B 无业务行输出。
2. 新增库 B 与已有表，执行 DML，确认 Source 不报未知结构且 A 的未消费增量未丢失。
3. 在共享 Source 运行后创建库 C/表，接入后验证其 DDL、DML 和初始化结构事件。
4. 新库 init 将外部结构事件输出到 `cdc.{instance}`，确认下游 schema 缓存填充后可建表。
5. 验证库模式 Source 行为不变、init 不修改共享位点、初始化失败的配置补偿、停用/重新启用和已有库新增表。
6. 复现旧窄 history 配置的失败，确认仅改配置不会回填历史；按上述 A/B 分流处理，不能以 mock 单测替代这一步。

## 官方依据（固定版本）

- Debezium `v2.7.4.Final`：`documentation/modules/ROOT/partials/modules/all-connectors/shared-mariadb-mysql.adoc`（快照范围、增补历史与 recovery 的 DDL 安全警告）。
- 同版本：`debezium-connector-binlog/src/main/java/io/debezium/connector/binlog/BinlogConnectorConfig.java` 明确将 `STORE_ONLY_CAPTURED_DATABASES_DDL` 默认值覆盖为 `true`；不能只参照通用 `SchemaHistory` 的默认值。
- 同版本：`debezium-core/src/main/java/io/debezium/relational/RelationalTableFilters.java`。schema 快照过滤在两个 store-only 开关均为 false 时只排除系统表；业务数据过滤仍使用库表 include lists。

本地回归不代表已连接生产 MySQL、执行数据库迁移或部署 Connect 配置。
