# CDC Schema 元数据 MySQL 最小迁移设计

- 修订日期：2026-12-15。
- 状态：设计草案；已对照仓库采集、演进、加载及查询入口审核，未修改运行代码、未接入应用初始化、未执行数据库操作。
- 目标：源 Schema 采集与目标演进状态分离；ODS(binlog) 与 ODS(数仓) 使用相同的五字段成功状态，各自按启用配置记录进度。
- 完整 DDL：`D:/program/databricks-cdc/cdc-manager/sql/mysql_schema_metadata_design.sql`。

## 1. 职责划分与收敛结论

**latest 只记录当前完整源 Schema 和 version，不再保存演进状态。ODS(binlog) 的演进状态移入 cdc_table；ODS(数仓) 各模式的演进状态放在 cdc_dwd_table。两张配置表统一追加五个字段，不新增目标状态表或字段注册表。**

| 表 | 粒度 | 职责 | 写入方 |
| --- | --- | --- | --- |
| cdc_schema_history | 一条源事件 | 完整源快照、DDL 和 ODS(binlog) 结构/注释结果审计 | 采集写源事件，binlog 演进更新审计 |
| cdc_schema_latest | 一张源表 | 当前有效源快照、源版本及来源坐标 | 仅采集 |
| cdc_table | 一张源表的一套 binlog 接入 | 接入配置、ODS(binlog) 最近成功版本/源快照/目标业务列 | 控制面管理配置，binlog 演进发布成功状态 |
| cdc_dwd_table | 源表 × table_mode | 模式配置、该模式最近成功版本/源快照/目标业务列 | 控制面管理配置，该模式演进发布成功状态 |

仓库脚本中的 DWD 对应业务上的 ODS(数仓)，不重命名现有脚本和表。沿用 cur/chain/hi/di/hf/df 模式及现有目标定位规则。

统一状态字段为 evolved_version、evolved_table_comment、evolved_primary_keys、evolved_columns_json、target_columns_json。**字段名相同，但版本的上游不同：**

- ODS(binlog) 待办：cdc_table.evolved_version < cdc_schema_latest.version。
- ODS(数仓) 待办：cdc_dwd_table.evolved_version < cdc_table.evolved_version。
- history 的 applied_version/attempted_version 仍使用源快照版本，与 cdc_table.evolved_version 同一版本尺度，不引用物理 id。

采集不修改任何目标成功状态；控制面启用、停用、移除及再加入不修改 latest.version，也不清零既有成功状态。latest 不依赖 history 获取快照，各配置行也不依赖 history 获取自己的成功快照。

本方案仅支持保留目标及目标配置的暂停/恢复；不允许目标重建、切换目标库、修改主键等操作。同源演进按顺序执行，不设计并行推进版本、超前版本、回退或目标变更的兼容分支。不增加配置版本对、租约、token 或通用状态表。

## 2. 数据库规范与版本约定

- 新建源表使用 id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT 主键；cdc_table、cdc_dwd_table 保留原自增 id、业务唯一键及所有配置字段。
- 所有新增字段及新表均有非空 COMMENT；SQL 基线为 MySQL 8.0、InnoDB DYNAMIC。新建源表的宽复合唯一索引按 16 KiB 或更大 InnoDB 页大小设计。
- DATETIME(3) 以 UTC 写入，各连接设置 session time_zone = +00:00。现有配置时间字段继续按原定义使用。
- JSON 用于完整列快照、主键数组和结果说明；长 DDL 使用 MEDIUMTEXT，注释使用 TEXT，不为 JSON 属性增加索引。
- latest.version 从 1 开始，仅接受确实较新的有效源快照时递增；重复采集、旧事件、演进重试、配置启停及加入/移除不递增。
- 两层 evolved_version 从 0 开始，0 表示尚无完整成功状态；正常成功才推进，失败、停用、移除、再加入均保留。
- evolved_version=0 时，三个 evolved 快照字段和 target_columns_json 为 NULL。完整成功后，无源表注释保存空字符串，无源主键保存空数组；未知载荷不能冒充已确认空值。
- source version 是本地快照版本，不表示源事件顺序；物理 id、event_id 大小及更新时间均不用于源排序。
- 配置表的 updated_at 保持配置更新时间语义。演进发布显式保持 updated_at 不变；cdc_dwd_table.last_evolved_at 继续记录模式完整成功时间，只作审计，不用于选表或加载门禁。cdc_table 不另加成功时间字段，binlog 事件处理时间仍在 history。

## 3. cdc_schema_history：20 个字段，保留审计

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| id | BIGINT UNSIGNED，自增主键 | 历史记录物理标识 |
| event_id | VARCHAR(64)，业务唯一键 | 历史事件幂等标识，保留期内去重 |
| instance_name | VARCHAR(64) | 源实例 |
| database_name | VARCHAR(128) | 源数据库 |
| table_name | VARCHAR(128) | 源表 |
| event_ts | DATETIME(3) | 原事件顶层 ts_ms，UTC |
| ddl_type | VARCHAR(32) | CREATE/ALTER/DROP 等源事件类型 |
| ddl_sql | MEDIUMTEXT NULL | 原始源 DDL，用于审计和策略判断，不直接回放 |
| table_comment | TEXT NULL | 当时源表注释 |
| primary_keys | JSON NULL | 当时源主键数组 |
| columns_json | JSON NULL | 当时完整源列快照，保留已有列属性 |
| source_file | VARCHAR(256) NULL | 已采集 binlog 文件名 |
| source_pos | BIGINT NULL | 文件内位置 |
| schema_evolved | TINYINT，默认 0 | 0=待处理/失败；1=直接应用、覆盖或明确策略跳过 |
| schema_evolved_at | DATETIME(3) NULL | 本事件结构处理/覆盖时间，不是原 DDL 物理执行时间 |
| schema_evolve_note | JSON NULL | 最近结果、错误、applied_version/attempted_version 及必要 Job 引用 |
| comment_synced | TINYINT，默认 0 | 0=待处理/失败；1=注释处理完成或明确无需处理 |
| comment_synced_at | DATETIME(3) NULL | 注释处理/覆盖时间 |
| comment_sync_note | JSON NULL | 最近注释结果、错误及归因 |
| ingested_at | DATETIME(3) | 首次入库时间，清理依据 |

保留索引：PRIMARY KEY(id)、UNIQUE(event_id)、源表三元组 + event_ts、源实例/库 + schema_evolved + event_ts、ingested_at。注释待办先按源实例/库范围读取，不预建更多索引。

首次写源内容，重复事件不覆盖源内容或重置处理状态。note 只保留最近结果，完整尝试过程使用现有任务日志，不另建重试表。

| note.status | 含义 |
| --- | --- |
| applied_latest | 确认该事件是本次处理源快照的来源，目标已按策略核验 |
| covered_by_latest | 未逐条执行该事件，本次最新快照覆盖了其处理责任 |
| covered_by_init / covered_by_reenable | 初始化/恢复时由最新快照覆盖 |
| failed_latest | 最新快照演进失败，记录 attempted_version 和错误 |
| skipped_by_policy | 明确策略跳过，不伪装为物理 DDL 成功 |

schema_evolved=1 不表示原 ddl_sql 曾执行，也不表示数仓所有模式成功。结构与注释状态独立；结构完成而注释失败时可记录结构结果，整体成功状态仍不推进。

history 不新增 version 字段，结果版本写在 note。快照来源与覆盖范围按可靠源坐标及完整载荷确认；无法确认是直接来源时不标 applied_latest。history 不承担逐模式数仓审计，模式失败由配置进度和现有模式任务日志追溯。

## 4. cdc_schema_latest：12 个字段，仅保存当前源快照

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| id | BIGINT UNSIGNED，自增主键 | 当前源记录物理标识 |
| instance_name | VARCHAR(64) | 源实例，业务唯一键之一 |
| database_name | VARCHAR(128) | 源库，业务唯一键之一 |
| table_name | VARCHAR(128) | 源表，业务唯一键之一 |
| version | BIGINT NOT NULL DEFAULT 1 | 当前有效源快照的本地版本 |
| event_ts | DATETIME(3) | 当前源事件时间 |
| table_comment | TEXT NULL | 当前源表注释 |
| primary_keys | JSON NULL | 当前源主键数组 |
| columns_json | JSON NOT NULL | 当前有效完整源列快照 |
| source_file | VARCHAR(256) NULL | 当前源快照 binlog 文件名 |
| source_pos | BIGINT NULL | 当前文件内位置 |
| updated_at | DATETIME(3) | 当前源快照接受时间 |

业务唯一键为 (instance_name, database_name, table_name)。不保存 evolved_version、任何 evolved 快照或 target_columns_json，不保存 latest.event_id/needs_evolve，不 JOIN history 读取当前快照。

### 采集与完整性

- 用户已确认线上 ALTER 的 columns_json 包含完整字段列表；本次未直接连接线上数据库。仓库 ingestion 从 tableChanges[].table.columns 读取完整列，不按历史 ALTER 拼接。
- 覆盖前校验原始载荷，不把过滤后剩余的非空列表自动视为完整快照。保留 typeName/typeExpression、长度、精度、position、optional、comment 等已有属性。
- history 写入和 latest 接受快照在同一短 MySQL 事务完成，不能用现有 autocommit=True 宣称跨表原子性，也不使用 INSERT IGNORE 掩盖非重复错误。
- 批内和跨批采用同一可靠来源排序；同一 binlog 来源比较数值文件序号及 source_pos，event_ts 保留毫秒并仅作辅助，不按 event_id/hash 大小排序。
- 重复/旧事件不覆盖 latest、不递增版本。保留期外仍用来源顺序防止旧小时重跑回退快照；不能只依赖可清理的 event_id 去重。
- DROP TABLE、RENAME TABLE 等换表级事件及无效/空列载荷只写 history，按明确退役/跳过策略处理，不覆盖最后有效快照、不自动 DROP 目标。
- 采集继续按实例收集源 Schema，不以接入是否启用过滤；未接入/已停用表也可更新 latest，以便以后直接按最新结构接入。
- latest 仅由采集更新。初始化、恢复、失败重试和 history 补审计不人为递增源版本；控制面不删除重建 latest 或重置版本。

## 5. 两张配置表各追加相同五字段

| 字段 | 类型与默认值 | cdc_table：ODS(binlog) | cdc_dwd_table：该数仓模式 |
| --- | --- | --- | --- |
| evolved_version | BIGINT NOT NULL DEFAULT 0 | 最近完整成功处理的 latest.version | 最近完整成功消费的 cdc_table.evolved_version |
| evolved_table_comment | TEXT NULL | 成功版本使用的源表注释 | 该模式成功版本消费的源表注释，来自 binlog 成功源快照 |
| evolved_primary_keys | JSON NULL | 成功版本使用的源主键数组 | 该模式成功版本消费的源主键数组，来自 binlog 成功源快照 |
| evolved_columns_json | JSON NULL | 成功版本使用的完整源列快照 | 该模式成功版本消费的完整源列快照，来自 binlog 成功源快照 |
| target_columns_json | JSON NULL | 已核验的实际 binlog 目标业务列 | 已核验的本模式实际目标业务列 |

基于仓库现有表结构，cdc_table 原 9 字段，追加后 14 字段；cdc_dwd_table 原 17 字段，追加后 22 字段。保留原自增主键及源表/源表模式唯一键，不同时保留上一版草案的另一套模式版本字段。

### 成功源快照不等于实际目标结构

三个 evolved 字段是该层最近成功消费的完整**源**快照；target_columns_json 是该层核验后的实际**目标业务列**。只加不减时，源已删除的列不在 evolved_columns_json 中，但仍可在目标列表中；源类型也不等于映射后的目标类型。

evolved_primary_keys 表示源主键，不冒充物理目标主键。ODS(binlog) 的既有 DUPLICATE KEY 系统列策略保持不变；cdc_dwd_table.pk_columns 是模式业务主键配置，不与 evolved_primary_keys 合并。

不同层/模式可停在不同版本，必须独立保存自己的成功快照。即使同版本内容相同，也不能用一直变化的 latest 或 binlog 当前成功快照代替某个落后模式的历史成功状态。两层完整成功时各自同事务更新五字段，不由采集跨层复制。

### target_columns_json：替代独立 column_registry

每张接入配置行按自身目标保存完整业务列数组；列信息不打平成独立行，不另建 cdc_column_registry。

```json
[
  {"column_name": "id", "target_type": "BIGINT", "source_type": "BIGINT", "column_comment": "主键"},
  {"column_name": "created_at", "target_type": "DATETIME", "source_type": "TIMESTAMP", "column_comment": "创建时间"}
]
```

- 数组顺序就是该目标实际业务列顺序；不另存 ordinal、列 id、列级更新时间或源三元组。系统/框架列按现有规则处理，不混入业务列列表。
- column_name、target_type、column_comment 取核验后的本层实际目标，不能将 binlog 列列表直接当作数仓目标结果。
- source_type 保留源 TIMESTAMP/DATETIME 等语义。binlog 从本轮源快照及原已知列表获取；数仓从所消费的 binlog 列信息及该模式原已知列表获取，不用目标 DATETIME 猜源类型。
- 源已删、目标保留列保留最后已知 source_type；依赖时间转换且无法恢复语义时，不宣称加载就绪。JSON null 与已确认的空注释区分。
- 保留只加不减、兼容加宽及非空源注释同步策略；目标注释从实际核验结果读取，空源注释不隐式清空目标。
- 原 registry API 的 sr_type/ordinal 可由 target_type 和数组位置映射；列级 updated_at 不再有存储来源，可兼容返回 NULL，不伪造时间。

## 6. 两层演进、原子发布与暂停/恢复

### 顺序与增量选表

```text
采集 history / latest
    ↓
启用且 cdc_table.evolved_version < latest.version
    → ODS(binlog) 演进并核验
    → 发布 cdc_table 五字段，并推进 history 审计
    ↓
每轮检查启用数仓模式
    → cdc_dwd_table.evolved_version < cdc_table.evolved_version
    → 演进该模式，成功后发布该模式五字段
```

有效启用范围沿用实例、源库、源表及模式配置的 enabled/未软删规则。常规仅查询元数据版本，访问待办表/模式的物理结构，不每轮对全部启用目标做结构对账。首次成功版本为 0 的配置属于待办；无 latest 时等待采集，无成功 binlog 快照时数仓等待。

### ODS(binlog)

1. 读取最新完整源快照与版本 S，按现有配置定位目标，初始化或按目标差异演进，不逐条回放 history.ddl_sql。
2. 捕获本轮可确认来源/覆盖关系的 history.id 集合，仅更新该集合，不能无边界标记整表 pending。history.id 只用于本轮审计更新，不保存到 latest 或配置行作为快照引用。
3. 保留 ADD/兼容 WIDEN、源删列保留目标、非空注释同步等现有策略；未知新列失败，不执行不安全类型转换。异步 DDL、目标类型及注释必须真实核验，不能因列名集合相等或异常只告警就标成功。
4. 完整成功后，在同一短 MySQL 事务发布 cdc_table.evolved_version=S、三个成功源快照字段、本层 target_columns_json，并推进捕获 history 的结构/注释状态；当前源 latest 不改动。
5. 失败不推进版本、不覆盖原五字段成功状态。可在 history 分别记录结构/注释结果和错误，完整目标成功状态等到整轮成功才发布。MySQL 提交失败时重试先核验已落地 DDL，再发布元数据，不盲目重复 ALTER。
6. history 迟到/重跑形成待审计记录时，如果该表已成功对齐当前 latest，可按确认的覆盖关系补记审计，不重新回放旧 DDL、不制造新源版本。尚未对齐时按最新快照处理；history 不是重试的唯一依据。

### ODS(数仓)

1. **每轮独立检查模式进度，即使 binlog 本轮没有新待办。** 仅选择有效启用且版本落后的模式，避免 binlog 已成功、数仓失败后因无新 DDL 而停止重试。
2. 使用 cdc_table 成功版本 B、成功源快照和 binlog 目标业务列作为输入，不读取 latest 的未演进字段。要求 binlog 已完整对齐当前源版本且目标列表有效，部分成功不向下游发布。
3. 保留 cur/chain/hi/di/hf/df、系统列/主键/分区策略及 business_db 与 {business_db}_dev 两个固定目标；两目标整体核验成功才完成该模式。本模式目标列表来自自身实际核验结果。
4. 成功后同事务登记本模式 evolved_version=B、所消费的三个成功源快照字段、本模式 target_columns_json 及已有 last_evolved_at。失败保留原五字段和时间，不回滚 binlog/history，不影响其他模式成功提交。
5. 同源按顺序执行，不允许在数仓演进阶段并行推进下一批 binlog 成功版本；不增加版本冲突或目标配置变更处理分支。任务日志携带源表、模式、版本及必要 JobId。

### 加入 → 移除 → 再加入

| 动作 | cdc_table / cdc_dwd_table 的成功状态 | 后续处理 |
| --- | --- | --- |
| 首次加入 | evolved_version=0，四个快照/目标字段=NULL | 启用且上游就绪后演进，完整成功才发布 |
| 移除/停用 | 保留五字段成功状态及已有审计时间 | 退出本层选表和加载，保留物理目标 |
| 再加入/恢复 | 复用原配置行，保留成功状态，不清零 | 小于上游版本才演进；相等跳过物理演进 |
| 普通重试 | 保留上次成功状态 | 只重试仍落后的配置，不新增源版本 |

例如 latest=10、binlog=10、cur=10、chain=8：chain 停用时保留 8，再加入后直接补齐到 10；cur 相等无需演进。若 binlog 停用期间 latest 增加到 12，恢复后先将 binlog 补齐到 12，再处理启用且落后的数仓模式。

某模式移除不等于源表移除；源表移除沿用现有下游引用检查，不默认级联删除模式。所有单表、库/实例级及批量恢复入口都须保留既有五字段，不借恢复变更目标库或主键。

Schema 成功、任务发布 readiness、接入基线及数据加载账本是不同职责。沿用 first_hour_key 和各模式已有数据策略；首次晚加入明确模式基线，正常选表按源责任起点与模式基线较晚者限制，不缩短 df/chain/hf 等内部依赖窗口。再加入保留目标和已完成加载记录，不自动重新初始化、TRUNCATE 或清理旧成功记录；停用窗口是否补数按既有策略处理。

## 7. 加载、查询与原 registry 消费者

### 加载门禁及读取位置

- ODS(binlog) load：源接入有效启用，cdc_table.evolved_version>0 且等于 latest.version，cdc_table 成功快照/目标列表有效。列投影、实际类型及 TIMESTAMP 来源语义读取 cdc_table.target_columns_json，不读最新未演进源 columns_json。
- ODS(数仓) load：满足 binlog 就绪条件，模式有效启用，cdc_dwd_table.evolved_version=cdc_table.evolved_version，本模式成功快照/目标列表有效；保留已有 ODS 分区、前置模式/小时等就绪检查。
- 数仓从 binlog 读数据时，输入列投影及源时间转换语义仍读取 cdc_table.target_columns_json；本模式 target_columns_json 用于目标业务列/类型核验及本模式结构展示，不能互相替代。DATETIME_SHIFT_HOURS、主键不平移及 ODS 的时区转换口径保持不变。
- 正常 load 不依赖 history，不用 last_evolved_at/updated_at 或任务发布状态判定演进成功；Schema 门禁须发生在 query_prior_dwd_loads/already 判断之前，旧账本成功不能绕过。
- 同源演进和加载按既有调度依赖有序执行，不允许交错修改目标。一次表级加载使用一致成功元数据，不跨任务无限缓存。
- 当前和最近成功快照不承诺恢复所有旧小时的结构。临时新增后删除而目标从未创建的列、历史名称/类型语义变化，仍须按已有历史回补约束确认，不宣称 latest-only 等价于逐个中间 DDL 物理落地。

### 必须同步调整的入口

| 文件（绝对路径） | 调整内容 |
| --- | --- |
| D:/program/databricks-cdc/templates/dataphin/cdc_schema_ingestion/cdc_schema_ingestion_template.py | history/latest 事务写入、完整性检查、可靠排序和源版本；不写任何配置演进字段 |
| D:/program/databricks-cdc/templates/dataphin/cdc_schema_evolve/cdc_schema_evolve_template.py | binlog 按 cdc_table 对比 latest 选表和发布；数仓每轮按模式对比 cdc_table；两层各自五字段原子更新，history 仅 binlog 审计 |
| D:/program/databricks-cdc/templates/dataphin/cdc_ods_load/cdc_ods_load_template.py | load_registry_columns、load_timestamp_columns 一起切换 cdc_table.target_columns_json，增加版本门禁 |
| D:/program/databricks-cdc/templates/dataphin/cdc_dwd_load/cdc_dwd_load_template.py | 输入 registry 与 DATETIME 平移读取 binlog 成功元数据；另读取本模式目标结果并检查模式版本，不再预热未演进 latest |
| D:/program/databricks-cdc/templates/dataphin/cdc_schema_registry_audit/cdc_schema_registry_audit_template.py | registry 审核按具体目标配置行解析 JSON；不生成列级 INSERT，不绕过本层完整成功发布 |
| D:/program/databricks-cdc/cdc-manager/app/services/catalog.py | 接入启停/移除/恢复不修改 latest.version，复用配置行并保留成功状态，沿用下游引用检查 |
| D:/program/databricks-cdc/cdc-manager/app/services/onboard_tasks.py | 接入/readiness 不等于目标成功；不因任务重试或重新发布清零配置成功状态 |
| D:/program/databricks-cdc/cdc-manager/app/services/dwd_tables.py | 新模式初始 0；恢复保留五字段和 last_evolved_at，不借恢复修改目标配置 |
| D:/program/databricks-cdc/cdc-manager/app/services/schema_query.py | 当前源读 latest，binlog 成功读 cdc_table，模式成功读 cdc_dwd_table；registry 路由按目标层/模式选择；不以时间推断 DWD 应用 |
| D:/program/databricks-cdc/cdc-manager/app/routers/schema.py | 同步数据来源、目标层级和状态字段文案 |
| D:/program/databricks-cdc/cdc-manager/sql/mysql_schema.sql | 作为现有配置表字段/唯一键基线；本次不修改运行初始化 SQL |

现有 cdc_schema_evolve 的 main 在 binlog 初始化、pending、映射补偿之后独立调用数仓选择/同步；迁移保留每轮数仓检查，但以版本候选代替所有启用模式物理 catch-up。sync_dwd_tables 当前从 latest 获取注释，须改读 cdc_table 成功源快照；apply_comments/apply_dwd_comments 当前异常处理须改为真实核验结果，不假成功。现有映射策略在首次切换核验中落实，不再每轮扫描无待办目标。

现有数仓 create 恢复分支会重写配置、推进 first_hour_key 并清空 last_evolved_at；迁移须遵循保留目标/状态的恢复规则。当前运行模板尚未实现本设计五字段，不能只替换表名或执行 ALTER 就宣称完成。

### API 与连接

源 latest/history 查询走后端 MySQL，实时物理结构查询仍走湖仓。展示区分当前源、binlog 最近成功和具体模式最近成功；source_type/target_type 也须区分来源语义与实际目标类型。

latest 原 event_id/ddl_type/charset 不在新表，不从 history 回查伪造；事件详情仍从 history 展示真实事件。列表 include_columns=false 不读取不需要的大 JSON。历史没有逐模式应用审计，不能凭模式当前版本或 last_evolved_at 声明某历史事件当时已被该模式应用。

两层可保留在一个脚本中顺序调用，但调度成功结果与加载依赖必须按层/模式区分：数仓某模式失败不得阻断 binlog load 或其他已完成模式。任务级整体失败不能作为所有下游的唯一成功门禁。

## 8. 最小迁移步骤

1. 比对实际发布脚本与线上表结构，暂停并收敛切换相关任务；本设计以仓库现有 mysql_schema.sql 为 ALTER 基线，不假设上一版草案已执行。
2. 新建 history/latest 两张源表；导入不填写 id，按原业务键幂等。保留 history 源内容、原状态及 note，不将旧状态冒充新覆盖语义。
3. 导入 latest 的完整当前源快照、事件时间和可恢复坐标，每表源 version=1；不向 latest 导入任何成功状态或 registry。
4. 为 cdc_table、cdc_dwd_table 各追加五字段，存量初始 evolved_version=0，其余四字段=NULL。不按原 last_evolved_at 或旧 registry 推造成功版本。
5. 将原 registry 作为 binlog 首次核验的参考，按真实目标业务列顺序和源类型语义核验；成功后发布到 cdc_table.target_columns_json，不未经核验导入为成功结果，不复制为所有数仓模式的目标列表。
6. 改造采集、控制面恢复、演进、加载、audit 和查询入口；先对启用 binlog 做一次最新源快照核验并原子发布，再逐模式核验和发布。非启用配置保持 0，以后启用时按上游成功版本初始化。
7. 验证失败/部分成功、MySQL 提交失败重试、各模式独立加入、移除保留状态、再加入落后补齐、无新 DDL 的数仓重试及各层加载门禁；不每轮全量物理对账。
8. 完成所有原 registry 消费者适配后切换查询，再启用 history 按时间清理。旧线上 StarRocks registry 是否删除另行安排，本次不执行 DROP。

## 9. 验收重点与不增加的设计

- 源新表 history 20 字段、latest 12 字段；现有 cdc_table 追加 5 后为 14，cdc_dwd_table 追加 5 后为 22。自增主键、业务唯一键不变，所有新字段/表 COMMENT 非空。
- latest 只由采集更新，没有 evolved 字段或目标列表；控制面接入状态变化不生成源修订。
- 两层版本尺度一致，但选表上游不同；数仓只消费 binlog 成功源快照和目标输入，不消费 latest 的未演进内容。
- 每层完整成功同事务更新五字段；binlog 同时推进捕获的 history 审计，数仓各模式单独提交，不跨层回滚。
- 结构或注释失败不覆盖原五字段成功状态；失败进度差异持久存在，history 已清理仍可选中重试。
- 移除/恢复保留五字段，不清零、不重建；相等跳过、落后补齐；普通重试不增加源版本。
- binlog 无新待办时仍每轮检查数仓版本，各模式失败独立重试；task readiness/时间戳/已有加载账本不能冒充 Schema 成功。
- target_columns_json 取自身实际目标结果，三个 evolved 字段保留自身最近成功消费的源定义。源主键不冒充模式 pk_columns 或物理目标主键。
- 两类 load 的 registry 和时间类型读取同步适配；DWD 输入 binlog 列与本模式目标列不混用。
- history 只保留 binlog 审计，不逐事件回放；当前源、成功源及目标列读取都不依赖 history。
- 不增加列级 registry、独立目标状态表、配置版本对、额外字段版本、Kafka 属性、hash、source_object_key/source_extra_json、租约或 token，不为每次重试另建审计表。
- 不允许目标重建、目标库切换、主键修改或同源并行推进演进版本，不增加这些场景的恢复分支。

本次完成仓库入口对照与设计静态检查；尚未验证线上发布版本、真实 MySQL 建表或端到端调度，未改动运行脚本和应用模型。

## 10. history 按时间清理，与完成状态解耦

**history 清理规则不因成功快照移入配置表而改变。** 当前源快照在 latest，binlog 最近成功快照/目标列在 cdc_table，各模式最近成功快照/目标列在 cdc_dwd_table；待办由版本差异驱动，不依赖历史事件永久保留。

```sql
DELETE FROM cdc_schema_history
WHERE ingested_at < :retain_before
ORDER BY ingested_at, id
LIMIT 1000;
```

不检查 schema_evolved/comment_synced，不 JOIN 其它表保护来源事件。保留期按审计/排障需要确定，初始可评估 90 天；超期错误详情不承诺永久可查，但未成功配置仍保留版本待办并可继续重试。

每轮固定截止时间，先统计/抽样，再小批短事务删除并记录数量/耗时。已到期 history 行在成功审计更新时可影响 0 行，不阻断配置五字段成功发布，也不重新补造已清理事件。该容忍只针对可清理审计，不将成功配置更新错误当作成功。

保留期外 event_id 不再永久去重，旧小时重跑仍须靠可靠来源顺序防止 latest 回退；新形成的旧事件审计可按当前已成功源快照确认覆盖，不回放旧 DDL。必要异步恢复信息仍须来自目标 Job 或现有跨重试任务日志，不只依赖可清理 history。

本次仅修改设计文案和 DDL 草案，未实现采集/演进发布、迁移初始化或清理任务，未执行任何数据库操作。
