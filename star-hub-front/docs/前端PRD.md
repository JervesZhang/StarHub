# StarHub 前端产品需求文档

| 项 | 内容 |
| --- | --- |
| 产品 | StarHub 控制台（海外数据接入运营台） |
| 前端 | `star-hub-front` |
| 后端 | `star-hub-manager` `/api/v1/*`；成功体即 JSON；失败 `{ "detail" }`（字符串或 `downstream_refs` 对象） |
| 视觉与交互参照 | `cdc-manager-front`：框架、密度、列表骨架、全屏新建弹层、详情分区、双状态分列 |
| 方案依据 | 《MySQL CDC 海外 S3 Airflow dbt Databricks 实现方案》；《海外数据平台建设-执行计划书（一期）》 |
| 时区 | **`PARTITION_TIMEZONE`（IANA）**。CDC 业务小时 / S3 `hr=` / Sink `timezone` 与此相同。S3 / JDBC / API 的 `partition_key` 也按此时区从调度窗口生成。控制面 DATETIME 存 UTC；**API 绝对时间出参按 `PARTITION_TIMEZONE` 转换**（ISO8601 带偏移量），前端按该时区展示与筛选 |
| 区域 | 一期默认 **新加坡**；美东、欧盟按区域独立部署。控制台不跨区调度、不跨区接管。跨区传输通过选择目标区域 S3 源落地，入湖由目的数据中心创建 |
| 交付 | 一期页面、弹层、全局能力同迭代上线；DWS / ADS、跨境调度、RootData 业务入口不在本期。CDC ODS（数仓）多模式进入本期 |
| 版本 | v2.21（2026-12-22，按是否入湖合并 DAG 模板） |
| 配套设计 | 同目录 [`前端设计.md`](./前端设计.md) |
| 高保真稿 | 用浏览器打开同目录 [`前端PRD.html`](./前端PRD.html)（交互式 HTML） |

CDC 集成是原 CDC 控制台功能的扩展。除本文列出的变更外，筛选、Tab、列、详情、操作与就绪判定一一对齐原实现。海外加载闸门是 **S3 同目录 `done.json`**。

---

## 本版变更（v2.21）

| 面 | 本版要求 |
| --- | --- |
| DAG 模板 | 按是否入湖使用不同 DAG。入湖把 done 就绪并进加载 DAG；不入湖只保留就绪 DAG。CDC Schema DAG 为实例级。 |
| 失败重跑 | 入湖按合并后的 `run_kind` 分行：CDC 为 `schema_load` / `binlog_load` / `ods_load`；S3 / API / JDBC 为 `ods_load`。不入湖为 `done_ready`。 |
| 调度运行 | 类型筛选项为 `done_ready` / `schema_load` / `binlog_load` / `ods_load`。 |
| 调度表头 | 调度 Tab 与调度运行列表表头为 DAG。失败重跑表头为 DAG类型。 |

## 上一版变更（v2.20）

| 面 | 本版要求 |
| --- | --- |
| 调度 Tab | 展示该接入已登记 DAG，不拉 DagRun。列：任务名、类型、暂停状态。操作仅「打开 Airflow」。查看运行与补数在 Airflow 完成。 |

## 上一版变更（v2.19）

| 面 | 本版要求 |
| --- | --- |
| 源 / 仓对照 | 列对齐原 CDC：源字段名、源类型、注释、CDC（Binlog）类型、CDC（ODS）类型。提供展开技术列。返回到来源页。 |
| CDC 变更历史 | 源变更列：时间、表、DDL、演进、注释同步、note、binlog。仓内演进按 CDC（Binlog）/ CDC（ODS）分层。未接入表禁用仓内演进。 |
| CDC（Binlog） | 仓内结构补 ODS 登记列，对齐原 CDC 仓内 ODS（binlog）。 |

## 上一版变更（v2.18）

| 面 | 本版要求 |
| --- | --- |
| Schema 筛选 | CDC 源表结构、CDC 变更历史、仓内 CDC（Binlog）/ CDC（ODS）的实例、库必选。点查询才过滤。未选时提示「请选择实例和库后点击查询」。 |
| CDC 源表结构 | 列对齐原 CDC：表、表描述、接入、Schema 快照、主键、最近 DDL。未接入表的「对照仓内」置灰，提示「未接入，无仓内表」。 |
| 列表初始化 | CDC 列表「更多」的「触发初始化」先确认，再把未在队列中的已接入表加入接入队列。 |
| JDBC 步骤 3 | 接入路径放在数据源配置，位于调度配置之前。 |
| SQL 模式 | `incr` 提示与解析 Schema 均要求 SQL 包含增量字段。 |

## 上一版变更（v2.17）

| 面 | 本版要求 |
| --- | --- |
| 排版口径 | S3 / JDBC / API 新建表单按三列网格。接入路径与抽取 SQL 跨列换行。 |
| JDBC 步骤 | 步骤 1 不展示任务名。任务名、增量字段与最终 SQL 在步骤 3 只读展示。步骤 1 的窗口预览按默认 `hourly`，步骤 3 改频率后重算。 |
| SQL 解析 | `incr` 的 SQL 须含增量字段与窗口宏。解析 Schema 前先把宏替换成预览窗口时间，再执行 `WHERE 1=0`。 |
| 抽取 Tab | 最近抽取取 `jdbc_extract` 最近运行。无运行显示「未开始」。 |

## 上一版变更（v2.16）

| 面 | 本版要求 |
| --- | --- |
| 湖仓引擎 | 原「解析引擎」更名为 **湖仓引擎**。侧栏、页面标题、权限说明、未配置提示同步更名。路由仍为 `/sql-engine`。 |

## 上一版变更（v2.15）

| 面 | 本版要求 |
| --- | --- |
| JDBC 增量 | `incr` 按增量时间字段做调度窗口采集。表单生成最终抽取 SQL，含 `{{ window_start }}` / `{{ window_end }}`。 |
| 时间注入 | Airflow `jdbc_extract` 按 `partition_key` 与 `PARTITION_TIMEZONE` 注入窗口，区间为 `[window_start, window_end)`。 |
| 表单 SQL | 步骤 1 与完成配置展示最终查询 SQL；`incr` 同时展示当前分区注入后的 SQL。 |
| 湖仓主键 | S3 / JDBC / API 的 ODS `pk_columns` 可空。源表无主键时可提交。CDC ODS（数仓）仍必填。 |

## 上一版变更（v2.14）

| 面 | 本版要求 |
| --- | --- |
| 仓内结构 | CDC（Binlog）、CDC（ODS）的「存在」列改为 **建模**：已建模 / 未建模。 |
| 侧栏 | 数据源在接入任务前；CDC 消费延迟在落地就绪前；CDC 变更历史在仓内结构前；解析引擎与 CDC Connector 模板放到菜单尾部。 |
| ODS 命名 | S3 / JDBC / API 的 `incr` 后缀为 `hi/di/wi/mi`，`full` 后缀为 `hf/df/wf/mf`。任务名等于该 ODS 表名。 |
| ODS 表名 | 新建接入的 ODS `table` 只读，不可修改。 |
| API 数据集 | 无下拉、不可手填。点「解析路径」后只读回填。 |

## 上一版变更（v2.13）

| 面 | 本版要求 |
| --- | --- |
| 落地就绪 | Tab「其它接入」改为 **其它就绪**。 |
| 调度运行 | 任务名主文为 Airflow 任务名。表级任务副文为 ODS 表名；CDC Schema 任务为实例级，副文为 `{instance}`。 |
| 仓内结构 | CDC（ODS）保留原 CDC 控制台 ODS（数仓）结构：筛选实例 / 库 / 表 / `table_mode`，列源表、模式、仓内表、存在、启用，操作列详情 / 对照源表 / 演进历史 / 打开配置。 |
| 侧栏 | 「源表结构」「变更历史」「Connector 模板」加 CDC 前缀，仅 CDC 使用。 |

## 上一版变更（v2.12）

| 面 | 本版要求 |
| --- | --- |
| 路径填充 | S3 / API 接入路径可填到分区目录，例如 `cn/data_integration/crawler/collect_method/source_name/module/table/incr/20261222/`。 |
| 频率识别 | 解析路径时按分区样例自动选择调度频率：10 位或 `hr=` → `hourly`；8 位 → `daily`（可改为 `weekly`）；6 位 → `monthly`。 |
| 接入方式 | 路径增量目录为 `incr`，全量为 `full`。解析兼容 `inc`，回填为 `incr`。 |

## 上一版变更（v2.11）

| 面 | 本版要求 |
| --- | --- |
| 落地就绪 | Tab「表就绪」改为 **CDC 表就绪**；「实例 Schema 就绪」改为 **CDC Schema 就绪**。其它接入不变。 |
| 调度任务名 | CDC 接入任务名仍为 `{instance}.{schema}`。CDC binlog 表相关调度任务名为 ODS（binlog）表名，例如 `ods_orders__order_item_mysql_sg_a_hi`。CDC 数仓表相关调度任务名为对应 ODS（数仓）表名。Schema 级任务名仍为 `{instance}.{schema}`。 |
| 仓内结构 | 拆成三个 Tab：**CDC（Binlog）**、**CDC（ODS）**、**其它（ODS）**。CDC（Binlog）保留原 CDC 仓内 ODS（binlog）。CDC（ODS）只列 CDC 数仓表。其它（ODS）列 S3 / JDBC / API 入湖仓表。 |

## 上一版变更（v2.10）

| 面 | 本版要求 |
| --- | --- |
| 路径 | JDBC / API / Crawler 落地路径在 table 与 `partition_key` 之间增加 `inc` / `full`，标识增量或全量。 |
| 接入方式 | 从路径提取 `load_mode`，作为独立属性展示。S3 解耦入湖同步解析并展示。CDC 路径不变。 |

## 上一版变更（v2.9）

| 面 | 本版要求 |
| --- | --- |
| 任务名 | S3 / API / JDBC 删除任务名配置，自动生成数仓 ODS 表名。CDC 任务名为 `{instance}.{schema}`。 |
| Airflow 命名 | 按 §5.2.8 生成 DAG id：S3 / JDBC / API 就绪为 `{数仓表名}.ready`，加载为数仓表名，JDBC 抽取为 `{数仓表名}.jdbc.extract`；CDC Schema 为 `{instance}.schema.ready` / `{instance}.schema`；CDC binlog 为 `{数仓表名}.binlog.ready` / `{数仓表名}.binlog`。 |
| CDC 对齐 | CDC 为原控制台扩展。S3 源可配置；Dataphin 改为 Airflow；入湖 DAG 可跳过；就绪检测通过后推送 S3 done；落地就绪用目录 done 状态表示。 |

## 上一版变更（v2.8）

| 面 | 本版要求 |
| --- | --- |
| 筛选 | 列表筛选控件等宽对齐，查询按钮与输入框底边对齐。小时起止保持日期与时刻同一行。 |
| 表单 | 新建与数据源弹层改用三列表单网格。只读值与输入框同高。接入路径跨列。CDC 基础信息与调度字段对齐。 |
| 表格 | 搜索与批量操作同一工具条。勾选列收窄。横向滚动时操作列固定在右侧。行悬停高亮。 |
| 详情 | 概览数字卡按列数等分。责任分区链路条等宽排列，不把最后一段挤到下一行。 |

## 上一版变更（v2.7）

| 面 | 本版要求 |
| --- | --- |
| CDC 表 Tab | 对齐原 CDC：勾选源表后「对所选表触发初始化」，行内保留「触发初始化」。详情右上角去掉「触发初始化」。已在初始化轮次或接入队列中的表不可勾选、不可再触发。 |
| 调度 | 所有集成任务的调度 Tab 与运行详情去掉触发补数。调度运行列表表头「DAG」改为「任务名」，主文任务名、副文 `dag_id`。 |
| 接入排版 | S3 / JDBC / API 新建按基础信息、数据源配置、数据集配置、调度配置分段。基础信息只放任务名；数据源配置放 S3 源与接入路径；JDBC 数据集为 schema / table，API 数据集为 `source_type` / `collect_method` / `source_name` / `module` / `table`；调度配置放不入湖、调度频率、运行时间。两列网格对齐，接入路径跨列。 |

## 上一版变更（v2.6）

| 面 | 本版要求 |
| --- | --- |
| 仓内结构 | ODS（binlog）实例 / 库点查询后过滤。ODS（数仓）类型 / 任务点查询才过滤；改类型只刷新任务下拉。仓内表展示 `catalog.schema.table`，catalog 与 schema 分段可读。 |
| 接入详情 | JDBC / S3 / API 概览卡读取对应 Airflow 运行，不写死「未开始」或「成功」。 |
| 筛选 | 落地就绪实例 / 库 / 表、告警级别、审计 action / target、审批状态按条件过滤。调度运行使用独立时间筛选。 |
| CDC 新建 | 库名下拉排除已接入库；无剩余库时提示「该实例下库均已接入」。 |
| 文档 | Schema 注册改为 5.11.1。分级分类、解析引擎提升为独立章节。 |

## 上一版变更（v2.5）

| 面 | 本版要求 |
| --- | --- |
| 排版 | 列表改为横向滚动，表头与操作列不折行。筛选下拉按选项展开，长路径可占满一行。表格内输入框、Tab、抽屉和提示在窄宽度下保持可读。 |
| 文档 | 新建接入小节按编号排列。设计文档领域模型按编号排列。 |

## 上一版变更（v2.4）

| 面 | 本版要求 |
| --- | --- |
| 仓内结构 | ODS Tab 标签改为 **ODS（数仓）**。 |

## 上一版变更（v2.3）

| 面 | 本版要求 |
| --- | --- |
| catalog | 所有入湖目标 catalog 由后端固化，页面只读，禁止手填。 |
| schema | CDC 数仓 `business_db` 与 S3 / JDBC / API 的 schema 均从后端列表下拉选择。CDC（binlog）schema 由后端固化，页面只读。 |

## 上一版变更（v2.2）

| 面 | 本版要求 |
| --- | --- |
| 仓内结构 | ODS（数仓）与 ODS 合并为一个 ODS Tab。列表增加类型列，区分 CDC / JDBC / S3 / API。 |

## 上一版变更（v2.1）

| 面 | 本版要求 |
| --- | --- |
| Schema 注册 | S3 / JDBC / API 提交时把列定义写入后端库，详情 Schema Tab 读已注册结果。 |
| 自动建模 | 入湖任务由 Airflow `ods_load` 按已注册 Schema 自动建表；缺列则加列。不入湖只注册 Schema，不建仓表。 |
| 仓内结构 | 增加 ODS Tab，可查看 S3 / JDBC / API 仓表 Schema。 |

## 上一版变更（v2.0）

| 面 | 本版要求 |
| --- | --- |
| 湖仓表 | S3 / JDBC / API 入湖须配置 `pk_columns`、`partition_live_number`。不入湖不展示、不提交。 |
| JDBC 主键 | 表单模式选中源表后自动填入源表主键，允许手改。换表重新填充。SQL 模式手填。 |

## 上一版变更（v1.9）

| 面 | 本版要求 |
| --- | --- |
| 管理接入表 | 对齐原 CDC：全屏弹层、搜索、已接入 / 排队中禁用、手工表名应用、待添加表「已选配置」、提交「加入队列」。入湖时同一请求携带 `ods_tables`。 |
| 新建 ODS（数仓） | 对齐原 CDC 新建 / 编辑 / 删除：一次多表、模式 / `business_db` / `partition_live_number` / `pk_columns` / `track_columns`。加载走 Airflow `cdc_ods_load`，不迁 Dataphin 就绪列与同步按钮。 |

## 上一版变更（v1.8）

| 面 | 本版要求 |
| --- | --- |
| done 就绪 | 新增 `run_kind=done_ready`。读取并校验 S3 done，回写分区就绪状态，并作为下游 Airflow 任务依赖。 |
| 调度 | 频率、运行时间、`partition_key` 作用于该接入下全部 Airflow 任务。失败重跑次数与间隔按任务类型分别配置。 |
| CDC 链路 | 恢复原 ODS（数仓）多模式。入湖 DAG 顺序：`schema_done` → `schema_ingestion` → 表级 `done` → 表级 `cdc_event_load` → 表级 `cdc_ods_load`（一表可多 mode）。 |
| 不入湖 | 仍创建 `done_ready`，用于跨区传输时数据就绪对账。不创建入湖 DAG。JDBC 另创建 `jdbc_extract`。 |

## 上一版变更（v1.7）

| 面 | 本版要求 |
| --- | --- |
| CDC S3 源 | CDC 接入须选择已登记 S3 源。默认本区 Landing；跨区传输可选指定区域 S3 源。 |
| 不入湖 | 四类接入均可勾选「不入湖」。勾选后只保留数据就绪，不创建入湖 DAG。CDC 不创建 `schema_load` / `binlog_load` / `ods_load`；其它类型不创建 `ods_load`。JDBC 仍创建 `jdbc_extract`。入湖由目的数据中心创建。 |
| S3 区域 | S3 源按区域登记。本区任务绑定本区 Bucket；跨区传输选择指定区域 Bucket。默认 Landing 必须是本区源。 |

## 上一版变更（v1.6）

| 面 | 本版要求 |
| --- | --- |
| 接入筛选 | 类型与数据源联动。选定类型后，数据源下拉只保留该类型对应源；换类型时若当前源不匹配则清空。 |
| CDC 菜单 | Connector、消费延迟仅服务 CDC。页面字段、筛选、Tab、列、详情与操作按国内 CDC 控制台 PRD 原样保留，不做能力变更。侧栏与页标题加 `CDC` 前缀：`CDC Connector`、`CDC 消费延迟`。 |
| 调度类型 | `run_kind` 改为 `schema_load` / `binlog_load` / `ods_load` / `jdbc_extract`。CDC 原 `cdc_ods_load` 更名为 `cdc_event_load`；原 `cdc_dwd_load` 更名为 `cdc_ods_load`。 |
| 自动标注 | 分级分类预留「自动标注」按钮与接口，一期置灰不可点，后续接 AI 自动标注。 |
| CDC 原页 | CDC Connector、CDC 消费延迟按国内 CDC 控制台 PRD 原样保留筛选、Tab、列、详情与操作，仅菜单与标题加 CDC 前缀。 |

## 上一版变更（v1.5）

| 面 | 本版要求 |
| --- | --- |
| 调度 | 增加 `weekly`。各频率须配置运行时间点。`partition_key`：小时 `yyyyMMddHH`、日 / 周 `yyyyMMdd`、月 `yyyyMM`。周分区取当周周一。 |
| S3 接入 | 作为 CDC / JDBC / API 源端解耦入湖。配置符合规范的接入路径，按路径与调度自动生成 ODS 表、频率与 Schema。 |
| JDBC | 表单模式字段默全选、可改选；支持 WHERE；WHERE 与自定义 SQL 须语法校验。ODS 表默认 `ods_jdbc_{src_schema}__{src_table}_{src_instance}_{mod}`。表单模式自动填源表主键。 |
| API | 与 Crawler 合并为一个接入类型，用 `source_type=api\|crawler` 区分。可配接入路径并反填维度；Schema 可从 Parquet 解析。 |
| 分级分类 | 提交后进入 L1–L5 表 / 字段标注，完成后进入接入审批。允许延后标注。未标注对象进入标注任务列表。由数据治理角色完成。 |
| 解析引擎 | Parquet Schema 解析走后端配置的 SQL Engine（如 Databricks warehouse）。 |

## 上一版变更（v1.4）

| 面 | 本版要求 |
| --- | --- |
| JDBC 数据源 | 增加实例层，对齐 CDC 实例。同一 MySQL / StarRocks 实例可登记多个 JDBC 源，账号与权限可不同。 |
| 调度 | S3 / JDBC / API / Crawler 配置 Airflow 调度频率与失败重跑。`partition_key` 按频率生成：`yyyyMMddHH` / `yyyyMMdd` / `yyyyMM`。 |
| JDBC 接入 | 表单 / SQL 两种模式；步骤为采集 → 输出字段映射 → 完成配置。SQL 模式用 `WHERE 1=0` 取输出 Schema；函数计算结果必须手填输出字段名。 |
| API / Crawler | 必须登记 Schema。路径字段：`collect_method` / `source_name` / `module` / `table`。 |
| 路径 | 接入表单不配前缀。路径由类型与表单字段生成，界面只读预览。CDC 保留既有 CDC 链路规范。 |

## 上一版变更（v1.3）

S3 源对齐 MySQL 实例 / JDBC 源，做成可配置数据源。

| 面 | 本版要求 |
| --- | --- |
| 数据源 | `/sources` 增加 Tab：**S3 源**。支持多 bucket / 多账号 / 多 region 登记。 |
| 接入表单 | S3 / JDBC / API 不再手填 Bucket，改为下拉已登记 S3 源 + 前缀。无源则引导去新建。 |
| CDC Landing | 使用已登记 S3 源。v1.7 起 CDC 表单可选 S3 源，默认本区 Landing。 |
| 密钥 | Role / AccessKey 只写不读；探测不回传 secret。 |
| 跨境 | 仍不做跨数据中心传输编排。已授权可读的外部 bucket 可登记为 S3 源，供标准 S3 入湖消费。 |

## 上一版变更（v1.2 · 第二轮）

交叉核对 PRD、设计文档与 HTML 原型后的收口。

| 面 | 本版要求 |
| --- | --- |
| 默认落地 | `/`、登录成功无 `redirect`、侧栏默认高亮均为 `/console`。`/jobs` 仍是主工作台，但不是登录后默认页。 |
| 列表筛选 | 接入任务补「数据源」；运行状态枚举与 §7.1 一致，含部分运行、状态不一致、已停止。 |
| 启用 | CDC 已停用行走「启用接入」弹层，实例与库名锁定，须重新选表。S3 / JDBC / API 启用恢复 DAG，不重走选表。 |
| 原型对齐 | HTML 同步：CDC ODS 必填预览、S3 空小时约定、JDBC 抽取选小时、Schema Sink 文案、CDC 表搜索、运行详情 `schema_hour`、队列取消、Connector 停止 / 删除。 |

## 上一版变更（v1.1 · 第一轮）

对照 CDC 方案、一期执行计划、CDC 控制台 PRD 与用户一期范围后的口径修订。

| 面 | 本版要求 |
| --- | --- |
| ODS 目标 | 四类接入均须登记 Databricks ODS。CDC 登记 ODS（binlog）表，表名按发布规则生成、只读预览。一期不做 ODS（数仓）/ DWD。 |
| CDC 入湖闸门 | 业务 done 有效 **且** 所需 Schema done 有效、Schema 已采集、目标已核验，才允许 ODS 加载。两侧分开展示，禁止只凭一侧成功。 |
| done 发布 | 控制台不写 done。CDC 由掌握完成边界的发布方写；JDBC 由抽取成功且对象持久化后的发布方写；S3 / API / 爬虫由外部采集方写。 |
| 超时与修订 | `waiting` / `missing` 由 Manager 按 `DONE_WAIT_TIMEOUT` 判定，前端不自算超时。`revision` 首次为 1，修订递增；加载前后 revision / ETag 变化不得标 ODS 成功。 |
| Schema 小时 | 运行详情展示 `hour` 与 `schema_hour`。二者不机械假定同小时。 |
| 健康页 | `/health` 至少返回 `{ status, timezone, region, env }`。连通性卡仅在后端给出对应字段时展示，禁止前端写死 ok。 |
| CDC 复用 | 启用弹层、表 Tab 本地搜索、接入队列 pending 可取消、共享 Source 运维限制、Schema Sink 不健康不把库级运行打成失败。 |

---

## 1. 目标与边界

### 1.1 目标

把海外一期接入做成与 CDC 控制台同级的运营台，日常不再 curl Connect REST、Airflow REST 或手工核对 S3 目录。

一期四条链路：

```text
1. CDC ingestion
   MySQL —CDC→ S3 —Airflow（入湖：`{instance}.schema` → `{binlog表}` → 数仓表名；不入湖：`{instance}.schema.ready` 与 `{binlog表}.binlog.ready`）→ Databricks ODS（binlog）/ ODS（数仓）

2. S3 ingestion
   S3 —Airflow（done 就绪 → ODS 加载）→ Databricks ODS

3. JDBC ingestion
   StarRocks / MySQL —Airflow（JDBC SQL 调度）→ S3 —Airflow（done 就绪 → ODS 加载）→ Databricks ODS

4. API / 爬虫
   API/爬虫 → S3 —Airflow（done 就绪 → ODS 加载）→ Databricks ODS
```

控制台职责：

1. **接入**：按类型弹层完成配置并提交。CDC 复用国内「选实例 → 填库名 → 勾表 → 提交」；JDBC 生成落地路径；S3 / API 配置或确认符合规范的接入路径。提交后进入分级分类，再进入接入审批。
2. **双轨状态**：CDC 运行态（Connector）与小时落地（S3 done）分列；JDBC 抽取态与分区落地分列。禁止合成一个「健康」。
3. **排障**：Connector 暂停 / 恢复 / 停止 / 重启；S3 done 观测；消费 lag；Airflow DagRun / Task 状态与外链；Schema 源表 vs 仓内；审计日志。
4. **密钥不出屏**：密码只写不读；配置回显为脱敏 `***`，禁止再 PUT 回去。模板 secret 只允许 `${placeholder}`。
5. **调度可见**：展示本服务登记的 DAG、最近运行、失败原因；失败重跑由 Airflow 按任务配置自动执行，不在控制台改 DAG 代码。
6. **ODS 目标**：入湖任务须登记 Databricks ODS 表映射（catalog / schema / table），供加载 DAG 使用已发布配置。CDC 登记 ODS（binlog）与 ODS（数仓）多模式；S3 / JDBC / API 目标层为 Databricks ODS，并登记 `partition_live_number`，`pk_columns` 可空。JDBC / S3 / API 的 ODS 表名按 §5.2.7 生成，只读不可改。勾选「不入湖」时本区不登记 ODS，ODS 由目的数据中心配置。
7. **分级分类**：接入提交后对表与字段做 L1–L5 标注；未完成标注的对象进入标注任务列表。

### 1.2 不做

- **不替代 Airflow UI / Databricks IDE / dbt 工程**：不内嵌 DAG 编辑器、Notebook、SQL Warehouse 查询台。已发布运行用新标签打开 Airflow / Databricks 运维页（只读查看）。
- 不调用 Connect REST、Airflow REST、S3 API、Databricks API；一律经 `star-hub-manager`。
- **不把 Manager 就绪表做成海外加载 SoR**：ODS 放行仍以 S3 done 校验为准。CDC 保留原 Signal 就绪判定；判定通过后推送 S3 done，推送成功即更新落地就绪。Airflow `done_ready` 读取 done 并作为下游依赖。
- S3 / JDBC / API 的 done 由真正掌握完成边界的发布方生成。CDC 的 done 由 Manager 在原就绪判定通过后推送；不撤销、不伪造。
- 不建设独立 `manifest.json`、控制目录、STG Delta、分钟级加载、文件事件通知、Auto Loader。
- 不做 DWS / ADS、dbt 工程编辑、Dataphin 控制面。CDC ODS（数仓）按原 `cur/chain/hi/di/hf/df` 多模式配置，由 `cdc_ods_load` 加载。
- 不做跨区 Airflow 调度与跨区接管。跨区传输只在本区把数据落到指定区域 S3，入湖 DAG 由目的数据中心创建。
- 不做 RootData 业务入口、客服/BI 应用页。
- 不把 API / 爬虫做成采集 IDE：不配置关键词、不编排爬虫步骤、不托管爬虫运行时。只登记「结果已落 S3」后的标准入湖。
- 不做服务日志查看器（运维看 Manager / Airflow / Databricks 日志）。
- 不做多时区切换；`topic.prefix` 固定 `cdc.{instance}`，界面只读。
- CDC `database.server.id` 由后端全局分配，表单不出现该字段。
- 不提供手搓新建 Connector（会绕过模板）。
- 不提供「复制任务」。
- 不编造业务字段；列表「创建人 / 更新人」取自登录用户。
- 不做完整 IAM；登录默认走公司统一登录（SSO），仅 `?local=1` 提供简易用户名密码兜底。

### 1.3 与国内 CDC 控制台的差异

| 项目 | 国内 CDC 控制台 | StarHub 一期 |
| --- | --- | --- |
| Landing | OSS Parquet | S3 Parquet（CDC 业务）；Schema 事件仍为 JSON |
| 调度 | Dataphin 小时任务 | Airflow 3；CDC 固定小时，S3 / JDBC / API 可小时 / 日 / 周 / 月，并配置运行时间点 |
| 仓 | StarRocks | Databricks Unity Catalog Delta Managed Table |
| 就绪 | Manager Signal ①②③ + 就绪表 | 保留原 Signal 判定；通过后推送 S3 done。落地就绪用目录 done 状态。Airflow 检测 done 后入湖 |
| 加载记录 | `cdc_load_record` 可删以强制重跑 | 运行事实归 Airflow；前端展示 DagRun，不另造海外加载记录 SoR |
| 接入类型 | 仅 MySQL CDC | CDC / S3 / JDBC / API（`source_type=api\|crawler`） |
| 分层展示 | ODS（Binlog）/ ODS（数仓） | CDC 保留 ODS（binlog）与 ODS（数仓）；S3 / JDBC / API 到 Databricks ODS |

### 1.4 输入冲突的处理口径

| 冲突点 | 口径 |
| --- | --- |
| Airflow 部署 | 执行计划书写「Airflow 3 + CeleryExecutor，区域 EKS」；CDC 方案 2026-12-14 决策为「Airflow 3，计划采购 Cloud 托管版」。**前端不绑定 Executor / 托管形态**，只依赖 Manager 提供的 DAG 登记、运行查询与控制台外链。 |
| 分层命名 | 执行计划书用 ODS → DWD → DWS → ADS；CDC 方案用 Landing → ODS（binlog）→ ODS（数仓）。**一期页面：非 CDC 称 Databricks ODS；CDC 称 ODS（binlog）与 ODS（数仓）**。DWS / ADS 不进一期菜单。 |
| JDBC | 两份方案未单列 JDBC。按用户一期范围纳入：抽取 DAG 写 S3 + done，入湖段复用标准 S3 done 链路。 |
| CDC 入湖条件 | CDC 方案要求业务目录 done 与 Schema 目录 done 两侧汇合，且目标 Schema 已核验。控制台分列展示，不把 Schema Sink 运行态合成进库级运行状态。 |

---

## 2. 原型对照

| CDC 控制台 | StarHub 控制台 |
| --- | --- |
| 侧栏「CDC」：控制台 / 实例 / 接入任务 / ODS（数仓） | 侧栏「接入」：**控制台 / 数据源 / 接入任务** |
| 接入任务仅 MySQL CDC | 接入任务按类型筛选：CDC / S3 / JDBC / API |
| 实例 = MySQL 源 | 数据源 = MySQL 实例 + JDBC 实例 / JDBC 源 + S3 源。同一 JDBC 实例可挂多个不同权限账号 |
| 落地就绪 = Manager 评估 | 落地就绪：CDC 保留原表就绪 / Schema 就绪，落地状态改为目录 done；S3 / JDBC / API 观测 done |
| 加载记录 = `cdc_load_record` | 调度运行 = Airflow DagRun / Task |
| Dataphin Tab | 调度 Tab（DAG / 最近运行 / 外链） |
| 控制台：Connector + 落地 + ODS 加载 | 控制台：接入快照 + done 缺失 + Airflow 失败 + Connector 失败 |

默认路由：未登录走 SSO 登录页；`/` 与登录成功无 `redirect` 时进入 `/console`。`/jobs` 是主工作台。

---

## 3. 设计规范

技术：Vue 3 + TypeScript + Ant Design Vue 4 + Pinia + vue-router。列表页必须套同一骨架。色板、顶栏、侧栏、筛选、表格、分页、全屏弹层与 `cdc-manager-front` 保持一致。

### 3.1 色板

| Token | 用途 | 色值 |
| --- | --- | --- |
| `--brand` | 主按钮、Tab 下划线、侧栏选中字、成功 | `#1F7A4D` |
| `--brand-soft` | 侧栏选中底、激活数字徽章浅底 | `#E7F4EC` |
| `--sidebar` | 侧栏 | `#F4F6F5` |
| `--header` | 顶栏 | `#FFFFFF` |
| `--page-bg` | 内容底 | `#F5F7F6` |
| `--surface` | 表、弹层卡片 | `#FFFFFF` |
| `--line` | 分割线、输入边 | `#EEEEEE` |
| `--success` | 运行中 / done 有效 / 运行成功 | 绿 |
| `--processing` | 等待 done / 排队中 / 运行中 | 蓝 |
| `--warning` | 失败 / 已暂停 / 已停用 / done 异常 | 橙 |
| `--neutral` | 未知 / 未就绪 / 「—」 | 灰 |

状态必须色 + 文案。禁止失败行红条、整行浅红底。

### 3.2 全局框架

- **顶栏**：Logo「StarHub」左；不展示全局搜索框；右环境文案 `StarHub · {region} · {env} · {PARTITION_TIMEZONE}`（来自 `GET /health`）、帮助（→ `/health`）、通知 Popover、头像 Popover。未登录全屏登录层。
- **通知**：近 24 小时严重告警或投递失败红点；Popover 列标题 + 时间，点进告警页；空态「近 24 小时无严重告警或投递失败」。
- **侧栏**：浅底、分组标题灰字。当前项浅绿底 + 绿字，圆角条目。宽 220px。
- **内容**：面包屑 `数据集成 / {分组} / {页}`；标题 24px 加粗；主按钮标题行右侧实心绿。
- **Tab**：文字 + 底边绿下划线；数量圆标，激活绿底白字。
- **筛选**：标签在上、控件在下；「重置」文字链；「查询」实心绿。实例 / 库 / 表用可搜索下拉。级联时只清空下游 **value**，上游 options 保留。业务时间用 **开始–结束**。小时任务为日期 + 小时，日 / 周任务为日期，月任务为年月。**时间筛选固定在其它条件之前**。禁止手填 `partition_key`。小时跨度上限 168 小时（7 天）；日任务最长 31 天；周任务最长 12 周；月任务最长 12 个月。
- **表**：细线、可两行；首列主文加粗、副文 12px 灰；操作「详情」「更多」文字链。列过多时表格横向滚动，表头与操作列不折行。
- **筛选控件**：标签在上；下拉宽度随选项展开，长路径输入占满可用宽度；窄屏换行，不截断关键文案。
- **Tab**：过多时横向滚动，标签不折行。
- **分页**：右下，页码 + `10/20/50/100 条/页`（默认 20）+「共 N 条」。无「跳至」。
- **新建弹层**：全屏白底（`AppOverlay`），顶栏标题 + 关闭；中部卡片分区；底栏右对齐「取消」「提交」。详情抽屉用 `ResizableDrawer`。

页面不渲染大段技术说明。规则写在本 PRD，界面只保留字段、按钮、空态、错误与危险确认。

### 3.3 侧栏

```
数据集成
  接入
    控制台
    数据源
    接入任务          ← 主工作台 /jobs
  运行
    CDC Connector     ← 仅 CDC
    CDC 消费延迟      ← 仅 CDC
    落地就绪
    调度运行
    告警通知
  Schema
    CDC 源表结构      ← 仅 CDC
    CDC 变更历史      ← 仅 CDC
    仓内结构
  治理
    分级分类标注
  系统
    操作审批
    角色与权限
    审计日志
    服务健康
    湖仓引擎
    CDC Connector 模板 ← 仅 CDC
```

帮助可链到 `/health`。服务进程日志不进侧栏。

---

## 4. 信息架构与路由

| 路由 | 页面 |
| --- | --- |
| `/login` | 登录（未鉴权拦截到此；`layout: blank`） |
| `/403` | 无权限 |
| `/` | 重定向 `/console` |
| `/console` | 控制台 |
| `/jobs` | 接入任务列表 |
| `/jobs/:jobId` | 接入详情 |
| `/sources` | 数据源（Tab：MySQL 实例 / JDBC 源 / S3 源；JDBC Tab 内分实例与数据源） |
| `/connectors` | CDC Connector 列表 |
| `/connectors/:name` | CDC Connector 详情 |
| `/readiness` | 落地就绪 |
| `/offsets` | CDC 消费延迟 |
| `/runs` | 调度运行 |
| `/runs/:dagId/:runId` | 运行详情 |
| `/alerts` | 告警通知 |
| `/schema/mysql` | CDC 源表结构 |
| `/schema/warehouse` | 仓内结构 |
| `/schema/diff` | 源 / 仓对照（从行内进入） |
| `/schema/history` | CDC 变更历史 |
| `/classify` | 分级分类标注任务 |
| `/classify/:taskId` | 标注详情 |
| `/sql-engine` | 湖仓引擎 |
| `/templates` | CDC Connector 模板 |
| `/templates/:name` | 模板详情 / 编辑 |
| `/approvals` | 操作审批 |
| `/roles-permissions` | 角色与权限 |
| `/audit` | 审计日志 |
| `/health` | 服务健康 |
| `/:pathMatch(.*)*` | 页面不存在 |

路径中的 Connector 名、DAG id 使用 `encodeURIComponent`。文档标题 `StarHub · {meta.title}`。

### 4.1 登录 `/login`

默认 **SSO iframe**（统一登录），行为对齐 CDC 控制台：

- 地址按环境：DEV / PROD 由 `VITE_AUTH_ENV` 决定。iframe 接收 `{ token }`，校验 `origin` 与 `contentWindow` 后换本服务会话。
- Chrome Local Network Access 拦截时展示重载引导。
- 登录成功回跳 `?redirect=`（仅同源相对路径，未带则 `/console`）。已登录访问 `/login` 跳首个可访问页。

本地兜底（`?local=1`）：用户名 / 密码，`POST /api/v1/auth/login`。Token 放 `Authorization: Bearer`。退出调 `POST /api/v1/auth/logout` 并清 token。

SSO 回调：`POST /api/v1/auth/erp/current-user`。前端不直接解析 ERP 用户信息。

写接口必须登录。`GET /health` 不强制登录。

---

## 5. 页面

### 5.1 接入任务列表 `/jobs`（主工作台）

一行 = 一个接入任务。CDC 任务对应一个 `instance.schema`；JDBC / S3 / API 任务对应一张 ODS 表。

**页头**：标题「接入任务」；主按钮「新建接入」。

不分已启用 / 已停用 Tab，用「运行状态」筛选。

**筛选**

| 控件 | 绑定 |
| --- | --- |
| 关键词 | 任务名 / 表名 / instance / schema / source_name 包含匹配 |
| 类型 | 全部 / CDC / S3 / JDBC / API。变更后立即过滤数据源选项 |
| 数据源 | 与类型联动。未选类型时列出全部源；CDC 仅 MySQL 实例；JDBC 仅 JDBC 源；S3 / API 仅 S3 源。换类型后若已选源不属于新类型，清空数据源 |
| 运行状态 | 全部 / 待标注 / 待审批 / 运行中 / 部分运行 / 状态不一致 / 失败 / 已暂停 / 已停止 / 已停用 / 已登记 |

「更多筛选」展开后显示复选框「仅看上一分区 done 缺失」。

**列（禁止把运行态与落地态合成一列）**

| 列 | 内容 |
| --- | --- |
| 任务 | 主文任务名；副文类型标签 |
| 对象 | CDC：`instance.schema`；JDBC：`instance.schema.table`；S3：解析后的源对象；API：`source_type.source_name.module.table` |
| 运行状态 | 见 §7.1。待标注 / 待审批优先于运行态。CDC 看 effective Source + Sink（**不含** schema_sink；共享 Source 按 Connector 名去重）；JDBC 看抽取 DAG 最近状态；S3 / API 无采集运行时，启用=已登记，停用=已停用 |
| 上一分区落地 | 业务目录 done：有效 / 空分区完成 / 等待 / 缺失 / 异常。Schema 目录 done 不进本列。CDC 仍按上一小时 |
| ODS | 入湖任务为已发布目标表数；不入湖或未配置为「—」 |
| 入湖 | 是 / 否。否表示本区创建 `done_ready` 做就绪对账，入湖由目的数据中心创建 |
| 创建时间 | `created_at`（分区时区） |
| 更新时间 | `updated_at`（分区时区） |
| 创建人 | `created_by` |
| 更新人 | `updated_by` |
| 操作 | 「详情」「更多」（按类型：管理表 / 触发初始化 / 立即抽取 / 停用）。CDC「触发初始化」先确认，再把未在队列中的已接入表加入接入队列。待标注行可「去标注」。已停用行「详情」「启用」：CDC 进入启用接入弹层；S3 / JDBC / API 二次确认后恢复 DAG |

落地状态在详情与「落地就绪」页查看完整字段，列表只给上一分区摘要。Schema Sink 不健康 **不得** 把 CDC 运行状态打成失败。

### 5.2 新建接入

对标 CDC「新建接入」全屏弹层。第一步选择类型：CDC / S3 / JDBC / API。换类型清空后续卡片。CDC / S3 / API 用卡片一次填完。**JDBC 为三步**：采集 → 输出字段映射 → 完成配置。提交成功后不立即启用：进入分级分类；可选「延后标注」。

四类接入均须选择已登记 S3 源，并提供「不入湖」复选框，默认不勾选。

| 勾选 | S3 源范围 | 本区创建 | 说明 |
| --- | --- | --- | --- |
| 不勾选（入湖） | 仅本区源，默认本区 Landing | 按类型创建入湖 DAG | 本区完成落地与入湖 |
| 勾选（不入湖） | 仅跨区源，须指定目标区域 Bucket | 四类均创建 `done_ready`，不创建入湖 DAG | 本区用就绪 DAG 对账跨区落地就绪；入湖由目的数据中心创建 |

不入湖任务列表 ODS 为「—」，详情链路条止于 `done_ready`，不展示 ODS 段。

#### 5.2.1 CDC

复用国内新建接入，差异如下：

| 项 | 一期口径 |
| --- | --- |
| Sink | `kafka2s3-*`，业务格式 Parquet；路径含 `hr=`。须选择已登记 S3 源，默认本区 Landing |
| S3 源 | 下拉已登记 S3 源。入湖任务只列本区源；勾选「不入湖」后只列指定跨区源。禁止手填 bucket |
| Schema Sink | 全局复用 Schema Change 落地，JSON + 同目录 done |
| 任务名 | 只读，自动生成为 `{instance}.{schema}`，创建后不可改 |
| 调度 | 审批通过后按 §5.2.8 登记。勾选「不入湖」时只创建 `done_ready`，不创建 `schema_load` / `binlog_load` / `ods_load` |
| ODS（binlog） | 入湖时必填。catalog 与 schema 由后端固化，只读。表名 `ods_{schema}__{table}_{instance}_hi`，只读预览。无主键表提示未建 |
| ODS（数仓） | 入湖时每张表选 mode：`cur` / `chain` / `hi` / `di` / `hf` / `df` 或「无」，默认 `di`。「无」= 只接入不建数仓表。同一源表可再追加其它 mode。表名 `ods_cdc_{schema}__{table}_{instance}_{mode}`。`business_db` 从后端 schema 列表下拉选择。`pk_columns` 必填，默认源表主键；`track_columns` 仅 `chain`。不入湖不展示 |
| Dataphin | 不出现 |
| 启用 | 已停用库点「启用」复用本弹层：实例与库名锁定，须重新选表并确认 Source 模式 |

**卡片 1 基础信息**

| 字段 | 规则 |
| --- | --- |
| 实例 | 下拉已有 MySQL 实例；无实例则引导去新建。换实例清空已选库与表 |
| 库名 `schema_name` | 可搜索下拉，排除该实例已接入库（含停用）。无剩余库时提示「该实例下库均已接入」。拉取失败降级为可输入。启用时库名锁定 |
| 任务名 | 只读。选定实例与库后显示 `{instance}.{schema}` |
| 增量 Source 模式 | 按钮组「库级独立 / 实例共享」，默认库级独立。下方保留蓝色模式说明 Alert |
| S3 源 | 下拉已登记源，展示 `源名 · region · bucket`。默认本区 Landing |
| 不入湖 | 复选框，默认不勾选。勾选后本区仍创建 `done_ready`，不创建入湖 DAG |
| 调度 | 频率固定 hourly。运行时间与各 `run_kind` 失败重跑可配，作用于本库全部 Airflow DAG |

**卡片 2 选表**：列表勾选，列：勾选、表名、表描述。已接入表不出现。源库失败允许手工录入表名。

**卡片 3 已选配置**（入湖时展示）：catalog 与 ODS（binlog）schema 只读，取后端固化值。ODS（binlog）表名只读预览。已选表逐行选数仓 mode 与 `business_db`，mode 默认 `di`，可选「无」。`business_db` 下拉来自 `GET /api/v1/schema/warehouse/schemas`，第一项为默认。无主键表跳过 ODS（数仓）创建并在成功消息中说明。不入湖时不展示。

**卡片 4 调度与重跑**：频率固定 hourly；运行时间默认每小时第 5 分钟。入湖时失败重跑按 `schema_load` / `binlog_load` / `ods_load` 分行；不入湖时只配置 `done_ready`。

不展示 Kafka / `topic_partitions` / `server_id`。S3 源必须提交。

成功：关弹层。未选延后标注则进入该任务标注页；选延后标注则任务为待标注，Toast 提示可稍后在标注任务列表处理。CDC 的 Connector 在审批通过后创建。

失败：留在弹层，展示 `detail`。HTTP 409 already exists / `downstream_refs` 处理对齐 CDC。

CDC 落地路径由后端按 §5.2.6 生成，表单不展示。

#### 5.2.2 S3

S3 接入是 CDC / JDBC / API 的**源端解耦入湖**：不创建 Connector、不跑 JDBC 抽取、不托管采集。只登记已落盘目录，按 done 加载 ODS。

表单按三列网格排版，字段标签在上、控件在下，接入路径跨列。卡片间距保持运营台密度，禁止把 S3 源、不入湖、路径挤在同一行。任务名不提供输入，提交时取数仓 ODS 表名。

**卡片 1 数据源配置**

| 字段 | 规则 |
| --- | --- |
| S3 源 | 下拉已登记 S3 源；无源则引导去新建。禁止手填 bucket。入湖只列本区源；不入湖只列指定跨区源 |
| 接入路径 | 必填。CDC 可填到 topic 目录或 `hr=` 分区目录；JDBC / API / Crawler 可填到 `<table>/<incr\|full>/` 或再带到分区目录。必须匹配 §5.2.6 |
| 解析路径 | 按钮。后端校验路径规范，回填源类型、维度与接入方式。若路径含分区样例，按样例自动选择调度频率 |

路径无法匹配规范则不得提交。

**卡片 2 数据集配置**

| 字段 | 规则 |
| --- | --- |
| 源类型 | 只读：`cdc` / `jdbc` / `api` / `crawler`，由路径解析。未解析时提示先解析接入路径 |
| 维度 | 只读回填。CDC：`instance` / `schema` / `topic`；JDBC：`instance` / `schema` / `table`；API：`source_type` / `collect_method` / `source_name` / `module` / `table` |
| 接入方式 | 只读独立属性。JDBC / API / Crawler 取路径中的 `incr` / `full`，分别表示增量 / 全量。解析兼容 `inc`。CDC 不展示该段 |
| 时区 | 只读，等于 `PARTITION_TIMEZONE` |
| 文件格式 | 一期固定 Parquet |

**卡片 3 自动填充**

点「解析路径」后自动填充。调度频率可改；ODS 表名只读，不可改：

| 项 | 规则 |
| --- | --- |
| 调度频率 | 若填入路径已含分区目录，直接按该分区样例识别；否则 CDC 读取 topic 下子目录名，JDBC / API / Crawler 读取 `<incr\|full>/` 下子目录名。`hr=yyyyMMddHH` 或 10 位数字 → `hourly`；8 位数字 → `daily`（可改为 `weekly`）；6 位数字 → `monthly`。无分区样例则须手选频率 |
| `partition_key` | 只读，随频率生成 |
| Schema | CDC 读取 topic 下某一 `hr=` 分区中的 Parquet；JDBC / API / Crawler 读取 `<incr\|full>/` 下某一分区中的 Parquet。经湖仓引擎解析列。无文件或引擎未配置则失败，展示 `detail` |
| ODS `table` | 按 §5.2.7 生成，只读，不可修改 |

**卡片 4 调度配置**：只读任务名（等于数仓 ODS 表名）、不入湖、调度频率、运行时间。不入湖为复选框，默认不勾选；勾选后仍创建 `done_ready`，不创建 `ods_load`，并切换 S3 源候选。频率与运行时间同 §5.2.5；`partition_key` 只读随频率变化。失败重跑按将创建的 DAG类型分行配置：入湖为 `ods_load`，不入湖为 `done_ready`。不入湖时任务名仍按 §5.2.7 生成。

**卡片 5 完成约定**：done 文件名只读 `done.json`；责任分区窗口结束后等待 done；空分区须有 done 且 `file_count=0`。

**卡片 6 ODS 目标**：入湖时展示。catalog 只读，取后端固化值。schema 下拉，候选与默认规则同 §5.2.9。`table` 按 §5.2.7 生成，只读置灰，不可修改；任务名与该表名一致。`pk_columns` 可空，`partition_live_number` 见 §5.2.10。不入湖时不展示。

提交时 Manager 将解析得到的列写入后端库。提交后任务进入待标注。审批通过后：入湖只登记数仓表名 DAG；不入湖只登记 `{数仓表名}.ready`。入湖 DAG 先读 done 并回写落地就绪，再按已注册 Schema 自动建模后加载。

#### 5.2.3 JDBC

步骤条：**1 采集 → 2 输出字段映射 → 3 完成配置**。上一步可返回，换模式清空后续步骤。

**步骤 1 采集**

按基础信息、数据源配置、数据集配置分段，三列网格对齐。任务名不在本步展示。

| 分段 | 字段 | 规则 |
| --- | --- | --- |
| 基础信息 | 接入模式 | 按钮组「表单 / SQL」，默认表单 |
| 数据源配置 | JDBC 源 | 下拉已登记源，展示 `源名 · 实例 · user@host`；无源则引导去新建 |
| 数据集配置 | schema / table | 表单模式必选。选后列出采集字段，**默认全选**，至少保留 1 列。同时读取源表主键，填入湖仓 `pk_columns`。可填 WHERE 条件（不含 `WHERE` 关键字本身）。点「语法校验」：后端校验 WHERE 能否在该表执行 |
| 数据集配置 | SQL 模式 | 必填 schema 与单条 `SELECT`；禁止多语句、DDL、DML。点「语法校验」后再「解析输出 Schema」。`incr` 时 SQL 必须包含增量字段，以及 `{{ window_start }}` 与 `{{ window_end }}`。提示文案同步写出增量字段。解析前先把这两个宏替换成当前预览窗口的时间字面量，再外包 `WHERE 1=0` 取列 |
| 数据集配置 | 接入方式 | 必选 `incr` / `full`，写入路径并作为独立属性。`incr` 为增量，`full` 为全量 |
| 数据集配置 | 增量字段 | `incr` 时必填，须为时间类型列。表单模式下拉时间列，默认第一列时间字段。按当前调度窗口过滤；`full` 时每分区全量快照，不展示该字段 |
| 数据集配置 | 抽取 SQL | 表单模式只读展示最终查询 SQL，跨列换行。`full`：`SELECT cols FROM schema.table [WHERE (user_where)]`。`incr`：在 WHERE 中追加 `inc >= '{{ window_start }}' AND inc < '{{ window_end }}'`。本步尚未选频率，注入预览按默认 `hourly` 的当前分区计算；步骤 3 改频率后按所选频率重算 |

WHERE / SQL 校验失败留在本步，展示 `detail`。表单未校验 WHERE（WHERE 为空除外）或 SQL 未校验、未解析成功，不得进入步骤 2。`incr` 表单未选时间字段、或 SQL 未含窗口宏，不得进入步骤 2。

**增量时间窗口**

`incr` 采集区间与 §5.2.5 调度窗口一致，时区为 `PARTITION_TIMEZONE`：

| 调度频率 | `partition_key` | `window_start` | `window_end` |
| --- | --- | --- | --- |
| `hourly` | `yyyyMMddHH` | 该小时 `HH:00:00` | 下一小时 `HH:00:00` |
| `daily` | `yyyyMMdd` | 当日 `00:00:00` | 次日 `00:00:00` |
| `weekly` | 当周周一 `yyyyMMdd` | 周一 `00:00:00` | 下周一 `00:00:00` |
| `monthly` | `yyyyMM` | 当月 1 日 `00:00:00` | 下月 1 日 `00:00:00` |

Airflow JDBC DAG 在执行前用该分区的 `partition_key` 计算 `window_start` / `window_end`，替换 SQL 宏后再连源库查询。控制台「立即抽取」只触发该 DAG，注入由 DAG 完成。`full` 不注入窗口。

**步骤 2 输出字段映射**

列：勾选（仅表单）、源字段、源类型、输出字段名、输出类型。输出字段名可改，默认等于源字段。

- 表单模式：仅展示步骤 1 勾选的字段。
- SQL 模式：源字段来自 `WHERE 1=0` 结果。若某列为函数 / 表达式且驱动未给出稳定列名，输出字段名必须手填，空值不得进入步骤 3。
- 输出字段名：`^[a-z][a-z0-9_]*$`，同一任务内不可重复。

**步骤 3 完成配置**

| 分段 | 字段 | 规则 |
| --- | --- | --- |
| 数据源配置 | S3 源 | 默认选本区 Landing 源。入湖只列本区源；不入湖只列指定跨区源 |
| 数据源配置 | 接入路径 | 只读预览。路径中 `<table>` 为源表名 `src_table`，不是 ODS 表名。路径含 `<incr\|full>` |
| 数据源配置 | 接入方式 | 只读，等于步骤 1 所选 `incr` / `full` |
| 数据源配置 | 增量字段 / 抽取 SQL | 只读。`incr` 同时展示按本步所选频率注入后的 SQL |
| 调度配置 | 任务名 | 只读，等于数仓 ODS 表名。不入湖时仍按 §5.2.7 生成 |
| 调度配置 | 不入湖 | 复选框，默认不勾选。勾选后登记 `{数仓表名}.ready`，不创建入湖 DAG |
| 调度配置 | 调度频率 / 运行时间 | 同 §5.2.5，作用于本任务全部 Airflow DAG |
| 调度配置 | 失败重跑 | 入湖按 `ods_load` 分行；不入湖按 `done_ready` 分行 |
| ODS 目标 | ODS catalog / schema | 入湖时 catalog 只读固化；schema 下拉可选。不入湖不展示 |
| ODS 目标 | ODS `table` | 入湖时只读 `ods_jdbc_{src_schema}__{src_table}_{src_instance}_{mod}`。`mod` 见 §5.2.7，不可修改 |
| ODS 目标 | `pk_columns` / `partition_live_number` | 入湖时 `partition_live_number` 必填；`pk_columns` 可空，规则见 §5.2.10。表单模式主键默认源表主键，可改可清空；SQL 模式手填 |

提交时 Manager 将输出字段写入后端库。提交后任务进入待标注。审批通过后后端登记一条 DAG：

1. 入湖：数仓表名 DAG，依次 `run_jdbc_sql` → `publish_done` → `update_partition_ready` → `run_dbt_ods_load`。`incr` 时先按 `partition_key` 注入窗口。
2. 不入湖：`{数仓表名}.ready`，依次 `run_jdbc_sql` → `publish_done` → `update_partition_ready`，用于跨区就绪对账。

该 DAG 是该分区 done 的发布方；控制台「立即抽取」只触发 DAG，不写 done。

#### 5.2.4 API

采集过程不在本台配置。API 与 Crawler 共用本类型，用 `source_type` 区分；路径根分别为 `api` / `crawler`。表单按数据源配置、数据集配置、调度配置分段，三列网格对齐，接入路径跨列。

| 分段 | 字段 | 规则 |
| --- | --- | --- |
| 数据源配置 | S3 源 | 下拉已登记 S3 源。入湖只列本区源；不入湖只列指定跨区源 |
| 数据源配置 | 接入路径 | 可填。可填到 `<table>/<incr\|full>/`，也可带到分区目录，例如 `.../table/incr/20261222/`。点「解析路径」后按 §5.2.6 反填维度与 `load_mode`；若含分区样例，自动选择调度频率 |
| 数据集配置 | `source_type` | 只读。`api` / `crawler`，只能由路径解析回填 |
| 数据集配置 | `collect_method` | 只读，由路径解析回填 |
| 数据集配置 | `source_name` | 只读，由路径解析回填 |
| 数据集配置 | `module` | 只读，由路径解析回填 |
| 数据集配置 | `table` | 只读，由路径解析回填。落地目录名，不是 ODS 表名 |
| 数据集配置 | 接入方式 | 只读。路径中的 `incr` / `full`，解析兼容 `inc` |
| 数据集配置 | 文件格式 | 一期固定 Parquet |
| 调度配置 | 任务名 | 只读，等于数仓 ODS 表名。不入湖时仍按 §5.2.7 生成 |
| 调度配置 | 不入湖 | 复选框，默认不勾选。勾选后仍创建 `done_ready`，不创建 `ods_load` |
| 调度配置 | 调度频率 / 运行时间 | 同 §5.2.5。若填入路径已含分区目录，或路径下已有分区子目录，按分区样例预填频率 |
| 调度配置 | 失败重跑 | 入湖按 `ods_load` 分行；不入湖只配置 `done_ready` |
| 路径预览 | 路径预览 | 只读。数据集只来自路径解析，不手改维度 |
| Schema | Schema | **必填**。点「解析 Schema」：读取 `<incr\|full>/` 下某一分区子目录中的 Parquet，经湖仓引擎回填列。解析失败可手工登记。至少 1 列 |
| ODS 目标 | ODS 目标 | 入湖时 catalog 只读固化；schema 下拉可选；`table` 按 §5.2.7 生成，只读不可改。`pk_columns` 可空，`partition_live_number` 见 §5.2.10。不入湖不展示 |

提交时 Manager 将登记列写入后端库。提交后进入待标注。审批通过后：入湖只登记数仓表名 DAG；不入湖只登记 `{数仓表名}.ready`。入湖 DAG 先读 done 并回写落地就绪，再按已注册 Schema 自动建模后加载。不创建爬虫运行时调度。

#### 5.2.5 调度频率、运行时间与 partition_key

| 调度频率 | `partition_key` | 窗口 | 运行时间 |
| --- | --- | --- | --- |
| `hourly` | `yyyyMMddHH` | `[HH:00, HH+1:00)` | 每小时第 M 分钟，默认 `05` |
| `daily` | `yyyyMMdd` | 当日 `[00:00, 次日 00:00)` | 每日 `HH:mm`，默认 `01:00` |
| `weekly` | 当周周一 `yyyyMMdd` | 周一 00:00 至下周一 00:00 | 每周星期几 + `HH:mm`，默认周一 `01:00` |
| `monthly` | `yyyyMM` | 当月 1 日 00:00 至下月 1 日 00:00 | 每月 D 日 + `HH:mm`，默认 `1` 日 `01:00` |

时区均为 `PARTITION_TIMEZONE`。禁止手填 `partition_key`。CDC 固定小时，`hr=yyyyMMddHH`，运行时间默认每小时第 5 分钟。

频率、运行时间、`partition_key` 写入该接入下每一个 Airflow DAG。失败重跑次数（0–10）与间隔（秒）按 `run_kind` 分行，不共用一个值。创建后频率不可改；运行时间与各类型重跑可在调度 Tab 修改，`PUT /jobs/{job_id}/schedule`。

#### 5.2.6 S3 路径规范

`<workspace>` 由部署配置提供，界面只读。接入配置不出现前缀字段。

**CDC 业务**

```text
<workspace>/data_integration/cdc/<instance>/<schema>/<topic>/hr=<yyyyMMddHH>/
  ├─ <topic>+<partition>+<offset>.parquet
  └─ done.json
```

**CDC Schema**

```text
<workspace>/data_integration/cdc/schema_changes/cdc.<instance>/hr=<yyyyMMddHH>/
  ├─ cdc.<instance>+<partition>+<offset>.json
  └─ done.json
```

**JDBC**（路径 `<table>` = 源表名 `src_table`）

```text
<workspace>/data_integration/jdbc/<instance>/<schema>/<table>/<incr|full>/<partition_key>/
  ├─ <table>+<partition>+<offset>.parquet
  └─ done.json
```

JDBC 路径中的 `<instance>` / `<schema>` 取自所选 JDBC 源的实例名与库名。`<incr|full>` 为接入方式：`incr` 增量，`full` 全量。

**API**

```text
<workspace>/data_integration/api/<collect_method>/<source_name>/<module>/<table>/<incr|full>/<partition_key>/
  ├─ <table>+<partition>+<offset>.parquet
  └─ done.json
```

**Crawler**

```text
<workspace>/data_integration/crawler/<collect_method>/<source_name>/<module>/<table>/<incr|full>/<partition_key>/
  ├─ <table>+<partition>+<offset>.parquet
  └─ done.json
```

**S3 解耦入湖**

S3 接入路径：CDC 可填到 topic 目录或 `hr=` 分区目录；JDBC / API / Crawler 可填到 `<table>/<incr|full>/` 或分区目录。解析后把 `incr|full` 提取为独立属性 `load_mode` 展示；分区样例用于自动选择调度频率。保存路径不含分区段。不另设 `data_integration/s3/` 前缀。控制台不提供自定义前缀。

分区样例：

```text
cn/data_integration/crawler/collect_method/source_name/module/table/incr/20261222/
```

`20261222` 为 8 位 `partition_key`，识别为 `daily`。

#### 5.2.7 ODS 表名默认规则

| 源类型 | 默认 ODS `table` | `mod` |
| --- | --- | --- |
| JDBC | `ods_jdbc_{src_schema}__{src_table}_{src_instance}_{mod}` | 见下表 |
| CDC（S3 解耦） | `ods_cdc_{src_schema}__{src_table}_{src_instance}_{mod}` | CDC 固定 `hi`；`src_table` 取 topic 末段表名 |
| API | `ods_api_{source_name}__{table}_{module}_{mod}` | 见下表 |
| Crawler | `ods_crawler_{source_name}__{table}_{module}_{mod}` | 见下表 |

S3 / JDBC / API 的 `mod` 同时看接入方式与调度频率。名称中的 `-` 等非法字符替换为 `_`。ODS 表名只读，任务名等于该表名。

| 接入方式 | hourly | daily | weekly | monthly |
| --- | --- | --- | --- | --- |
| `incr` | `hi` | `di` | `wi` | `mi` |
| `full` | `hf` | `df` | `wf` | `mf` |

#### 5.2.8 done 就绪与 CDC DAG

S3 / JDBC / API 的 `done_ready` 只读 S3 done，校验后回写落地就绪，不写 `done.json`。CDC 的 Manager 就绪检测沿用原 Signal 判定并更新任务状态；判定通过后推送对应目录 `done.json`，推送成功即把落地就绪更新为目录 done 状态。Airflow `done_ready` 再读取该 done，作为下游依赖。下游任务依赖该 DAG 成功，不能直接依赖对象是否存在。

任务名与 DAG 名：

| 对象 | 规则 |
| --- | --- |
| S3 / JDBC / API 任务名 | 数仓 ODS 表名，见 §5.2.7。不入湖仍按该规则生成 |
| CDC 接入任务名 | `{instance}.{schema}` |
| CDC Schema 级调度任务 | 实例级。入湖为 `{instance}.schema`；不入湖为 `{instance}.schema.ready` |
| CDC binlog 表调度任务 | 表级。ODS 表名为 `ods_{schema}__{table}_{instance}_hi`，例如 `ods_orders__order_item_mysql_sg_a_hi` |
| CDC 数仓表调度任务 | 表级。ODS 表名为 `ods_cdc_{schema}__{table}_{instance}_{mode}` |
| S3 / API 不入湖 | `{数仓表名}.ready` |
| JDBC 不入湖 | `{数仓表名}.ready` |
| 入湖加载 DAG | 数仓表名。S3 / JDBC / API 入湖只登记这一条 |
| CDC 入湖 Schema | `{instance}.schema`，含 done 检测、落地就绪与 schema 加载 |
| CDC 入湖 binlog | ODS（binlog）表名，含 done 检测、落地就绪、binlog 演进与加载 |
| CDC 入湖数仓 | 数仓表名 `ods_cdc_{schema}__{table}_{instance}_{mode}` |

| 接入 | 入湖时登记 | DAG 内任务 | 依赖 |
| --- | --- | --- | --- |
| CDC | `{instance}.schema` → `{binlog表}` → 数仓表名 | Schema：`read_s3_done` → `update_partition_ready` → `run_dbt_schema_load`；binlog：`read_s3_done` → `update_partition_ready` → `run_binlog_schema_evolve` → `run_dbt_binlog_load`；数仓：`run_ods_schema_evolve` → `run_dbt_ods_load` | 数仓 DAG 等待 Schema DAG 与对应 binlog DAG |
| JDBC | 数仓表名 | `run_jdbc_sql` → `publish_done` → `update_partition_ready` → `run_dbt_ods_load` | 单 DAG 内顺序执行 |
| S3 / API | 数仓表名 | `read_s3_done` → `update_partition_ready` → `run_dbt_ods_load` | 单 DAG 内顺序执行 |

不入湖不登记入湖 DAG。CDC 不入湖登记 `{instance}.schema.ready` 与 `{binlog表}.binlog.ready`，任务均为 `read_s3_done` → `update_partition_ready`。JDBC 不入湖登记 `{数仓表名}.ready`，任务为 `run_jdbc_sql` → `publish_done` → `update_partition_ready`。S3 / API 不入湖登记 `{数仓表名}.ready`。CDC 表级 DAG 按已接入表展开；新增 mode 增一条数仓 DAG，不改 binlog DAG。Schema DAG 为实例级，同一实例共用一条。

#### 5.2.9 入湖目标 catalog / schema

所有入湖目标对齐 CDC：

| 项 | 规则 |
| --- | --- |
| catalog | 后端固化。`GET /api/v1/schema/warehouse/catalog` 返回。页面只读，提交不接受手填覆盖 |
| CDC（binlog）schema | 后端固化，与 catalog 同一接口返回。页面只读 |
| CDC（数仓）`business_db` | 下拉可选。候选来自 `GET /api/v1/schema/warehouse/schemas`，顺序即下拉顺序，第一项为默认。新建 / 编辑均可切换 |
| S3 / JDBC / API schema | 与 CDC 数仓同一列表、同一默认规则。禁止手填 |

仅入湖任务展示。不入湖隐藏该组字段。

#### 5.2.10 S3 / JDBC / API 湖仓表

仅入湖任务。不入湖隐藏该组字段，提交不带 `pk_columns`、`partition_live_number`。

| 字段 | 规则 |
| --- | --- |
| `pk_columns` | 可空，逗号分隔。S3 / API / JDBC SQL 手填。JDBC 表单：选中 schema、table 后由 `POST /api/v1/jdbc-sources/{name}/describe` 返回 `primary_keys` 自动填入，允许手改或清空；换表重新填充并覆盖当前值。源表无主键时留空，允许提交 |
| `partition_live_number` | 必填正整数。`hourly` 默认 720，`daily` / `weekly` / `monthly` 默认 90。改频率且用户未改过该值时，按新频率重填默认值；已手改则保留 |

详情概览展示 catalog、schema、table、`pk_columns`、`partition_live_number`。catalog 只读。可改 schema、`pk_columns`、`partition_live_number`，`PUT /api/v1/jobs/{job_id}/ods-target`。schema 仍须落在后端列表内。表名创建后不可改。

### 5.3 接入详情 `/jobs/:jobId`

**头**：返回、任务名、类型标签。已启用时按类型显示操作：CDC 为「管理接入表」「停用」；JDBC 为「立即抽取」「停用」；S3 / API 为「停用」。详情右上角不提供「触发初始化」。已停用显示「启用」。CDC 已停用须同时显示「已停用 · 启用需重新选表接入」。CDC 初始化进行中显示条件提示：仅本轮表清单内未完成落地的表暂不视为该小时完成；同库未进清单的表按各自 done 判定。

**Tab 按类型裁剪**

| Tab | CDC | S3 | JDBC | API |
| --- | --- | --- | --- | --- |
| 概览 | 有 | 有 | 有 | 有 |
| Connector | 有 | 无 | 无 | 无 |
| 表 | 有 | 无 | 无 | 无 |
| 接入队列 | 有 | 无 | 无 | 无 |
| 抽取 | 无 | 无 | 有 | 无 |
| 字段映射 | 无 | 无 | 有 | 无 |
| 落地 | 有 | 有 | 有 | 有 |
| 调度 | 有 | 有 | 有 | 有 |
| ODS（数仓） | 有 | 无 | 无 | 无 |
| Schema | 有 | 有（已注册 Schema，只读） | 有（已注册输出 Schema，只读） | 有（已注册 Schema，只读） |
| 分级分类 | 有 | 有 | 有 | 有 |
| 日志 | 有 | 有 | 有 | 有 |

**概览数字卡**

- CDC：库级运行 Connector、Schema Sink 运行、enabled 表、上一小时业务 done、上一小时 Schema done、上一小时 ODS 成功。Schema Sink 卡只反映 Connector 运行，不写「不阻断闸门」。Schema done 缺失仍阻断 ODS。不入湖时 ODS 卡显示「不入湖」。
- JDBC：上一分区抽取、上一分区 done、上一分区 ODS。抽取与 ODS 取对应 Airflow 最近运行；无运行显示「未开始」。不入湖时 ODS 卡显示「不入湖」。
- S3 / API：上一分区 done、上一分区 ODS。ODS 取 `ods_load` 最近运行；无运行显示「未开始」。不入湖时 ODS 卡显示「不入湖」。
- S3 / JDBC / API 在链路条下展示落地属性：接入方式 `incr` / `full`、接入路径。接入方式为独立属性，不埋在路径里。CDC 不展示。
- S3 / JDBC / API 入湖任务再展示湖仓表：catalog、schema、table、`pk_columns`、`partition_live_number`。catalog 只读；可编辑 schema、`pk_columns`、`partition_live_number`。不入湖不展示。

其下为责任分区链路条：CDC 为 `Connector → Schema done → schema 加载 → 业务 done → 表级 done 就绪 → binlog 加载 → 数仓加载`；其它类型为 `采集/登记 → S3 done → done 就绪 → ODS`。每段独立状态，禁止合成。不入湖时链路止于 done 就绪，不展示入湖段。

**抽取 Tab**（仅 JDBC）：展示接入模式、接入方式、JDBC 源、增量字段、最终抽取 SQL、路径。SQL 跨列换行。`incr` 同时展示当前分区注入后的 SQL，并说明 Airflow 按 `partition_key` 注入窗口。最近抽取取该 JDBC DAG 最近运行；无运行显示「未开始」，禁止写死状态。

**字段映射 Tab**（仅 JDBC）：只读展示源字段、源类型、输出字段名、输出类型。

**落地 Tab**：预滤该任务的落地就绪表，复用 5.8。CDC 展示原表就绪列，落地就绪取目录 done 状态。

**调度 Tab**：展示是否入湖、S3 源、调度频率、运行时间、`partition_key`。失败重跑按 DAG类型分行，表头为 DAG类型。下列该任务已登记 DAG，读 `GET /api/v1/dags?job_id=`，不拉 DagRun。列：DAG 主文为 `dag_id`，表级副文为 ODS 表名，CDC Schema 任务副文为 `{instance}`；类型 `run_kind`；状态为运行 / 已暂停。操作仅「打开 Airflow」，`ops_url` 由后端返回 DAG 级 Grid 外链；为空则不渲染。查看运行、补数、Clear 在 Airflow 完成。不提供「查看运行」，不提供触发补数，不提供编辑 DAG 代码。可改运行时间与各类型重跑，提交后由 Manager 更新已登记 DAG。频率创建后不可改。入湖 CDC 展示 `schema_load` / `binlog_load` / `ods_load`；入湖 S3 / API / JDBC 展示 `ods_load`。不入湖展示 `done_ready`。待标注 / 待审批或尚未发布时列表为空，空态「无已登记 DAG」。

**ODS（数仓）Tab**（仅 CDC，入湖任务）：对齐原 CDC 5.12，差异仅为加载走 Airflow、不出现 Dataphin。列表上方搜索源表名或 ODS 表名，旁注「匹配 N / 共 M 条配置」。主按钮「新建 ODS（数仓）」。列：源表、模式、目标库 `business_db`、主键、跟踪列、分区保留、启用、最近 evolve、更新、对应数仓表名 DAG、操作（编辑 / 删除）。空态「无 ODS（数仓）配置」并提供新建入口。同表同 mode 409。停用或移出源表前须先删除其数仓配置。

**S3 / JDBC / API Schema Tab**：只读展示后端库已注册列：字段名、类型、可空、注释。JDBC 列为输出字段。页内提供「仓内结构」入口，跳到该任务 ODS 表。

**分级分类 Tab**：只读展示表级与字段级 L1–L5；未完成时提供「去标注」。

**CDC 专有 Tab**：Connector / 表 / 接入队列 / Schema / 落地就绪对齐国内接入详情。CDC 是原控制台扩展，除下列变更外一一对齐原实现：

- S3 数据源可配置，原为控制台后端固化。
- Dataphin 任务切换为 Airflow。入湖调度 DAG 为 `{instance}.schema` → `{binlog表}` → 数仓表名（可多 mode）。
- 入湖调度可配置不创建，只保留就绪检测任务。
- 后端 CDC 就绪检测除变更任务状态外，还推送 S3 done。落地就绪用目录 done 文件状态表示；原就绪判定通过且推送成功后更新落地就绪。
- 增加任务名 `{instance}.{schema}`。
- 不出现 Dataphin Tab。ODS（数仓）在本详情独立 Tab，加载走 Airflow，不走 Dataphin。加载记录由调度运行替代。
- Schema Tab 只保留「源表清单」「变更历史」导航。
- **表 Tab** 对齐原 CDC。列表上方本地搜索：匹配源表名 / 表描述 / ODS 表名；300ms 防抖；先过滤已加载全量再分页；切任务重置，切 Tab / 轮询保留关键词。搜索变化清空已勾选源表。旁注「匹配 N / 共 M 张源表」。已启用时列：勾选、表、表描述、ODS（数仓）、接入、操作。表头全选仅作用于当前搜索结果中可初始化的源表。搜索栏下提供「对所选表触发初始化」，未勾选时禁用，勾选后显示数量。同一源表多 mode 展开为多行，勾选 / 源表 / 表描述 / 接入 / 操作列合并。ODS 列展示物理表名，副文 `business_db · mode`。操作：落地详情、触发初始化、移出。已在本轮 init 或接入队列中的表不可勾选、不可再触发初始化。移出时若仍有 ODS（数仓）配置则 409。
- **接入队列**：pending 可取消；running 不可取消。
- **Connector Tab**：instance 共享 Source 标记「实例共享」，本库详情不提供暂停 / 恢复 / 停止 / 重启 / 改配置。
- **日志 Tab**：`GET /api/v1/audit?target=`，不是服务进程日志。

CDC 入湖：该表该小时须业务 done 有效，且实例 Schema done 有效、schema_ingestion 完成、ODS（binlog）目标已核验。前端按后端返回的分段状态展示，不得在 Schema 未完成时把 ODS 标成功。

停用：输入任务标识确认。CDC 停用语义对齐国内（停 Connector、保留目录行）；S3 / JDBC / API 停用后暂停对应 DAG，不删 S3 历史对象、不 DROP ODS 表。仍有下游引用则 HTTP 409 `downstream_refs`。

启用：CDC 打开启用接入弹层，`POST /api/v1/jobs/{job_id}/enable`，body 含重新选择的 `tables` 与 `source_connector_mode`。S3 / JDBC / API 确认后恢复对应 DAG。待标注 / 待审批任务不可启用。

### 5.4 管理接入表弹层（仅 CDC）

从详情「管理接入表」进入。全屏弹层：标题 `管理接入表 · {instance}.{schema}`。列：勾选、表名、表描述。搜索 placeholder「表名或描述」。

- 已接入行勾选禁用，标绿「已接入」；排队中行勾选禁用，标「排队中」。曾移出可再勾入。
- 「手工表名（可选）」+「应用」：命中则勾选；已接入或排队中提示「N 表已接入或排队中」；不存在提示「应用失败：xxx表不存在」。
- 入湖任务展示「已选配置」：仅待添加表。列：表、表描述、模式、`business_db`、`partition_live_number`、`pk_columns`、`track_columns`、移除。模式默认 `di`，可选「无」。`hi`/`hf` 分区保留默认 720，`di`/`df` 默认 90，`cur`/`chain` 不填。`track_columns` 仅 `chain`。
- 不入湖不展示已选配置，不提交 `ods_tables`。
- 底栏「取消」「加入队列」。`PATCH /api/v1/instances/{name}/schemas/{schema}/tables`，body `{ add, remove, ods_tables }`。成功 Toast「已加入接入队列」。`include list` 不得为空。
- 移出表若仍有 ODS（数仓）配置则 409 `downstream_refs`。

#### 5.4.1 新建 / 编辑 ODS（数仓）

对齐原 CDC 5.12 新建弹层，不迁 Dataphin。

**新建**（全屏）：标题 `新建 ODS（数仓） · {instance}.{schema}`。选表仅已接入且未配齐全部 mode 的表；全部模式已配置则不可勾选。搜索「表名或描述」。支持手工填表 + 应用。已选配置按表设置模式、`business_db`、`partition_live_number`、`pk_columns`、`track_columns`。每表模式默认第一尚未配置模式。底栏「取消」「创建」。一次 `POST .../dwd-tables/batch`。成功「已创建 N 条 ODS（数仓）」，并登记对应数仓表名 DAG。

**编辑**：源表 + mode 禁用；可改 `pk_columns` / `track_columns` / `partition_live_number` / `enabled` / `business_db`。`business_db` 仍为后端 schema 列表下拉。

**删除**：须输入 `table.mode` 确认，Toast「已删除 ODS（数仓）」，同时下线对应 `cdc_ods_load`。

### 5.5 数据源 `/sources`

Tab：**MySQL 实例** / **JDBC 源** / **S3 源**。JDBC Tab 内再分 **实例** / **数据源**。

#### 5.5.1 MySQL 实例

对齐国内实例页，供 CDC 使用。

| 列 | 内容 |
| --- | --- |
| 实例 | `name` |
| 连接 | `db_user@db_host:db_port` |
| 库 | 已启用接入库数 |
| 表 | 已启用接入表数 |
| 更新 | `updated_at` |
| 操作 | 详情（跳接入任务滤该实例）、编辑、删除 |

新建/编辑：`name`、`db_host`、`db_port`、`db_user`、`db_password`。编辑密码留空=不改。密码不回显。删除须输入实例名；有已启用接入则 409。

#### 5.5.2 JDBC 实例与 JDBC 源

对齐 CDC：先有实例（引擎 + host + port），再挂数据源。同一 MySQL / StarRocks 实例可登记多个 JDBC 源，`database` / `user` / 权限可以不同。CDC 的 MySQL 实例与 JDBC 实例分开登记，即使 host 相同也不共用账号。

**实例列**

| 列 | 内容 |
| --- | --- |
| 实例 | `name` |
| 引擎 | MySQL / StarRocks |
| 连接 | `host:port` |
| 数据源 | 该实例下 JDBC 源数量 |
| 更新 | `updated_at` |
| 操作 | 编辑、删除 |

新建/编辑实例：`name`、`engine`、`host`、`port`。`name` 创建后不可改。删除前若仍有 JDBC 源则 409。

**数据源列**

| 列 | 内容 |
| --- | --- |
| 源 | `name` |
| 实例 | `instance` |
| 引擎 | 随实例 |
| 连接 | `user@host:port/database` |
| 任务 | 引用该源的接入任务数 |
| 更新 | `updated_at` |
| 操作 | 编辑、删除、连通性探测 |

新建/编辑源：`name`、`instance`、`database`、`user`、`password`。密码只写不读。`name` 全局唯一，创建后不可改。删除前若仍被启用任务引用则 409。

连通性探测：`POST /api/v1/jdbc-sources/{name}/probe`，成功 Toast「连接成功」，失败展示 `detail`。探测不回传密码。

#### 5.5.3 S3 源

供 CDC Landing、JDBC 落地、S3 / API 入湖与跨区传输使用。同一控制台可登记多个 bucket。S3 源不配置前缀。按 `region` 区分本区与跨区：`region` 等于当前部署区域对应 AWS Region 为本区，否则为跨区。

| 列 | 内容 |
| --- | --- |
| 源 | `name` |
| 位置 | `region` / `bucket` |
| 区域归属 | 本区 / 跨区 |
| 认证 | `iam_role` / `access_key` |
| 默认 Landing | 是 / 否。全局至多一个，且必须是本区源 |
| 任务 | 引用该源的接入任务数 |
| 更新 | `updated_at` |
| 操作 | 详情（跳接入任务滤该源）、编辑、删除、连通性探测 |

新建/编辑：

| 字段 | 规则 |
| --- | --- |
| `name` | 必填，创建后不可改 |
| `region` | 必填，如 `ap-southeast-1`。本区任务只能选本区源；跨区传输选指定区域源 |
| `bucket` | 必填。本区绑定本区 Bucket，跨区绑定指定区域 Bucket |
| `auth_mode` | `iam_role`（默认）或 `access_key` |
| `role_arn` | `iam_role` 时必填 |
| `access_key_id` / `secret_access_key` | `access_key` 时必填；编辑 secret 留空=不改；不回显 |
| `expected_bucket_owner` | 可选，AWS 账号 ID |
| `kms_key_arn` | 可选 |
| `is_default_landing` | 勾选后取消其它源的默认标记。跨区源不得设为默认 Landing |

删除须输入源名；仍被启用任务引用，或仍是默认 Landing 且存在启用 CDC 任务，则 409。

连通性探测：`POST /api/v1/s3-sources/{name}/probe`，Manager 对该 bucket 做只读 Head/List 探测。成功 Toast「连接成功」，失败展示 `detail`。探测不回传 secret。

### 5.6 控制台 `/console`

只展示**当前实时快照**。不要时间范围、不要实例筛选。提供刷新、新建接入。

- 数字行：**接入任务数**（按类型分列）；**上一分区业务 done**（有效 / 应完成）；**上一分区 ODS 成功**；**失败 DAG**。CDC 的上一分区即上一小时。
- **失败与告警**（左）：FAILED / PAUSED / STOPPED Connector（`source_init` 的 STOPPED 不计入）+ 上一分区 done 缺失或异常 + 最近失败 DagRun。列：对象、原因、详情。空态绿字「全部正常」。小时任务的 done 告警在整点后满 `DONE_ALERT_GRACE_MINUTES`（前端常量 **30 分钟**）才提示；日 / 月任务在分区窗口结束后满同一宽限才提示。
- **接入任务**（右）：列任务、类型、上一分区落地、ODS、详情。
- 底卡：上一分区接入汇总，行=任务，列=抽取（仅 JDBC）/ 业务 done / Schema done（仅 CDC）/ ODS。

无按日趋势接口时：**不要画假趋势**。

### 5.7 CDC Connector 列表与详情

仅服务 CDC。侧栏与页标题为「CDC Connector」。页面按国内 CDC 控制台 PRD §5.7 **原样保留，不做能力变更**。

列表骨架同接入任务。Tab：全部 / Source / Sink / Schema Sink，计数 `名称(count)`（随实例/库变，不受关键词与状态影响）。`source_init` 纳入 Source 计数。

筛选：关键词、实例、库（级联）、运行状态。**无**「期望≠实际」更多筛选。

`GET /api/v1/connectors?instance=&schema=&role=`。

| 列 | 内容 |
| --- | --- |
| Connector | 主文 name；副文 `#{role} · instance.schema`（schema_sink 为「全局复用 · 不阻断闸门」） |
| 平台 / 类型 | 实例 / role |
| 运行状态 | §7.1 |
| 对象存储数据落地 | 库级摘要；schema_sink 为「—」+ Tooltip 不阻断 |
| 创建 / 检查 | `created_at` / `checked_at`（分区时区） |
| 操作 | 详情 / 更多（暂停、恢复、停止、重启） |

30s 静默刷新；「更多」打开时暂停。标题旁手刷 `POST /status/connectors/refresh`。

**详情**：名称、role、实例、库；按实际态展示暂停/恢复/停止/重启。删除须输全名，并引导优先停用库。**所属库仍启用则 409 `downstream_refs`，弹窗提醒先停用库。** 状态卡：state、healthy、worker、tasks、error 可复制。配置 JSON 只读脱敏。高级「编辑配置」二次确认 PUT；secret 留空=不改，禁止提交 `***`。「打开接入详情」仅 role ≠ `schema_sink` 且有 `schema_name` 时展示。instance 共享 Source 在成员库详情中只读，运维动作到 Connector 列表对共享 Connector 本身执行。

### 5.8 落地就绪 `/readiness`

标题「落地就绪」。CDC 对齐原 CDC 控制台 5.8，并增加目录 done 状态。S3 / JDBC / API 仍按 done 观测。主按钮：CDC Tab 为「刷新状态」，其它就绪为「刷新观测」。

Tab：**CDC 表就绪** / **CDC Schema 就绪** / **其它就绪**。

查询拼 `from_hour` / `to_hour` 或 `from_partition` / `to_partition`。小时任务最长 168 小时；日任务最长 31 天；周任务最长 12 周；月任务最长 12 个月。

#### 5.8.1 CDC 表就绪

仅 CDC。筛选与列对齐原 CDC：开始–结束、实例 / 库 / 表、落地就绪是/否。列：表、⓪ Connector、① 消费三 Tag、② quiet window、**落地就绪**、**ODS（binlog）**、检查次数、详情。

落地就绪用目录 done 文件状态表示，状态取值同下表。原就绪判定通过后，Manager 推送该表该小时 S3 done；推送成功即更新落地就绪。未过原判定不得推送 done。

详情抽屉展开全部判定字段与 done 字段，禁止只给一个布尔。链同表 CDC 消费延迟与调度运行。

`GET /api/v1/status/readiness?...`。刷新走 `POST /api/v1/status/readiness/evaluate`，通过后推送 done。禁止 finalize。

#### 5.8.2 CDC Schema 就绪

仅 CDC。对齐原 CDC Schema 就绪，并增加落地就绪列。筛选：开始–结束、实例、落地就绪是/否。列：实例、⓪、①、② quiet、**Schema 就绪**、**落地就绪**、检查次数、详情。

原 Schema 就绪判定通过后推送 Schema 目录 done；推送成功即更新落地就绪。详情链 Schema Topic CDC 消费延迟。`GET /api/v1/status/schema-readiness?...`。

业务 done 不代替 Schema done；Schema done 不证明业务小时完整。两侧分开展示。

#### 5.8.3 其它就绪

S3 / JDBC / API。本 Tab 是 **S3 done 观测**。筛选：开始–结束、类型、任务 / 表、done 状态。小时任务用日期 + 小时；日 / 周任务用日期；月任务用年月。`waiting` 与 `missing` 以后端返回为准，超时阈值取 Manager `DONE_WAIT_TIMEOUT`，页面不本地推算。

汇总卡：**结束分区对象数**、**done 有效**、**ODS 成功**（来自 Airflow 运行事实）。

列：对象、`partition_key`、done 状态、revision、file_count、total_bytes、completed_at、ODS 运行、详情。

done 状态：

| 状态 | 含义 | 色 |
| --- | --- | --- |
| `valid` | 对象存在且字段校验通过 | 绿 |
| `waiting` | 分区窗口已结束，done 尚不存在，仍在 `DONE_WAIT_TIMEOUT` 内。属正常等待，不告警 | 蓝 |
| `missing` | 超过 `DONE_WAIT_TIMEOUT` 仍无 done。属超时缺失，进入告警 | 橙 |
| `invalid` | 格式错误、分区/时区不符、统计不符、不可读 | 橙 |
| `not_applicable` | 接入前无责任分区 | 灰 |
| `empty_valid` | done 有效且 `file_count=0` | 绿 |

`waiting` 与 `missing` 的差别只在是否超时：前者还在等发布方写 done，后者已判定超时失败。二者都表示 done 尚不存在，都不得展示为「空分区成功」。超时阈值取 Manager `DONE_WAIT_TIMEOUT`，页面不本地推算。控制台告警另受 `DONE_ALERT_GRACE_MINUTES` 约束，与就绪页状态判定分开。

无目录、无权限、缺 done **不得**展示为「空分区成功」。

详情抽屉展开全部观测字段：bucket、key、`partition_key`、timezone、revision、file_count、total_bytes、completed_at、etag、校验说明、对应 DagRun。链到同任务调度运行。禁止只给一个布尔。

`revision` 首次为 1，修订递增，不等于 Airflow try 次数。观测到 done 后对象增删或 ETag / revision 变化，状态为 `invalid`，对应 ODS 运行不得显示成功。刷新观测：`POST /status/done/refresh`，只读 done，不写 done。

### 5.9 CDC 消费延迟 `/offsets`

仅服务 CDC。侧栏与页标题为「CDC 消费延迟」。页面按国内 CDC 控制台 PRD §5.9 **原样保留，不做能力变更**。位点用于排障，不作为 ODS 放行条件。

Tab：**Kafka Offset** / **Schema Topic** / **Binlog 消费**（资源 `tab.offsets.kafka` / `tab.offsets.schema` / `tab.offsets.binlog`）。路由可带 `?tab=schema`。

筛选栏**最前**为 **开始–结束**（`PARTITION_TIMEZONE` 日期 + 小时，默认上一整点到当前整点）。

| Tab | 筛选 | 查询 | 采集 |
| --- | --- | --- | --- |
| Kafka Offset | 实例 + 库**必选**，表可选 | `GET /status/offsets?instance=&schema=&table?&from&to&limit` | `POST /status/offsets/collect` |
| Schema Topic | 仅实例**必选** | `GET /status/offsets?instance=&kind=schema_sink&from&to&limit` | 同上（全量采集含 schema_sink） |
| Binlog 消费 | 实例 + 库**必选**；**角色** `source` / `source_init` | `GET /status/binlog-offsets?...` | `POST /status/binlog-offsets/collect` |

`limit` 前端固定传 **2000**（后端默认 2000，上限 10000），公用分页走前端切片。位点时序历史保留 `OFFSET_HISTORY_RETENTION_DAYS`（默认 **30 天**），清理为天级作业。

Kafka 列：`topic`、`partition_id`、`group_id`、`group_state`、`committed_offset`、`low_watermark`、`high_watermark`、`lag`（>0 橙）、`collect_ts`。

Schema Topic 列：`src_instance`、`topic`（`cdc.{instance}`）、`partition_id`、`group_id`、`group_state`、`committed_offset` / `high_watermark`、`lag`、`collect_ts`。

空态边界：Kafka / Binlog 未选实例 / 库时，仅在真实空表状态显示「请选择实例和库后点击查询」；Schema Topic 未选实例时显示「请选择实例后点击查询（topic=cdc.{instance}）」；不在表格下额外显示示例脚注。

Binlog 列：`connector_name`、`connector_role`、`binlog_file`、`binlog_pos`、`ts_sec`、`snapshot_in_progress`、`master_file`、`master_pos`、`behind_bytes`（`source_init` 后端不返回）、`caught_up`、`collect_ts`。

### 5.10 调度运行 `/runs`

标题「调度运行」。展示本服务已登记 DAG 的 Airflow 运行，不是 Airflow 全集群浏览器。

**筛选**：开始–结束、接入类型、任务、DAG、运行状态（queued / running / success / failed）、类型。类型筛选项为 `done_ready` / `schema_load` / `binlog_load` / `ods_load`。

| 列 | 内容 |
| --- | --- |
| DAG | 主文 `dag_id`。表级任务副文为 ODS 表名。CDC Schema 任务是实例级任务，副文为 `{instance}` |
| 运行 | `run_id` |
| 责任分区 | `partition_key` → 分区时区窗口 |
| 类型 | `done_ready` / `schema_load` / `binlog_load` / `ods_load` |
| 状态 | 色 + 文案 |
| 开始 / 结束 | 分区时区 |
| 操作 | 详情、打开 Airflow（`ops_url` 由后端返回，前端禁止硬编码域名） |

DAG类型：

| `run_kind` | 覆盖范围 | DAG 命名 |
| --- | --- | --- |
| `done_ready` | 不入湖：读取 done 并回写落地就绪。JDBC 不入湖同时抽取并发布 done | CDC Schema：`{instance}.schema.ready`；CDC 表：`{binlog表}.binlog.ready`；S3 / API / JDBC：`{数仓表名}.ready` |
| `schema_load` | CDC 入湖 Schema：done 就绪后采集 | `{instance}.schema` |
| `binlog_load` | CDC 入湖表级：done 就绪后演进并加载 ODS（binlog） | `{binlog表}` |
| `ods_load` | 入湖加载。S3 / API：done 就绪后建模加载；JDBC：抽取、发布 done、就绪后建模加载；CDC 数仓：先 `run_ods_schema_evolve` 再 `run_dbt_ods_load`，一 mode 一条 | 数仓表名。CDC 数仓 DAG 依赖 `{instance}.schema` 与对应 `{binlog表}` |

**运行详情**：DagRun 状态、conf 中的 `partition_key`；CDC 同时展示 `hour` 与 `schema_hour`（可与业务小时不同）。Task 列表（task_id、状态、try、起止、日志外链）。失败 Task 展示错误摘要，并展示该 run 的 try 次数是否已用尽配置的失败重跑。不提供「按该分区补数」。失败重跑由 Airflow 按任务配置自动执行，控制台不提供手工 Clear。

前端不提供 Clear / Mark Success / 删除 DagRun。

### 5.11 Schema 模块

侧栏独立分组，三个列表页 + 列详情抽屉 + 源/仓对照 + 变更历史。

CDC 共同规则对齐国内：实例必选；库在清单 / 对照 / 历史必选；点查询才请求；库级 latest 默认 `include_columns=false`。

差异：

- 仓内结构查询 Databricks，不是 StarRocks。
- 不展示存量 STG Tab。
- 仓内结构 Tab：**CDC（Binlog）** / **CDC（ODS）** / **其它（ODS）**。CDC（Binlog）保留原 CDC 仓内 ODS（binlog），筛选实例、库必选，表可空，有重置 + 分页，点查询才过滤。CDC（ODS）保留原 CDC 控制台仓内 ODS（数仓）结构，只列 CDC 数仓表。其它（ODS）只列 S3 / JDBC / API 入湖仓表。
- CDC 数仓按 `src_table` + `mode` 对齐，表名 `ods_cdc_{schema}__{table}_{instance}_{mode}`。其它（ODS）列表用类型列区分 JDBC / S3 / API。
- 物理表名只读：由后端返回 `catalog.schema.table`，前端不拼 StarRocks 库名。catalog 与 schema 分段展示，例如 `starhub.ods.ods_cdc_...`。
- CDC Schema 元数据仍引用 `cdc_schema_history` + `cdc_schema_latest`。S3 / JDBC / API 的 Schema 写入后端库 `job_schema_latest` / `job_schema_history`，页面不暴露 Manager 就绪字段。

CDC 源表结构、对照、CDC 变更历史的列与交互对齐国内 CDC Schema 模块，去掉 STG / Dataphin / 就绪任务列。CDC 源表结构列：表、表描述、接入、Schema 快照、主键、最近 DDL。未接入表的「对照仓内」置灰。源 / 仓对照列：源字段名、源类型、注释、CDC（Binlog）类型、CDC（ODS）类型；可展开技术列。CDC 变更历史源变更列：时间、表、DDL、演进、注释同步、note、binlog；仓内演进按 CDC（Binlog）/ CDC（ODS）分层，不出现存量 STG。选中未接入表时仓内演进置灰。CDC 源表结构、CDC 变更历史、CDC Connector 模板仅 CDC 使用。

#### 5.11.1 S3 / JDBC / API Schema 注册与自动建模

提交接入时，Manager 把列定义写入后端库，不依赖前端再次解析。

| 类型 | 注册来源 |
| --- | --- |
| S3 | 解析 Parquet 得到的列 |
| API | 解析或手工登记的列 |
| JDBC | 输出字段映射后的列 |

`job_schema_latest` 保存当前列、版本、注册时间。列集合变化时写入 `job_schema_history`。详情 Schema Tab 读 latest。

入湖任务审批通过后，Airflow `ods_load` 读取已注册 Schema：

1. 目标表不存在：按注册列、分区列自动建 Databricks 表。`pk_columns` 非空时写入主键约束；为空则建无主键表。
2. 目标表已存在且仅新增列：自动加列。
3. 删列、改类型、改主键：失败并告警，不静默改表。S3 / JDBC / API 从有主键改为空、或从空改为有主键，同样视为改主键。

不入湖任务只注册 Schema，不建仓表。仓内结构三个 Tab 的「建模」列均为已建模 / 未建模。不入湖为「—」。

**仓内结构 · CDC（ODS）Tab**

对齐原 CDC 控制台仓内 ODS（数仓），不要改列与筛选。目录来自 CDC 数仓配置，一行 = 源表 + mode，与物理表按 `src_table` + `table_mode` 对齐。

筛选：实例、库必选；表可空；可再筛 `table_mode`。有重置 + 分页。点查询才过滤。

| 列 | 内容 |
| --- | --- |
| 源表 | `src_table`；副文表描述 |
| 模式 | `table_mode` |
| 仓内表 | `catalog.schema.table`，物理表名 `ods_cdc_{schema}__{table}_{instance}_{mode}` |
| 建模 | 已建模 / 未建模 |
| 启用 | `enabled` |
| 操作 | 「列详情」始终可点。「对照源表」「演进历史」仅已建模可点；未建模置灰，提示「ODS（数仓）尚未建模」。「打开配置」进入该 CDC 接入详情的 ODS（数仓）Tab |

**仓内结构 · CDC（Binlog）Tab**

筛选与列对齐原 CDC 仓内 ODS（binlog），「存在」改为「建模」。筛选：实例、库必选；表可空。有重置 + 分页。点查询才过滤。未选实例或库时提示「请选择实例和库后点击查询」。

| 列 | 内容 |
| --- | --- |
| 源表 | `src_table` |
| 仓内表 | `catalog.schema.table` |
| 建模 | 已建模 / 未建模 |
| ODS 登记 | 已建模为 1，未建模为 0 |
| 操作 | 列详情；已建模可对照源表、演进历史 |

**仓内结构 · 其它（ODS）Tab**

筛选：类型（全部 / JDBC / S3 / API）、任务。改类型只刷新任务下拉，点查询才过滤列表。有重置。

| 列 | 内容 |
| --- | --- |
| 任务 | 任务名 |
| 类型 | JDBC / S3 / API |
| 仓内表 | `catalog.schema.table` |
| 建模 | 已建模 / 未建模 |
| 主键 | `pk_columns` |
| 分区保留 | `partition_live_number` |
| 操作 | 列详情 |

CDC 列详情展示仓内列。S3 / JDBC / API 列详情对照已注册 Schema 与仓内实际列：字段名、注册类型、仓内类型、可空、注释。未建模时仓内类型为「—」。

### 5.12 分级分类标注 `/classify`

标题「分级分类标注」。列出未完成表级或字段级 L1–L5 标注的任务。数据治理角色可标注；其他角色只读。页头预留「自动标注」按钮，一期置灰，不发起请求。

筛选：任务、类型、状态（待标注 / 部分标注）。

| 列 | 内容 |
| --- | --- |
| 任务 | 任务名、类型 |
| 对象 | 表名。CDC 一任务可多表，一行一表 |
| 表分级 | 未标注 / L1–L5 |
| 字段进度 | 已标注字段数 / 总字段数 |
| 接入状态 | 待标注 / 待审批 |
| 操作 | 标注 |

**标注详情 `/classify/:taskId`**

- 表分级：必选 L1–L5。
- 字段表：字段名、类型、分级（L1–L5，必填）。
- 主按钮「提交标注」。全部表与字段完成後，任务进入待审批，并生成接入审批单。
- 允许保存草稿。
- 预留「自动标注」按钮，与提交并列，一期置灰。后续启用后调用 AI 自动标注接口，回填表级与字段级建议分级，仍须人工确认后提交。

级别含义只读展示：L1 公开、L2 内部、L3 敏感、L4 重要、L5 核心。不在本页改接入配置。

### 5.13 CDC Connector 模板 `/templates`

对齐国内。系统模板角色扩展为海外 Sink：`source` / `source_instance` / `source_init` / `sink` / `schema_sink`。`sink` 渲染 `kafka2s3`，业务 `format.class` 为 Parquet。自定义模板不参与新建接入。secret 只允许 `${placeholder}`。

### 5.14 告警 `/alerts`

对齐国内告警列表：级别、投递状态、时间、标题、对象、详情。一期告警来源：Connector 失败、done 超时缺失、done 校验失败、Airflow DAG 失败、JDBC 抽取失败。前端不提供手工补发通道配置页。

### 5.15 审计 `/audit`

对齐国内。筛选最前为开始–结束（分区时区）。列：时间、操作人、action、target、detail。

### 5.16 湖仓引擎 `/sql-engine`

仅 admin。配置 Parquet Schema 解析所用湖仓引擎。

| 字段 | 规则 |
| --- | --- |
| 引擎类型 | 一期固定 `databricks_warehouse` |
| Workspace URL | 必填 |
| Warehouse ID | 必填 |
| Token | 只写不读；编辑留空=不改 |

主按钮「保存」「探测」。探测：`POST /api/v1/sql-engine/probe`。未配置时，S3 / API 的 Schema 解析返回 503，页顶 Alert「湖仓引擎未配置」。前端不提供 SQL 查询台。

### 5.17 健康 `/health`

`GET /health` → `{ status, timezone, region, env }`。页面信息卡：status、region、env、timezone、Connector status 循环。Airflow / S3 / Databricks 连通卡仅当响应含对应字段时展示；字段缺失则不渲染该卡，禁止前端写死 ok。不展示约定长文。

### 5.18 操作审批、角色与权限

对齐国内：危险写操作可配置审批；普通用户默认可见 + 需审批；admin 不可配置。审批通过后系统立即执行原操作。HTTP 202 `approval_required` 时前端提示已提交审批。

**接入审批**：分级分类全部完成后自动生成，类型为「接入发布」。通过后才创建 Connector / 登记 DAG / 将任务置为启用。驳回后任务回到待标注，保留已填分级。

角色增加 **数据治理**（`data_governance`）：可完成分级分类标注，默认不可发布接入。

---

## 6. 全局交互

**通知**：轮询告警，不健康数红点。

**危险确认**

| 操作 | 规则 |
| --- | --- |
| 暂停 Connector | 停 binlog / 落盘 |
| 恢复 / 重启 | 轻确认 |
| 停止 | 停 Connector，之后可再恢复 |
| 停用接入 | 输入任务标识；有下游引用则失败弹窗 |
| 删除数据源 | 有启用任务则 409；否则输入名确认 |
| 移出 CDC 表 | 有 ODS 配置则失败弹窗 |
| 删除 Connector | 所属库仍启用则失败弹窗；否则输入全名 |
| 触发 CDC 初始化 | 表 Tab 行内或勾选后入接入队列；详情右上角不提供该按钮 |
| 立即抽取 | 仅 JDBC；弹层必选责任分区（随任务频率：小时 / 日 / 周 / 月）；二次确认。只触发抽取 DAG，不写 done |
| 刷新观测 / 采集 offset | 轻确认 |
| 配置 PUT | 禁止 `***` |
| 更新系统模板 | 二次确认：只影响此后新建接入 |

写操作 loading、防重复。普通失败 Toast 展示 `detail`。**409 `detail.code=downstream_refs`**：失败弹窗展示 `message` + `refs`。

空态：Skeleton → 无数据 + 引导；筛选无结果给重置；502/503 Alert 常驻。

时间：绝对时间按 `PARTITION_TIMEZONE` 展示 `YYYY-MM-DD HH:mm:ss`，不补 `UTC` 后缀。`hour=2026121409` → 配置时区下 `2026-12-14 09:00–10:00`。日 / 周分区 `20261214`、月分区 `202612` 同样按配置时区窗口展示。周分区键为当周周一。Airflow 按配置的运行时间触发，处理 `[start, end)`，对应分区窗口结束后再等 done。

---

## 7. 状态机

### 7.1 运行状态

CDC Connector 实际态优先，对齐国内：

```
无 status                      → 未知（灰）
FAILED 或 healthy=false        → 失败（橙）
desired=PAUSED 且未失败        → 已暂停（橙）
desired=STOPPED                → 已停止（橙）
healthy 且 RUNNING             → 运行中（绿）
其它 state                     → 原文案（蓝）
```

JDBC 列表运行状态：最近抽取 DagRun `running` 或最近一次 `success` → 运行中；`failed` → 失败；无 run → 等待调度。详情抽取 Tab 可展示「抽取中」。抽取失败优先于入湖失败。

待标注 → 待标注（蓝）。待审批 → 待审批（蓝）。

S3 / API：无采集运行时，启用=已登记（绿），停用=已停用（橙）。

### 7.2 落地

```
not_applicable → 无责任分区（灰）
waiting        → 等待 done（蓝）
valid          → done 有效（绿）
empty_valid    → 空分区完成（绿）
missing        → 超时缺失（橙）
invalid        → 校验失败（橙）
```

ODS 运行独立列：未开始 / 运行中 / 成功 / 失败。done 有效且 ODS 成功才在概览显示该分区完成。CDC 还须 Schema done 有效且目标已核验。前端不得在 done 缺失或 Schema 未完成时把 ODS 标成功。

### 7.3 接入任务

```
classify 未完成 → 待标注
classify 完成且审批未过 → 待审批
enabled=0 → 已停用
CDC：effective Source + Sink 聚合，规则同国内接入列表
JDBC：抽取失败优先于入湖失败
S3 / API：以最近分区 done + ODS 运行展示，不虚构 Connector 状态
```

---

## 8. 接口

前端只调 `star-hub-manager`。下列为一期契约；路径风格对齐 CDC `/api/v1`。

| 用途 | 方法 | 路径 |
| --- | --- | --- |
| 登录 | POST | `/api/v1/auth/login` |
| SSO 回调 | POST | `/api/v1/auth/erp/current-user` |
| 当前用户 | GET | `/api/v1/auth/me` |
| 退出 | POST | `/api/v1/auth/logout` |
| 当前权限 | GET | `/api/v1/permissions/me` |
| 用户 / 角色 / 权限目录 | GET/PUT | `/api/v1/users`、`/api/v1/roles`、`/api/v1/permissions`（对齐国内角色与权限页） |
| 接入任务 | GET/POST | `/api/v1/jobs` |
| 接入任务 | GET/PUT | `/api/v1/jobs/{job_id}` |
| 停用 | POST | `/api/v1/jobs/{job_id}/disable` |
| 启用 | POST | `/api/v1/jobs/{job_id}/enable`（CDC body：`tables`、`source_connector_mode`、`ods_targets`） |
| CDC 增删表 | PATCH | `/api/v1/jobs/{job_id}/tables` |
| CDC 初始化 | POST | `/api/v1/jobs/{job_id}/snapshot` |
| 接入队列 | GET | `/api/v1/jobs/{job_id}/onboard-tasks` |
| 取消队列 | POST | `/api/v1/jobs/{job_id}/onboard-tasks/{id}/cancel` |
| JDBC 立即抽取 | POST | `/api/v1/jobs/{job_id}/extract`（body：`partition_key`） |
| JDBC 解析 Schema | POST | `/api/v1/jdbc-sources/{name}/describe`（表单：`schema`+`table`+可选 `columns`+`where`，返回列与 `primary_keys`；SQL：`sql`，先替换窗口宏再按 `WHERE 1=0` 执行） |
| 湖仓表 | PUT | `/api/v1/jobs/{job_id}/ods-target`（S3 / JDBC / API 入湖：`pk_columns`、`partition_live_number`） |
| JDBC 语法校验 | POST | `/api/v1/jdbc-sources/{name}/validate`（表单：`schema`+`table`+`where`；SQL：`sql`） |
| JDBC 表清单 | GET | `/api/v1/jdbc-sources/{name}/tables?schema=` |
| 路径解析 | POST | `/api/v1/s3-sources/{name}/parse-path`（`path` 可含分区目录；返回源类型、维度、`load_mode`、建议频率） |
| Parquet Schema | POST | `/api/v1/s3-sources/{name}/parquet-schema`（`path`；经湖仓引擎解析） |
| 湖仓引擎 | GET/PUT | `/api/v1/sql-engine` |
| 湖仓引擎探测 | POST | `/api/v1/sql-engine/probe` |
| 标注任务 | GET | `/api/v1/classify/tasks` |
| 标注详情 | GET/PUT | `/api/v1/classify/tasks/{task_id}` |
| 提交标注 | POST | `/api/v1/classify/tasks/{task_id}/submit` |
| 自动标注 | POST | `/api/v1/classify/tasks/{task_id}/auto`（预留；一期不实现，前端按钮置灰不调用） |
| MySQL 实例 | GET/POST | `/api/v1/instances` |
| MySQL 实例 | GET/PUT/DELETE | `/api/v1/instances/{name}` |
| JDBC 实例 | GET/POST | `/api/v1/jdbc-instances` |
| JDBC 实例 | GET/PUT/DELETE | `/api/v1/jdbc-instances/{name}` |
| JDBC 源 | GET/POST | `/api/v1/jdbc-sources` |
| JDBC 源 | GET/PUT/DELETE | `/api/v1/jdbc-sources/{name}` |
| JDBC 探测 | POST | `/api/v1/jdbc-sources/{name}/probe` |
| 更新调度 | PUT | `/api/v1/jobs/{job_id}/schedule`（`run_at`、`retries_by_kind`；频率创建后不可改） |
| 管理接入表 | PATCH | `/api/v1/instances/{name}/schemas/{schema}/tables`（`add` / `remove` / `ods_tables`） |
| ODS（数仓） | GET | `/api/v1/instances/{name}/schemas/{schema}/dwd-tables` |
| ODS（数仓） | POST | `/api/v1/instances/{name}/schemas/{schema}/dwd-tables/batch` |
| ODS（数仓） | PUT/DELETE | `/api/v1/instances/{name}/schemas/{schema}/dwd-tables/{table}/{mode}` |
| 仓 catalog | GET | `/api/v1/schema/warehouse/catalog`（固化 `catalog` 与 CDC binlog `schema`） |
| 仓 schema 列表 | GET | `/api/v1/schema/warehouse/schemas`（CDC 数仓 `business_db` 与 S3 / JDBC / API schema 共用；第一项默认） |
| S3 源 | GET/POST | `/api/v1/s3-sources` |
| S3 源 | GET/PUT/DELETE | `/api/v1/s3-sources/{name}` |
| S3 探测 | POST | `/api/v1/s3-sources/{name}/probe` |
| Connector | GET | `/api/v1/connectors`、`/{name}` |
| 配置 | PUT | `/api/v1/connectors/{name}/config` |
| 启停 | POST | `/api/v1/connectors/{name}/pause\|resume\|stop\|restart` |
| 删除 Connector | DELETE | `/api/v1/connectors/{name}` |
| 模板 | GET/POST | `/api/v1/templates` |
| 模板 | GET/PUT/DELETE | `/api/v1/templates/{name}` |
| 目录快照 | GET | `/api/v1/status/inventory` |
| Connector 状态 | GET/POST | `/api/v1/status/connectors`、`/connectors/refresh` |
| CDC 表就绪 | GET/POST | `/api/v1/status/readiness`、`/status/readiness/evaluate` |
| CDC Schema 就绪 | GET/POST | `/api/v1/status/schema-readiness`、`/status/schema-readiness/evaluate` |
| 其它就绪 done 观测 | GET/POST | `/api/v1/status/done`、`/status/done/refresh` |
| Offset | GET/POST | `/api/v1/status/offsets`、`/offsets/collect` |
| Binlog Offset | GET/POST | `/api/v1/status/binlog-offsets`、`/binlog-offsets/collect` |
| 控制台汇总 | GET | `/api/v1/status/console-summary` |
| DAG 列表 | GET | `/api/v1/dags?job_id=` |
| 运行列表 | GET | `/api/v1/runs` |
| 运行详情 | GET | `/api/v1/runs/{dag_id}/{run_id}` |
| 源库清单 | GET | `/api/v1/schema/mysql/databases?instance=` |
| 源 Schema | GET | `/api/v1/schema/mysql/latest`、`/mysql/history` |
| 仓 Schema | GET | `/api/v1/schema/warehouse/ods/latest`、`/history` |
| 任务 Schema | GET | `/api/v1/jobs/{job_id}/schema`（S3 / JDBC / API 已注册 latest） |
| 任务 Schema 历史 | GET | `/api/v1/jobs/{job_id}/schema/history` |
| ODS 仓 Schema | GET | `/api/v1/schema/warehouse/jobs?ingest_type=&job_id=`。`ingest_type` 为 `cdc` / `jdbc` / `s3` / `api`，含 CDC 数仓表 |
| 告警 | GET | `/api/v1/alerts` |
| 审批 | GET | `/api/v1/approvals` |
| 审批通过 / 驳回 | POST | `/api/v1/approvals/{id}/approve`、`/reject` |
| 审计 | GET | `/api/v1/audit` |
| 探活 | GET | `/health` |

前端**不调用**：Connect REST、Airflow REST、S3、Databricks、国内 `/status/readiness`、`/finalize`、`/load-records`、`/dataphin/*`。

`GET /status/done` 查询参数：`from_partition` / `to_partition` / `kind=data|schema` / `job_id` / `instance` / `schema` / `table` / `status`。CDC 的 partition 即小时键。返回观测行，字段至少包含 §5.8 列与详情字段。`POST /status/done/refresh` 只重新读取 S3 并校验，不写 done。

| HTTP | UI |
| --- | --- |
| 400 | 表单 / `detail` |
| 401 | 清 token 跳登录 |
| 403 | 无权限页 `/403` 或提示 |
| 404 | 资源不存在 |
| 409 | already exists / `downstream_refs` |
| 202 | `approval_required`，提示已提交审批 |
| 500 | 服务异常 |
| 502 | 上游不可达（Connect / 源库 / S3 / Airflow / Databricks），文案区分对象 |
| 503 | 依赖未配置，页顶常驻 Alert |
| 504 | 超时，提示重试 |

---

## 9. 验收

| 场景 | 预期 |
| --- | --- |
| 新建接入 | CDC / S3 / JDBC / API 均可提交；CDC 走选表；入湖时 ODS 目标必填；S3 / API 不出现 Connector |
| CDC S3 源 | CDC 新建须选择已登记 S3 源；默认本区 Landing |
| 不入湖 | 四类均创建 `done_ready`，不创建入湖 DAG |
| 任务名 | S3 / JDBC / API 无任务名输入，提交后任务名等于数仓 ODS 表名；CDC 任务名为 `{instance}.{schema}` |
| Airflow 命名 | DAG id 符合 §5.2.8；调度运行列表副文展示新 DAG id |
| done 就绪 | 不入湖由就绪 DAG 完成。入湖由合并 DAG 内的 done 检测与落地就绪任务完成。CDC 原就绪判定通过后推送 done，推送成功更新落地就绪 |
| 分类型重跑 | 同一接入的频率与运行时间一致；各 `run_kind` 的重跑次数与间隔可不同 |
| CDC 数仓 | 入湖 CDC 可为一表配置多个 mode；每个 mode 一条数仓表名 DAG；binlog 加载为 `{binlog表}` |
| 管理接入表 | 已接入 / 排队中不可再勾；可手工应用表名；入湖时待添加表可配 ODS（数仓）；提交加入队列 |
| 新建 ODS（数仓） | 可一次多表创建；已配置模式不可再选；编辑 / 删除对齐原 CDC；无 Dataphin 就绪列 |
| S3 区域 | 本区任务只能选本区 Bucket；跨区传输只能选指定区域 Bucket；默认 Landing 必须是本区源 |
| S3 解耦 | 接入路径必须匹配 CDC / JDBC / API / Crawler 规范；解析后自动填 ODS 表、频率、Schema |
| JDBC 两模式 | 表单字段默认全选；WHERE / SQL 未通过语法校验不得进入映射；函数列未填输出字段名不得提交 |
| JDBC 增量 | `incr` 表单展示最终 SQL，含增量字段时间窗口宏；Airflow 按 `partition_key` 注入 `window_start` / `window_end`；SQL 模式 `incr` 须含增量字段与这两个宏；解析前先替换宏 |
| JDBC ODS 名 | `ods_jdbc_{src_schema}__{src_table}_{src_instance}_{mod}`。`incr` 为 hi/di/wi/mi，`full` 为 hf/df/wf/mf。表名只读 |
| 湖仓表 | S3 / JDBC / API 入湖须填 `partition_live_number`；`pk_columns` 可空；JDBC 表单自动填源表主键且可改可清空；不入湖不出现这两项 |
| 入湖 catalog / schema | catalog 只读固化；CDC binlog schema 只读固化；CDC 数仓与 S3 / JDBC / API schema 为后端列表下拉 |
| Schema 注册 | S3 / JDBC / API 提交后详情 Schema Tab 展示后端已注册列；JDBC 为输出字段 |
| 自动建模 | 入湖 `ods_load` 按已注册 Schema 建表或加列；仓内结构其它（ODS）Tab 可查看建模状态与列 |
| 仓内结构 | Tab 为 CDC（Binlog）/ CDC（ODS）/ 其它（ODS）。CDC（Binlog）与 CDC（ODS）的实例、库必选，点查询才过滤；建模列为已建模 / 未建模 |
| 落地就绪 Tab | 标签为 CDC 表就绪 / CDC Schema 就绪 / 其它就绪 |
| 调度任务名 | 调度 Tab 与调度运行列表主文为 `dag_id`。表级副文为 ODS 表名。CDC Schema 任务为实例级，副文为 `{instance}` |
| 调度 Tab | 只展示已登记 DAG，不展示 DagRun。操作仅打开 Airflow。查看运行与补数在 Airflow 完成 |
| API Schema | 未解析路径不得提交；数据集只读且只能由路径解析；未登记至少 1 列 Schema 不得提交 |
| 路径 | JDBC / API / Crawler 路径含 `incr|full`；S3 / API 可填分区路径并按样例自动选择频率；解析后接入方式独立展示；`partition_key` 随调度频率变化 |
| 周调度 | 可选 weekly，须配置星期与时刻；周 `partition_key` 为当周周一 `yyyyMMdd` |
| 运行时间 | 各频率须配置运行时间点 |
| 分级分类 | 提交后进入标注；可延后；未完成表或字段出现在标注任务列表；治理角色可提交标注；「自动标注」按钮可见但置灰 |
| 接入审批 | 标注完成后生成接入审批；通过前不创建 Connector、不登记 DAG |
| 湖仓引擎 | 未配置湖仓引擎时 Parquet Schema 解析失败并提示 |
| JDBC 多账号 | 同一 JDBC 实例可建两个不同 user 的源，探测与接入互不影响 |
| S3 源登记 | 数据源可新建 / 编辑 / 探测 / 删除 S3 源；四类接入只能选择已登记源，不能手填 bucket |
| 调度重跑 | 四类接入的频率与运行时间作用于全部 Airflow DAG；失败重跑按 DAG类型配置；失败 run 详情可见 try 与该类型配置次数 |
| 列表双状态 | 运行状态与上一分区落地分列；CDC Schema Sink 失败不把运行打成失败 |
| CDC 启用 | 已停用库启用须重新选表；实例与库名锁定 |
| 落地就绪 | CDC 表就绪 / Schema 就绪保留原 Signal 列，落地就绪显示目录 done 状态；其它就绪缺 done 显示等待或缺失，不显示空分区成功 |
| CDC 入湖 | Schema done 缺失或未核验时，ODS 不得显示成功 |
| 调度运行 | 类型筛选项为 `done_ready` / `schema_load` / `binlog_load` / `ods_load`；列表表头为 DAG；能看到 `partition_key`、CDC `hour` / `schema_hour`、状态、Airflow 外链。调度 Tab 不提供查看运行与触发补数，运行详情不提供触发补数 |
| CDC 表初始化 | 详情右上角无「触发初始化」；表 Tab 可勾选源表后批量触发，行内仍可单表触发；列表「更多」的触发初始化须确认后入队；队列中的表不可再触发 |
| 接入排版 | S3 / JDBC / API 新建按数据源、数据集、调度分段；JDBC 步骤 1 另有基础信息。不入湖在调度配置；三列对齐，接入路径与抽取 SQL 跨列 |
| 接入筛选 | 选定类型后数据源下拉只保留对应源；换类型清空不匹配的数据源 |
| CDC 菜单 | 侧栏顺序为数据源、接入任务，CDC 消费延迟、落地就绪，CDC 变更历史、仓内结构；湖仓引擎与 CDC Connector 模板在菜单尾部 |
| done 状态 | `waiting` 为未超时等待；`missing` 为超时仍无 done |
| JDBC 抽取 | 立即抽取必须选择责任分区 |
| 密钥 | 任何详情 / 编辑不回显密码或 secret 明文 |
| 权限 | 无菜单权限进 `/403`；写操作按资源显隐；需审批时走审批流 |
| 时区 | 筛选、列、详情均按 `PARTITION_TIMEZONE`；不出现手填 `partition_key` |
| 不做项 | 无 Dataphin、无 OSS、无 StarRocks 仓、无 finalize、无 DWS/ADS 菜单、无爬虫 IDE |
| 控制台 | 无假趋势；小时任务整点后 30 分钟内不误报上一分区 done 缺失 |

---

## 10. 权限资源（一期）

资源键稳定，不随文案改名。

| 键 | 类型 | 说明 |
| --- | --- | --- |
| `module.ingest` | module | 接入 |
| `menu.console` | menu | 控制台 |
| `menu.jobs` | menu | 接入任务 |
| `menu.job.detail` | menu | 接入详情 |
| `menu.sources` | menu | 数据源 |
| `module.runtime` | module | 运行 |
| `menu.connectors` | menu | CDC Connector |
| `menu.connector.detail` | menu | CDC Connector 详情 |
| `menu.readiness` | menu | 落地就绪 |
| `menu.offsets` | menu | CDC 消费延迟 |
| `menu.runs` | menu | 调度运行 |
| `menu.run.detail` | menu | 运行详情 |
| `menu.alerts` | menu | 告警通知 |
| `module.schema` | module | Schema |
| `menu.schema.mysql` | menu | CDC 源表结构 |
| `menu.schema.warehouse` | menu | 仓内结构 |
| `menu.schema.history` | menu | CDC 变更历史 |
| `module.govern` | module | 治理 |
| `menu.classify` | menu | 分级分类标注 |
| `menu.classify.detail` | menu | 标注详情 |
| `module.system` | module | 系统 |
| `menu.approvals` | menu | 操作审批 |
| `menu.role_access` | menu | 角色与权限 |
| `menu.sql_engine` | menu | 湖仓引擎 |
| `menu.templates` | menu | CDC Connector 模板 |
| `menu.template.detail` | menu | 模板详情 |
| `menu.audit` | menu | 审计日志 |
| `menu.health` | menu | 服务健康 |
| `tab.readiness.data` | tab | 业务目录 |
| `tab.readiness.schema` | tab | Schema 目录 |
| `tab.sources.mysql` | tab | MySQL 实例 |
| `tab.sources.jdbc` | tab | JDBC 源 |
| `tab.sources.jdbc.instance` | tab | JDBC 实例 |
| `tab.sources.jdbc.source` | tab | JDBC 数据源 |
| `tab.sources.s3` | tab | S3 源 |
| `tab.offsets.kafka` | tab | Kafka Offset |
| `tab.offsets.schema` | tab | Schema Topic |
| `tab.offsets.binlog` | tab | Binlog 消费 |

写动作 `action.*` 默认需审批，与设计文档 §11、后端资源目录保持一致。只读 `action.*.query` 只控制可见，不走审批。
