# 数据集成前端产品需求文档

| 项       | 内容                                                                                                                                                                                                                                                   |
| ------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 产品      | 数据集成（海外数据接入运营台）                                                                                                                                                                                                                               |
| 前端      | `star-hub-front`                                                                                                                                                                                                                                     |
| 后端      | `star-hub-manager` `/api/v1/*`；成功体即 JSON；失败 `{ "detail" }`（字符串或 `downstream_refs` 对象）                                                                                                                                                                |
| 视觉与交互参照 | `cdc-manager-front`：框架、密度、列表骨架、全屏新建弹层、详情分区、双状态分列                                                                                                                                                                                                     |
| 方案依据    | 《MySQL CDC 海外 S3 Airflow dbt Databricks 实现方案》；《海外数据平台建设-执行计划书（一期）》                                                                                                                                                                                   |
| 时区      | `PARTITION_TIMEZONE`**（IANA）**。取当前所选数据中心 Manager 的 `/health.timezone`。CDC 业务小时 / S3 `hr=` / Sink `timezone` 与此相同。湖仓同步 / 二三方采集的 `partition_key` 也按此时区从调度窗口生成。控制面 DATETIME 存 UTC；**API 绝对时间出参按** `PARTITION_TIMEZONE` **转换**（ISO8601 带偏移量），前端按该时区展示与筛选 |
| 区域      | 一套 `star-hub-front` 配置多个数据中心（region）的 `star-hub-manager`。各数据中心 Manager **独立部署、独立配置**。用户通过顶栏用户角标切换数据中心；切换后全部请求打到该数据中心 Manager。控制台不跨区调度、不跨区接管                                                                                                          |
| 交付      | 一期页面、弹层、全局能力同迭代上线；DWS / ADS、跨境调度、RootData 业务入口不在本期。CDC ODS（数仓）多模式进入本期                                                                                                                                                                                |
| 版本      | v2.42（2026-12-26，调度配置与时间控件）                                                                                                                                                                                                               |
| 配套设计    | 同目录 [`前端设计.md`](./前端设计.md)                                                                                                                                                                                                                           |
| 高保真稿    | 用浏览器打开同目录 [`前端PRD.html`](./前端PRD.html)（交互式 HTML）                                                                                                                                                                                                     |

CDC 集成是原 CDC 控制台功能的扩展。除本文列出的变更外，筛选、Tab、列、详情、操作与就绪判定一一对齐原实现。海外加载闸门是 **S3 同目录** `done.json`。

---

## 变更记录

| 版本 | 日期 | 汇总 |
| --- | --- | --- |
| v2.42 | 2026-12-26 | 运行时间改为时间控件。湖仓同步新建调度配置不展示任务名与 `partition_key`，频率与运行时间同一行。 |
| v2.41 | 2026-12-26 | 审核修订：原型与 PRD 对齐；变更记录收敛。 |
| v2.33–v2.40 | 2026-12-26 | 控制台收成接入任务卡与上一周期统计；Tab 为接入数据量、上一小时 CDC 任务状态。新增只读加载记录，CDC 层为 Binlog / ODS，分区列展示 `partition_key`，无说明列。CDC 消费延迟 Table Topic 增加 `state`。 |
| v2.22–v2.32 | 2026-12-26 | 接入类型收口为 CDC 同步 / 湖仓同步 / 二三方采集。一套前端切换多数据中心。本区唯一 S3，新建不展示 S3 源。全部入湖。一期不做数据标注。入湖 catalog / schema 后端固化。概览只保留一行状态卡。落地属性展示存储 Bucket 与存储路径。 |
| v2.9–v2.21 | 2026-12 | 任务名自动生成。DAG 为 `{instance}.schema` / binlog 表名 / 数仓表名。路径含 `incr` / `full`。仓内结构 Tab 为 CDC（Binlog）/ CDC（ODS）/ 其它（ODS）。调度 Tab 只列已登记 DAG。湖仓引擎更名。湖仓同步 `incr` 按窗口注入。 |
| v1.1–v2.8 | 2026-12 | 一期基线：CDC 扩展、湖仓同步三步、二三方采集接口入湖、S3 done 闸门、接入审批、CDC ODS（数仓）多模式、只读密钥。 |

已失效、不再保留的过程口径：原 S3 解耦接入、不入湖与 `done_ready`、分级分类 / 自动标注、CDC 表单选择 S3 源、`business_db` 下拉、Kafka Offset 旧 Tab 名、概览 Schema Sink 卡与业务 done 卡、解析引擎旧名。

---

## 1. 目标与边界

### 1.1 目标

把海外一期接入做成与 CDC 控制台同级的运营台。一套前端覆盖多个数据中心，每个数据中心对应独立部署的 Manager。

一期三条链路：

```text
1. CDC 同步
   MySQL —CDC→ 本区唯一 S3 —Airflow（`{instance}.schema` → `{binlog表}` → 数仓表名）→ Databricks ODS（binlog）/ ODS（数仓）

2. 湖仓同步
   其它数据中心 StarRocks 公共数仓 —Airflow（JDBC SQL 调度）→ 本区唯一 S3 —Airflow（done 就绪 → ODS 加载）→ Databricks ODS

3. 二三方采集
   采集系统 —Manager 接口 push→ 本区唯一 S3 —Airflow（done 就绪 → ODS 加载）→ Databricks ODS
```

控制台职责：

1. **接入**：CDC 同步、湖仓同步按类型弹层完成配置并提交。CDC 复用国内「选实例 → 填库名 → 勾表 → 提交」；湖仓同步选源数据中心与表，生成落地路径。二三方采集由采集系统调用 Manager 接口创建入湖任务。提交后进入接入审批。
2. **双轨状态**：CDC 运行态（Connector）与小时落地（S3 done）分列；湖仓同步抽取态与分区落地分列。禁止合成一个「健康」。
3. **排障**：Connector 暂停 / 恢复 / 停止 / 重启；S3 done 观测；消费 lag；Airflow DagRun / Task 状态与外链；Schema 源表 vs 仓内；审计日志。
4. **密钥不出屏**：密码只写不读；配置回显为脱敏 `*`**，禁止再 PUT 回去。模板 secret 只允许 `${placeholder}`。
5. **调度可见**：展示本服务登记的 DAG、最近运行、失败原因；失败重跑由 Airflow 按任务配置自动执行，不在控制台改 DAG 代码。
6. **ODS 目标**：全部任务入湖，须登记 Databricks ODS 表映射（catalog / schema / table）。CDC 登记 ODS（binlog）与 ODS（数仓）多模式；湖仓同步 / 二三方采集目标层为 Databricks ODS，并登记 `partition_live_number`，`pk_columns` 可空。ODS 表名按 §5.2.7 生成，只读不可改。
7. **数据中心切换**：用户角标内 Region 用下拉列表选择已配置数据中心；切换后时区、权限、任务、数据源均取目标数据中心 Manager。

### 1.2 不做

- **不替代 Airflow UI / Databricks IDE / dbt 工程**：不内嵌 DAG 编辑器、Notebook、SQL Warehouse 查询台。已发布运行用新标签打开 Airflow / Databricks 运维页（只读查看）。
- 不调用 Connect REST、Airflow REST、S3 API、Databricks API；一律经当前数据中心 `star-hub-manager`。
- **不把 Manager 就绪表做成海外加载 SoR**：ODS 放行仍以 S3 done 校验为准。CDC 保留原 Signal 就绪判定；判定通过后推送 S3 done，推送成功即更新落地就绪。入湖 DAG 内读取 done 并作为下游依赖。
- 湖仓同步的 done 由抽取 DAG 在对象持久化后发布。二三方采集的 done 由 Manager 在 push 成功且对象持久化后发布。CDC 的 done 由 Manager 在原就绪判定通过后推送；不撤销、不伪造。
- 不建设独立 `manifest.json`、控制目录、STG Delta、分钟级加载、文件事件通知、Auto Loader。
- 不做 DWS / ADS、dbt 工程编辑、Dataphin 控制面。CDC ODS（数仓）按原 `cur/chain/hi/di/hf/df` 多模式配置，由 `cdc_ods_load` 加载。
- 不做跨区 Airflow 调度与跨区接管。不做 A 数据中心导出、B 数据中心导入。不做「不入湖」。
- 不做原 S3 解耦接入。接入任务不可选择 S3 源，不可手填 bucket。
- 不做 RootData 业务入口、客服/BI 应用页。
- 不把二三方采集做成采集 IDE：不配置关键词、不编排爬虫步骤、不托管爬虫运行时。控制台不提供该类型新建表单。
- 湖仓同步不接入业务 MySQL，不接入非公共数仓的 StarRocks，不同步当前数据中心自身公共数仓。
- 湖仓同步 SQL 模式不支持跨库关联查询。
- 不做服务日志查看器（运维看 Manager / Airflow / Databricks 日志）。
- 不做同一数据中心内的多时区切换；`topic.prefix` 固定 `cdc.{instance}`，界面只读。切换数据中心后时区随该中心 `/health` 变化。
- 一期不做数据标注 / 分级分类。无标注菜单、无 L1–L5 标注页、无自动标注。
- CDC `database.server.id` 由后端全局分配，表单不出现该字段。
- 不提供手搓新建 Connector（会绕过模板）。
- 不提供「复制任务」。
- 不编造业务字段；列表「创建人 / 更新人」取自登录用户。二三方采集任务的创建人取采集系统凭证对应主体。
- 不做完整 IAM；登录默认走公司统一登录（SSO），仅 `?local=1` 提供简易用户名密码兜底。

### 1.3 与国内 CDC 控制台的差异

| 项目      | 国内 CDC 控制台                | 数据集成一期                                                      |
| ------- | ------------------------- | --------------------------------------------------------------- |
| Landing | OSS Parquet               | 本区唯一 S3 Parquet（CDC 业务）；Schema 事件仍为 JSON                        |
| 调度      | Dataphin 小时任务             | Airflow 3；CDC 固定小时，湖仓同步 / 二三方采集可小时 / 日 / 周 / 月，并配置运行时间点         |
| 湖仓      | StarRocks                 | Databricks Unity Catalog Delta Managed Table                    |
| 就绪      | Manager Signal ①②③ + 就绪表  | 保留原 Signal 判定；通过后推送 S3 done。落地就绪用目录 done 状态。Airflow 检测 done 后入湖 |
| 加载记录    | `cdc_load_record` 可删以强制重跑 | 只读加载记录。Databricks ODS 加载结束回写；成功行数进接入数据量。重跑仍走 Airflow DagRun                         |
| 接入类型    | 仅 MySQL CDC               | CDC 同步 / 湖仓同步 / 二三方采集（`source_type=api|crawler`）                |
| 分层展示    | ODS（Binlog）/ ODS（数仓）      | CDC 保留 ODS（binlog）与 ODS（数仓）；湖仓同步 / 二三方采集到 Databricks ODS        |
| 部署      | 单控制面                      | 一套前端，多数据中心 Manager 独立部署                                         |

### 1.4 输入冲突的处理口径

| 冲突点 | 口径 |
| --- | --- |
| Airflow 部署 | 执行计划书写「Airflow 3 + CeleryExecutor，区域 EKS」；CDC 方案 2026-12-14 决策为「Airflow 3，计划采购 Cloud 托管版」。**前端不绑定 Executor / 托管形态**，只依赖当前数据中心 Manager 提供的 DAG 登记、运行查询与控制台外链。 |
| 分层命名 | 执行计划书用 ODS → DWD → DWS → ADS；CDC 方案用 Landing → ODS（binlog）→ ODS（数仓）。**一期页面：非 CDC 称 Databricks ODS；CDC 称 ODS（binlog）与 ODS（数仓）**。DWS / ADS 不进一期菜单。 |
| 湖仓同步 | 原 JDBC 集成收口为跨数据中心 StarRocks 公共数仓同步。抽取 DAG 写本区唯一 S3 + done，入湖段复用标准 S3 done 链路。 |
| CDC 入湖条件 | CDC 方案要求业务目录 done 与 Schema 目录 done 两侧汇合，且目标 Schema 已核验。控制台分列展示，不把 Schema Sink 运行态合成进库级运行状态。 |
| 多数据中心 | 前端只切换 Manager 入口，不把多个数据中心的任务、数据源、调度合成一张表。 |

---

## 2. 原型对照

| CDC 控制台 | 数据集成 |
| --- | --- |
| 侧栏「CDC」：控制台 / 实例 / 接入任务 / ODS（数仓） | 侧栏「接入」：**控制台 / 数据源 / 接入任务** |
| 接入任务仅 MySQL CDC | 接入任务按类型筛选：CDC 同步 / 湖仓同步 / 二三方采集 |
| 实例 = MySQL 源 | 数据源 = MySQL 实例 + 各数据中心公共数仓 JDBC 源（到库） + 本区唯一 S3 源。S3 与公共数仓由管理员 / 数据治理配置 |
| 落地就绪 = Manager 评估 | 落地就绪：CDC 保留原表就绪 / Schema 就绪，落地状态改为目录 done；湖仓同步 / 二三方采集观测 done |
| 加载记录 = `cdc_load_record`，可删以重跑 | 加载记录 = 只读账本；调度运行 = Airflow DagRun / Task |
| Dataphin Tab | 调度 Tab（DAG / 最近运行 / 外链） |
| 控制台：Connector + 落地 + ODS 加载 | 控制台：接入任务分类卡 + 上一周期统计 + 失败告警 + 接入数据量 + 上一小时 CDC 任务状态 |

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

- **顶栏**：Logo「数据集成」左；不展示全局搜索框；右文案 `{region} · {PARTITION_TIMEZONE}`（来自当前数据中心 `GET /health`）、帮助（→ `/health`）、通知 Popover、用户角标 Popover。顶栏不展示 env。未登录全屏登录层。
- **用户角标**：展示姓名、账号、角色；Region 用下拉列表展示已配置数据中心，当前项选中。选择后切换数据中心：清空页面缓存与筛选，重新拉 `/health`、`/permissions/me` 与当前页数据，并回到 `/console`。目标 Manager 不可达时 Toast 失败并留在原数据中心。退出登录仍在该 Popover。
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
    加载记录
    告警通知
  Schema
    CDC 源表结构      ← 仅 CDC
    CDC 变更历史      ← 仅 CDC
    仓内结构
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
| `/sources` | 数据源（Tab：MySQL 实例 / 公共数仓 / S3 源） |
| `/connectors` | CDC Connector 列表 |
| `/connectors/:name` | CDC Connector 详情 |
| `/readiness` | 落地就绪 |
| `/offsets` | CDC 消费延迟 |
| `/runs` | 调度运行 |
| `/runs/:dagId/:runId` | 运行详情 |
| `/loads` | 加载记录 |
| `/alerts` | 告警通知 |
| `/schema/mysql` | CDC 源表结构 |
| `/schema/warehouse` | 仓内结构 |
| `/schema/diff` | 源 / 仓对照（从行内进入） |
| `/schema/history` | CDC 变更历史 |
| `/sql-engine` | 湖仓引擎 |
| `/templates` | CDC Connector 模板 |
| `/templates/:name` | 模板详情 / 编辑 |
| `/approvals` | 操作审批 |
| `/roles-permissions` | 角色与权限 |
| `/audit` | 审计日志 |
| `/health` | 服务健康 |
| `/:pathMatch(.*)*` | 页面不存在 |

路径中的 Connector 名、DAG id 使用 `encodeURIComponent`。文档标题 `数据集成 · {meta.title}`。

### 4.1 登录 `/login`

默认 **SSO iframe**（统一登录），行为对齐 CDC 控制台：

- 地址按环境：DEV / PROD 由 `VITE_AUTH_ENV` 决定。iframe 接收 `{ token }`，校验 `origin` 与 `contentWindow` 后换本服务会话。
- Chrome Local Network Access 拦截时展示重载引导。
- 登录成功回跳 `?redirect=`（仅同源相对路径，未带则 `/console`）。已登录访问 `/login` 跳首个可访问页。

本地兜底（`?local=1`）：用户名 / 密码，`POST /api/v1/auth/login`。Token 放 `Authorization: Bearer`。退出调 `POST /api/v1/auth/logout` 并清 token。

SSO 回调：`POST /api/v1/auth/erp/current-user`。前端不直接解析 ERP 用户信息。

写接口必须登录。`GET /health` 不强制登录。

### 4.2 数据中心配置

前端部署配置维护数据中心列表，每项含 `region`、展示名、Manager 入口。测试环境按独立 region 建设。并非每个 region 都区分生产与测试，顶栏不展示 env。登录后默认进入配置中的默认数据中心，或用户上次选择的数据中心。用户角标 Region 下拉切换后，前端直连该数据中心 Manager 的 `/api`、`/health`。各数据中心 Manager 独立部署、独立配置，互不共享任务、S3、公共数仓与调度。

---

## 5. 页面

### 5.1 接入任务列表 `/jobs`（主工作台）

一行 = 一个接入任务。CDC 同步任务对应一个 `instance.schema`；湖仓同步 / 二三方采集任务对应一张 ODS 表。列表只展示**当前数据中心**任务。

**页头**：标题「接入任务」；主按钮「新建接入」。新建仅提供 CDC 同步、湖仓同步。

不分已启用 / 已停用 Tab，用「运行状态」筛选。

**筛选**

| 控件 | 绑定 |
| --- | --- |
| 关键词 | 任务名 / 表名 / instance / schema / source_name / 源 region 包含匹配 |
| 类型 | 全部 / CDC 同步 / 湖仓同步 / 二三方采集。变更后立即过滤数据源选项 |
| 数据源 | 与类型联动。未选类型时列出 MySQL 实例与源数据中心；CDC 仅 MySQL 实例；湖仓同步仅源 region；二三方采集不按 S3 源筛选。换类型后若已选源不属于新类型，清空数据源 |
| 运行状态 | 全部 / 待审批 / 已驳回 / 运行中 / 部分运行 / 状态不一致 / 失败 / 已暂停 / 已停止 / 已停用 / 已登记 |

「更多筛选」展开后显示复选框「仅看上一分区 done 缺失」。

**列（禁止把运行态与落地态合成一列）**

| 列 | 内容 |
| --- | --- |
| 任务 | 主文任务名；副文类型标签：CDC 同步 / 湖仓同步 / 二三方采集 |
| 对象 | CDC：`instance.schema`；湖仓同步：`{source_region}.{schema}.{table}`；二三方采集：`source_type.source_name.module.table` |
| 运行状态 | 见 §7.1。待审批 / 已驳回优先于运行态。CDC 看 effective Source + Sink（**不含** schema_sink；共享 Source 按 Connector 名去重）；湖仓同步看抽取 DAG 最近状态；二三方采集无采集运行时，启用=已登记，停用=已停用 |
| 上一分区落地 | 业务目录 done：有效 / 空分区完成 / 等待 / 缺失 / 异常。Schema 目录 done 不进本列。CDC 仍按上一小时 |
| ODS | 已发布目标表数；未配置为「—」 |
| 创建时间 | `created_at`（分区时区） |
| 更新时间 | `updated_at`（分区时区） |
| 创建人 | `created_by` |
| 更新人 | `updated_by` |
| 操作 | 「详情」「更多」（CDC：管理表 / 停用；湖仓同步与二三方采集：停用）。已停用行「详情」「启用」：CDC 进入启用接入弹层；湖仓同步 / 二三方采集二次确认后恢复 DAG |

落地状态在详情与「落地就绪」页查看完整字段，列表只给上一分区摘要。Schema Sink 不健康 **不得** 把 CDC 运行状态打成失败。列表不展示「入湖」列。

### 5.2 新建接入

对标 CDC「新建接入」全屏弹层。第一步选择类型：CDC 同步 / 湖仓同步。换类型清空后续卡片。CDC 用卡片一次填完。**湖仓同步为三步**：采集 → 输出字段映射 → 完成配置。提交成功后不立即启用，进入接入审批。

三类任务均入湖，均写入本数据中心唯一 S3。新建表单不展示 S3 源，不提供「不入湖」。本区 S3 未配置时禁止提交，提示联系管理员 / 数据治理配置。

二三方采集不出现在新建类型中。

#### 5.2.1 CDC 同步

复用国内新建接入，差异如下：

| 项 | 一期口径 |
| --- | --- |
| Sink | `kafka2s3-*`，业务格式 Parquet；路径含 `hr=`。落地到本区唯一 S3 |
| S3 源 | 不展示。提交时后端绑定本区唯一 S3。禁止下拉选择，禁止手填 bucket |
| Schema Sink | 全局复用 Schema Change 落地，JSON + 同目录 done |
| 任务名 | 只读，自动生成为 `{instance}.{schema}`，创建后不可改 |
| 调度 | 审批通过后按 §5.2.8 登记 `schema_load` / `binlog_load` / `ods_load` |
| ODS（binlog） | 必填。catalog 与 schema 由后端固化，只读。表名 `ods_{schema}__{table}_{instance}_hi`，只读预览。无主键表提示未建 |
| ODS（数仓） | 每张表选 mode：`cur` / `chain` / `hi` / `di` / `hf` / `df` 或「无」，默认 `di`。「无」= 只接入不建数仓表。同一源表可再追加其它 mode。表名 `ods_cdc_{schema}__{table}_{instance}_{mode}`。ODS catalog / schema 由后端固化，只读。`pk_columns` 必填，默认源表主键；`track_columns` 仅 `chain` |
| Dataphin | 不出现 |
| 启用 | 已停用库点「启用」复用本弹层：实例与库名锁定，须重新选表并确认 Source 模式 |

**卡片 1 基础信息**

| 字段 | 规则 |
| --- | --- |
| 实例 | 下拉已有 MySQL 实例；无实例则引导去新建。换实例清空已选库与表 |
| 库名 `schema_name` | 可搜索下拉，排除该实例已接入库（含停用）。无剩余库时提示「该实例下库均已接入」。拉取失败降级为可输入。启用时库名锁定 |
| 任务名 | 只读。选定实例与库后显示 `{instance}.{schema}` |
| 增量 Source 模式 | 按钮组「库级独立 / 实例共享」，默认库级独立。下方保留蓝色模式说明 Alert |

**卡片 2 选表**：列表勾选，列：勾选、表名、表描述、全量初始化。已接入表不出现。源库失败允许手工录入表名。勾选后可按表选择全量初始化（是 / 否），默认「是」，与「已选配置」同步。选「否」仅接入增量，不补历史数据；不影响 ODS 模式和后续手动初始化。启用时重新选表，规则相同。

**卡片 3 已选配置**：catalog、ODS（binlog）schema 与 ODS schema 只读，取后端固化值。ODS（binlog）表名只读预览。已选表逐行选数仓 mode，mode 默认 `di`，可选「无」。无主键表跳过 ODS（数仓）创建并在成功消息中说明。

**卡片 4 调度与重跑**：调度频率固定 hourly；运行时间用时间控件，选每小时第 M 分钟，默认 `05`。失败重跑按 `schema_load` / `binlog_load` / `ods_load` 分行。

不展示 Kafka / `topic_partitions` / `server_id` / S3 源。提交时后端绑定本区唯一 S3，前端不传可选 S3 源。

成功：关弹层，任务为待审批，并生成接入审批单。CDC 的 Connector 在审批通过后创建。

失败：留在弹层，展示 `detail`。HTTP 409 already exists / `downstream_refs` 处理对齐 CDC。

CDC 落地路径由后端按 §5.2.6 生成，表单不展示。

#### 5.2.2 湖仓同步

原 JDBC 集成。只允许从**其它数据中心**的 StarRocks 公共数仓同步合规数据到当前数据中心湖仓。当前数据中心公共数仓不出现在源 region 候选中。

步骤条：**1 采集 → 2 输出字段映射 → 3 完成配置**。上一步可返回，换模式清空后续步骤。

源数据中心的 JDBC 源由管理员 / 数据治理按 region 配置到库级别。接入任务不选 JDBC 源、不选 schema，只选 **region** 与 **表**。schema 取该 region 已配置库，只读展示。

**步骤 1 采集**

按基础信息、数据源配置、数据集配置分段，三列网格对齐。任务名不在本步展示。

| 分段 | 字段 | 规则 |
| --- | --- | --- |
| 基础信息 | 接入模式 | 按钮组「表单 / SQL」，默认表单 |
| 数据源配置 | 源数据中心 region | 下拉已配置公共数仓、且不是当前数据中心的 region。无可用源时引导管理员 / 数据治理去配置。换 region 清空已选表 |
| 数据源配置 | schema | 只读，等于该 region 公共数仓已配置库 |
| 数据集配置 | table | 表单模式必选。选后列出采集字段，**默认全选**，至少保留 1 列。同时读取源表主键，填入湖仓 `pk_columns`。可填 WHERE 条件（不含 `WHERE` 关键字本身）。点「语法校验」：后端校验 WHERE 能否在该表执行 |
| 数据集配置 | SQL 模式 | 必填单条 `SELECT`；禁止多语句、DDL、DML。SQL 只能访问当前所选 region 已配置库，**禁止跨库关联查询**。点「语法校验」后再「解析输出 Schema」。`incr` 时 SQL 必须包含增量字段，以及 `{{ window_start }}` 与 `{{ window_end }}`，并同时展示分区抽取样例。提示文案同步写出增量字段。解析前先把这两个宏替换成当前预览窗口的时间字面量，再外包 `WHERE 1=0` 取列 |
| 数据集配置 | 接入方式 | 必选 `incr` / `full`，写入路径并作为独立属性。`incr` 为增量，`full` 为全量 |
| 数据集配置 | 增量字段 | `incr` 时必填，须为时间类型列。表单模式下拉时间列，默认第一列时间字段。按当前调度窗口过滤；`full` 时每分区全量快照，不展示该字段 |
| 数据集配置 | 抽取 SQL | 表单模式只读展示最终查询 SQL，跨列换行。`full`：`SELECT cols FROM schema.table [WHERE (user_where)]`。`incr`：在 WHERE 中追加 `inc >= '{{ window_start }}' AND inc < '{{ window_end }}'`，并同时展示分区抽取样例。本步尚未选频率，注入预览按默认 `hourly` 的当前分区计算；步骤 3 改频率后按所选频率重算 |

WHERE / SQL 校验失败留在本步，展示 `detail`。表单未校验 WHERE（WHERE 为空除外）或 SQL 未校验、未解析成功，不得进入步骤 2。`incr` 表单未选时间字段、或 SQL 未含窗口宏，不得进入步骤 2。SQL 出现其它库名、跨库 JOIN、跨库子查询时校验失败。

**增量时间窗口**

`incr` 采集区间与 §5.2.5 调度窗口一致，时区为当前数据中心 `PARTITION_TIMEZONE`：

| 调度频率 | `partition_key` | `window_start` | `window_end` |
| --- | --- | --- | --- |
| `hourly` | `yyyyMMddHH` | 该小时 `HH:00:00` | 下一小时 `HH:00:00` |
| `daily` | `yyyyMMdd` | 当日 `00:00:00` | 次日 `00:00:00` |
| `weekly` | 当周周一 `yyyyMMdd` | 周一 `00:00:00` | 下周一 `00:00:00` |
| `monthly` | `yyyyMM` | 当月 1 日 `00:00:00` | 下月 1 日 `00:00:00` |

Airflow 湖仓同步 DAG 在执行前用该分区的 `partition_key` 计算 `window_start` / `window_end`，替换 SQL 宏后再连源公共数仓查询。`full` 不注入窗口。

**步骤 2 输出字段映射**

列：源字段、源类型、输出字段名、输出类型。输出字段名可改，默认等于源字段。字段勾选在步骤 1 完成。

- 表单模式：仅展示步骤 1 勾选的字段。
- SQL 模式：源字段来自 `WHERE 1=0` 结果。若某列为函数 / 表达式且驱动未给出稳定列名，输出字段名必须手填，空值不得进入步骤 3。
- 输出字段名：`^[a-z][a-z0-9_]*$`，同一任务内不可重复。

**步骤 3 完成配置**

| 分段 | 字段 | 规则 |
| --- | --- | --- |
| 数据源配置 | 源 region / schema / 表 | 只读 |
| 数据源配置 | 接入方式 | 只读，等于步骤 1 所选 `incr` / `full` |
| 数据源配置 | 增量字段 / 抽取 SQL | 只读。`incr` 同时展示分区抽取样例 |
| 调度配置 | 调度频率 / 运行时间 | 同 §5.2.5，作用于本任务全部 Airflow DAG。不展示任务名与 `partition_key`。频率、星期或日期、运行时间同一行。运行时间用时间控件 |
| 调度配置 | 失败重跑 | 按 `ods_load` 分行 |
| ODS 目标 | ODS catalog / schema | catalog 与 schema 均只读固化 |
| ODS 目标 | ODS `table` | 只读 `ods_jdbc_{src_schema}__{src_table}_{src_region}_{mod}`。`mod` 见 §5.2.7，不可修改 |
| ODS 目标 | `pk_columns` / `partition_live_number` | `partition_live_number` 必填；`pk_columns` 可空，规则见 §5.2.10。表单模式主键默认源表主键，可改可清空；SQL 模式手填 |

提交时 Manager 将输出字段写入后端库，并绑定本区唯一 S3 与该 region 公共数仓 JDBC 源。提交后任务进入待审批。审批通过后后端登记一条数仓表名 DAG：依次 `run_jdbc_sql` → `publish_done` → `update_partition_ready` → `run_dbt_ods_load`。`incr` 时先按 `partition_key` 注入窗口。

该 DAG 按调度执行抽取，对象持久化后由同一 DAG 发布该分区的 done。

#### 5.2.3 二三方采集

原 API 接入。采集过程不在本台配置。API 与 Crawler 共用本类型，用 `source_type` 区分；路径根分别为 `api` / `crawler`。

控制台**不提供**新建表单。二三方采集系统调用当前数据中心 Manager 接口创建入湖任务，并通过接口 push 数据。Manager 将数据写入本区唯一 S3，路径规范见 §5.2.6。采集系统不再直接写 S3。

创建入湖任务接口至少提交：

| 字段 | 规则 |
| --- | --- |
| `source_type` | `api` / `crawler` |
| `collect_method` / `source_name` / `module` / `table` | 路径维度，须匹配 §5.2.6 |
| `load_mode` | `incr` / `full` |
| `schedule` | 频率、运行时间、失败重跑，规则同 §5.2.5 |
| `registered_schema` | 至少 1 列 |
| `ods_target` | `pk_columns`、`partition_live_number`。catalog、schema 与 table 由后端固化 / 生成 |

S3 源由 Manager 绑定本区唯一源，接口不接受调用方指定 bucket。提交后任务进入待审批。审批通过后只登记数仓表名 DAG。入湖 DAG 先读 done 并回写落地就绪，再按已注册 Schema 自动建模后加载。不创建爬虫运行时调度。

push 数据接口按任务与 `partition_key` 接收数据。Manager 写成规范路径下的 Parquet，分区完成边界由 Manager 发布 `done.json`。控制台详情只读展示接口写入的配置、路径与 Schema。

#### 5.2.5 调度频率、运行时间与 partition_key

| 调度频率 | `partition_key` | 窗口 | 运行时间 |
| --- | --- | --- | --- |
| `hourly` | `yyyyMMddHH` | `[HH:00, HH+1:00)` | 每小时第 M 分钟，默认 `05` |
| `daily` | `yyyyMMdd` | 当日 `[00:00, 次日 00:00)` | 每日 `HH:mm`，默认 `01:00` |
| `weekly` | 当周周一 `yyyyMMdd` | 周一 00:00 至下周一 00:00 | 每周星期几 + `HH:mm`，默认周一 `01:00` |
| `monthly` | `yyyyMM` | 当月 1 日 00:00 至下月 1 日 00:00 | 每月 D 日 + `HH:mm`，默认 `1` 日 `01:00` |

时区均为 `PARTITION_TIMEZONE`。禁止手填 `partition_key`。CDC 固定小时，`hr=yyyyMMddHH`，运行时间默认每小时第 5 分钟。运行时间用时间控件：`hourly` 选分钟，其它频率选 `HH:mm`。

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

**湖仓同步**（路径 `<table>` = 源表名 `src_table`）

```text
<workspace>/data_integration/jdbc/<instance>/<schema>/<table>/<incr|full>/<partition_key>/
  ├─ <table>+<partition>+<offset>.parquet
  └─ done.json
```

路径规范不变。`<instance>` 取源数据中心 region 对应公共数仓标识；`<schema>` 取该 region 已配置库名。`<incr|full>` 为接入方式：`incr` 增量，`full` 全量。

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

路径由类型与配置生成，界面只读预览。不另设 `data_integration/s3/` 前缀。控制台不提供自定义前缀。二三方采集路径由创建任务接口的维度字段生成。

#### 5.2.7 ODS 表名默认规则

| 源类型 | 默认 ODS `table` | `mod` |
| --- | --- | --- |
| 湖仓同步 | `ods_jdbc_{src_schema}__{src_table}_{src_region}_{mod}` | 见下表 |
| API | `ods_api_{source_name}__{table}_{module}_{mod}` | 见下表 |
| Crawler | `ods_crawler_{source_name}__{table}_{module}_{mod}` | 见下表 |

湖仓同步 / 二三方采集的 `mod` 同时看接入方式与调度频率。名称中的 `-` 等非法字符替换为 `_`。ODS 表名只读，任务名等于该表名。

| 接入方式 | hourly | daily | weekly | monthly |
| --- | --- | --- | --- | --- |
| `incr` | `hi` | `di` | `wi` | `mi` |
| `full` | `hf` | `df` | `wf` | `mf` |

#### 5.2.8 done 就绪与 CDC DAG

湖仓同步 / 二三方采集的入湖 DAG 内读取 S3 done，校验后回写落地就绪，不把 done 检测拆成独立 DAG。CDC 的 Manager 就绪检测沿用原 Signal 判定并更新任务状态；判定通过后推送对应目录 `done.json`，推送成功即把落地就绪更新为目录 done 状态。入湖 DAG 再读取该 done，作为下游依赖。下游任务依赖该 DAG 成功，不能直接依赖对象是否存在。不登记 `done_ready` DAG。

任务名与 DAG 名：

| 对象 | 规则 |
| --- | --- |
| 湖仓同步 / 二三方采集任务名 | 数仓 ODS 表名，见 §5.2.7 |
| CDC 接入任务名 | `{instance}.{schema}` |
| CDC Schema 级调度任务 | 实例级。`{instance}.schema` |
| CDC binlog 表调度任务 | 表级。ODS 表名为 `ods_{schema}__{table}_{instance}_hi`，例如 `ods_orders__order_item_mysql_sg_a_hi` |
| CDC 数仓表调度任务 | 表级。ODS 表名为 `ods_cdc_{schema}__{table}_{instance}_{mode}` |
| 入湖加载 DAG | 数仓表名。湖仓同步 / 二三方采集只登记这一条 |
| CDC Schema | `{instance}.schema`，含 done 检测、落地就绪与 schema 加载 |
| CDC binlog | ODS（binlog）表名，含 done 检测、落地就绪、binlog 演进与加载 |
| CDC 数仓 | 数仓表名 `ods_cdc_{schema}__{table}_{instance}_{mode}` |

| 接入 | 登记 | DAG 内任务 | 依赖 |
| --- | --- | --- | --- |
| CDC 同步 | `{instance}.schema` → `{binlog表}` → 数仓表名 | Schema：`read_s3_done` → `update_partition_ready` → `run_dbt_schema_load`；binlog：`read_s3_done` → `update_partition_ready` → `run_binlog_schema_evolve` → `run_dbt_binlog_load`；数仓：`run_ods_schema_evolve` → `run_dbt_ods_load` | 数仓 DAG 等待 Schema DAG 与对应 binlog DAG |
| 湖仓同步 | 数仓表名 | `run_jdbc_sql` → `publish_done` → `update_partition_ready` → `run_dbt_ods_load` | 单 DAG 内顺序执行 |
| 二三方采集 | 数仓表名 | `read_s3_done` → `update_partition_ready` → `run_dbt_ods_load` | 单 DAG 内顺序执行 |

CDC 表级 DAG 按已接入表展开；新增 mode 增一条数仓 DAG，不改 binlog DAG。Schema DAG 为实例级，同一实例共用一条。

#### 5.2.9 入湖目标 catalog / schema

所有入湖目标对齐 CDC：

| 项 | 规则 |
| --- | --- |
| catalog | 后端固化。`GET /api/v1/schema/warehouse/catalog` 返回。页面只读，提交不接受手填覆盖 |
| CDC（binlog）schema | 后端固化，与 catalog 同一接口返回。页面只读 |
| ODS schema | 后端固化，与 catalog 同一接口返回。CDC 数仓、湖仓同步、二三方采集共用。页面只读，提交不接受手填或下拉覆盖。不再提供 `business_db` 列表 |

全部任务展示入湖目标字段。

#### 5.2.10 湖仓同步 / 二三方采集湖仓表

| 字段 | 规则 |
| --- | --- |
| `pk_columns` | 可空，逗号分隔。二三方采集 / 湖仓同步 SQL 手填。湖仓同步表单：选中 region、table 后由 describe 返回 `primary_keys` 自动填入，允许手改或清空；换表重新填充并覆盖当前值。源表无主键时留空，允许提交 |
| `partition_live_number` | 必填正整数。`hourly` 默认 720，`daily` / `weekly` / `monthly` 默认 90。改频率且用户未改过该值时，按新频率重填默认值；已手改则保留 |

详情概览展示 catalog、schema、table、`pk_columns`、`partition_live_number`。catalog 与 schema 只读。可改 `pk_columns`、`partition_live_number`，`PUT /api/v1/jobs/{job_id}/ods-target`。表名创建后不可改。

### 5.3 接入详情 `/jobs/:jobId`

**头**：返回、任务名、类型标签。已启用时按类型显示操作：CDC 同步为「管理接入表」「停用」；湖仓同步与二三方采集仅显示「停用」。详情右上角不提供「触发初始化」。已停用显示「启用」。CDC 已停用须同时显示「已停用 · 启用需重新选表接入」。CDC 初始化进行中显示条件提示：仅本轮表清单内未完成落地的表暂不视为该小时完成；同库未进清单的表按各自 done 判定。

**Tab 按类型裁剪**

| Tab | CDC 同步 | 湖仓同步 | 二三方采集 |
| --- | --- | --- | --- |
| 概览 | 有 | 有 | 有 |
| Connector | 有 | 无 | 无 |
| 表 | 有 | 无 | 无 |
| 接入队列 | 有 | 无 | 无 |
| 抽取 | 无 | 有 | 无 |
| 字段映射 | 无 | 有 | 无 |
| 落地 | 有 | 有 | 有 |
| 调度 | 有 | 有 | 有 |
| ODS（数仓） | 有 | 无 | 无 |
| Schema | 有 | 有（已注册输出 Schema，只读） | 有（已注册 Schema，只读） |
| 日志 | 有 | 有 | 有 |

**概览状态卡**

概览只展示一行状态卡，不重复展示同一状态。

- CDC：Connector、enabled 表、Schema done、Schema 加载、Binlog 加载、ODS 加载。Connector 卡聚合库级运行与 Schema Sink：二者都正常时显示运行中；库级运行正常但 Schema Sink 不健康时展示 Schema Sink 状态。列表运行状态仍不含 Schema Sink。Schema done 缺失时 Binlog 加载不得显示成功。ODS 加载成功仍须业务 done 与 Schema 条件同时满足。
- 湖仓同步：抽取、数据抽取、ODS 加载。抽取与 ODS 加载取对应 Airflow 最近运行；无运行显示「未开始」。数据抽取展示业务目录 done。
- 二三方采集：登记、数据抽取、ODS 加载。ODS 加载取 `ods_load` 最近运行；无运行显示「未开始」。数据抽取展示业务目录 done。
- 三类任务在状态卡下展示落地属性。湖仓同步 / 二三方采集展示接入方式 `incr` / `full`、只读存储 Bucket、存储路径。接入方式为独立属性，不埋在路径里。CDC 不展示接入方式，展示只读存储 Bucket、Schema 存储路径、数据存储路径。
- Schema 存储路径为 `<workspace>/data_integration/cdc/schema_changes/cdc.<instance>/`。数据存储路径为 `<workspace>/data_integration/cdc/<instance>/<schema>/`。二者都不含 `hr=`。
- 湖仓同步存储路径止于 `incr` / `full`，不含日期 / `partition_key`。
- 湖仓同步 / 二三方采集再展示湖仓表：catalog、schema、table、`pk_columns`、`partition_live_number`、建模。catalog 与 schema 只读；可编辑 `pk_columns`、`partition_live_number`。建模为已建模 / 未建模。

**抽取 Tab**（仅湖仓同步）：展示接入模式、接入方式、源 region、增量字段、最终抽取 SQL。SQL 跨列换行。`incr` 同时展示分区抽取样例。不展示路径、窗口注入说明、最近抽取表。

**字段映射 Tab**（仅湖仓同步）：只读展示源字段、源类型、输出字段名、输出类型。

**落地 Tab**：预滤该任务的落地就绪表，复用 5.8。CDC 展示原表就绪列，落地就绪取目录 done 状态。

**调度 Tab**：展示只读存储 Bucket、调度频率、运行时间、`partition_key`。运行时间用时间控件修改。失败重跑按 DAG类型分行，表头为 DAG类型。下列该任务已登记 DAG，读 `GET /api/v1/dags?job_id=`，不拉 DagRun。列：DAG 主文为 `dag_id`，表级副文为 ODS 表名，CDC Schema 任务副文为 `{instance}`；类型 `run_kind`；状态为运行 / 已暂停。操作仅「打开 Airflow」，`ops_url` 由后端返回 Airflow 3 DAG 页面外链；为空则不渲染。查看运行、补数、Clear 在 Airflow 完成。不提供「查看运行」，不提供触发补数，不提供编辑 DAG 代码。可改运行时间与各类型重跑，提交后由 Manager 更新已登记 DAG。频率创建后不可改。CDC 展示 `schema_load` / `binlog_load` / `ods_load`；湖仓同步 / 二三方采集展示 `ods_load`。待审批 / 已驳回或尚未发布时列表为空，空态「无已登记 DAG」。

**ODS（数仓）Tab**（仅 CDC）：对齐原 CDC 5.12，差异仅为加载走 Airflow、不出现 Dataphin。列表上方搜索源表名或 ODS 表名，旁注「匹配 N / 共 M 条配置」。主按钮「新建 ODS（数仓）」。列：源表、模式、schema、主键、跟踪列、分区保留、启用、最近 evolve、更新、对应数仓表名 DAG、操作（编辑 / 删除）。schema 只读，取后端固化值。空态「无 ODS（数仓）配置」并提供新建入口。同表同 mode 409。停用或移出源表前须先删除其数仓配置。

**湖仓同步 / 二三方采集 Schema Tab**：只读展示后端库已注册列：字段名、类型、可空、注释。湖仓同步列为输出字段。页内提供「仓内结构」入口，跳到该任务 ODS 表。

**CDC 专有 Tab**：Connector / 表 / 接入队列 / Schema / 落地就绪对齐国内接入详情。CDC 是原控制台扩展，除下列变更外一一对齐原实现：

- S3 源由管理员 / 数据治理配置为本区唯一源。新建接入表单不展示 S3 源。
- Dataphin 任务切换为 Airflow。调度 DAG 为 `{instance}.schema` → `{binlog表}` → 数仓表名（可多 mode）。
- 后端 CDC 就绪检测除变更任务状态外，还推送 S3 done。落地就绪用目录 done 文件状态表示；原就绪判定通过且推送成功后更新落地就绪。
- 增加任务名 `{instance}.{schema}`。
- 不出现 Dataphin Tab。ODS（数仓）在本详情独立 Tab，加载走 Airflow，不走 Dataphin。调度 Tab 提供「查看加载记录」，带上当前任务过滤。
- Schema Tab 只保留「源表清单」「变更历史」导航。
- **表 Tab** 对齐原 CDC。列表上方本地搜索：匹配源表名 / 表描述 / ODS 表名；300ms 防抖；先过滤已加载全量再分页；切任务重置，切 Tab / 轮询保留关键词。搜索变化清空已勾选源表。旁注「匹配 N / 共 M 张源表」。已启用时列：勾选、表、表描述、ODS（数仓）、接入、操作。表头全选仅作用于当前搜索结果中可初始化的源表。搜索栏下提供「对所选表触发初始化」，未勾选时禁用，勾选后显示数量。同一源表多 mode 展开为多行，勾选 / 源表 / 表描述 / 接入 / 操作列合并。ODS 列展示物理表名，副文 `schema · mode`。操作：落地详情、触发初始化、移出。已在本轮 init 或接入队列中的表不可勾选、不可再触发初始化。移出时若仍有 ODS（数仓）配置则 409。
- **接入队列**：pending 可取消；running 不可取消。
- **Connector Tab**：instance 共享 Source 标记「实例共享」，本库详情不提供暂停 / 恢复 / 停止 / 重启 / 改配置。
- **日志 Tab**：`GET /api/v1/audit?target=`，不是服务进程日志。

CDC 入湖：该表该小时须业务 done 有效，且实例 Schema done 有效、schema_ingestion 完成、ODS（binlog）目标已核验。前端按后端返回的分段状态展示，不得在 Schema 未完成时把 ODS 标成功。

停用：输入任务标识确认。CDC 停用语义对齐国内（停 Connector、保留目录行）；湖仓同步 / 二三方采集停用后暂停对应 DAG，不删 S3 历史对象、不 DROP ODS 表。仍有下游引用则 HTTP 409 `downstream_refs`。

启用：CDC 打开启用接入弹层，`POST /api/v1/jobs/{job_id}/enable`，body 含重新选择的 `tables` 与 `source_connector_mode`。湖仓同步 / 二三方采集确认后恢复对应 DAG。待审批 / 已驳回任务不可启用。

### 5.4 管理接入表弹层（仅 CDC）

从详情「管理接入表」进入。全屏弹层：标题 `管理接入表 · {instance}.{schema}`。列：勾选、表名、表描述、全量初始化。搜索 placeholder「表名或描述」。

- 已接入行勾选禁用，标绿「已接入」；排队中行勾选禁用，标「排队中」。曾移出可再勾入。
- 「手工表名（可选）」+「应用」：命中则勾选；已接入或排队中提示「N 表已接入或排队中」；不存在提示「应用失败：xxx表不存在」。
- 展示「已选配置」：仅待添加表。列：表、表描述、全量初始化、模式、`partition_live_number`、`pk_columns`、`track_columns`、移除。全量初始化按表选择，默认「是」，与选表列表同步；已接入或排队中的表不能修改。模式默认 `di`，可选「无」。`hi`/`hf` 分区保留默认 720，`di`/`df` 默认 90，`cur`/`chain` 不填。`track_columns` 仅 `chain`。ODS schema 只读展示后端固化值。
- 底栏「取消」「加入队列」。`PATCH /api/v1/instances/{name}/schemas/{schema}/tables`，body `{ add, remove, skip_init_tables, ods_tables }`。所有新增表都加入增量 Source，`skip_init_tables` 只列出本次选择「否」的表。成功 Toast「已加入接入队列」。`include list` 不得为空。
- 移出表若仍有 ODS（数仓）配置则 409 `downstream_refs`。

#### 5.4.1 新建 / 编辑 ODS（数仓）

对齐原 CDC 5.12 新建弹层，不迁 Dataphin。

**新建**（全屏）：标题 `新建 ODS（数仓） · {instance}.{schema}`。选表仅已接入且未配齐全部 mode 的表；全部模式已配置则不可勾选。搜索「表名或描述」。支持手工填表 + 应用。已选配置按表设置模式、`partition_live_number`、`pk_columns`、`track_columns`。每表模式默认第一尚未配置模式。ODS schema 只读，取后端固化值。底栏「取消」「创建」。一次 `POST .../dwd-tables/batch`。成功「已创建 N 条 ODS（数仓）」，并登记对应数仓表名 DAG。

**编辑**：源表 + mode 禁用；schema 只读；可改 `pk_columns` / `track_columns` / `partition_live_number` / `enabled`。

**删除**：须输入 `table.mode` 确认，Toast「已删除 ODS（数仓）」，同时下线对应 `cdc_ods_load`。

### 5.5 数据源 `/sources`

Tab：**MySQL 实例** / **公共数仓** / **S3 源**。S3 源与公共数仓仅管理员、数据治理可写；其他角色只读。当前页只展示**当前数据中心 Manager** 上的配置。

#### 5.5.1 MySQL 实例

对齐国内实例页，供 CDC 同步使用。

| 列 | 内容 |
| --- | --- |
| 实例 | `name` |
| 连接 | `db_user@db_host:db_port` |
| 库 | 已启用接入库数 |
| 表 | 已启用接入表数 |
| 更新 | `updated_at` |
| 操作 | 详情（跳接入任务滤该实例）、编辑、删除 |

新建/编辑：`name`、`db_host`、`db_port`、`db_user`、`db_password`。编辑密码留空=不改。密码不回显。删除须输入实例名；有已启用接入则 409。

#### 5.5.2 公共数仓

湖仓同步的数据源固化为各数据中心 StarRocks 公共数仓。公共数仓只保留合规数据。每个源数据中心在当前 Manager 上至多一条 JDBC 源，配置到库级别。引擎固定 StarRocks。CDC 的 MySQL 实例与公共数仓分开登记。

| 列 | 内容 |
| --- | --- |
| 数据中心 | `region` |
| 连接 | `user@host:port/database` |
| 任务 | 引用该源的湖仓同步任务数 |
| 更新 | `updated_at` |
| 操作 | 编辑、删除、连通性探测 |

新建/编辑：`region`、`host`、`port`、`database`、`user`、`password`。`region` 创建后不可改，且同一 Manager 内唯一。密码只写不读。删除前若仍被启用任务引用则 409。当前数据中心自身 region 也可登记，供其它数据中心的 Manager 配置引用；本区湖仓同步任务不可选本区 region。

连通性探测：`POST /api/v1/jdbc-sources/{region}/probe`，成功 Toast「连接成功」，失败展示 `detail`。探测不回传密码。

#### 5.5.3 S3 源

一个 `star-hub-manager` 只有一个 S3 源。当前数据中心全部集成任务都写这一个 S3。S3 源不配置前缀。不区分本区 / 跨区，不提供默认 Landing 勾选。

未配置时页面空态，管理员 / 数据治理可新建。已配置后只允许编辑、探测，不提供再建第二条。

| 列 | 内容 |
| --- | --- |
| 源 | `name` |
| 位置 | `region` / `bucket` |
| 认证 | `iam_role` / `access_key` |
| 任务 | 引用该源的接入任务数 |
| 更新 | `updated_at` |
| 操作 | 编辑、连通性探测。已有任务引用时不提供删除 |

新建/编辑：

| 字段 | 规则 |
| --- | --- |
| `name` | 必填，创建后不可改 |
| `region` | 必填，须等于当前数据中心对应 AWS Region |
| `bucket` | 必填。本区唯一 Bucket |
| `auth_mode` | `iam_role`（默认）或 `access_key` |
| `role_arn` | `iam_role` 时必填 |
| `access_key_id` / `secret_access_key` | `access_key` 时必填；编辑 secret 留空=不改；不回显 |
| `expected_bucket_owner` | 可选，AWS 账号 ID |
| `kms_key_arn` | 可选 |

已有接入任务引用时删除返回 409。

连通性探测：`POST /api/v1/s3-sources/{name}/probe`，Manager 对该 bucket 做只读 Head/List 探测。成功 Toast「连接成功」，失败展示 `detail`。探测不回传 secret。

### 5.6 控制台 `/console`

只统计**当前数据中心**。页头提供刷新、新建接入。数字卡与失败告警不要时间范围、不要实例筛选。接入数据量 Tab 自带时间范围与筛选。路由可带 `?tab=volume|cdc`。

**数字卡（两张）**

| 卡 | 内容 |
| --- | --- |
| 接入任务 | 标题「接入任务」，主数字为当前数据中心任务总数。下方按分类分行：CDC 同步、湖仓同步、二三方采集，每行展示该类型任务数。点分类行进入 `/jobs`，并带上该类型过滤。点标题或总数进入 `/jobs`，不带类型过滤 |
| 上一周期统计 | 标题「上一周期统计」，标题右侧只展示上一小时窗口，例如 `2026-12-21 10:00–11:00`。卡内统计仍按各任务自身上一分区汇总。卡内三组分列：落地就绪、ODS 加载、DAG 汇总 |

落地就绪按各任务上一分区的业务目录 done 计数：

| 展示 | 对应状态 |
| --- | --- |
| 就绪 | `valid` |
| 空分区 | `empty_valid` |
| 缺失 | `missing`；`invalid` 计入缺失旁的异常数，不并入就绪 |
| 等待中 | `waiting` |

`not_applicable` 不计入。Schema 目录 done 不进落地就绪。

ODS 加载按各任务上一分区的入湖加载 DagRun 计数：CDC 计 `binlog_load` 与 `ods_load`，湖仓同步 / 二三方采集计 `ods_load`。状态为成功 / 失败 / 运行中 / 未运行。无对应 DagRun 为未运行。`queued` 计入运行中。

DAG 汇总按各任务上一分区已登记 DAG 的最近 DagRun 计数，含 `schema_load` / `binlog_load` / `ods_load`。状态同样为成功 / 失败 / 运行中 / 未运行。

点落地就绪分组进入 `/readiness`。点 ODS 加载或 DAG 汇总进入 `/runs`，并带上对应状态或类型过滤。

**失败与告警**：FAILED / PAUSED / STOPPED Connector（`source_init` 的 STOPPED 不计入）+ 上一分区 done 缺失或异常 + 最近失败 DagRun。列：对象、原因、详情。空态绿字「全部正常」。小时任务的 done 告警在整点后满 `DONE_ALERT_GRACE_MINUTES`（前端常量 **30 分钟**）才提示；日 / 月任务在分区窗口结束后满同一宽限才提示。

控制台不再展示接入任务列表，不再展示上一分区接入汇总。

**Tab**

| Tab | 内容 |
| --- | --- |
| 接入数据量 | 单独一个 Tab。折线 + 合计行数。默认最近一周，最长 31 天；超过 7 天按日聚合。筛选：时间范围、接入任务类型、对象。类型为全部 / CDC 同步 / 湖仓同步 / 二三方采集。CDC 同步可再筛实例 / 库 / 表；湖仓同步可再筛源 region / 任务；二三方采集可再筛任务。换类型清空不匹配的下游筛选 |
| 上一小时 CDC 任务状态 | 单独一个 Tab，标签为「上一小时 CDC 任务状态」。Tab 内不展示副标题，直接出表。表结构对齐 CDC 控制台：仅已启用 CDC 接入。行 = `instance.schema`。列：实例.库、ODS（Binlog）、ODS（数仓）。每格 `ok · failed · skipped · total · enabled`（failed 橙、skipped 蓝）。ODS（Binlog）取上一小时 `binlog_load`，`enabled` 为 enabled 表数。ODS（数仓）取上一小时 `ods_load`，`enabled` 为已启用 ODS（数仓）配置数。空态「无数据」 |

**接入数据量口径**

国内 CDC 控制台的接入数据量取 ODS（Binlog）成功加载 `rows_hint`。海外链路按同一口径落地，不把运行成功次数当成行数。

| 来源 | 能否产生接入数据量 |
| --- | --- |
| Airflow | 能给出 DagRun 成功 / 失败 / 运行中 / 未运行，不能给出行数 |
| dbt | `run_results.json` 只用于加载内容核验。Databricks 上 `rows_affected` 不稳定，不作口径 |
| Databricks ODS 加载 | 能。加载成功后读取本次写入行数并回写 Manager `rows_hint` |
| S3 `done.json` | 只有 `file_count`、`total_bytes`，没有行数 |

回写规则：

1. ODS 加载结束回写加载记录。成功写入 `rows_hint` 并进入曲线。失败、跳过写状态，`rows_hint` 为空，不进入曲线。运行中、未运行不写记录。
2. CDC 同步计 ODS（Binlog）成功加载行数。ODS（数仓）多 mode 不计入，避免同一源表重复累计。
3. 湖仓同步 / 二三方采集计对应 ODS 成功加载行数。
4. 空分区成功且写入 0 行时记 `0`，曲线保留该点。
5. 前端不 `COUNT` 仓内表，不把 `file_count` 或 `total_bytes` 换算成行数。
6. Manager 未回写行数时，接入数据量 Tab 显示「暂无接入数据量」，不画假趋势。

`GET /api/v1/status/ingest-volume`：`from_hour` / `to_hour` 必填，可选 `ingest_type`、`instance`、`schema`、`table`、`job_id`。最长 31 天；不超过 7 天按小时，否则按日。只汇总成功加载的 `rows_hint`。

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

**详情**：名称、role、实例、库；按实际态展示暂停/恢复/停止/重启。删除须输全名，并引导优先停用库。**所属库仍启用则 409** `downstream_refs`**，弹窗提醒先停用库。** 状态卡：state、healthy、worker、tasks、error 可复制。配置 JSON 只读脱敏。高级「编辑配置」二次确认 PUT；secret 留空=不改，禁止提交 `*`**。「打开接入详情」仅 role ≠ `schema_sink` 且有 `schema_name` 时展示。instance 共享 Source 在成员库详情中只读，运维动作到 Connector 列表对共享 Connector 本身执行。

### 5.8 落地就绪 `/readiness`

标题「落地就绪」。CDC 对齐原 CDC 控制台 5.8，并增加目录 done 状态。湖仓同步 / 二三方采集仍按 done 观测。主按钮：CDC Tab 为「刷新状态」，其它就绪为「刷新观测」。

Tab：**CDC 表就绪** / **CDC Schema 就绪** / **其它就绪**。

查询拼 `from_hour` / `to_hour` 或 `from_partition` / `to_partition`。小时任务最长 168 小时；日任务最长 31 天；周任务最长 12 周；月任务最长 12 个月。

#### 5.8.1 CDC 表就绪

仅 CDC。筛选与列对齐原 CDC：开始–结束、实例 / 库 / 表、落地就绪是/否。列：表、⓪ Connector、① 消费三 Tag、② quiet window、**落地就绪**、**ODS（binlog）**、检查次数、详情。

落地就绪用目录 done 文件状态表示，状态取值同下表。原就绪判定通过后，Manager 推送该表该小时 S3 done；推送成功即更新落地就绪。未过原判定不得推送 done。

详情抽屉展开全部判定字段与 done 字段，禁止只给一个布尔。链同表 CDC 消费延迟、调度运行与加载记录。

`GET /api/v1/status/readiness?...`。刷新走 `POST /api/v1/status/readiness/evaluate`，通过后推送 done。禁止 finalize。

#### 5.8.2 CDC Schema 就绪

仅 CDC。对齐原 CDC Schema 就绪，并增加落地就绪列。筛选：开始–结束、实例、落地就绪是/否。列：实例、⓪、①、② quiet、**Schema 就绪**、**落地就绪**、检查次数、详情。

原 Schema 就绪判定通过后推送 Schema 目录 done；推送成功即更新落地就绪。详情链 Schema Topic CDC 消费延迟。`GET /api/v1/status/schema-readiness?...`。

业务 done 不代替 Schema done；Schema done 不证明业务小时完整。两侧分开展示。

#### 5.8.3 其它就绪

湖仓同步 / 二三方采集。本 Tab 是 **S3 done 观测**。筛选：开始–结束、类型、任务 / 表、done 状态。类型为湖仓同步 / 二三方采集。小时任务用日期 + 小时；日 / 周任务用日期；月任务用年月。`waiting` 与 `missing` 以后端返回为准，超时阈值取 Manager `DONE_WAIT_TIMEOUT`，页面不本地推算。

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

详情抽屉展开全部观测字段：bucket、key、`partition_key`、timezone、revision、file_count、total_bytes、completed_at、etag、校验说明、对应 DagRun。链到同任务调度运行与加载记录。禁止只给一个布尔。

`revision` 首次为 1，修订递增，不等于 Airflow try 次数。观测到 done 后对象增删或 ETag / revision 变化，状态为 `invalid`，对应 ODS 运行不得显示成功。刷新观测：`POST /status/done/refresh`，只读 done，不写 done。

### 5.9 CDC 消费延迟 `/offsets`

仅服务 CDC。侧栏与页标题为「CDC 消费延迟」。页面按国内 CDC 控制台 PRD §5.9 **原样保留，不做能力变更**。位点用于排障，不作为 ODS 放行条件。

Tab：**Table Topic** / **Schema Topic** / **Binlog 消费**（资源 `tab.offsets.kafka` / `tab.offsets.schema` / `tab.offsets.binlog`）。路由可带 `?tab=schema`。

筛选栏**最前**为 **开始–结束**（`PARTITION_TIMEZONE` 日期 + 小时，默认上一整点到当前整点）。

| Tab | 筛选 | 查询 | 采集 |
| --- | --- | --- | --- |
| Table Topic | 实例 + 库**必选**，表可选 | `GET /status/offsets?instance=&schema=&table?&from&to&limit` | `POST /status/offsets/collect` |
| Schema Topic | 仅实例**必选** | `GET /status/offsets?instance=&kind=schema_sink&from&to&limit` | 同上（全量采集含 schema_sink） |
| Binlog 消费 | 实例 + 库**必选**；**角色** `source` / `source_init` | `GET /status/binlog-offsets?...` | `POST /status/binlog-offsets/collect` |

`limit` 前端固定传 **2000**（后端默认 2000，上限 10000），公用分页走前端切片。位点时序历史保留 `OFFSET_HISTORY_RETENTION_DAYS`（默认 **30 天**），清理为天级作业。

Table Topic 列：`topic`、`p`、`group`、`state`、`committed / high`、`lag`（>0 橙）、`collect_ts`。

Schema Topic 列：实例、`topic`（`cdc.{instance}`）、`p`、`group`、`state`、`committed / high`、`lag`、`collect_ts`。

空态边界：Table Topic / Binlog 未选实例 / 库时，仅在真实空表状态显示「请选择实例和库后点击查询」；Schema Topic 未选实例时显示「请选择实例后点击查询（topic=cdc.{instance}）」；不在表格下额外显示示例脚注。

Binlog 列：`connector`、角色、消费位点 (`file:pos`)、源库位点 (`file:pos`)、落后字节（`source_init` 为 —）、事件时间、状态、`collect_ts`。

### 5.10 调度运行 `/runs`

标题「调度运行」。展示本服务已登记 DAG 的 Airflow 运行，不是 Airflow 全集群浏览器。

**筛选**：开始–结束、接入类型、任务、DAG、运行状态（queued / running / success / failed）、类型。类型筛选项为 `schema_load` / `binlog_load` / `ods_load`。

| 列 | 内容 |
| --- | --- |
| DAG | 主文 `dag_id`。表级任务副文为 ODS 表名。CDC Schema 任务是实例级任务，副文为 `{instance}` |
| 运行 | `run_id` |
| 责任分区 | `partition_key` → 分区时区窗口 |
| 类型 | `schema_load` / `binlog_load` / `ods_load` |
| 状态 | 色 + 文案 |
| 开始 / 结束 | 分区时区 |
| 操作 | 详情、打开 Airflow（`ops_url` 由后端返回，前端禁止硬编码域名） |

DAG类型：

| `run_kind` | 覆盖范围 | DAG 命名 |
| --- | --- | --- |
| `schema_load` | CDC Schema：done 就绪后采集 | `{instance}.schema` |
| `binlog_load` | CDC 表级：done 就绪后演进并加载 ODS（binlog） | `{binlog表}` |
| `ods_load` | 入湖加载。二三方采集：done 就绪后建模加载；湖仓同步：抽取、发布 done、就绪后建模加载；CDC 数仓：先 `run_ods_schema_evolve` 再 `run_dbt_ods_load`，一 mode 一条 | 数仓表名。CDC 数仓 DAG 依赖 `{instance}.schema` 与对应 `{binlog表}` |

**运行详情**：DagRun 状态、conf 中的 `partition_key`；CDC 同时展示 `hour` 与 `schema_hour`（可与业务小时不同）。Task 列表（task_id、状态、try、起止、日志外链）。失败 Task 展示错误摘要，并展示该 run 的 try 次数是否已用尽配置的失败重跑。不提供「按该分区补数」。失败重跑由 Airflow 按任务配置自动执行，控制台不提供手工 Clear。

前端不提供 Clear / Mark Success / 删除 DagRun。表级写入行数见加载记录。

### 5.10.1 加载记录 `/loads`

标题「加载记录」。无主按钮。页面只读，无新建、无编辑、无删除。重跑、Clear 在调度运行与 Airflow 完成。

Databricks ODS 加载结束后回写 Manager。记录用于观测与行数汇总，不作跳过或下游放行条件。放行仍看 S3 `done.json` 与调度运行。

**筛选**：开始–结束按分区时区，可空表示不限。小时跨度上限 168 小时；日任务最长 31 天；周任务最长 12 周；月任务最长 12 个月。超过上限给 Alert。接入任务类型为全部 / CDC 同步 / 湖仓同步 / 二三方采集。类型为全部、湖仓同步或二三方采集时再筛任务；CDC 再筛实例 / 库 / 表。换类型清空不匹配的下游筛选。另有层、状态，并提供重置。

`GET /api/v1/status/load-records?ingest_type=&job_id=&instance=&schema=&table=&layer=&from_partition=&to_partition=&status=&limit=&offset=`

`limit` 默认 200，上限 2000。响应 `total` 为过滤后总条数，本页用后端翻页。

`status`：`ok`（绿） / `failed`（橙） / `skipped`（灰）。

`layer`：CDC 为 `binlog`（Binlog）与 `ods`（ODS）。CDC 数仓各 mode 记为 `ods`。湖仓同步 / 二三方采集为 `ods`（ODS）。

| 列 | 内容 |
| --- | --- |
| 对象 | CDC 主文源表，副文 `instance.schema`。湖仓同步 / 二三方采集主文任务名，副文接入类型 |
| 接入类型 | CDC 同步 / 湖仓同步 / 二三方采集 |
| 层 | CDC 为 `Binlog` / `ODS`。湖仓同步 / 二三方采集为 `ODS` |
| 分区 | `partition_key`。小时为 `yyyyMMddHH`，日 / 周为 `yyyyMMdd`，月为 `yyyyMM` |
| 状态 | `ok` / `failed` / `skipped` |
| 行数 | 成功为 `rows_hint`；空分区成功为 `0`；失败、跳过为「—」 |
| 写入 | `loaded_at`（分区时区） |
| 操作 | 「调度运行」，进入对应 DagRun 详情 |

`count=0` 中性「无加载记录」。

### 5.11 Schema 模块

侧栏独立分组，三个列表页 + 列详情抽屉 + 源/仓对照 + 变更历史。

CDC 共同规则对齐国内：实例必选；库在清单 / 对照 / 历史必选；点查询才请求；库级 latest 默认 `include_columns=false`。

差异：

- 仓内结构查询 Databricks，不是 StarRocks。
- 不展示存量 STG Tab。
- 仓内结构 Tab：**CDC（Binlog）** / **CDC（ODS）** / **其它（ODS）**。CDC（Binlog）保留原 CDC 仓内 ODS（binlog），筛选实例、库必选，表可空，有重置 + 分页，点查询才过滤。CDC（ODS）保留原 CDC 控制台仓内 ODS（数仓）结构，只列 CDC 数仓表。其它（ODS）只列湖仓同步 / 二三方采集仓表。
- CDC 数仓按 `src_table` + `mode` 对齐，表名 `ods_cdc_{schema}__{table}_{instance}_{mode}`。其它（ODS）列表用类型列区分湖仓同步 / 二三方采集。
- 物理表名只读：由后端返回 `catalog.schema.table`，前端不拼 StarRocks 库名。catalog 与 schema 分段展示，例如 `starhub.ods.ods_cdc_...`。
- CDC Schema 元数据仍引用 `cdc_schema_history` + `cdc_schema_latest`。湖仓同步 / 二三方采集的 Schema 写入后端库 `job_schema_latest` / `job_schema_history`，页面不暴露 Manager 就绪字段。

CDC 源表结构、对照、CDC 变更历史的列与交互对齐国内 CDC Schema 模块，去掉 STG / Dataphin / 就绪任务列。CDC 源表结构列：表、表描述、接入、Schema 快照、主键、最近 DDL。未接入表的「对照仓内」置灰。源 / 仓对照列：源字段名、源类型、注释、CDC（Binlog）类型、CDC（ODS）类型；可展开技术列。CDC 变更历史源变更列：时间、表、DDL、演进、注释同步、note、binlog；仓内演进按 CDC（Binlog）/ CDC（ODS）分层，不出现存量 STG。选中未接入表时仓内演进置灰。CDC 源表结构、CDC 变更历史、CDC Connector 模板仅 CDC 使用。

#### 5.11.1 湖仓同步 / 二三方采集 Schema 注册与自动建模

提交接入时，Manager 把列定义写入后端库，不依赖前端再次解析。

| 类型 | 注册来源 |
| --- | --- |
| 二三方采集 | 创建入湖任务接口提交的列 |
| 湖仓同步 | 输出字段映射后的列 |

`job_schema_latest` 保存当前列、版本、注册时间。列集合变化时写入 `job_schema_history`。详情 Schema Tab 读 latest。

审批通过后，Airflow `ods_load` 读取已注册 Schema：

1. 目标表不存在：按注册列、分区列自动建 Databricks 表。`pk_columns` 非空时写入主键约束；为空则建无主键表。
2. 目标表已存在且仅新增列：自动加列。
3. 删列、改类型、改主键：失败并告警，不静默改表。湖仓同步 / 二三方采集从有主键改为空、或从空改为有主键，同样视为改主键。

仓内结构三个 Tab 的「建模」列均为已建模 / 未建模。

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

筛选：类型（全部 / 湖仓同步 / 二三方采集）、任务。改类型只刷新任务下拉，点查询才过滤列表。有重置。

| 列 | 内容 |
| --- | --- |
| 任务 | 任务名 |
| 类型 | 湖仓同步 / 二三方采集 |
| 仓内表 | `catalog.schema.table` |
| 建模 | 已建模 / 未建模 |
| 主键 | `pk_columns` |
| 分区保留 | `partition_live_number` |
| 操作 | 列详情 |

CDC 列详情展示仓内列。湖仓同步 / 二三方采集列详情对照已注册 Schema 与仓内实际列：字段名、注册类型、仓内类型、可空、注释。未建模时仓内类型为「—」。

### 5.12 CDC Connector 模板 `/templates`

对齐国内。系统模板角色扩展为海外 Sink：`source` / `source_instance` / `source_init` / `sink` / `schema_sink`。`sink` 渲染 `kafka2s3`，业务 `format.class` 为 Parquet。自定义模板不参与新建接入。secret 只允许 `${placeholder}`。

### 5.13 告警 `/alerts`

对齐国内告警列表：级别、投递状态、时间、标题、对象、详情。一期告警来源：Connector 失败、done 超时缺失、done 校验失败、Airflow DAG 失败、湖仓同步抽取失败。前端不提供手工补发通道配置页。告警只来自当前数据中心。

### 5.14 审计 `/audit`

对齐国内。筛选最前为开始–结束（分区时区）。列：时间、操作人、action、target、detail。

### 5.15 湖仓引擎 `/sql-engine`

仅 admin。配置当前数据中心 Databricks 湖仓引擎，供仓内 Schema 查询与自动建模使用。

| 字段 | 规则 |
| --- | --- |
| 引擎类型 | 一期固定 `databricks_warehouse` |
| Workspace URL | 必填 |
| Warehouse ID | 必填 |
| Token | 只写不读；编辑留空=不改 |

主按钮「保存」「探测」。探测：`POST /api/v1/sql-engine/probe`。未配置时，仓内结构查询返回 503，页顶 Alert「湖仓引擎未配置」。前端不提供 SQL 查询台。

### 5.16 健康 `/health`

当前数据中心 `GET /health` → `{ status, timezone, region, env }`。页面信息卡：status、region、env、timezone、Connector status 循环。Airflow / S3 / Databricks 连通卡仅当响应含对应字段时展示；字段缺失则不渲染该卡，禁止前端写死 ok。不展示约定长文。切换数据中心后本页展示目标 Manager 健康信息。

### 5.17 操作审批、角色与权限

对齐国内：危险写操作可配置审批；普通用户默认可见 + 需审批；admin 不可配置。审批通过后系统立即执行原操作。HTTP 202 `approval_required` 时前端提示已提交审批。

**接入审批**：接入提交后自动生成，类型为「接入发布」。通过后才创建 Connector / 登记 DAG / 将任务置为启用。驳回后任务保持未启用，运行状态为已驳回；提交人修改后重新提交，再次进入待审批。

角色增加 **数据治理**（`data_governance`）：可配置本区唯一 S3 源与各数据中心公共数仓 JDBC 源，默认不可发布接入。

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
| 切换数据中心 | 用户角标 Region 下拉选择目标数据中心；成功后回到控制台 |
| 刷新观测 / 采集 offset | 轻确认 |
| 配置 PUT | 禁止 `***` |
| 更新系统模板 | 二次确认：只影响此后新建接入 |

写操作 loading、防重复。普通失败 Toast 展示 `detail`。**409** `detail.code=downstream_refs`：失败弹窗展示 `message` + `refs`。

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

湖仓同步列表运行状态：最近抽取 DagRun `running` 或最近一次 `success` → 运行中；`failed` → 失败；无 run → 等待调度。抽取失败优先于入湖失败。

待审批 → 待审批（蓝）。已驳回 → 已驳回（橙）。

二三方采集：无采集运行时，启用=已登记（绿），停用=已停用（橙）。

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
审批未过 → 待审批
审批驳回 → 已驳回
enabled=0 → 已停用
CDC 同步：effective Source + Sink 聚合，规则同国内接入列表
湖仓同步：抽取失败优先于入湖失败
二三方采集：以最近分区 done + ODS 运行展示，不虚构 Connector 状态
```

---

## 8. 接口

前端只调**当前数据中心** `star-hub-manager`。下列为一期契约；路径风格对齐 CDC `/api/v1`。`ingest_type` 为 `cdc` / `jdbc` / `api`：`jdbc` 表示湖仓同步，`api` 表示二三方采集。删除 `s3`。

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
| CDC 初始化 | POST | `/api/v1/instances/{name}/schemas/{schema}/snapshot`，`tables` 必须明确指定至少一张表 |
| 接入队列 | GET | `/api/v1/jobs/{job_id}/onboard-tasks` |
| 取消队列 | POST | `/api/v1/jobs/{job_id}/onboard-tasks/{id}/cancel` |
| 湖仓同步解析 Schema | POST | `/api/v1/jdbc-sources/{region}/describe`（表单：`table`+可选 `columns`+`where`，返回列与 `primary_keys`；SQL：`sql`，先替换窗口宏再按 `WHERE 1=0` 执行。SQL 跨库则 400） |
| 湖仓表 | PUT | `/api/v1/jobs/{job_id}/ods-target`（湖仓同步 / 二三方采集：`pk_columns`、`partition_live_number`） |
| 湖仓同步语法校验 | POST | `/api/v1/jdbc-sources/{region}/validate`（表单：`table`+`where`；SQL：`sql`。SQL 跨库则 400） |
| 湖仓同步表清单 | GET | `/api/v1/jdbc-sources/{region}/tables` |
| 二三方采集创建入湖任务 | POST | `/api/v1/collect/jobs`（采集系统调用；绑定本区唯一 S3） |
| 二三方采集 push 数据 | POST | `/api/v1/collect/jobs/{job_id}/partitions/{partition_key}/push`（Manager 写 S3；分区完成后发布 done） |
| 湖仓引擎 | GET/PUT | `/api/v1/sql-engine` |
| 湖仓引擎探测 | POST | `/api/v1/sql-engine/probe` |
| MySQL 实例 | GET/POST | `/api/v1/instances` |
| MySQL 实例 | GET/PUT/DELETE | `/api/v1/instances/{name}` |
| 公共数仓 | GET/POST | `/api/v1/jdbc-sources`（按 region 至多一条，到库级别） |
| 公共数仓 | GET/PUT/DELETE | `/api/v1/jdbc-sources/{region}` |
| 公共数仓探测 | POST | `/api/v1/jdbc-sources/{region}/probe` |
| 更新调度 | PUT | `/api/v1/jobs/{job_id}/schedule`（`run_at`、`retries_by_kind`；频率创建后不可改） |
| 管理接入表 | PATCH | `/api/v1/instances/{name}/schemas/{schema}/tables`（`add` / `remove` / `ods_tables`） |
| ODS（数仓） | GET | `/api/v1/instances/{name}/schemas/{schema}/dwd-tables` |
| ODS（数仓） | POST | `/api/v1/instances/{name}/schemas/{schema}/dwd-tables/batch` |
| ODS（数仓） | PUT/DELETE | `/api/v1/instances/{name}/schemas/{schema}/dwd-tables/{table}/{mode}` |
| 仓 catalog | GET | `/api/v1/schema/warehouse/catalog`（固化 `catalog`、CDC binlog `schema` 与 ODS `schema`） |
| S3 源 | GET/POST | `/api/v1/s3-sources`（一个 Manager 至多一条；POST 仅在尚未配置时允许） |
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
| 接入数据量 | GET | `/api/v1/status/ingest-volume`（`from_hour` / `to_hour` 必填，`ingest_type` / `instance` / `schema` / `table` / `job_id` 可选） |
| ODS 加载总览 | GET | `/api/v1/status/load-summary`（默认上一小时；按 `instance.schema` 分 ODS（Binlog）/ ODS（数仓），格内 `ok` / `failed` / `skipped` / `total` / `enabled`） |
| DAG 列表 | GET | `/api/v1/dags?job_id=` |
| 运行列表 | GET | `/api/v1/runs` |
| 运行详情 | GET | `/api/v1/runs/{dag_id}/{run_id}` |
| 加载记录 | GET | `/api/v1/status/load-records`（`ingest_type` / `job_id` / `instance` / `schema` / `table` / `layer` / `from_partition` / `to_partition` / `status` / `limit` 默认 200 上限 2000 / `offset`） |
| 源库清单 | GET | `/api/v1/schema/mysql/databases?instance=` |
| 源 Schema | GET | `/api/v1/schema/mysql/latest`、`/mysql/history` |
| 仓 Schema | GET | `/api/v1/schema/warehouse/ods/latest`、`/history` |
| 任务 Schema | GET | `/api/v1/jobs/{job_id}/schema`（湖仓同步 / 二三方采集已注册 latest） |
| 任务 Schema 历史 | GET | `/api/v1/jobs/{job_id}/schema/history` |
| ODS 仓 Schema | GET | `/api/v1/schema/warehouse/jobs?ingest_type=&job_id=`。`ingest_type` 为 `cdc` / `jdbc` / `api`，含 CDC 数仓表 |
| 告警 | GET | `/api/v1/alerts` |
| 审批 | GET | `/api/v1/approvals` |
| 审批通过 / 驳回 | POST | `/api/v1/approvals/{id}/approve`、`/reject` |
| 审计 | GET | `/api/v1/audit` |
| 探活 | GET | `/health` |

前端**不调用**：Connect REST、Airflow REST、S3、Databricks、国内 `/status/readiness`、`/finalize`、删除加载记录、`/dataphin/`*、二三方采集创建与 push 接口。二三方采集创建与 push 仅供采集系统调用。加载记录只读查询 `GET /status/load-records`。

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
| 多数据中心 | 用户角标 Region 下拉可切换已配置数据中心；切换后请求、时区、任务、数据源均属目标 Manager；Manager 不可达则留在原数据中心 |
| 新建接入 | 仅 CDC 同步、湖仓同步可在控制台提交；CDC 走选表；ODS 目标必填；无 S3 接入类型；无二三方采集新建表单 |
| S3 源 | 新建接入不展示 S3 源。提交由后端绑定本区唯一 S3，不可下拉选择、不可手填 bucket。一个 Manager 只有一个 S3。全部任务写该 S3 |
| 不入湖 | 页面无「不入湖」。不登记 `done_ready` DAG。无跨区导出 / 导入 |
| 任务名 | 湖仓同步 / 二三方采集无任务名输入，提交后任务名等于数仓 ODS 表名；CDC 任务名为 `{instance}.{schema}`。湖仓同步新建调度配置不展示任务名与 `partition_key` |
| Airflow 命名 | DAG id 符合 §5.2.8；调度运行列表副文展示新 DAG id |
| done 就绪 | 由合并 DAG 内的 done 检测与落地就绪任务完成。CDC 原就绪判定通过后推送 done，推送成功更新落地就绪 |
| 分类型重跑 | 同一接入的频率与运行时间一致；各 `run_kind` 的重跑次数与间隔可不同 |
| CDC 数仓 | CDC 可为一表配置多个 mode；每个 mode 一条数仓表名 DAG；binlog 加载为 `{binlog表}` |
| 管理接入表 | 已接入 / 排队中不可再勾；可手工应用表名；待添加表可配 ODS（数仓）；提交加入队列 |
| 新建 ODS（数仓） | 可一次多表创建；已配置模式不可再选；编辑 / 删除对齐原 CDC；无 Dataphin 就绪列 |
| 湖仓同步范围 | 只能选其它数据中心 region 与表；schema 只读取该 region 已配置库；不可选本区 region |
| 湖仓同步 SQL | 跨库关联查询校验失败，不得进入映射 |
| 湖仓同步两模式 | 表单字段默认全选；WHERE / SQL 未通过语法校验不得进入映射；函数列未填输出字段名不得提交 |
| 湖仓同步增量 | `incr` 表单展示最终 SQL，含增量字段时间窗口宏；Airflow 按 `partition_key` 注入 `window_start` / `window_end`；SQL 模式 `incr` 须含增量字段与这两个宏；解析前先替换宏 |
| 湖仓同步 ODS 名 | `ods_jdbc_{src_schema}__{src_table}_{src_region}_{mod}`。`incr` 为 hi/di/wi/mi，`full` 为 hf/df/wf/mf。表名只读 |
| 二三方采集 | 采集系统通过接口创建入湖任务并 push 数据；Manager 写本区 S3 并发布 done；采集系统不直接写 S3 |
| 湖仓表 | 湖仓同步 / 二三方采集须填 `partition_live_number`；`pk_columns` 可空；湖仓同步表单自动填源表主键且可改可清空 |
| 入湖 catalog / schema | CDC（binlog）与 ODS 的 catalog / schema 均只读固化；无 `business_db` 下拉 |
| Schema 注册 | 湖仓同步 / 二三方采集提交后详情 Schema Tab 展示后端已注册列；湖仓同步为输出字段 |
| 自动建模 | `ods_load` 按已注册 Schema 建表或加列；仓内结构其它（ODS）Tab 可查看建模状态与列 |
| 仓内结构 | Tab 为 CDC（Binlog）/ CDC（ODS）/ 其它（ODS）。CDC（Binlog）与 CDC（ODS）的实例、库必选，点查询才过滤；建模列为已建模 / 未建模 |
| 落地就绪 Tab | 标签为 CDC 表就绪 / CDC Schema 就绪 / 其它就绪 |
| 调度任务名 | 调度 Tab 与调度运行列表主文为 `dag_id`。表级副文为 ODS 表名。CDC Schema 任务为实例级，副文为 `{instance}` |
| 调度 Tab | 只展示已登记 DAG，不展示 DagRun。操作仅打开 Airflow。查看运行与补数在 Airflow 完成 |
| 路径 | 湖仓同步 / API / Crawler 路径含 `incr|full`，规范见 §5.2.6；`partition_key` 随调度频率变化 |
| 周调度 | 可选 weekly，须配置星期与时刻；周 `partition_key` 为当周周一 `yyyyMMdd` |
| 运行时间 | 各频率须配置运行时间点，使用时间控件；`hourly` 选分钟，其它频率选 `HH:mm` |
| 数据标注 | 无分级分类菜单、页面、详情 Tab、延后标注与 classify 接口 |
| 接入审批 | 提交后生成接入审批；通过前不创建 Connector、不登记 DAG |
| 湖仓引擎 | 未配置湖仓引擎时仓内结构查询失败并提示 |
| 公共数仓 | 管理员 / 数据治理按 region 配置到库级别；同一 region 不可登记两条；普通用户只读 |
| S3 源登记 | 管理员 / 数据治理可配置本区唯一 S3；已存在时不可再建第二条 |
| 调度重跑 | 三类接入的频率与运行时间作用于全部 Airflow DAG；失败重跑按 DAG类型配置；失败 run 详情可见 try 与该类型配置次数 |
| 列表双状态 | 运行状态与上一分区落地分列；CDC Schema Sink 失败不把运行打成失败 |
| CDC 启用 | 已停用库启用须重新选表；实例与库名锁定 |
| CDC 按表初始化 | 新建、启用、管理加表均默认「是」；混选仅初始化「是」的表；全选「否」不启动快照，仍接入增量 |
| 落地就绪 | CDC 表就绪 / Schema 就绪保留原 Signal 列，落地就绪显示目录 done 状态；其它就绪缺 done 显示等待或缺失，不显示空分区成功 |
| CDC 入湖 | Schema done 缺失或未核验时，ODS 不得显示成功 |
| 调度运行 | 类型筛选项为 `schema_load` / `binlog_load` / `ods_load`；列表表头为 DAG；能看到 `partition_key`、CDC `hour` / `schema_hour`、状态、Airflow 外链。调度 Tab 不提供查看运行与触发补数，运行详情不提供触发补数 |
| 加载记录 | 侧栏位于调度运行之后。只读，无新建、编辑、删除，无说明列。可按接入类型筛选；CDC 可筛实例 / 库 / 表，湖仓同步 / 二三方采集可筛任务。CDC 层为 Binlog / ODS。分区列为 `yyyyMMddHH` / `yyyyMMdd` / `yyyyMM`。成功展示 `rows_hint`，失败与跳过行数为「—」。行内可进入对应调度运行 |
| CDC 表初始化 | 列表「更多」和详情页头均无初始化入口；仅在「表」页签勾选源表后批量触发或行内单表触发；未勾选时批量按钮禁用，队列中的表不可再触发 |
| 接入排版 | 湖仓同步按数据源、数据集、调度分段；步骤 1 另有基础信息。三列对齐，抽取 SQL 跨列。新建表单无 S3 源、无接入路径、无「不入湖」 |
| 接入筛选 | 选定类型后数据源下拉只保留对应源；换类型清空不匹配的数据源 |
| CDC 菜单 | 侧栏顺序为数据源、接入任务，CDC 消费延迟、落地就绪、调度运行、加载记录，CDC 变更历史、仓内结构；湖仓引擎与 CDC Connector 模板在菜单尾部 |
| done 状态 | `waiting` 为未超时等待；`missing` 为超时仍无 done |
| 湖仓同步抽取 | 由 Airflow 调度执行，控制台列表和详情均不提供手动抽取入口 |
| 密钥 | 任何详情 / 编辑不回显密码或 secret 明文 |
| 权限 | 无菜单权限进 `/403`；写操作按资源显隐；需审批时走审批流 |
| 时区 | 筛选、列、详情均按当前数据中心 `PARTITION_TIMEZONE`；不出现手填 `partition_key` |
| 不做项 | 无 Dataphin、无 OSS、无 StarRocks 湖仓、无 finalize、无 DWS/ADS 菜单、无爬虫 IDE、无 S3 接入、无不入湖、无数据标注 |
| 控制台 | 数字卡为接入任务与上一周期统计。接入任务分类行可跳转列表并带类型过滤。上一周期统计标题只展示上一小时窗口。无接入任务列表、无上一分区接入汇总。Tab 为接入数据量、上一小时 CDC 任务状态。后者表内为实例.库与 ODS（Binlog）/ ODS（数仓）两列，格内为 ok / failed / skipped / total / enabled。接入数据量可按接入任务类型筛选。无行数回写时不画假趋势。小时任务整点后 30 分钟内不误报上一分区 done 缺失 |
| 概览状态卡 | CDC 为 Connector、enabled 表、Schema done、Schema 加载、Binlog 加载、ODS 加载。湖仓同步为抽取、数据抽取、ODS 加载。二三方采集为登记、数据抽取、ODS 加载。调度 Tab 展示只读存储 Bucket |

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
| `menu.loads` | menu | 加载记录 |
| `menu.alerts` | menu | 告警通知 |
| `module.schema` | module | Schema |
| `menu.schema.mysql` | menu | CDC 源表结构 |
| `menu.schema.warehouse` | menu | 仓内结构 |
| `menu.schema.history` | menu | CDC 变更历史 |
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
| `tab.sources.jdbc` | tab | 公共数仓 |
| `tab.sources.s3` | tab | S3 源 |
| `tab.offsets.kafka` | tab | Table Topic |
| `tab.offsets.schema` | tab | Schema Topic |
| `tab.offsets.binlog` | tab | Binlog 消费 |

写动作 `action.*` 默认需审批，与设计文档 §11、后端资源目录保持一致。只读 `action.*.query` 只控制可见，不走审批。
