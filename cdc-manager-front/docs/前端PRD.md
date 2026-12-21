# cdc-manager 前端产品需求文档

| 项 | 内容 |
| --- | --- |
| 产品 | CDC 控制台 |
| 视觉与交互参照 | [RootData 关键词采集自助工具原型](https://keyword-crawler-prototype-2.vercel.app/) |
| 后端 | `cdc-manager` `/api/v1/*`；成功体即 JSON；失败 `{ "detail" }`（字符串或 `downstream_refs` 对象） |
| 时区 | **`PARTITION_TIMEZONE`（IANA）**；国内 Dataphin 常用 `Asia/Shanghai`，美东 `America/New_York`。业务小时 / OSS `hr=` / Sink `timezone` 与此相同。控制面 DATETIME 仍存 UTC；**API 绝对时间出参按 `PARTITION_TIMEZONE` 转换**（ISO8601 带偏移量），前端按该时区展示与筛选 |
| 交付 | **一次做完**，不分阶段；下列页面、弹层、全局能力同迭代上线 |
| 版本 | v2.64（2026-12-02，落地就绪 / 消费延迟分 Tab；表级 init 门闸对齐） |
| 高保真稿 | 用浏览器打开同目录 [`前端PRD.html`](./前端PRD.html)（交互式 HTML，**不用 Canvas**） |

CDC 对象不要一对一抄采集任务字段。对照的是 **框架、密度、双状态表、新建弹层、详情分区、控制台、Schema 三页**。

---

## 本版变更（v2.64）

对齐双 connector 下**表级 init 门闸**与实例级 Schema 旁路，同步 Vue、HTML 原型与下文 5.3 / 5.8 / 5.9 / 接口表。

| 面 | 本版要求 |
| --- | --- |
| 落地就绪 | 新增 Tab：**表就绪**（`tab.readiness.table`）/ **实例 Schema 就绪**（`tab.readiness.schema`）。表 Tab 沿用原筛选与三张统计卡；Schema Tab 筛开始–结束、实例、是否就绪，两张卡（实例数 / Schema 就绪），列按实例 + Signal⓪①② + `is_ready`，详情链 Schema Topic 消费延迟。刷新状态：表 Tab 可带库/表缩小评估；未带库表时后端顺带评 schema；Schema Tab 不带库/表。 |
| 消费延迟 | 新增 Tab：**Schema Topic**（`tab.offsets.schema`），位于 Kafka 与 Binlog 之间。仅实例必选；`GET /status/offsets?instance=&kind=schema_sink`（业务库/表忽略）。列含实例、topic（`cdc.{instance}`）、group、state、committed/high、lag。Kafka / Binlog 采集按钮与原行为不变；Schema Tab「立即采集」仍走 `POST /status/offsets/collect`（全量含 schema_sink）。 |
| init / 接入详情告警 | `snapshot_in_progress` 与结束小时门闸同口径（清单内且未落地）；**不**再整库强制 `all_landing_ready=false`。接入详情条件 Alert 文案改为「仅本轮表清单内未落地表暂不新锁存；同库未进清单可照常锁存」。 |
| 接入详情表搜索 | 落地 v2.59 规格：表 Tab / ODS Tab 本地搜索（300ms 防抖、匹配计数、搜索空态、表头全选仅当前页）；切任务重置，切 Tab / 轮询保留关键词。 |
| 存储口径（实现约束，非页面文案） | 实例 schema topic 位点继续写 `cdc_consumer_offset`，哨兵键 `src_schema=_schema_sink` / `src_table=_all`，**不拆表**。 |

## 上一版变更（v2.63）

按截图清理新建 ODS（数仓）弹层：删除选表搜索框上方的「搜索」可见标签（搜索框保留）、手工「应用」按钮旁校验说明、已选配置表下接口 / 模式 / 主键规则说明，以及底栏选表数量 / 主键必填静态提示。同步 Vue 前端、HTML 原型与 5.12 展示要求；前端已无搜索标签和底栏静态提示，本次清理原型对应残留。

保留搜索功能、已选计数、手工输入 / 应用按钮、模式 tooltip、配置项、取消 / 创建按钮及真实空态与错误提示；不更改接口请求、权限、审批和提交校验。删除的规则仅作为内部业务约束保留，不再展示为页面说明。

## 上一版变更（v2.62）

新建 / 编辑实例的连接字段下方删除整段静态说明：topic.prefix 的只读说明，以及编辑态的 Source 连接同步说明。同步清理 Vue 前端和 HTML 原型，并修改 5.5 的展示要求；保留字段、编辑密码留空提示、按钮、权限、提交校验和错误提示。topic.prefix 固定命名、后端同步连接等规则仅保留为内部约束。

## 上一版变更（v2.61）

继续按截图清理前端及 HTML 原型的静态说明，并同步下文展示要求；截图仅作为界面参照，不将其中技术说明当作新增功能指令。**内部业务 / 接口约束保留在 PRD 中，不代表需要在页面上显示。** 本版覆盖 v2.60 中关于独立 ODS evolve 提示的保留要求。

| 页面 / 区域 | 清理后的展示要求 |
| --- | --- |
| 接入任务 · 更多筛选 | 删除链接旁重复的「仅看上一小时未落地」说明；保留展开后的实际复选框及筛选逻辑 |
| 新建 / 启用接入 · 选表 | 删除未选库时的「请先填写库名……」静态空态、表下技术说明和「应用」按钮旁操作说明；保留选表搜索、手工输入、应用按钮、计数及实际加载失败 / 无候选表提示 |
| 新建 / 启用接入 · 已选配置 | 删除模式默认值、主键回源、track_columns 与组合审批说明段；保留配置项、模式 tooltip、未选表提示与提交校验 |
| 管理接入表 | 删除顶部「勾选待接入表……」说明段；保留列表、手工应用、已选配置、未标框底栏提示与入队操作 |
| 接入详情 · Dataphin / 表 / 接入队列 | 删除 Dataphin 三按钮旁的处理范围说明、批量初始化旁提示、队列表格上方串行 / 合并执行说明；保留按钮、禁用条件、表格、取消规则与实际错误 |
| 接入详情 · ODS（数仓）/ Schema | 删除 ODS 按钮旁多模式 / 自动入队说明，以及「复用 Schema 模块，已预填……」提示；保留 ODS 操作和 Schema 的源表清单 / 变更历史导航 |
| 独立 ODS（数仓） | 删除表格上方多模式、Dataphin 直读 MySQL 和 evolve 条件说明；不再保留独立页 evolve 静态提示 |
| 消费延迟 | 删除 HTML 原型表格下无条件显示的「未选实例/库时显示：请选择实例和库后点击查询。」示例说明；保留真实空表状态中的查询引导 |
| 源表结构 | 删除筛选下方「源表 N 张 · 已接入 N 张」汇总文案；保留表格内状态标签、筛选、列详情 / 变更历史和分页总数 |

仅调整展示，不改变 API、权限、审批、初始化、队列合并与 ODS 演进规则。v2.59 的任务详情表 / ODS 搜索已在 v2.64 补齐生产前端。

## 上一版变更（v2.60）

以当前 Vue 前端和本次截图为基准，对齐截图涉及的页面与新建接入交互。**截图是界面参照，不将截图内的接口说明当作新增指令。** 本版同步修改 PRD、HTML 原型与前端展示；仅移除下列静态说明 / 副文 / 卡片，不改变接口请求、权限、审批、初始化、落地与加载判定。

### 展示对齐与删除清单

| 页面 / 区域 | 本版展示要求 |
| --- | --- |
| 新建 / 启用接入 · 基础信息 | 字段标签为「增量 Source 模式」，采用同一行互斥按钮组「库级独立 / 实例共享」，不是下拉框；默认库级独立。保留并联动下方蓝色模式说明；删除库名 API、Connector 命名、server_id、Kafka / OSS 等长篇技术说明 |
| 新建 / 启用接入 · 底栏 | 删除「提交后 Connect 拉起……Dataphin……」说明；只保留右对齐的取消与提交 / 确认启用按钮 |
| 接入详情 · 标题下方 | 删除 server_id、创建时间、首屏 API 与 Tab 懒加载副文；保留返回、标题、操作按钮、停用标记及条件性初始化提示 |
| 接入详情 · 概览 | 保留状态数字卡、上一小时两层就绪卡和接入数据量图；删除图下接口 / 口径说明，以及整张「任务配置」「数据落地」卡片（含标题） |
| 控制台 | 删除顶部实时快照说明、接入数据量图下说明、底部 load-summary / OSS / STG 说明；保留统计、告警与接入任务列表、图表和分层汇总表 |
| 实例、接入任务列表 | 删除标题与业务内容之间的接入数量 / Connector / 查询规则说明块 |
| 独立 ODS（数仓） | 删除顶部必选范围、分区保留、模式变更、演进 / Dataphin 规则说明块；保留筛选标签、按钮与表格；evolve 条件静态提示在 v2.61 中继续删除 |
| 落地就绪 | 删除筛选与汇总卡之间的时间区间、count、all_landing_ready、snapshot_in_progress 与 Signal 等长摘要；保留三张统计卡、表格以及初始化 / missing_tables 条件告警 |
| 消费延迟、加载记录、告警通知 | 删除顶部接口、筛选、采集 / 分页 / 删除或只读规则说明块；保留 Tab、筛选、状态列、详情与操作确认 |
| 源表结构、仓内结构、变更历史 | 删除顶部接口、懒加载、类型、时间与演进规则说明块；保留筛选、Tab、表格、列详情、对照 / 历史入口及具体错误提示 |
| 操作审批 | 删除页头「待审批 N 项；通过后系统将立即执行原操作」及普通用户同位置副文；标题右侧保留状态筛选和刷新，下方直接展示审批列表。原型不再展示生产页没有的契约说明、统计或操作目录卡片 |
| 角色与权限 | 删除页头「统一维护角色、用户角色分配……」副文；保留角色管理 / 用户角色 / 角色权限 Tab 与功能。原型角色管理不再展示接口 / 数据模型说明卡片 |
| Connector 模板、审计日志 | 删除顶部系统模板 / Secret / 校验，以及审计接口 / 时区 / 操作人规则说明块；保留列表、筛选、编辑校验、详情与审计字段 |
| 服务健康 | 删除整张「约定」卡片（含标题）；只保留 status、timezone、Connector status 循环、ODS（Binlog）同库四张健康信息卡 |

**删除边界**：同时移除被删除文案对应的空容器与专属占位，内容自然上移。不得全局清空所有 `hint` / `spec`，不得删除表格列标题、筛选标签、模式选择蓝色 Alert、业务状态、空态、API 失败反馈、权限提醒、危险操作确认或其它未标框内容。技术规则仍在 PRD 中作为实现 / 验收约束保存，**不再要求把它们原样渲染成页面说明**。

**上一版搜索需求状态**：v2.59 的接入详情「表 / ODS（数仓）」Tab 搜索需求与原型继续保留；**v2.64 已在 `TaskDetailView` 落地**，不扩大到独立 ODS 页面。

## 上一版变更（v2.59）

接入任务详情内的 **表** 与 **ODS（数仓）** Tab 各增加一个表搜索框，便于在大量已接入表及多模式 ODS 配置中快速定位。v2.64 已在业务前端落地（见 5.3.1）；不扩展侧栏独立 ODS 页面或管理接入表弹层；顶栏全局搜索已移除。

| 面 | 对齐后口径 |
| --- | --- |
| 位置 | 两个 Tab 的列表顶部、现有操作区之前；始终显示，停用任务也可搜索 |
| 搜索范围 | 仅当前接入任务；表 Tab 搜源表名 / 表描述 / 关联 ODS 物理表名；ODS Tab 搜源表名 / ODS 物理表名 |
| 匹配 | 去除首尾空白、不区分大小写的字面子串匹配；输入 1 个字符即可生效，300ms 防抖，Enter 立即查询；支持一键清空 |
| 分页与分组 | 先过滤完整已加载列表，再分页；关键词变化回第 1 页；表 Tab 按源表分组匹配，保留命中源表的全部 ODS mode 行及合并单元格 |
| 安全与状态 | 两个 Tab 的关键词独立；切换 Tab 保留，切换任务或刷新页面重置；表搜索变化清空批量勾选，避免隐藏表被初始化 |
| 接口与权限 | 仅前端本地过滤，不新增接口 / 搜索权限 / 审批 Action，不触发源库探查或列详情查询；保留原操作权限与初始化限制 |

## 更早变更（v2.35）

相对 v2.34，增量 Source 从固定库级扩展为按 schema 选择的混合模式：

| 面 | 对齐后口径 |
| --- | --- |
| 选择粒度 | 新建/重新启用每个 schema 独立选择 `source_connector_mode=schema|instance`，默认 `schema`；实例级只是补充，不能在实例层统一强制 |
| 命名 | schema：`cdc2kafka-{instance}-{schema}`；instance：`cdc2kafka-{instance}` |
| 选型提示 | 高表量、高吞吐、反压风险库优先 schema；小库/中低流量库可共享。不能以 `table.include.list` 可容纳 2000+ 表为全面共享依据 |
| 运行态 | 列表与详情统一使用 `effective_source` + Sink；共享 Source 按 Connector 去重 |
| 运维权限 | schema 详情中的共享 Source 标记「实例共享」，不提供暂停/恢复/停止/重启/配置编辑等会影响其它库的动作 |
| 生命周期 | 已启用库不在线切换；停用共享成员只刷新聚合清单并保留 offsets，最后一个共享成员停用时只删除共享 Source、仍保留实例级 offsets |
| 模板 | 系统模板扩为 `source / source_instance / source_init / sink / schema_sink`；共享模板固定 `tasks.max=1` |

## 上一版变更（v2.34）

相对 v2.33，Dataphin 升级支持**基于计算模板的离线计算任务创建**，控制面从「手工在控制台建任务」改为「后台自动创建-提交-发布」：

| 面 | 对齐后口径 |
| --- | --- |
| 自动创建 | 新增库 / 启用库 / 新增 ODS（数仓）表由 `catalog` / `dwd_tables` 入队 `cdc_dataphin_task`（`pending`），后台 `drain` 线程按计算模板 Create-Submit-Publish；**创建前先探查同名节点**（精确目录 → 父目录 → 已记录 `file_id`），命中即复用 FileId，不重复 Create；`CreateBatchTask` 报 already exists 时再探查一次兜底 |
| 就绪开关 | `dataphin_ready()` = `enabled`；新增 `create_enabled`（五个 `DATAPHIN_TPL_*_ID` 齐全）与 `missing_templates`。`create_enabled=false` 时页顶 Alert 列出缺失模板 Id，入队类按钮禁用 |
| 双状态 | 列表新增**队列**列（`task.status`：排队中 / 创建中 / 已完成 / 失败 / 已取消，`error_message` 作 title）；原「状态」列改称**运维**（`ops_status`），两者独立展示 |
| 动作菜单 | 补 **重试**（`failed` / `cancelled` → `POST /dataphin/tasks/{id}/retry`）与 **入队创建**（就绪任务上下文 → `POST /dataphin/readiness/create`）；「创建」改为「**在控制台创建**」（无 `file_id` 且无 `node_id` 才出现），弹层降级为手工对照 |
| 复位语义 | 重试 / 重新入队把行复位 `pending` 并清空 `submit_id` / `ops_status` / `ops_synced_at`（避免「排队中」仍显示上次的「已发布」），**保留** `file_id` 与 `node_id`：FileId 供复用，NodeId 供下线判断与控制台深链 |
| 下线判断 | `ops_status ∈ {published, paused}`，或**有 `node_id` 而运维态尚未同步（空）**都算「生产节点仍在」，可下线；判断函数 `isPublishedInProd` 与后端 `_published_in_prod` 一致 |
| 补齐缺口 | 新增 **入队缺失并创建**：`POST /dataphin/tasks/sync` 加 `enqueue_missing=true`，反查范围收窄为 `enabled=1` 的库 / ODS 表，Dataphin 找不到的入队 `pending`；队列中仍 `pending` 的行**不被 sync 覆盖**（创建进度归 drain 所有） |
| 同步历史 | 文案与范围收紧为「已启用库 / ODS（数仓）」；未找到时的弹层引导点「入队缺失并创建」 |
| drain 语义 | `drain_dataphin_tasks` 返回值只计**成功发布**的条数，`stale running` 复位仅告警不计入；日志「dataphin tasks published」 |

## 上一版变更（v2.33）

相对 v2.32，**绝对时间不再按 UTC 出参、展示与筛选**，统一到 `PARTITION_TIMEZONE`：

| 面 | 对齐后口径 |
| --- | --- |
| 出参 | 后端 `dt_iso()` 把库内 UTC（naive 视为 UTC）与各类时间字符串统一 `astimezone(PARTITION_TIMEZONE)`，返回 ISO8601 带偏移量（如 `2026-08-13T17:52:11+08:00`）；`schema_query._as_iso`、就绪 `notes` 同口径。库内 DATETIME 仍存 UTC |
| 展示 | `formatUtc` / `formatUtcShort` 按 `/health.timezone`（= `PARTITION_TIMEZONE`）渲染 `YYYY-MM-DD HH:mm:ss` / `MM-DD HH:mm`，**不再拼 `UTC` 后缀**；展示时区由 `app` store 与服务健康页写入 |
| 文案 | 各列表页列头 / 说明去掉 `UTC` 字样：`时间 UTC`→`时间`、`checked_at UTC`→`checked_at`、`写入 UTC`→`写入`、`入队 / 结束 UTC`→`入队 / 结束`；落地就绪、加载记录、变更历史改称「分区时区」 |
| 筛选入参 | 审计 `/audit` 与变更历史的 `from` / `to`（含默认区间）改为按 `PARTITION_TIMEZONE` 墙钟取值：`wallClockToIso` / `zonedRangeIso` 换算成带偏移量 ISO（后端 `parse_utc_naive` 要求带时区，再转 UTC 比较），标签为 `开始 (Asia/Shanghai)`、默认区间同口径 |

## 更早变更（v2.32）

相对 v2.31，按后端 `cdc-manager/app/routers/*` 逐条核对接口与字段，修正文档漂移：

| 面 | 对齐后口径 |
| --- | --- |
| Dataphin 动作 | **删除不存在的「重试」**。实际动作 = 详情 / 运维 / 同步状态 / 下线 / 发布 / 创建 / 查看周期实例；「状态」列改为 **运维状态**（`ops_status` ∈ published / paused / unpublished） |
| Dataphin 接口 | 补 `create-url`、`tasks/sync-ops`、`tasks/{id}/sync-ops`、`tasks/{id}/publish`、`tasks/{id}/offline`、`readiness/{publish,offline,sync-ops}`；`tasks` 支持 `ops_status` / `kind`，`limit` 默认 50 上限 200，响应含 `console` |
| Dataphin 开关 | 「Dataphin 未配置」判定与 Alert 文案对齐 `DataphinTaskTable.disabledMessage` |
| 登录 | 补 SSO 回调 `POST /api/v1/auth/erp/current-user`；`?local=1` 为唯一本地登录开关，页面**无**切换角标 |
| 健康 | `/health` 实际只返回 `{ status, timezone }`；`starrocks_db` 为前端可选字段，缺失回退全局 `warehouseDb`；补日志保留 30 份 |
| 消费延迟 | `limit` 前端固定 2000（后端默认 2000 / 上限 10000）；角色枚举收窄为 `source` / `source_init`；位点历史保留 `OFFSET_HISTORY_RETENTION_DAYS`=**30 天**（原文档误写 7 天） |
| 审计 | `limit` 默认 100 上限 1000；`target` 为**子串包含**匹配 |
| 加载记录 | `limit` 默认 200 上限 2000；`layer` / `status` 枚举写明 |
| 接入数据量 | `from_hour` / `to_hour` **必填**；补 `from_hour`/`to_hour` 参数 |
| 接入队列 | 补 `status` / `limit` 默认 50 上限 200 / `offset`，响应含 `count` / `queued_tables` |
| 控制台 | `LANDING_ALERT_GRACE_MINUTES` 是**前端常量** 30 分钟，非后端 env |

## 更早变更（v2.31）

相对 v2.30，把文档口径收敛到当前前端实现：

| 面 | 对齐后口径 |
| --- | --- |
| 命名 | 仓内三层统一为 **ODS（Binlog）** / **ODS（数仓）** / **存量 STG**；不再用「DWD 表」作页面名 |
| 侧栏 | CDC 分组第四项 = **ODS（数仓）** `/dwd`；**移除**独立「Dataphin 任务」入口（控制面收进接入详情 Dataphin Tab 与就绪列） |
| 新建接入 | **移除** `max_workers` 卡；库级 Dataphin 链路任务由后端入队，表单不再出现并行度 |
| 接入详情 | 新增 **接入队列** Tab；Dataphin Tab 有「同步任务」「同步任务状态」；表 Tab / 落地排队说明对齐 |
| 管理接入表 | 提交按钮 = **加入队列**；已在队列 / 已接入的行置灰「排队中 / 已接入」 |
| ODS（数仓） | 页头「同步就绪任务状态」；保存 / 删除文案与 mode 默认值对齐 |
| 控制台 | 新增 **接入数据量** 折线卡（`GET /status/ingest-volume`）；落地告警 30 分钟宽限；失败与告警口径对齐 |
| 登录 | 默认 **SSO iframe**（统一登录），`?local=1` 走本地账号表单；内网访问被拦截给重载引导 |
| 全局 | 搜索范围 = 接入任务 / Connector / 模板；分页补 **100 条/页**、去掉「跳至」 |

---

## 1. 目标与边界

### 1.1 目标

把实例、库、表接入和 Connector / 落地闸门做成与原型同级的运营台，日常不再 curl Connect REST。

1. **接入**：弹层完成「选实例 → 填库名 → 勾表 → 提交」，按系统模板创建 `cdc2kafka-*`、`kafka2oss-*`，全局复用唯一 Schema Sink `kafka2oss-schema_changes`。
2. **双轨状态**：运行态（Signal⓪）与小时落地 / 分区就绪（Signal①②③）分列，禁止合成一个「健康」。
3. **排障**：暂停 / 恢复 / 停止 / 重启；就绪条件展开；源表 vs 仓内 Schema；消费 lag；ODS（Binlog）/ ODS（数仓）加载记录；审计日志。
4. **密钥不出屏**：密码只写不读；配置回显为脱敏 `***`，禁止再 PUT 回去。模板 secret 只允许 `${placeholder}`。
5. **数仓配置**：为已接入表维护 ODS（数仓）模式（`cdc_dwd_table`），供 Dataphin 计算任务直连 MySQL 读取。
6. **接入队列**：加表 / 触发初始化由后端排队串行执行；控制台展示队列、pending 可取消。
7. **Dataphin 控制面**：控制台只展示本服务队列 `cdc_dataphin_task`，可同步任务 / 同步状态；不替代 Dataphin IDE。

### 1.2 不做

- **不替代 Dataphin IDE**：不在控制台内嵌代码编辑器、不改计算模板内容、不手工新建 / 下线 / 改调度生产节点。已提交节点用新标签打开 Dataphin 运维页（只读查看）。
- 不调用 Connect REST、前端不调 `finalize`。
- 不写 `cdc_load_record`（ODS（Binlog）/ ODS（数仓）由 Dataphin 直连 MySQL 写入；`layer=stg` 仅存量）。前端可 **删除** 记录以强制重跑，不提供新建/编辑。新链路强制重跑只删 `ods` 及对应上层。
- 不做服务日志查看器（无 API；运维看 `logs/cdc-manager.log`）。
- 不做多时区；`topic.prefix` 固定 `cdc.{instance}`，界面只读，不提供编辑。
- schema increment、schema init、instance increment 的 `database.server.id` 均由后端 `cdc_server_id_allocation` 自 184000 起统一全局分配，**表单不出现该字段**；历史 ID 原值注册，不使用固定偏移或独立号段。
- 不提供手搓新建 Connector（会绕过模板）。接入只渲染系统模板 `source` / `sink` / `schema_sink`，自定义模板不参与新建接入。
- 不做新建接入 Kafka / OSS / `topic_partitions`（走后端与环境默认）。
- 不做 ODS（数仓）独立业务库的新增管理：`business_db` **下拉可选**，候选来自后端配置 `DWD_BUSINESS_DBS`（逗号分隔，顺序即下拉顺序，第一项为默认）；未配置时回退默认库 `STARROCKS_DB`（默认 `ingestion_cdc`）；新建/编辑均可切换。
- 不提供「复制任务」（CDC 不能复制 Connect）。
- 不编造业务字段；接入列表「创建人 / 更新人」取自登录用户 `created_by` / `updated_by`。
- 不做完整 IAM；登录默认走公司统一登录（SSO），仅 `?local=1` 提供简易用户名密码兜底。`GET instance` 不回 `extra_json`，编辑页不展示 extra。

---

## 2. 原型对照

| 原型 | CDC 控制台 |
| --- | --- |
| 侧栏「三方数据采集」：任务管理 / 关键词管理 / 控制台 | 侧栏「CDC」：**控制台 / 实例 / 接入任务 / ODS（数仓）**，外加 CDC 运行、CDC Schema、系统 |
| 任务列表 + 爬虫/API Tab | 接入任务列表；**不分已启用/已停用 Tab**，用运行状态筛选 |
| 新建任务全屏弹层：基础信息 + 动态采集方式 + 底栏取消/提交 | 新建接入弹层：基础信息（下拉选库）+ 选表列表；无 Kafka/OSS/max_workers |
| 任务详情：数字卡、配置、数据落地、日志 | 接入详情：数字卡、Connector、表、接入队列、落地、ODS（数仓）、Schema、日志 |
| 关键词管理 | 实例管理 |
| 控制台：趋势 / 运行中 / 失败告警 | 控制台：**实时**健康、落地总览、接入数据量折线、当前失败；无时间/实例筛选 |
| 详情「复制任务」 | 不提供；「更多」为管理接入表 / 触发初始化 / 停用 |
| 创建人、只看我创建 | 列表展示创建人/更新人（登录 username）；不做「只看我创建」 |
| 下载任务 | 不提供 |

默认路由：未登录走 SSO 登录页；登录后 `/tasks`。

---

## 3. 设计规范

技术：Vue 3 + TypeScript + Ant Design Vue 5 + Pinia + vue-router。列表页必须套同一骨架。

### 3.1 色板（对齐原型绿）

| Token | 用途 | 色值 |
| --- | --- | --- |
| `--brand` | 主按钮、Tab 下划线、侧栏选中字、成功 | `#1F7A4D` |
| `--brand-soft` | 侧栏选中底、激活数字徽章浅底 | `#E7F4EC` |
| `--brand-badge` | 激活 Tab 数量圆标 | 品牌绿底 + 白字 |
| `--sidebar` | 侧栏 | `#F4F6F5` |
| `--header` | 顶栏 | `#FFFFFF` |
| `--page-bg` | 内容底 | `#F5F7F6` |
| `--surface` | 表、弹层卡片 | `#FFFFFF` |
| `--line` | 分割线、输入边 | `#EEEEEE` |
| `--success` | 运行中 / 已落地 / 已就绪 | 绿 |
| `--processing` | 待 ODS / 判定中 / 排队中 | 蓝 |
| `--warning` | 失败 / 已暂停 / 已停用 | 橙 |
| `--neutral` | 未知 / 未就绪 / 「—」 | 灰 |

状态必须色 + 文案。禁止失败行红条、整行浅红底。

### 3.2 全局框架

- **顶栏**：Logo「CDC」左；**不展示全局搜索框**；右环境文案 `CDC 控制台 · {PARTITION_TIMEZONE}`（来自 `GET /health`）、帮助（→ `/health`）、通知 Popover、**头像 Popover**（姓名 / 账号 / 邮箱 / 成员编号 + 退出登录）。未登录全屏登录层。
- **通知**：不健康 Connector 数 > 0 时红点；Popover 列 `name` + `status.connector_state`，点进 Connector 详情；空态「全部健康」。
- **侧栏**：浅底、分组标题灰字。当前项浅绿底 + 绿字，圆角条目。宽 220px。
- **内容**：面包屑 `数据集成 / CDC / {页}`；标题 24px 加粗；主按钮标题行右侧实心绿。
- **Tab**：文字 + 底边绿下划线；数量圆标，激活绿底白字。
- **筛选**：标签在上、控件在下；「重置」文字链；「查询」实心绿；「更多筛选」展开下一行。**实例 / 库 / 表**用可搜索下拉（Ant Design `Select showSearch`）。级联时只清空下游 **value**，上游 options 保留。表下拉禁止打带 `columns` 的 latest。业务时间用 **开始–结束** 范围（**日期 + 小时**，禁止仅日期）。**时间筛选固定在其它条件之前**。落地就绪 / 消费延迟 / 加载记录 / 审计 / 变更历史**统一用 `PARTITION_TIMEZONE`**（含筛选入参与默认区间）。**绝对时间出参统一为该时区**（后端已转，前端按该时区展示，不补 `UTC` 后缀）；入参按分区时区墙钟取值后换算为带偏移量 ISO。禁止手填 `yyyyMMddHH`。跨度上限 168 小时（7 天）。落地就绪 / 消费延迟 / 加载记录提供 **重置**；审计页按当前实现保留「查询」，不额外增加重置控件。
- **表**：细线、可两行；首列主文加粗、副文 12px 灰；操作「详情」「更多」文字链。
- **分页**：右下，页码 + `10/20/50/100 条/页`（默认 20）+「共 N 条」。**无「跳至」**。后端列表无 total 的页面按接口语义前端切片或按 `limit` 翻页。
- **新建弹层**：全屏白底（`AppOverlay`，对标原型「新建抓取任务」），顶栏标题 + 关闭；中部卡片分区；新建 / 启用接入底栏仅右对齐「取消」「提交 / 确认启用」，不展示技术说明。详情抽屉用 `ResizableDrawer`（可拖宽）。

### 3.3 侧栏

```
数据集成
  CDC
    控制台
    实例
    接入任务          ← 默认 /tasks
    ODS（数仓）
  CDC 运行
    Connector
    落地就绪
    消费延迟
    加载记录
  CDC Schema
    源表结构
    仓内结构
    变更历史
    （对照从行内进入，不单独占侧栏）
  系统
    Connector 模板
    审计日志
    服务健康
```

帮助可链到 `/health`。服务进程日志不进侧栏。`/dataphin` 路由保留（详情内 Tab 与直达），**不进侧栏**。

---

## 4. 信息架构与路由

| 路由 | 页面 |
| --- | --- |
| `/login` | 登录（未鉴权拦截到此；`layout: blank`） |
| `/403` | 无权限 |
| `/` | 控制台 |
| `/instances` | 实例列表 |
| `/tasks` | 接入任务列表 |
| `/tasks/:instSchema` | 接入详情 |
| `/dwd` | ODS（数仓） |
| `/connectors` | Connector 列表 |
| `/connectors/:name` | Connector 详情 |
| `/readiness` | 落地就绪 |
| `/offsets` | 消费延迟 |
| `/loads` | 加载记录（可删以重跑；`stg` 仅存量） |
| `/dataphin` | Dataphin 任务控制面（侧栏不展示） |
| `/schema/mysql` | 源表结构 |
| `/schema/warehouse` | 仓内结构 |
| `/schema/diff` | 源 / 仓对照（从行内进入） |
| `/schema/history` | 变更历史 |
| `/templates` | Connector 配置模板 |
| `/templates/:name` | 模板详情 / 编辑 |
| `/audit` | 审计日志 |
| `/health` | 服务健康 |
| `/:pathMatch(.*)*` | 页面不存在 |

路径中的 Connector 名使用 `encodeURIComponent`。文档标题 `CDC · {meta.title}`。

### 4.1 登录 `/login`

默认 **SSO iframe**（统一登录）：

- 地址按环境：DEV `https://auth.luteos.site`，PROD `https://auth.luteos.com`。iframe `allow="local-network-access *; local-network *; loopback-network *"`。
- 通过 `postMessage` 接收 `{ token }`，校验 `origin` 与 `contentWindow` 后 `acceptSsoToken`；403 静默忽略。
- Chrome Local Network Access 拦截时展示「浏览器拦截了内网登录页 + 重载」引导，隐藏 iframe，可「重新加载」。
- 登录成功回跳 `?redirect=`（仅同源相对路径，未带则 `/`）。已登录访问 `/login` 跳 `/tasks`。

本地兜底（`?local=1`）：居中卡片，字段用户名 / 密码，`POST /api/v1/auth/login` `{ username, password }`。空值提示「请填写用户名和密码」；`invalid username` 映射「用户名或密码错误」。Token 放 `Authorization: Bearer`。头像「退出登录」调 `POST /api/v1/auth/logout` 并清 token。

SSO 回调：`POST /api/v1/auth/erp/current-user`，请求体为 ERP JWT（由 `Authorization` 头或 body 传入），后端向 ERP 二次验证后签发本服务会话。前端不直接解析 ERP 用户信息。

写接口必须登录。Dataphin 闸门 `GET /api/v1/status/readiness` 等只读不强制登录；例外：`POST readiness/evaluate` 与 `POST readiness/.../finalize` 供 Dataphin 任务直调、后端不强制登录（前端仍带 token 调 evaluate，且不调 finalize）。模板 / ODS（数仓）写接口必须登录。`AUTH_ENABLED=false` 时可用 `X-Operator` 或 `?operator=` 传入操作人，默认 `anonymous`。后台任务审计操作人为 `system`。

---

## 5. 页面

### 5.1 接入任务列表 `/tasks`（主工作台）

一行 = 一个 `instance.schema`（一次接入产生该库的 effective Source + Sink；instance 模式下多个库共享同一个 Source）。

**页头**：标题「接入任务」；主按钮「新建接入」。

不分 Tab。已启用与已停用在同一张表，用「运行状态」筛选（含「已停用」）。

**筛选**

| 控件 | 绑定 |
| --- | --- |
| 关键词 | schema / instance 包含匹配 |
| 实例 | `GET /api/v1/instances` |
| 运行状态 | 全部 / 运行中 / 部分运行 / 状态不一致 / 失败 / 已暂停 / 已停用（按该库 effective Source + Sink，**不含** schema_sink；共享 Source 按 Connector 名去重） |

「更多筛选」展开后显示复选框「仅看上一小时未落地」；链接旁不重复展示同名静态说明。

数据：`GET /api/v1/status/inventory?instance=` + `GET /api/v1/status/readiness?biz_hour_key={上一配置时区小时}`。

**列（禁止复合列）**

| 列 | 内容 |
| --- | --- |
| 实例 | `instance_name` |
| 库 | `schema_name`；副文 enabled 表数 |
| 服务ID | schema 模式显示库级 `server_id`；instance 模式显示共享 Source 的 `instance_source_server_id` |
| Source 模式 | `source_connector_mode`：库级独立 / 实例共享 |
| 类型 | 固定 `MySQL CDC` |
| 运行状态 | 该库 effective Source + Sink（含 `source_init`）：全健康=绿「运行中」；部分=蓝「部分运行」；期望≠实际=蓝「状态不一致」；任一失败=橙「失败」；皆暂停=橙「已暂停」；`enabled=0`=橙「已停用」；否则展示原 state |
| 创建时间 | `created_at`（分区时区） |
| 更新时间 | `updated_at`（分区时区） |
| 创建人 | `created_by`（登录 username） |
| 更新人 | `updated_by` |
| 操作 | 「详情」「更多」（管理接入表、触发初始化、停用；已停用行「详情」「启用」——「启用」进入「启用接入」弹层，等价新建接入、须重新选表） |

Schema Sink 不健康 **不得** 把本列运行打成失败。落地状态在详情与「落地就绪」页查看，不进本表。

### 5.2 新建接入 `/tasks?create=1`

对标原型「新建抓取任务」全屏弹层，**不是分步向导**。

**顶栏**：新建接入；关闭 = 取消（有改动则确认）。

**卡片 1 基础信息**（不额外展示「必填」角标）

| 字段 | 规则 |
| --- | --- |
| 实例 | 下拉已有实例，展示 `user@host:port`；无实例则引导去新建实例。换实例清空已选库与表 |
| 库名 `schema_name` | 正常为可搜索下拉，支持清空，placeholder「请选择库名」。选实例后 `GET /api/v1/schema/mysql/databases?instance=` 列源库并过滤系统库及已接入库（含停用）；保留 options 缓存。拉取失败时显示具体警告，并降级为可输入库名的自动完成控件（「请选择或输入库名」），不强制禁用整张表单。启用时库名锁定为只读输入框 |
| 增量 Source 模式 `source_connector_mode` | `a-radio-group` 按钮组（`button-style="solid"`），互斥选项为「库级独立」（schema）与「实例共享」（instance），默认 schema；启用时仍需重新确认，已启用后不可在线切换。下方保留 `type="info"`、带图标的蓝色 Alert，切换时立即更新标题与说明，见下文 |


**模式说明（保留，实际界面文案）**：
- schema：标题「库级独立 Source」，正文「本库独立消费 binlog，隔离吞吐与反压；适合表多、高流量或需要独立运维的库。」
- instance：标题「实例共享 Source」，正文「与同实例中选择实例模式的库共用一个 binlog reader，降低重复 IO；共享吞吐与反压故障域，适合表量和流量可控的库。」

**内部接入约束（不作为基础信息下方的静态文案）**：schema 模式创建库级 Source，instance 模式创建 / 复用实例共享 Source；两者都创建本库 Sink 并全局复用 Schema Sink。topic.prefix 只读、server_id 后端分配、Topic 预建 / 失败回滚与 Kafka / OSS 默认值仍按接口契约执行；实际失败时才展示具体错误。

**卡片 2 选表**（标题旁「已选 N 张」）

选中实例 + 库名后拉 `GET /api/v1/schema/mysql/latest?instance=&schema=`（库级默认 `include_columns=false`）。展现为**列表**（禁止标签墙），与 5.4 管理接入表同一组件：

| 列 | 内容 |
| --- | --- |
| 勾选 | 新建时可全选；点行或勾选框切换 |
| 表名 | `table_name` 等宽 |
| 表描述 | `table_comment`（源库 `TABLE_COMMENT`，无则「—」） |

表头搜索过滤表名/描述。已选计数「已选 N 张」。已接入表不出现。源库 502：列表空态 + 红字「未能拉取源库表清单」，允许文本框手工录入表名。

**选表展示边界**：未选库时不显示「请先填写库名……」说明；不展示表下接口 / 校验规则段落或「应用」按钮旁帮助文字。手工输入与应用按钮保留，实际拉取失败、无候选表和应用校验失败才显示对应提示。上述拉取与校验规则属于内部约束。

**卡片 3 已选配置**（标题旁「N 张」，ODS 选填）

每张新增表可选一个 mode（默认 `di`，选项 `cur|chain|hi|di|hf|df` + 「无」）。选「无」= 只接入不建 ODS（数仓）。选模式则将有效 ODS 配置作为同一接入请求的 `ods_tables` 提交，不在浏览器接入成功后另发创建请求；无主键的表跳过 ODS 创建并在成功消息中说明。`pk_columns` 默认源表主键（数仓尚无 schema 快照时回源库）；`track_columns` 仅 `chain` 可填。

**已选配置展示边界**：不在表格上方展示模式默认值、主键回源、track_columns 和同请求审批说明段；保留表单控件、模式 tooltip、「请勾选至少 1 张表」空态及校验。上段为内部配置 / 提交约束。

**无 Kafka / OSS / max_workers 卡片**。不展示 `topic_partitions` / `kafka_hosts` / OSS 字段；提交不传这些键，走后端默认与 `.env`。

**底栏**

- 仅右侧：取消、提交接入（品牌绿）；启用时主按钮为「确认启用」。
- 左侧不显示说明，也不保留空白说明容器。

`POST /api/v1/instances/{name}/schemas`，body `schema_name`、`tables`、`source_connector_mode`、`ods_tables`。**不含** `server_id` / `topic_prefix` / 高级配置字段。

成功：关弹层，Toast 展示已创建 / 已启用的「库级独立 Source / 实例共享 Source + Sink」、Schema Sink 创建 / 复用及 ODS 创建结果；无主键的表补充「未建 ODS（无主键）：…」。刷新任务列表后跳转该接入详情默认概览 Tab，不按是否入队强制跳 Dataphin Tab。

失败：留在弹层，展示 `detail`。**HTTP 409** already exists：该库已启用，不能同名再建；已停用库请到列表点「启用」。**HTTP 409 `code=downstream_refs`**：有下游引用，用失败弹窗展示 `message` 与 `refs`（不是 toast）。其它 502：文案「已尝试回滚本次新建的 Connect」。

### 5.3 接入详情 `/tasks/:instSchema`

**头**：返回按钮、`{instance}.{schema}` 标题。已启用时并列「管理接入表」「触发初始化」「停用」；已停用时显示「启用」和「已停用 · 启用需重新选表接入」标记。标题下不展示 server_id、创建时间、接口 / 懒加载副文；条件性初始化提示仍保留（文案：**仅本轮表清单内未落地表**暂不新锁存；同库未进清单可照常锁存，不整库强制关闸）。

**首屏只拉** `GET /status/inventory?instance=&schema=`（默认 `include_config=false`）。**不要**在进入详情时同步打 `GET /schema/mysql/latest`。源表 latest、仓 Schema、审计按 Tab 懒加载。

**概览数字卡**：按当前组件顺序展示「库级运行 Connector」、Schema Sink 正常 / 失败（副文「不阻断闸门」）、「enabled 表」、「上一小时落地」；随后为两层就绪卡。数据为零 / 未加载等空态沿用现有组件，不另加配置说明卡。

其下与控制台同款：**上一小时 ODS（Binlog）/ ODS（数仓）就绪**（`GET /status/load-summary?instance=&schema=`）。

**Tab：概览 | Connector | Dataphin | 表 | 接入队列 | 落地 | ODS（数仓） | Schema | 日志**

- **概览**：上述数字卡 / 两层就绪卡 + 接入数据量折线图（与控制台复用 `IngestVolumeCard`，锁定当前实例 / 库，仅保留表筛选及时间范围）；不展示「任务配置」「数据落地」卡片，也不展示图下接口 / 口径段落。Connector、落地与日志详情仍从对应 Tab 进入。
- **Connector**：该库 effective Source + Sink + `source_init` 表。库级 Source 可操作暂停/恢复/停止/重启；实例共享 Source 标记「实例共享 · 影响多个库」，在 schema 详情只读，不提供危险动作；链到 Connector 详情。全局 `kafka2oss-schema_changes` 单独一行，标注「全局复用 · 不阻断闸门」。
- **Dataphin**：页内保留 **同步任务**、**入队缺失并创建**、**同步任务状态** 三个按钮，表格复用 `DataphinTaskTable`；`enabled=false` 给条件性禁用说明，缺少创建模板时入队按钮禁用。按钮旁不显示处理范围 / 自动入队 / 重试说明。内部约束（不作为页面文案）：本 Tab 只处理本库 ingestion / evolve / ods / dwd 四类任务、不含就绪检测；同步反查已有节点，入队缺失项由后台创建，状态同步按 `submit_id` 回读运维状态。
- **表**：enabled 表 + 排队中表；列表上方增加表搜索（见 5.3.1）。列：表、**表描述**、**ODS（数仓）**、接入、操作；同一源表的多 mode ODS 配置展开为多行，源表 / 表描述 / 接入 / 操作列合并。操作：就绪详情、**触发初始化**、移出。勾选未在本轮 init、也未在接入队列中的已接入表，触发初始化 **入队**。管理接入表打开**全屏弹层**（见 5.4）。「移出」在轮次进行中会 409。
- **接入队列**：`GET /api/v1/instances/{name}/schemas/{schema}/onboard-tasks`（`limit` 默认 50）。列：类型 / 状态 / 说明 / 时间 / 操作。`pending` 行有「取消」（`POST .../onboard-tasks/{id}/cancel`）。空态「暂无接入队列记录」。轮询队列期间静默刷新，`running` 时不重复触发。
- **落地**：预滤该库的就绪表，复用 5.8；旁链该库本小时加载记录（5.11）。
- **ODS（数仓）**：预填当前 `instance.schema`，复用 5.12；列表上方增加本 Tab 独立的表搜索（见 5.3.1），不要求同步改造独立 `/dwd` 页面。
- **Schema**：显示「源表清单」「变更历史」两个导航按钮，跳转时传入当前实例 / 库（见 5.10.5）；不在本 Tab 内直接展示源 / 仓切换，也不显示「复用 Schema 模块，已预填……」说明。
- **日志**：`GET /api/v1/audit?target={instance}.{schema}`。列：时间、**操作人**、action、target、detail。

**Tab 展示边界**：表 Tab 不显示批量初始化按钮旁的选择 / 合并说明；队列 Tab 不显示表上串行执行、同类型合并与监测收尾说明；ODS Tab 不显示多 mode、自动入队、补齐 / 同步规则说明。内部限制仍执行，保留按钮、权限、禁用条件、真实空态与错误提示。

停用：`DELETE /api/v1/instances/{name}/schemas/{schema}`，输入 `instance.schema`。文案：「删除该库全部接入表；Source Init 走 `stop → DELETE offsets → DELETE connector`，Sink 只 `DELETE connector`、**保留位点**。schema 模式 Source 删除自身及 offsets；instance 模式只刷新共享 Source 聚合清单并保留共享 offsets，最后一个共享成员停用时只删除共享 Source、仍保留实例级 offsets；下线库级 Dataphin 任务（cdc_schema_evolve / cdc_ods_load / cdc_dwd_load）；目录 enabled=0 **行保留**；全局 schema_sink 保留。启用需重新走新建接入流程选表。」Connect 中已不存在（404）按幂等跳过；**其余 Connect 失败整单 502/504 回滚**。**该库仍有 ODS（数仓）配置（`deleted_at IS NULL`）则 HTTP 409 `downstream_refs`，弹窗列出 `table.mode`，禁止停用。**

启用：`POST /api/v1/instances/{name}/schemas/{schema}/enable`，body `{ "tables": [...], "source_connector_mode": "schema|instance", "ods_tables": [...] }`。**直接复用 5.2 新建接入流程**：实例与库名锁定，重新选表提交。仅对既有且 `enabled=0` 的库生效：目录行不存在 404、已启用 409。

**触发初始化**：`POST /api/v1/instances/{name}/schemas/{schema}/snapshot`，body `{ "tables": ["t1",...] }`。已在本轮 init 或队列中的表不可重复触发；确认文案：「将加入接入队列：{names}。接入队列在增量 connector 已有落盘位点后，删除旧 init connector 与其位点并重建，冷启动快照（全表重刷）。」成功 Toast「已加入接入队列」。控制台不发 Signal，不返回 `warnings[]` / `snapshot_hold`。

#### 5.3.1 表 / ODS（数仓）Tab 表搜索

**目标与范围**：在当前接入任务详情内定位源表及其数仓配置，仅过滤各 Tab 原本展示的数据，不引入未接入源表、不隐藏原本应展示的排队中表或停用 ODS 配置。此次不改变列表的基础数据范围。

**控件与布局**：各 Tab 表格顶部新增一行搜索区，位于现有批量初始化 / 新建 ODS / 同步就绪操作区之前。输入框建议宽 320px、窄屏自适应；支持清除按钮，旁边显示「匹配 N / 共 M 张源表」或「匹配 N / 共 M 条配置」。不增加独立查询 / 重置按钮；无数据、加载中或任务停用时仍保留输入框。

| Tab | placeholder | 可匹配字段 | 结果计数与分页单位 |
| --- | --- | --- | --- |
| 表 | 搜索源表名、表描述或 ODS 表名 | 源表名 `table_name`、已有表描述 `table_comment`、关联 ODS 物理表名（与列表展示命名一致） | 源表；同一源表多 mode 只计 1 张，不拆分到不同页 |
| ODS（数仓） | 搜索源表名或 ODS 表名 | 源表名 `src_table`、按当前任务与 `table_mode` 推导的 ODS 物理表名 | 配置；同一源表不同 mode 分别计数 |

**匹配与触发**：

1. 关键词仅去除首尾空白并转小写；任一可匹配字段包含关键词即命中，空值按空字符串处理。输入 1 个字符即可查询，无最小 2 字符门槛。
2. 使用字面子串匹配，不做正则、通配符或分词；下划线、点、百分号等均按普通字符处理。输入后 300ms 防抖，Enter 立即应用，清除按钮立即恢复全量列表；空串 / 全空格等同未搜索。
3. 只过滤当前任务完整的已加载列表，**不能只搜索当前分页**；过滤后再执行原有分页，保留每页条数选项。每次关键词变化（含清空）回到第 1 页；刷新后结果减少时将页码收敛到有效页。
4. **表 Tab 按源表组匹配**：源表名、描述或任一关联 ODS 物理表名命中，即保留该源表的全部 mode 行及原排序、合并单元格。例：搜索某个 `_hi` ODS 表名时，该源表的 `di` 等其它模式仍显示，避免误以为配置缺失。
5. **ODS Tab 按配置行匹配**：源表名命中时显示该源表所有 mode；某个 ODS 物理表名命中时仅显示命中的 mode 行。搜索不按目标库、主键、跟踪列或就绪任务状态扩展匹配。

**状态与操作安全**：

- 两个 Tab 各自持有关键词及分页状态，在同一任务内切换 Tab 保留；切换到其它接入任务或整页刷新时恢复默认。列表轮询 / 操作后的刷新保留关键词，并重新过滤最新数据。
- 表 Tab 搜索条件变化时，清空已勾选源表及批量初始化计数；批量按钮随之禁用。表头全选仅作用于当前搜索结果的当前页可选源表，不按 ODS 展开行重复计数；已在初始化轮次 / 接入队列中的表仍不可勾选。搜索不得绕过既有操作权限、禁用条件和服务端校验。
- ODS 的「新建」「同步就绪任务状态」及行操作继续使用原有上下文、范围和权限；**不因本地搜索悄然改变同步目标**。输入与清除属于已授权 Tab 的普通查询控件，不新增独立 Button 资源或审批 Action。
- 有基础数据但搜索无命中：表格空态「未找到匹配的表，请调整或清空搜索条件」，匹配数为 0；不误显示「无已接入表 / 无 ODS 配置」或提供“未配置”的新建引导。基础列表确实为空时保留原空态；加载中显示原 loading，不将未加载数据判为搜索无结果；请求失败仍显示原错误提示。

**数据与性能约束**：沿用详情首屏 inventory 及各 Tab 懒加载数据；利用已加载源表描述与 ODS 配置过滤，ODS 物理表名沿用现有命名函数推导。不向列表接口新增搜索参数，不为每次输入请求源库 latest、列详情、Dataphin 或仓内 Schema；搜索本身不得新增网络请求，正常刷新 / 轮询不受影响。

**验收标准**：

| 场景 | 预期 |
| --- | --- |
| 首次打开两个 Tab / 停用任务 | 均能看到对应搜索框，默认展示原完整列表；停用只限制原写操作，不限制搜索 |
| 输入源表名片段 / 大写关键词 / 首尾空格 / 1 个字符 | 按上述规则匹配；清空或全空格恢复列表；输入后 300ms、Enter / 清空立即生效 |
| 表 Tab 搜中文描述 / ODS 物理表名 | 描述可命中；ODS 名命中后保留该源表全部 mode、正确合并与排序，不拆分页 |
| ODS Tab 搜源表名 / 某个模式的物理表名 | 前者保留该源表全部配置，后者只保留命中的配置行；停用配置仍可被搜索 |
| 在第 2 页及以后搜索 | 从完整列表查找，回到第 1 页；总数 / 匹配数正确，表 Tab 按源表计数、ODS Tab 按配置计数 |
| 勾选若干源表后搜索或清空 | 已选清零，批量初始化禁用；重新全选只包含当前结果页的可选源表 |
| 无匹配 / 无基础数据 / 加载与失败 | 分别呈现搜索空态 / 原空态 / 原 loading 与错误，不混淆状态 |
| 切 Tab / 切任务 / 自动刷新 | 切 Tab 保留各自条件且互不影响；切任务重置；自动刷新保留关键词并重算结果 |
| 连续输入 / 清除 / Enter | 仅本地过滤，不新增网络请求，不改变初始化或 ODS 同步目标，不扩大权限 |

### 5.4 管理接入表弹层

从详情「管理接入表」进入。**全屏白底弹层**（`AppOverlay`）：顶栏标题 `管理接入表 · {instance}.{schema}` + 关闭；中部单列卡片分区；底栏左说明、右「取消」「加入队列」。展现为**列表**，列：勾选、**表名**、**表描述**。顶部不再展示「勾选待接入表……」说明段；下列接入 / 初始化规则为内部约束，不恢复为该段页面文案。

- 已接入行勾选禁用，标绿 Tag「已接入」；已在接入队列的行勾选禁用，标蓝 Tag「排队中」。曾移出 `enabled=0` 可再勾入。
- 「手工表名（可选）」文本框 + 「应用」按钮：把手工表名作用到列表选中——命中候选表的即勾选，未命中的提示「应用失败：xxx表不存在」；应用后清空文本框。提交 = 勾选 ∪ 手工已应用（去重）。
- `PATCH /api/v1/instances/{name}/schemas/{schema}/tables` `{add,remove}`。确认写明：**先对新增表预建业务 Topic（失败整体 502 阻断、无残留）**，再 **确认 effective Source 已有落盘位点 → PUT effective Source `table.include.list`（不 POST restart）→ 入队 init 轮次全量初始化**（`stop → DELETE offsets → 确认位点为空 → DELETE connector → POST 同名`，冷启动快照；不再发 blocking execute-snapshot）；轮次失败不阻断 PATCH；remove 只 `enabled=0`，不删 Topic/OSS；**include list 不得为空**（前端拦截）。
- 在跑 / 队列中的库会返回 `queued=true`：Toast「已加入接入队列：{add}。将与同库排队加表合并执行」。
- **移出表若该表仍有 ODS（数仓）配置则 409 `downstream_refs`，须先删除配置，后端不再级联停用。**

### 5.5 实例列表 `/instances`

标题「实例」；主按钮「新建实例」。

筛选：关键词（name / host）。

| 列 | 内容 |
| --- | --- |
| 实例 | 仅 `name`。**不展示** `cdc.{name}` / `topic.prefix` |
| 连接 | `db_user@db_host:db_port` |
| 库 | 已启用接入库数 |
| 表 | 已启用接入表数（各库合计） |
| 更新 | `updated_at`（分区时区） |
| 操作 | 详情（跳接入任务滤该实例）、编辑、删除 |

**新建/编辑弹层**（同新建接入的分区 + 底栏）

| 字段 | 规则 |
| --- | --- |
| name | 创建必填 `^[A-Za-z0-9_]+$`，之后不可改 |
| db_host / db_port / db_user / db_password | 创建必填（包含 host、user、port 非空校验）；编辑密码留空=不改 |

**展示边界**：新建 / 编辑实例的连接字段下方均不显示 topic.prefix 只读说明；编辑态也不显示「提交将更新该实例全部 Source 的 database.*」静态说明。不新增 topic.prefix 字段，保留连接字段、编辑密码留空提示、取消 / 创建 / 保存按钮和实际校验 / 错误提示。

**内部约束（不作为表单静态文案）**：`topic.prefix` 固定为 `cdc.{name}`，不可编辑；改连接仍使用 `PUT /api/v1/instances/{name}`，由后端同步 Source 连接。清理展示不改变提交逻辑。

删除：`DELETE /api/v1/instances/{name}`。前端不预检，后端**有已启用接入库则 HTTP 409 `downstream_refs`**，弹窗列出库名，禁止删除（无 `force`）。须输入实例名确认。

### 5.6 控制台 `/console`（`/`）

CDC 是流式场景，本页只展示**当前实时快照**（inventory + connector status + `GET /status/load-summary`）。**不要**时间范围、**不要**实例筛选。

- **刷新**、**新建接入**
- 数字行：**实例数**；**对象存储上一小时落地**（有数据 ok/total，空则「无数据」，接口失败「加载失败」）；**ODS（Binlog）上一小时**、**ODS（数仓）上一小时**（`LayerOverviewCards`，空桶显示「-」）。
- **失败与告警**（左）：常驻 `FAILED / PAUSED / STOPPED` Connector（`source_init` 的 STOPPED 不计入）+ 上一小时未落地表。列：对象、原因、详情。原因在 FAILED 时优先 `error_trace`，其余展示中文运维状态；未落地展示 `notes`。空态绿字「全部运行中」。上一小时落地告警在整点后满 `LANDING_ALERT_GRACE_MINUTES`（前端常量 **30 分钟**）才提示，未到点按「全部运行中」展示，避免误报。
- **接入任务**（右）：列实例、库（停用行副文「已停用」）、接入表、ODS（数仓）、详情。
- **接入数据量**（`IngestVolumeCard`）：`GET /status/ingest-volume`，口径为 ODS（Binlog）成功加载行数（`status=ok` 的 `rows_hint`）。默认最近一周，最长 31 天；超过 7 天按日聚合。可筛实例 / 库 / 表，展示折线 + 合计行数。
- 底卡：**上一小时 ODS（Binlog）/ ODS（数仓）**，行=实例.库，列按层分列。每格 `ok · failed · skipped · total · enabled`（failed 橙、skipped 蓝）。`GET /status/load-summary?biz_hour_key=上一小时`。空态「无数据」。

无按日趋势时序接口时：**不要画假趋势**。

### 5.7 Connector 列表与详情

列表骨架同 5.1。Tab：全部 / Source / Sink / Schema Sink，计数 `名称(count)`（随实例/库变，不受关键词与状态影响）。`source_init` 纳入 Source 计数。

筛选：关键词、实例、库（级联）、运行状态。**无**「期望≠实际」更多筛选。

`GET /api/v1/connectors?instance=&schema=&role=`；落地列 join 当前小时 readiness。

| 列 | 内容 |
| --- | --- |
| Connector | 主文 name；副文 `#{role} · instance.schema`（schema_sink 为「全局复用 · 不阻断闸门」） |
| 平台 / 类型 | 实例 / role |
| 运行状态 | §7.1 |
| 对象存储数据落地 | 库级摘要；schema_sink 为「—」+ Tooltip 不阻断 |
| 创建 / 检查 | `created_at` / `checked_at`（分区时区） |
| 操作 | 详情 / 更多（暂停、恢复、停止、重启） |

30s 静默刷新；「更多」打开时暂停。标题旁手刷 `POST /status/connectors/refresh`。

**详情**：名称、role、实例、库；按实际态展示暂停/恢复/停止/重启。删除须输全名，并引导优先停用库。**所属库仍启用则 409 `downstream_refs`，弹窗提醒先停用库。** 状态卡：state、healthy、worker、tasks、error 可复制。配置 JSON 只读脱敏。高级「编辑配置」二次确认 PUT；secret 留空=不改，禁止提交 `***`。「打开接入详情」仅 role ≠ `schema_sink` 且有 `schema_name` 时展示。

### 5.8 落地就绪 `/readiness`

标题「落地就绪」；主按钮「刷新状态」（`POST readiness/evaluate` 后刷新）。Tab：**表就绪** / **实例 Schema 就绪**（资源 `tab.readiness.table` / `tab.readiness.schema`）。查询拼 `from_hour` / `to_hour`（闭区间 yyyyMMddHH，最长 168 小时）。路由可带 `?tab=schema` 直达 Schema Tab。

不展示筛选下的 `{range} · count= · all_landing_ready= · snapshot_in_progress=` 技术摘要。

#### 5.8.1 表就绪

筛选：**开始–结束**（`PARTITION_TIMEZONE` 日期 + 小时，默认均为上一整点）；实例 / 库 / 表可搜索下拉（placeholder「全部实例 / 全部库 / 全部表」）；**对象存储落地**是/否。

`snapshot_in_progress=true` 时显示条件 Alert：全量初始化进行中，**仅本轮 `tables_json` 清单内未落地的表**暂不新锁存；同库未进清单的表可照常锁存，**不**整库强制 `all_landing_ready=false`；已落地小时按 `landing_ready` 入仓，不阻断 Dataphin；列出 `init_rounds` 的库 / 表。`missing_tables` 非空时保留具体待评估提示。

汇总卡共三张：**结束小时表数**、**对象存储落地**、**ODS（Binlog）**；`all_landing_ready` / `missing_tables` **按结束小时**计算。`count=0` 中性「无就绪行」。

列：表（副文 hr 区间）、⓪ Connector、① 消费三 Tag、② quiet window、**对象存储落地**、**ODS（Binlog）**、检查次数、详情。未就绪橙；初始化门闸中的未落地表显示「快照挡闸」。

详情抽屉展开全部判定字段（禁止只给一个布尔），链同表 offset / 加载记录：

| 组 | 字段 |
| --- | --- |
| ⓪ | `connector_healthy` |
| ① | `consumer_progressed` / `group_stable` / `watermark_passed`（源 Binlog 小时水位） |
| ② | `quiet_window_passed`、`quiet_window_sec`。闸门为 **小时结束（分区时区）+ `QUIET_WINDOW_SEC`（默认 300）**，**不再 List OSS** |
| 落地 | `landing_ready`、`landing_ready_at`（一旦落地即锁存，后续 Connector 故障不翻回历史小时） |
| 加载 | `ods_row_count` / `last_ods_ingest_ts`（来自 `cdc_load_record`，不 COUNT 仓内表）。`stg_*` 仅存量，界面不展示 |
| ③ | `ods_consumed`、`is_ready`、`ready_at` |
| 其它 | `notes`、`check_ts`、`check_count` |

`GET /api/v1/status/readiness?...`。刷新时可带 `instance` / `schema` / `table`；未带库表时后端顺带评估实例 Schema 就绪。**禁止** finalize。

#### 5.8.2 实例 Schema 就绪

供 `schema_ingestion` 闸门（无 Signal③）。筛选：开始–结束、实例（可空=全部）、**Schema 就绪**是/否。

汇总卡两张：**实例数**、**Schema 就绪**（就绪行数 / 当前结果行数）。

列：实例（副文 hr 区间与 `topic=cdc.{instance}`）、⓪、①、② quiet、**Schema 就绪**、检查次数、详情。

详情抽屉字段：

| 组 | 字段 |
| --- | --- |
| ⓪ | `connector_healthy`（schema_sink + 实例下增量 source） |
| ① | `consumer_progressed` / `group_stable` / `watermark_passed` |
| ② | `quiet_window_passed`、`quiet_window_sec` |
| 就绪 | `is_ready`、`ready_at`（锁存） |
| 其它 | `notes`、`check_ts`、`check_count` |

详情链 **Schema Topic 消费延迟**（`/offsets?inst=&tab=schema&hour=`）。`GET /api/v1/status/schema-readiness?...`；刷新状态不带库/表，走 evaluate 的 schema 旁路。`snapshot_in_progress` 恒 false（schema 旁路不受表级 init 门闸）。

### 5.9 消费延迟 `/offsets`

Tab：**Kafka Offset** / **Schema Topic** / **Binlog 消费**（资源 `tab.offsets.kafka` / `tab.offsets.schema` / `tab.offsets.binlog`）。路由可带 `?tab=schema`。

筛选栏**最前**为 **开始–结束**（`PARTITION_TIMEZONE` 日期 + 小时，默认 `previousToNextHourRange`）。

| Tab | 筛选 | 查询 | 采集 |
| --- | --- | --- | --- |
| Kafka Offset | 实例 + 库**必选**，表可选 | `GET /status/offsets?instance=&schema=&table?&from&to&limit` | `POST /status/offsets/collect` |
| Schema Topic | 仅实例**必选** | `GET /status/offsets?instance=&kind=schema_sink&from&to&limit` | 同上（全量采集含 schema_sink） |
| Binlog 消费 | 实例 + 库**必选**；**角色** `source` / `source_init` | `GET /status/binlog-offsets?...` | `POST /status/binlog-offsets/collect` |

`limit` 前端固定传 **2000**（后端默认 2000，上限 10000），公用分页走前端切片。位点时序历史保留 `OFFSET_HISTORY_RETENTION_DAYS`（默认 **30 天**），清理为天级作业。schema topic 与业务表位点**共表** `cdc_consumer_offset`（哨兵 `_schema_sink` / `_all`），前端按 Tab / `kind` 分开展示，不要求拆存储。

Kafka 列：`topic`、`partition_id`、`group_id`、`group_state`、`committed_offset`、`low_watermark`、`high_watermark`、`lag`（>0 橙）、`collect_ts`。

Schema Topic 列：`src_instance`、`topic`（`cdc.{instance}`）、`partition_id`、`group_id`、`group_state`、`committed_offset` / `high_watermark`、`lag`、`collect_ts`。

空态边界：Kafka / Binlog 未选实例 / 库时，仅在真实空表状态显示「请选择实例和库后点击查询」；Schema Topic 未选实例时显示「请选择实例后点击查询（topic=cdc.{instance}）」；不在表格下额外显示示例脚注。

Binlog 列：`connector_name`、`connector_role`、`binlog_file`、`binlog_pos`、`ts_sec`、`snapshot_in_progress`、`master_file`、`master_pos`、`behind_bytes`（`source_init` 后端不返回）、`caught_up`、`collect_ts`。

### 5.10 CDC Schema 模块（完整）

侧栏独立分组 **CDC Schema**，三个列表页 + 表级列详情抽屉 + 源/仓对照 + 变更历史。

共同规则：

- 实例 / 库 / 表：可搜索下拉，实例必选；库在「库级清单 / 对照 / 历史」必选；表可选。
- 点「查询」才请求。绝对时间出参与展示统一按 `PARTITION_TIMEZONE`（API 为带偏移量 ISO8601，前端展示不补 `UTC` 后缀）；业务小时按 `PARTITION_TIMEZONE`。
- 502：源 MySQL 不可达 vs StarRocks 查询失败，文案分开。
- 503：`StarRocks 未配置`，页顶 Alert，表区不装成空数据。
- `schema` 未填且带了 `table`：前端拦截。
- 物理仓表名只读展示：ODS（Binlog）在 **`STARROCKS_DB`（默认 `ingestion_cdc`）** 与源库同库；ODS（数仓）目标库 `business_db` 可配置。ODS（Binlog）为 `ods_{schema}__{table}_{instance}_hi`；存量 `stg_*` 仅割接核对后 DROP。ODS（数仓）为 `ods_cdc_{schema}__{table}_{instance}_{mode}`。

#### 5.10.1 源表结构 `/schema/mysql`

标题「源表结构」。无主按钮（只读）。

**筛选**：实例、库、表（可空）、关键词（表名/注释）。有「重置」。

**未选表（库级清单）** `GET /api/v1/schema/mysql/latest?instance=&schema=`（**必须**默认 `include_columns=false`，禁止拉全库 `columns`，**列表不展示列数**）。

筛选栏下不展示「源表 N 张 · 已接入 N 张」汇总文案；不影响每行接入 / 快照标签、查询结果与分页总数。

| 列 | 内容 |
| --- | --- |
| 表 | 主文 `table_name`；副文 `instance.schema` |
| 表描述 | `table_comment`（无则「—」） |
| 接入 | `onboarded` 绿「已接入」/ 灰「未接入」；`source_exists=false` 另标橙「源库已不存在」 |
| Schema 快照 | `has_schema` 绿「有快照」/ 灰「暂无 Schema 快照」 |
| 主键 | `primary_keys` 逗号拼接，空为「—」 |
| 最近 DDL | `ddl_type` + `event_ts`（分区时区） |
| 操作 | 「列详情」始终可点；「对照仓内」仅 `onboarded=true` 可点，未接入置灰 tooltip「未接入，无仓内表」；「变更历史」可点 |

**选中表（列详情）** 行内打开 **右侧抽屉**（`ResizableDrawer`）。抽屉头：左侧「返回」（关闭抽屉，保留筛选）；`instance.schema.table`；元数据行：charset、table_comment、primary_keys、event_id、updated_at。

列表明细：`name`、`type`、可空、`column_key`、注释。`has_schema=false` 时空态 +「等 schema_sink / history 采集」。

操作：「对照仓内」（未接入禁用）、「查看历史」。

#### 5.10.2 仓内结构 `/schema/warehouse`

标题「仓内结构」。Tab：**ODS（Binlog）** / **ODS（数仓）** / **存量 STG**（存量仅割接前确认 DROP）。

**筛选**：实例、库必选；表可空。ODS（数仓）可再筛 `table_mode`。有「重置」+ 分页。

**ODS（Binlog）/ 存量 STG** `GET /api/v1/schema/warehouse/{ods|stg}/latest?instance=&schema=`（**必须**默认 `include_columns=false`）。`exists` 以 `SHOW TABLES` 为准。`layer=stg` 单表响应含 `struct_fields`。

| 列 | 内容 |
| --- | --- |
| 源表 | `src_table` |
| 仓内表 | `warehouse_db.warehouse_table` 等宽 |
| 存在 | `exists` 绿/灰 |
| ODS 登记 | **仅 ODS（Binlog）Tab**：`registry.length`；存量 STG 不展示该列 |
| 操作 | 「列详情」「对照源表」「演进历史」 |

「列详情 / 对照」走 `latest?table=`（默认 `include_columns=true`）。单表 404（`exists=false`）：抽屉说明「仓内表尚未创建」，不要整页死。

**ODS（数仓）Tab**

目录来自 `GET /api/v1/instances/{name}/schemas/{schema}/dwd-tables`（一行 = 源表 + mode），与物理表按 `src_table` + `table_mode` 对齐；**不要**对每行带 columns 探测。

| 列 | 内容 |
| --- | --- |
| 源表 | `src_table`；副文表描述 |
| 模式 | `table_mode` |
| 仓内表 | `{business_db}.ods_cdc_{schema}__{table}_{instance}_{mode}` 等宽 |
| 存在 | 物理表是否在 `business_db` |
| 启用 | `enabled` |
| 操作 | 「列详情」始终可点。「对照源表」「演进历史」仅物理 `exists=true` 可点；未创建置灰 tooltip「ODS（数仓）尚未创建」 |

**列详情抽屉**

- ODS 物理列：name、type / data_type、nullable、default、ordinal、comment、column_key、extra。`type` 为**归一化后**类型（整型去显示宽度：`bigint(20)`→`bigint`；`STRING`≡`VARCHAR(65533)`→`string`；`DECIMAL(p,s)`/`VARCHAR(n)` 精度保留），原始 `column_type` 悬停可见。
- 存量 STG 另附 `struct_fields`。
- ODS（数仓）：只展示物理列；未建表空态「ODS（数仓）尚未创建」。

#### 5.10.3 源 / 仓对照 `/schema/diff`

标题「源 / 仓对照」。路由 `/schema/diff?instance=&schema=&table=&mode=`。标题行「返回」回到来源页（源表结构或仓内结构），保留筛选。页内提示当前对象。

以**源字段名**为参照列 outer join。表头：

| 列 | 数据 |
| --- | --- |
| 源字段名 | MySQL `columns[].name` |
| 源类型 | `columns[].type`（Debezium typeName，裸类型） |
| 注释 | 源 `columns[].comment`，空为「—」 |
| ODS（Binlog）类型 | ODS 物理列 `type_normalized`；无则「—」 |
| ODS（数仓）类型 | ODS（数仓）物理列 `type_normalized`。`mode` 默认 `hi`；无配置或表不存在则「—」 |

**不要** 注释同步列。对照不含 STG 列。

行态：源与仓类型一致默认；仅源有 → 绿行「待 evolve / 未入仓」；类型不同 → 橙高亮两边类型。仓有源无（技术列）折叠为**独立一张表**，默认收起，用「展开技术列」。无仓内表时该类型列整体「表不存在」。

#### 5.10.4 变更历史 `/schema/history`

标题「变更历史」。Tab：**源变更** / **仓内演进**。

进入本页时开始 = 结束 = **`PARTITION_TIMEZONE` 当天**；开始小时 `00:00`、结束小时 `23:00`。禁止空白「请选择日期」。点查询才请求。

选中**具体未接入表**（`onboarded=false`）时：「仓内演进」置灰并给提示；`table` 为空（全部表）时两 Tab 都可用。

**源变更** `GET /api/v1/schema/mysql/history?instance=&schema=&table=&ddl_type=&evolved=&from=&to=&limit=&offset=`

筛选栏**最前**为 **开始–结束（`PARTITION_TIMEZONE` 日期 + 小时）**，再：`ddl_type`、`evolved`（全部 / 已演进 / 未演进）。实例 / 库 / 表在时间之后。

| 列 | 内容 |
| --- | --- |
| 时间 | `event_ts`（分区时区）；副文 event_id |
| 表 | `database_name.table_name` |
| DDL | `ddl_type`；`ddl_sql` 默认折叠 |
| 演进 | `schema_evolved` 绿「已 evolve」/ 灰「未」；`schema_evolved_at` |
| 注释同步 | `comment_synced` |
| note | `schema_evolve_note` / `comment_sync_note` JSON 折叠 |

分页：`limit` 默认 100，`offset` 前端翻页。

**仓内演进** `GET /api/v1/schema/warehouse/{layer}/history?instance=&schema=&table=&evolved_only=&from=&to=&limit=&offset=`

默认层 ODS（Binlog）；层切换 ODS（Binlog）/ ODS（数仓）/ 存量 STG。切到 ODS（数仓）时表下拉改读 `cdc_dwd_table`。`evolved_only` 默认 true（开关「仅已应用到仓」），**仍滤 `schema_evolved`**。分页 `limit`/`offset` 按源事件；ODS（数仓）再按 `table_mode` 拆行。

| 列 | 内容 |
| --- | --- |
| 时间 | event_ts / schema_evolved_at |
| 源表 / 仓表 | src_table（ODS（数仓）附 ` · {mode}`）+ `warehouse_db.warehouse_table` |
| DDL | 同源 |
| 应用到 ODS（Binlog） | `applied_to_ods`：绿「已应用」/ 灰「无应用」（**tag，不是按钮**） |
| 应用到存量 STG | **仅 `layer=stg` 出现** |
| 应用到 ODS（数仓） | **仅 `layer=dwd` 出现**；副文 `last_evolved_at`，来自 `cdc_dwd_table.last_evolved_at` |
| evolve_note | 折叠 |

前端**只读** `applied_to_*`，禁止自己解析 `evolve_note`。

#### 5.10.5 接入详情内的 Schema Tab

仅保留「源表清单」「变更历史」按钮，分别跳转 `/schema/mysql` 与 `/schema/history` 并传入当前 `instance`、`schema`。目标页面复用对应组件；Tab 内不显示预填说明。

### 5.11 加载记录 `/loads`

Dataphin 任务直连 MySQL 写 `cdc_load_record`，前端 **不提供新建/编辑**。行操作 **删除** 用于强制重跑：只删控制面幂等键，**不删仓内分区数据**。删后须在 Dataphin 重提对应层任务。

标题「加载记录」。无主按钮。

**筛选**：**开始–结束**（日期 + 小时，拼 `from_hour` / `to_hour`，可空=不限小时；超过 168 小时给 Alert）；实例 / 库 / 表可搜索下拉（「全部实例 / 全部库 / 全部表」）；`layer`；`status`。有「重置」。

`GET /api/v1/status/load-records?instance=&schema=&table=&layer=&from_hour=&to_hour=&status=&limit=&offset=`

`DELETE /api/v1/status/load-records/{instance}/{schema}/{table}/{layer}/{biz_hour_key}`（需登录）。

`layer`：`stg` | `ods` | `dwd_cur` | `dwd_chain` | `dwd_hi` | `dwd_di` | `dwd_hf` | `dwd_df`。`status`：`ok`（绿） / `failed`（橙） / `skipped`（灰）。

响应 `total` 为过滤后总条数；本页用后端 `limit`/`offset` 翻页。

| 列 | 内容 |
| --- | --- |
| 表 | 主文 `src_table`；副文 `src_instance.src_schema` |
| 层 | `layer` |
| 小时 | `biz_hour_key` → 配置时区区间；旁注 `partition_timezone` |
| 状态 | `status` |
| 清理 | `clear_mode`，空为「—」 |
| 行数 | `rows_hint`，空为「—」 |
| 说明 | `message` 可折叠 |
| 写入 | `loaded_at`（分区时区） |
| 操作 | 「删除」（红字） |

删除须确认弹层：标题「删除加载记录」，正文「将删除幂等键 `{target}`，强制 Dataphin 重跑该层；不删仓内数据。」，须输入 `{instance}.{schema}.{table}.{layer}.{hour}` 确认。确认后 Toast「已删除加载记录」。

`count=0` 中性「无加载记录」，不是失败。

### 5.12 ODS（数仓） `/dwd`

为已接入 CDC 表配置 Dataphin 计算目标形态。Dataphin **直连 MySQL 读 `cdc_dwd_table`**，不经 HTTP 拉清单。

**内部业务约束（不作为页面静态文案）**：`cdc_schema_evolve` 仅处理待演进行：`last_evolved_at IS NULL` 或 `updated_at > last_evolved_at`。配置变更（本页编辑）会刷新 `updated_at`；ODS schema 加列/扩宽成功后由 evolve 任务 bump 同表 `updated_at`。evolve 成功回写 `last_evolved_at`。

标题「ODS（数仓）」；标题行右侧：**同步就绪任务状态**（按当前页配置反查 Dataphin 的 ready 任务并回写）+ 主按钮「新建 ODS（数仓）」（实例 + 库已选时出现，库停用则禁用）。新建 / 重新启用 ODS（数仓）表会自动入队创建就绪检测任务；行内「入队创建」可手工补齐或复用 FileId 重发。实例 + 库必选（可搜索下拉）；表可选。表上方不显示多模式、Dataphin 直读 MySQL 或 evolve 条件说明；这些规则只保留在内部业务约束中。

`GET /api/v1/instances/{name}/schemas/{schema}/dwd-tables?table=`

未选实例/库：空态引导去接入任务。源表须已在 `cdc_table` 且 enabled，否则 404。

| 列 | 内容 |
| --- | --- |
| 源表 | `src_table`；副文 `src_instance.src_schema` |
| 模式 | `table_mode`：`cur` / `chain` / `hi` / `di` / `hf` / `df` |
| 目标库 | `business_db`，下拉可配置 |
| 主键 | `pk_columns` 逗号拼接 |
| 跟踪列 | `track_columns`；空为「—」 |
| 启用 | `enabled` 绿/灰 |
| 最近 evolve | `last_evolved_at`（分区时区）；空为「从未」 |
| 更新 | `updated_at`（分区时区）；副文 `updated_by` |
| 就绪任务 | 对应 Dataphin `dwd_readiness` 的 `ops_status`（已发布 / 已暂停 / 未发布，空为「—」）；同级「操作 ▾」下拉：详情 / 运维 / 同步状态 / 下线 / 发布 / 创建 / 查看周期实例（与 Dataphin 任务表同一 `DataphinTaskActions`）。`enabled=false` 整列隐藏 |
| 操作 | 编辑、删除 |

**新建弹层**（`AppOverlay`，支持**一次多表**；编辑仍单行）

- **选表**：列表（同 5.2），列勾选、表名、表描述，标题旁保留已选计数；保留搜索框及「表名或描述」placeholder，搜索框上方不显示「搜索」标签。全部模式已配置的表不可勾选；支持手工填表 + 「应用」，按钮旁不显示操作说明。
- **已选配置**：按表逐行设置模式、`business_db`、`partition_live_number`、`pk_columns`、`track_columns`；不另设公共配置卡片。保留模式 tooltip、已配置模式标记 / 禁用及「请勾选至少 1 张表」真实空态；配置表下不显示接口、默认值、主键查询、模式约束或提交规则段落。
- **底栏**：只保留右对齐「取消」「创建」按钮；删除左侧至少一张 / 主键必填静态说明，不保留空说明容器。

**内部约束（不作为上述页面静态文案）**：库级源表清单使用 `include_columns=false`、`onboarded_only=true`，不拉全库 columns；选表后按表取主键（先 latest，无则回源库）。每表模式默认第一尚未配置模式，无可用模式的表禁止创建；目标库按现有配置取值。`hi`/`hf` 分区保留默认 720，`di`/`df` 默认 90，`cur`/`chain` 不填；跟踪列仅 `chain` 可填。提交仍校验至少一张表、每行主键 / 目标库非空及同表同模式不得重复；实际失败才显示对应错误。

提交沿用当前前端 `createDwdTables`：一次 `POST /api/v1/instances/{name}/schemas/{schema}/dwd-tables/batch`，body `{ tables }`，不改为逐表请求。成功关闭弹层并提示「已创建 N 条 ODS（数仓）」；失败保留弹层并显示返回错误，权限 / 审批逻辑保持不变。

编辑：`PUT .../dwd-tables/{table}/{mode}`，源表 + mode 禁用，可改 `pk_columns` / `track_columns` / `partition_live_number` / `enabled` / `business_db`。删除：`DELETE` 同路径，须输入 `table.mode` 确认，Toast「已删除 ODS（数仓）」。HTTP 409 同表同模式已存在。移出/停用 CDC 表或库前须先删除该表/库下配置，否则 409 `downstream_refs`。

同一源表可挂多种 mode（例如 `hi` + `chain`）。

### 5.13 Connector 模板 `/templates`

SoR 为 `cdc_connector_template`。接入只读五个系统模板 `source` / `source_instance` / `source_init` / `sink` / `schema_sink` 渲染 Connector。`ON DUPLICATE KEY` **不覆盖**已有 `config_json`。

标题「Connector 模板」；主按钮「新建模板」。

`GET /api/v1/templates`

| 列 | 内容 |
| --- | --- |
| 名称 | 主文 `name`；系统行绿 Tag「系统」 |
| 角色 | `role` |
| 命名 | `name_pattern`，空为「—」 |
| 说明 | `remark` |
| 更新 | `updated_at`（分区时区）；副文 `updated_by` |
| 操作 | 详情；系统行无删除 |

**新建模板**（`ResizableDrawer`）：name（`^[A-Za-z0-9_]+$`）、role（source / source_instance / source_init / sink / schema_sink）、name_pattern、remark、config JSON（`parseJsonObject`，必须是对象）。旁注「自定义模板不参与新建接入。secret 只允许 `${placeholder}`。」成功 Toast「已创建模板（自定义模板不参与新建接入）」。

**详情 `/templates/:name`**：role、name_pattern、remark、`system`；配置 JSON 只读。系统行「编辑」可改；**role 固定不可改**、**禁删**。自定义行可删除（须输入模板名确认）。

**编辑**：`PUT /api/v1/templates/{name}`，可改 `name_pattern` / `remark` / `config`。禁止提交脱敏 `***`；`config` 非 JSON 对象报「JSON 必须是对象」。成功 Toast「模板已 PUT · 只影响此后新建接入」。

### 5.14 审计 `/audit`

`GET /api/v1/audit?action=&target=&operator=&from=&to=&limit=&offset=`（需登录）。筛选栏**最前**为 **开始–结束（`PARTITION_TIMEZONE`，`a-date-picker show-time`，分钟级；默认分区时区前一天 00:00 → 当前时刻）**，再 action / target / 操作人。`count` 为过滤后总条数（不是当前页长度），`limit` 默认 **100**（上限 1000），后端分页。`target` 为**子串包含**匹配（非精确）；`action` / `operator` 为精确匹配。

列：时间（分区时区）、**操作人**（空展示「—」）、action、target、detail JSON。操作人 = 写接口登录用户；后台循环为 `system`。

### 5.15 健康 `/health`

`GET /health` → `{ status, timezone }`。`timezone` 为 `PARTITION_TIMEZONE`；非法 IANA 则服务无法启动。**当前后端不返回 `starrocks_db`**，前端把它当可选字段：缺失时回退到全局 `warehouseDb`（来自 ODS（数仓）目标库接口）。页面上「ODS（Binlog） 同库」卡片展示该值，缺省 `ingestion_cdc`。

**健康页展示**：只保留四张信息卡（status、timezone、Connector status 循环、ODS（Binlog）同库），不展示「约定」卡片。

**运维实现约束（不在健康页渲染）**：Connector status 循环默认 30s（`STATUS_INTERVAL_SEC`）；offset + 就绪评估默认 300s（`OFFSET_INTERVAL_SEC`）。进程日志写入 `logs/cdc-manager.log`（按天轮转，保留 30 份），**前端不拉日志**。当前时区由 timezone 信息卡展示。启动/停止用 `start.sh` / `start.ps1`、`stop.sh` / `stop.ps1`，默认 `0.0.0.0:8080`。

### 5.16 Dataphin 任务控制面 `/dataphin`

展示本服务队列 `cdc_dataphin_task`，**不是** Dataphin 生产运维台。任务由 **新增库 / 新增 ODS（数仓）表** 自动入队，后台按计算模板 Create-Submit-Publish；控制台 **不能** 手工新建、改代码、改调度。侧栏不展示入口，主要从接入详情 Dataphin Tab 使用。

`enabled` 由后端 `dataphin_ready()` 判定：**`DATAPHIN_ENABLED=true` 且 AK ID / AK Secret / 租户 ID / 项目 ID 都非空**。`create_enabled` 另需五个 `DATAPHIN_TPL_*_ID` 齐全，缺哪个由 `missing_templates` 给出；`DATAPHIN_CONSOLE_BASE` **不参与** `enabled`，只决定 `ops_url` / `instance_url` / `create_url` 是否有值。进入页调一次 `GET /api/v1/dataphin/tasks?limit=1` 读 `enabled` / `create_enabled` / `missing_templates`。

- `enabled=false`：页顶 Alert（`DataphinTaskTable.disabledMessage`）「未配置 `DATAPHIN_*`。配置后可自动创建新库 / 新 ODS 任务；「同步历史」反查已有节点，「入队缺失并创建」补齐缺口；失败可重试，未发布的可发布，已发布的可重新发布或下线。」表区空态「Dataphin 未配置」，不轮询。
- `enabled=true` 且 `create_enabled=false`：页顶 Alert「未配置计算模板 Id：…。补齐后新任务才会自动创建。」，入队类按钮禁用。
- `enabled=true`：进入页自动查一次；空态「无 Dataphin 任务」。

**筛选**：实例（可搜索）、库（级联）、类型（`kind`）、**运维状态**（`ops_status`）、**队列状态**（`status`）。按钮：重置 / 查询 / **同步历史**（在筛选行内，不在页头）/ **入队缺失并创建**（须 `create_enabled`）。

`GET /api/v1/dataphin/tasks?instance=&schema=&status=&ops_status=&kind=&limit=&offset=`，`limit` 默认 50、上限 200；本页固定取 **200** 后前端分页。响应含 `enabled`、`create_enabled`、`missing_templates`、`count`、`limit`、`offset`、`items`，以及 `console`（`{ base, project_id, tenant_id, env, ingestion_dir, readiness_dir }`，供创建链接兜底）。列表加载**不打 Dataphin**。

**列**

| 列 | 内容 |
| --- | --- |
| 任务 | 主文 `task_name` 等宽；有 `ops_url` 时主文变超链接 + 尾部外链图标（新标签）。副文 `task_kind` |
| 对象 | `dataphinObject()`：`schema_ingestion` 只给 `src_instance`；`dwd_readiness` 给 `src_instance.src_schema · src_table.table_mode`；其余 `src_instance.src_schema` |
| 目录 | `directory` 等宽 12px |
| 计算模板 | `template_name` |
| 调度模板 | `schedule_template`（只读名；cron 由后台固化） |
| 上游 | `upstreams` 逗号拼接，空为「—」 |
| 队列 | `task.status` → a-tag：pending 蓝「排队中」/ running 橙「创建中」/ succeeded 绿「已完成」/ failed 红「失败」/ cancelled 灰「已取消」；`error_message` 作 title |
| 运维 | `ops_status` 文案：published 绿「已发布」/ paused 橙「已暂停」/ unpublished 灰「未发布」，空为「—」。同级跟 `DataphinTaskActions` 下拉：**详情 / 运维 / 同步状态 / 下线 / 发布 / 重试 / 入队创建 / 在控制台创建 / 查看周期实例** |
| 更新 | `updated_at`（分区时区）；副文 `operator` |

**注意**：`task.status` 是队列态（后台创建进度），`ops_status` 是 Dataphin 运维态，两者独立展示。`error_message` 除桌面 title 外仍在详情抽屉底部红字展示。重试 / 重新入队会把行复位 `pending` 并清空 `submit_id` / `ops_status` / `ops_synced_at`（避免「排队中」仍显示上次的「已发布」），保留 `file_id` 与 `node_id`：FileId 供复用，NodeId 供下线判断与控制台深链。

**操作菜单可用性**

| 动作 | 出现条件 | 行为 |
| --- | --- | --- |
| 详情 | 始终 | 打开只读抽屉 |
| 运维 | `ops_url` 非空 | 新标签打开 Dataphin 周期任务节点 |
| 同步状态 | `id` 存在 | `POST /dataphin/tasks/{id}/sync-ops`，Toast「已同步运维状态」 |
| 下线 | 队列态非 pending / running，且生产节点仍在：`ops_status ∈ {published, paused}`，或有 `node_id` 但运维态尚未同步（空） | 二次确认（danger）：「将下线 {task_name} 的生产调度，代码节点保留（不是删除）。」→ `POST .../offline` |
| 发布 / 重新发布 | 队列态非 pending / running，且（已在生产，或有 `file_id`，或 `ops_status=unpublished`）；已在生产 = published / paused，或运维态未同步但有 NodeId | 已在生产显示「重新发布」，二次确认复用 FileId、按后端当前配置重新提交发布（包含调度 / 执行失败重试参数），不先下线或删除节点，配置变更需先重启后端；已暂停时提示可能恢复调度。→ `POST .../publish`，返回 `pending` 时 Toast「已入队重新发布」，先用返回任务替换本地行并启动轮询，再刷新列表，避免刷新失败丢失排队状态；确认框打开及请求期间防止重复发布。未发布节点保留「发布」，仅补发控制台待发布记录，不应用后端新配置 |
| 重试 | `task.status ∈ {failed, cancelled}` | 二次确认：「将 {task_name} 复位为排队中，后台按计算模板重新创建-提交-发布（失败原因：{error_message}）。」→ `POST .../retry`（清空 `submit_id` / `ops_status` / `ops_synced_at`，保留 `file_id` / `node_id`） |
| 入队创建 | 就绪任务上下文（`instance` / `schema` / `table` / `mode` 齐），且队列态非 pending / running | 二次确认：「将按计算模板创建并发布 {i}.{s}.{t}.{m} 的就绪检测任务；已有节点时复用 FileId 重新提交，不删除代码节点。」→ `POST /dataphin/readiness/create` |
| 在控制台创建 | 无 `file_id` 且无 `node_id` | 打开「在 Dataphin 控制台创建任务」弹层 |
| 查看周期实例 | `instance_url` 非空 | 新标签打开周期实例页 |

**详情抽屉**（只读，`ResizableDrawer` 宽 640）：类型 + 队列状态 + 运维状态、对象、目录、计算模板 / 调度模板（旁注 cron 后台固化）、上游 + `PeriodDiff=0`、`file_id` / `node_id` / `submit_id`（空为「—」）、运维 / 查看周期实例链接；参数表 **Key / Value / Description**（全部只读，容错大小写字段）；`error_message` 红字（有才显示）；底部「同步 / 更新 / 结束」三时间。页内提示「params 只读。后台按计算模板 Create-Submit-Publish；失败可「重试」。」

**创建弹层**（`createSpecOf` / `expectedReadinessSpec`）

- 顶部说明：配置了计算模板 Id 时，新库 / 新 ODS（数仓）表会由后台自动创建-提交-发布；此处用于手工对照。也可点「打开控制台」进入下列目录（目录不存在时会自动创建），新建 Python 任务、开启「使用模板」，按参数填写后提交。
- 展示任务名、目录、计算模板、调度模板、上游。
- 参数表（两列：参数 / 值）+「复制参数」（复制形如 `key = value` 的片段）。
- 「打开控制台」：先 `GET /api/v1/dataphin/create-url?directory=` 解析落地 URL（有已同步任务则复用其 `file_id`；目录不存在时后端创建），再新标签打开；解析失败则禁用并提示。

**同步历史**：`POST /api/v1/dataphin/tasks/sync`（需登录，`{ instance?, schema_name?, dry_run?, include_readiness?, enqueue_missing? }`）。按目录约定从 Dataphin 反查已有代码节点（含未发布）写入本队列。二次确认文案：「按目录约定从 Dataphin 反查已有代码节点（含未发布）写入本队列。范围：`{scope}`（不受类型/状态筛选影响）。不创建任务；未发布的可在列表里点「发布」（须控制台已提交）。未找到的只报告。」范围 = 当前实例 / 库，都空为「全部已接入库 / ODS（数仓）」。

**入队缺失并创建**：同接口加 `enqueue_missing=true`（须 `create_enabled`）。反查范围为**已启用**（`enabled=1`）的库 / ODS（数仓）表。Dataphin 找不到的约定任务入队 `pending` 由后台创建（创建前先探查同名节点，命中即复用 `FileId`，**不**重复 Create）；已有 `file_id` / `node_id` 的写回本队列，队列中仍 `pending` 的保持排队由后台复用后提交发布。二次确认文案：「反查范围 `{scope}` 的约定任务，Dataphin 找不到的按计算模板入队，由后台创建-提交-发布。已有 FileId / NodeId 的只写回本队列，不重复创建。」Toast 汇总含 `入队 N`（`res.enqueued`）。

- 命中写入/更新为 `succeeded`（补 `file_id` / `node_id`）；队列态 `pending` / `running` 的行不覆盖，`cancelled` 默认跳过（`enqueue_missing` 时重新入队）。
- 返回 `{ dry_run, enqueue_missing, expected, imported, updated, skipped, missing, enqueued, skipped_running, skipped_cancelled, already_queued, items[] }`；`items[].action` ∈ imported / updated / missing / enqueued / skipped_running / skipped_cancelled / already_queued。
- `missing=0` → Toast「期望 N：导入 a，更新 b，跳过 c，未找到 0」。
- `missing>0` → Toast 同文案（warning）+ 警告弹层列出前 15 个任务名，超出加「等另 N 条」。
- 前端超时 300s。

**同步运维状态**（接入详情 Dataphin Tab）

- `POST /api/v1/dataphin/tasks/sync-ops`（本库接入链路任务）：返回 `{ instance, schema, count, published, paused, unpublished }`。
- `POST /api/v1/dataphin/readiness/sync-ops`（ODS（数仓）就绪任务）：body `{ instance, schema_name, tables? }`；`tables` 省略刷该库全部 ODS 配置，`[]` 则不打 Dataphin。返回同上并附 `imported/updated/skipped/missing`。超时 300s。

**打开 Dataphin 节点**（新标签，`rel=noopener`）

- 链接由后端拼好放在列表项 `ops_url`（周期任务节点）与 `instance_url`（周期实例），前端 **禁止** 硬编码控制台域名。
- 出现条件：后端已配 `DATAPHIN_CONSOLE_BASE` 且该任务有 `node_id`（节点）/ `node_id+submit_id`（实例）；否则字段为 `null`，菜单项禁用或直接不渲染。
- 未配 `DATAPHIN_CONSOLE_BASE`：队列照常，外链全部不出现；勿 toast 报错。

**入队规则（界面文案，与后端一致）**

```text
新增库
  [仅实例第一库] cdc_schema_ingestion_{instance}
    → cdc_schema_evolve_{instance}_{schema}
    → cdc_ods_load_{instance}_{schema}
    → cdc_dwd_load_{instance}_{schema}

新增 ODS（数仓）表（独立消费 DAG 根，不挂入仓链）
  ods_cdc_{schema}__{table}_{instance}_{mode}
```

新增库 / 重新启用库按上述链路入队 `pending`；新增 ODS（数仓）表入队该表就绪任务。加表 / 移出表 / 触发初始化 **不**额外入队 Dataphin 任务（库级任务已存在，表清单读 `cdc_table`）。停用库取消该库 **pending** 接入队列任务，并**下线**库级 Dataphin 任务（保留代码节点目录行，启用后复用）；实例级 `schema_ingestion` 与存量 `stg_load` 不动。停用 / 删除 ODS（数仓）取消该表 **pending** 就绪任务并下线已发布节点。

队列态 `pending` / `running` 由后台 `drain_dataphin_tasks` 串行推进：上游未发布成功的挂起到下一轮；源库 / ODS 已停用的直接置 `cancelled`（若已误发布则先下线）；失败可在行内「重试」复位 `pending`。

状态色：排队灰、创建中蓝、已发布绿、失败/已取消橙。禁止失败行整行红底。

---

## 6. 全局交互

**搜索**：顶栏全局搜索已移除，不再提供跨模块搜索或触发聚合查询；各业务页面已有的搜索、筛选及接入详情表 / ODS Tab 的本地搜索保持不变。

**通知**：轮询 connectors，不健康数红点，Popover 点进详情；空态「全部健康」。

**危险确认**

| 操作 | 规则 |
| --- | --- |
| 暂停 | 停 binlog/落盘 |
| 恢复 / 重启 | 轻确认；重启含 tasks |
| 停止 | 停 Connector，任务关闭，之后可再恢复 |
| 停用库 | 输入 `instance.schema`；有 ODS（数仓）则失败弹窗，不可确认 |
| 删除实例 | 后端 409 `downstream_refs` 失败弹窗（列出库名）；无则输入名确认 |
| 移出表 | 有 ODS（数仓）则失败弹窗；否则 PUT Source include.list；include list 非空 |
| 删除 Connector | 所属库仍启用则失败弹窗；否则输入全名 |
| 触发初始化 | 入接入队列；由队列执行 init 轮次冷启动快照（删旧建新） |
| 刷新状态 / 采集 offset | 轻确认 |
| 配置 PUT | diff + 禁止 `***` |
| 更新系统模板 | 二次确认：只影响此后新建接入 |
| 删除自定义模板 | 输入模板名 |
| 删除 ODS（数仓）配置 | 输入 `table.mode` |
| 删除加载记录 | 输入 `instance.schema.table.layer.hour` |
| 同步历史（Dataphin） | 轻确认：不重新提交/发布，只反查写回 |
| 发布 / 重新发布 / 下线 Dataphin 任务 | 二次确认；重新发布复用 FileId 后入队提交发布，不先下线；未发布节点补发待发布记录；下线保留代码节点 |
| 取消接入队列任务 | 仅 pending |

写操作 loading、防重复。普通失败 Toast 展示 `detail`（字符串）。**409 `detail.code=downstream_refs`**：失败弹窗展示 `message` + `refs` 清单，点「知道了」关闭。

空态：Skeleton → 无数据 + 引导；筛选无结果给重置；502/503 Alert 常驻。

时间：绝对时间按 `PARTITION_TIMEZONE` 展示 `YYYY-MM-DD HH:mm:ss`（列表副文 `MM-DD HH:mm`），不补 `UTC` 后缀；API 出参为带偏移量 ISO8601（`dt_iso`）。审计 / 变更历史的筛选入参同样按该时区墙钟取值，换算为带偏移量 ISO 发送。`biz_hour_key=2026081314` → 配置时区下 `2026-08-13 14:00–15:00`。

---

## 7. 状态机

### 7.1 Connector 实际态优先

```
无 status                      → 未知（灰）
FAILED 或 healthy=false        → 失败（橙）   // 覆盖 desired=PAUSED
desired=PAUSED 且未失败        → 已暂停（橙）
desired=STOPPED                → 已停止（橙）
healthy 且 RUNNING             → 运行中（绿）
其它 state                     → 原文案（蓝）
desired=RUNNING 且非运行中     → 副文「期望不一致」
```

### 7.2 落地

表级：未落地（灰）→ 已落地/待 ODS（蓝）→ 已就绪（绿）。init 轮次进行中保持关闭。② 为小时结束 + quiet window，不是 OSS List。

库级（接入列表、Connector 落地列）：无行「无数据」；全落地；部分落地；全未就绪。schema_sink 为「—」。

---

## 8. 接口

| 用途 | 方法 | 路径 |
| --- | --- | --- |
| 登录 | POST | `/api/v1/auth/login` |
| SSO 回调 | POST | `/api/v1/auth/erp/current-user`（ERP JWT 换本服务会话） |
| 当前用户 | GET | `/api/v1/auth/me` |
| 退出 | POST | `/api/v1/auth/logout` |
| 实例 | GET/POST | `/api/v1/instances` |
| 实例 | GET/PUT/DELETE | `/api/v1/instances/{name}`（DELETE 有已启用库则 409 `downstream_refs`） |
| 库列表 | GET | `/api/v1/instances/{name}/schemas` |
| 接入库 | POST | `/api/v1/instances/{name}/schemas` |
| 启用库 | POST | `/api/v1/instances/{name}/schemas/{schema}/enable` |
| 停用库 | DELETE | `/api/v1/instances/{name}/schemas/{schema}` |
| 增删表 | PATCH | `/api/v1/instances/{name}/schemas/{schema}/tables` |
| 接入队列 | GET | `/api/v1/instances/{name}/schemas/{schema}/onboard-tasks`（`status` / `limit` 默认 50 上限 200 / `offset`；响应含 `count` / `queued_tables` / `items`） |
| 取消队列 | POST | `/api/v1/instances/{name}/schemas/{schema}/onboard-tasks/{id}/cancel` |
| 触发全量初始化 | POST | `/api/v1/instances/{name}/schemas/{schema}/snapshot` |
| ODS（数仓） | GET/POST | `/api/v1/instances/{name}/schemas/{schema}/dwd-tables`（GET 支持 `table=`） |
| ODS（数仓） | PUT/DELETE | `/api/v1/instances/{name}/schemas/{schema}/dwd-tables/{table}/{mode}` |
| Dataphin 队列 | GET | `/api/v1/dataphin/tasks`（`instance` / `schema` / `status` / `ops_status` / `kind` / `limit` 默认 50 上限 200 / `offset`；响应含 `enabled` / `console`；每项含 `ops_status` / `node_id` / `file_id` / `ops_url` / `instance_url`） |
| Dataphin 同步历史 | POST | `/api/v1/dataphin/tasks/sync`（`instance` / `schema_name` / `dry_run` / `include_readiness`） |
| Dataphin 链路运维刷新 | POST | `/api/v1/dataphin/tasks/sync-ops`（body `instance` / `schema_name`） |
| Dataphin 单任务运维刷新 | POST | `/api/v1/dataphin/tasks/{id}/sync-ops` |
| Dataphin 发布 / 重新发布 | POST | `/api/v1/dataphin/tasks/{id}/publish`（未发布节点须控制台已提交；已发布 / 暂停节点复位 pending 后复用 FileId 重新提交发布） |
| Dataphin 下线 | POST | `/api/v1/dataphin/tasks/{id}/offline`（保留代码节点） |
| Dataphin 就绪发布 / 下线 | POST | `/api/v1/dataphin/readiness/publish`、`/readiness/offline`（body `instance` / `schema_name` / `table` / `mode`） |
| Dataphin 就绪运维刷新 | POST | `/api/v1/dataphin/readiness/sync-ops`（body `instance` / `schema_name` / `tables?`；省略=整库 ODS 配置，`[]`=不打 Dataphin） |
| Dataphin 控制台落地 URL | GET | `/api/v1/dataphin/create-url?directory=`（需登录；返回 `directory` / `directory_file_id` / `create_url`） |
| Connector | GET | `/api/v1/connectors`（`instance` / `schema` / `role`，返回数组不翻页）、`/{name}` |
| Connector 新建 | POST | `/api/v1/connectors`（**后端存在，前端不提供手搓入口**） |
| 配置 | PUT | `/api/v1/connectors/{name}/config` |
| 启停 | POST | `/api/v1/connectors/{name}/pause\|resume\|stop\|restart` |
| 删除 Connector | DELETE | `/api/v1/connectors/{name}` |
| 模板 | GET/POST | `/api/v1/templates` |
| 模板 | GET/PUT/DELETE | `/api/v1/templates/{name}`（系统行禁删、role 固定） |
| Signal⓪ | GET/POST | `/api/v1/status/connectors`（`instance` / `schema`）、`/connectors/refresh` |
| 目录 | GET | `/api/v1/status/inventory`（`instance` / `schema` / `biz_hour_key` / `include_config` 默认 false；schema 项返回 `source_connector_mode`、`effective_source_name`、`effective_source`） |
| 就绪 | GET/POST | `/api/v1/status/readiness`（`biz_hour_key` 或 `from_hour`/`to_hour`，`landing_ready` / `is_ready`）、`/schema-readiness`（实例级 Schema，`instance` / `is_ready`）、`/readiness/evaluate`（未带库表时顺带 `schema_evaluated`） |
| Offset | GET/POST | `/api/v1/status/offsets`（业务：`instance`+`schema` 必填；Schema Topic：`instance`+`kind=schema_sink`，`table`/`from`/`to`/`limit` 默认 2000 上限 10000）、`/offsets/collect` |
| Binlog Offset | GET/POST | `/api/v1/status/binlog-offsets`（同上；`role ∈ {source, source_instance, source_init}`）、`/binlog-offsets/collect` |
| 加载记录 | GET | `/api/v1/status/load-records`（`layer` / `from_hour` / `to_hour` / `status` / `limit` 默认 200 上限 2000 / `offset`） |
| 加载总览 | GET | `/api/v1/status/load-summary?biz_hour_key=`（默认上一分区小时；界面只展示 ODS（Binlog）/ ODS（数仓）；`layers.stg` 仅存量） |
| ODS（数仓）统计 | GET | `/api/v1/status/dwd-stats`（`instance` / `schema`） |
| 接入数据量 | GET | `/api/v1/status/ingest-volume`（`from_hour` / `to_hour` **必填**，`instance` / `schema` / `table`） |
| 加载记录 | DELETE | `/api/v1/status/load-records/{instance}/{schema}/{table}/{layer}/{biz_hour_key}`（需登录；强制重跑） |
| 源库清单 | GET | `/api/v1/schema/mysql/databases?instance=` |
| 源 Schema | GET | `/api/v1/schema/mysql/latest`（`source` / `include_columns` / `onboarded_only`）、`/mysql/history`（`ddl_type` / `evolved` / `from` / `to` / `limit` 默认 100 上限 1000 / `offset`） |
| 仓 Schema | GET | `/api/v1/schema/warehouse/{stg\|ods\|dwd}/latest\|history`（库级 latest 默认 `include_columns=false`；单表默认带列；物理列与 `struct_fields` 带 `type_normalized`；`layer=stg` 仅存量含 `struct_fields`；history 支持 `evolved_only` / `from` / `to` / `limit` 默认 100 / `offset`，DWD 按 mode 拆行） |
| ODS（数仓）目标库 | GET | `/api/v1/schema/warehouse/databases`（候选来自 `DWD_BUSINESS_DBS`，未配置回退 `STARROCKS_DB`） |
| 仓内库下拉 | GET | `/api/v1/schema/warehouse/schemas?instance=` |
| 仓内表下拉 | GET | `/api/v1/schema/warehouse/tables?instance=&schema=&layer=`（`layer ∈ {stg, ods, dwd}`） |
| ODS（数仓）物理 Schema | GET | `/api/v1/schema/warehouse/dwd/latest?instance=&schema=&table=&mode=` |
| 审计 | GET | `/api/v1/audit`（`action` / `target` 子串 / `operator` / `from` / `to` / `limit` 默认 100 上限 1000 / `offset`） |
| 探活 | GET | `/health` → `{ status, timezone }` |
| 探活（别名） | GET/HEAD | `/`（同样返回 `{ status, timezone }`） |

前端**不调用** `/api/v1/status/readiness/{instance}/{schema}/{table}/{biz_hour_key}/finalize`（后端保留给调度侧）；`POST /api/v1/connectors`（新建 Connector）后端存在但前端不提供入口。前端会调用 `/status/connectors/refresh`、`/status/readiness/evaluate`、`/status/offsets/collect`、`/status/binlog-offsets/collect`。

| HTTP | UI |
| --- | --- |
| 400 | 表单/`detail`（含 include list 为空）；Connect 校验失败原样透传 |
| 401 | 清 token 跳登录 |
| 403 | 无权限页 `/403` 或提示 |
| 404 | 资源不存在提示（列表幂等跳过） |
| 409 | already exists / `downstream_refs`（失败弹窗列 refs） |
| 500 | 服务异常，展示 `detail` |
| 502 | 上游不可达（Connect / 源 MySQL / StarRocks / Dataphin），文案区分对象 |
| 503 | `StarRocks 未配置` 等，页顶常驻 Alert |
| 504 | 超时，提示重试（同步历史 300s） |
