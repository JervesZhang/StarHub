# CDC 控制台前端开发规划

> 编写日期：2026-08-14  
> 参考原型：`docs/前端PRD.html`  
> 参考模板：`D:\rootdata\rootdata-web\apps\ingestion`

---

## 一、项目概述

CDC 控制台是一个面向数据平台工程师的运维管理界面，负责管理 MySQL CDC 接入任务、Kafka Connect Connector、落地就绪状态、Schema 演进历史等。

**技术选型**：Vue 3 + TypeScript + Ant Design Vue 4.x + Vue Router 4 + Pinia + Vite（Vue CLI 已于 2023 年弃用，改用 `create-vue` 官方脚手架，等效于"vue-cli 起项目"）

---

## 二、页面清单（对齐 PRD NAV）

| 路由 | 页面名称 | PRD 对应 |
|------|---------|---------|
| `/` | 控制台 / 快照总览 | `console` |
| `/instances` | 实例管理 | `instances` |
| `/tasks` | 接入任务列表 | `tasks` |
| `/tasks/:instSchema` | 接入任务详情 | `task-detail` |
| `/connectors` | Connector 列表 | `connectors` |
| `/connectors/:name` | Connector 详情 | `conn-detail` |
| `/readiness` | 落地就绪 | `readiness` |
| `/offsets` | 消费延迟 | `offsets` |
| `/schema/mysql` | 源表结构 | `sch-mysql` |
| `/schema/warehouse` | 仓内结构 | `sch-wh` |
| `/schema/diff` | 源/仓对照 | `sch-diff` |
| `/schema/history` | 变更历史 | `sch-hist` |
| `/audit` | 审计日志 | `audit` |
| `/health` | 服务健康 | `health` |
| `/login` | 登录 | 独立页 |

---

## 三、项目结构

```
cdc-web/
├── public/
├── src/
│   ├── api/                # 接口层（预留后端接入，当前 Mock）
│   │   ├── types.ts        # 全局类型定义（Task, Connector, ReadyRow 等）
│   │   ├── auth.ts         # POST /api/v1/auth/login
│   │   ├── instances.ts    # GET/POST/PUT/DELETE /api/v1/instances
│   │   ├── tasks.ts        # GET/POST /api/v1/instances/:inst/schemas
│   │   ├── connectors.ts   # GET/POST/PUT Connector CRUD
│   │   ├── readiness.ts    # GET /status/readiness
│   │   ├── offsets.ts      # GET /status/offsets
│   │   ├── schema.ts       # GET /schema/mysql/latest 等
│   │   └── audit.ts        # GET /api/v1/audit
│   ├── mocks/              # 接口 Mock 数据（与 PRD script 数据对齐）
│   │   └── data.ts
│   ├── stores/             # Pinia stores
│   │   ├── auth.ts
│   │   └── ui.ts
│   ├── composables/        # 共用 composable
│   │   └── useTimeZone.ts
│   ├── layouts/
│   │   ├── DefaultLayout.vue   # 顶部导航 + 左侧菜单
│   │   └── BlankLayout.vue     # 登录页
│   ├── components/         # 通用组件
│   │   ├── ComboSelect.vue     # 可搜索下拉（PRD combo）
│   │   ├── StatusTag.vue       # 状态标签
│   │   ├── PageHeader.vue      # 面包屑 + 标题 + 操作区
│   │   └── Pager.vue           # 分页
│   ├── views/
│   │   ├── console/
│   │   ├── instances/
│   │   ├── tasks/
│   │   │   ├── TaskListView.vue
│   │   │   └── TaskDetailView.vue
│   │   ├── connectors/
│   │   │   ├── ConnectorListView.vue
│   │   │   └── ConnectorDetailView.vue
│   │   ├── readiness/
│   │   ├── offsets/
│   │   ├── schema/
│   │   │   ├── MysqlSchemaView.vue
│   │   │   ├── WhSchemaView.vue
│   │   │   ├── SchemaDiffView.vue
│   │   │   └── SchemaHistoryView.vue
│   │   ├── audit/
│   │   ├── health/
│   │   └── error/
│   │       ├── NotFoundView.vue
│   │       └── ForbiddenView.vue
│   ├── router/
│   │   └── index.ts
│   ├── styles/
│   │   └── global.css          # CSS 变量，与 PRD :root 对齐
│   ├── App.vue
│   └── main.ts
├── index.html
├── vite.config.ts
├── tsconfig.json
└── package.json
```

---

## 四、接口层设计（预留后端接入）

所有接口函数当前使用 `mocks/data.ts` 中的静态数据，后端接入时只需替换实现，调用方无感知。

**接口层约定**：
```ts
// src/api/index.ts 统一 export
// 当前 Mock 实现：直接返回 Promise.resolve(mockData)
// 后端接入：替换为 axios.get/post(url, ...)

// 示例
export async function getTasks(params: TaskQuery): Promise<TaskListResp> {
  // TODO: return http.get('/api/v1/tasks', { params })
  return Promise.resolve(filterTasks(mockTasks, params))
}
```

**已梳理的 API 端点**（来自 PRD）：

| 方法 | 路径 | 功能 |
|------|-----|------|
| POST | `/api/v1/auth/login` | 登录 |
| GET | `/api/v1/instances` | 实例列表 |
| POST | `/api/v1/instances` | 新建实例 |
| PUT | `/api/v1/instances/:name` | 更新实例（改连接） |
| DELETE | `/api/v1/instances/:name` | 删除实例（?force=true） |
| GET | `/api/v1/instances/:inst/schemas` | 接入任务列表 |
| POST | `/api/v1/instances/:inst/schemas` | 新建接入任务（body 含 `source_connector_mode`） |
| PATCH | `/api/v1/instances/:inst/schemas/:sch/tables` | 管理接入表（增/减表） |
| POST | `/api/v1/instances/:inst/schemas/:sch/enable` | 重新启用并重选表/Source 模式 |
| DELETE | `/api/v1/instances/:inst/schemas/:sch` | 停用库（按模式刷新或删除 effective Source） |
| POST | `/api/v1/instances/:inst/schemas/:sch/snapshot` | 触发全量初始化 |
| GET | `/api/v1/connectors` | Connector 列表 |
| GET | `/api/v1/connectors/:name` | Connector 详情 |
| PUT | `/api/v1/connectors/:name/config` | 更新配置 |
| POST | `/api/v1/connectors/:name/pause` | 暂停 |
| POST | `/api/v1/connectors/:name/resume` | 恢复 |
| POST | `/api/v1/connectors/:name/restart` | 重启 |
| DELETE | `/api/v1/connectors/:name` | 删除 |
| POST | `/status/connectors/refresh` | 刷新 Connector 状态 |
| GET | `/status/readiness` | 表级落地就绪（?from_hour=&to_hour=） |
| GET | `/status/schema-readiness` | 实例 Schema 就绪 |
| POST | `/status/readiness/evaluate` | 立即评估（可顺带 schema） |
| GET | `/status/offsets` | 消费延迟（业务 schema 或 `kind=schema_sink`） |
| POST | `/status/offsets/collect` | 立即采集 |
| GET | `/schema/mysql/latest` | 源表结构 |
| GET | `/schema/warehouse` | 仓内结构 |
| GET | `/schema/diff` | 源/仓对照 |
| GET | `/schema/history` | 变更历史 |
| GET | `/api/v1/audit` | 审计日志 |
| GET | `/health` | 服务健康 |
| GET | `/api/v1/search` | 全局搜索 |

---


## 混合 Source 模式 UI / API（v2.35）

- 类型：`SourceConnectorMode = 'schema' | 'instance'`；`ConnectorRole` 包含 `source_instance`。
- 新建与重新启用请求携带 `source_connector_mode`，默认 `schema`；选择提示强调实例共享只是补充能力，高表量、高吞吐或反压风险库优先 schema 模式。
- inventory 的 schema 项读取 `source_connector_mode`、`effective_source_name`、`effective_source`；列表与详情运行态按 effective Source + Sink 计算，共享 Source 按 Connector 名去重。
- schema 详情中的实例共享 Source 只读，禁止暴露会影响同实例其它共享库的暂停、恢复、停止、重启和配置编辑动作。
- 加表更新 effective Source；共享模式由后端聚合全部 `enabled=1 AND source_connector_mode='instance'` 库表。
- 已启用库不支持在线切换。停用共享成员只刷新共享清单、保留 offsets；最后一个成员停用时只删除共享 Source，仍保留实例级 offsets；重新启用时可重新选择模式。
- 系统模板页展示 `source / source_instance / source_init / sink / schema_sink`，其中共享模板固定 `tasks.max=1`。

## 五、核心 UI 组件与 Ant Design 映射

| PRD 概念 | Ant Design Vue 组件 |
|---------|-------------------|
| 顶部导航栏 | `a-layout-header` |
| 左侧菜单（分组） | `a-menu` + `a-menu-item-group` |
| 页面标题区 | `a-page-header` 或自定义 |
| 数据表格 | `a-table` |
| 分页器 | `a-pagination` |
| 可搜索下拉（combo） | `a-select` (showSearch) 或 `a-auto-complete` |
| 日期/时间选择器 | `a-date-picker` / `a-select`（小时） |
| 全屏 overlay（新建接入） | `a-drawer`（`placement="right"`, width=800） |
| 侧边 drawer（管理表/详情） | `a-drawer`（placement="right", width=520-640） |
| 确认弹窗 | `a-modal` + `a-modal.confirm()` |
| 右键/更多菜单 | `a-dropdown` + `a-menu` |
| Toast | `a-message` |
| 状态标签 | `a-tag` |
| 卡片统计 | `a-statistic` 或 `a-card` |
| 通知弹出框 | `a-popover` |
| 代码/JSON 展示 | `a-typography-paragraph` + pre |
| Tabs | `a-tabs` |
| 复选框组（选表） | `a-checkbox-group` |

---

## 六、布局方案

参考 `ingestion` 的 `DefaultLayout.vue` 模式，但因为 CDC 是**独立项目**（不接入 `@rootdata/layout` 包），自行实现：

```
┌──────────────────────────────────────────────┐
│  [C] CDC  [搜索框]  CDC控制台·TZ  帮助 通知 头像  │  Header（固定 52px）
├──────────┬───────────────────────────────────┤
│  CDC     │  面包屑                            │
│  ▸ 控制台 │  页面标题           [操作按钮]     │
│  ▸ 实例  │  筛选区                            │
│  ▸ 接入  │                                    │
│  CDC运行  │  表格/卡片内容                     │
│  ▸ Conn  │                                    │
│  ...     │  分页                              │
└──────────┴───────────────────────────────────┘
```

左侧菜单宽度 220px，使用 `a-layout-sider` + `a-menu`，分组用 `a-menu-item-group`。

---

## 七、颜色与 CSS 变量

与 PRD `:root` 完全对齐，在 `src/styles/global.css` 中定义：

```css
:root {
  --brand: #1f7a4d;
  --brand-soft: #e7f4ec;
  --sidebar: #f4f6f5;
  --page: #f5f7f6;
  --line: #eeeeee;
  --text: #1a1a1a;
  --muted: #8c8c8c;
  --success: #1f7a4d;
  --info: #2563eb;
  --warn: #d97706;
}
```

Ant Design Vue `ConfigProvider` 注入 token 与此对齐（`colorPrimary: '#1f7a4d'`）。

---

## 八、时区约定

- 全局常量 `TZ = "Asia/Shanghai"`（实际从 `GET /health` 读取）
- 所有时间显示加 UTC 后缀或 TZ 后缀，与 PRD 一致
- `dayjs` + `dayjs/locale/zh-cn` 处理时间格式化

---

## 九、Mock 数据策略

`src/mocks/data.ts` 直接导出 PRD script 中的 `INST / TASKS / CONNS / TBL / READY / AUDIT` 静态数据。开发期接口函数从此文件读，后端就绪后替换为真实 HTTP 调用。无需引入 MSW 等库，保持零依赖 mock。

---

## 十、认证

PRD 原型：POST `/api/v1/auth/login`（admin/admin），返回 token，存 `localStorage`，axios 请求头带 `Authorization: Bearer <token>`。未登录跳 `/login`（路由守卫）。

---

## 十一、脚手架初始化命令

```bash
# 在 D:\CDC 下执行
npm create vue@latest cdc-web
# 选项：TypeScript ✓, Vue Router ✓, Pinia ✓, ESLint ✓
# 不选 Vitest / Cypress（后期可补）

cd cdc-web
npm install
npm install ant-design-vue @ant-design/icons-vue
npm install dayjs axios
npm install -D @types/node
```

---

## 十二、开发阶段划分

### Phase 1 - 骨架（1-2天）
- [x] 脚手架初始化（`create-vue`）
- [ ] 全局样式 / CSS 变量
- [ ] `ConfigProvider` 主题注入
- [ ] `DefaultLayout`（Header + Sider + RouterView）
- [ ] 路由配置（14条路由）
- [ ] 登录页 + auth store + 路由守卫
- [ ] mock 数据文件
- [ ] API 层骨架（函数签名全部定义，Mock 实现）

### Phase 2 - 核心业务页面（3-5天）
- [ ] 接入任务列表（筛选 + 表格 + 分页）
- [ ] 接入任务详情（6个 Tab）
- [ ] 新建接入（Drawer + 选表 + 校验）
- [ ] 管理接入表（Drawer）
- [ ] 停用/删除确认弹窗
- [ ] Connector 列表（Tab 分组 + 筛选）
- [ ] Connector 详情（状态 + 操作 + 配置编辑）

### Phase 3 - 运行态页面（2-3天）
- [ ] 控制台总览（卡片 + 失败告警 + 运行中列表）
- [ ] 实例管理（列表 + 新建/编辑 Overlay）
- [ ] 落地就绪（日期时间筛选 + 表格 + 卡片统计）
- [ ] 消费延迟
- [ ] 全局搜索弹出（Header 搜索框）
- [ ] 通知弹出（不健康 Connector）

### Phase 4 - Schema 页面（2天）
- [ ] 源表结构（列表 + 列详情 Drawer）
- [ ] 仓内结构（STG/ODS Tab）
- [ ] 源/仓对照（diff 表格）
- [ ] 变更历史（源/仓 Tab）

### Phase 5 - 收尾（1天）
- [ ] 审计日志
- [ ] 服务健康
- [ ] 错误页（404 / 403）
- [ ] 全局 Toast 统一
- [ ] 后端接口联调说明文档

---

## 十三、与 ingestion 模板的差异

| 项目 | ingestion | CDC |
|-----|-----------|-----|
| 脚手架 | pnpm monorepo | 独立 npm 项目 |
| 布局 | `@rootdata/layout` AppLayout | 自实现 Ant Design Layout |
| 认证 | `@rootdata/auth` SSO | 简单 username/password + JWT |
| HTTP | `@rootdata/http` | 直接 axios |
| 主题 | `@rootdata/theme-antd` | ConfigProvider token 直配 |
| 代码生成 | orval + OpenAPI | 无（API 预留，手写 axios 函数） |
| 状态管理 | Pinia + TanStack Query | Pinia（简单场景直接 composable） |

---

## 十四、文件参考

- 原型文件：[前端PRD.html](./前端PRD.html)
- 模板参考：`D:\rootdata\rootdata-web\apps\ingestion`
