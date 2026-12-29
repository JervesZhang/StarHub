# StarHub DAG 异步发布与统一审计实现设计

> 研发交付更新：Manager 控制面、统一审计、五类内置运行适配器、前端状态与审计查询、代码发布/回滚和 CI 门禁均已实现。下文保留原始设计背景；最终行为、验证结果与真实环境边界见 [交付清单](starhub_dag_delivery_checklist.md)、[实现状态](starhub_dag_implementation_status.md) 和 [部署手册](../../templates/airflow/STARHUB_DEPLOYMENT.md)。

日期：2026-12-29（Asia/Singapore）<br>
状态：已有控制面实现；真实集成待验收。<br>
适用范围：`star-hub-manager` 后端服务、异步发布 worker、审计 middleware、外部组件调用封装。<br>
关联文档：

- [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_publish_and_audit_plan.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_publish_and_audit_plan.md)
- [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_db_migration_plan.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_db_migration_plan.md)

---

## 1. 设计目标

本设计用于回答“数据库结构确定后，后端代码如何真正把 DAG 发布和统一审计做起来”。

本次目标不是局部修补，而是按已确认决策一次到位完成：

1. 异步 DAG 发布链路
2. CDC / JDBC / API 三类统一发布
3. 解析确认后再启用
4. 调度与重试真同步
5. 平台入口审计 + 外部组件调用审计一起落地
6. 后台 worker 常驻运行并可恢复未完成任务

---

## 2. 已确认决策

以下内容视为实现基线：

1. **发布走异步**
2. **数据模型拆分一步到位**
3. **CDC / JDBC / API 一起做**
4. **统一审计一起做**
5. **MWAA S3 路径前缀采用 `starhub/dags/`**

因此本设计不再考虑：

- 接口内同步等待完整发布完成
- 兼容 `hub_dag.job_id` 的长期实现
- 只做 CDC、后续再补 JDBC / API
- 先不上审计、后补治理链路

---

## 3. 目标模块拆分

建议新增或重构以下模块。

## 3.1 发布相关模块

- `app/services/dag_config_renderer.py`
  - 把 `hub_job + hub_dag + 业务配置` 渲染成 DAG JSON
- `app/services/dag_publish_s3.py`
  - 负责向 `starhub/dags/configs/...` 写配置对象
- `app/services/dag_release_tasks.py`
  - 负责创建、领取、续租、完成 `hub_release_task`
- `app/services/dag_release_worker.py`
  - 后台 worker 主循环
- `app/services/dag_release.py`
  - 编排发布动作：渲染、上传、确认解析、暂停/恢复、回写状态
- `app/services/dag_status_sync.py`
  - 从 Airflow 拉取实际状态并回写
- `app/services/dag_relations.py`
  - 维护 `hub_job_dag` 的读写和聚合判断

## 3.2 审计相关模块

- `app/audit_context.py`
  - 用 `contextvars` 维护 `trace_id / request_id / operator / caller_type / approval_id`
- `app/middleware/audit_middleware.py`
  - API 入口审计 middleware
- `app/services/api_audit.py`
  - 写 `hub_api_audit_log`
- `app/services/component_audit.py`
  - 写 `hub_component_call_log`
- `app/services/audited_airflow.py`
- `app/services/audited_s3.py`
- `app/services/audited_databricks.py`
- `app/services/audited_jdbc.py`
- `app/services/audited_kafka_connect.py`

## 3.3 现有模块改造点

- [`D:\program\personal\StarHub\star-hub-manager\app\services\jobs.py`](D:\program\personal\StarHub\star-hub-manager\app\services\jobs.py)
- [`D:\program\personal\StarHub\star-hub-manager\app\services\dag_registry.py`](D:\program\personal\StarHub\star-hub-manager\app\services\dag_registry.py)
- [`D:\program\personal\StarHub\star-hub-manager\app\services\airflow_client.py`](D:\program\personal\StarHub\star-hub-manager\app\services\airflow_client.py)
- [`D:\program\personal\StarHub\star-hub-manager\app\services\s3_client.py`](D:\program\personal\StarHub\star-hub-manager\app\services\s3_client.py)
- [`D:\program\personal\StarHub\star-hub-manager\app\main.py`](D:\program\personal\StarHub\star-hub-manager\app\main.py)
- [`D:\program\personal\StarHub\star-hub-manager\app\routers\starhub.py`](D:\program\personal\StarHub\star-hub-manager\app\routers\starhub.py)
- [`D:\program\personal\StarHub\star-hub-manager\app\routers\audit.py`](D:\program\personal\StarHub\star-hub-manager\app\routers\audit.py)

---

## 4. 发布状态机设计

## 4.1 Job 聚合状态机

建议 `hub_job.release_status` 使用以下状态：

- `pending_publish`
- `publishing`
- `published`
- `partially_active`
- `active`
- `disable_pending`
- `disabled`
- `parse_failed`
- `sync_failed`
- `failed`

### 状态说明

- `pending_publish`：已经登记了业务期望，但尚未进入 worker 执行。
- `publishing`：已有 `hub_release_task` 在执行。
- `published`：全部必需 DAG 的配置已写入，且 Airflow 已识别，但未全部达到最终激活态。
- `partially_active`：至少一部分 DAG 已激活，但并非全部必需 DAG 都激活。
- `active`：全部必需 DAG 已解析并已恢复运行。
- `disable_pending`：停用命令已下发，等待 worker 完成。
- `disabled`：任务业务上停用，且必需 DAG 已暂停或配置已按策略撤回。
- `parse_failed`：配置写入成功，但在解析超时窗口内 Airflow 未识别到全部必需 DAG。
- `sync_failed`：Airflow 状态拉取或比对失败。
- `failed`：其他不可归类失败，如模板渲染失败、S3 写入失败、参数非法。

## 4.2 DAG 实体状态机

建议 `hub_dag.publish_status` 使用以下状态：

- `pending`
- `publishing`
- `uploaded`
- `parse_confirming`
- `published`
- `resuming`
- `active`
- `pausing`
- `paused`
- `parse_failed`
- `sync_failed`
- `failed`

### 典型流转

#### 新发布

`pending -> publishing -> uploaded -> parse_confirming -> published -> resuming -> active`

#### 停用

`active -> pausing -> paused`

#### 解析失败

`uploaded -> parse_confirming -> parse_failed`

#### 同步失败

`active/published/paused -> sync_failed`

---

## 5. `hub_release_task` 异步任务模型

## 5.1 任务类型

建议最少支持以下 `task_type`：

- `publish_job`
- `enable_job`
- `disable_job`
- `update_schedule`
- `sync_job`
- `reconcile_dag`

后续可扩展：

- `retry_publish_dag`
- `delete_config`
- `rebuild_job_dags`

## 5.2 任务状态

`hub_release_task.status`：

- `pending`
- `running`
- `retry_wait`
- `succeeded`
- `failed`
- `cancelled`

## 5.3 抢占与租约

worker 抢任务建议采用：

1. 选取满足条件的任务：
   - `status in ('pending', 'retry_wait')`
   - `next_run_at <= now()`
   - 租约不存在或已过期
2. 以事务方式更新：
   - `status = 'running'`
   - `lease_owner = <worker-id>`
   - `lease_expires_at = now + lease_sec`
   - `started_at = now`
3. 执行过程中定期续租。
4. 完成后写：
   - `status = 'succeeded'` 或 `failed` 或 `retry_wait`
   - `finished_at`
   - `result_json` / `error_*`

## 5.4 重试策略

建议统一指数退避但受上限控制：

- 第 1 次失败：30 秒
- 第 2 次失败：60 秒
- 第 3 次失败：120 秒
- 之后逐步增加，上限 15 分钟
- `max_attempts` 默认 10

### 不建议重试的错误

以下错误建议直接 `failed`：

- 配置契约非法
- DAG 模板不支持
- 关键字段缺失
- 业务对象不存在
- 权限配置显式拒绝且确定不会自动恢复

### 建议重试的错误

- MWAA API 暂时不可用
- S3 Put/Get/List 短时失败
- Airflow 尚未解析完成
- Databricks / JDBC / Kafka Connect 超时类错误

---

## 6. 各业务动作的目标流程

## 6.1 `publish_job()`

当前 [`jobs.publish_job()`](D:\program\personal\StarHub\star-hub-manager\app\services\jobs.py) 是同步执行并直接登记 DAG。目标改造如下：

### 接口线程内

1. 校验任务生命周期与审批执行人。
2. 对 CDC 场景，完成 schema / connector 的前置业务动作。
3. 依据接入类型生成目标 DAG specs。
4. upsert `hub_dag` 实体。
5. upsert `hub_job_dag` 关系。
6. 更新 `hub_job.enabled = 1`、`hub_job.lifecycle = 'enabled'`。
7. 将 `hub_job.release_status = 'pending_publish'`。
8. 创建 `hub_release_task(task_type='publish_job')`。
9. 立即返回“已受理异步发布”，而不是伪装已完成启用。

### worker 内

1. 渲染所有目标 DAG 配置 JSON。
2. 写入 `starhub/dags/configs/<env>/current/` 与 `versions/`。
3. 更新 `hub_dag.publish_status = 'uploaded'`。
4. 轮询 Airflow 查询 DAG 是否可见。
5. DAG 可见后再调用 `set_paused(false)`。
6. 回写 `hub_dag.actual_paused = 0`、`airflow_seen = 1`。
7. 聚合计算 `hub_job.release_status`。

## 6.2 `enable_job()`

目标逻辑：

1. 如果任务已有 DAG 且配置存在，则生成 `enable_job` 任务。
2. 如果 DAG 配置缺失或还未发布成功，则内部退化成 `publish_job` + `resume`。
3. worker 执行时：
   - 必要时补发配置
   - 等待解析
   - 再解除暂停

## 6.3 `disable_job()`

目标逻辑：

1. 接口线程内只更新：
   - `enabled = 0`
   - `lifecycle = 'disabled'`
   - `release_status = 'disable_pending'`
   - 创建 `disable_job` task
2. worker 执行：
   - 遍历该 job 的必需 DAG
   - 若该 DAG 无其他启用中的 job 引用，则执行 pause / 配置撤回策略
   - 若仍被其他 job 引用，则仅更新关系与聚合状态，不暂停共享 DAG

## 6.4 `update_schedule()`

目标逻辑：

1. 接口线程内更新 `hub_job.schedule_json`。
2. 同时更新关联 DAG 的 `desired_schedule_json`。
3. 创建 `hub_release_task(task_type='update_schedule')`。
4. worker 重新渲染 JSON，发布新版本。
5. 等待 Airflow 解析生效。
6. 回写 `actual_schedule_json`。

---

## 7. DAG JSON 渲染设计

## 7.1 统一入口

建议提供统一函数，例如：

- `render_job_dag_configs(db, job_id) -> list[DagConfigArtifact]`

内部按 `ingest_type + run_kind + template_name` 分流。

## 7.2 三类接入统一规则

### CDC

- `schema_load`
- `binlog_load`
- `ods_load`

### JDBC

- `ods_load`

### API / Collect

- `ods_load`

## 7.3 输出对象建议

```python
@dataclass
class DagConfigArtifact:
    dag_id: str
    publish_version: int
    current_key: str
    versioned_key: str
    payload: dict[str, Any]
    sha256: str
```

这样可以把“渲染结果”和“发布动作”分离，方便单测。

---

## 8. S3 配置发布设计

## 8.1 路径规范

基于已确认前缀：

- 代码：`s3://<bucket>/starhub/dags/...`
- 配置 current：`s3://<bucket>/starhub/dags/configs/<env>/current/...`
- 配置 versions：`s3://<bucket>/starhub/dags/configs/<env>/versions/...`

## 8.2 写入顺序

建议顺序：

1. 先写 `versions/` 对象
2. 再写 `current/` 对象
3. 成功后记录 `hub_dag_publish_log`
4. 更新 `hub_dag.config_*`

原因：

- 先存不可变版本，后覆盖 current，便于失败排障。

## 8.3 配置撤回策略

默认推荐：

- 禁用任务时，`current/` 对象保留，但写 `enabled=false`
- 仅在明确无引用、且要做彻底清理时，才删除 `current/`

这样做的优点：

- 回滚简单
- Airflow 侧语义更稳定
- 减少“删了文件但 DAG 还没刷掉”带来的不一致

---

## 9. Airflow 状态同步设计

## 9.1 同步内容

对每个 DAG 至少同步：

- DAG 是否存在
- `is_paused`
- Airflow 返回的基础调度字段
- 最近运行状态（若需要前端展示）

## 9.2 同步时机

### 发布链路内同步

在 `publish_job / enable_job / disable_job / update_schedule` worker 中同步。

### 周期性对账同步

增加常驻周期任务，例如：

- 每 30 秒扫描一批 `publish_status in (...)` 的 DAG
- 校正 `actual_paused` / `airflow_seen` / `actual_schedule_json`

### 启动恢复同步

应用启动后扫描：

- `hub_release_task.status in ('running', 'retry_wait', 'pending')`
- `hub_dag.publish_status in ('publishing', 'uploaded', 'parse_confirming', 'resuming', 'pausing', 'sync_failed')`

对中间状态任务做恢复或重入。

---

## 10. API 返回口径改造

当前 [`jobs.job_out()`](D:\program\personal\StarHub\star-hub-manager\app\services\jobs.py) 只返回：

- `lifecycle`
- `enabled`
- `run_status`

这已经不足以表达真实发布情况。

## 10.1 `job_out()` 新增字段建议

| 字段 | 含义 |
| --- | --- |
| `release_status` | 聚合发布状态 |
| `airflow_ready` | 是否已被 Airflow 识别 |
| `actual_enabled` | 是否已在 Airflow 实际启用 |
| `last_release_error` | 最近一次发布错误 |
| `last_release_requested_at` | 最近一次发布请求时间 |
| `last_released_at` | 最近一次成功发布时间 |
| `last_synced_at` | 最近一次状态同步时间 |
| `release_task_id` | 最近一次异步任务 ID |

## 10.2 新增任务查询接口建议

### 发布任务查询

- `GET /api/v1/jobs/{job_id}/release-tasks`
- `GET /api/v1/release-tasks/{task_id}`

### DAG 发布详情查询

- `GET /api/v1/jobs/{job_id}/dags`
- `GET /api/v1/dags/{dag_id}/publish-history`

### 审计查询

- `GET /api/v1/audit/api`
- `GET /api/v1/audit/component-calls`

可以保留现有 `/api/v1/audit` 作为旧 CDC 审计查询，或将其重命名为 legacy 入口。

---

## 11. 审计上下文设计

## 11.1 上下文字段

建议统一管理以下字段：

- `trace_id`
- `request_id`
- `parent_request_id`
- `operator`
- `operator_role`
- `caller_type`
- `approval_id`
- `requester`
- `reviewer`
- `job_id`
- `dag_id`
- `release_task_id`

## 11.2 继承规则

### API 请求

由 middleware 创建新的 `trace_id / request_id`。

### 审批代执行

保留同一个 `trace_id`，但：

- `operator` = 审批执行人或代执行 actor
- `requester` = 原申请人
- `approval_id` = 审批单 ID

### 后台异步任务

从 `hub_release_task.trace_id / request_id` 恢复上下文。

### 外部组件调用

不新开 trace，只继承当前上下文并写 `hub_component_call_log`。

---

## 12. API 入口审计 middleware 设计

## 12.1 目标

为所有 HTTP 请求自动写入口审计，不要求每个 router 手工调用。

## 12.2 基本流程

1. 请求进入 middleware。
2. 生成或继承：
   - `trace_id`
   - `request_id`
3. 记录开始时间。
4. 继续调用下游。
5. 根据响应或异常，统一写 `hub_api_audit_log`。

## 12.3 请求摘要建议

只记录必要摘要，不直接保存所有敏感原文：

- path params
- query params
- body 的脱敏后关键字段

敏感字段沿用现有 secret key redact 逻辑。

## 12.4 独立事务要求

审计写入必须使用独立 session：

- 不依赖当前 `get_db()` 的业务事务
- 即使业务回滚，也保留入口审计和失败记录

---

## 13. 外部组件调用审计封装

## 13.1 Airflow

将以下函数封装进 audited wrapper：

- `probe`
- `list_dag_runs`
- `get_dag_run`
- `list_task_instances`
- `set_paused`
- 后续新增 `get_dag` / `list_dags`

每次调用写：

- `component_type='airflow'`
- `action`
- `dag_id/run_id/task_id`
- `duration_ms`
- `success/error`

## 13.2 S3

将以下动作纳入审计：

- `get_object`
- `put_object`
- `list_objects_v2`
- `head_bucket`
- `assume_role`

特别记录：

- `bucket`
- `key`
- `etag`
- `aws_request_id`

## 13.3 Databricks

审计：

- SQL statement 提交
- statement 查询
- job run 查询
- 表存在性检查

特别记录：

- `statement_id`
- `warehouse_id`
- `workspace`

## 13.4 JDBC / StarRocks

审计：

- describe
- validate
- query

特别记录：

- datasource
- database
- table
- SQL digest

## 13.5 Kafka Connect

审计：

- create / update / delete connector
- pause / resume / restart
- status query

---

## 14. 后台 worker 挂载到 `app/main.py` 的方式

当前 [`app/main.py`](D:\program\personal\StarHub\star-hub-manager\app\main.py) 已经在 lifespan 中挂了多个后台 loop，例如：

- connector status
- collect / eval
- onboard tasks
- init monitor
- source stall monitor
- history cleanup

本次建议新增两类 loop：

## 14.1 发布 worker loop

职责：

- 扫描并执行 `hub_release_task`
- 续租长任务
- 完成状态回写

建议任务名：

- `dag-release-worker`

## 14.2 DAG 对账同步 loop

职责：

- 定期从 Airflow 拉取状态
- 修正 `actual_paused / airflow_seen / actual_schedule_json`
- 发现漂移时创建 `reconcile_dag` 任务或直接修正状态

建议任务名：

- `dag-status-sync`

## 14.3 启动恢复逻辑

在 lifespan 启动时执行：

1. recover 过期租约的 `hub_release_task`
2. 扫描中间态 DAG
3. 对超时中的发布任务标记为可重试或失败

---

## 15. 配置项扩展建议

建议在 [`app/config.py`](D:\program\personal\StarHub\star-hub-manager\app\config.py) 中新增：

| 配置项 | 含义 |
| --- | --- |
| `release_worker_enabled` | 是否开启发布 worker |
| `release_worker_interval_sec` | worker 扫描间隔 |
| `release_worker_batch_size` | 每轮处理任务数 |
| `release_worker_lease_sec` | 任务租约秒数 |
| `release_worker_max_attempts` | 默认最大重试次数 |
| `dag_status_sync_enabled` | 是否开启 DAG 对账同步 |
| `dag_status_sync_interval_sec` | DAG 对账周期 |
| `dag_status_sync_batch_size` | 每轮同步 DAG 数 |
| `audit_enabled` | 是否开启统一审计 |
| `audit_request_body_limit` | 请求摘要最大长度 |

注意：这些开关是运行期控制，不改变本次设计的目标结构。

---

## 16. 失败处理与补偿策略

## 16.1 S3 上传成功、Airflow 未解析

处理：

- `hub_dag.publish_status = parse_failed`
- `hub_job.release_status = parse_failed`
- 保留 `current/` 与 `versions/` 对象
- 允许后续重试同一 job / dag 的发布任务

## 16.2 DAG 已解析，但恢复暂停失败

处理：

- `hub_dag.publish_status = published` 或 `failed`（视是否确认已解析）
- `actual_paused` 保持 Airflow 查询值
- 通过重试任务再次调用 resume

## 16.3 部分 DAG 成功、部分失败

处理：

- job 聚合状态设为 `partially_active` 或 `failed`
- 关系到 `required_for_enable=1` 的 DAG 若失败，则 job 不得进入 `active`

## 16.4 审计失败

处理：

- 业务动作**不回滚**
- 记录本地错误日志
- 可选：后续再补 `audit_dead_letter`，但不是本次必需项

---

## 17. 代码改造顺序建议

为降低实现风险，推荐按以下顺序改代码：

1. **模型与 DDL**
   - `models.py`
   - `mysql_schema.sql`
   - `mysql_alter_starhub_dag_release.sql`
2. **审计上下文与独立 writer**
   - `audit_context.py`
   - `api_audit.py`
   - `component_audit.py`
3. **发布任务队列与 worker**
   - `dag_release_tasks.py`
   - `dag_release_worker.py`
4. **DAG 配置渲染与 S3 发布**
   - `dag_config_renderer.py`
   - `dag_publish_s3.py`
5. **Airflow 状态同步与发布编排**
   - `dag_release.py`
   - `dag_status_sync.py`
6. **业务入口改造**
   - `jobs.py`
   - `starhub.py`
7. **middleware 与背景循环挂载**
   - `main.py`
8. **新接口与查询视图**
   - 发布任务查询
   - 新审计查询

---

## 18. 验收标准

本设计落地后，至少应满足：

1. `POST /jobs/{job_id}/publish` 返回的是“已受理异步发布”，而不是假装立即成功。
2. `publish_job / enable_job / disable_job / update_schedule` 都通过 `hub_release_task` 进入后台执行。
3. CDC / JDBC / API 三类任务都能生成 DAG JSON 并进入同一发布链路。
4. Airflow 解析确认前，job 不得进入真实 `active` 状态。
5. 入口 API 与后台外部调用都能通过 `trace_id` 串起来。
6. 审计写入失败不会回滚业务成功结果。
7. 应用重启后，中间状态任务可以恢复。

---

## 19. 结论

StarHub DAG 发布从这里开始不再是“写 `hub_dag` + 调一下 pause API”，而是完整的控制面发布系统：

- 接口只负责受理和登记期望状态
- worker 负责发布、确认、重试和回写
- Airflow 解析成功后才算真正启用
- 审计贯穿入口请求、异步任务和所有外部组件调用

下一步建议继续补的文档是：

1. `starhub_dag_runtime_config_contract.md`
2. `starhub_dag_api_change_plan.md`
3. `starhub_dag_release_runbook.md`
