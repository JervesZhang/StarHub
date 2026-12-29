# StarHub DAG API 变更设计

> 研发交付更新：Manager 控制面、统一审计、五类内置运行适配器、前端状态与审计查询、代码发布/回滚和 CI 门禁均已实现。下文保留原始设计背景；最终行为、验证结果与真实环境边界见 [交付清单](starhub_dag_delivery_checklist.md)、[实现状态](starhub_dag_implementation_status.md) 和 [部署手册](../../templates/airflow/STARHUB_DEPLOYMENT.md)。

日期：2026-12-29（Asia/Singapore）<br>
状态：接口已实现；真实环境回放待验收。<br>
适用范围：`/api/v1/jobs`、`/api/v1/dags`、`/api/v1/runs`、审计查询接口、异步发布任务查询接口。<br>
关联文档：

- [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_publish_and_audit_plan.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_publish_and_audit_plan.md)
- [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_db_migration_plan.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_db_migration_plan.md)
- [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_async_release_and_audit_impl.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_async_release_and_audit_impl.md)
- [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_runtime_config_contract.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_runtime_config_contract.md)

---

## 1. 目标

当前 StarHub Manager 的接口口径仍基于“同步登记 DAG”的老语义，主要问题是：

1. `publish` / `enable` / `disable` / `update_schedule` 看起来像同步完成。
2. `job_out` 只返回 `lifecycle` / `enabled` / `run_status`，无法表达：
   - 是否已经进入异步发布
   - Airflow 是否已识别
   - 是否已经真正恢复运行
3. `/api/v1/dags` 仍偏向“登记列表”，缺少发布状态与版本信息。
4. `/api/v1/audit` 只有旧 `cdc_audit_log` 视图，缺少入口审计与组件调用审计。

因此需要定义新的 API 口径，明确：

- 业务期望状态
- 异步任务状态
- DAG 发布状态
- Airflow 实际状态
- 统一审计查询视图

---

## 2. 总体变更原则

## 2.1 保持主路径稳定

尽量保留现有主路径：

- `/api/v1/jobs`
- `/api/v1/jobs/{job_id}`
- `/api/v1/dags`
- `/api/v1/runs`

减少前端和外部调用方迁移成本。

## 2.2 行为改造优先于路径改造

路径尽量不动，但：

- 响应字段会扩展
- 部分接口的成功语义将从“同步完成”变为“异步受理”

## 2.3 新能力新增新接口

以下能力建议新增独立接口：

- 发布任务查询
- 发布历史查询
- 新审计查询

---

## 3. 行为语义变更总览

| 接口 | 旧语义 | 新语义 |
| --- | --- | --- |
| `POST /api/v1/jobs/{job_id}/publish` | 同步创建 Connector / 登记 DAG / 启用 | 受理异步发布任务，立即返回受理结果 |
| `POST /api/v1/jobs/{job_id}/enable` | 同步启用 | 受理异步启用任务 |
| `POST /api/v1/jobs/{job_id}/disable` | 同步停用 | 受理异步停用任务 |
| `PUT /api/v1/jobs/{job_id}/schedule` | 同步改调度 | 受理异步调度同步任务 |
| `GET /api/v1/jobs` | 只看业务状态 | 同时展示发布状态与 Airflow 实际状态 |
| `GET /api/v1/dags` | DAG 登记列表 | DAG 实体 + 发布状态 + 版本信息 |
| `GET /api/v1/audit` | 旧 CDC 审计 | 保留为 legacy 或兼容视图 |

---

## 4. Job 查询接口变更

## 4.1 `GET /api/v1/jobs`

### 保留查询参数

继续保留：

- `keyword` / `q`
- `ingest_type`
- `source` / `source_ref`
- `run_status`
- `missing_done`

### 新增查询参数建议

| 参数 | 说明 |
| --- | --- |
| `release_status` | 聚合发布状态过滤 |
| `airflow_ready` | 是否已被 Airflow 识别 |
| `actual_enabled` | 是否已在 Airflow 实际启用 |
| `has_release_error` | 是否存在最近发布错误 |

### 返回对象新增字段

在当前 `job_out()` 基础上增加：

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `release_status` | `string` | 任务聚合发布状态 |
| `airflow_ready` | `bool` | 必需 DAG 是否都已被 Airflow 识别 |
| `actual_enabled` | `bool` | Airflow 聚合实际启用状态 |
| `release_task_id` | `int|null` | 最近一次异步任务 ID |
| `last_release_requested_at` | `string|null` | 最近一次发布请求时间 |
| `last_released_at` | `string|null` | 最近一次成功发布时间 |
| `last_synced_at` | `string|null` | 最近一次同步时间 |
| `last_release_error` | `object|null` | 最近一次发布错误摘要 |

### `run_status` 新口径建议

当前 `run_status` 建议保留，但改成前端展示用聚合状态，而不是底层真实发布状态。

推荐映射：

| 条件 | `run_status` |
| --- | --- |
| `lifecycle = pending_approval` | `pending_approval` |
| `lifecycle = rejected` | `rejected` |
| `enabled = false` 且 `release_status in ('disabled','disable_pending')` | `disabled` |
| `release_status in ('pending_publish','publishing')` | `publishing` |
| `release_status = parse_failed` | `parse_failed` |
| `release_status = sync_failed` | `sync_failed` |
| `release_status = active` | `running` |
| 其他 | `registered` |

---

## 4.2 `GET /api/v1/jobs/{job_id}`

详情接口除列表字段外，建议追加：

| 字段 | 含义 |
| --- | --- |
| `dag_count` | 关联 DAG 总数 |
| `required_dag_count` | 必需 DAG 数量 |
| `active_dag_count` | 当前已 active 的 DAG 数量 |
| `release_summary` | 发布聚合摘要 |
| `dags` | 可选，内嵌 DAG 摘要列表 |

### `release_summary` 示例

```json
{
  "release_status": "publishing",
  "airflow_ready": false,
  "actual_enabled": false,
  "release_task_id": 1024,
  "last_release_requested_at": "2026-12-29T09:30:00+08:00",
  "last_released_at": null,
  "last_release_error": null
}
```

---

## 5. Job 写接口行为变更

## 5.1 `POST /api/v1/jobs/{job_id}/publish`

### 旧语义

- 同步创建 Connector / 登记 DAG / 置 enabled

### 新语义

- 仅受理异步发布任务
- 返回 202 或 200 均可，但建议 **202 Accepted** 更清晰

### 推荐响应

```json
{
  "accepted": true,
  "job_id": "mysql_sg_a.orders",
  "action": "publish_job",
  "release_task_id": 1024,
  "release_status": "pending_publish",
  "message": "publish accepted"
}
```

### 错误语义

- 仍保留审批校验失败 / 生命周期非法 / 参数错误等同步报错
- 若已有同类未完成任务，可返回：
  - 直接复用现有 `release_task_id`
  - 或返回 409 `publish already in progress`

建议优先复用并返回现有任务。

---

## 5.2 `POST /api/v1/jobs/{job_id}/enable`

### 新语义

- 受理异步启用任务
- 若 DAG 尚未发布，则内部可转成 publish + resume 语义

### 推荐响应

```json
{
  "accepted": true,
  "job_id": "mysql_sg_a.orders",
  "action": "enable_job",
  "release_task_id": 1025,
  "release_status": "pending_publish",
  "message": "enable accepted"
}
```

---

## 5.3 `POST /api/v1/jobs/{job_id}/disable`

### 新语义

- 受理异步停用任务
- 返回 `disable_pending`

### 推荐响应

```json
{
  "accepted": true,
  "job_id": "mysql_sg_a.orders",
  "action": "disable_job",
  "release_task_id": 1026,
  "release_status": "disable_pending",
  "message": "disable accepted"
}
```

---

## 5.4 `PUT /api/v1/jobs/{job_id}/schedule`

### 新语义

- 更新业务期望调度配置
- 受理异步调度同步任务
- 不再表示 Airflow 已即时生效

### 推荐响应

```json
{
  "accepted": true,
  "job_id": "mysql_sg_a.orders",
  "action": "update_schedule",
  "release_task_id": 1027,
  "release_status": "publishing",
  "schedule": {
    "frequency": "hourly",
    "run_at": "05",
    "retries_by_kind": {
      "schema_load": {"retries": 3, "retry_delay_sec": 60},
      "binlog_load": {"retries": 3, "retry_delay_sec": 60},
      "ods_load": {"retries": 2, "retry_delay_sec": 60}
    }
  }
}
```

---

## 6. DAG 查询接口变更

## 6.1 `GET /api/v1/dags`

当前 [`/api/v1/dags`](D:\program\personal\StarHub\star-hub-manager\app\routers\starhub.py) 只返回登记信息。新口径应返回 DAG 实体信息。

### 保留查询参数

- `job_id`

### 新增查询参数建议

| 参数 | 说明 |
| --- | --- |
| `dag_id` | 精确过滤 DAG |
| `publish_status` | 发布状态过滤 |
| `run_kind` | 运行类型过滤 |
| `airflow_seen` | 是否已被 Airflow 识别 |

### 返回字段建议

| 字段 | 含义 |
| --- | --- |
| `dag_id` | DAG ID |
| `run_kind` | 运行类型 |
| `ingest_type` | 接入类型 |
| `template_name` | 模板名 |
| `template_version` | 模板版本 |
| `job_ids` | 关联 job 列表 |
| `required_by_jobs` | 哪些 job 把它视为必需 DAG |
| `publish_status` | 当前 DAG 发布状态 |
| `airflow_seen` | 是否被 Airflow 识别 |
| `desired_paused` | 期望暂停状态 |
| `actual_paused` | 实际暂停状态 |
| `desired_schedule` | 期望调度 |
| `actual_schedule` | 实际调度 |
| `publish_version` | 当前配置版本 |
| `config_key` | current 配置 key |
| `ops_url` | Airflow 页面链接 |
| `last_error` | 最近一次错误 |
| `last_published_at` | 最近一次发布时间 |
| `last_parsed_at` | 最近一次解析确认时间 |
| `last_synced_at` | 最近一次同步时间 |

### 示例

```json
{
  "items": [
    {
      "dag_id": "ods_orders__order_item_mysql_sg_a_hi",
      "run_kind": "binlog_load",
      "ingest_type": "cdc",
      "template_name": "cdc_binlog_load",
      "template_version": "v1",
      "job_ids": ["mysql_sg_a.orders"],
      "required_by_jobs": ["mysql_sg_a.orders"],
      "publish_status": "active",
      "airflow_seen": true,
      "desired_paused": false,
      "actual_paused": false,
      "desired_schedule": {"cron": "5 * * * *", "timezone": "Asia/Singapore"},
      "actual_schedule": {"cron": "5 * * * *", "timezone": "Asia/Singapore"},
      "publish_version": 12,
      "config_key": "starhub/dags/configs/prod/current/ods_orders__order_item_mysql_sg_a_hi.json",
      "ops_url": "https://.../dags/ods_orders__order_item_mysql_sg_a_hi",
      "last_error": null
    }
  ]
}
```

---

## 6.2 新增 `GET /api/v1/jobs/{job_id}/dags`

建议新增该接口，方便前端在 Job 详情页直接查看关联 DAG。

### 返回内容

- 当前 job 关联的 DAG 列表
- 是否必需 DAG
- 每个 DAG 的发布状态和 Airflow 状态

---

## 6.3 新增 `GET /api/v1/dags/{dag_id}/publish-history`

用于查看 `hub_dag_publish_log`。

### 查询参数

- `limit`
- `offset`

### 返回字段

- `publish_version`
- `attempt_no`
- `action`
- `status`
- `config_key`
- `config_etag`
- `operator`
- `release_task_id`
- `error_code`
- `error_message`
- `created_at`

---

## 7. 发布任务查询接口

## 7.1 新增 `GET /api/v1/release-tasks`

用于全局查询异步发布任务。

### 查询参数建议

| 参数 | 说明 |
| --- | --- |
| `job_id` | 按任务过滤 |
| `dag_id` | 按 DAG 过滤 |
| `task_type` | 按任务类型过滤 |
| `status` | 按状态过滤 |
| `trace_id` | 按链路过滤 |
| `limit` | 分页 |
| `offset` | 分页 |

### 返回字段建议

- `id`
- `task_type`
- `resource_type`
- `job_id`
- `dag_id`
- `status`
- `attempt_count`
- `max_attempts`
- `operator`
- `error_code`
- `error_message`
- `created_at`
- `started_at`
- `finished_at`

## 7.2 新增 `GET /api/v1/release-tasks/{task_id}`

返回单个异步任务详情，包括：

- 原始 payload
- result 摘要
- 最近错误
- 关联 job / dag / approval / trace

## 7.3 新增 `GET /api/v1/jobs/{job_id}/release-tasks`

用于 Job 详情页查看该任务相关的发布历史与当前任务。

---

## 8. 运行查询接口调整

## 8.1 `GET /api/v1/runs`

当前实现从 `/api/v1/dags` 遍历并查询 Airflow runs。新口径可继续保留，但建议补充字段：

| 字段 | 含义 |
| --- | --- |
| `publish_status` | DAG 当前发布状态 |
| `airflow_seen` | 是否已识别 |
| `job_ids` | 关联任务列表 |

这样前端可同时看到“这个 run 对应的 DAG 是否已处于正确发布状态”。

## 8.2 `GET /api/v1/runs/{dag_id}/{run_id}`

建议增加：

- `publish_status`
- `template_name`
- `template_version`
- `job_ids`

---

## 9. 审计接口设计

## 9.1 现有 `/api/v1/audit`

当前 [`/api/v1/audit`](D:\program\personal\StarHub\star-hub-manager\app\routers\audit.py) 查询的是 `cdc_audit_log`。

建议两种方案二选一：

### 方案 A：保留为 legacy

- `/api/v1/audit` 继续查询 `cdc_audit_log`
- 新增：
  - `/api/v1/audit/api`
  - `/api/v1/audit/component-calls`

### 方案 B：升级 `/api/v1/audit`

- `/api/v1/audit` 改查 `hub_api_audit_log`
- 旧 CDC 审计迁移到 `/api/v1/audit/legacy`

**建议采用方案 A**，风险更小。

---

## 9.2 新增 `GET /api/v1/audit/api`

### 查询参数建议

| 参数 | 说明 |
| --- | --- |
| `trace_id` | 链路 ID |
| `request_id` | 请求 ID |
| `operator` | 操作人 |
| `path` | 接口路径 |
| `job_id` | 关联任务 |
| `approval_id` | 审批单 |
| `result` | success/failed 等 |
| `from` / `to` | 时间范围 |
| `limit` / `offset` | 分页 |

### 返回字段

- `trace_id`
- `request_id`
- `operator`
- `caller_type`
- `http_method`
- `path`
- `job_id`
- `approval_id`
- `response_status`
- `result`
- `duration_ms`
- `created_at`

## 9.3 新增 `GET /api/v1/audit/component-calls`

### 查询参数建议

| 参数 | 说明 |
| --- | --- |
| `trace_id` | 链路 ID |
| `request_id` | 请求 ID |
| `component_type` | airflow/s3/databricks/... |
| `job_id` | 任务 |
| `dag_id` | DAG |
| `release_task_id` | 异步任务 |
| `success` | 是否成功 |
| `from` / `to` | 时间范围 |
| `limit` / `offset` | 分页 |

### 返回字段

- `component_type`
- `component_instance`
- `action`
- `target`
- `job_id`
- `dag_id`
- `success`
- `retry_count`
- `duration_ms`
- `error_code`
- `error_message`
- `external_request_id`
- `created_at`

---

## 10. 错误码与 HTTP 状态建议

## 10.1 异步受理接口

建议：

- 成功受理：`202 Accepted`
- 业务参数错误：`400`
- 未审批或不允许操作：`400/403`
- 资源不存在：`404`
- 已有同类任务进行中且不允许复用：`409`

## 10.2 查询接口

- 普通查询成功：`200`
- 依赖未配置但查询需要实时拉 Airflow：`503`

例如：

- `/api/v1/runs`
- `/api/v1/runs/{dag_id}/{run_id}`

仍可能因 Airflow 未配置而返回 `503`。

---

## 11. 权限点建议

基于当前 [`app/services/resources.py`](D:\program\personal\StarHub\star-hub-manager\app\services\resources.py)，建议新增权限点：

| 权限 key | 说明 |
| --- | --- |
| `action.release_task.query` | 查询发布任务 |
| `action.release_task.detail` | 查询发布任务详情 |
| `action.dag.publish_history.query` | 查询 DAG 发布历史 |
| `action.audit.api.query` | 查询入口审计 |
| `action.audit.component.query` | 查询组件调用审计 |

原有权限：

- `action.job.publish`
- `action.job.enable`
- `action.job.disable`
- `action.job.schedule`

可以继续复用。

---

## 12. 对现有文档的更新建议

当前 [`D:\program\personal\StarHub\star-hub-manager\docs\后端接口文档.md`](D:\program\personal\StarHub\star-hub-manager\docs\后端接口文档.md) 中以下内容需要后续同步修订：

1. `publish / enable / disable / schedule` 的同步描述
2. `/api/v1/dags` 的字段说明
3. `/api/v1/audit` 的定位
4. 新增发布任务和新审计接口
5. Job 返回值中的发布状态字段

---

## 13. 分阶段兼容建议

虽然整体实现是一步到位，但接口层可以采用“字段扩展优先，路径补充其次”的兼容策略：

### 第一批改造

1. 扩展 `GET /api/v1/jobs` / `GET /api/v1/jobs/{job_id}` 返回值
2. 让 `publish / enable / disable / schedule` 改为异步受理语义
3. 扩展 `/api/v1/dags`
4. 新增 `/api/v1/release-tasks*`

### 第二批改造

1. 新增 `/api/v1/audit/api`
2. 新增 `/api/v1/audit/component-calls`
3. 新增 `/api/v1/dags/{dag_id}/publish-history`
4. 新增 `/api/v1/jobs/{job_id}/dags`

这里的“第一批 / 第二批”只是接口交付优先级，不改变整体实现目标。

---

## 14. 验收标准

接口改造完成后，应满足：

1. 前端可以明确区分：
   - 待审批
   - 已受理发布
   - 发布中
   - 解析失败
   - 已激活
   - 已停用
2. `publish / enable / disable / schedule` 接口不会再误导前端认为已经同步完成。
3. 可以按 Job、DAG、Release Task 三个维度查询发布状态。
4. 可以按入口请求和组件调用两个维度查询审计。
5. 保留主路径稳定，新增接口补足新能力。

---

## 15. 结论

StarHub Manager 后续 API 的核心变化不是“多几个字段”，而是口径从“同步登记成功”转向“异步发布受理 + 状态可追踪 + 审计可追踪”。

这要求接口层同时承载三类信息：

1. 业务生命周期
2. 发布状态机
3. Airflow 实际状态

下一步建议继续补：

1. `starhub_dag_release_runbook.md`
2. 若需要，再补 `starhub_dag_frontend_state_mapping.md`
