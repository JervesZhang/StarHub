# StarHub DAG 发布与统一审计数据库迁移设计

> 研发交付更新：Manager 控制面、统一审计、五类内置运行适配器、前端状态与审计查询、代码发布/回滚和 CI 门禁均已实现。下文保留原始设计背景；最终行为、验证结果与真实环境边界见 [交付清单](starhub_dag_delivery_checklist.md)、[实现状态](starhub_dag_implementation_status.md) 和 [部署手册](../../templates/airflow/STARHUB_DEPLOYMENT.md)。

日期：2026-12-29（Asia/Singapore）<br>
状态：设计稿，未执行 DDL。<br>
适用范围：`star-hub-manager` 元数据库、异步 DAG 发布链路、统一审计链路。<br>
设计基线：[`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_publish_and_audit_plan.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_publish_and_audit_plan.md)

---

## 1. 已确认决策

本设计基于以下已确认决策，不再按兼容路线折中：

1. **发布走异步**
   - 审批通过、启停、调度变更等动作不在接口线程内直接等待 MWAA 完成，而是持久化为异步发布任务，由后台 worker 执行。
2. **数据模型拆分一步到位**
   - 直接引入 `hub_job_dag` 关系表，不保留 `hub_dag.job_id` 作为长期主语义。
3. **CDC / JDBC / API 一起做**
   - 三类接入共用统一的 DAG 实体、发布状态、配置版本和审计模型。
4. **统一审计一起做**
   - 本次同时落地平台入口审计与外部组件调用审计，不延期。

---

## 2. 设计目标

本次数据库改造需要同时满足以下目标：

1. 支撑 Airflow DAG 的**真实发布闭环**，而不只是元数据登记。
2. 支撑异步发布任务、失败重试、租约抢占、结果回写。
3. 支撑 DAG 与 Job 的**多对多关系**，为共享 DAG 做准备。
4. 区分：
   - 业务期望状态
   - 发布状态
   - Airflow 实际状态
5. 保留每次配置发布的历史版本与错误信息，支持排障和回滚。
6. 为统一 API 审计与组件调用审计提供独立、可追踪、与业务事务解耦的数据落点。

---

## 3. 设计原则

### 3.1 时间与时区

沿用当前仓库约定：

- 全部 `DATETIME` 存 UTC-naive。
- 应用连接继续使用 MySQL `SET SESSION time_zone = '+00:00'`。
- 对外 API 仍按应用层时区格式化输出。

### 3.2 外键策略

建议与当前仓库风格保持一致：**不新增数据库外键**，由应用层维持引用完整性。

原因：

1. 当前 schema 基本未使用 FK。
2. 后台异步任务、发布日志、审计日志写入频繁，FK 会放大在线 DDL 与写入耦合成本。
3. 当前处于研发阶段末，但仍保留升级与回滚灵活性。

因此，本方案采用：

- 业务键 + 唯一索引
- 必要的查询索引
- 应用层校验与补偿

### 3.3 新旧表关系

- `cdc_audit_log` **保留**，继续作为历史 CDC 业务审计表。
- 新增：
  - `hub_api_audit_log`
  - `hub_component_call_log`
- `hub_job` 保留并扩展。
- `hub_dag` 从“任务下属 DAG 登记表”升级为“DAG 实体表”。
- 新增 `hub_job_dag` 表达任务与 DAG 关系。
- 新增 `hub_release_task` 表达异步发布命令队列。
- 新增 `hub_dag_publish_log` 表达每次配置发布历史。

---

## 4. 目标表总览

| 表名 | 类型 | 作用 |
| --- | --- | --- |
| `hub_job` | 修改 | 接入任务主表，增加发布聚合状态 |
| `hub_dag` | 重构 | DAG 实体、版本、配置位置、发布状态、Airflow 实际状态 |
| `hub_job_dag` | 新增 | Job 与 DAG 多对多关系 |
| `hub_release_task` | 新增 | 异步发布/同步/启停任务队列 |
| `hub_dag_publish_log` | 新增 | DAG 配置发布历史与结果 |
| `hub_api_audit_log` | 新增 | Manager 平台入口 API 审计 |
| `hub_component_call_log` | 新增 | 外部组件调用审计 |

---

## 5. `hub_job` 修改方案

### 5.1 保留字段语义

保留当前已有业务字段：

- `job_id`
- `job_name`
- `ingest_type`
- `lifecycle`
- `enabled`
- `source_ref`
- `s3_source`
- `schedule_json`
- `ods_target_json`
- `extract_json`
- `producer_json`
- `payload_json`

### 5.2 字段语义调整

建议明确以下语义：

- `lifecycle`：业务生命周期，仍表达审批与业务启停状态。
- `enabled`：**业务期望启用状态**，不是 Airflow 实际运行状态。

### 5.3 新增字段

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `release_status` | `VARCHAR(32)` | 任务聚合发布状态 |
| `release_error_code` | `VARCHAR(64)` | 最近一次聚合发布错误码 |
| `release_error_message` | `VARCHAR(2048)` | 最近一次聚合发布错误信息 |
| `actual_enabled` | `TINYINT` | Airflow 侧聚合实际启用状态 |
| `airflow_ready` | `TINYINT` | 关联必需 DAG 是否都已被 Airflow 识别 |
| `last_release_task_id` | `BIGINT` | 最近一次异步发布任务 ID |
| `last_release_requested_at` | `DATETIME` | 最近一次发布请求时间 |
| `last_released_at` | `DATETIME` | 最近一次发布成功时间 |
| `last_synced_at` | `DATETIME` | 最近一次状态同步时间 |

### 5.4 推荐状态值

`release_status` 推荐值：

- `pending_publish`
- `publishing`
- `published`
- `partially_active`
- `active`
- `parse_failed`
- `sync_failed`
- `disable_pending`
- `disabled`
- `failed`

### 5.5 推荐索引

- `KEY idx_hub_job_release_status (release_status, updated_at)`
- `KEY idx_hub_job_last_release_task (last_release_task_id)`

---

## 6. `hub_dag` 重构方案

## 6.1 目标定位

`hub_dag` 由“某个 job 下的 DAG 登记行”改为“**DAG 实体主表**”。

因此目标模型中：

- `dag_id` 仍全局唯一。
- 不再以 `job_id` 作为归属字段。
- 与任务的关系改由 `hub_job_dag` 维护。

## 6.2 建议保留字段

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `dag_id` | `VARCHAR(256)` | DAG 唯一标识 |
| `run_kind` | `VARCHAR(32)` | `schema_load` / `binlog_load` / `ods_load` |
| `ods_table` | `VARCHAR(256)` | ODS 表名，可空 |
| `subtitle` | `VARCHAR(256)` | 展示副标题，可空 |
| `created_at` | `DATETIME` | UTC |
| `updated_at` | `DATETIME` | UTC |

## 6.3 删除或替代字段

| 旧字段 | 处理 |
| --- | --- |
| `job_id` | 删除，由 `hub_job_dag` 替代 |
| `paused` | 删除，拆为 `desired_paused` 与 `actual_paused` |
| `schedule_json` | 删除，拆为 `desired_schedule_json` 与 `actual_schedule_json` |

## 6.4 新增字段

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `ingest_type` | `VARCHAR(16)` | `cdc|jdbc|api` |
| `template_name` | `VARCHAR(64)` | DAG 模板名 |
| `template_version` | `VARCHAR(64)` | DAG 模板版本 |
| `dag_scope` | `VARCHAR(16)` | `job|shared` |
| `config_bucket` | `VARCHAR(128)` | MWAA DAG S3 Bucket |
| `config_current_key` | `VARCHAR(1024)` | 当前配置对象 key |
| `config_version` | `BIGINT` | 当前配置版本号 |
| `config_etag` | `VARCHAR(128)` | 当前配置对象 ETag |
| `config_sha256` | `VARCHAR(64)` | 当前配置内容摘要 |
| `desired_schedule_json` | `JSON` | 期望调度配置 |
| `actual_schedule_json` | `JSON` | Airflow 实际调度配置 |
| `desired_paused` | `TINYINT` | Manager 期望暂停状态 |
| `actual_paused` | `TINYINT` | Airflow 实际暂停状态 |
| `publish_status` | `VARCHAR(32)` | DAG 发布状态 |
| `airflow_seen` | `TINYINT` | 是否已被 Airflow 解析到 |
| `last_seen_at` | `DATETIME` | 最近一次在 Airflow 中可见时间 |
| `last_publish_task_id` | `BIGINT` | 最近一次处理该 DAG 的异步任务 |
| `last_published_at` | `DATETIME` | 最近一次配置写入成功时间 |
| `last_parsed_at` | `DATETIME` | 最近一次解析确认时间 |
| `last_synced_at` | `DATETIME` | 最近一次同步时间 |
| `last_error_code` | `VARCHAR(64)` | 最近一次错误码 |
| `last_error_message` | `VARCHAR(2048)` | 最近一次错误信息 |
| `created_by` | `VARCHAR(64)` | 创建人 |
| `updated_by` | `VARCHAR(64)` | 更新人 |

## 6.5 推荐状态值

`publish_status` 推荐值：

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

## 6.6 推荐索引

- `UNIQUE KEY uk_hub_dag_dag_id (dag_id)`
- `KEY idx_hub_dag_publish_status (publish_status, updated_at)`
- `KEY idx_hub_dag_run_kind (run_kind, ingest_type)`
- `KEY idx_hub_dag_last_publish_task (last_publish_task_id)`
- `KEY idx_hub_dag_airflow_seen (airflow_seen, updated_at)`

---

## 7. `hub_job_dag` 新表设计

## 7.1 设计目标

`hub_job_dag` 用于表达任务与 DAG 的多对多关系，是本次拆分的核心表。

应用层语义：

- 一个 Job 可关联多个 DAG。
- 一个 DAG 可被多个 Job 引用。
- 共享 DAG 只有在没有启用任务引用时，才允许进入全局暂停或删除配置。

## 7.2 建议字段

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `id` | `BIGINT` | 自增主键 |
| `job_id` | `VARCHAR(256)` | 任务业务键 |
| `dag_id` | `VARCHAR(256)` | DAG 业务键 |
| `relation_type` | `VARCHAR(16)` | `primary|shared` |
| `required_for_enable` | `TINYINT` | 该 DAG 是否是任务启用必需 DAG |
| `created_at` | `DATETIME` | 创建时间 UTC |
| `updated_at` | `DATETIME` | 更新时间 UTC |

## 7.3 推荐索引

- `UNIQUE KEY uk_hub_job_dag_job_dag (job_id, dag_id)`
- `KEY idx_hub_job_dag_job (job_id)`
- `KEY idx_hub_job_dag_dag (dag_id)`
- `KEY idx_hub_job_dag_required (job_id, required_for_enable)`

## 7.4 不建议在本表重复存储的内容

以下信息不建议冗余写入关系表：

- 调度配置
- DAG 发布状态
- Airflow 实际状态
- 配置对象位置

这些信息应统一归属于 `hub_dag`，避免多任务引用时状态冲突。

---

## 8. `hub_release_task` 新表设计

## 8.1 设计目标

异步发布已经是已确认决策，因此需要一个**持久化任务队列表**，而不是靠内存线程或扫描脏数据状态实现。

该表用于承载：

- 审批通过后的 DAG 发布
- 启用任务
- 停用任务
- 调度变更同步
- 配置重发/重试
- 状态同步与对账任务

## 8.2 建议字段

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `id` | `BIGINT` | 自增主键 |
| `task_type` | `VARCHAR(32)` | `publish_job|enable_job|disable_job|update_schedule|sync_job|reconcile_dag` |
| `resource_type` | `VARCHAR(16)` | `job|dag` |
| `job_id` | `VARCHAR(256)` | 关联任务，可空 |
| `dag_id` | `VARCHAR(256)` | 关联 DAG，可空 |
| `trace_id` | `VARCHAR(64)` | 链路追踪 ID |
| `request_id` | `VARCHAR(64)` | 请求 ID |
| `approval_id` | `BIGINT` | 审批单 ID，可空 |
| `operator` | `VARCHAR(64)` | 操作人/触发人 |
| `dedupe_key` | `VARCHAR(128)` | 幂等去重键，可空 |
| `payload_json` | `JSON` | 任务载荷 |
| `status` | `VARCHAR(16)` | `pending|running|retry_wait|succeeded|failed|cancelled` |
| `attempt_count` | `INT` | 已尝试次数 |
| `max_attempts` | `INT` | 最大重试次数 |
| `priority` | `INT` | 调度优先级 |
| `next_run_at` | `DATETIME` | 下次可执行时间 |
| `lease_owner` | `VARCHAR(128)` | worker 标识 |
| `lease_expires_at` | `DATETIME` | 租约过期时间 |
| `started_at` | `DATETIME` | 开始执行时间 |
| `finished_at` | `DATETIME` | 完成时间 |
| `error_code` | `VARCHAR(64)` | 错误码 |
| `error_message` | `VARCHAR(2048)` | 错误信息 |
| `result_json` | `JSON` | 任务结果摘要 |
| `created_at` | `DATETIME` | 创建时间 UTC |
| `updated_at` | `DATETIME` | 更新时间 UTC |

## 8.3 推荐索引

- `UNIQUE KEY uk_hub_release_task_dedupe (dedupe_key)`
- `KEY idx_hub_release_task_status_next (status, next_run_at, priority)`
- `KEY idx_hub_release_task_job (job_id, created_at)`
- `KEY idx_hub_release_task_dag (dag_id, created_at)`
- `KEY idx_hub_release_task_trace (trace_id, created_at)`
- `KEY idx_hub_release_task_lease (status, lease_expires_at)`

## 8.4 设计说明

1. `dedupe_key` 在 MySQL 中允许多行 `NULL`，只对需要去重的命令赋值。
2. worker 通过 `status + next_run_at + lease_*` 抢任务。
3. 不建议使用数据库事件或纯内存队列替代该表，因为需要可追溯、可重试、可审计。

---

## 9. `hub_dag_publish_log` 新表设计

## 9.1 设计目标

记录每一次 DAG 配置发布历史，包括：

- 版本号
- 配置对象位置
- 上传结果
- 解析确认结果
- 启停结果
- 失败原因

该表既用于审计，也用于回滚与排障。

## 9.2 建议字段

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `id` | `BIGINT` | 自增主键 |
| `dag_id` | `VARCHAR(256)` | DAG ID |
| `publish_version` | `BIGINT` | DAG 发布版本 |
| `attempt_no` | `INT` | 同一版本第几次尝试 |
| `action` | `VARCHAR(32)` | `publish|pause|resume|reconcile|delete_config` |
| `trace_id` | `VARCHAR(64)` | 链路 ID |
| `request_id` | `VARCHAR(64)` | 请求 ID |
| `release_task_id` | `BIGINT` | 对应异步任务 ID |
| `approval_id` | `BIGINT` | 审批单 ID，可空 |
| `operator` | `VARCHAR(64)` | 操作人 |
| `config_bucket` | `VARCHAR(128)` | 配置 Bucket |
| `config_key` | `VARCHAR(1024)` | 配置 Key |
| `config_etag` | `VARCHAR(128)` | ETag |
| `config_sha256` | `VARCHAR(64)` | 内容摘要 |
| `status` | `VARCHAR(32)` | `prepared|uploaded|parse_confirmed|success|failed|rolled_back` |
| `error_code` | `VARCHAR(64)` | 错误码 |
| `error_message` | `VARCHAR(2048)` | 错误信息 |
| `detail_json` | `JSON` | 发布详情 |
| `created_at` | `DATETIME` | 创建时间 UTC |

## 9.3 推荐索引

- `UNIQUE KEY uk_hub_dag_publish_ver_attempt (dag_id, publish_version, attempt_no)`
- `KEY idx_hub_dag_publish_release_task (release_task_id)`
- `KEY idx_hub_dag_publish_trace (trace_id, created_at)`
- `KEY idx_hub_dag_publish_status (status, created_at)`

---

## 10. `hub_api_audit_log` 新表设计

## 10.1 设计目标

记录所有进入 Manager 的平台入口请求，包括：

- 用户主动调用
- 审批代执行
- 后台系统任务触发

该表是请求入口审计，不负责记录每一个外部组件调用细节。

## 10.2 建议字段

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `id` | `BIGINT` | 自增主键 |
| `trace_id` | `VARCHAR(64)` | 全链路 ID |
| `request_id` | `VARCHAR(64)` | 当前请求 ID |
| `parent_request_id` | `VARCHAR(64)` | 父请求 ID，可空 |
| `datacenter` | `VARCHAR(32)` | 数据中心 |
| `environment` | `VARCHAR(32)` | 环境 |
| `operator` | `VARCHAR(64)` | 实际执行人 |
| `operator_role` | `VARCHAR(64)` | 角色 |
| `caller_type` | `VARCHAR(32)` | `user|approval|scheduler|system|service` |
| `source_ip` | `VARCHAR(64)` | 来源 IP，可空 |
| `http_method` | `VARCHAR(16)` | HTTP 方法 |
| `path` | `VARCHAR(512)` | 请求路径 |
| `operation_type` | `VARCHAR(128)` | 业务操作类型 |
| `resource_type` | `VARCHAR(64)` | 资源类型，可空 |
| `resource_key` | `VARCHAR(256)` | 资源键，可空 |
| `job_id` | `VARCHAR(256)` | 关联任务，可空 |
| `approval_id` | `BIGINT` | 审批单 ID，可空 |
| `requester` | `VARCHAR(64)` | 原申请人，可空 |
| `reviewer` | `VARCHAR(64)` | 审批人，可空 |
| `request_summary_json` | `JSON` | 请求参数摘要 |
| `response_status` | `INT` | HTTP 状态码 |
| `result` | `VARCHAR(16)` | `success|failed|accepted|rejected|partial` |
| `error_code` | `VARCHAR(64)` | 错误码 |
| `error_message` | `VARCHAR(1024)` | 错误信息 |
| `duration_ms` | `INT` | 耗时毫秒 |
| `created_at` | `DATETIME` | 创建时间 UTC |

## 10.3 推荐索引

- `UNIQUE KEY uk_hub_api_audit_request_id (request_id)`
- `KEY idx_hub_api_audit_trace (trace_id, created_at)`
- `KEY idx_hub_api_audit_operator (operator, created_at)`
- `KEY idx_hub_api_audit_job (job_id, created_at)`
- `KEY idx_hub_api_audit_path (path(191), created_at)`
- `KEY idx_hub_api_audit_created (created_at)`

## 10.4 说明

1. 请求体不建议直接整包写入本表，仍应写“摘要”或脱敏后的子集。
2. 若需要完整审批请求体，继续由 `cdc_approval_request` 保管加密原文。

---

## 11. `hub_component_call_log` 新表设计

## 11.1 设计目标

记录 Manager 对外部组件的每一次调用。该表与 `hub_api_audit_log` 通过 `trace_id` / `request_id` 关联。

## 11.2 建议字段

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `id` | `BIGINT` | 自增主键 |
| `trace_id` | `VARCHAR(64)` | 链路 ID |
| `request_id` | `VARCHAR(64)` | 请求 ID |
| `parent_request_id` | `VARCHAR(64)` | 父请求 ID，可空 |
| `release_task_id` | `BIGINT` | 关联异步任务，可空 |
| `component_type` | `VARCHAR(32)` | `airflow|s3|databricks|kafka_connect|jdbc` |
| `component_instance` | `VARCHAR(128)` | 组件实例名/环境名/工作区 |
| `action` | `VARCHAR(64)` | 调用动作 |
| `target` | `VARCHAR(512)` | 调用目标 |
| `job_id` | `VARCHAR(256)` | 关联任务，可空 |
| `dag_id` | `VARCHAR(256)` | 关联 DAG，可空 |
| `run_id` | `VARCHAR(256)` | 运行 ID，可空 |
| `task_id` | `VARCHAR(256)` | 任务 ID，可空 |
| `success` | `TINYINT` | 是否成功 |
| `retry_count` | `INT` | 本次调用前已重试次数 |
| `duration_ms` | `INT` | 耗时毫秒 |
| `status_code` | `VARCHAR(32)` | HTTP/SQL/组件状态码 |
| `error_code` | `VARCHAR(64)` | 错误码 |
| `error_message` | `VARCHAR(1024)` | 错误信息 |
| `external_request_id` | `VARCHAR(256)` | 外部请求 ID，如 AWS Request ID、statement_id |
| `request_summary_json` | `JSON` | 调用请求摘要 |
| `response_summary_json` | `JSON` | 调用响应摘要 |
| `component_detail_json` | `JSON` | 组件专属详情 |
| `created_at` | `DATETIME` | 创建时间 UTC |

## 11.3 推荐索引

- `KEY idx_hub_component_trace (trace_id, created_at)`
- `KEY idx_hub_component_request (request_id, created_at)`
- `KEY idx_hub_component_release_task (release_task_id)`
- `KEY idx_hub_component_type (component_type, created_at)`
- `KEY idx_hub_component_job (job_id, created_at)`
- `KEY idx_hub_component_dag (dag_id, created_at)`
- `KEY idx_hub_component_external_req (external_request_id)`

## 11.4 `component_detail_json` 约定

### Airflow

建议写入：

- `environment`
- `dag_id`
- `run_id`
- `task_id`
- `paused_before`
- `paused_after`
- `airflow_status`

### S3

建议写入：

- `bucket`
- `object_key`
- `etag`
- `aws_request_id`
- `role_arn`

### Databricks

建议写入：

- `workspace`
- `service_principal`
- `warehouse_id`
- `statement_id`
- `job_id`
- `run_id`
- `target_table`
- `sql_digest`

### Kafka Connect

建议写入：

- `cluster`
- `connector_name`
- `operation`
- `config_digest`

### JDBC / StarRocks

建议写入：

- `datacenter`
- `datasource`
- `database`
- `table`
- `sql_digest`

---

## 12. 推荐目标 DDL（结构级草案）

以下为目标结构草案，重点在字段与索引，不保证可直接执行；真正落地时需要拆成：

- 新装库：更新 `sql/mysql_schema.sql`
- 升级库：新增 `sql/mysql_alter_starhub_dag_release.sql`

### 12.1 `hub_job` 变更草案

```sql
ALTER TABLE hub_job
    ADD COLUMN release_status       VARCHAR(32)  NOT NULL DEFAULT 'pending_publish' COMMENT '任务聚合发布状态' AFTER enabled,
    ADD COLUMN release_error_code   VARCHAR(64)  NULL COMMENT '最近一次发布错误码' AFTER release_status,
    ADD COLUMN release_error_message VARCHAR(2048) NULL COMMENT '最近一次发布错误信息' AFTER release_error_code,
    ADD COLUMN actual_enabled       TINYINT      NOT NULL DEFAULT 0 COMMENT 'Airflow 聚合实际启用状态' AFTER release_error_message,
    ADD COLUMN airflow_ready        TINYINT      NOT NULL DEFAULT 0 COMMENT '关联必需 DAG 是否都已被 Airflow 识别' AFTER actual_enabled,
    ADD COLUMN last_release_task_id BIGINT       NULL COMMENT '最近一次异步发布任务 ID' AFTER airflow_ready,
    ADD COLUMN last_release_requested_at DATETIME NULL COMMENT '最近一次发布请求时间 UTC' AFTER last_release_task_id,
    ADD COLUMN last_released_at     DATETIME     NULL COMMENT '最近一次发布成功时间 UTC' AFTER last_release_requested_at,
    ADD COLUMN last_synced_at       DATETIME     NULL COMMENT '最近一次状态同步时间 UTC' AFTER last_released_at,
    ADD KEY idx_hub_job_release_status (release_status, updated_at),
    ADD KEY idx_hub_job_last_release_task (last_release_task_id);
```

### 12.2 `hub_dag` 目标结构草案

```sql
CREATE TABLE IF NOT EXISTS hub_dag (
    id                  BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    dag_id              VARCHAR(256) NOT NULL COMMENT 'Airflow DAG id',
    ingest_type         VARCHAR(16)  NOT NULL COMMENT 'cdc|jdbc|api',
    run_kind            VARCHAR(32)  NOT NULL COMMENT 'schema_load|binlog_load|ods_load',
    template_name       VARCHAR(64)  NOT NULL COMMENT 'DAG 模板名',
    template_version    VARCHAR(64)  NOT NULL COMMENT 'DAG 模板版本',
    dag_scope           VARCHAR(16)  NOT NULL DEFAULT 'job' COMMENT 'job|shared',
    ods_table           VARCHAR(256) NULL COMMENT '对应 ODS 表名',
    subtitle            VARCHAR(256) NULL COMMENT '运行列表副文',
    config_bucket       VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'MWAA DAG 配置 Bucket',
    config_current_key  VARCHAR(1024) NOT NULL DEFAULT '' COMMENT '当前配置对象 key',
    config_version      BIGINT       NOT NULL DEFAULT 0 COMMENT '配置版本号',
    config_etag         VARCHAR(128) NULL COMMENT '当前配置对象 ETag',
    config_sha256       VARCHAR(64)  NULL COMMENT '当前配置 SHA256',
    desired_schedule_json JSON       NULL COMMENT '期望调度配置',
    actual_schedule_json  JSON       NULL COMMENT 'Airflow 实际调度配置',
    desired_paused      TINYINT      NOT NULL DEFAULT 1 COMMENT '期望暂停状态',
    actual_paused       TINYINT      NULL COMMENT 'Airflow 实际暂停状态',
    publish_status      VARCHAR(32)  NOT NULL DEFAULT 'pending' COMMENT 'DAG 发布状态',
    airflow_seen        TINYINT      NOT NULL DEFAULT 0 COMMENT 'Airflow 是否已识别到该 DAG',
    last_seen_at        DATETIME     NULL COMMENT '最近一次在 Airflow 中可见时间 UTC',
    last_publish_task_id BIGINT      NULL COMMENT '最近一次处理该 DAG 的异步任务 ID',
    last_published_at   DATETIME     NULL COMMENT '最近一次配置写入成功时间 UTC',
    last_parsed_at      DATETIME     NULL COMMENT '最近一次解析确认时间 UTC',
    last_synced_at      DATETIME     NULL COMMENT '最近一次状态同步时间 UTC',
    last_error_code     VARCHAR(64)  NULL COMMENT '最近一次错误码',
    last_error_message  VARCHAR(2048) NULL COMMENT '最近一次错误信息',
    created_by          VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '创建人',
    updated_by          VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '更新人',
    created_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_dag_dag_id (dag_id),
    KEY idx_hub_dag_publish_status (publish_status, updated_at),
    KEY idx_hub_dag_run_kind (run_kind, ingest_type),
    KEY idx_hub_dag_last_publish_task (last_publish_task_id),
    KEY idx_hub_dag_airflow_seen (airflow_seen, updated_at)
) ENGINE=InnoDB COMMENT='Airflow DAG 实体与发布状态';
```

### 12.3 `hub_job_dag` 草案

```sql
CREATE TABLE IF NOT EXISTS hub_job_dag (
    id                  BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    job_id              VARCHAR(256) NOT NULL COMMENT '任务业务键',
    dag_id              VARCHAR(256) NOT NULL COMMENT 'DAG 业务键',
    relation_type       VARCHAR(16)  NOT NULL DEFAULT 'primary' COMMENT 'primary|shared',
    required_for_enable TINYINT      NOT NULL DEFAULT 1 COMMENT '是否为任务启用必需 DAG',
    created_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_job_dag_job_dag (job_id, dag_id),
    KEY idx_hub_job_dag_job (job_id),
    KEY idx_hub_job_dag_dag (dag_id),
    KEY idx_hub_job_dag_required (job_id, required_for_enable)
) ENGINE=InnoDB COMMENT='任务与 DAG 多对多关系';
```

### 12.4 `hub_release_task` 草案

```sql
CREATE TABLE IF NOT EXISTS hub_release_task (
    id                  BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    task_type           VARCHAR(32)  NOT NULL COMMENT 'publish_job|enable_job|disable_job|update_schedule|sync_job|reconcile_dag',
    resource_type       VARCHAR(16)  NOT NULL COMMENT 'job|dag',
    job_id              VARCHAR(256) NULL COMMENT '关联任务',
    dag_id              VARCHAR(256) NULL COMMENT '关联 DAG',
    trace_id            VARCHAR(64)  NOT NULL COMMENT '链路 ID',
    request_id          VARCHAR(64)  NOT NULL COMMENT '请求 ID',
    approval_id         BIGINT       NULL COMMENT '审批单 ID',
    operator            VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '触发人',
    dedupe_key          VARCHAR(128) NULL COMMENT '幂等去重键',
    payload_json        JSON         NULL COMMENT '任务载荷',
    status              VARCHAR(16)  NOT NULL DEFAULT 'pending' COMMENT 'pending|running|retry_wait|succeeded|failed|cancelled',
    attempt_count       INT          NOT NULL DEFAULT 0 COMMENT '已尝试次数',
    max_attempts        INT          NOT NULL DEFAULT 10 COMMENT '最大重试次数',
    priority            INT          NOT NULL DEFAULT 100 COMMENT '优先级',
    next_run_at         DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '下次可执行时间 UTC',
    lease_owner         VARCHAR(128) NULL COMMENT 'worker 标识',
    lease_expires_at    DATETIME     NULL COMMENT '租约过期时间 UTC',
    started_at          DATETIME     NULL COMMENT '开始执行时间 UTC',
    finished_at         DATETIME     NULL COMMENT '完成时间 UTC',
    error_code          VARCHAR(64)  NULL COMMENT '错误码',
    error_message       VARCHAR(2048) NULL COMMENT '错误信息',
    result_json         JSON         NULL COMMENT '结果摘要',
    created_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    updated_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_release_task_dedupe (dedupe_key),
    KEY idx_hub_release_task_status_next (status, next_run_at, priority),
    KEY idx_hub_release_task_job (job_id, created_at),
    KEY idx_hub_release_task_dag (dag_id, created_at),
    KEY idx_hub_release_task_trace (trace_id, created_at),
    KEY idx_hub_release_task_lease (status, lease_expires_at)
) ENGINE=InnoDB COMMENT='异步发布与同步任务队列';
```

### 12.5 `hub_dag_publish_log` 草案

```sql
CREATE TABLE IF NOT EXISTS hub_dag_publish_log (
    id                  BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    dag_id              VARCHAR(256) NOT NULL COMMENT 'DAG ID',
    publish_version     BIGINT       NOT NULL COMMENT '发布版本号',
    attempt_no          INT          NOT NULL DEFAULT 1 COMMENT '同版本重试次数',
    action              VARCHAR(32)  NOT NULL COMMENT 'publish|pause|resume|reconcile|delete_config',
    trace_id            VARCHAR(64)  NOT NULL COMMENT '链路 ID',
    request_id          VARCHAR(64)  NOT NULL COMMENT '请求 ID',
    release_task_id     BIGINT       NULL COMMENT '异步任务 ID',
    approval_id         BIGINT       NULL COMMENT '审批单 ID',
    operator            VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '操作人',
    config_bucket       VARCHAR(128) NOT NULL DEFAULT '' COMMENT '配置 Bucket',
    config_key          VARCHAR(1024) NOT NULL DEFAULT '' COMMENT '配置 Key',
    config_etag         VARCHAR(128) NULL COMMENT '对象 ETag',
    config_sha256       VARCHAR(64)  NULL COMMENT '配置摘要',
    status              VARCHAR(32)  NOT NULL COMMENT 'prepared|uploaded|parse_confirmed|success|failed|rolled_back',
    error_code          VARCHAR(64)  NULL COMMENT '错误码',
    error_message       VARCHAR(2048) NULL COMMENT '错误信息',
    detail_json         JSON         NULL COMMENT '发布详情',
    created_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_dag_publish_ver_attempt (dag_id, publish_version, attempt_no),
    KEY idx_hub_dag_publish_release_task (release_task_id),
    KEY idx_hub_dag_publish_trace (trace_id, created_at),
    KEY idx_hub_dag_publish_status (status, created_at)
) ENGINE=InnoDB COMMENT='DAG 配置发布历史';
```

### 12.6 `hub_api_audit_log` 草案

```sql
CREATE TABLE IF NOT EXISTS hub_api_audit_log (
    id                  BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    trace_id            VARCHAR(64)  NOT NULL COMMENT '链路 ID',
    request_id          VARCHAR(64)  NOT NULL COMMENT '请求 ID',
    parent_request_id   VARCHAR(64)  NULL COMMENT '父请求 ID',
    datacenter          VARCHAR(32)  NOT NULL DEFAULT '' COMMENT '数据中心',
    environment         VARCHAR(32)  NOT NULL DEFAULT '' COMMENT '环境',
    operator            VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '执行人',
    operator_role       VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '角色',
    caller_type         VARCHAR(32)  NOT NULL DEFAULT 'user' COMMENT 'user|approval|scheduler|system|service',
    source_ip           VARCHAR(64)  NULL COMMENT '来源 IP',
    http_method         VARCHAR(16)  NOT NULL COMMENT 'HTTP 方法',
    path                VARCHAR(512) NOT NULL COMMENT '请求路径',
    operation_type      VARCHAR(128) NOT NULL COMMENT '操作类型',
    resource_type       VARCHAR(64)  NULL COMMENT '资源类型',
    resource_key        VARCHAR(256) NULL COMMENT '资源键',
    job_id              VARCHAR(256) NULL COMMENT '任务业务键',
    approval_id         BIGINT       NULL COMMENT '审批单 ID',
    requester           VARCHAR(64)  NULL COMMENT '原申请人',
    reviewer            VARCHAR(64)  NULL COMMENT '审批人',
    request_summary_json JSON        NULL COMMENT '请求摘要',
    response_status     INT          NOT NULL COMMENT '响应状态码',
    result              VARCHAR(16)  NOT NULL COMMENT 'success|failed|accepted|rejected|partial',
    error_code          VARCHAR(64)  NULL COMMENT '错误码',
    error_message       VARCHAR(1024) NULL COMMENT '错误信息',
    duration_ms         INT          NOT NULL DEFAULT 0 COMMENT '耗时毫秒',
    created_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    PRIMARY KEY (id),
    UNIQUE KEY uk_hub_api_audit_request_id (request_id),
    KEY idx_hub_api_audit_trace (trace_id, created_at),
    KEY idx_hub_api_audit_operator (operator, created_at),
    KEY idx_hub_api_audit_job (job_id, created_at),
    KEY idx_hub_api_audit_path (path(191), created_at),
    KEY idx_hub_api_audit_created (created_at)
) ENGINE=InnoDB COMMENT='平台入口 API 审计';
```

### 12.7 `hub_component_call_log` 草案

```sql
CREATE TABLE IF NOT EXISTS hub_component_call_log (
    id                  BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    trace_id            VARCHAR(64)  NOT NULL COMMENT '链路 ID',
    request_id          VARCHAR(64)  NOT NULL COMMENT '请求 ID',
    parent_request_id   VARCHAR(64)  NULL COMMENT '父请求 ID',
    release_task_id     BIGINT       NULL COMMENT '异步任务 ID',
    component_type      VARCHAR(32)  NOT NULL COMMENT 'airflow|s3|databricks|kafka_connect|jdbc',
    component_instance  VARCHAR(128) NOT NULL DEFAULT '' COMMENT '组件实例/环境名',
    action              VARCHAR(64)  NOT NULL COMMENT '调用动作',
    target              VARCHAR(512) NOT NULL COMMENT '调用目标',
    job_id              VARCHAR(256) NULL COMMENT '任务业务键',
    dag_id              VARCHAR(256) NULL COMMENT 'DAG ID',
    run_id              VARCHAR(256) NULL COMMENT '运行 ID',
    task_id             VARCHAR(256) NULL COMMENT '任务 ID',
    success             TINYINT      NOT NULL DEFAULT 0 COMMENT '是否成功',
    retry_count         INT          NOT NULL DEFAULT 0 COMMENT '已重试次数',
    duration_ms         INT          NOT NULL DEFAULT 0 COMMENT '耗时毫秒',
    status_code         VARCHAR(32)  NULL COMMENT '组件状态码',
    error_code          VARCHAR(64)  NULL COMMENT '错误码',
    error_message       VARCHAR(1024) NULL COMMENT '错误信息',
    external_request_id VARCHAR(256) NULL COMMENT '外部请求 ID',
    request_summary_json JSON        NULL COMMENT '请求摘要',
    response_summary_json JSON       NULL COMMENT '响应摘要',
    component_detail_json JSON       NULL COMMENT '组件专属详情',
    created_at          DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间 UTC',
    PRIMARY KEY (id),
    KEY idx_hub_component_trace (trace_id, created_at),
    KEY idx_hub_component_request (request_id, created_at),
    KEY idx_hub_component_release_task (release_task_id),
    KEY idx_hub_component_type (component_type, created_at),
    KEY idx_hub_component_job (job_id, created_at),
    KEY idx_hub_component_dag (dag_id, created_at),
    KEY idx_hub_component_external_req (external_request_id)
) ENGINE=InnoDB COMMENT='外部组件调用审计';
```

---

## 13. 升级迁移顺序建议

由于当前仍处于研发阶段末、尚未真实部署，建议按“**目标结构优先**”推进，但升级脚本仍应对已有开发库可执行。

### 13.1 新装库

直接更新：

- [`D:\program\personal\StarHub\star-hub-manager\sql\mysql_schema.sql`](D:\program\personal\StarHub\star-hub-manager\sql\mysql_schema.sql)

使其输出目标结构，不再输出旧版 `hub_dag(job_id, paused, schedule_json)` 语义。

### 13.2 升级库

新增升级脚本，例如：

- `sql/mysql_alter_starhub_dag_release.sql`

推荐步骤：

1. 创建新表：
   - `hub_job_dag`
   - `hub_release_task`
   - `hub_dag_publish_log`
   - `hub_api_audit_log`
   - `hub_component_call_log`
2. 扩展 `hub_job`。
3. 扩展旧 `hub_dag` 所需新字段。
4. 回填 `hub_job_dag`：
   - `INSERT INTO hub_job_dag (job_id, dag_id, relation_type, required_for_enable, created_at, updated_at)
      SELECT job_id, dag_id, 'primary', 1, created_at, updated_at FROM hub_dag;`
5. 回填 `hub_dag` 新字段：
   - `ingest_type` 通过 `hub_job` 回填
   - `template_name` 通过 `ingest_type + run_kind` 映射回填
   - `template_version` 暂回填 `v1`
   - `desired_paused` 从旧 `paused` 回填
   - `desired_schedule_json` 从旧 `schedule_json` 回填
   - `publish_status` 对旧历史数据先回填 `pending`
6. 部署新代码并完成全量 reconcile / republish。
7. 删除旧字段：
   - `hub_dag.job_id`
   - `hub_dag.paused`
   - `hub_dag.schedule_json`

### 13.3 说明

“一步到位拆分”并不等于数据库层必须只执行一条不可回头的 DDL；这里的含义是：

- 最终目标结构直接按拆分后的模型落地；
- 不保留长期兼容语义；
- 临时回填步骤只为升级脚本服务，不作为产品结构的一部分。

---

## 14. 状态与字段映射建议

## 14.1 旧 `hub_dag` 到新结构

| 旧字段 | 新字段 |
| --- | --- |
| `hub_dag.job_id` | `hub_job_dag.job_id` |
| `hub_dag.dag_id` | `hub_dag.dag_id` |
| `hub_dag.run_kind` | `hub_dag.run_kind` |
| `hub_dag.ods_table` | `hub_dag.ods_table` |
| `hub_dag.subtitle` | `hub_dag.subtitle` |
| `hub_dag.paused` | `hub_dag.desired_paused` |
| `hub_dag.schedule_json` | `hub_dag.desired_schedule_json` |

## 14.2 旧“任务已启用”口径到新口径

| 旧口径 | 新口径 |
| --- | --- |
| `hub_job.lifecycle = enabled` | 仅表示业务允许启用 |
| `hub_job.enabled = 1` | 表示期望启用 |
| `hub_job.actual_enabled = 1` | 表示 Airflow 聚合实际已启用 |
| `hub_job.airflow_ready = 1` | 表示关联必需 DAG 都已解析可见 |
| `hub_job.release_status = active` | 表示本任务已完成发布并已实际启用 |

---

## 15. 需要同步修改的代码与文件

数据库设计落地时，至少需要同步修改以下文件：

- [`D:\program\personal\StarHub\star-hub-manager\app\models.py`](D:\program\personal\StarHub\star-hub-manager\app\models.py)
- [`D:\program\personal\StarHub\star-hub-manager\sql\mysql_schema.sql`](D:\program\personal\StarHub\star-hub-manager\sql\mysql_schema.sql)
- `sql/mysql_alter_starhub_dag_release.sql`（新增）
- [`D:\program\personal\StarHub\star-hub-manager\app\services\dag_registry.py`](D:\program\personal\StarHub\star-hub-manager\app\services\dag_registry.py)
- [`D:\program\personal\StarHub\star-hub-manager\app\services\jobs.py`](D:\program\personal\StarHub\star-hub-manager\app\services\jobs.py)
- Airflow / S3 / Databricks / JDBC / 审计相关 service 封装

---

## 16. 验收检查点

数据库设计落地后，至少应验证：

1. `hub_dag` 不再依赖 `job_id` 表达归属。
2. `hub_job_dag` 可以正确表达一个 Job 多 DAG，以及共享 DAG 多 Job。
3. 异步发布任务可持久化、可抢占、可重试、可追踪。
4. 发布历史可按 `dag_id + publish_version` 回查。
5. API 入口请求可按 `request_id` 唯一追踪。
6. 外部组件调用可通过 `trace_id` 追溯到入口请求和异步任务。
7. 旧开发数据经回填后可被新代码正确识别。

---

## 17. 结论

本次数据库设计不再围绕“如何兼容旧版 `hub_dag`”展开，而是围绕最终目标结构展开：

- `hub_job`：任务主表 + 聚合发布状态
- `hub_dag`：DAG 实体 + 配置版本 + Airflow 实际状态
- `hub_job_dag`：任务与 DAG 关系
- `hub_release_task`：异步发布任务队列
- `hub_dag_publish_log`：发布历史
- `hub_api_audit_log`：入口审计
- `hub_component_call_log`：组件调用审计

后续真正进入实现时，应以本文档为基础继续补：

1. 异步状态机与 worker 设计
2. DAG JSON 契约
3. 接口返回字段与前端展示口径
4. 回滚与重发 runbook
