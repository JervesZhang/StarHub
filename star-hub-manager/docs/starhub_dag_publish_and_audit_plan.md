# StarHub Manager DAG 发布与统一审计实施计划

> 研发交付更新：Manager 控制面、统一审计、五类内置运行适配器、前端状态与审计查询、代码发布/回滚和 CI 门禁均已实现。下文保留原始设计背景；最终行为、验证结果与真实环境边界见 [交付清单](starhub_dag_delivery_checklist.md)、[实现状态](starhub_dag_implementation_status.md) 和 [部署手册](../../templates/airflow/STARHUB_DEPLOYMENT.md)。

日期：2026-12-29（Asia/Singapore）<br>
状态：规划稿，供后续实现与上下文对齐使用。<br>
适用范围：`star-hub-manager`、MWAA Airflow、MWAA DAG S3 部署桶、审批发布链路、统一审计链路。

---

## 1. 背景与现状

StarHub Manager 当前已经具备“任务登记、审批通过后登记 DAG 元数据、启停控制、运行观测”的基础能力，但**尚未完成 DAG 真正发布到 Airflow 运行面的闭环**。

### 1.1 当前代码现状

当前审批通过后，Manager 执行的主流程如下：

- [`app/services/jobs.py`](../app/services/jobs.py)
  - `publish_job()`：按接入类型生成 DAG 规格，登记任务并置为启用。
- [`app/services/ods_names.py`](../app/services/ods_names.py)
  - 负责生成 DAG ID、ODS 名称及 `run_kind`。
- [`app/services/dag_registry.py`](../app/services/dag_registry.py)
  - `replace_job_dags()`：把 DAG 元数据写入 MySQL `hub_dag` 表。
  - `pause_job_dags()`：调用 Airflow API 暂停/恢复 DAG。
  - `update_schedule()`：仅更新本地表中的 `schedule_json`。
- [`app/services/airflow_client.py`](../app/services/airflow_client.py)
  - 已具备 Airflow 3 Public API / MWAA 登录能力，可查询运行、暂停/恢复 DAG。

### 1.2 已确认缺口

当前存在以下核心缺口：

1. **没有生成和上传 DAG Python 文件或 DAG 配置文件。**
2. **没有接通 DAG 发布流水线。**
3. **修改调度时间、重试次数时，只更新 MySQL，不会同步 Airflow 实际调度定义。**

因此，Manager 当前显示“任务已启用”，**并不代表 MWAA 中已经存在对应 DAG**。

### 1.3 当前模板现状

仓库内已有 Airflow 模板候选物，位于 [`../templates/airflow`](../templates/airflow) ：

- [`../templates/airflow/overseas_cdc_cloud_hourly.py`](../templates/airflow/overseas_cdc_cloud_hourly.py)
- [`../templates/airflow/overseas_cdc_hourly.py`](../templates/airflow/overseas_cdc_hourly.py)
- [`../templates/airflow/overseas_cdc_config.example.json`](../templates/airflow/overseas_cdc_config.example.json)
- [`../templates/airflow/README.md`](../templates/airflow/README.md)

但这些模板当前仍是候选/原型状态，**不可直接作为生产部署结果**；同时还缺少完整的湖仓同步、二三方采集 DAG Factory 与正式运行时契约。

---

## 2. 目标与非目标

## 2.1 目标

本次实施计划的目标如下：

1. 将 StarHub Manager 从“只登记 DAG 元数据”升级为“**可完成 DAG 业务发布闭环**”。
2. 采用“**DAG Factory + 元数据驱动 + CI/CD 发布代码、Manager 发布配置**”的架构。
3. 使审批通过后的业务任务具备以下完整链路：
   - 生成标准化 DAG 配置 JSON
   - 上传到 MWAA DAG S3 配置目录
   - 等待 Airflow 解析成功
   - 解析成功后再解除暂停
   - 持续同步 Manager 期望状态与 Airflow 实际状态
4. 使调度时间、重试次数等配置变更真正同步到 Airflow。
5. 为后续共享 DAG、版本追踪、回滚、统一审计打下数据模型和服务边界基础。
6. 补齐统一 API 审计与外部组件调用审计设计，避免业务事务回滚导致审计记录一起丢失。

## 2.2 非目标

以下内容不属于本次方案范围：

1. 为每张表生成独立 Python DAG 文件。
2. 让 Manager 直接写 MWAA Python 代码目录。
3. 在 Airflow DAG 解析阶段访问 Manager API、Manager MySQL 或远程业务 S3。
4. 把所有历史模板、历史实现、历史运行时一次性重写成最终理想形态。

---

## 3. 方案决策

### 3.1 已决策：采用方案二

采用如下发布架构：

- **第一层：DAG 代码发布，走 CI/CD**
  - 研发维护标准化 DAG Factory、公共组件、模板代码。
  - 代码变更后通过 CI/CD 发布到 MWAA 配置的 S3 DAG 代码目录。
- **第二层：业务任务发布，由 Manager 驱动**
  - 审批通过后，Manager 生成标准化 DAG 配置 JSON。
  - Manager 将 JSON 发布到 MWAA DAG 配置目录。
  - Airflow DAG Factory 从本地同步目录读取配置并动态生成 DAG。

### 3.2 不采用的方案

不采用“每次接入都渲染 Python 文件并走 CI/CD”的方案，原因如下：

- 接入审批、加表、调度修改都要等待流水线，业务响应慢。
- 每张表一份 Python 文件，重复内容过多，维护和回滚成本高。
- 不适合大量表级 DAG 与频繁配置变更的场景。

---

## 4. 目标架构

## 4.1 总体分层

```text
研发代码发布（低频）
  Git Commit
    -> CI 校验 / 单测 / DAG Parse Test
    -> CD 发布 DAG Factory 代码到 MWAA S3 代码目录
    -> MWAA 自动同步并解析模板代码

业务任务发布（高频）
  StarHub Manager 审批通过
    -> 生成 DAG 配置 JSON
    -> 写 MySQL 期望状态
    -> 上传 JSON 到 MWAA S3 配置目录
    -> 等待 Airflow 解析出 DAG
    -> 确认 DAG 可见后解除暂停
    -> 持续同步实际状态回 Manager
```

## 4.2 关键原则

1. **代码发布与业务发布解耦。**
2. **Airflow parse 阶段只读本地同步目录中的配置文件。**
3. **Manager 只管理业务配置，不写 Python DAG 代码目录。**
4. **Manager 记录“期望状态”和“实际状态”，避免假装成功。**
5. **Airflow 是否成功解析必须成为启用任务的前置条件。**

---

## 5. MWAA S3 目录规范

建议 MWAA DAG 桶内目录按“代码目录”和“配置目录”拆分。

### 5.1 代码目录（仅 CI/CD 可写）

```text
s3://<airflow_dag_bucket>/starhub/<airflow_dag_prefix>/
```

建议内容：

```text
starhub/
└── dags/
    ├── factory_loader.py
    ├── templates/
    │   ├── cdc_schema_load.py
    │   ├── cdc_binlog_load.py
    │   ├── cdc_ods_load.py
    │   ├── jdbc_ods_load.py
    │   └── collect_ods_load.py
    └── common/
        ├── config_loader.py
        ├── cron_utils.py
        ├── done_sensor.py
        └── databricks_operator.py
```

### 5.2 配置目录（仅 Manager 可写）

```text
s3://<airflow_dag_bucket>/starhub/<airflow_dag_prefix>/configs/<env>/current/
s3://<airflow_dag_bucket>/starhub/<airflow_dag_prefix>/configs/<env>/versions/
```

建议约定：

- `current/`：Airflow 运行时实际扫描目录。
- `versions/`：历史配置归档目录，供审计、回滚、问题定位使用。

示例：

```text
s3://bucket/starhub/dags/factory_loader.py
s3://bucket/starhub/dags/configs/prod/current/ods_orders__order_item_mysql_sg_a_hi.json
s3://bucket/starhub/dags/configs/prod/versions/ods_orders__order_item_mysql_sg_a_hi/00000012.json
```

---

## 6. DAG 运行时配置契约

## 6.1 设计原则

运行时配置 JSON 应满足以下要求：

1. 只包含 DAG 运行必须字段。
2. 不包含审批流细节、前端展示冗余字段。
3. 调度表达式在 Manager 侧固化，不在 Airflow 侧重新推导。
4. 支持版本化与幂等覆盖。
5. 可在 DAG Factory 中直接校验并实例化。

## 6.2 建议配置样例

```json
{
  "version": 1,
  "dag_id": "ods_orders__order_item_mysql_sg_a_hi",
  "job_id": "mysql_sg_a.orders",
  "template": "cdc_binlog_load",
  "template_version": "v1",
  "run_kind": "binlog_load",
  "ingest_type": "cdc",
  "instance": "mysql_sg_a",
  "schema": "orders",
  "table": "order_item",
  "schedule": "5 * * * *",
  "timezone": "Asia/Singapore",
  "retries": 2,
  "retry_delay_sec": 60,
  "enabled": true,
  "publish_version": 12
}
```

## 6.3 字段建议

| 字段 | 含义 |
| --- | --- |
| `version` | 配置契约版本 |
| `dag_id` | 目标 DAG ID |
| `job_id` | StarHub 任务标识 |
| `template` | DAG 模板名 |
| `template_version` | 模板版本 |
| `run_kind` | `schema_load` / `binlog_load` / `ods_load` 等 |
| `ingest_type` | `cdc` / `jdbc` / `api` |
| `schedule` | 最终 cron 表达式 |
| `timezone` | 调度时区 |
| `retries` | Airflow 任务重试次数 |
| `retry_delay_sec` | 重试间隔秒数 |
| `enabled` | 业务期望启用状态 |
| `publish_version` | Manager 发布版本号 |

后续针对 CDC / JDBC / API 再分别扩展各自模板所需字段。

---

## 7. Airflow 侧目标实现

## 7.1 DAG Factory 入口

建议新增一个统一入口，例如：

- `starhub/factory_loader.py`

职责：

1. 扫描本地同步后的 `starhub/<airflow_dag_prefix>/configs/<env>/current/`。
2. 读取全部 JSON 配置。
3. 校验契约版本与字段完整性。
4. 根据 `template` / `run_kind` 路由到不同模板工厂。
5. 动态生成 DAG，并注册到 `globals()`。

## 7.2 Airflow 侧约束

Airflow DAG parse 阶段必须满足以下约束：

1. **不查询 Manager API**。
2. **不查询 Manager MySQL**。
3. **不访问业务 Landing S3 作为配置源**。
4. **不依赖临时网络请求完成 DAG 定义**。
5. 只基于本地同步目录中的 JSON 进行解析。

## 7.3 模板建设范围

本次按统一架构一次性建设以下模板：

- `cdc_schema_load`
- `cdc_binlog_load`
- `cdc_ods_load`
- `jdbc_ods_load`
- `collect_ods_load`

原因：三类接入都已经纳入 StarHub Manager 的统一任务模型，研发阶段末更适合一次性按统一契约、统一发布链路、统一审计能力落地，避免后续重复改造。

---

## 8. Manager 侧改造方案

## 8.1 新增服务模块建议

建议新增以下服务模块：

- `app/services/dag_config_renderer.py`
  - 根据 `HubJob`、`HubDag`、`schedule_json` 渲染 DAG 配置 JSON。
- `app/services/dag_publish_s3.py`
  - 管理 DAG 配置对象在 MWAA S3 配置目录的写入、版本归档、删除/停用。
- `app/services/dag_release.py`
  - 编排“渲染 -> 发布 -> 等待解析 -> 解除暂停 -> 状态回写”的完整流程。
- `app/services/dag_status_sync.py`
  - 周期性从 Airflow 拉取实际状态，回写 `hub_dag`。
- `app/services/component_audit.py`
  - 提供统一的外部组件调用审计记录封装。

## 8.2 `publish_job()` 目标流程

当前 [`app/services/jobs.py`](../app/services/jobs.py) 中的 `publish_job()` 需要改造成以下流程：

1. 校验任务生命周期与审批执行上下文。
2. 执行 CDC 侧 schema / connector 建立或启用逻辑。
3. 生成 DAG specs。
4. 将 DAG 的“期望状态”写入 MySQL。
5. 渲染每个 DAG 的运行时配置 JSON。
6. 上传配置 JSON 到 MWAA S3 配置目录。
7. 轮询 Airflow，确认 DAG 已被解析并可见。
8. DAG 可见后再调用 `set_paused(false)`。
9. 将任务与 DAG 的发布状态更新为成功。
10. 若任何一步失败，记录失败状态并保留可重试信息，不假装启用成功。

## 8.3 `update_schedule()` 目标流程

当前 `update_schedule()` 只更新本地表，目标应改为：

1. 更新任务的期望调度配置。
2. 重新渲染关联 DAG 的 JSON。
3. 发布新配置版本。
4. 等待 Airflow 重新解析。
5. 将“期望调度”与“实际调度”分别记录。
6. 如果解析失败，不应对外宣称已完成同步。

## 8.4 `enable_job()` / `disable_job()` 目标流程

### `enable_job()`

1. 校验任务已审批通过。
2. 若 DAG 配置尚未成功发布，则先触发发布。
3. Airflow 识别到 DAG 后再解除暂停。
4. 回写实际启用状态。

### `disable_job()`

1. 先暂停关联 DAG。
2. 视接入类型决定是否停用 CDC connector / schema。
3. 记录配置对象保留策略：
   - 可保留 `current` 中的禁用配置，并令 `enabled=false`；或
   - 删除 `current`，仅保留历史 `versions`。
4. 回写任务与 DAG 状态。

禁用任务时的配置保留策略需要在实现设计阶段定稿；默认建议保留配置对象并置 `enabled=false`，但若最终运行时更适合删除 `current/` 并仅保留 `versions/`，应同步修订本文档与回滚手册。

---

## 9. 发布状态模型

当前 `hub_job.lifecycle` 不足以表达“任务是否已被 Airflow 真正解析”。因此需要补充发布状态。

## 9.1 状态拆分建议

### 业务生命周期（保留）

- `pending_approval`
- `enabled`
- `disabled`
- `rejected`

### 发布状态（新增）

- `pending_publish`
- `publishing`
- `published`
- `parse_failed`
- `sync_failed`
- `paused`
- `active`

## 9.2 语义说明

- `enabled` 仅表示业务上已允许启用。
- `published` 表示配置已发布并被 Airflow 解析确认。
- `active` 表示 DAG 已可见且已解除暂停。
- `parse_failed` 表示配置写入成功，但 Airflow 未在超时时间内成功解析。
- `sync_failed` 表示 Airflow 实际状态回写失败或无法确认。

建议把发布状态记录在 `hub_dag` 上，同时在 `hub_job` 上维护聚合展示状态。

---

## 10. 数据模型演进计划

## 10.1 `hub_dag` 表扩展

当前 `hub_dag` 仅用于登记，字段不足以表达发布过程。建议至少扩展以下字段：

| 字段 | 含义 |
| --- | --- |
| `template_name` | DAG 模板名 |
| `template_version` | 模板版本 |
| `config_bucket` | 配置所在 S3 Bucket |
| `config_key` | `current/` 配置 Key |
| `config_etag` | 当前配置对象 ETag |
| `config_version` | 配置发布版本号 |
| `config_sha256` | 配置摘要 |
| `publish_status` | 当前发布状态 |
| `publish_error` | 最近一次发布错误 |
| `desired_paused` | Manager 期望暂停状态 |
| `actual_paused` | Airflow 实际暂停状态 |
| `desired_schedule_json` | 期望调度配置 |
| `actual_schedule_json` | 实际调度配置 |
| `airflow_seen` | Airflow 是否已解析可见 |
| `last_published_at` | 最近发布时间 |
| `last_parsed_at` | 最近一次解析确认时间 |
| `last_synced_at` | 最近一次状态同步时间 |

## 10.2 新增 `hub_job_dag`

建议新增 `hub_job_dag`，用于表达任务与 DAG 的多对多关系。

推荐字段：

- `job_id`
- `dag_id`
- `relation_type`（`primary` / `shared`）
- `required_for_enable`
- `created_at`
- `updated_at`

### 迁移建议

采用**一步到位拆分**策略：

1. 直接引入 `hub_job_dag` 作为任务与 DAG 关系主表。
2. `hub_dag` 只表达 DAG 实体、发布状态、版本与 Airflow 实际状态，不再继续承担任务归属主语义。
3. 相关服务、查询、状态聚合、启停判断与审计关联在实现阶段统一切换到拆分后的模型。
4. 当前仍处于研发阶段末、尚未完成真实部署，因此优先选择结构正确而不是兼容旧读写路径。

## 10.3 新增 `hub_dag_publish_log`

建议记录每次发布历史，便于审计、回滚和排障。

推荐字段：

- `dag_id`
- `config_version`
- `config_bucket`
- `config_key`
- `config_etag`
- `config_sha256`
- `operator`
- `status`
- `error_message`
- `created_at`

---

## 11. 权限模型调整

采用 DAG Factory + 配置发布架构后，权限边界需要明确拆分。

## 11.1 Manager 所需权限

Manager 需要具备：

1. **MWAA API 权限**
   - 查询 DAG
   - 查询 DAG Run
   - 暂停/恢复 DAG
2. **MWAA DAG S3 配置目录读写权限**
   - 仅限配置前缀
   - 不允许写 Python 代码目录

## 11.2 CI/CD 所需权限

CI/CD 需要具备：

1. MWAA DAG S3 Python 代码目录写权限
2. DAG Factory 代码发布权限

## 11.3 不建议的权限

Manager 不应具备：

1. 修改 MWAA DAG Python 代码目录的权限
2. 任意触发 DAG 运行的权限（除非后续明确纳入产品范围）
3. 将业务 Landing Bucket 与 MWAA DAG 部署 Bucket 混用的写权限

---

## 12. 统一审计实施计划

当前系统只有 `cdc_audit_log` 一类业务审计，且与业务事务共用 DB Session，不满足平台治理要求。

因此建议保留原表，同时新增“平台入口审计”和“外部组件调用审计”两类能力。

## 12.1 `hub_api_audit_log`：平台入口审计

记录所有进入 Manager 的 API 请求，包括用户操作、系统调用、审批执行请求。

建议字段：

- `trace_id`
- `request_id`
- `dc`
- `env`
- `operator`
- `role`
- `caller_type`
- `source_ip`
- `http_method`
- `path`
- `operation_type`
- `job_id`
- `resource_type`
- `resource_key`
- `approval_id`
- `request_summary`
- `response_status`
- `result`
- `error_code`
- `duration_ms`
- `created_at`

## 12.2 `hub_component_call_log`：外部组件调用审计

每次对外调用都独立记录，并通过 `trace_id` 关联入口请求。

### 通用字段

- `trace_id`
- `request_id`
- `component_type`
- `action`
- `target`
- `success`
- `retry_count`
- `duration_ms`
- `error_code`
- `error_message`
- `created_at`
- `component_detail_json`

### 组件明细建议

#### Airflow

- `environment`
- `iam_role`
- `dag_id`
- `run_id`
- `task_id`
- `paused_before`
- `paused_after`

#### Databricks

- `workspace`
- `service_principal`
- `warehouse_id`
- `statement_id`
- `job_id`
- `run_id`
- `target_table`
- `sql_digest`

#### S3

- `iam_role`
- `bucket`
- `object_key`
- `etag`
- `aws_request_id`

#### Kafka Connect

- `cluster`
- `connector_name`
- `operation`
- `config_digest`

#### JDBC / StarRocks

- `datacenter`
- `datasource`
- `database`
- `table`
- `sql_digest`
- `duration_ms`

## 12.3 审计写入原则

审计必须满足：

1. 与业务事务隔离，使用独立 Session / 独立事务提交。
2. 审计失败不能回滚已完成的业务动作。
3. 同步接口与后台任务都必须带上 `trace_id` / `request_id`。
4. 审批代执行场景要同时记录“原始申请人”和“审批执行人”。

## 12.4 技术实现建议

1. API 层增加统一 middleware，注入：
   - `trace_id`
   - `request_id`
   - `operator`
   - `approval_id`
2. 使用 `contextvars` 在服务层和客户端封装中传播上下文。
3. 对以下客户端统一加审计 wrapper：
   - Airflow Client
   - S3 Client
   - Databricks Client
   - Kafka Connect Client
   - JDBC Query Executor

---

## 13. 实施范围与交付基线

本次实现按**一体化交付**推进，不再拆成“先发布、后模型、再审计”的多阶段路线。原因如下：

1. 当前仍处于研发阶段末，尚未真实部署，适合一次性完成正确模型落地。
2. 已明确决策为：
   - 发布走**异步**；
   - 数据模型**一步到位拆分**；
   - **CDC / JDBC / API 一起做**；
   - **统一审计一起做**。
3. 若继续按分阶段兼容方案推进，后续会出现重复改表、重复改接口、重复迁移状态机与重复补审计的问题。

### 13.1 本次范围

本次实施应同时覆盖：

1. DAG 代码发布与配置发布架构落地
2. Manager 异步发布链路落地
3. Airflow DAG Factory 与三类模板（CDC / JDBC / API）落地
4. `hub_dag`、`hub_job_dag`、`hub_dag_publish_log` 等目标数据模型一次到位
5. 调度与重试配置真同步
6. 平台入口审计与外部组件调用审计一起落地
7. 发布失败、解析失败、权限失败、超时与重试的统一状态表达

### 13.2 交付目标

交付完成后，应具备以下结果：

- 接入审批通过后，Manager 可以异步完成 DAG 配置发布、解析确认与启用。
- CDC / JDBC / API 三类任务都走统一发布链路，不再分裂实现。
- 数据模型按拆分后的正式结构落地，不保留研发期兼容包袱。
- Airflow、S3、Databricks、Kafka Connect、JDBC 等调用具备统一审计链路。
- 前端/接口能够区分业务期望状态、发布状态与 Airflow 实际状态。

---

## 14. 已确认决策

以下决策已确认，并作为本文档的当前实施基线：

1. **发布走异步**
   - 审批通过后进入 `publishing`，由后台任务轮询确认解析与状态同步。
2. **数据模型拆分一步到位**
   - 直接引入拆分后的 DAG / Job-DAG 关系模型，不保留研发阶段兼容路径。
3. **CDC / JDBC / API 一起做**
   - 三类接入共用统一的 DAG Factory、配置发布链路与状态机。
4. **统一审计一起做**
   - 平台入口审计与外部组件调用审计不再延期到后续阶段。

说明：若后续产品、运维或交付节奏变化，应在本文档中显式修订以上决策，并同步更新数据模型、接口、回滚与验收标准。

---

## 15. 风险与控制点

## 15.1 主要风险

1. MWAA S3 同步与 DAG 解析存在延迟，接口若同步等待，用户体验会受影响。
2. 配置格式一旦与 DAG Factory 代码不兼容，可能导致整批 DAG 解析失败。
3. 若 Airflow parse 阶段仍依赖远程系统，会造成调度器不稳定。
4. 若不区分期望状态与实际状态，前端仍会继续“假装已启用”。
5. 审计若仍复用业务事务，治理证据不可靠。

## 15.2 控制措施

1. 用契约版本控制配置格式。
2. 在 CI 中加入配置样例与 DAG parse 测试。
3. 发布后强制执行“解析确认”。
4. 引入发布状态机并前端展示差异。
5. 审计统一走独立事务。

---

## 16. 验收标准

### 16.1 DAG 发布闭环验收

满足以下条件视为本次一体化交付通过：

1. 审批通过后，Manager 会将配置写入 MWAA S3 配置目录。
2. Airflow 能从配置目录解析出对应 DAG。
3. Manager 能确认 DAG 可见后再解除暂停。
4. `update_schedule()` 后，Airflow 中的调度参数发生实际变化。
5. 解析失败、权限失败、超时等情况在 Manager 中有清晰失败状态与错误信息。

### 16.2 审计能力验收

满足以下条件视为本次一体化交付通过：

1. 每个入口 API 都有 `trace_id` / `request_id` 审计记录。
2. Airflow、S3、Databricks、Kafka Connect、JDBC 调用都有独立调用审计记录。
3. 审计写入失败不会导致业务成功结果回滚。
4. 能从入口请求追踪到全部外部组件调用链。

---

## 17. 与当前仓库的关系说明

本文档用于约束后续实现方向，当前仓库仍处于以下状态：

1. 现有 `hub_dag` 仍以“登记”为主，而非真实发布结果。
2. 现有 `templates/airflow` 仍为候选/原型，不代表可直接投产。
3. 现有 `cdc_audit_log` 可继续保留作为历史业务审计表，但本次需新增统一审计表并切入新链路。
4. 在正式进入实现阶段前，应先基于本文档再补充：
   - 详细表结构 DDL 方案
   - 接口变更说明
   - 后台任务 / 定时同步方案
   - 回滚与灰度发布方案

---

## 18. 后续文档建议

在进入实现前，建议继续补充以下配套文档：

1. `starhub_dag_runtime_config_contract.md`
   - 详细定义 JSON 契约与校验规则。
2. `starhub_dag_db_migration_plan.md`
   - 定义 `hub_dag` 扩表、`hub_job_dag`、`hub_dag_publish_log`、审计表 DDL。
3. `starhub_dag_release_runbook.md`
   - 定义发布失败、解析失败、回滚、重试、灰度操作手册。
4. `starhub_audit_design.md`
   - 详细定义审计 middleware、上下文透传、组件封装规范。

---

## 19. 结论

StarHub Manager 后续的正确方向不是继续强化“DAG 元数据登记”，而是完成以下能力闭环：

- **CI/CD 发布 DAG Factory 代码**
- **Manager 发布业务配置 JSON**
- **Airflow 基于本地配置目录动态生成 DAG**
- **Manager 以解析确认后的实际状态作为启用依据**
- **平台入口审计与外部组件调用审计统一落表**

本文档作为后续设计与实现的统一上下文基线；若方案、阶段范围、优先级或权限边界变化，应在本文件中显式更新。
