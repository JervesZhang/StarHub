# StarHub DAG Runtime Config 契约设计

> 研发交付更新：Manager 控制面、统一审计、五类内置运行适配器、前端状态与审计查询、代码发布/回滚和 CI 门禁均已实现。下文保留原始设计背景；最终行为、验证结果与真实环境边界见 [交付清单](starhub_dag_delivery_checklist.md)、[实现状态](starhub_dag_implementation_status.md) 和 [部署手册](../../templates/airflow/STARHUB_DEPLOYMENT.md)。

> 第二轮整改补充：月调度普通日期与倒数第 N 天均限制 1–27；新增 `schedule.month_day_mode=day|from_end`，默认 day。示例 `run_at="2 02:30"`、`month_day_mode="from_end"` 对应观测 cron `30 2 L-1 * *`，由注册的月末 timetable 执行。所有新配置在发布前校验 frequency/run_at/mode 与 cron 一致。字段例子、历史迁移及 MWAA 匹配插件前提见 [整改交付](starhub_dag_round2_fixes.md)。

日期：2026-12-29（Asia/Singapore）<br>
状态：已实现 v1 校验器、Factory 本地加载和五类运行适配器；真实环境验收待执行。<br>
适用范围：StarHub Manager 生成的 DAG 配置 JSON、MWAA DAG Factory 读取的本地配置目录。<br>
关联文档：

- [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_publish_and_audit_plan.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_publish_and_audit_plan.md)
- [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_db_migration_plan.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_db_migration_plan.md)
- [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_async_release_and_audit_impl.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_async_release_and_audit_impl.md)

---

## 1. 目标

本契约定义 StarHub Manager 发布到 MWAA DAG 配置目录中的 JSON 格式，用于解决以下问题：

1. 三类接入（CDC / JDBC / API）采用统一、可版本化的配置协议。
2. Airflow DAG Factory 在 parse 阶段只依赖本地 JSON，而不访问 Manager API / MySQL / 远程配置服务。
3. 配置与代码解耦：
   - 代码走 CI/CD
   - 配置走 Manager 异步发布
4. 调度、重试、启停等变更通过 JSON 真正传递到 Airflow。
5. 支持版本升级、字段兼容和发布回滚。

---

## 2. 设计原则

## 2.1 本地可解析

Airflow parse 阶段必须只依赖：

- 本地同步目录中的 JSON 文件
- DAG Factory 自身代码

不得依赖：

- Manager API
- Manager MySQL
- 业务 Landing S3 作为配置源
- 运行期外部网络请求

## 2.2 契约版本显式化

每个配置文件都必须带：

- `config_version`：配置契约版本
- `publish_version`：业务发布版本
- `template_version`：模板代码版本

三者含义不同，不能混用。

## 2.3 模板与业务参数分离

配置中必须显式区分：

- 这份 JSON 应由哪个模板解释
- 业务表/任务的具体参数是什么

因此必须有：

- `template_name`
- `run_kind`
- `ingest_type`

## 2.4 稳定字段优先

优先把稳定且跨模板通用的字段放在顶层。

模板特有字段统一收敛到：

- `runtime`
- `source`
- `target`
- `extras`

避免所有模板都在顶层无限扩字段。

---

## 3. S3 路径与 Key 规范

## 3.1 目录基线

已确认目录基线如下：

- 代码目录：
  - `s3://<airflow_dag_bucket>/starhub/dags/`
- 配置目录 current：
  - `s3://<airflow_dag_bucket>/starhub/dags/configs/<env>/current/`
- 配置目录 versions：
  - `s3://<airflow_dag_bucket>/starhub/dags/configs/<env>/versions/`

## 3.2 current Key 规范

推荐：

```text
starhub/dags/configs/<env>/current/<dag_id>.json
```

示例：

```text
starhub/dags/configs/prod/current/ods_orders__order_item_mysql_sg_a_hi.json
```

### 约束

1. `current/` 下同一个 `dag_id` 只保留一份当前配置。
2. 覆盖 current 前，必须先写 versions。

## 3.3 versions Key 规范

推荐：

```text
starhub/dags/configs/<env>/versions/<dag_id>/<publish_version>.json
```

示例：

```text
starhub/dags/configs/prod/versions/ods_orders__order_item_mysql_sg_a_hi/00000012.json
```

### 约束

1. `publish_version` 固定左侧补零到 8 位或 12 位，保证字典序稳定。
2. 同一个 `dag_id` 的历史版本不可覆盖。
3. Airflow 只扫描 `current/`，不扫描 `versions/`。

---

## 4. 文件级 JSON 通用结构

每个 DAG 配置文件都应满足以下顶层结构：

```json
{
  "config_version": 1,
  "publish_version": 12,
  "dag_id": "ods_orders__order_item_mysql_sg_a_hi",
  "job_id": "mysql_sg_a.orders",
  "ingest_type": "cdc",
  "run_kind": "binlog_load",
  "template_name": "cdc_binlog_load",
  "template_version": "v1",
  "enabled": true,
  "schedule": {
    "cron": "5 * * * *",
    "timezone": "Asia/Singapore",
    "frequency": "hourly",
    "run_at": "05"
  },
  "retry": {
    "retries": 2,
    "retry_delay_sec": 60
  },
  "source": {},
  "target": {},
  "runtime": {},
  "extras": {}
}
```

---

## 5. 顶层通用字段定义

| 字段 | 必填 | 类型 | 含义 |
| --- | --- | --- | --- |
| `config_version` | 是 | `int` | 配置契约版本 |
| `publish_version` | 是 | `int` | 该 DAG 的业务配置版本 |
| `dag_id` | 是 | `string` | Airflow DAG ID |
| `job_id` | 是 | `string` | 所属 StarHub 任务 ID |
| `ingest_type` | 是 | `string` | `cdc|jdbc|api` |
| `run_kind` | 是 | `string` | `schema_load|binlog_load|ods_load` |
| `template_name` | 是 | `string` | DAG 模板名 |
| `template_version` | 是 | `string` | 模板代码版本 |
| `enabled` | 是 | `bool` | 业务期望是否启用 |
| `schedule` | 是 | `object` | 调度配置 |
| `retry` | 是 | `object` | 重试配置 |
| `source` | 是 | `object` | 源端信息 |
| `target` | 是 | `object` | 目标端信息 |
| `runtime` | 是 | `object` | Airflow / 运行时公共配置 |
| `extras` | 否 | `object` | 模板扩展参数 |

---

## 6. `schedule` 对象契约

推荐结构：

```json
{
  "cron": "5 * * * *",
  "timezone": "Asia/Singapore",
  "frequency": "hourly",
  "run_at": "05"
}
```

### 字段约束

| 字段 | 必填 | 类型 | 说明 |
| --- | --- | --- | --- |
| `cron` | 是 | `string` | 最终 cron 表达式 |
| `timezone` | 是 | `string` | IANA 时区 |
| `frequency` | 是 | `string` | `hourly|daily|weekly|monthly` |
| `run_at` | 否 | `string` | 业务输入保留值，供展示和回显 |

### 说明

1. `cron` 是 Airflow 真正使用的最终调度值。
2. `run_at` 不是给 Airflow 解析用，而是为了保留业务输入语义。

---

## 7. `retry` 对象契约

推荐结构：

```json
{
  "retries": 2,
  "retry_delay_sec": 60
}
```

### 字段约束

| 字段 | 必填 | 类型 | 说明 |
| --- | --- | --- | --- |
| `retries` | 是 | `int` | 重试次数，>= 0 |
| `retry_delay_sec` | 是 | `int` | 重试间隔秒数，>= 0 |

---

## 8. `runtime` 对象契约

推荐结构：

```json
{
  "owner": "starhub",
  "tags": ["starhub", "cdc"],
  "max_active_runs": 1,
  "catchup": false,
  "start_date": "2026-12-29T00:00:00Z",
  "pool": "starhub_default"
}
```

### 字段说明

| 字段 | 必填 | 说明 |
| --- | --- | --- |
| `owner` | 否 | Airflow owner |
| `tags` | 否 | DAG tags |
| `max_active_runs` | 否 | 默认 1 |
| `catchup` | 否 | 是否 catchup |
| `start_date` | 否 | DAG 起始时间 |
| `pool` | 否 | 资源池 |

### 说明

1. 这些字段用于 DAG Factory 构造 Airflow DAG 默认参数。
2. 若某模板需要更多运行参数，优先放 `runtime`，而不是顶层散落字段。

---

## 9. `source` / `target` / `extras` 设计原则

## 9.1 `source`

只描述来源对象与来源读取所需信息。

## 9.2 `target`

只描述目标对象与目标写入所需信息。

## 9.3 `extras`

用于：

- 模板局部开关
- 非通用、但又需要保留的特殊配置

不建议把核心字段塞到 `extras`，否则无法形成稳定契约。

---

## 10. 模板映射规则

## 10.1 固定映射

| ingest_type | run_kind | template_name |
| --- | --- | --- |
| `cdc` | `schema_load` | `cdc_schema_load` |
| `cdc` | `binlog_load` | `cdc_binlog_load` |
| `cdc` | `ods_load` | `cdc_ods_load` |
| `jdbc` | `ods_load` | `jdbc_ods_load` |
| `api` | `ods_load` | `collect_ods_load` |

### 说明

1. `template_name` 必须是 DAG Factory 中存在的模板。
2. 不允许同一 `ingest_type + run_kind` 在运行时动态猜模板。

---

## 11. CDC 配置契约

## 11.1 CDC Schema Load

### 适用范围

- `ingest_type = cdc`
- `run_kind = schema_load`
- `template_name = cdc_schema_load`

### 推荐结构

```json
{
  "config_version": 1,
  "publish_version": 12,
  "dag_id": "mysql_sg_a.schema",
  "job_id": "mysql_sg_a.orders",
  "ingest_type": "cdc",
  "run_kind": "schema_load",
  "template_name": "cdc_schema_load",
  "template_version": "v1",
  "enabled": true,
  "schedule": {
    "cron": "5 * * * *",
    "timezone": "Asia/Singapore",
    "frequency": "hourly",
    "run_at": "05"
  },
  "retry": {
    "retries": 3,
    "retry_delay_sec": 60
  },
  "source": {
    "instance": "mysql_sg_a",
    "schema": "orders",
    "tables": ["order_item", "order_header"],
    "schema_path": "starhub/data_integration/cdc/schema_changes/cdc.mysql_sg_a/"
  },
  "target": {
    "catalog": "starhub",
    "schema": "ods"
  },
  "runtime": {
    "owner": "starhub",
    "tags": ["starhub", "cdc", "schema_load"],
    "max_active_runs": 1,
    "catchup": false
  },
  "extras": {
    "source_connector_mode": "schema"
  }
}
```

### CDC Schema Load 必填字段

- `source.instance`
- `source.schema`
- `source.tables`
- `source.schema_path`

## 11.2 CDC Binlog Load

### 适用范围

- `ingest_type = cdc`
- `run_kind = binlog_load`
- `template_name = cdc_binlog_load`

### 推荐结构

```json
{
  "config_version": 1,
  "publish_version": 12,
  "dag_id": "ods_orders__order_item_mysql_sg_a_hi",
  "job_id": "mysql_sg_a.orders",
  "ingest_type": "cdc",
  "run_kind": "binlog_load",
  "template_name": "cdc_binlog_load",
  "template_version": "v1",
  "enabled": true,
  "schedule": {
    "cron": "5 * * * *",
    "timezone": "Asia/Singapore",
    "frequency": "hourly",
    "run_at": "05"
  },
  "retry": {
    "retries": 3,
    "retry_delay_sec": 60
  },
  "source": {
    "instance": "mysql_sg_a",
    "schema": "orders",
    "table": "order_item",
    "landing_path": "starhub/data_integration/cdc/mysql_sg_a/orders/"
  },
  "target": {
    "ods_table": "ods_orders__order_item_mysql_sg_a_hi",
    "catalog": "starhub",
    "schema": "ods"
  },
  "runtime": {
    "owner": "starhub",
    "tags": ["starhub", "cdc", "binlog_load"],
    "max_active_runs": 1,
    "catchup": false
  },
  "extras": {}
}
```

### CDC Binlog Load 必填字段

- `source.instance`
- `source.schema`
- `source.table`
- `source.landing_path`
- `target.ods_table`

## 11.3 CDC ODS Load

### 适用范围

- `ingest_type = cdc`
- `run_kind = ods_load`
- `template_name = cdc_ods_load`

### 推荐结构

```json
{
  "config_version": 1,
  "publish_version": 12,
  "dag_id": "ods_cdc_orders__order_item_mysql_sg_a_cur",
  "job_id": "mysql_sg_a.orders",
  "ingest_type": "cdc",
  "run_kind": "ods_load",
  "template_name": "cdc_ods_load",
  "template_version": "v1",
  "enabled": true,
  "schedule": {
    "cron": "5 * * * *",
    "timezone": "Asia/Singapore",
    "frequency": "hourly",
    "run_at": "05"
  },
  "retry": {
    "retries": 3,
    "retry_delay_sec": 60
  },
  "source": {
    "instance": "mysql_sg_a",
    "schema": "orders",
    "table": "order_item",
    "binlog_ods_table": "ods_orders__order_item_mysql_sg_a_hi"
  },
  "target": {
    "warehouse_mode": "cur",
    "ods_table": "ods_cdc_orders__order_item_mysql_sg_a_cur",
    "catalog": "starhub",
    "schema": "ods"
  },
  "runtime": {
    "owner": "starhub",
    "tags": ["starhub", "cdc", "ods_load"],
    "max_active_runs": 1,
    "catchup": false
  },
  "extras": {
    "business_db": "ods"
  }
}
```

### CDC ODS Load 必填字段

- `source.instance`
- `source.schema`
- `source.table`
- `source.binlog_ods_table`
- `target.warehouse_mode`
- `target.ods_table`

---

## 12. JDBC 配置契约

## 12.1 JDBC ODS Load

### 适用范围

- `ingest_type = jdbc`
- `run_kind = ods_load`
- `template_name = jdbc_ods_load`

### 推荐结构

```json
{
  "config_version": 1,
  "publish_version": 7,
  "dag_id": "ods_jdbc_finance__invoice_sg_hi",
  "job_id": "ods_jdbc_finance__invoice_sg_hi",
  "ingest_type": "jdbc",
  "run_kind": "ods_load",
  "template_name": "jdbc_ods_load",
  "template_version": "v1",
  "enabled": true,
  "schedule": {
    "cron": "10 * * * *",
    "timezone": "Asia/Singapore",
    "frequency": "hourly",
    "run_at": "10"
  },
  "retry": {
    "retries": 3,
    "retry_delay_sec": 60
  },
  "source": {
    "source_region": "sg",
    "schema": "finance",
    "table": "invoice",
    "load_mode": "incr",
    "extract": {
      "mode": "table",
      "columns": []
    },
    "landing_path": "starhub/data_integration/jdbc/sg/finance/invoice/incr/"
  },
  "target": {
    "ods_table": "ods_jdbc_finance__invoice_sg_hi",
    "catalog": "starhub",
    "schema": "ods"
  },
  "runtime": {
    "owner": "starhub",
    "tags": ["starhub", "jdbc", "ods_load"],
    "max_active_runs": 1,
    "catchup": false
  },
  "extras": {}
}
```

### JDBC 必填字段

- `source.source_region`
- `source.schema`
- `source.table`
- `source.load_mode`
- `source.extract`
- `source.landing_path`
- `target.ods_table`

---

## 13. API / Collect 配置契约

## 13.1 Collect ODS Load

### 适用范围

- `ingest_type = api`
- `run_kind = ods_load`
- `template_name = collect_ods_load`

### 推荐结构

```json
{
  "config_version": 1,
  "publish_version": 5,
  "dag_id": "ods_api_shopify__orders_orders_hi",
  "job_id": "ods_api_shopify__orders_orders_hi",
  "ingest_type": "api",
  "run_kind": "ods_load",
  "template_name": "collect_ods_load",
  "template_version": "v1",
  "enabled": true,
  "schedule": {
    "cron": "15 * * * *",
    "timezone": "Asia/Singapore",
    "frequency": "hourly",
    "run_at": "15"
  },
  "retry": {
    "retries": 3,
    "retry_delay_sec": 60
  },
  "source": {
    "source_type": "api",
    "collect_method": "pull",
    "source_name": "shopify",
    "module": "orders",
    "table": "orders",
    "load_mode": "incr",
    "landing_path": "starhub/data_integration/api/pull/shopify/orders/orders/incr/"
  },
  "target": {
    "ods_table": "ods_api_shopify__orders_orders_hi",
    "catalog": "starhub",
    "schema": "ods"
  },
  "runtime": {
    "owner": "starhub",
    "tags": ["starhub", "api", "ods_load"],
    "max_active_runs": 1,
    "catchup": false
  },
  "extras": {}
}
```

### Collect 必填字段

- `source.source_type`
- `source.collect_method`
- `source.source_name`
- `source.module`
- `source.table`
- `source.load_mode`
- `source.landing_path`
- `target.ods_table`

---

## 14. 配置校验规则

## 14.1 文件级校验

1. JSON 顶层必须是对象。
2. `config_version` 必须为已支持版本。
3. `publish_version` 必须为正整数。
4. `dag_id` 不可为空，且必须等于文件名去掉 `.json` 的部分。
5. `ingest_type + run_kind + template_name` 必须匹配固定映射。
6. `enabled` 必须为布尔值。

## 14.2 调度校验

1. `schedule.cron` 不可为空。
2. `schedule.timezone` 必须为合法 IANA 时区。
3. `schedule.frequency` 必须为支持值。

## 14.3 重试校验

1. `retry.retries >= 0`
2. `retry.retry_delay_sec >= 0`

## 14.4 Source / Target 校验

每种模板必须校验自己的必填字段，缺一即拒绝生成 DAG。

---

## 15. 版本升级策略

## 15.1 `config_version`

用于表达 JSON 契约结构版本。

- `v1`：当前第一版
- 后续如果字段结构发生破坏性调整，再引入 `v2`

### 原则

1. 新模板代码可以同时支持多个 `config_version`。
2. 一旦 Airflow Factory 去掉旧版本支持，Manager 必须先完成配置重发。

## 15.2 `publish_version`

用于表达同一 `dag_id` 的业务配置版本。

- 每次调度、重试、启停、路径、参数变化，都应递增。
- 仅当配置内容真的变化时递增。

## 15.3 `template_version`

用于表达 DAG Factory 模板版本。

- 由 CI/CD 发布的代码决定。
- Manager 在发布配置时写入当前期望模板版本。

---

## 16. 变更与回滚规则

## 16.1 配置变更

当以下任一发生变化时，应生成新的 `publish_version`：

- 调度 cron 变化
- 重试参数变化
- 启停状态变化
- 源/目标关键路径变化
- 模板特有业务参数变化

## 16.2 回滚

回滚时，不直接“修改旧版本”，而是：

1. 从 `versions/` 选择历史版本
2. 重新写回 `current/`
3. 生成新的 `publish_version`
4. 在 `hub_dag_publish_log` 中记录是 rollback 动作

这样可以保持版本历史单向递增。

---

## 17. Manager 侧推荐数据结构

建议在 Python 中定义统一 schema model，例如：

```python
class DagConfigV1(BaseModel):
    config_version: Literal[1]
    publish_version: int
    dag_id: str
    job_id: str
    ingest_type: Literal['cdc', 'jdbc', 'api']
    run_kind: Literal['schema_load', 'binlog_load', 'ods_load']
    template_name: str
    template_version: str
    enabled: bool
    schedule: dict[str, Any]
    retry: dict[str, Any]
    source: dict[str, Any]
    target: dict[str, Any]
    runtime: dict[str, Any]
    extras: dict[str, Any] = Field(default_factory=dict)
```

然后再派生：

- `CdcSchemaLoadConfigV1`
- `CdcBinlogLoadConfigV1`
- `CdcOdsLoadConfigV1`
- `JdbcOdsLoadConfigV1`
- `CollectOdsLoadConfigV1`

---

## 18. Airflow Factory 读取规则

## 18.1 扫描规则

1. 遍历 `current/` 目录下所有 `*.json`
2. 文件名去掉 `.json` 必须等于 `dag_id`
3. 加载后先进行 schema 校验
4. 再根据 `template_name` 路由模板

## 18.2 容错规则

1. 单个配置文件错误，不应拖垮全部 DAG 加载。
2. 错误文件必须在 Airflow log 中输出明确报错。
3. Manager 通过发布确认和状态同步再感知解析失败。

---

## 19. 验收标准

本契约落地后，至少应满足：

1. 三类接入都能生成合法的 `config_version=1` JSON。
2. Airflow 可以仅凭本地 JSON 构造 DAG。
3. 同一 `dag_id` 的 `current/` 与 `versions/` key 命名稳定。
4. `template_name` 与 `run_kind` 映射清晰且无歧义。
5. 配置变更时 `publish_version` 正确递增。
6. 历史回滚通过重发旧内容而不是修改旧版本完成。

---

## 20. 结论

本契约的核心是让 StarHub 的 DAG 发布从“写几条数据库记录”变成“发布一份可被 Airflow 本地稳定解释的运行时配置”。

它同时承担三个角色：

1. Manager 与 Airflow Factory 之间的稳定接口
2. 配置版本化与回滚的基础载体
3. CDC / JDBC / API 三类接入的统一抽象层

下一步建议继续补：

1. `starhub_dag_api_change_plan.md`
2. `starhub_dag_release_runbook.md`
