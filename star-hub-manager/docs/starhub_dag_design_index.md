# StarHub DAG 设计文档索引

> 最新交付结论：第三轮两项问题已修复并通过本地验证，见 [最新整改交付](starhub_dag_round3_fixes.md)。第二轮 [整改交付](starhub_dag_round2_fixes.md) 保留实现与通过记录。真实环境部署与验收尚未执行；下文保留设计与实现基线。

> 研发交付更新：Manager 控制面、统一审计、五类内置运行适配器、前端状态与审计查询、代码发布/回滚和 CI 门禁均已实现。下文保留原始设计背景；最终行为、验证结果与真实环境边界见 [交付清单](starhub_dag_delivery_checklist.md)、[实现状态](starhub_dag_implementation_status.md) 和 [部署手册](../../templates/airflow/STARHUB_DEPLOYMENT.md)。

日期：2026-12-29（Asia/Singapore）<br>
状态：索引文档，用于对齐 DAG 发布、异步任务、统一审计与 API 改造的整体上下文。<br>
适用范围：`star-hub-manager` 的 StarHub DAG 发布体系规划与后续实现。

---

## 1. 当前定位

这组文档用于回答以下问题：

1. StarHub Manager 为什么当前“任务已启用”不等于 MWAA 中真的有 DAG。
2. 为什么后续要采用 **CI/CD 发布 DAG Factory + Manager 发布 JSON 配置** 的模式。
3. DAG 发布为什么要改成 **异步任务模型**。
4. 为什么数据库要拆成 `hub_dag` / `hub_job_dag` / `hub_release_task` / 审计表。
5. API、审计、排障、回滚应如何统一设计。

这组文档保留**设计与上下文基线**；已实现能力与验收边界以 [实现状态](starhub_dag_implementation_status.md) 为准。

---

## 2. 阅读顺序建议

建议按以下顺序阅读：

1. **总体方案**
   - [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_publish_and_audit_plan.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_publish_and_audit_plan.md)
2. **数据库迁移与表结构**
   - [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_db_migration_plan.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_db_migration_plan.md)
3. **异步发布与统一审计实现设计**
   - [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_async_release_and_audit_impl.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_async_release_and_audit_impl.md)
4. **Runtime Config 契约**
   - [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_runtime_config_contract.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_runtime_config_contract.md)
5. **API 变更设计**
   - [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_api_change_plan.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_api_change_plan.md)
6. **发布 / 回滚 / 排障 Runbook**
   - [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_release_runbook.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_release_runbook.md)

---

## 3. 各文档职责

| 文档 | 主要回答的问题 |
| --- | --- |
| `starhub_dag_publish_and_audit_plan.md` | 为什么要改、总体架构怎么选、分层职责是什么 |
| `starhub_dag_db_migration_plan.md` | 表怎么拆、字段怎么设计、迁移顺序是什么 |
| `starhub_dag_async_release_and_audit_impl.md` | worker 怎么跑、状态机怎么转、审计怎么落 |
| `starhub_dag_runtime_config_contract.md` | DAG JSON 长什么样、S3 key 怎么命名、模板怎么映射 |
| `starhub_dag_api_change_plan.md` | 旧接口怎么改、新接口怎么加、响应口径怎么变 |
| `starhub_dag_release_runbook.md` | 出问题怎么排、怎么回滚、怎么恢复、上线前怎么演练 |

---

## 4. 已确认基线

当前文档集已按以下决策统一：

1. **发布走异步**
2. **数据模型拆分一步到位**
3. **CDC / JDBC / API 一起做**
4. **统一审计一起做**
5. **MWAA DAG 配置路径前缀采用 `starhub/dags/`**

---

## 5. 与现状关系

需要特别注意：

1. 仓库已实现异步发布队列、JSON 配置发布、Airflow 精确版本确认、状态同步、统一审计与本地 Factory。
2. 本索引所链接的设计文档保留原始状态机和迁移背景，历史字段和状态术语存在差异；本轮交付范围与当前接口行为以代码和实现状态文档为准。
3. 本地验证不代表线上部署。数据库迁移、已实现运行适配器的真实数据写入验收和供应商环境验收仍需按部署手册执行。

---

## 6. 推荐使用方式

### 6.1 产品 / 研发对齐

优先阅读：

- 总体方案
- API 变更设计
- Runtime Config 契约

### 6.2 后端实现

优先阅读：

- 数据库迁移设计
- 异步发布与统一审计实现设计
- Runtime Config 契约

### 6.3 运维 / 上线准备

优先阅读：

- 发布 / 回滚 / 排障 Runbook
- 数据库迁移设计
- API 变更设计

---

## 7. 实现与验证入口

- [当前实现状态与本地验证结果](starhub_dag_implementation_status.md)
- [手工数据库升级脚本](../sql/mysql_alter_starhub_dag_release.sql)
- [Manager、前端、真实 Airflow/Spark 验证 CI](../../.github/workflows/starhub-manager.yml)
- [Factory 与五类运行包](../../templates/airflow/STARHUB_FACTORY.md)

- [代码制品发布/回滚工作流](../../.github/workflows/starhub-code-release.yml)
- [部署 manifest、固定 Job 和恢复操作](../../templates/airflow/STARHUB_DEPLOYMENT.md)
- [会话同步与最终研发交付清单](starhub_dag_delivery_checklist.md)
