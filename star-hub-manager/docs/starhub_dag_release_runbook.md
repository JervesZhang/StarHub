# StarHub DAG 发布、回滚与排障 Runbook

> 研发交付更新：Manager 控制面、统一审计、五类内置运行适配器、前端状态与审计查询、代码发布/回滚和 CI 门禁均已实现。下文保留原始设计背景；最终行为、验证结果与真实环境边界见 [交付清单](starhub_dag_delivery_checklist.md)、[实现状态](starhub_dag_implementation_status.md) 和 [部署手册](../../templates/airflow/STARHUB_DEPLOYMENT.md)。

日期：2026-12-29（Asia/Singapore）<br>
状态：操作手册草案，未执行真实环境演练。<br>
适用范围：StarHub Manager DAG 异步发布链路、MWAA DAG 配置目录、统一审计链路。<br>
关联文档：

- [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_publish_and_audit_plan.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_publish_and_audit_plan.md)
- [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_db_migration_plan.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_db_migration_plan.md)
- [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_async_release_and_audit_impl.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_async_release_and_audit_impl.md)
- [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_runtime_config_contract.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_runtime_config_contract.md)
- [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_api_change_plan.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_api_change_plan.md)

---

## 0. 状态与边界

本手册用于规范 StarHub DAG 发布体系上线后的操作、回滚、恢复与排障流程。

本文档**不是实际执行记录**。当前未执行：

- 真实环境 DDL
- 真实 MWAA 发布
- 真实 S3 配置写入
- 真实 Airflow 解析确认
- 真实统一审计回放验证

在进入真实环境前，必须由环境负责人确认：

1. MWAA 代码目录已由 CI/CD 发布 DAG Factory。
2. Manager 已具备 `starhub/dags/configs/` 前缀读写权限。
3. 统一审计表已经创建，且审计独立事务写入已生效。
4. 新接口口径、前端展示、运维排障路径已经对齐。
5. 使用倒数月调度时，已安装与当前代码制品匹配的版本化 `plugins.zip`，并确认所有 Airflow 组件加载；代码回滚时同样核对插件版本，见 [部署手册](../../templates/airflow/STARHUB_DEPLOYMENT.md)。

---

## 1. 术语

| 术语 | 含义 |
| --- | --- |
| `current/` | Airflow 实际扫描的当前配置目录 |
| `versions/` | 不可变历史配置目录 |
| 发布任务 | `hub_release_task` 中的异步任务 |
| 发布历史 | `hub_dag_publish_log` 中的每次发布记录 |
| 入口审计 | `hub_api_audit_log` |
| 组件调用审计 | `hub_component_call_log` |
| 解析确认 | Manager 确认 DAG 已在 Airflow 中可见 |
| 漂移 | Manager 期望状态与 Airflow 实际状态不一致 |

---

## 2. 正常发布流程

## 2.1 前置检查

发布前应确认：

1. 任务已审批通过。
2. Airflow / MWAA API 探活正常。
3. MWAA DAG Bucket 配置目录可读写。
4. DAG Factory 代码版本已发布且与 `template_version` 对齐。
5. 若为 CDC，前置 connector/schema 侧动作所需权限已就绪。

## 2.2 正常发布期望路径

1. 业务接口写入任务期望状态。
2. 创建 `hub_release_task`。
3. worker 领取任务。
4. 渲染 DAG JSON。
5. 写 `versions/`。
6. 覆盖 `current/`。
7. 记录 `hub_dag_publish_log`。
8. 轮询 Airflow，等待 DAG 解析可见。
9. 成功后恢复暂停。
10. 回写 `hub_dag` / `hub_job` 实际状态。
11. 全链路写入入口审计与组件调用审计。

## 2.3 发布成功判定

以下条件同时满足，才算一次 DAG 发布成功：

1. `hub_release_task.status = succeeded`
2. `hub_dag.publish_status in ('published', 'active')`
3. `hub_dag.airflow_seen = 1`
4. 若任务期望启用，则 `hub_dag.actual_paused = 0`
5. `hub_job.release_status = active` 或符合业务预期的聚合状态
6. 存在对应 `hub_dag_publish_log.success`
7. 存在完整组件调用审计链路：
   - S3 写入
   - Airflow 查询
   - Airflow pause/resume（如发生）

---

## 3. 发布失败分类

## 3.1 渲染失败

表现：

- `hub_release_task.status = failed`
- `hub_dag.publish_status = failed`
- 未产生有效 S3 current 配置覆盖

常见原因：

- 配置契约字段缺失
- `template_name` 与 `run_kind` 不匹配
- 业务参数非法

处理原则：

- 先修数据，再重试
- 不要直接在 S3 手工伪造配置文件

## 3.2 S3 写入失败

表现：

- `hub_release_task.status = retry_wait` 或 `failed`
- `hub_component_call_log.component_type = s3`
- 有 error_code / AWS request id

常见原因：

- Bucket policy / IAM 权限不足
- KMS 权限不足
- 路径 owner 校验失败
- 临时网络故障

处理原则：

- 优先修 IAM / Bucket / KMS
- 修复后重试发布任务
- 不要绕过 Manager 手工传文件作为常规恢复方式

## 3.3 解析失败

表现：

- `hub_dag.publish_status = parse_failed`
- `hub_job.release_status = parse_failed`
- S3 写入成功，但 Airflow 在超时窗口内未识别到 DAG

常见原因：

- DAG Factory 代码与 JSON 契约不兼容
- 配置内容导致模板构造异常
- MWAA 同步延迟异常
- Airflow parse 日志中出现异常

处理原则：

- 先查 Airflow scheduler / parse 日志
- 再查 current JSON 与模板版本是否匹配
- 必要时重新发布代码或回滚配置

## 3.4 恢复暂停失败

表现：

- DAG 已在 Airflow 可见
- 但 `actual_paused = 1`
- `hub_dag.publish_status` 可能停留在 `published` / `failed`

常见原因：

- Airflow API 权限问题
- MWAA token 过期 / 登录失败
- Airflow API 临时错误

处理原则：

- 不必重写 S3 配置
- 直接重试 resume 相关任务或重建 `reconcile_dag`

## 3.5 状态同步失败

表现：

- `hub_dag.publish_status = sync_failed`
- `hub_job.release_status = sync_failed`

常见原因：

- Airflow 查询失败
- DAG 存在但返回结构异常
- worker / sync loop 中断

处理原则：

- 先恢复对账同步
- 再执行 reconcile

---

## 4. 重试策略

## 4.1 什么时候直接重试

以下情况可直接重试：

- Airflow API 超时
- S3 短时错误
- MWAA 暂时不可用
- DAG 已上传但 parse 窗口可能只是延迟
- 恢复暂停失败但配置与代码都未变

## 4.2 什么时候先修数据再重试

以下情况不能盲目重试：

- `template_name` 错误
- `config_version` 不受支持
- JSON 契约字段缺失
- 业务参数不合法
- 共享 DAG 关系错误

## 4.3 重试建议顺序

1. 查 `hub_release_task.error_code/error_message`
2. 查对应 `hub_dag_publish_log`
3. 查 `hub_component_call_log`
4. 查 Airflow / MWAA 日志
5. 修复根因
6. 再重试异步任务

---

## 5. 回滚流程

## 5.1 业务配置恢复

现有 Manager 通过业务接口修正配置并重新 publish，生成新的 publish_version；不可变 versions 不被改写，current 由 worker 按 ETag CAS 更新，之后仍需精确版本/调度/暂停确认。没有专用的历史 JSON 直拷回滚接口，也不通过手工覆盖 current、补造数据库 success 或重用旧版本恢复。

处理步骤：先根据发布历史核对错误字段，修正 Job 调度/目标/表清单，重新发布并观察 release task、publish history 和 Airflow 实际状态。代码变更与业务数据恢复分别处理。

## 5.2 代码制品回滚

代码工作流或 release_code.py rollback 选择以前审核的完整 bundle，核对当前 namespace 并做 ETag CAS，代码目录不写/删除 Manager configs。执行前预检旧 manifest 的 Workspace、Metastore、所有固定 Job/settings/Git。失败时保持原指针。代码回滚不回滚数据库、数据提交或在途 DagRun。

精确命令、GitHub Environment 配置和 v1 bootstrap 边界见 [部署与恢复手册](../../templates/airflow/STARHUB_DEPLOYMENT.md)。

## 5.3 远程执行恢复

已提交或提交歧义的目标所有权不会自动过期接管。先 inspect 原始 request/submission/repair history，再显式修复原 failed run；repair 本身不代表已发布。只有没有 submit intent/submission 的执行可用 release-unsubmitted CAS 释放；并发发现提交意图则恢复 running。恢复操作默认 review，实际 mutation 需 --execute。不得用远程 SUCCESS 或手工设置 success 替代签名业务证据。

---

## 6. 应用重启后的恢复流程

## 6.1 启动恢复目标

应用重启后，需要恢复以下内容：

1. `hub_release_task` 中间态任务
2. `hub_dag` 中间态发布状态
3. 状态同步 loop
4. 审计上下文的后续链路写入能力

## 6.2 启动恢复建议步骤

1. 扫描 `hub_release_task.status in ('running','pending','retry_wait')`
2. 对租约已过期的 `running` 任务：
   - 标记为 `retry_wait`
   - 增加 attempt_count 或保留原值并延后重试
3. 扫描 `hub_dag.publish_status in ('publishing','uploaded','parse_confirming','resuming','pausing','sync_failed')`
4. 对这些 DAG 执行 reconcile：
   - 查 current 配置是否存在
   - 查 Airflow 是否可见
   - 修正 `actual_paused / airflow_seen`
5. 聚合回写 `hub_job.release_status`

## 6.3 恢复成功判定

恢复完成后：

- 不应存在长期无人处理的 `running` 任务
- 中间态 DAG 应重新进入 `active / paused / parse_failed / failed` 等稳定状态

---

## 7. 全量 reconcile 流程

## 7.1 适用场景

当出现以下情况时建议执行全量 reconcile：

- 代码升级后需要校正历史状态
- Airflow / MWAA 短暂异常恢复后
- 发布 worker 曾长时间中断
- S3 current 与 DB 状态可能漂移

## 7.2 reconcile 检查项

对每个 DAG 检查：

1. DB 中是否存在 `hub_dag`
2. `current/` 配置文件是否存在
3. Airflow 中是否存在该 DAG
4. `actual_paused` 是否与 Airflow 一致
5. `actual_schedule_json` 是否与期望一致
6. 是否存在未完成 release task

## 7.3 reconcile 输出结果建议

每个 DAG 给出以下结果之一：

- `ok`
- `missing_current_config`
- `missing_airflow_dag`
- `pause_drift`
- `schedule_drift`
- `task_in_progress`
- `unknown`

然后：

- 可自动修复的，创建 `reconcile_dag` task
- 不可自动修复的，输出人工处理项

---

## 8. 解析失败排障步骤

当 `publish_status = parse_failed` 时，按以下顺序排障。

## 8.1 查数据库

1. 查 `hub_dag`
   - `config_current_key`
   - `publish_version`
   - `template_name`
   - `template_version`
   - `last_error_*`
2. 查 `hub_dag_publish_log`
3. 查 `hub_release_task`

## 8.2 查 S3

确认：

1. `current/` 对象存在
2. `versions/` 对象存在
3. current 内容与预期 `publish_version` 一致
4. 对象 ETag 与 DB 一致

## 8.3 查 Airflow / MWAA

确认：

1. DAG Factory 代码是否已经是预期版本
2. Airflow scheduler / parser 日志中是否有 JSON 校验错误
3. 模板构造是否抛异常
4. 同目录其他 DAG 是否也异常

## 8.4 处理策略

- 若是 JSON 内容问题：修正配置并重发
- 若是模板代码问题：回滚代码或发布修复版本
- 若是 MWAA 同步问题：等待恢复并重试

---

## 9. S3 问题排障步骤

## 9.1 检查项

1. Manager 运行身份是否正确
2. 是否具备 `sts:AssumeRole`
3. Manager DAG 配置角色是否具备：
   - `s3:PutObject`
   - `s3:GetObject`
   - `s3:ListBucket`
4. 若启用 KMS，是否具备 `kms:Encrypt/Decrypt/GenerateDataKey`
5. `ExpectedBucketOwner` 是否匹配

## 9.2 常见现象

- `AccessDenied`
- `KMS AccessDenied`
- `NoSuchBucket`
- `Invalid principal`
- ETag 为空或异常

## 9.3 处理原则

- 优先修 IAM / Bucket / KMS
- 不绕过权限体系改成本地临时路径

---

## 10. Airflow / MWAA 问题排障步骤

## 10.1 登录失败

检查：

1. `airflow_base_url` 是否正确
2. `airflow_mwaa_env_name` 是否正确
3. Manager 运行身份是否可调用 `create_web_login_token`
4. MWAA Web 登录接口是否可达

## 10.2 DAG 可见但 pause/resume 失败

检查：

1. `/api/v2/dags/{dag_id}` PATCH 是否被允许
2. Airflow API token 是否过期
3. DAG ID 是否与 current 文件匹配

## 10.3 Run 查询异常

检查：

1. DAG 是否真正已解析
2. Airflow Public API 版本兼容性
3. MWAA 环境当前健康状态

---

## 11. 审计链路排障步骤

## 11.1 入口审计缺失

检查：

1. `audit_middleware` 是否已挂载
2. `audit_enabled` 是否开启
3. `hub_api_audit_log` 表是否存在
4. 审计独立 session 是否可用

## 11.2 组件调用审计缺失

检查：

1. 是否仍在调用原始 client，而非 audited wrapper
2. `component_audit` 是否在异常路径也写入失败记录
3. 异步 worker 是否恢复了 `trace_id / request_id`

## 11.3 审计失败但业务成功

这是允许行为；但需要：

1. 本地日志中能看到审计失败原因
2. 后续可补监控或 dead letter 方案

不允许为了审计失败而回滚业务成功结果。

---

## 12. 人工干预边界

## 12.1 允许的人工干预

在紧急场景下可接受：

- 手工查看 S3 current / versions 对象
- 手工查看 MWAA DAG 是否存在
- 手工比对 DB 与 S3 / Airflow 状态
- 在严格记录前提下触发一次人工回滚

## 12.2 不建议的人工干预

不建议作为常规操作：

- 手工改 DB 状态为 success
- 手工删除 release task 伪装恢复
- 手工改 current 但不记录发布历史
- 手工恢复 DAG 暂停状态但不回写审计

这些行为会破坏控制面的可追溯性。

---

## 13. 上线前演练建议

真实上线前，至少在隔离环境做以下演练：

1. 正常发布 CDC DAG
2. 正常发布 JDBC DAG
3. 正常发布 API DAG
4. 调度修改并确认 Airflow 生效
5. 人工制造 parse_failed 并恢复
6. 人工制造 S3 AccessDenied 并恢复
7. 应用重启后恢复中间态任务
8. 回滚到历史 `publish_version`
9. 审计链路完整性检查

每项演练都应记录：

- 预期结果
- 实际结果
- 关键 trace_id / request_id
- 关键 release_task_id
- 是否需要人工介入

---

## 14. 验收标准

本 runbook 对应能力上线后，应满足：

1. 发布失败可按分类定位到 S3 / Airflow / 配置 / 代码 / 审计问题。
2. `parse_failed`、`sync_failed`、`failed` 的处理路径明确。
3. 支持通过历史版本进行规范化回滚。
4. 应用重启后可恢复中间态任务。
5. 运维可以基于 DB + S3 + Airflow + 审计四类证据完成排障。

---

## 15. 结论

StarHub DAG 发布体系真正上线后，运维重点不再是“表里有没有一条 hub_dag”，而是同时看四类事实：

1. 数据库里的期望状态与任务状态
2. S3 current / versions 中的配置事实
3. Airflow/MWAA 的解析与 pause 实际状态
4. 入口审计与组件调用审计证据链

只有这四类信息一致，才算发布链路真正健康。
