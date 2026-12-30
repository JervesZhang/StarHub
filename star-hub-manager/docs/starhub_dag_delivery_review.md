# StarHub DAG 交付 review

> 初审历史记录。六项已按用户澄清整改，当前行为和本轮验证见 [整改结果](starhub_dag_review_fixes.md)。第 1 项要求失败 binlog 小时继续阻断日任务；第 2 项窗口问题仅适用于 JDBC 增量。下列缺陷与复现是修复前状态，不能作为当前工作树的结论。

Review 结论：**暂不通过交付验收**。在当前未提交交付中确认 6 个问题，其中 3 个 P1 涉及运行阻断或数据窗口/发布证据正确性，3 个 P2 涉及回滚、发布确认与错误展示。原实现状态文档中的“研发已全部完成”不能作为 review 通过的依据。

审查基于 `D:/program/personal/StarHub` 当前工作树，涵盖 Manager 发布任务与状态同步、S3 配置/代码制品、Factory 调度、五类运行适配器、恢复协议和前端发布状态。保留用户的未提交改动。本轮只新增 review 报告、复现脚本和证据，没有修改业务实现、提交代码、部署或执行真实 DDL/云端数据写入。

## 1. [P1] 日级 CDC 模式会在非日终运行失败，并阻塞日终执行

定位：[sql.py:115](../../templates/airflow/starhub_runtime/sql.py#L115)、[execution.py:295](../../templates/airflow/starhub_runtime/execution.py#L295)。Manager 的 [jobs.py:52](../app/services/jobs.py#L52) 对 CDC 固定采用 hourly，运行适配器接受 `di/df`，却没有在取得目标租约及远程提交之前跳过非 23 时责任窗口。

触发：登记一个 `di` 或 `df` CDC 数仓目标，在本地 08 时责任窗口执行。即使源证明和元数据已经有效，真实 `RemoteRunner.cdc_ods()` 调用 `warehouse_query()` 仍抛出 `daily warehouse mode requires the complete day-end hour`。控制器已写入 submit intent/submission，远程失败后保留 `running` 目标租约。随后 23 时执行被 `target owned by unfinished execution; recovery required` 拒绝。

影响：交付声明支持的两种日级模式无法从常规 hourly 调度正常推进；重试原始失败 run 仍然遇到相同窗口检查，`release_unsubmitted` 又因已提交而拒绝释放。在现有恢复协议下，目标持续阻塞。

建议：在远程提交前明确日级执行责任，跳过不负责的小时且不占用目标，或使用独立日级调度并显式映射到已完成的 23 时源边界。覆盖非日终到日终的完整控制器流程，而不只测试 SQL 拒绝部分日期。

## 2. [P1] 调度延迟被当成 JDBC 数据窗口边界

定位：[contracts.py:197](../../templates/airflow/starhub_runtime/contracts.py#L197)、[Factory:64](../../templates/airflow/starhub_factory/__init__.py#L64)。Factory 使用 `CronDataIntervalTimetable`；`interval_for()` 将其起止值原样用于 JDBC 查询，同时仅格式化起始日期生成自然小时/日/月分区键。

触发与实际结果（真实 Airflow 3.1.8）：

| 调度 | 分区 | 实际 JDBC 抽取范围（Asia/Singapore） |
| --- | --- | --- |
| hourly，`5 * * * *` | `2026122900` | `2026-12-29 00:05` 至 `01:05` |
| daily，`0 1 * * *` | `20261229` | `2026-12-29 01:00` 至 `2026-12-30 01:00` |
| monthly，`0 1 1 * *` | `202701` | `2027-01-01 01:00` 至 `2027-02-01 01:00` |

影响：这些范围与前端 [windowBounds():152](../../star-hub-front/src/utils/jobs.ts#L152) 展示的自然周期窗口不一致；例如 00 时分区遗漏最初 5 分钟，同时包含下一小时的 5 分钟。调度 `run_at` 的调整还会改变业务窗口语义。分区名称、SQL 预览和实际提取无法保持同一责任范围。

建议：将调度触发时间与业务责任窗口分开建模，按频率和源时区计算一致的自然周期边界；用真实 timetable 的结果验证小时、日、周、月及调度时间修改，不再只断言 interval 长度。

## 3. [P1] 旧执行重试会把最新发布证明指回旧 Delta 提交

定位：[execution.py:352](../../templates/airflow/starhub_runtime/execution.py#L352)。`acquire()` 允许接管已完成目标，控制器复用旧 submission/receipt 后，无条件 CAS 写入 `latest.json`。CAS 只保护并发覆盖，没有验证旧 receipt 是否仍代表当前物理提交。

触发：同一物理目标先完成 08 时执行（Delta 版本 100），再完成 09 时执行（版本 101），随后重试已经成功的 08 时执行。重试没有提交新的 Databricks run，却将 `latest.json` 从 `2026122909` 改为 `2026122908`，其 receipt 仍指向版本 100。

影响：真实目标仍在版本 101，最新证明却指向版本 100。实际 `RemoteRunner.source_history()` 据此抛出 `source Delta contains unverified commits`，阻塞依赖该源的数仓任务；旧运行重试也会被错误报告为当前已发布。

建议：已完成执行的重试应返回其既有结果，避免修改当前目标索引；历史补数需要明确验证其新物理提交及最新证明的更新规则。不能仅比较分区字符串，因为真正的新提交也可能来自历史分区。

## 4. [P2] GitHub 留存制品缺少隐藏文件，历史制品回滚无法通过校验

定位：[starhub-code-release.yml:113](../../.github/workflows/starhub-code-release.yml#L113)、[release_code.py:88](../../templates/airflow/release_code.py#L88)。`actions/upload-artifact@v4` 上传 `bundle/` 时未指定 `include-hidden-files: true`，但回滚下载后 `artifact_files()` 强制读取 `.airflowignore`。

官方 action 定义已通过只读请求核实（来源：`https://raw.githubusercontent.com/actions/upload-artifact/v4/action.yml`）：

```yaml
include-hidden-files:
  description: >
    If true, hidden files will be included in the artifact.
    If false, hidden files will be excluded from the artifact.
  default: 'false'
```

触发：从任一正常留存的 code artifact 执行 rollback。下载制品缺少 `.airflowignore`，环境校验调用 `artifact_files()` 时即出现 `FileNotFoundError`，还未到 S3 指针切换。

建议：显式包含该必需隐藏文件，或使用完整归档制品；验证上传、下载后的制品完整性，而不只验证本地 `build()` 的输出。

## 5. [P2] 发布确认忽略实际 cron，错误调度仍被标记成功并恢复运行

定位：[dag_release.py:64](../app/services/dag_release.py#L64)。发布等待只检查 `is_active` 和 publish-version 标签，不核对已读取的 actual cron。之后 `_set_paused(False)` 清除错误，`aggregate_job()` 将任务标记为 active。

触发：期望 cron 为 `5 * * * *`，Airflow 返回同一发布版本、active 为 true，但实际 `timetable_summary` 为 `55 * * * *`。本地真实 Manager 业务流程（内存 SQLite、外部响应模拟）返回 task `succeeded`、job `active`、`actual_enabled=1`，并请求恢复运行。

影响：同版本下的人工调度漂移或 Factory 调度错误会绕过发布门禁。定期 `dag_status_sync` 之后虽然可以发现 `ScheduleDrift`，但此时发布已宣布成功并允许按错误时间运行，与交付声明的精确 cron 确认不符。

建议：在恢复任何必需 DAG 之前，对实际 cron 等待/验证；不匹配应保留明确的失败状态，不将同步检测当作事后补偿。

## 6. [P2] 前端发布错误摘要读取了后端不存在的字段

定位：[JobReleaseStatus.vue:56](../../star-hub-front/src/components/JobReleaseStatus.vue#L56)、[jobs.py:282](../app/services/jobs.py#L282)。后端 `job_out()` 返回 `last_release_error: {code, message}`；前端组件和 `Job` 类型使用 `release_error_code/release_error_message`，`getJob()` 原样返回响应，没有字段转换。

触发：Job 发布失败并保存错误码/消息。真实 `job_out()` 产生 `last_release_error`，响应中没有组件检查的两个字段，导致条件为 false，发布卡片不展示该错误摘要。历史任务表可能仍展示 task 错误，不能替代 Job 摘要；状态同步错误也未必来自发布 task。

建议：统一 API 类型与组件字段，增加实际 Job 响应驱动的错误展示覆盖。

## 验证及证据边界

- 本轮重跑运行包/恢复/代码制品现有测试：**71 passed**。
- 本轮重跑 Manager 发布/统一审计测试：**21 passed**。Windows 沙箱下本地 TestClient 初始化未完成；终止该测试进程后，以允许本地事件循环套接字的权限运行同一组模拟组件测试，全部通过。
- [复现脚本](starhub_dag_delivery_review_repro.py) 的所有断言通过；这里“通过”表示成功复现缺陷，**不表示实现正确**。
- [结构化证据](starhub_dag_delivery_review_evidence.json) 包含六个问题的实际结果；日级模式同时覆盖 `di`、`df`，调度窗口使用真实 Airflow 3.1.8 timetable；其余外部服务使用内存存储、模拟 Jobs/KMS/元数据。
- 本轮没有重复此前 Spark、前端构建和 Manager 全量测试，业务代码也没有改动。原验证记录中的成功数仍是原记录，不能用来否定本轮发现。
- 真实 MySQL 多 worker、MWAA 同步、Databricks/UC/Delta 提交、JDBC/生产数据和远端 GitHub upload/download 尚未验收。回滚缺陷由官方 action 默认值及缺失文件的本地校验复现确认，没有宣称实际运行了远端 workflow。

从仓库根目录运行：

```powershell
& star-hub-manager/.venv/Scripts/python.exe star-hub-manager/docs/starhub_dag_delivery_review_repro.py --airflow-dependency-dir .cdc-airflow-review-runtime --output star-hub-manager/docs/starhub_dag_delivery_review_evidence.json
```

修复以上问题、补齐对应流程回归，并完成原部署手册中的真实依赖验收后，应再次进行交付 review。
