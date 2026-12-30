# StarHub DAG 第二轮交付 review

> 历史发现报告：下列 5 项问题现已按用户要求完成修复和本地回归，见 [第二轮整改交付](starhub_dag_round2_fixes.md)。下文保留整改前定位、复现及验收结论；真实环境尚未部署或验收。

日期：2026-12-29。整改前结论：**暂不通过交付验收**。当次 review 确认 5 个剩余问题（2 个 P1、3 个 P2），覆盖前轮整改后的边界。以下测试与复现属于整改前历史记录。

本轮检查当前工作树的六项整改及相关控制器、源窗口、恢复、发布和观测链路。只新增复现脚本、证据及同步交付文档；没有修改生产代码、提交、部署、执行真实 DDL 或调用云端业务服务。

## 1. [P1] 重叠的旧执行重试仍可回退 latest

定位：[execution.py:230](../../templates/airflow/starhub_runtime/execution.py#L230)、[execution.py:416](../../templates/airflow/starhub_runtime/execution.py#L416)、[execution.py:430](../../templates/airflow/starhub_runtime/execution.py#L430)。`completed_execution()` 只在入口拦截已完成执行，`acquire()` 允许同一 owner 的运行者复用租约；最终索引写入前没有取得独占的完成阶段所有权。

确定性复现顺序：A 处理 08 时，已验证 receipt 并取得 running 租约的 ETag，在写 latest 前停顿；B 是同一 08 时执行的重叠重试，复用原 run 并完成；C 随后完成 09 时、提交 101。A 恢复后读取 C 的 latest ETag，把 latest 写回 08 时、提交 100，最后更新租约才因旧 ETag 报 `PreconditionFailed`。

实际结果：09 时已成功，completed 租约属于 09 时，latest 却指向 08 时。没有为旧执行再提交远程 run，但其过期控制器仍破坏最新证明。普通顺序重试的回归不覆盖此顺序；`max_active_runs=1` 也不能隔离同一执行的残留处理器与重试处理器。

建议：用条件写串行占有最终发布阶段，在写分区/latest 前隔离过期处理器，并在索引完成前保留该阶段所有权。增加同 owner 重叠重试及新执行插入的交错回归；单纯在最后 CAS 租约已太晚。

## 2. [P1] 月级 JDBC 增量接受 29–31 日调度，可能永久遗漏责任月份

定位：[dag_config_renderer.py:72](../app/services/dag_config_renderer.py#L72)、[contracts.py:219](../../templates/airflow/starhub_runtime/contracts.py#L219)。Manager 接受月调度日期 1–31；窗口归一化只取 Airflow interval 起始所在月份，再向后一个月，忽略 interval 实际跨越多个自然月的情况。

真实 Airflow 3.1.8、Asia/Singapore、`0 1 31 * *` 的结果：

| Airflow 调度区间（本地时间） | 实际增量责任区间 | 遗漏 |
| --- | --- | --- |
| 2026-01-31 01:00 → 2026-03-31 01:00 | 2026-01-01 → 2026-02-01 | 二月 |
| 2026-03-31 01:00 → 2026-05-31 01:00 | 2026-03-01 → 2026-04-01 | 四月 |
| 2026-05-31 01:00 → 2026-07-31 01:00 | 2026-05-01 → 2026-06-01 | 六月 |

31 日 cron 没有在短月份触发，归一化后也不补齐这些月份；29、30 日同样涉及二月。全量 JDBC 不受自动时间谓词影响，本问题限于增量模式。前轮真实 Airflow 验证的月级 cron 为每月 1 日，未覆盖短月。

建议：明确拒绝可能跳月的增量月调度，或使用每月必触发并映射责任月份的 timetable/补齐机制；覆盖大小月、二月及闰年，保证连续自然月没有缺口。

## 3. [P2] 运行中的 DAG 在 cron 校验失败后仍继续运行

定位：[dag_release.py:191](../app/services/dag_release.py#L191)、[dag_release.py:194](../app/services/dag_release.py#L194)、[dag_release.py:77](../app/services/dag_release.py#L77)。发布把 enabled 配置上传后确认 cron，但既没有先暂停运行中的 DAG，也没有在 mismatch 分支暂停错误 DAG。

复现：从已启用、未暂停的 DAG 执行调度更新。期望 `5 * * * *`，Airflow 返回新版本及实际 `55 * * * *`。任务正确报 `DagScheduleMismatch` 并进入 `retry_wait`，但上传配置仍 `enabled=true`、没有任何 pause 调用、Airflow 仍 `is_paused=false`，Job 的 `actual_enabled` 仍为 1。

这避免了错误地宣布发布成功，却没有阻止既有 DAG 按错误调度继续运行。前轮 mismatch 测试的 Airflow 响应固定为已暂停，只验证了没有发出 resume。

建议：对运行中的更新建立协调的暂停/确认/恢复流程，或在确认失败时显式暂停不匹配的 DAG，同时保留用户期望状态及共享引用语义。增加已启用任务更新失败的流程验证。

## 4. [P2] 历史证据损坏或制品缺失时仍没有明确恢复异常

定位：[execution.py:343](../../templates/airflow/starhub_runtime/execution.py#L343)、[execution.py:350](../../templates/airflow/starhub_runtime/execution.py#L350)、[execution.py:278](../../templates/airflow/starhub_runtime/execution.py#L278)。部分检查使用 `HistoricalExecutionUnconfirmed`，但证据字段直接索引及底层 artifact 读取异常没有转成同一明确诊断。

两个已复现场景：completed 记录缺 `receipt_key` 时仅报 `KeyError: 'receipt_key'`；历史 `publication.json` 已缺失时仅报 `StorageError: NoSuchKey`。两者均保持零写入，latest 安全，但异常没有说明无法确认哪个历史执行、哪份证据或需要恢复。

建议：完整验证历史证据结构，对缺失/损坏/无效证据提供包含 base、证据键、latest 未修改和恢复要求的明确异常，并保留底层原因。覆盖缺制品、缺字段、无效签名和摘要不一致。

## 5. [P2] 发布与状态同步使用不同的 cron 比较规则

定位：[dag_release.py:75](../app/services/dag_release.py#L75)、[dag_status_sync.py:37](../app/services/dag_status_sync.py#L37)。发布确认规范化空白，状态同步直接比较原始字符串。

复现：实际 cron `5  * * * *` 与期望 `5 * * * *` 语义相同，发布任务 `succeeded`、Job `active`；随后对完全相同的 Airflow 响应调用 `sync_job()`，立刻被标成 `ScheduleDrift`、Job `sync_failed`。前轮新增测试明确要求发布接受这种空白，因此同步行为与已接受的契约不一致。

建议：共享 cron 提取和规范化比较函数，覆盖“发布成功 → 相同实际响应同步仍成功”的跨流程回归。

## 验证与证据

- [本轮复现脚本](starhub_dag_delivery_review_round2_repro.py) 的 5 项缺陷断言均通过；**通过表示成功复现缺陷**。S3、Jobs、KMS、Airflow API 为内存/模拟组件；Manager 使用 SQLite 内存库；月调度使用真实 Airflow 3.1.8。网络尝试为 0。
- [结构化复现证据](starhub_dag_delivery_review_round2_evidence.json) 记录实际结果与源文件 SHA256。
- 本轮重跑运行包/恢复/代码制品：**102 passed**；Manager 发布测试：**19 passed**；前端 Node 测试：**21 passed**。
- 前端使用 package.json 中的同一 Node 测试命令直接执行；pnpm 在沙箱中读取 AppData 被权限限制。Node 命令成功，无需扩大权限。
- 前轮 Manager 全量 644 项、类型检查/构建、Airflow 11 个变体和 Spark 9 案的记录保留；本轮没有重复这些完整检查。CDC 24 小时门禁、隐藏回滚制品和前端字段修复本轮未发现新的问题。

从仓库根目录复现：

```powershell
& star-hub-manager/.venv/Scripts/python.exe star-hub-manager/docs/starhub_dag_delivery_review_round2_repro.py --airflow-dependency-dir .cdc-airflow-review-runtime --output star-hub-manager/docs/starhub_dag_delivery_review_round2_evidence.json
```

当次 review 时上述 5 项问题尚未修复；现已完成本地整改及对应回归。真实 MySQL、MWAA、Databricks/UC/Delta/JDBC 和远端 CI/回滚仍待环境验收。当前验证入口见 [第二轮整改交付](starhub_dag_round2_fixes.md)；原复现脚本用于复现旧缺陷，不用于当前代码验收。
