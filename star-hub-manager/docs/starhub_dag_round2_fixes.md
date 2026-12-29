# StarHub DAG 第二轮 review 整改交付

> 第三轮 review 的 2 项剩余边界问题现已修复，运行包全量 156 项及真实 Airflow 回归通过，见 [最新整改交付](starhub_dag_round3_fixes.md)。下文保留第二轮修复实现及其通过记录。

日期：2026-12-29。用户确认的五项研发整改已完成并通过本地回归。原 [第二轮 review](starhub_dag_delivery_review_round2.md) 和 [缺陷复现证据](starhub_dag_delivery_review_round2_evidence.json) 保留为整改前记录。当前代码未提交或部署；真实环境验收仍按 [交付清单](starhub_dag_delivery_checklist.md) 执行。

## 五项整改

| 项目 | 完成行为 | 验证 |
| --- | --- | --- |
| 1. 重叠旧执行回退 latest | 完成阶段使用租约 CAS、独占 finalizer 和持久化 `finalizing` 状态。进入该阶段前保存分区索引与 latest 的原始 ETag；重试沿用原期望值，不能读取新执行的 ETag 覆盖新发布。完成阶段中断可复用原 run 恢复；已完成旧执行直接返回已验证历史结果。 | 两种交错：完成阶段领取前、latest 写入前；08 时重试与 09 时完成交错后 latest 仍指向 09 时。另测中断后原 run 恢复且不重复提交。 |
| 2. 月调度与倒数日期 | 新建及更新普通月调度仅接受 1–27 日；增加 `month_day_mode=from_end`，倒数第 N 天的 N 为 1–27，倒数第 1 天为月末。创建和详情共用选择组件。自定义 Airflow timetable 每月生成真实月末边界，处理大小月、二月与闰年。 | Manager 的合法/非法配置、持久化更新、前端 payload 回归；真实 Airflow 14 个配置变体、1,458 次连续月份边界检查、独立进程反序列化。 |
| 3. 发布前 cron 校验 | 先校验所请求 schedule 及全部渲染配置，再查询 Airflow 或上传 S3/预留版本；现有 DAG 实际 cron 对照原已发布配置，允许合法调度变更。现有运行 DAG 错误 cron 时暂停并明确报错，零上传且不预留新版本；合法更新先暂停，全部版本和 cron 确认后才恢复。 | 无效新 cron 在 Airflow/S3 调用前失败；运行中的错误 cron 被暂停；合法旧→新调度完成暂停/上传/确认/恢复。 |
| 4. 历史证据异常 | 缺字段、缺制品、无效签名、摘要不符统一给出 `HistoricalExecutionUnconfirmed`、执行 base、底层原因、`latest unchanged` 和 `recovery required`。缺制品包含具体 S3 URI，保留异常链；初始探测的基础设施错误保留原异常类型。 | 四类损坏历史证据均明确失败且零写入；两类全新执行探测失败不会误标为历史损坏。 |
| 5. cron 观测一致 | 发布与状态同步共用 cron 提取及规范化规则，统一处理空白和大小写；实际 cron 不再因表示差异产生虚假漂移。 | 同一双空格 Airflow 响应先发布成功，再同步仍为 active。 |

历史普通月调度 28–31 日只在读取已发布配置时兼容，以便核对旧实际 cron 并发布修正后的 1–27 日配置。该兼容不会放宽新建、渲染、上传或 Factory 的校验，也不允许倒数日期超过 27。已有错误日期应通过 Manager 更新并重新发布。

前轮的 CDC 日任务依赖全部 24 个小时成功、JDBC 仅增量使用时间窗口、完整 `.airflowignore` 回滚制品及前端 `last_release_error.code/message` 修复继续保留，见 [前轮整改](starhub_dag_review_fixes.md)。

## 月调度配置与插件

普通每月第 27 日 01:00：

```json
{"frequency":"monthly","run_at":"27 01:00","month_day_mode":"day","cron":"0 1 27 * *"}
```

倒数第 2 天 02:30：

```json
{"frequency":"monthly","run_at":"2 02:30","month_day_mode":"from_end","cron":"30 2 L-1 * *"}
```

业务 API 发送 frequency/run_at/month_day_mode，cron 由 Manager 生成。`L` 与 `L-N` 是自定义 timetable 的观测表达式；普通 croniter 不支持 `L-N`，因此不能仅把该字符串交给标准 cron timetable。

代码制品包含经过源文件哈希校验的 `starhub_monthly_timetable.py` 和确定性 `plugins.zip`。插件上传键是不可变的 `starhub/dags/_code/<namespace>/plugins.zip`。**启用倒数月调度前，需通过 MWAA 插件机制安装匹配版本的 plugins.zip，并确认 Scheduler、API Server、worker 使用相同插件。** 现有代码发布工具上传插件制品，不自动更新 MWAA 环境的插件配置；Factory 会拒绝与当前代码版本不同的插件。代码回滚涉及此功能时同样核对并安装匹配插件；旧版本不支持倒数调度时，应先经 Manager 改回普通日期。

本地验证使用真实 Airflow 安装的插件目录；额外新进程在没有 DAG 源代码导入上下文的情况下，成功反序列化全部 14 个 DAG，插件来自安装目录，网络请求为零。该结果不代表 MWAA 已安装插件。

## 最终回归

| 检查 | 实际结果 |
| --- | --- |
| Manager 全量 | **668 passed、6 skipped、956 subtests passed**；6 项跳过为真实 MySQL 验收。 |
| 运行包、恢复、代码发布 | **112 passed**；外部业务服务模拟。 |
| 前端 Node | **23 passed**。 |
| Vue/TypeScript、Vite | 分别执行，均退出 0。 |
| 真实 Airflow 3.1.8 | **14 DAG 变体、1,458 次月末边界检查通过**；14 DAG 独立进程反序列化通过；两进程网络尝试均为 0。 |
| bundle 编译/同源契约 | 通过。 |
| Manager 编译、workflow YAML/内嵌 Python、git diff 空白 | 通过。 |
| Spark 3.5.3 | 沿用前轮 **9 案通过**证据；本轮未改 SQL，未重复执行。 |

回归入口：[Manager](../tests/test_round2_fixes.py)、[运行包](../../templates/airflow/tests/test_round2_fixes.py)、[前端](../../star-hub-front/tests/schedule.test.mjs)、[真实 Airflow](../../templates/airflow/validate_starhub_airflow.py)。结构化快照见 [validation evidence](starhub_dag_validation_evidence.json)，Airflow 结果见 [本轮证据](starhub_dag_round2_fixes_airflow.json)。

从仓库根目录运行：

```powershell
# Manager 命令在 star-hub-manager 目录执行
.venv/Scripts/python.exe -m pytest -q
# 其余 Python 命令在仓库根目录执行
star-hub-manager/.venv/Scripts/python.exe -m pytest -q templates/airflow/tests
star-hub-manager/.venv/Scripts/python.exe templates/airflow/validate_starhub_bundle.py
star-hub-manager/.venv/Scripts/python.exe templates/airflow/validate_starhub_airflow.py --dependency-dir .cdc-airflow-review-runtime --output star-hub-manager/docs/starhub_dag_round2_fixes_airflow.json
# 前端命令在 star-hub-front 目录执行
node --experimental-strip-types --test tests/*.test.mjs
node node_modules/vue-tsc/bin/vue-tsc.js --build
node node_modules/vite/bin/vite.js build
```

本轮没有执行真实 DDL、S3 发布、MWAA 环境更新、Databricks run、生产数据写入或远端 CI。真实 MySQL 并发、供应商 BOM、实际同步/提交/签名/恢复/回滚仍待环境验收；源码及本地回归工作已完成。
