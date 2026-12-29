# StarHub DAG 交付 review 整改结果

> 前轮整改记录。第二轮复审发现的 5 项剩余问题现已完成修复及本地回归，见 [最新整改交付](starhub_dag_round2_fixes.md)。以下保留前轮六项行为与当时测试统计；当前结果以最新整改交付为准，真实环境尚未验收。

按用户对第 1、2 项的业务澄清及第 3–6 项修复要求，六项本地整改已完成。以下结果基于当前工作树，不代表已部署或真实依赖验收通过；没有提交代码、执行真实 DDL、S3 发布或 Databricks run。

## 六项处理

| 项目 | 最终行为 | 回归验证 |
| --- | --- | --- |
| CDC `di/df ods_load` | Manager 为这两类 DAG 登记每日调度（默认 `00:05`，沿用 binlog 的分钟延迟）；Schema、Binlog 及其他 CDC 模式维持小时调度。日责任为自然日 00–23 时的全部 24 个 binlog 窗口。每个小时都需已发布的 `cdc_binlog_load` 请求绑定、成功业务证明和有效签名，空小时也必须有证明；任一小时失败、缺失、证明无效或源执行未完成都阻断日任务。远程运行前和 Databricks handler 内均检查依赖。 | `di/df` 的 00、07、23 时缺失；24 个空小时全部成功；失败质量、错误模板、源重试未完成；补齐缺失后重试成功；远程查询固定使用 23 时源边界和日目标分区。 |
| JDBC 窗口 | 仅 `load_mode=incr` 应用增量时间窗口。表模式按增量列限制 `[start,end)`，SQL 模式要求双窗口宏；按业务频率计算自然小时、日、周、月窗口，再转换到源会话时区。`run_at` 为触发延迟。全量模式不自动添加时间谓词，显式用户过滤仍保留。 | 四个周期的表/SQL 增量查询；两种全量查询跨不同 interval 保持相同 SQL；真实 Airflow timetable 的偏移验证。 |
| 旧执行重试 | 已完成执行先验证持久完成记录、原 request/submission、签名 receipt 和 artifact，直接返回 `historical=true` 的历史结果；不占用新目标租约、不提交新 run、不改写分区或 latest 索引。旧版无完成记录时可验证已有精确分区索引后返回历史结果。缺少可信完成证据则报 `HistoricalExecutionUnconfirmed`，明确提示 latest 未修改且需要恢复，禁止猜测重建。 | 08 时完成、09 时完成后重试 08 时，latest 与新租约均不变化；新执行仍运行时也不夺取租约；旧版兼容；无法验证时异常且零写入。 |
| 回滚制品 | 上传 code bundle 显式 `include-hidden-files: true`，保留必需 `.airflowignore`。 | 工作流文件选择规则与完整 bundle 复制/下载后 `artifact_files()` 校验。远端 GitHub artifact 上传/下载尚未执行。 |
| 发布确认 | 所有发布、停用后的配置确认及 detached DAG reconcile 都验证准确版本、active 和实际 cron；正确版本但错误/缺失 cron 报 `DagScheduleMismatch`，包含 expected/observed，阻断恢复运行并进入可重试错误状态。只有全部必需 DAG 都确认后才恢复。 | 错误 cron、缺失 cron 阻断；实际 API 两种 cron 字段与空白规范化；原有多 DAG 版本门禁。 |
| 前端错误摘要 | Job API 类型、发布状态卡片和任务列表统一读取 `last_release_error.code/message`。 | 实际 API 形状驱动的错误摘要测试，代码或消息单独出现、空错误；Vue 类型检查及生产构建。 |

非日终的 binlog 小时失败应阻断日终，这条规则保留；修正的是原先把日级 ODS 作为每小时任务运行的实现。日依赖未满足时不会取得日目标租约，但失败 binlog 自身仍遵守原有保留所有权并修复原 run 的协议。只有全部责任小时已验证成功才能继续日任务。

已受损、缺失或无法验证的历史证明不自动恢复为“最新”。本次修复防止已完成旧 run 重试再次造成指针回退；无法确认历史完成时给出明确异常。若真实环境已有损坏，需要按物理 Delta 状态及签名证据审查恢复，不能按日期大小猜测最新提交。

## 本轮实际验证

| 检查 | 结果 |
| --- | --- |
| Manager 全量 | 644 passed、6 skipped、956 subtests passed；跳过真实 MySQL 验收。 |
| Runtime、恢复、代码发布 | 102 passed；比初审的 71 项新增 31 个流程回归。 |
| 前端 | 21 个 Node 测试通过；Vue/TypeScript 和 Vite build 通过。 |
| 真实 Airflow 3.1.8 | 五类模板的 11 个配置变体导入、序列化、调度/业务区间、Provider 端点通过；parse 网络请求为 0。见 [Airflow 证据](starhub_dag_review_fixes_airflow.json)。 |
| 真实 Spark 3.5.3 | 六种数仓模式及生命周期、类型投影共 9 案通过。见 [Spark 证据](starhub_dag_review_fixes_spark.json)。仅 SQL 内容验收，不代表实际 Delta/UC 写入。 |
| 编译、契约、YAML、空白 | 本地 bundle 编译与同源契约、工作流 YAML/嵌入 Python、git diff --check 通过。 |

回归入口：[运行面流程测试](../../templates/airflow/tests/test_delivery_fixes.py)、[Manager 发布测试](../tests/test_dag_release.py)、[前端状态测试](../../star-hub-front/tests/release.test.mjs)。原始 [初审报告](starhub_dag_delivery_review.md) 及 [旧缺陷复现证据](starhub_dag_delivery_review_evidence.json) 作为历史记录保留；当前判断以上述修复和回归为准。

真实 MySQL 并发、MWAA 同步、固定 Databricks/UC/Delta/JDBC 数据写入和远端 CI/回滚演练仍待执行。已有 hourly `di/df` 配置需要通过 Manager 重新发布生成 daily 配置；不得直接改 S3 当前配置绕过发布版本确认。
