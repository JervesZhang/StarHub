# StarHub DAG 研发阶段交付

本阶段交付 Manager 异步 DAG 配置发布、统一审计、五类运行适配器、运行恢复、前端状态与月调度、代码制品发布/回滚和 CI 门禁。研发验收范围为源码实现与本地验证；后续进入真实环境联调与部署验收。

源码通过 `feat/starhub-dag-stage-delivery` 分支的提交与 PR 交付，目标分支为 `oversea`，版本以 PR 的 head commit 为准。交付分支从本地 `29c248e` 创建，保留当前 `oversea` 相对远端已有的 5 个依赖提交。PR 不执行合并或云端部署。

## 已完成行为

- Manager 持久化队列、租约/心跳/重试、共享 DAG 关系、不可变配置版本、S3 条件写和实际 Airflow 版本/cron/暂停状态确认；HTTP 202 表示已受理。
- API、审批与后台统一审计，关联请求、身份、组件元数据和脱敏错误；前端查询实际发布状态、任务失败与审计记录。
- CDC Schema、Binlog、数仓、JDBC 和采集运行适配器，固定 Job/Git 与源目标身份，冻结输入并验证质量、签名 receipt 和业务 artifact。CDC di/df 日任务依赖责任日的 24 小时成功证明；JDBC 增量提取按时间窗口执行，全量提取不受窗口过滤。
- 原 run 恢复、显式未提交释放与完成阶段 CAS；旧执行在完成标记缺失时核验历史证明，无法确认则明确失败，不回退 latest 或接管新租约。损坏 JSON 提供执行标识、证据路径、原因与恢复提示。
- 月调度普通日期为 1–27，支持倒数第 N 天和匹配插件；发布前验证 cron；回滚制品保留隐藏文件并核验插件与完整哈希。

详细范围见 [交付清单](starhub_dag_delivery_checklist.md)，最新修复见 [第三轮整改](starhub_dag_round3_fixes.md)，环境执行步骤见 [部署手册](../../templates/airflow/STARHUB_DEPLOYMENT.md)。

## 验证记录

| 检查 | 结果与范围 |
| --- | --- |
| 运行包、恢复与代码制品 | 156 passed，含第三轮新增 44 项回归；业务组件为内存模拟。 |
| bundle | 语法、发现和 Manager/Factory 同源契约通过。 |
| 真实本地 Airflow 3.1.8 | 14 个 DAG 变体、1,458 次月末检查、14 DAG 独立进程反序列化通过，网络尝试 0。 |
| Manager | 沿用 668 passed、6 skipped、956 subtests passed；跳过项为真实 MySQL 验收。 |
| 前端 | 沿用 23 项 Node 测试、类型检查和生产构建通过记录。 |
| Spark | SQL 未变，沿用 9 案通过记录。 |

[验证快照](starhub_dag_validation_evidence.json) 与各轮 review 证据保留验证发生时的状态、工作树字节 SHA256 和测试边界；其中“未提交/远端 CI 未执行”描述本地验证时的情况。Git 可能规范化跨平台换行，PR 中的提交是源码归档依据，远端 CI 状态以 GitHub 实际检查为准。

## 后续环境验收

真实 MySQL 初始化与并发验收、审核部署 manifest/固定 Job/权限和网络、MWAA 匹配插件安装、S3/MWAA 发布、真实 Databricks/UC/Delta/JDBC 数据链路与恢复/回滚演练仍待执行。本次源码提交和 PR 不触发手工代码发布工作流，不代表生产上线或真实业务数据写入已完成。
