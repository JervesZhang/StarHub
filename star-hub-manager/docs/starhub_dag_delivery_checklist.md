# StarHub DAG 研发交付与会话同步清单

**状态：第三轮两项问题已修复并通过本地验证。** 研发代码统一在 `D:/program/personal/StarHub`；现有未提交改动保留，本轮未 commit、部署或执行真实数据写入。当前结果见 [第三轮整改交付](starhub_dag_round3_fixes.md)；原 [review](starhub_dag_delivery_review_round3.md) 及 [复现证据](starhub_dag_delivery_review_round3_evidence.json) 保留为历史记录。第二轮 [整改交付](starhub_dag_round2_fixes.md) 保留实现与通过记录。

前轮六项本地整改与测试记录见 [整改结果](starhub_dag_review_fixes.md)。第二轮并发完成、短月增量、发布前 cron 门禁、历史异常及观测规则的实现与统计保留；第三轮补齐完成标记缺失时的历史识别、获取租约前的 ETag 保护和原始 JSON 损坏的明确恢复诊断。

## 会话同步

| 会话 | 本次核对结果 |
| --- | --- |
| `01a2bf76-dffa-71f3-8628-aacdbee8c3be`，原设计 `01a2bf3b-7031-7682-86c5-ef395bd0f52f` | 已确认异步发布、关系模型一次拆分、CDC/JDBC/API 与统一审计同期交付、starhub/dags/ 前缀、代码由 CI/CD 发布、Manager 只发布 JSON、parse 只读本地 JSON。已对照原独立工作树；原模型字段均保留，七份设计文档主体保留并标注最终实现入口。 |
| `01a2bf82-1ff0-76d0-b9ba-8f483890162b` | 模型、异步任务骨架、业务入口与查询已纳入当前实现。 |
| `01a2bfc4-a508-7e10-92fd-739da97adfe7` | 持久化队列/租约/重试、S3 条件写、精确版本确认、共享关系、状态同步、审计基础与 JSON Factory 已保留。 |
| 当前续接 | 补齐实际组件审计元数据与后台身份恢复、五类运行适配器/Notebook、运行证据/恢复、代码制品发布/回滚、真实 Airflow/Spark 验证、前端状态与审计查询、完整 CI 门禁和文档。 |

## 研发范围验收

| 范围 | 最终交付与验证 |
| --- | --- |
| 模型与 DDL | hub_job_dag 为权威；统一使用 [mysql_schema.sql](../sql/mysql_schema.sql) 初始化。未执行真实 DDL。 |
| Manager 控制面 | 202 受理、持久化任务、所有权/独立心跳、退避重试、版本预留、不可变 S3 版本/current CAS、精确版本/active/cron/pause 确认、共享停用和定期同步；全量回归通过。 |
| 统一审计 | 入口、审批、后台 trace/request/身份关联，任务持久化 audit context；SDK 请求编号/重试、组件身份、资源、SQL 摘要、脱敏错误和独立事务；RBAC 查询与前端入口。 |
| 五类运行面 | CDC Schema/MySQL、Binlog/Delta、数仓六模式、JDBC 和 API；冻结输入、固定 Workspace/Metastore/Job/Git、登记 Schema、源会话增量窗口、字段映射、真实提交/质量、KMS receipt/artifact 和签名小时索引。 |
| 失败与恢复 | 稳定提交 token、持久化 request/intent/submission、目标条件租约、JDBC/source Delta snapshot；远程失败/歧义保留所有权；原 run repair 与无提交 CAS 释放；故障与竞态测试通过。 |
| 前端 | 区分期望/发布/实际状态、正确显示已受理、活动任务轮询终态停止、任务/发布历史/错误和 trace 审计链接、实际配置版本；Node 测试、类型检查和生产构建通过。 |
| 代码发布/回滚 | 明确文件允许列表和哈希、版本命名空间、稳定 bootstrap、完整不可变制品、最后指针 CAS；默认 review、显式 execute、固定 Job/Workspace/Metastore 预检；不写/删除 Manager configs。中断上传、冲突、重试、回滚与篡改测试通过。 |
| CI/CD | Manager/runtime、真实 Linux Airflow/Spark、锁定前端依赖和测试构建；代码 release 工作流包含独立 Python 环境、审核 manifest/精确键清单、环境审批、OIDC、历史制品与回滚。YAML 和嵌入 Python 本地校验通过；未运行远端 CI。 |
| 文档 | 七份原设计、实现状态、README、Factory、部署 manifest/Job/权限/恢复/回滚手册与此清单已同步最终状态。 |

## 已有验证记录

第三轮整改后重新执行运行包 156 项、bundle 与真实 Airflow；Manager、前端与 Spark 沿用未改模块的已有记录。当前结果见 [第三轮整改](starhub_dag_round3_fixes.md)，整改前发现和证据保留在 [第三轮 review](starhub_dag_delivery_review_round3.md)。

| 检查 | 实际结果 | 范围 |
| --- | --- | --- |
| Manager 全量 pytest | **668 passed、6 skipped、956 subtests passed** | 外部组件模拟；6 项真实 MySQL 验收因未配置跳过；含发布前 cron、月末日期校验回归。 |
| 运行包/恢复/代码发布 pytest | **156 passed** | 含本轮新增 44 项历史标记缺失、JSON 损坏、租约获取竞态及原 run 恢复；保留此前流程与完整回滚/插件制品回归。 |
| 前端 Node 测试 | **23 passed** | 含已受理/实际状态、轮询终态、真实 API 错误摘要及月调度。 |
| Vue/TypeScript + Vite | **通过** | 本地依赖下类型检查和生产构建。 |
| 当前 Airflow 3.3.1 | 以本次 CI 的 airflow.json 和 Worker 预检为准 | [版本、校验和环境验收](../../templates/airflow/STARHUB_DEPLOYMENT.md) |
| 历史 Airflow 3.1.8 | **5 类模板、14 个变体、1,458 次月末边界通过，网络请求 0** | 真实 DagBag、序列化、14 DAG 独立进程反序列化、CDC 日责任与 JDBC 四周期、倒数月调度和安装的 Databricks Provider 端点；Windows 本地成功，Linux CI 为平台基线。 |
| 实际 Spark 3.5.3 | **前轮 9 案通过** | 本轮 SQL 未变，未重跑；六数仓模式、生命周期/NULL/缺失/删除重建和 CDC 类型投影；read_files 输入以同类型内存关系替换。 |
| 编译/契约/工作流/空白 | **通过** | Manager、Factory、runtime、Notebook、工具、同源契约、YAML/嵌入 Python、git diff --check。 |

可审查快照见 [validation evidence](starhub_dag_validation_evidence.json)。命令与详细边界见 [实现状态](starhub_dag_implementation_status.md)、[Factory](../../templates/airflow/STARHUB_FACTORY.md) 和 [部署手册](../../templates/airflow/STARHUB_DEPLOYMENT.md)。

## 真实环境后续事项

本轮两项本地问题及回归已完成。真实环境仍待提供/执行：数据库初始化、审核 manifest、固定 Job/Git/Secrets/Compute/JDBC driver、AWS/UC/MySQL 权限与网络、供应商 BOM、实际 CI 运行、S3/MWAA 部署及匹配月末插件安装，以及五类真实数据提交、重试、共享停用和恢复/回滚演练。`plugins.zip` 按版本上传，需通过 MWAA 插件机制配置，代码发布工具不自动更新环境。上述事项尚未执行，不能据本地结果宣称已生产上线。

海外 CDC `templates/databricks/overseas_cdc/cloud_runtime.py` 未修改，继续 UNWIRED。跨组件事务、审计 best effort、暂停不取消在途 DagRun 等运行边界见实现状态；不通过修改状态或移除门禁制造成功。
