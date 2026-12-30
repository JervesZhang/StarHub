# StarHub Manager DAG 发布实现状态

原会话及后续中断会话的研发代码已统一维护在 `D:/program/personal/StarHub`。第三轮 review 的两项问题（1 个 P1、1 个 P2）已修复并通过本地验证，见 [最新整改交付](starhub_dag_round3_fixes.md)。第二轮 5 项实现及其通过记录见 [整改交付](starhub_dag_round2_fixes.md)。范围和会话来源见 [交付清单](starhub_dag_delivery_checklist.md)。代码尚未提交或部署，真实环境验收尚未执行。

前轮六项整改及其测试记录见 [整改结果](starhub_dag_review_fixes.md)。第二轮已补齐完成阶段 CAS 与旧重试保护、月调度 1–27/倒数第 N 天校验、发布前 cron 校验与暂停门禁、明确历史异常和统一 cron 观测规则；原 [review](starhub_dag_delivery_review_round2.md) 保留为历史发现记录。

## 已有实现

- 模型一次拆分：hub_job_dag 为关系权威；共享 DAG 只有无启用引用时暂停。表结构和种子数据由 [mysql_schema.sql](../sql/mysql_schema.sql) 统一初始化。
- Manager 异步发布：HTTP 202 受理、持久化任务、行锁领取、退避重试、独立心跳、租约和所有权核验、MySQL advisory lock 串行共享发布。版本先持久化预留，S3 不可变历史与 current ETag 条件写，精确 Airflow publish-version/active/cron/pause 确认。CDC 表变更、湖仓目标、调度与失败重跑进入同一发布链；定期观测漂移。
- 统一审计：API、审批与后台身份/trace/request 继承和独立事务；Airflow、Databricks、S3/STS、Kafka Connect、JDBC 实际请求元数据、身份、外部编号、SDK 重试、SQL 摘要和脱敏错误。发布任务持久化 audit context，重启后可关联原入口。审计写失败记录日志，不替换业务响应。
- 前端：正确消费 ReleaseAccepted，区分期望、发布与实际状态；发布提示不再表示已经生效。任务详情查询与活动任务轮询、发布历史、实际配置版本、失败原因和关联审计；统一审计提供 API/组件查询，保留业务审计及审批受理处理。
- 本地 JSON Factory：五类 DAG、初始暂停、不可变 JSON、不在 parse 阶段访问网络。操作器真实序列化保留 config/runtime_module；禁用配置拒绝执行。
- 五类内置运行适配器：CDC Schema/MySQL 元数据、Binlog/Delta、数仓 cur/chain/hi/di/hf/df、JDBC 持久化提取和 API 冻结 Parquet。JDBC 表/SQL 模式落实源时区增量窗口、字段映射和 DB-API 输出类型到登记类型的转换。复用原有纯 CDC helpers；不启用海外 cloud_runtime 候选。固定 Workspace/Metastore/Job/Git/物理命名空间和登记 Schema，严格输入、目标所有权、稳定 token、业务提交、质量、KMS 签名及 artifact 验证。
- 运行恢复：原始 request、inputs、intent、submission、Delta snapshot 和签名 receipt 可持久恢复；提交歧义或失败保留目标所有权。显式 repair 读取真实 repair history，只修复原 failed run；仅证明尚未提交时 CAS 释放，竞态不能错误释放。
- 代码发布：显式文件允许列表、逐文件哈希、版本命名空间、稳定 bootstrap、本地 manifest 校验、完整不可变制品和最后 CAS 指针切换。review 默认无云端调用，publish/rollback 明确执行；代码不写/删除 Manager configs。代码工作流含环境审批、OIDC、固定 Job 预检、历史制品恢复和全量门禁。

## 验证结果

第三轮两项整改后，运行包全量 156 项、bundle 及真实 Airflow 重新验证通过。未改 Manager、前端与 SQL，沿用其已有验证记录；原第三轮缺陷发现见 [历史 review](starhub_dag_delivery_review_round3.md)，当前结果见 [最新整改交付](starhub_dag_round3_fixes.md)。

- Manager：668 passed、6 skipped、956 subtests passed；6 项跳过为真实 MySQL 验收。
- 运行包、故障恢复、代码发布：156 项测试通过，含本轮新增 44 项历史标记缺失、JSON 损坏、租约获取竞态及恢复回归，外部组件使用模拟。
- 前端：23 项 Node 测试通过，Vue/TypeScript 类型检查与 Vite 生产构建分别通过。
- 真实 Airflow 3.1.8：五类模板的 14 个配置变体（含 CDC 日模式、JDBC 四种增量周期和倒数月调度）DagBag 导入、初始暂停、调度/业务区间、序列化/反序列化及安装的 Databricks Provider 端点调用通过；1,458 次连续月末边界检查及 14 DAG 独立进程插件反序列化通过，网络请求为零。Windows 本地验证通过，Linux CI 为平台基线。
- 真实 Spark 3.5.3：沿用前轮六类数仓 SQL、NULL/缺失/删除重建、生命周期失败和类型投影共 9 案通过证据；本轮未改 SQL，未重跑。仅用同类型内存关系替换 Databricks read_files 输入；不代表真实 Delta/UC 写入验收。
- Manager、Factory、运行包与 Notebook 编译、同源契约、workflow YAML 解析和 diff 空白检查通过。

可重复命令与环境配置见 [部署手册](../../templates/airflow/STARHUB_DEPLOYMENT.md)。GitHub workflow 已完成定义；本次未向远端提交或运行，不能把本地证据写成远端 CI 结果。

## 本地整改结果

第二轮 5 项整改与对应回归保留，完整结果见 [整改交付](starhub_dag_round2_fixes.md)。第三轮两项问题已修复：两个完成标记缺失时，验证原分区证明并只读返回历史结果；证明不足且已失去原未完成租约时明确失败。历史探测前保存租约 ETag，获取时不刷新为较新所有者；JSON/编码/结构损坏明确报执行 base、证据路径、原因和恢复要求，保留基础设施异常类型。完整回归见 [第三轮整改](starhub_dag_round3_fixes.md)。月末调度需要安装与代码版本匹配的 Airflow 插件，版本化 `plugins.zip` 已纳入制品；代码上传不会自动配置 MWAA 环境插件。

## 实际环境待执行

这些是上线和真实依赖验收，不是尚未编写的研发模块：

1. 使用初始化脚本创建空库；在真实 MySQL 验证并发、独立心跳与审计连接容量。
2. 提供审核后的部署 manifest、固定 Databricks Jobs/Git/Secrets/Compute/JDBC driver、AWS/UC/MySQL 权限及网络；实际 MWAA/Databricks BOM 按供应商确认。
3. 在测试环境执行代码发布，启用倒数月调度前安装匹配的 `starhub/dags/_code/<namespace>/plugins.zip`；再执行 Manager 业务配置发布，验证真实同步、解析版本与暂停确认，以及五类真实数据提交/签名/重试/共享停用/恢复/代码回滚。回滚时核对插件匹配。
4. 实际运行 GitHub 门禁和保留证据后，再按环境流程上线。

本轮未执行真实 DDL、S3 代码/配置发布、Databricks run 或生产数据写入。

## 运行边界

DB/S3/Airflow/Connect 不构成跨组件原子事务；阶段性副作用通过版本、持久化请求、重试和实际观测恢复。SQLite 单测不证明 MySQL 多 worker 并发。暂停 DAG 不取消在途 DagRun。审计为 best effort，没有无损队列、自动保留期清理或外部归档。代码回滚不回滚业务数据、数据库或 Job settings；旧 Job 仍须通过身份预检。当前全局串行优先正确性，吞吐需真实并发测试后评估。
