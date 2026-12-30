# StarHub 运行包部署与恢复

本文件描述已实现的 StarHub 运行包。研发验证与真实环境上线是两项独立工作；控制面使用 [mysql_schema.sql](../../star-hub-manager/sql/mysql_schema.sql) 初始化。海外 CDC 的 `cloud_runtime.py` 继续保持 UNWIRED。

## 两条发布链

Manager 审批通过后持久化异步任务。发布前先校验所请求 schedule 与全部渲染配置，核对现有 DAG 实际 cron 与原已发布配置；错误运行 DAG 暂停并明确失败，不上传配置或预留新版本。合法更新先暂停现有运行 DAG，再发布 `configs/<env>/versions/` 与 `current/` JSON；全部精确版本、active、cron 和暂停状态确认后才恢复。合法调度变更对照原配置进行预检，不把旧 cron 与新 cron 的差异视作错误。DAG Factory 只读取本地同步的 current JSON。

代码通过 `.github/workflows/starhub-code-release.yml` 发布，布局如下：

```text
starhub/dags/
  starhub_dags.py                   # 稳定 bootstrap
  .airflowignore                   # 排除 _code 和 configs 的直接扫描
  code-current.json                # ETag CAS 指针，最后更新
  _code/starhub_r_<24hex>/
    release.json
    starhub_entry.py
    starhub_monthly_timetable.py    # manifest 中的插件源文件
    plugins.zip                    # 匹配版本的 MWAA 插件制品
    starhub_factory/
    starhub_runtime/deployment.json
    starhub_runtime/cdc_core/       # 四个原有纯 CDC helper 的原样副本
  configs/<env>/current/            # Manager 所有
  configs/<env>/versions/           # Manager 所有，不可变
```

bootstrap 核验本地 manifest 和逐文件哈希，使用独立版本命名空间导入。代码部署工具只上传允许的精确键，不上传/删除 configs，不执行 S3 delete。中断上传不会切换指针；重复上传核对相同内容。Scheduler 和 worker 必须看到相同制品及本地配置。

## 月调度与 MWAA 插件

普通月调度仅接受每月 1–27 日，`month_day_mode` 默认 `day`。倒数调度设置 `month_day_mode=from_end`，`run_at="2 02:30"` 表示倒数第 2 天 02:30，N 支持 1–27；倒数第 1 天为月末。Manager 生成对应观测表达式 `30 2 L-1 * *`（N=1 时为 `L`），并在上传前验证与 frequency/run_at/mode 一致。倒数模式使用 `MonthlyFromEndTimetable` 计算真实月份边界，不能把 `L-N` 直接传给标准 cron timetable。

`release_code.py build` 生成确定性的 `plugins.zip`，`artifact_files()` 校验其内容与 manifest 哈希覆盖的插件源文件完全一致。发布键为不可变 `starhub/dags/_code/<namespace>/plugins.zip`；不写可变的根插件键。代码发布只上传制品，不更新 MWAA 环境的插件配置。

启用倒数月调度之前，通过 MWAA 标准插件机制配置匹配版本的 `plugins.zip`，并在测试环境确认 Scheduler、API Server、worker 都已加载插件。Factory 拒绝与当前代码制品不一致的已安装插件；缺少注册插件同样不能构建倒数 DAG。已有环境包含其他插件时，应由环境制品流程保留原插件并纳入相同 StarHub 源文件，不能直接用单插件 zip 覆盖其他需求。

回滚涉及倒数调度时核对并安装匹配历史代码的插件。回滚到不支持倒数调度的旧版本前，需通过 Manager 改为普通日期并确认生效。普通日期和倒数日期均限定在 1–27。

## 固定部署 manifest

`deployment.json` 由环境配置管理提供，不能由业务 JSON 或 run-now 参数覆盖。完整可校验样例为 `tests/fixtures.py:deployment()`，其中 `.invalid` 主机、Bucket 与 UUID 都是假值。部署时替换为审核后的环境值。

| 字段 | 约束与用途 |
| --- | --- |
| `version` | 当前为 1 |
| `environment`, `datacenter` | 必须匹配 Manager 配置中的 `extras.environment/datacenter` |
| `aws_region` | 执行存储、KMS 使用的固定区域 |
| `execution_bucket`, `execution_prefix` | 独立执行存储；不得使用 DAG 代码/配置前缀 |
| `aws_connection_id` | Airflow AWS Connection/Secret Backend 的固定引用 |
| `databricks_connection_id`, `databricks_host` | 固定 Connection 及 HTTPS Workspace；Airflow、远程 Notebook 和代码发布预检均检查 |
| `metastore_id`, `catalog`, `schema` | 固定 UC metastore UUID 和物理目标命名空间；远程 Spark 再检查 current_metastore |
| `receipt_key_arn` | 同区域非对称 KMS 密钥；使用 RSASSA_PSS_SHA_256 签名 |
| `timeout_seconds` | 1–86400 秒，默认 21600；超时保留目标所有权 |
| `jobs` | 必须包含全部五类固定 Job 绑定 |
| `landings` | `s3_source` 到 bucket、prefix、可信 done producer 的固定允许列表 |
| `jdbc_sources` | 固定数据库、无凭据 `jdbc:mysql://` URL、源会话 timezone 和 Airflow connection_id |
| `cdc_sources` | 实例、数据库允许列表、source_epoch、binlog_prefix、baseline_hour、TLS MySQL 元数据连接和 scope/key 引用 |

每个 Job 绑定包含正整数 `job_id`、`task_key`、40 位 `git_commit` 和规范 JSON Job settings 的 `settings_sha256`。取真实 Jobs API 的完整 `settings`，使用 `starhub_runtime.contracts.digest(settings)` 计算。代码检查完整 settings、任务键、声明 Git 和实际执行 Git；更改 Job 配置必须重新审核 manifest，不能只更新哈希绕过审查。

`landings` 支持 `table_directory: table|topic` 和 `partition_prefix: ""|"hr="`，显式对应 CDC Sink 布局。done marker 必须提供 partition_key（或 hour）、timezone、可信 producer、revision=1、file_count、total_bytes、inventory_sha256。目录只接受直接子级 JSON（Schema）或 Parquet（数据），未知对象、统计不符和 marker/ETag 变化均失败。零文件小时必须有合法零统计 marker，数仓历史中的空小时也必须有已验证发布证据。

源会话与业务分区时区支持 UTC、Asia/Shanghai、Asia/Singapore、Asia/Tokyo。JDBC 表模式 `load_mode=incr` 必须有 `incremental_column`，执行 `[start,end)`；自定义 where 加括号后与窗口合并。SQL 模式增量必须同时包含 `{{ window_start }}` 和 `{{ window_end }}`。窗口按固定 JDBC 源会话时区转换，并通过 SET time_zone 设置 JDBC 会话时区；字段映射使用 src_name/out_name。输出严格匹配 Manager 登记 Schema。

增量窗口取业务频率的自然小时、日、周（一周从周一开始）、月边界；cron 的 run_at 为触发延迟。JDBC 全量模式不自动添加时间窗口谓词，用户明确的过滤条件保留。

CDC `di/df ods_load` 使用日调度，默认在午夜加 binlog 的分钟延迟运行（例如 `00:05`），负责前一自然日 00–23 时。必须验证全部 24 个小时的已发布 binlog 请求绑定、成功业务证明与 KMS 签名；空小时也需证明。任一失败/缺失/无效小时，或源执行尚未完成，都阻断日任务。依赖检查在远程提交前及 Databricks 内各执行一次；依赖不足不会取得日目标租约。修复失败 binlog、补齐对应证明后重试原日任务。

## Databricks 固定 Job 与依赖

五类 Job 的 Git Notebook 为 `templates/databricks/starhub_job.py`（Notebook path 按 Workspace Git 仓库配置）。Task 的固定 base_parameters 至少包含：

```json
{
  "starhub_parent_run_id": "{{job.run_id}}",
  "starhub_task_run_id": "{{task.run_id}}",
  "starhub_job_id": "{{job.id}}"
}
```

run-now 仅传 `starhub_request_uri`、`starhub_binding_sha256`。不要在 task base_parameters 写死这两项，否则会覆盖 Job 参数；必须在测试环境核验参数透传。`STARHUB_DEPLOYMENT_FILE` 指向由环境配置管理只读提供的 manifest。Notebook 在当前 Git 仓库加载运行包，取得 Databricks scope/key Secrets、TLS 元数据库连接、AWS 执行身份以及 SDK Jobs API；业务配置不能指定连接凭据。

Compute 需提供 Spark/Delta/Unity Catalog、Databricks SDK、boto3、PyMySQL，以及上述 AWS/UC/MySQL 网络和权限。MWAA 需提供 Amazon AWS 与 Databricks Providers。当前本地/CI 基线为 Python 3.12、Airflow 3.3.1、Amazon Provider 9.34.0、Databricks Provider 7.18.1、aiofiles 24.1.0、JPype1 1.7.1、SDK 0.180.0、Spark 3.5.3/Java 17；实际 MWAA 和 Databricks BOM 由供应商环境验收确认。

Manager IAM 按职责授予配置发布、CDC/API 分区发布、Landing 观测、执行证据只读、KMS Verify 及 Airflow 查询/启停权限。CI 发布角色只允许代码精确前缀写入、读取现有指针和制品。Databricks 运行身份需要执行存储条件 Get/Put、冻结输入只读、KMS Sign/Verify、固定 UC 目标和元数据权限。S3 执行存储禁止其他主体覆盖已发布 inputs、requests、receipts 和 objects；条件写权限应实测，不依赖模拟测试推断。

## 发布与代码回滚

GitHub Environment 配置 `STARHUB_DEPLOYMENT_JSON`、规范 JSON 的 `STARHUB_DEPLOYMENT_SHA256`、`STARHUB_DAG_BUCKET`、`STARHUB_AWS_REGION`、`STARHUB_CODE_RELEASE_ROLE_ARN`、DATABRICKS_HOST/CLIENT_ID 和 CLIENT_SECRET secret。review 不调用云 API；publish/rollback 使用环境审批与 OIDC 角色，预检固定 Workspace、Metastore 和所有 Job。

```powershell
python templates/airflow/release_code.py build --deployment deployment.json --output bundle --revision <40hex>
python templates/airflow/release_code.py publish --artifact bundle --bucket <dag-bucket> --expected-namespace -
# 审查精确键清单后执行；第二次开始 expected-namespace 必须是刚观测的当前 namespace。
python templates/airflow/release_code.py publish --artifact bundle --bucket <dag-bucket> --expected-namespace <current> --aws-region <region> --execute
python templates/airflow/release_code.py rollback --artifact <prior-verified-bundle> --bucket <dag-bucket> --expected-namespace <current> --aws-region <region> --execute
```

回滚选择已验证的历史 bundle，只 CAS 切换代码指针并补齐同内容制品。当前 v1 bootstrap 必须完全相同；跨 bootstrap 版本迁移需要单独实施。业务 JSON 回滚应经 Manager 修正配置并重新发布，产生新版本。代码回滚不回滚数据库、业务数据、已运行 DagRun 或 Job Git 配置；旧 manifest 的 Job 仍须通过预检。

GitHub code artifact 明确包含隐藏文件，必须保留 `.airflowignore`；下载后先运行完整制品校验。Manager 只有在全部必需 DAG 的 publish version、active 与 actual cron 一致后才恢复运行；`DagScheduleMismatch` 包含期望和实际 cron，禁止将错误调度视为发布成功。

运行中的更新保留用户期望启停状态，临时暂停期间不将其改为停用。发布和定期状态同步使用相同的 cron 提取/空白/大小写规范化规则，避免同一实际响应在两个流程得到相反结论。

## 执行证据与恢复

执行身份由规范 config + interval + deployment 的 SHA256 `base` 确定。`runs/<base>/` 固定 request、冻结 inputs、提交 intent、submission、业务 artifact 和 receipts。S3 条件租约按物理 target 串行；稳定 run-now token 保证重试复用原请求和远程 run。Airflow JDBC 抽取保存独立暂存清单；数仓保存 source Delta version 和完整责任小时签名索引。

只有实际 Job/Git 匹配、KMS 签名和 artifact 哈希正确、Schema/质量验证通过且真实业务提交存在，才写 `publications/<target_digest>/<partition>.json`、`latest.json` 并释放目标。远程 SUCCESS、超时、失败或提交歧义都不能手工当作发布成功。

完成后持久化 `runs/<base>/completed.json`。已完成旧执行重试先核验原绑定、签名与 artifact，然后返回 `historical=true`，不取得新租约、不改写 latest 或分区索引；`current` 仅表示 latest 指针是否引用该执行。旧版可用精确匹配的已发布分区索引证明历史完成。无法确认则报 `HistoricalExecutionUnconfirmed`，提示 latest 未修改、需按原 run 恢复。损坏历史证明不能仅按日期排序自动恢复，必须结合真实物理提交审查。

两个完成标记均缺失时，仍检查精确分区证明与原 request/submission/intent/inputs/artifact；已不持有原未完成租约的旧尝试不能作为新执行接管目标。分区签名证明完整时只读返回历史结果，证明不足时明确要求恢复。获取租约沿用历史探测前观测的 ETag；交错执行改变目标所有者时报 `ExecutionAcquisitionConflict`，不读取新 ETag 来覆盖。JSON/编码/结构损坏包含具体 S3 证据路径和原异常链；JSON null 与缺失对象区分处理。原运行/完成中租约和明确未提交释放的恢复仍按原请求执行。

完成阶段通过租约 CAS 进入 `finalizing`，持久化独占 finalizer 与分区/latest 原始 ETag。重叠完成尝试失去所有权或原 ETag 不匹配时停止；重试不能刷新为较新发布的 ETag 再覆盖。该阶段中断时重试原执行，复用已提交 run 和原 CAS 期望完成确认。历史字段缺失、签名/摘要错误或制品缺失明确报执行 base、底层原因及恢复要求；缺失制品包含其 S3 URI。全新执行的初始存储探测错误保留基础设施异常类型。

```powershell
python templates/airflow/recover_starhub_execution.py inspect --deployment deployment.json --base <64hex>
python templates/airflow/recover_starhub_execution.py repair --deployment deployment.json --base <64hex> --expected-repair-id <observed-id>
python templates/airflow/recover_starhub_execution.py repair --deployment deployment.json --base <64hex> --expected-repair-id <observed-id> --execute
python templates/airflow/recover_starhub_execution.py release-unsubmitted --deployment deployment.json --base <64hex> --lease-key leases/<target-digest>.json --execute
```

inspect 为只读外部查询；repair/release 默认只输出本地 review plan。repair 要求原始请求、提交、部署、所有权和观测到的最新 repair history 一致，只修复原 failed run，不生成新 run，不宣称已发布。release-unsubmitted 只在没有提交 intent/submission 时 CAS 释放；并发出现 intent 则恢复 running 状态。任何已经提交或无法证明未提交的执行都保留租约，需按原 run 恢复。

## 验证证据范围

Manager 和运行包单测覆盖模拟外部组件；真实 Airflow DagBag 验证五类 DAG、序列化/反序列化、调度、公共 Provider 端点和零解析网络请求。真实 Spark 校验 CDC 投影、生命周期和六种数仓 SQL。Apache Spark 用同类型内存关系替换 Databricks 专有 read_files 输入，不能证明真实 UC/Delta/MySQL 写入成功。GitHub workflow 已加入这些门禁，但本地通过不等于 workflow 已在远端执行。

第三轮两项整改后，运行包 156 项、bundle 及真实 Airflow 重跑通过；真实 Airflow 14 个 DAG 变体、1,458 次月末边界检查及 14 DAG 独立进程插件反序列化通过，网络请求为 0。Manager 668 项、前端 23 项、类型检查/生产构建及 Spark 沿用未改模块的已有记录。完整结果与命令见 [最新整改交付](../../star-hub-manager/docs/starhub_dag_round3_fixes.md)。该验证不代表已在 MWAA 安装插件或执行真实数据提交。


### JDBC Landing prerequisites

Airflow Worker 安装 JPype1、PyArrow、JRE 和 MySQL Connector/J（放入 JVM CLASSPATH），使用只读 Airflow Connection 的 login/password。固定 URL 启用 TLS 证书和主机校验。按 jdbc_extract → ods_load 执行。前者独占 JDBC 读源权限，具备本区 JDBC Landing 条件创建、读取、列举及执行桶 jdbc-stage、jdbc-owners 权限。将 starhub-jdbc 加入 producers。后者只读 Landing，Databricks 仅处理冻结输入。保留清单用于中断恢复。每文件上限 128 MiB，每分区 1000 文件。抽取条件不变时升级加载版本可复用已关闭分区。

### Schema 等待与告警

Binlog 的 wait_schema 每 60 秒重新调度，独立等待 7200 秒，明确失败或超时立即失败并发送 SNS 告警。配置 Airflow Variable starhub_schema_alert_topic_arn 和本区主题的 Publish 权限，授予 schema-failures/ 条件写及读取权限。收到告警后检查实例和责任小时，修复原 Schema 后重试等待任务，已核验的成功证明优先。日表按最新已收敛结构投影，提交前复核最新版本，仍要求当日 24 个小时的签名 Binlog 证明。

### Required result reporting before rollout

Apply the additive hub_load_evidence CREATE TABLE in star-hub-manager/sql/mysql_schema.sql first. Configure Manager LOAD_EXECUTION_BUCKET, LOAD_EXECUTION_PREFIX and LOAD_RECEIPT_KEY_ARN to match deployment.json. Grant its runtime identity read-only access to execution requests, submissions, failure/completion records, receipts and partition publication indexes, plus Verify on the receipt key. Use a dedicated per-environment LOAD_REPORT_TOKEN (at least 32 random characters) from a secret store. Restrict the internal endpoint to the regional Airflow network.

Configure Airflow Connection starhub_load_report with Host set to the full HTTPS origin of this Manager and Password set to that token. Do not embed it in DAG JSON. Deploy the Manager before Operators. POST /api/v1/internal/load-records accepts execution_id, dag_id, airflow_run_id and status (ok or failed). The service resolves facts from trusted storage. A successful load requires persisted=true for the same execution and status. Retry the original Airflow task after restoring connectivity, without changing deployment/config. Completed executions replay without a new Databricks submission. Never remove done or reset the lease to resolve a reporting error.

### 分批切换验证

1. 对 Manager 发布的 CDC 标记配置 table_directory=topic、partition_prefix=hr= 并允许 star-hub-manager。检查同一实例同一小时的 Schema 与业务目录。模拟 Schema 缺失，确认没有业务提交。
2. 用测试分区分别运行 JDBC、API 和 CDC。核对 done 清单、分区发布索引、签名回执中的 Delta 版本和行数，按 execution_id 检查 hub_load_evidence 和加载页。抽查空分区与跨日、跨月边界。
3. 在测试环境中断回写后恢复，重试原 Airflow 最终任务。核对远程 Run、Delta 版本不变且同一状态只入账一次。repair 命令只发起远程修复，完成后仍需重试原最终任务。
4. 发现迟到对象或清单漂移时停止该分区的后续处理，保留证据并告警。为 Connect 配置关闭后写入限制和历史前缀监测，Manager 默认每 300 秒检查上一责任周期，并轮转复查最久未检查的 100 条历史观测。通过 DONE_SCAN_INTERVAL_SEC、DONE_HISTORY_BATCH 调整。异常状态首次出现时写入告警并按现有配置推送飞书。历史覆盖范围为已登记的观测记录，不遍历整个桶。验证通过后再扩展到其他任务。

### MWAA 3.3.1 版本与验收

PR 校验和发布工作流使用同一份[依赖清单](requirements-airflow-ci.txt)及 [Python 3.12 官方约束](https://raw.githubusercontent.com/apache/airflow/constraints-3.3.1/constraints-3.12.txt)。核对 [MWAA 版本表](https://docs.aws.amazon.com/mwaa/latest/userguide/airflow-versions.html) 与实际环境。历史 3.1.8 验证记录只留档。月末倒数调度依赖已更新的插件。启用新版 Factory 前，须将同一发布包内的 plugins.zip 安装到 MWAA，确认插件加载及序列化成功。旧插件依赖的时区解码接口已变更。

1. 使用独立虚拟环境按 [Factory 验证步骤](STARHUB_FACTORY.md#validation-and-ci) 执行。CI 用 Java 17 和经 SHA-256 校验的 Connector/J 9.5.0。成功后生成 airflow.json 和 requirements-mwaa.txt。后者排除了 MWAA 托管的 Airflow 核心包。部署前先与现有环境依赖合并验证，不直接覆盖线上清单。
2. 在测试 Worker 配置 JAVA_HOME、CLASSPATH 和 Connector/J。将验证脚本和同目录依赖清单一起放入独立检查目录，在独立进程执行 `python validate_starhub_airflow.py --worker-preflight`。此模式使用 Worker 本身的类路径，不注入测试 JAR，不建立业务连接。
3. 离线校验覆盖 DAG 序列化、Sensor 等待和告警、Provider 调用参数及 JDBC 行集写入 Parquet。测试环境还需验证 Secrets 解析、真实 JDBC 读源、S3 条件写、KMS、SNS、Databricks Job 提交与修复、Manager 回写及恢复。
