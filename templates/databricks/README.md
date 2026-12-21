# 海外 CDC：Airflow + dbt + Databricks 模板

> **2026-12-15 最新检查点：第103轮RuntimeSpec.document目录引用隔离R122；adapter0.1.43。专项修订前7FAIL/0ERROR/3PASS，修订后10PASS；默认回归与依赖以round103实际封版报告为准。6类101case实际重跑，另8类63case仅保留新鲜度复验，合计14类164case。真实Cloud/runtime/schema/adapter写入及publish仍UNWIRED，总体NOT_ACCEPTED；I01–I07 OPEN、G1–G10 PENDING/evidence=null。第102轮及以前为封存历史。**


> **2026-12-15 已封存历史检查点：第77轮；836项默认回归PASS、101项CLOSED_LOCAL。R101修复Decimal数字抽取静默转正/畸形表达式回退与单参数精度丢失，完整解析显式DECIMAL/NUMERIC、裸类型严格整数元数据，发布在SQL前拒绝；保留原始schema、Delta边界及reviewed override。独立adapter0.1.23实际离线构建/安装、12类111依赖case内容/完整来源/新鲜度PASS（本轮重跑6类69case）。默认Cloud/runtime/schema入口仍UNWIRED拒写，I01–I07 OPEN、G1–G10 PENDING，总体NOT_ACCEPTED。第76轮及以前为已封存历史检查点；本地PASS不代替真实集成验收。**


> **历史第21轮状态：21轮、242项默认回归PASS，41项CLOSED_LOCAL；NOT_ACCEPTED。** 逐项关闭证据和未关闭 I01–I07/G1–G10 见 `../../docs/海外CDC-方案与模板多轮审核验收.md`。默认 Cloud 配置被拒绝；仅显式 local_prototype 可运行此本地 Worker 原型，不能在 Cloud 生产误部署。

> **2026-12-14 重新复核：目标方案有条件可行，当前模板未通过 Airflow 3 主路径架构复核。**
> 用户最新确定 **Airflow 3 + 计划采购 Cloud 托管版**，替代参考方案中的 EKS/Celery 自托管前提；产品、Executor、地域与 BOM 未确定，优先 Databricks Job dbt Task。
> DAG 已改为 **Airflow 3 SDK / Standard 接口 + 显式小时 Timetable**；执行仍是 Worker 本地 dbt 的未验收逻辑原型，未实现远程 Job 主路径。以下不是生产部署指南，`requirements.in` 仅为本地原型/CI 候选，禁止用于升级 Cloud core。
> 已补显式小时 DataInterval，但仍须补真实调度验收、远程 Job/稳定 token/持久租约、目标漂移核验、OAuth/Run As、dbt tests 与区域 artifacts 回收。仅更换 imports/版本约束不等于完成改造。
> Cloud 采购与责任边界见 `../../docs/海外CDC-Airflow3-Cloud采购与实施基线.md`；目标编排候选依赖见 `../airflow/requirements-cloud.in`，不能凭该列表运行当前本地 Worker。
> 本轮完整发现、官方来源和 P0 闸门见 `../../docs/海外CDC-Airflow3-Databricks-官方文档复核-20261214.md`；Schema 两表元数据设计与无 Manager readiness 的约束不变。



状态：**工程模板 + 本地契约测试，不是已上线或已完成集成验收的功能**。2026-12-14 通过直接 HTTPS 访问核对当前官方文档；版本化兼容性仍待 P0。详见 `official_doc_review.json`，其中保留官方地址、确认范围及限制，没有将当前文档冒充 S3 Sink 10.5.25 的逐版本认证。



## 1. 文件与职责



| 文件 | 用途 |

| --- | --- |

| `overseas_cdc/schema_ingestion.py` | Schema JSON Lines → 引用的 MySQL history/latest 两表；沿用国内 event_id；可靠 binlog 顺序、防回退、短事务 |

| `overseas_cdc/schema_evolve.py` | 固定 A/V/C → Delta Managed DDL → 物理类型/注释核验 → 固定版本及捕获 history.id 原子发布 |

| `overseas_cdc/readiness.py` | Airflow 使用的同目录 done 协议校验、JSON 排除、统计及修订复核；不读 Manager readiness |

| `overseas_cdc/loading_sql.py` | 逐文件显式类型映射、ODS 小时原子覆盖、数仓 `cur` 重建 SQL 生成器 |

| `overseas_cdc/worker.py` | 调度执行入口：元仓连接、Parquet 物理结构检查、dbt 调用、写前/写后核验、Delta 提交审计 |

| `sql/ods_binlog_hour.sql` | 生成的单文件小时加载 SQL 示例 |

| `sql/ods_binlog_empty_hour.sql` | 生成的空小时清理 SQL 示例 |

| `sql/ods_warehouse_cur.sql` | 生成的 `cur` 全历史重建 SQL 示例，保留 tombstone |

| `../airflow/overseas_cdc_hourly.py` | 可复用 `OverseasHourlyDagFactory` / `OverseasCdcStageOperator`，小时 DAG |

| `../airflow/overseas_cdc_config.example.json` | 非部署就绪配置，必须填写已验证版本并确认安全开关 |

| `../dbt/databricks_cdc/` | 两个加载模型及 `cdc_replace` 自定义 materialization |

| `tests/test_overseas_cdc.py` | 无外部依赖的边界、发布、SQL 与调度契约测试 |



沿用 `cdc-manager/docs/schema_metadata_mysql_design.md` 与 `cdc-manager/sql/mysql_schema_metadata_design.sql`；**不另建元数据 DDL，不改动这两个待改造文件，不创建第三张 column_registry 表**。`evolved_version` 只表示 ODS（binlog）处理进度，数仓表独立核验。



## 2. 链路与调度



```text

MySQL CDC → Kafka → S3 Landing (Parquet)

Schema → Kafka → S3 Schema (JSON Lines)



Airflow resolve_hour_and_config (配置与逻辑小时固定在 XCom)

  ├─ wait_schema_done                 ┐

  └─ wait_data_done_<each table>       ┴─ validate_directories

      → schema_ingestion (S3 JSON → MySQL)

      → schema_evolve_ods_binlog (MySQL → Delta)

      → dbt_load_ods_binlog (S3 Parquet → ODS binlog)

      → schema_evolve_ods_warehouse (基于已验证 ODS 独立核验)

      → dbt_load_ods_warehouse (ODS binlog → 数仓 cur)

```



三层：**S3 Landing → ODS（binlog）→ ODS（数仓，旧称 DWD）**。无 STG、无 Auto Loader、无分钟文件事件；两张物理目标为 Unity Catalog Delta Managed Table，创建 SQL 无表级 LOCATION，catalog/schema 预先配置 managed storage。



- 固定 `0 * * * *` 小时调度，使用 Airflow `data_interval_start`；显式补数传 `dag_run.conf.hour`，不读取机器当前小时。

- Schema 目录按顶层 `ts_ms`，业务目录按 `source.ts_ms`；**不能仅凭同一个小时字符串推断 Schema 完整性**。P0 必须证明就绪发布协议的小时关联/基线覆盖，才可设置 `schema_hour_alignment_confirmed=true`。

- 支持补数显式 `dag_run.conf.schema_hour`（CLI `--schema-hour`）；仅支持一个已证明相关的 Schema 小时目录。若真实协议需要多个 Schema 小时，须先扩展关联与检测，不以“检查下一个小时”代替完整性证明。

- 两类 `done.json` 与数据同目录，不设置独立 control 目录，不生成 manifest。每个责任小时无数据也须可靠发布 `file_count=0,total_bytes=0`。

- Exact-key `S3KeySensor` 只等待存在，后续读取 JSON/统计校验；使用 `mode=reschedule, deferrable=false, soft_fail=false`，不依赖 check_fn/trigger 行为。

- 各阶段与首次 `validate_directories` 结果比较 marker 内容/ETag/VersionId 和文件集合摘要，并在阶段末复核。403、404、统计不符、未知文件、缺 Schema 基线均失败。业务和 Schema Sensor 分别等待。

- `validate_directories` 完全不连接 MySQL。后续依赖的是 Schema 元仓，不是 `cdc_partition_readiness`、`cdc_schema_readiness` 或业务小时加载状态表。

- `max_active_runs=1`、专用 Airflow Pool + MySQL 同源 advisory mutex 串行化同表 evolve/load。配置多个 DAG 指向同源时仍串行。**这些锁不保护 S3 发布方**。



### done 发布方是部署阻断项



Kafka Sink 模板没有 custom done 发布能力，本次不伪造 finalizer。`producer_freeze_confirmed` 默认 false：发布方必须在可靠完成且对象持久化后最后写 done，并保证所有消费阶段至结束期间目录不可变；修订与加载互斥。目录存在、小时结束、文件静默、lag=0、对象统计以及消费者 MySQL 锁均不等同于可靠闭合。



文件统计/ETag 检测属于错误检测，**不提供事务快照**。S3 与 Delta 与 MySQL 也不是一个事务。已提交后的复核失败停止下游，依据修订/元数据版本/Delta version 对账或幂等重跑。



## 3. Schema 演进边界



- MySQL source identity = instance/database/table；事务会话 UTC。目标实例必须使用同一元仓，不借 Manager 业务 readiness 当 skip/release 闸门。

- 固定 A（快照）、V（version）及 C（确实覆盖的 history.id），远程 DDL 不持有 MySQL 行锁；目标 advisory mutex 保持，ingestion 使用独立短锁，新 V+1 能到达。

- 比较 binlog 文件数值后缀与位置，要求同 lineage。缺可靠坐标、snapshot 初始化坐标不确定或同位置不同快照都阻止，须先建立受控基线。

- history 原文只审计，不执行。DROP/换表/语义重命名/空快照保留 history，不清空 latest，不自动删除目标，阻止任务直至显式策略处理。已启用库的同类事件会阻断该 ingestion 任务。

- 自动支持加列、注释、超集保留删列；默认类型不自动加宽。source type、主键语义变化需要受控迁移，避免重新解释旧 Parquet。保留列沿用最后核验的 source_type。

- 默认映射仅保守标量。TIMESTAMP/DATETIME/TIME、unsigned、复杂类型、Debezium decimal 等必须提供经审核 `type_overrides` + `column_expressions`，并实测真实 Connect/Avro/Parquet 逻辑编码。不能仅凭目标 type 推断值转换。

- 目标核验使用 Unity Catalog information_schema，要求 `MANAGED` 和 `DELTA`，校验 `full_data_type`、业务及框架列、物理顺序、表/列注释。已存在的未知列须显式接管，不冒充目标注册列。

- 提交始终使用固定 V/A，且 `evolved_version < V AND version >= V`，从不执行 `SET evolved_version=version`。V11 执行期间到达 V12，成功只发布 V11，V12 保持待办。

- 只更新 C 中具体 id 且未完成的状态；不能按整表无边界标记成功。失败保留待办并尽力记录 `failed_latest/attempted_version`。

- 已收敛且无 pending history 时 evolve 仍复验实际目标，只有真实缺列/注释差异才发修复 DDL；加载也复核目标。手动重建/重新接入先在短事务定向 `version=version+1 WHERE version=evolved_version` 建立持久重新验证修订，重试不再递增，不在每小时配置一个常开 reverify 开关。



## 4. Parquet 与小时覆盖



海外业务 Sink 已从 AvroFormat 改为 ParquetFormat；Kafka wire Avro/Schema Registry 可以保留。历史 Avro 目录必须明确切换点、隔离旧小时或受控转换；模板禁止同目录 Avro/Parquet 混读。



基线 worker 在小时预算内逐文件下载到临时文件检查 Parquet footer，随后 Databricks 以 exact S3 object URI + `format='parquet'` + 显式物理 schema 读取。逐文件 UNION ALL，不直接 glob 推断/merge 整个小时，不把 done.json 当业务数据。限制默认 200 文件、1 GiB；大规模须改为经验证的远程 footer/grouped-schema 方案。临时盘容量和 AWS/UC 两套读权限均须验收。



**特别注意 BACKWARD 投影：**Connector 如果将旧事件映射到最新 Schema 并用 NULL 填补缺列，则物理 footer 并不能证明每个事件的字段存在性。`homogeneous_event_schema_confirmed` 默认 false；须实测 Schema 切换边界、文件旋转及字段存在性保真。若不能证明，需接入事件级 presence/schema 证据或经过验证的 Sink 策略后再改模板，不允许直接开关绕过。当前模板不修改国内/海外的 BACKWARD 策略。



- ODS 保留每个 CDC event，使用 before/after 行镜像 CASE，不按业务 PK 折叠；UPDATE after 为 NULL 不回退到 before。

- 缺列为 typed NULL，并记录实际物理行镜像字段数组 `__present_columns`。发现物理列尚未被目标核验时阻止加载，不静默丢列。

- `source_epoch` 是显式切换基线编号，必须为正；binlog prefix 固定，源文件 numeric suffix/pos/row 都需要可比较。默认无 row 时取 0；snapshot read按PK+坐标判冲突，非r流式事件另按全局坐标判冲突，多行必须提供真实row次序。

- 写前校验 op/PK/坐标/时间、业务事件时间属于责任小时、同坐标冲突；写后校验该小时 row count 并复核目录和元数据版本。

- dbt 使用**自定义 `cdc_replace` materialization**，直接生成 `INSERT INTO ... REPLACE WHERE __landing_hour='<hour>' SELECT ...`。不用 adapter 默认 append/merge/delete+insert，也不依赖未经版本验证的内置 replace_where。

- 空小时生成全列 typed NULL + `WHERE false`，仍执行 REPLACE WHERE，目标是原子移除该小时旧行。官方说明支持该语义，但**实际 warehouse 零行覆盖须在 P0 验证**。

- 使用目标真实物理列顺序重排 SELECT，不使用 DBR 19 才支持的 REPLACE WHERE column list。禁止自动 Schema merge/evolution 绕过元仓演进，禁止脚本 DELETE 再 INSERT。



## 5. ODS（数仓 / DWD）首期 `cur`



`cur` 首期使用全保留历史的确定性重建，而不是存在更正残留风险的单小时 MERGE：



1. 前提是已验证 **ODS 从完整 snapshot/baseline 起连续保留，无被清理/缺失历史**；配置 `full_history_confirmed` 默认 false。不满足时禁止重建，先恢复 S3/影子 ODS，不承诺 latest 元数据可还原任意历史语义。

2. 按 PK + source epoch + numeric binlog file + pos + row 排序；拒绝同坐标不同 payload；相同位置/载荷重复按固定 Landing hour/revision/file 选一条。

3. 每个 CREATE/READ 建新 generation。窗口对确实 present 的字段用 `named_struct('value',column)` 携带值，struct.value=NULL 仍算 present；missing 才 carry-forward，避免 UPDATE NULL 被旧值覆盖。

4. DELETE 保留 tombstone `__is_deleted=true`；业务查询使用过滤视图。不能物理删除 tombstone 后让旧事件复活。

5. 当前结果以 `REPLACE WHERE true` 原子全表替换，因此旧小时更正为空也能移除旧状态贡献；首事件 UPDATE 的 PK 拒绝，提示基线不完整。需要完整历史和单表串行，成本随历史增长。

6. 数仓独立结构核验、PK 唯一性/结果数量校验和 Delta 提交审计，不推进 ODS evolved_version。chain/hi/di/hf/df、增量受影响 PK 重建与保留期优化本次不实现。



这是明确的安全基线，不是为数百表长期运行优化过的方案。保留期、快照一致性、重新 snapshot、source_epoch 变更、删除后同 PK 重建、复合主键和时间语义均须 P0 实测。



## 6. 官方核对与实际部署验收



仓库 Dockerfile 默认：Confluent 7.7.0、S3 Sink 10.5.25、Debezium 2.7.4.Final；不代表线上实际运行版本。



当前官方文档确认：ParquetFormat 与 schema.compatibility 选项；read_files Parquet/glob/schema（DBR 13.3 LTS+）；Delta REPLACE WHERE 原子条件覆盖（12.2 LTS+，column list 19+）；S3KeySensor 相关 API；dbt Databricks 内置 replace_where 行为有版本差异。因此模板要求 **DBR 13.3 LTS+ 能力基线**，但最终支持矩阵必须用实际 runtime/warehouse 与 connector/adapter/provider 验证。



`requirements.in` 只列候选范围，不是已测试 lock；禁止直接以此宣称依赖兼容。完成实际 SQL P0 后才可设置 `databricks_sql_p0_confirmed=true`。填写示例 `runtime_versions` 中每个 package 的已批准精确版本。Cloud core 由供应商交付，不经客户 extra requirements 升级；本地 CI 使用供应商映射的上游官方 constraints，远程 Job 环境单独锁定。现有 Worker 原型仍逐包匹配本地 dbt/pyarrow 等版本，不支持“空值跳过检查”，也尚未按远程执行拆包。Airflow DAG 限定 3.x 并要求已批准 Standard Provider，stub 测试不是真实 Cloud 兼容证明。



P0 最少验证：



- connector 10.5.25 与真实 Debezium/Schema Registry 的 Parquet 输出、混合 Schema/presence、空 Schema 小时和基线；两个 done 发布和 Schema/业务小时关联；冻结/修订互斥。

- UC managed table/info_schema 权限、目标 managed storage 与 Landing 隔离；AWS Worker get/list/download、Databricks External Location READ FILES/凭据、元仓 TLS 与 GET_LOCK 权限。

- 固定 V11 执行期间 V12 到达、DDL 已提交但 MySQL 失败、重试核验、只捕获 history.id、注释失败不放行。

- Databricks 全部 SQL 示例真实执行；decimal/时间/unsigned 转换；同坐标冲突、ROW 列、snapshot；read_files explicit schema 的真实 footer 对应关系。

- dbt parse/run 和**生成的 SQL**：relation 查找、物理列序、小时条件、零文件原子清旧行、不创建临时/STG 表、不产生 table LOCATION。

- Airflow DagBag 导入、逻辑区间/显式补数、失败重试、Sensor 403/404、任务池与跨 DAG 同源串行；回放多个小时和更正目录时修订固定。

- DWD 迟到、DELETE/tombstone、UPDATE NULL、缺列、旧小时更正为空、重复快照、代际/复合主键、全历史缺口与成本。



## 7. 部署与运行



1. 按引用设计部署/改造 Schema MySQL 两表及 ingestion 来源基线；预建 UC catalog/schema 和 managed storage、External Location，**不用本模板自动建元仓/存储位置**。

2. 实现并验收可靠 done 发布/冻结协议；从 Airflow 官方 constraints 和实际产品版本生成独立锁定环境，填写配置全部安全开关/版本，不修改示例默认值来伪造验收。

3. 将 `templates/databricks` 安装或加入 worker `PYTHONPATH`，将 `templates/dbt/databricks_cdc` 部署到配置路径，复制 profiles 示例到独立 secrets-backed profiles 目录。

4. 以下仅限隔离的本地原型测试：显式设置 deployment_environment=local_prototype 与 allow_local_worker_prototype=true 后，Airflow DAG 放入测试 DAG folder；配置 `CDC_OVERSEAS_DAG_CONFIG` 为固定配置路径，预建 `overseas_cdc_serial` Pool（建议 slots=1）；UTC start_date；同 run 配置固定在 XCom。

5. `aws_conn_id` 提供短期 AWS 凭据；下列环境变量由批准的 Secret Backend 注入，不填写配置文件或提交密钥：

   - `CDC_SCHEMA_MYSQL_HOST/PORT/USER/PASSWORD/DATABASE/SSL_CA`（SSL_CA 为 CA 文件路径），另必须由可信本地启动配置提供`CDC_SCHEMA_MYSQL_SSL_CA_SHA256`；该值不是Cloud批准来源

   - `DATABRICKS_SERVER_HOSTNAME/HTTP_PATH/TOKEN`

   - `CDC_DBT_CATALOG/CDC_DBT_SCHEMA`（dbt profile defaults，实际目标来自核验配置）

6. 各 worker 执行完成输出小审计 JSON；Airflow 写 `CDC_AUDIT` 并保留 XCom，须配置远程日志/审计保留。记录目录修订、摘要、元数据版本及 load Delta version；没有另建 S3 control/manifest。SQL/凭据与每文件列表不写 XCom。跨系统响应不确定时保留日志对账。



```bash

export PYTHONPATH=/opt/airflow/cdc/databricks

python -m overseas_cdc.worker --config /etc/cdc/overseas.json --hour 2026121409 --stage validate

python -m overseas_cdc.worker --config /etc/cdc/overseas.json --hour 2026121409 --stage schema_ingestion

python -m overseas_cdc.worker --config /etc/cdc/overseas.json --hour 2026121409 --stage schema_evolve

python -m overseas_cdc.worker --config /etc/cdc/overseas.json --hour 2026121409 --stage ods_load

python -m overseas_cdc.worker --config /etc/cdc/overseas.json --hour 2026121409 --stage dwd_evolve

python -m overseas_cdc.worker --config /etc/cdc/overseas.json --hour 2026121409 --stage dwd_load

# CLI 必须遵守与 DAG 相同的 frozen-directory 协议；独立 CLI 阶段不共享 DAG XCom 基线。

```



本地测试（无云凭据、无 Airflow/dbt/cloud SDK 安装）：



```bash

python -B -m unittest discover -s templates/databricks/tests -v

```



第11轮历史验证：178 项测试通过，Python 模板语法编译通过；当时未安装 Airflow/dbt/cloud SDK。当前已隔离安装候选 dbt/SDK/PyArrow；调度仍为 stub，SQL仍未在 Databricks 引擎执行。



本地测试仅验证 Python 契约、fake MySQL/目标行为与 SQL/调度生成，**不等于 Databricks SQL、dbt adapter、Airflow provider 或真实 Parquet/S3 集成已通过**。


## 多轮修订新增契约

- Schema 超集包含固定 A、捕获 C 和此前已核验目标；先新增再删除的列仍保留。历史 type/length/PK 变化受控处理，publish 必须完整覆盖超集。
- 即使版本相等，pending history 也禁止加载；event_id 内容冲突禁止幂等覆盖。
- 数据对象需正数大小/ETag/唯一 key；业务 source.name/db/table 逐记录 fail-fast，整型坐标不允许有损转换。
- 新检查器 review_acceptance.py 仅生成本地证据与阻断项；本地全绿时退出码 2，不提供虚假的生产验收通过。

## 后续第 6–11 轮本地审核（2026-12-14）

- 新增 remote_jobs.py 稳定 token/run/状态恢复契约；Client 仅 Protocol，不是实际 Cloud operator。GetRun 原生 name/value 数组及 status/repair/分页 fail-closed；同 UC metastore 的 workspace 别名共享写锁。
- 新增 mysql_run_store.py 和 sql/cloud_execution_ledger_mysql.sql 独立执行台账候选。专用 DictCursor/TLS/共享区域数据库；未执行迁移，SQLite 转译回归不证明 InnoDB 并发。禁止自动超时解锁/丢失 INTENT 写锁后重新认领。
- 新增 dbt_quality.py 的 artifact **内容**校验候选；不等于 authenticated cloud receipt、实际 commit 或发布成功，不能直接代替生产 proof validator。
- 新增 warehouse_progress.py，cur 使用现有 cdc_dwd_table.evolved_schema_version，接本地 Worker 的独立 evolve/load 门禁；共享草案 migration 必须显式部署，不新增源表。示例 warehouse_mode=cur、warehouse_business_db 对应 UC schema；真实管理配置映射仍待验收。其他 warehouse modes 未实现。
- 当前 19 轮、215 项默认本地回归、37 项 CLOSED_LOCAL、7 项实现/集成问题未关闭、G1–G10 全待验证。Cloud 示例继续禁用；无“无缺陷验收完成”结论。
- 逐项结果与源指纹：docs/review_evidence_20261214/template_review_local_result.json。运行 review_acceptance.py 本地全绿仍退出 2，禁止改成生产 PASS。


第 11 轮新增 `templates/databricks/overseas_cdc/databricks_rest.py`：候选 REST adapter 通过固定 SDK Config(auth_type='oauth-m2m') 获取刷新 headers，先验证批准 HTTPS host 再允许 SDK discovery；拒绝 HTTP redirect，不记录响应/秘密。GetJob settings SHA256 预检后 RunNow 使用同 token；GetRun 合并分页、请求 history/resolved values，分页中状态变化/身份错误失败。**预检不是 Job 编辑 fencing**，实际 workspace/Run As、不可变 release 与远程写前核验仍未实现/未验证；HTTP transport 测试均 fake；第 16 轮已隔离安装 SDK0.63.0 并以模拟 discovery/token 验证接口，没有访问用户云资源、未接 Cloud DAG。本补充取代前文“没有 adapter 候选”的历史状态，不改变 NOT_ACCEPTED。


## 2026-12-14 当前审核检查点（第 19 轮；覆盖此前阶段性状态）

**NOT_ACCEPTED。19 轮本地审核/修订，215 项默认回归 PASS（0 failure/error/skip），37 项 CLOSED_LOCAL；I01–I07 仍未关闭，G1–G10 全部 PENDING。** 默认回归与额外真实依赖离线验证分别计数，不合并冒充云端集成测试。

| 证据 | 实际范围 | 结果 | 不能证明 |
| --- | --- | --- | --- |
| template_review_local_result.json | 逐测试结果、关闭回归、源码指纹、离线证据内容/新鲜度 | 215 PASS；exit=2 | 生产验收、Cloud身份、真实集成 |
| dbt_offline/offline_result.json | 真实 dbt-core/dbt-databricks 1.10.15 parse/compile，两模型逐一启用、准确 UC relation、两个 blocking test refs、v12/v6 artifact 元数据 | 4 PASS；网络尝试 0 | cdc_replace materialization、Delta/read_files SQL、质量 SQL 执行 |
| parquet_offline/parquet_local_result.json | 真实 PyArrow26.0.1 footer/嵌套文件/NULL roundtrip、缺字段与显式NULL、logical投影门禁 | 3 PASS；网络尝试 0 | 实际 Sink10.5.25、S3权限/冻结、Databricks temporal/decimal语义 |
| sdk_offline/sdk_offline_result.json | 真实 SDK0.63.0 Config/authenticate；discovery/token 模拟，异常脱敏和空token阻断 | 4 PASS；网络尝试 0 | 真实OAuth身份/刷新/TLS、Run As/UC权限、Cloud operator |
| local_stale_evidence_regression.json | 源码修改后旧Parquet报告的负向检查 | local FAIL；exit=1；随后重跑关闭 | 不代表最终报告失败，也不证明不可篡改审计 |

候选依赖仅装在工作区 .cdc-review-runtime，安装 receipt 为 dbt_candidate_install.json。不是 Cloud 采购 BOM、全球最新版本声明或生产 lock。Airflow/PyMySQL/真实MySQL服务未安装；真实 DagBag/Cloud provider/Triggerer、InnoDB、S3/Databricks P0 均未通过。

本轮修订：REST拒绝重复JSON/非有限数值及分页status出现/消失；dbt固定catalog/schema/alias并只启用所选模型，四个 singular tests 使用severity=error并ref实际目标；Worker改为blocking build，按尝试保留私有artifact与内容receipt；OAuth配置/刷新错误脱敏、无效headers在HTTP构建前阻断；dbt artifact严格v12/v6与有限JSON；done/schema/config拒绝重复成员、非标准/溢出数值；检查器拒绝缺失/过期/范围不符的离线报告。

本地artifact目录的“private”是部署访问控制要求，未验证文件ACL/区域存储。receipt仍是内容证明，不是认证来源。源码SHA与本地报告可被修改，不构成云端认证证据。GetJob SHA预检不是并发Job编辑fence；RemoteCoordinator的callback digest不能充当生产物理提交/质量/发布认证验证器。

**架构不变**：CDC→Kafka→S3；业务Parquet；S3 Landing→ODS(binlog)→ODS(数仓，旧DWD)，无STG；两Delta层Managed；小时CronDataIntervalTimetable；业务/Schema目录同目录单done，由Airflow检测，不感知Manager readiness。混合Schema保真/冻结/schema_hour覆盖/完整基线未经验证，安全开关继续默认false，Cloud示例继续禁用本地Worker原型。

下一阶段：接真实Cloud operator与不可变release/远端写前核验；真实MySQL迁移与并发/死锁/恢复；认证task artifacts/区域留存+绑定SQL/测试配置/physical commits+业务发布；实际publisher/Sink/基线/cur成本及模式配置端到端。仍有可在仓库推进的实现工作，不因缺少账号宣告整个目标blocked，也不宣告无缺陷验收完成。


## 第21轮远程候选边界

`overseas_cdc/remote_release.py`是独立的单Git Python writer发布/写前合作式guard候选，不是Cloud operator或已接线远端入口。固定Git used_commit/task run-id/resolved参数，最后只读检查MySQL SUBMITTED/物理租约；不采用INTENT，不解锁，不发布。输入SHA是内容检查，receipt是NOT_COMMIT_PROOF；Job编辑/Run As ACL和所有入口合作仍需真实验收。主方案优先dbt Task的实施路径尚待确定等价guard接线，禁止未接guard的原生task写生产。

`validate_release_offline.py`用真实SDK0.63 JobSettings/Run模型与synthetic payload验证3case。空repair_history在SDK.as_dict被省略，必须失败关闭，不能补造history证明。另有dbt4/Parquet3/SDK OAuth4共14个真实依赖离线case；不是Cloud集成。21轮242默认回归与41个CLOSED_LOCAL见验收registry；I01–I07/G1–G10不变、NOT_ACCEPTED。


## 第22–23轮：Airflow 3 Cloud 远程调度候选与固定输入恢复

**最新状态：23轮；267项默认回归PASS、0 failure/error/skip；44项CLOSED_LOCAL；14项额外真实依赖离线case内容/新鲜度PASS（非Cloud测试）。I01–I07未关闭，G1–G10全部PENDING，NOT_ACCEPTED。** 第22轮实际执行21项targeted tests，第23轮25项targeted tests+267项完整回归。没有真实Cloud/DagBag/MySQL并发/Job/Delta执行证据。

新增候选文件：
- `templates/airflow/overseas_cdc_cloud_hourly.py`：独立factory，显式小时CronDataIntervalTimetable、默认暂停、串行prepare→remote→publish；未注册模块级DAG；两个真实reschedule语义候选sensor（不是deferrable），每poke重新进入服务context并释放资源；禁止soft_fail/silent_fail/never_fail/伪deferrable覆盖。无Cloud worker本地dbt/本地Worker、无XCom固定输入权威。
- `templates/databricks/overseas_cdc/cloud_schedule.py` + `sql/cloud_schedule_slot_mysql.sql`：独立执行槽位，slot key只取DAG/Run身份，变化hour/schema_hour/deployment必须冲突；canonical原始输入和binding持久固定，重试/clear读取原slot而非重新生成Job。先slot，再INTENT/物理租约，再远程HTTP；提交超时同token恢复，不fresh-run/cancel/repair，不自动删除slot/失效租约。
- `templates/databricks/overseas_cdc/cloud_runtime.py`：**明确UNWIRED**。独立批准deployment/release registry、Airflow3 Connection.get/Secret Backend、TLS DictCursor MySQL、SDK OAuth、S3Hook、InputAuthority的实际schema ingestion/覆盖/baseline/immutable-input publication均待实现/真实验收。不能通过改布尔开关上线。

本轮关闭R42–R44：
1. 同DAG Run变更readiness可能绕过原binding创建新Job：新增持久slot；retry恢复固定输入，变化拒绝。前置两run复现是synthetic假callback，不是真实提交。
2. done尚不存在没有等待路径：固定前仅head_object精确404返回pending，Airflow继续等待，不SKIP/空成功；403/未知错误仍失败，固定后done消失失败关闭而非重建输入。
3. schema capture/publication期间目录变化仍可能写slot：capture后重新校验业务/schema目录，变化不固定、不提交。该检查**不是原子publisher freeze证明**；真实writer重查/冻结/版本仍PENDING。

Cloud remote SUCCESS只到REMOTE_SUCCEEDED，不完成业务、不释放物理租约。最终`verify_and_publish`目前**必定失败关闭**，拒绝legacy callback digest/VERIFIED冒充认证发布；I03/G9仍缺authenticated artifacts+physical commits+quality+business publication。全链路不可验收且当前不应部署运行。主方案优先Job dbt Task不被本候选自动替换，远端写前guard接线与compute/成本还需决策和验收。

官方固定tag Airflow3.4.1源码S7/S8/S9已HTTP200保存，确认`airflow.sdk`导出BaseSensorOperator/PokeReturnValue/Connection、reschedule语义和Connection.get接口；源码可读不是安装BOM/DAG import/serialization/真实Cloud运行通过。采购版本不能从当前latest文档直接推断。

逐项证据：`docs/review_evidence_20261214/template_review_local_result.json`、registry、`round23_evidence_notes.md`（含测试fixture缺陷解释）、`dag_slot_before_fix.json`、`capture_drift_before_fix.txt`和`airflow_341_http_result.json`。静态报告只校验源码/关闭项/本地证据一致性，exit0不表示生产验收；review checker exit2仍代表localPASS/NOT_ACCEPTED。

架构基线不变：CDC→Kafka→S3；业务Parquet；S3 Landing→ODS(binlog)→ODS(数仓/旧DWD)；无STG、两Delta Managed；小时加载；业务/schema同目录单done，由Airflow检测；不感知cdc-manager readiness。独立schedule slot是**执行恢复元数据**，不是数据就绪表，也不修改共享schema元仓设计。


## 第24轮复审：无效配置副作用前置阻断（历史检查点）

**24轮；268项默认回归PASS，0 failure/error/skip；45项CLOSED_LOCAL；额外14项真实依赖离线case内容/新鲜度PASS。I01–I07未关闭，G1–G10全部PENDING；NOT_ACCEPTED。** 第23轮统计保留为历史。

R45复现：无效metastore UUID、空target、大小写alias重复target均先调用InputAuthority schema capture/publication再拒绝，三个synthetic authority调用不应发生。准备阶段现在先构造并验证物理JobBinding（占位digest仅静态验证，不落库/提交），然后读取slot/S3/schema。修复前`invalid_binding_before_fix.txt`与最终逐测试报告分别保存；R45已本地关闭，真实schema ingestion副作用/事务/权限没有验收。

最新全量268与targeted26均通过；静态UTF8/AST/关闭项映射/源码指纹一致性单独验证。远程Cloud candidate与runtime/authority/publication missing边界不变，仍无可上线Cloud闭环，不宣布无已知未关闭缺陷验收。


## 第25–30轮复审：Cloud组装、严格TLS与验收证据完整性（历史检查点）

**第30轮：298项默认回归PASS，failure/error/skip/expectedFailure/unexpectedSuccess均为0；51项CLOSED_LOCAL。另19项真实依赖离线case单独校验内容/源码新鲜度PASS，不计入298。I01–I07未关闭，G1–G10全PENDING，总体NOT_ACCEPTED。**

- 第25–27轮：新增`cloud_assembly.py`固定RuntimeSpec、task-time Airflow3 Connection.get、最小Connection/端点契约、区域校验、资源context；assembly必须固定DAG/时区。`mysql_tls.py`使用CA摘要、真实SSLContext、hostname/CERT_REQUIRED/TLS>=1.2、认证前检查服务端SSL capability，并在中断时关闭连接。依次执行20/21/22项targeted tests，第27轮290项默认回归PASS；不是Cloud接线/真实TLS或MySQL验收。
- 第28轮：验收检查器自身6个失败subcase复现后修正。skip/expectedFailure、关闭项没有实际PASS、重复发现项、缺失闸门或手填PASS闸门均不能得到localPASS；合法的I项未关闭/真实闸门PENDING仍允许localPASS，但总体始终NOT_ACCEPTED。4项targeted及294项默认回归PASS。
- 第29轮：旧本地Worker仍使用`ssl={'ca': ...}`，绕过严格适配器；改为复用严格TLS，要求可信启动配置提供`CDC_SCHEMA_MYSQL_SSL_CA_SHA256`，CA内容不匹配/缺少摘要在连接前失败，session初始化失败清理并脱敏。3项targeted及297项默认测试PASS；综合检查器因过期Parquet报告返回exit1，保留该失败证据，没有手改指纹。
- 第30轮：本地Worker S3客户端在成功、目录失败、MySQL失败、任务中断4种退出路径均未关闭，已用资源wrapper/finally修复。4项targeted PASS。初次298项全量有一个旧静态wiring测试仍只读取`run`包装函数导致失败；调整为检查未改变的`_run_with_s3`业务体，行为测试独立覆盖wrapper，之后298项全量PASS。重新实际执行PyArrow报告；MySQL5项离线报告加入统一新鲜度校验，额外case总数19。

新增本地关闭R46–R51：TLS认证前拒绝、assembly DAG/时区固定、connect中断清理、验收判定完整性、旧Worker TLS/session错误处理、Worker S3退出清理。修复前后报告/逐测试PASS、轮次及范围见registry和`round30_evidence_notes.md`。

### Cloud交付边界仍未闭合

`cloud_assembly.assemble`仅是连接/资源组装候选，**没有独立批准runtime/release bootstrap registry，没有真实InputAuthority的schema ingestion/覆盖/基线/不可变输入发布**。`cloud_runtime.services`仍UNWIRED，DAG未注册且默认暂停，publish gate仍失败关闭。来自DAG conf/XCom/同一文档的自声明SHA不能成为批准来源；不能以布尔开关替代实现或批准。

远程写前guard/启动握手、认证task artifacts/physical commits/质量与业务发布闭环、真实迁移/并发/权限/费用验收仍缺。单一Git Python writer是另一个未验收候选，不自动取代优先Job dbt Task主方案；必须选择并接线等效逐写入guard及验证compute/成本。远程SUCCESS不释放租约，不自动cancel/repair/fresh-run/TTL解锁。

### 证据等级

新增官方S10：PyMySQL固定tag v1.1.2源码HTTP200，内容与隔离安装的client一致。真实client的5个离线case使用synthetic server capability/禁网，只证明认证前检查/SSL请求顺序/错误清理等本地行为；**没有TLS握手、证书身份/轮换、真实MySQL或Cloud Secret Backend验收**。本轮web工具未返回可用内容，不声明新增Airflow/Databricks官方兼容性通过。历史官方能力核验与实际BOM仍分离。

最新证据：`docs/review_evidence_20261214/template_review_registry.json`、`template_review_local_result.json`、`final_static_result.json`、`mysql_tls_offline/mysql_tls_offline_result.json`。review exit2=localPASS/NOT_ACCEPTED，exit1=本地测试/台账/离线证据失败；静态exit0仅本地一致性，不表示上线验收。

架构基线保持：Airflow3计划采购Cloud；CDC→Kafka→S3业务Parquet；S3 Landing→ODS(binlog)→ODS(数仓/旧DWD)，无STG、两Delta Managed；小时调度；业务/schema同数据目录单done，由Airflow检测，不感知cdc-manager readiness。独立执行台账/slot不是数据就绪状态表，不修改共享schema元数据草案。

## 第31–32轮复审：完整回归声明、源码覆盖与内存TLS（历史检查点）

**第32轮：305项默认回归PASS，failure/error/skip/expectedFailure/unexpectedSuccess均为0；53项CLOSED_LOCAL。另28项真实依赖离线case单独校验内容/源码新鲜度PASS，不计入305。I01–I07未关闭，G1–G10全PENDING，总体NOT_ACCEPTED。**

| 轮次 | 可复现问题/实际验证 | 修订及结果 | 边界 |
| --- | --- | --- | --- |
| 31 / R52 | 验收器只检查主regression，忽略additional_regressions；修复前6项targeted产生10failure/2error | 每个附加声明必须是非空规范ID、无重复且实际PASS；报告记录全部附加结果；静态校验交叉核对完整test_outcomes，缺失/SKIP/失败subtest/重复结果均拒绝。7项targeted与301项默认回归PASS | 不认证生产证据，不授予ACCEPTED |
| 32 / R53 | 临时移除报告全部source_sha256后静态检查实际返回exit0/PASS，复核后恢复原报告 | review/static共享确定性源码清单，要求非空、精确覆盖；缺少/额外/过期/无效指纹拒绝。4项targeted与305项默认回归PASS；相同负向实际exit1/FAIL，67项源码缺失被检测，原报告字节恢复 | 本地内容一致性，不是防篡改或认证审计 |
| 32 / TLS追加证据 | 真实OpenSSL MemoryBIO+临时PKI执行9项禁网验证 | TLS1.2/1.3与应用数据；wrong hostname、untrusted CA、expired/not-yet-valid拒绝；TLS1.1-only不协商；真实PyMySQL parent+mock wrap_socket桥接验证认证仅在已验证TLS后发送，错误hostname仅32-byte SSL request无auth。9项PASS，网络尝试0 | NO实际SSLSocket、真实MySQL认证、部署CA/轮换、Cloud身份；不关闭任何G闸门 |

修复前后报告、逐测试PASS及范围见`round32_evidence_notes.md`、registry、`round32_final_regression.txt`、`final_static_result.json`。额外28项=原19项+9项MemoryBIO；仍独立于305默认tests。首个TLS执行因Windows sandbox临时目录权限失败，失败日志保留；获准重跑后9项PASS，不将权限失败记录改写为成功。成功运行自动清理其临时证书/私钥；此前失败留下的指定空目录已检查没有文件，没有保存测试私钥到证据。

官方S11为Python ssl文档只读HTTP200，保存`python_ssl_reference.html`与SHA，供核对MemoryBIO/SSLContext接口。当前web工具仍无可用结果；不声明本轮完成新的Airflow/Databricks版本兼容性核验。S10与S11文档/源码可读不等于供应商BOM或真实集成通过。

**未关闭交付项保持不变**：独立批准bootstrap/runtime registry，InputAuthority的schema ingestion/覆盖/基线/不可变输入发布，远端启动握手/逐写入guard，认证artifacts/physical commits/质量/业务发布验证均仍缺。`cloud_runtime.services`仍UNWIRED、Cloud DAG默认暂停且未注册、publish失败关闭。真实MySQL迁移/并发、S3 publisher冻结、混合Schema保真、基线及成本/回滚待实际集成。不会以开关、自声明digest、远端SUCCESS或本地绿色替代这些闸门。

架构不改：Airflow3计划采购Cloud；CDC→Kafka→S3业务Parquet；S3 Landing→ODS(binlog)→ODS(数仓/旧DWD)，无STG、两Delta Managed；小时调度；业务/schema同数据目录单done，由Airflow检测，不感知Manager readiness；不修改共享schema元数据草案。

## 第33轮复审：事务异常与不确定会话关闭（历史检查点）

**第33轮：310项默认回归PASS，failure/error/skip/expectedFailure/unexpectedSuccess均为0；54项CLOSED_LOCAL。另28项真实依赖离线case内容/源码新鲜度PASS，独立于310。I01–I07未关闭、G1–G10全部PENDING，总体NOT_ACCEPTED。**

新增R54：共享DB-API `transaction`在业务/commit失败后调用rollback；若rollback再次失败，原始异常（包括KeyboardInterrupt）被覆盖，连接未关闭。修复前`transaction_cleanup_before_fix.txt`实际5项targeted中4个failure（包括close失败子项）。修订后rollback失败尝试关闭会话，cleanup异常不覆盖原始错误/任务中断；rollback成功保持原行为。commit结果不确定仍抛出原错误，不重试、不解锁，不视为已回滚或已提交。`transaction_cleanup_after_fix.txt`实际5项PASS。

`contracts.py`变更使Parquet与release离线报告过期，`round33_stale_evidence_regression.txt`实际310testsPASS但综合exit1/localFAIL，正确拦截两份旧证据。实际重跑`validate_parquet_local.py`（3case）与`validate_release_offline.py`（3case）后才恢复，不手改摘要。最终`round33_final_regression.txt`综合exit2=localPASS/NOT_ACCEPTED；`final_static_result.json`只验证本地AST/UTF8/whitespace/完整关闭项回归映射/精确源码覆盖。

本地DB-API fixture不证明InnoDB死锁、真实断网commit结果、恢复或远端租约正确性。I02与G7等不关闭。第31–32轮TLS9case仍仅MemoryBIO/mock socket/临时PKI，不能替代真实SSLSocket/MySQL/Cloud验收。具体证据见`round33_evidence_notes.md`；Cloud registry/InputAuthority/远端guard与认证发布缺口保持，DAG未注册/暂停、publish失败关闭。没有无已知未关闭缺陷验收结论。

## 第34轮复审：本地source_lock获取/释放异常（历史检查点）

**第34轮：316项默认回归PASS，failure/error/skip/expectedFailure/unexpectedSuccess均为0；55项CLOSED_LOCAL；另28项真实依赖离线case单独计数PASS。I01–I07未关闭，G1–G10全部PENDING，总体NOT_ACCEPTED。**

新增R55：本地原型source_lock的RELEASE_LOCK未检查返回结果；获取/释放异常会暴露backend诊断，释放失败可覆盖原始业务错误/KeyboardInterrupt，未关闭不确定会话。修复前`source_lock_before_fix.txt`实际9项targeted中4failure；首次释放修订后9项PASS，继续检查获取异常的`source_lock_acquire_before_fix.txt`实际11项中2failure。最终获取/释放均仅接受dict中的int1（不接受bool/NULL/0/string），失败尝试关闭连接，不yield/retry；body错误/中断原样保留，body成功而release失败则脱敏失败，release自身任务中断传播。`source_lock_final_after_fix.txt`实际11项PASS（6项source_lock+5项transaction）。

再实际重跑PyArrow3case和SDK release3case，保持证据新鲜度；全量316PASS、静态一致性PASS。此处关闭会话不是持久Cloud目标租约解锁，也不证明真实MySQL释放锁/网络恢复。不得根据本地GET/RELEASE成功或关闭会话而释放Cloud run leases。证据见`round34_evidence_notes.md`、registry、`round34_final_regression.txt`与`final_static_result.json`。Cloud runtime仍UNWIRED/暂停，InputAuthority/远端guard/认证物理提交与发布闭环、全部真实集成闸门保持未关闭。

## 第35轮复审：离线证据的固定源码覆盖（最新检查点）

**第35轮：318项默认回归PASS，failure/error/skip/expectedFailure/unexpectedSuccess均为0；56项CLOSED_LOCAL；另28项真实依赖离线case内容/源码新鲜度PASS，独立于318默认tests。I01–I07未关闭，G1–G10全部PENDING，总体NOT_ACCEPTED。**

新增R56：离线检查器此前仅验证报告自行选择的非空source_sha256。实际临时删除Parquet报告5个实现文件指纹，仅保留验证脚本指纹，仍接受PASS（`partial_offline_sources_before_fix.json`）；finally恢复原报告。负向targeted9项中11failure（`offline_coverage_before_fix.txt`）。修订为每类离线证据固定必需源码清单，要求规范workspace-relative路径、非空、无重复和精确覆盖；缺少/额外/无效清单均拒绝。修复后9项targetedPASS；同一部分覆盖负向实际REJECTED、原报告字节恢复。六类离线证据均按固定清单验证，28case通过。

清单由已复核的本地registry显式记录，不从待验证报告推导；本地registry/报告仍可被修改，**不是独立批准来源或防篡改认证证据**。该修订不关闭任何真实集成闸门，也不填补Cloud运行时registry/InputAuthority/远端guard/认证物理提交与发布闭环。最终证据`round35_evidence_notes.md`、`round35_final_regression.txt`、`template_review_local_result.json`与`final_static_result.json`；review exit2表示localPASS但NOT_ACCEPTED，静态exit0仅本地一致性。


### 第37轮候选补充：固定slot / remote startup

- `overseas_cdc/cloud_schedule.py`：prepare复用、freeze返回、poll均核验同一HourlyRequest/完整runtime binding；不再接受foreign或替换内容。
- `overseas_cdc/remote_release.py`的`RemoteStartupGate`与`mysql_run_store.py`的`assert_startup_owner`：只读等待Airflow登记原run_id。INTENT不授权写；只有原始RUNNING API身份+全租约归属+精确SUBMITTED才startup-ready。
- 候选没有生产entry/Cloud接线；不是新的调度器或readiness表。后续接线必须在每次写前重新执行RemoteWriteGuard；不能用startup-ready、token/SHA、布尔开关或远端SUCCESS代替认证物理提交/质量/发布。
- 详见验收文档第36–37轮，以及`test_remote_startup.py`的12项synthetic回归；真实G7/G8/G9仍PENDING。


Startup等待预算是合作式monotonic deadline，不是强制中断阻塞I/O/进程的硬超时：后端调用晚于deadline返回时结果会被拒绝，但候选不能保证调用在300秒内返回。部署仍须固定REST/MySQL timeout与任务/进程终止边界并真实验证；所有超时/终止不得自动释放租约。deadline期间远端SUCCESS也不能代替最后prewrite、commit/质量/发布校验。

### 第40轮工程复核补充（非官方兼容性/Cloud验收）

第38–40轮补齐固定Schema capture、加载与数仓进度的来源/严格版本/完整已演进快照/PK/目标保留超集校验，以及编码Schema JSON重复member和非有限数值拒绝；publish前enabled必须为严格整数1。保留target type override，不用内容校验替代physical verification、Schema覆盖或认证InputAuthority。357默认回归、61项CLOSED_LOCAL及28离线case仅本地证据；初始失败和stale证据拒绝均留存，受影响Parquet报告已实际重跑。见验收文档第38–40轮和`round38_40_evidence_notes.md`。I01–I07/真实G1–G10未关闭，overall NOT_ACCEPTED；Cloud仍UNWIRED/paused、publish fail closed。Airflow3 Cloud、小时调度、同目录done/Parquet、双ODS Managed、国内共享Schema设计、无cdc-manager readiness保持不变。

### 第43轮工程复核补充（非Cloud/官方兼容性验收）

第41–43轮新增`schema_input.py`固定A/V/C内容投影与校验，Cloud首次prepare和持久slot恢复/poll逐次校验request/config/readiness/source/physical-target绑定；不再接受任意Schema JSON或rehashed非法slot提交。已消费V须保留完整prior verified snapshot；V0不声明旧验证内容；builder规范化无ORDER BY历史返回顺序。378默认回归、64项CLOSED_LOCAL、28项离线case仅本地证据。该模块不实现Schema ingest/覆盖/基线/publisher freeze/immutable input publication或认证InputAuthority；Cloud UNWIRED/paused、publish失败关闭，I01–I07及G1–G10不关闭。原Airflow3 Cloud、小时调度、同目录done/业务Parquet、双ODS Managed、国内共享Schema设计和首选dbt Task保持。详见验收文档第41–43轮及逐项证据。

### 第44–46轮后续工程审核（不增加官网兼容性声明）

新增 fixed readiness CONTENT validator 接入 controller 首次capture前和persisted resume/poll，拒绝 arbitrary/rehashed无效回执；实际目录检查与回执复用literal data key策略，固定DirectorySpec拒glob/控制字符root与空白/控制bucket。第46轮398默认tests、67CLOSED_LOCAL、另28离线case内容/新鲜度PASS。详见审核验收文档与`docs/review_evidence_20261214/round44_46_evidence_notes.md`。受影响Parquet验证实际重跑，不仅编辑摘要。

不新增Landing manifest/control文件；仅内容校验，不认证S3冻结/对象版本/publisher/覆盖/基线。完整InputAuthority、独立runtime bootstrap、首选dbt Task/远端入口/认证commit+quality+publish与真实Cloud仍缺；I01–I07OPEN、G1–G10PENDING，总体NOT_ACCEPTED。web未有可用结果，不声明新兼容性确认。

## 第47轮增量复核：首选 dbt Task release 内容候选

新增 `DbtTaskRelease` 单 scoped blocking build 的固定 Git/SQL Warehouse/独立 CLI compute/Run As/参数/依赖/超时与 original GetRun/resolved commands 内容校验；修复实际 compute/依赖/超时漂移未被拒绝的 R68。16项专项通过，真实 SDK0.63.0禁网模型 roundtrip另3 case通过。完整可信SQL/vars hydration、多阶段演进→ODS→数仓、逐写guard、认证artifacts/physical commits及publish仍缺，Cloud controller/assembly不接受本release、runtime仍UNWIRED。不能以内容候选替代完整主链路。

官网 dbt Task 文档本轮只读HTTP200保存，确认区分CLI compute和SQL Warehouse及RunAs权限/固定adapter版本建议；不等于采购Cloud与候选SDK/dbt版本兼容性或真实运行通过。正式结果和逐项边界见 `docs/review_evidence_20261214/round47_evidence_notes.md`。I01–I07未关闭、G1–G10全部PENDING，总体NOT_ACCEPTED。

## 第48轮增量：两阶段内容计划（未接Cloud）

新增 `dbt_load_plan.py`：固定input及逐文件footer/物理列序生成ODS(binlog)/ODS(数仓)两stage SQL/vars，空小时不skip；所有baseline flags保持false，guard清单不是执行证据。R69空小时静态配置绕过已本地修复；15项专项PASS，真实dbt1.10.15禁网compile6case PASS，不执行SQL。429项全量/69closed/8类37offline与静态证据见 `D:/program/databricks-cdc/docs/review_evidence_20261214/round48_evidence_notes.md`。I01–I07及G1–G10仍未关闭，不授予部署或验收。

## 第49轮增量：逐次写前完整内容契约（非认证/部署）

`RemoteWriteGuard`每次check在API/lease前调用独立request/directory及readiness/schema完整validator，缺context/重哈希非法输入失败关闭，支持首选scoped dbt release。R70本地关闭；14专项/443全量/70closed、8类39offline PASS。依然未接真实dbt materialization或Cloud，完整输入认证/冻结/覆盖/baseline/physicalfencing/业务publish及G1–G10必做。正式证据见 `D:/program/databricks-cdc/docs/review_evidence_20261214/round49_evidence_notes.md`。

## 第50轮增量：materialization写前边界与严格baseline布尔

- 修订前真实安装dbt1.10.15宏引擎9个negative case中6个FAIL：缺guard/CLI自授回执/空小时仍进入main statement；数仓整数1和浮点1.0被宽松`== true`接受。仅statement boundary recorder，没有执行SQL。
- `cdc_replace.sql`在时区/ANSI设置后、唯一main写语句之前不可选地调用`cdc_remote_prewrite(target, sql, mode)`；bundled宏明确UNWIRED且无条件raise。不能用var/config/摘要/receipt/startup成功绕过；严格`is sameas true`拒1/1.0/string/false，但true本身也不是完整baseline证据，仍被未接线guard阻断。
- **安全入口已封住，不是可用集成已实现。所有bundled dbt materialization加载（包括local_prototype）目前被拒绝。** 必须通过独立批准的真实adapter/entrypoint完成可信输入hydration、每次GetRun/lease/固定Schema/物理目标核验、S3冻结、baseline/全ODS build+tests barrier，不能删掉边界或加boolean开关来上线。Cloud controller/assembly/runtime仍未接通首选dbt路径；publish失败关闭。
- 修订后真实dbt宏引擎9case PASS，4专项/447默认tests PASS；实际禁网parse/compile4case与load-plan compile6case、SDK Python/dbt各4case重跑PASS；9类48offline内容/独立源覆盖/新鲜度PASS。编译不是materialization/Delta SQL或quality执行。沙箱内线程池WinError5保留，按权限流程重跑真实线程池，不mock绕过。
- R71/R72只CLOSED_LOCAL。证据：`D:/program/databricks-cdc/docs/review_evidence_20261214/round50_evidence_notes.md`。I01–I07OPEN、真实G1–G10PENDING，总体NOT_ACCEPTED。Airflow3 Cloud、小时调度、业务Parquet、同目录单done、无STG、双ODS UC Managed及国内共享Schema设计保持。本轮web未取得可用官方结果，不新增版本兼容认定。

## 第51轮增量：dbt单表内容桥接与完整SQL复核

- `dbt_stage_input.py`从独立固定FrozenPlan、目录、每对象footer、物理target观测重建exact load-plan，再精确选一个source/model；完整vars绑定Job摘要和parent/task身份，不接收caller SQL、不打开baseline。
- 复现R73：原compile validator用`endswith`，前置额外语句仍能通过。改为完整reviewed模型注释包装和SELECT的精确内容校验，只容许首尾空白，不采用suffix/substring授权。真实dbt1.10.15六case使用完整hydrated vars编译核对，未执行Delta或质量SQL。
- read-only `check_stage_prewrite`校验完整vars、backtick target、compiled SQL及独立request/directory后，每次调用RemoteWriteGuard；CLI extra批准标志、数字冒充false、跨source target、远程漂移、terminal和丢lease都不能借正确SQL绕过。13项专项测试使用synthetic API/SQLite，不是真实MySQL或Cloud。
- 该模块尚未被bundled macro/已安装adapter、Databricks dbt CLI hydration、Cloud controller/assembly调用。release命令仍只携带固定摘要，不携带SQL/target；不能直接运行现有模型。默认`cdc_remote_prewrite`仍UNWIRED拒绝所有materialization，完整历史认证、全ODS tests barrier、真实commit/artifacts/publish仍需实现并通过G1–G10。
- 第51轮证据见`review_evidence_20261214/round51_evidence_notes.md`（README对应工作区docs）；总状态NOT_ACCEPTED，不能宣布无已知未关闭缺陷验收。官网web未返回可用正文，未新增兼容性结论。

## 第52轮增量：独立adapter安装及dbt调用路径候选

- 新增`templates/databricks/dbt_adapter_candidate`独立Python wheel：profile type为`overseas_cdc_candidate`，依赖原Databricks adapter，不改stock adapter或factory；固定dbt-core/dbt-databricks1.10.15，打包content modules及独立example project。
- 实际wheel安装到工作区隔离目录，验证dbt plugin factory发现、独立credentials/connection type、真实RuntimeDatabaseWrapper暴露`@available`方法。example models只从固定CLI身份调用`cdc_hydrate_stage`获取target/SQL，CLI不携带SQL/target/批准flag/运行时module；6项默认专项与20个真实依赖case通过。
- 真实dbt compile使用validator内部限定synthetic runtime，覆盖nonempty/empty/mixed+transient/multi/warehouse，核对完整模型包装SQL与物理relation；API/lease仅在read-only prewrite时复核。缺runtime的真实compile明确失败，正确内容prewrite后也无条件拒写；真实宏引擎验证即使hook返回，example materialization仍拒绝且无SQL写语句。
- 这只是adapter调用路径内容候选，不是完成的生产guard。runtime registry仍UNWIRED，不从CLI/env导入或选择backend；未实现输入认证/S3freeze/真实schema/baseline/barrier/commit fencing/artifacts/publish。现有bundled project与DbtTaskRelease未切换该profile/project，Cloud controller/assembly未启用，真实Job dbt Task生成profile/自定义adapter兼容必须在采购BOM与G1/G6/G8核查，不能用本地CLI结果代替。
- 本轮没有将新增候选能力登记为已关闭完整集成问题：CLOSED_LOCAL仍73。真实G1–G10全部PENDING，I01–I07 OPEN，总体NOT_ACCEPTED；证据见第52轮记录。官网web未取得可用结果，不新增官方兼容声明。

## 第53轮增量（2026-12-15）：候选 blocking tests 打包与编译闸门

独立 adapter 候选 0.1.1 补齐四个 error-severity singular tests：两个 ODS(binlog) 与两个 ODS(数仓)。hour/primary_keys 由固定CLI runtime hydration取得，另一stage显式禁用；没有让caller携带SQL/目标/质量批准。真实已安装wheel的dbt compile验证精确选中模型及两个测试、依赖、物理relation、固定keys/hour与无未展开Jinja。修复R74仅指候选文件/打包/compile缺口，不是SQL Warehouse测试执行或全ODS barrier。原release/Cloud不启用候选；默认runtime/materialization仍UNWIRED拒绝，G1–G10未通过，总体NOT_ACCEPTED。正式结果见第53轮evidence notes和回归报告，历史统计保留。

## 第54轮增量（2026-12-15）：多表小时 Job 任务图内容候选

新增独立 job_workflow_candidate：Airflow完成业务/Schema各自目录done检测与schema_ingestion/fixed A-V-C准备后，Job候选执行schema_evolve→每表ODS(binlog) blocking dbt build→所有ODS build ALL_SUCCESS→每表ODS(数仓) blocking build。实际Jobs SDK roundtrip验证双表五任务图、完整依赖/compute/版本/CLI与manual profile内容；逐表artifact不能借全局target allowlist接受别表结果。profiles_directory模式不混入自动warehouse_id/catalog/schema，profile固定SQL Warehouse host/id/catalog/schema并仅引用RunAs的DBT_ACCESS_TOKEN；官网customprofile支持、私仓依赖安装和注入行为仍须P0，SDK shape不证明执行兼容。schema_entry/runtime仍UNWIRED，现有Cloud assembly/controller不启用此release；没有真实演进、Delta写入、全ODS质量执行或发布证据，G1–G10仍PENDING，整体NOT_ACCEPTED。12项专项+6项真实SDK/synthetic内容case范围单独记录。


## 第55轮：整次 Job 内容核验与 release 序列化隔离

R75：修改WorkflowRelease.document返回的嵌套字典会改变固定源target/digest，已本地复现并改为asdict深复制快照。新增verify_completed_content：精确完整任务集合、唯一parent/task id、original attempt/history、Git used_commit、ONE_TIME、每任务成功、全ODS依赖、compute/libs/timeout与resolvedCLI，以及每表blocking build和独立invocation全覆盖。真实SDK0.63.0 Run roundtrip及synthetic artifacts，不是实际远程执行。完整history字段/SDK空数组省略需真实P0；不证明写授权、质量SQL、baseline/freeze/physical fencing或publish，现有Cloud/adapter runtime仍未接线，schema_entry仍UNWIRED。详见round55_evidence_notes.md。


## 第59轮：小时 Workflow Cloud 候选接入及 R79 回归（2026-12-15）

- 显式 `assemble_workflow` 校验固定 release/config/CA 及完整多源→两类 ODS 映射，host 不符在 Secret 查询前拒绝；旧 assemble 不会自动消费 WorkflowRelease。
- WorkflowHourlyController 共享原有持久小时 slot、readiness 复验、lease 和同 token/original run 重试；固定 REST bridge 在接受成功前读取精确 JobSettings 与完整原始 GetRun。默认 services 不注册。
- R79 实际复现：全图轮询未校验已运行/成功下游的全部原始前置任务成功，两个失败 subtest 保存在 round59_cloud_before_fix.txt。修订为不依赖 selected task 的全图祖先检查；排队且仅已分配 id 不视为已执行。
- 本轮20项新路径专项及14项既有只读上下文专项PASS；534默认回归、79 CLOSED_LOCAL主/附加回归actualPASS；SDK workflow13case、installed adapter30case和六组真实dbt compile通过。所有依赖验证禁网；不是SQL Warehouse写入或质量执行。
- adapter0.1.5进入固定release字节，不覆盖0.1.4历史wheel。pip构建PermissionError、dbt线程池WinError5原日志封存后获准禁网重跑；未mock线程池。
- remote SUCCESS不代表质量/物理提交，仍不释放lease、不发布。FAILED内容拒绝后台账保守停SUBMITTED，可信失败恢复尚未实现；不能声称remote恢复闭环完成。
- Cloud供应商BOM、可信bootstrap/InputAuthority、schema入口、认证artifacts/quality/物理fencing/baseline/write/publish及G1–G10仍待实际集成。总体NOT_ACCEPTED。本轮官网工具未返回可用正文，不新增官方兼容性结论。
- 独立证据：[第59轮检查点](../../docs/review_evidence_20261214/round59_evidence_notes.md)；本地证据摘要不等于认证、不可篡改存储或采购验收批准。


## 第64轮：跨目标演进预检与最终复验（2026-12-15）

- 既有单target串行算法会先修改ODS(binlog)，后发现ODS(数仓)已知类型冲突；后target写后，前target的中间验证也不能代表全局最终状态。新增专项校正fixture后，原算法5项actual FAIL，日志保留。
- `DeltaTarget.preflight`只读允许缺表/缺列，但完整验证已有物理列；`verify`重新核验精确列集合、类型、表/业务列注释并保持该target物理列序；`reconcile_batch`是显式opt-in底层候选，所有请求detach/验证后再做所有target预检，逐target重读、每DDL前回调，再在所有DDL后逐target最终复验。CREATE仍USING DELTA且无LOCATION。
- 20项新专项与既有18项Delta预检均actual PASS。含后target已知冲突零DDL、每条CREATE/ADD/comment检查、部分失败原异常传播/重试幂等、两层不同物理业务列序、callback不能改变固定请求、最终漂移拒绝以及默认schema入口仍UNWIRED。合成describe/DDL不是live UC/Delta证据。
- 该低层API不自行选择FrozenPlan、不鉴权、不授予物理fencing、不读写latest/history/cdc_dwd_table/lease。回调返回不代表授权；可信Runtime必须独立建立身份、原始RUNNING任务/持续owner与物理写隔离。已知冲突预检不消除并发TOCTOU窗口。
- 下一步仍需可信首选schema执行器，从独立固定A/V/C与完整source→两target映射构建批次，完成全target复验后再发布固定V/显式C及复用cdc_dwd_table进度；禁止重新capture current latest或调用只接受已收敛源的旧capture_warehouse充作pending演进。Delta DDL与MySQL元数据不原子，部分失败不得发布或释放所有权。
- 保留单done同数据目录/Parquet/小时调度/无STG/两类DeltaManaged/Airflow readiness基线。仅本地修订，不宣布无已知未关闭缺陷。I01–I07 OPEN、G1–G10 PENDING。

## 第65轮：固定pending版本数仓进度候选（2026-12-15）

- `capture_warehouse_fixed`在DDL前只读现有cdc_dwd_table，接受独立固定pending A/V/C；`publish_warehouse_fixed`在两层完整列类型/注释内容匹配且binlog固定V已发布之后，仅推进该表evolved_schema_version。当前latest V+1不复制为V+1，未来history不消费，固定A之前/相同位置的pending history阻断。
- 不增加源/模式进度表，不放宽旧capture_warehouse/validate_warehouse及load屏障。配置停用、删除、变更、进度倒退/超前拒绝；同版本重试不重置。两target物理列序可不同，已发布binlog列序必须精确一致。
- 29新专项加22既有专项51实际PASS；660默认回归实际PASS。扩展测试的共享COLUMNS污染及FakeDb路由错误单独保留日志，不算产品缺陷；history非法容器的真实异常边界已修复为I/O前ContractError。实际schema publish→warehouse publish及部分失败重试仅为合成事务测试。
- 底层内容数组不是物理核验、完整覆盖、身份或fencing证明；Delta/schema/progress并非同一事务。可信运行时仍需全target最终复验、原始SUBMITTED持久owner、实际RUNNING身份及物理写隔离，默认schema/services/materialization继续fail-closed。
- 独立adapter0.1.11实际禁网build/install及受影响依赖离线回归必须封存；最终状态以round65_template_review_local_result.json、round65_final_static_result.json、round65_actual_recheck.json、round65_snapshot_validation.json为准。本轮官方search/open未取得可用正文，没有新增实时官方兼容性声明。
- I01–I07 OPEN、G1–G10 PENDING/null，目标ACTIVE，整体NOT_ACCEPTED；真实Cloud/Databricks/S3/MySQL闸门不得被本地回归替代。


## 第66轮：固定双层 schema 执行候选及完整发布集合屏障（2026-12-15）

- 新增显式opt-in `schema_execution.py`：固定全部source/cur配置预检，所有目标预检与逐DDL身份/owner复验，完整最终target复验后才发布固定V/C及现有cdc_dwd_table progress。SchemaIsolation只有抽象部署接缝，不提供真实物理隔离、可信bootstrap或写授权。
- R86扩展回归实际FAIL：后target返回无效业务列内容时前source metadata已提交；修复为完整集合publication_content校验/detach在任何metadata commit之前。失败/修复日志保留；32执行专项含V+1、late/future C、取消/repair/paging、partial DDL/progress retry、owner丢失和隔离异常。合成测试不替代真实鉴权/DDL/MySQL/fencing证据。
- 不做自动submit/adopt/release、latest重捕获、进度重置或默认入口接线。Delta/schema/progress并非一个事务，隔离退出或最终owner失败仍返回失败，即使已有局部提交。默认schema/services/materialization仍UNWIRED。
- 独立adapter更新0.1.12，实际禁网build/install及受影响真实SDK/dbt离线回归须封存。本轮官方search/open未返回可用正文，不新增官方兼容性确认。
- 最终本地数值以round66_template_review_local_result.json、round66_final_static_result.json、round66_actual_recheck.json、round66_snapshot_validation.json为准。I01–I07 OPEN，G1–G10 PENDING/null，目标ACTIVE，总体NOT_ACCEPTED；不得宣布无已知未关闭缺陷验收。


## 第67轮：同会话发布事务守卫（2026-12-15）

- R87：首批5测试均实际FAIL，schema/progress事务内owner失效/取消后当前事务仍可提交。显式执行候选现在要求ledger与演进元仓使用同一专用non-autocommit MySQL会话；cursor级守卫先锁ledger及全部有序lease，后锁metadata，逐发布写及提交前复验原始运行，守卫不begin/commit、不重领lease。
- before测试是分会话合成fixture；after改为同会话SQL路由与SQLite rollback，并扩展12项专项。只证明本地顺序/错误传播/回滚，不是实际MySQL锁、外部并发、鉴权或物理隔离证明。已提交的前source/schema不能回滚；Delta/schema/progress仍非原子事务。
- 远程GET仍有最后观察→commit的TOCTOU窗口，数据库锁不隔离Delta外部writer；真实MySQL锁顺序/死锁/连接失败/Cloud取消与SchemaIsolation须G4/G7/G8实测。多次GET会延长持锁时间，真实延迟与超时预算仍需闸门证据。旧publish调用默认不带守卫，不能作为受保护Cloud入口。
- 独立adapter升0.1.13，默认schema/services/runtime/materialization继续UNWIRED。I01–I07 OPEN，G1–G10 PENDING/null。官方网页本轮未返回可用正文，不新增官方兼容性声明，总体NOT_ACCEPTED。


## 第68轮：发布会话活动事务约束（2026-12-15）

- R88首批4项专项均真实FAIL：cursor在事务外/commit后仍可返回owner；自动提交连接与发布中事务提前结束未阻止成功。显式执行候选入口要求同会话idle、精确False的get_autocommit及有界整数server_status；每次cursor守卫要求活动事务位且非自动提交。不会自行关闭autocommit、恢复事务、重连或重领lease。
- 固定PyMySQL1.1.2实际OKPacket解码/BEGIN/COMMIT/ROLLBACK方法在合成协议下7case禁网PASS，扩展12项状态测试PASS。这是driver状态内容/传播证据，不是服务器身份/真实InnoDB锁/锁竞争/断线集成证据。
- 发布中提前commit可能已产生不可逆局部提交；测试仅证明其后拒绝写history/progress、不返回成功，不声称回滚已commit的真实MySQL内容。实际driver SELECT EOF状态新鲜度未证明；禁止任意SQL、implicit-commit DDL、同连接并发、自动重连。真实G4/G7/G8仍需独立实测，SchemaIsolation仍无默认真实实现。
- adapter候选0.1.14；默认Cloud/schema/runtime/materialization仍UNWIRED。I01–I07 OPEN，G1–G10全部PENDING/null，整体NOT_ACCEPTED。本轮官方网页未返回可用正文，不新增官方兼容性核验结论。


## 第69轮：锁定行同版本 Schema 内容复核（2026-12-15）

- R89：发布此前仅SELECT版本号，锁定行同版本源/已演进字段漂移时仍能刷新target_columns及提交history；9项专项初次有7项缺陷场景未拒绝（11个failure含子用例），2项合法场景PASS。修复后9项PASS。显式执行候选中物理核验后的漂移现于首次schema UPDATE前拒绝，不继续进度发布；已完成的Delta DDL不回滚。
- 改为锁定完整latest行并验证明确source identity/version；current.version==fixed V时比较源comment/PK/columns；current.evolved_version==fixed V时比较已发布comment/PK/columns。JSON数组先解码，NULL/空注释规范化；不把版本相等当作内容证明。latest V+1可有不同源内容，仍只发布固定V；同版本target物理顺序允许独立重新核验后刷新。
- 独立adapter候选0.1.15；本地内容检查不是来源认证/真实行锁/Delta外部writer隔离，不能使SchemaIsolation或Cloud入口可用。跨Delta/schema/progress非原子，GET→commit TOCTOU和真实锁性能仍需G4/G7/G8。默认Cloud/schema/runtime/materialization继续UNWIRED，I01–I07 OPEN、G1–G10 PENDING/null，整体NOT_ACCEPTED。本轮官方页面仍未返回可用正文，不新增官方兼容性核验结论。


## 第70轮：固定 history 发布复验与当前方案检查点（2026-12-15）

- R90：捕获历史C中的事件缺失、替换或读取异常，以前不影响后续标记和进度发布。新增18专项覆盖完整固定集合、源identity、严格ID/坐标、comment/PK/columns/DDL、捕获的event_id/event_ts及异常回滚。初次12专项中11个方法未拒绝（12个failure含子用例），修正后的扩展18专项PASS；候选在全部物理核验后丢失history，现于首次metadata UPDATE前拒绝，已完成的Delta DDL不回滚。
- 发布事务按ID排序锁定全部捕获history行，并在首次写之前复验实际捕获字段。不读取新history替代固定C；合法已应用行支持rowcount=0。event_id/event_ts仅在输入实际捕获时比较，当前HISTORY_FIELDS未捕获它们，不据此声明原始事件认证或完整原始事件绑定。
- R91：四份主方案的“最新检查点”曾仍为第65轮，四个新增回归均实际复现失败；首页现与registry第70轮及adapter0.1.16一致，历史章节保留。
- 默认Cloud/schema/runtime/materialization继续UNWIRED且fail-closed。内容校验不构成来源认证/真实MySQL行锁/物理SchemaIsolation/跨层原子性；真实锁、保留清理、死锁、权限及执行时序仍需G4/G7/G8/G10。I01–I07 OPEN，G1–G10 PENDING/null，总体NOT_ACCEPTED。本轮官网检索/open仍无可用正文，不增加官方兼容性核验结论。
- 实际默认回归、独立依赖安装/验证、静态检查及字节快照，统一参见`review_evidence_20261214/round70_evidence_notes.md`；本地证据不替代真实Cloud验收。


## 第71轮：进度审计与固定版本重试（2026-12-15）

- R92：现有国内cdc_dwd_table.updated_at带ON UPDATE，国内元数据文案要求进度写显式SET updated_at=updated_at。海外两处UPDATE原未保留，导致进度成功后旧固定配置重试可能误报变更。本轮两处均显式保留updated_at；last_evolved_at仍作为进度审计更新，真实配置修改仍拒绝。
- 新增10专项SQL形状/合成ON UPDATE回归；before为6failure/2error，after全PASS。覆盖固定/legacy成功重试、同版本只读、实际配置编辑拒绝、失败回滚及重试。合成效果不证明真实MySQL行为或锁，真实G10仍待验证。
- 默认Cloud/schema/runtime/materialization继续UNWIRED且fail-closed，I01–I07 OPEN、G1–G10 PENDING/evidence=null、总体NOT_ACCEPTED。物理隔离/受信入口/远程任务/真实提交仍须独立证据。官网open本轮未取得可用正文，不新增官方兼容性核验结论。
- 最终默认757测试、92 CLOSED_LOCAL、独立adapter0.1.17及12类107case结果以review_evidence_20261214/round71_evidence_notes.md及实际最终报告为准；本地通过不替代真实Cloud验收。


## 第72轮：原始Schema完整性与源快照审计（2026-12-15）

- R93：原valid_snapshot仅判CREATE/ALTER与非空列列表，缺名称/类型、重复大小写列、系统列、非法PK/已知属性仍可能进入latest。解析器对False/0/NULL等容器使用truthiness归一。现不筛列，不发明PK；畸形容器拒绝，缺失PK保留NULL，不完整可序列化事件只存history后报错，latest不修改。显式空PK仍允许，不等于数仓cur可加载；未知属性保持原样。18专项PASS。
- R94：latest.updated_at没有ON UPDATE，接受新结构/注释或同结构新坐标原未设置时间。两条UPDATE补UTC_TIMESTAMP(3)；新内容仍升version，同结构坐标推进不升version，普通重试/旧事件不更新时间，冲突回滚，不触碰evolved/target快照。8专项PASS。
- before/after原始日志、独立候选adapter0.1.18及实际783默认测试/94 CLOSED_LOCAL/12类107case结果统一见review_evidence_20261214/round72_evidence_notes.md。本地原始形状检查不证明完整性来源认证、实际Connector字段兼容或真实MySQL/Delta事务。
- I01–I07 OPEN、G1–G10 PENDING/evidence=null，总体NOT_ACCEPTED；默认Cloud/schema/runtime/materialization UNWIRED/fail-closed。官网open本轮未取得可用正文，不新增官方兼容性核验结论。

## 第73轮检查点

非文本DDL拒绝、UTC毫秒有界精确计算已补12项本地回归。候选adapter0.1.19仍UNWIRED/拒写；最终构建/回归/证据见`docs/review_evidence_20261214/round73_evidence_notes.md`，不证明真实Cloud/G1–G10。

## 第74轮：共享MySQL UTC会话

Cloud与Worker共享连接在严格TLS后设置 `+00:00`，核对SET OK的非autocommit/idle状态，并实际查询会话时区/autocommit；失败关闭连接且脱敏，中断保留。不会新增事务、commit、reconnect；Worker原防御SET保留。默认审计CURRENT_TIMESTAMP字段必须在真实非UTC服务器上补G8/G10证据，本地协议包不证明真实服务、锁或Cloud。第74轮完整证据见 `docs/review_evidence_20261214/round74_evidence_notes.md`。

## 第75轮：原始schema身份与库路由

原始`tableChanges.id`不再全局剥除引号或字符串强转；两组件逐一校验保守标识及成对引号，不支持/畸形身份在history SQL前拒绝。只有missing/NULL `databaseName`回退到合法`source.db`，显式False/0/empty等值拒绝；合法其它数据库继续过滤。合法unquoted/双引号/backtick的raw id保持国内event-id算法，不新增source.db与databaseName强制相等的兼容假设。真实Connector标识格式/多库路由及MySQL需补G4/G5/G10证据；保守不支持标识需显式政策，不能静默改名。完整证据见 `docs/review_evidence_20261214/round75_evidence_notes.md`，本地PASS不等于生产验收。

## 第76轮：固定 schema 列内容统一校验

R100：固定当前/已消费schema与已收敛加载不再接受ingestion判定为audit-only的畸形列属性。抽取既有valid_columns形状校验，共享至desired_columns与converged_schema；comment只允许text/NULL，optional严格bool，length/scale/position严格int/NULL且position>=1，type字段须text/NULL且至少一个非空。不能通过已收敛version相等、type override或retired列绕过，publish在SQL/commit前拒绝。未知vendor属性、合法NULL及原始快照保持，未改变DDL安全策略/类型映射范围，不证明实际源schema完整/真实Delta隔离。

9项合成专项、完整默认回归、独立adapter0.1.22 wheel和安装字节复验、12类111case（本轮实际重跑6类69case）见 `docs/review_evidence_20261214/round76_evidence_notes.md`。真实G4/G5/G6/G9需实际Connector schema属性、混合Parquet、Managed Delta和拒写/进度日志。Cloud采购/部署、InputAuthority、runtime、物理隔离与G1–G10仍未通过；本地PASS不是验收完成。

## 第77轮：Decimal 显式声明精确解析

R101：mysql_type不再用findall提取数字，避免负精度/负标度转正、尾缀/括号/多参数畸形表达式按元数据回退，以及DECIMAL(p)忽略p。完整解析DECIMAL/NUMERIC(p,s)与(p)，单参数scale=0；只有裸DECIMAL/NUMERIC可读取严格int的length/scale，仍执行Delta p<=38、0<=s<=p边界。表达式优先，已提供表达式不被无关元数据替换。显式reviewed override与原始columns_json/DDL audit-only策略不改变，未扩大到任意MySQL类型语法，也不证明真实Connector格式/投影兼容。

11项合成专项覆盖固定builder/反序列化输入、瞬态history与publish SQL/commit前拒绝；独立adapter0.1.23、默认836tests、101 CLOSED_LOCAL及12类111case（本轮重跑6类69case）详见 `docs/review_evidence_20261214/round77_evidence_notes.md`。真实G4/G5/G6/G9须核对采购BOM中的Connector Decimal格式、precision-only/bare metadata、Parquet decimal逻辑类型和managed Delta实际读写、拒绝/质量/进度证据。默认Cloud/runtime/schema仍UNWIRED，I01–I07及G1–G10未关闭，不能宣布验收完成。

## 已封存历史审核指针：第78轮（2026-12-15）

849项默认测试/102项CLOSED_LOCAL，13项Airflow小时输入专项通过；总体NOT_ACCEPTED，I01–I07 OPEN、G1–G10 PENDING，Cloud/runtime仍UNWIRED。上方第77轮及其他数字仅为历史检查点。R102关闭falsey非法conf静默选小时，并统一隔离local原型的allowlist、显式null和微秒检查；合法manual/backfill仍保留。当前证据见工作区docs/review_evidence_20261214/round78_evidence_notes.md与四份主方案。adapter0.1.23执行内容未改，沿用第77轮独立wheel；本轮README只更新审核说明，不冒充重新发布或新的运行环境兼容性认证。

## 已封存历史审核指针：第79轮（2026-12-15）

865项默认回归/103项CLOSED_LOCAL，16项static CLI专项通过；UNWIRED，I01–I07 OPEN、G1–G10 PENDING，NOT_ACCEPTED。通用static默认读取registry当前轮，支持显式--report且要求同轮；依赖source/fixture/artifact逐项内容复验与主report摘要完全一致，重跑依赖后须重跑主report。输出不得覆盖源/主报告/registry/依赖或历史checkpoint。adapter0.1.23执行包保持第77轮，不以README变更冒充新发布；当前证据见工作区docs/review_evidence_20261214/round79_evidence_notes.md。

历史命令示例（当前registry已前移，禁止写回历史report）：
```powershell
python -B templates/databricks/review_acceptance.py --output docs/review_evidence_20261214/round79_template_review_local_result.json
# runner exit 2 = 本地通过但NOT_ACCEPTED，exit 1 = 本地失败。
python -B templates/databricks/validate_static.py --output docs/review_evidence_20261214/round79_final_static_result.json
# 或加 --report docs/review_evidence_20261214/round79_template_review_local_result.json
```

上述exit0只证明保存内容一致性；不是Cloud认证或G1–G10验收。

## 已封存历史审核指针：第80轮（2026-12-15）

881项默认回归/104项CLOSED_LOCAL，16项S3预算专项；独立adapter0.1.24实际构建/安装，12类111case完整来源/内容/新鲜度PASS。UNWIRED，I01–I07 OPEN、G1–G10 PENDING、NOT_ACCEPTED。候选每小时目录200files/1GiB/20pages/1000entries，done预算前置、实际列表首次越界拒绝、严格分页完整性与持久receipt同策略；不使用MaxItems部分成功，不宣称真实S3容量或采购版本兼容。当前证据见工作区docs/review_evidence_20261214/round80_evidence_notes.md；历史wheel与snapshot保持原样。

```powershell
python -B templates/databricks/review_acceptance.py --output docs/review_evidence_20261214/round80_template_review_local_result.json
# exit2 = LOCAL PASS but NOT_ACCEPTED
python -B templates/databricks/validate_static.py --output docs/review_evidence_20261214/round80_final_static_result.json
```

## 历史审核指针：第81轮（2026-12-15）

主回归CLI仅允许当前registry轮次的canonical主报告路径，预检在发现/执行之前；strict registry JSON、非布尔正整数轮次、拒绝symlink/目录输出、同目录独占临时文件并原子replace，避免历史证据/模板/registry/依赖覆盖及hardlink截断。失败replace保留旧报告并清理自己创建的临时文件；不宣称恶意文件系统race或Cloud认证防护。14项输出隔离专项纳入实际回归。执行包未改，沿用第80轮adapter0.1.24独立wheel/安装，README和review CLI改变不是新执行版本。全部真实G1–G10仍PENDING、默认UNWIRED，NOT_ACCEPTED。最终统计/证据以docs/review_evidence_20261214/round81_evidence_notes.md与同轮主报告为准。

```powershell
python -B templates/databricks/review_acceptance.py --output docs/review_evidence_20261214/round81_template_review_local_result.json
# exit2 = LOCAL PASS but NOT_ACCEPTED; exit1 = LOCAL FAIL
python -B templates/databricks/validate_static.py --output docs/review_evidence_20261214/round81_final_static_result.json
```

## 第82轮：S3对象完整读取（不是生产验收）

- 修复单次read将短读的完整JSON前缀误当整个done、或Schema JSONL仅摄入首段的缺陷；初读、最终done身份核对、recheck与Worker schema_ingestion复用完整读取器。EOF前不提供任何输入；ContentLength存在时严格非布尔整数并核对实际字节；done64KiB、Schema最大16MiB、单次64KiB、最多1024次为固定保守候选资源策略，超限拒绝不截断成功。
- 成功与失败均关闭Body；read/close异常脱敏，KeyboardInterrupt保留。缺失ContentLength仅兼容历史本地fixture，不是生产GetObject/BOM通过、冻结、checksum认证或生产者已完成证明。
- R106的17项实际短读/尾随/长度/预算/关闭/控制器与Schema摄入专项纳入默认回归；执行内容改变，adapter候选版本统一0.1.25，独立wheel/安装与全量验证以第82轮最终证据为准，不改历史包。
- 2026-12-15已通过获批只读HTTPS取得botocore StreamingBody与AWS GetObject官方HTTP200正文：read(amt)至多返回amt字节，GetObject包含ContentLength。实际正文/摘要在round82_official_http.json；不是已安装botocore版本、真实网络、S3权限或G3通过证明。
- 最新证据：review_evidence_20261214/round82_evidence_notes.md。I01–I07 OPEN，G1–G10 PENDING、evidence=null；Cloud/runtime/authority/schema/materialization默认UNWIRED/fail-closed，总体NOT_ACCEPTED。

```powershell
python -B templates/databricks/review_acceptance.py --output docs/review_evidence_20261214/round82_template_review_local_result.json
# exit2 = LOCAL PASS but NOT_ACCEPTED; exit1 = LOCAL FAIL
python -B templates/databricks/validate_static.py --output docs/review_evidence_20261214/round82_final_static_result.json
```

## 第83轮：真实本地S3 SDK证据补强（不是真实S3/Cloud验收）

- 隔离安装固定候选boto31.40.76/botocore1.40.76及传递依赖，真实StreamingBody、Paginator与Stubber执行12case；socket连接阻断且网络尝试0。候选pin不是最新版声明、Cloud采购BOM或Airflow Amazon provider兼容认证。
- 实际短读到EOF/ContentLength/关闭、分页ContinuationToken、空schema小时receipt、HEAD404仅pre-freeze pending、HEAD403与HEAD后GET404拒绝、尾随done、第二次done变更、同长度ETag替换、分页403/重复token与预算前置均验证。旧R106单次read算法在实际安装SDK下12case中6FAIL；当前代码12PASS。没有新增产品缺陷编号，不能把故障数当作6个新问题。
- SDK关键实现文件与安装版本receipt复制到正式证据并做fixture哈希检查；不把合成Stubber响应称为AWS认证、真实GetObject、冻结或生产者完整性。真实G1–G10仍PENDING/evidence=null，I01–I07 OPEN，总体NOT_ACCEPTED。
- 执行模块未改，沿用第82轮adapter0.1.25wheel/独立安装，不为新增验证器虚增执行版本；最新主报告、13类123依赖case及封存复验以review_evidence_20261214/round83_evidence_notes.md为准。

```powershell
python -B templates/databricks/review_acceptance.py --output docs/review_evidence_20261214/round83_template_review_local_result.json
# exit2 = LOCAL PASS but NOT_ACCEPTED; exit1 = LOCAL FAIL
python -B templates/databricks/validate_static.py --output docs/review_evidence_20261214/round83_final_static_result.json
```

## 第84轮：真实Airflow3发行包离线接口审核（2026-12-15）

本轮隔离安装apache-airflow/core3.1.3、task-sdk1.1.3，以真实DAG/BaseSensorOperator/PokeReturnValue/CronDataIntervalTimetable/SerializedDAG执行四个批准非DST时区的DAG构建、序列化往返、小时区间→请求，manual双hour、非法conf在services前拒绝、missing done reschedule/过期timeout、backend失败、remote成功不发布与默认UNWIRED拒绝等16case。只有controller/TaskInstance最小上下文合成；包API未mock，socket connect全部阻断；仍无真实Airflow scheduler/DAGprocessor/executionAPI/Cloud、S3/Databricks/MySQL证据。

3.1.3/1.1.3是本次固定审核候选而非最新版/采购版本；依赖由当前resolver解析，全部版本见candidate_install_receipt.json，并非官方constraints或供应商BOM。Windows实际发出POSIX支持警告，不能据此声明Windows或Cloud部署支持。在线web工具本轮未返回可用文档内容；用实际下载发行包源码作接口证据，不声明完成新官方文档在线兼容性核验。

首轮15PASS/1FAIL源于验证器误把AirflowException当RuntimeError，模板实际正确拒绝非法conf；完整初始报告/fixtures/验证器源码保留round84_airflow_initial/。修正验证器精确异常类型并从sensor.poke验证进入services之前拒绝，不改产品代码、不虚增R107。执行模块未改，复用第82轮adapter0.1.25的wheel/独立安装。完整14类139cases内容/来源/fixture/artifact新鲜度进入主runner；I01–I07仍OPEN、G1–G10 PENDING/evidence=null，UNWIRED/NOT_ACCEPTED。详见round84_evidence_notes.md与同轮主报告。

## 第85轮：直接readiness请求绑定（2026-12-15）

R107：此前prepare/poll已校验固定request，但公开readiness未在首次S3 lookup前校验。直接请求不同deployment_digest、DAG、timezone或duck类型仍进入receipt；不能把后置内容失败等同前置拒绝。复用_request在readiness首行拒绝，legacy及多源Workflow继承生效，不改变小时路径、同目录done、Parquet、schema ingestion或Manager边界。

10项专项覆盖两类controller各4个非法请求与1个合法只读路径；旧源码8FAIL/2PASS、修订后10PASS，均为合成backend/SQLite，不是真实S3权限或Cloud认证。初始测试另有tuple/list预期错误造成9FAIL，原日志保留，修正测试后才用8FAIL作为产品复现。

执行模块变更，adapter0.1.26将独立重建/安装，不改历史0.1.25wheel或安装。五类完整test-tree来源清单纳入新test，workflow第22case实际执行10专项并核对PASS/count/noSkip；7类94case需本轮实际重跑，另6类42case仅完整保留证据新鲜度复验，总14类139case。正式主报告/静态/封存/独立复核为最终证据，不能以预检或摘要代替。

I01–I07 OPEN、G1–G10 PENDING/evidence=null，Cloud/runtime/schema/写入发布仍UNWIRED，NOT_ACCEPTED。未把修订变成审批、输入冻结、权限或生产验收通过。

## 第86轮（2026-12-15）

R108配置读取显式事务结束后再owner检查/Delta I/O；7专项PASS。adapter0.1.27独立wheel/安装，不改历史发行。主报告/依赖/封存以本轮实际文件为准；Cloud/runtime/schema仍UNWIRED，I01–I07 OPEN、G1–G10 PENDING，NOT_ACCEPTED。

## 第87轮修订（2026-12-15）

R109：schema_ingestion单次消费输入，逐条复制后记录unsafe状态；不再二次遍历耗尽生成器或提交后重判可变内容。审计历史仍短事务提交后报错，原始iterator/commit错误保留。11专项实际PASS；adapter0.1.28实际独立离线构建、安装PASS；全量回归与证据结果以第87轮主报告和notes为准。UNWIRED / NOT_ACCEPTED，不是Cloud认证或物理fence。

## 第88轮 schema GET 快照绑定（2026-12-15）

R110：Worker原型schema GET增加IfMatch，并在parse/ingest前校验已观察快照的key/size/ETag及完整EOF。ETag不是checksum/认证/version retention/producer freeze/physical fencing；逐文件与逐来源短事务仍可保留前序审计，不宣称全批原子。adapter候选包0.1.29，Cloud默认UNWIRED。15专项和实际boto3/botocore Stubber 5项增量仅为本地证据，不是S3/Cloud/MySQL集成，I01–I07/G1–G10未关闭。

## 第89轮原始Schema事件小时归属（2026-12-15）

R111：parse_records在数据库/tableChanges过滤前按显式schema_hour与timezone校验每条原始source记录顶层ts_ms；使用整数毫秒半开区间，避免极值时区转换溢出。Worker原型必须传递小时对；无context的兼容解析不授予就绪/覆盖权限。空变更、其他数据库同小时继续合法且不伪造Schema；错误小时在ingest前失败。schema_hour仍只是归属，不是source覆盖/producer freeze；不更改国内元仓。candidate adapter0.1.30，Cloud默认UNWIRED；17专项及S3 SDK新增5项仅本地证据。I01–I07 OPEN、G1–G10 PENDING/evidence=null。

## 第91轮：固定部署注册表与 workflow 接线候选

`approved_runtime_candidate.ApprovedRuntimeRegistry` 提供固定 active DAG/generation/runtime digest、撤销与半开有效期检查，完整 RuntimeSpec/WorkflowRelease/config/CA 预检后调用 assemble_workflow；资源获取后再次检查有效期，失败关闭资源且不自动释放台账租约。27项本地正负场景，不构成真实 Cloud 认证或物理 fencing。所有批准、bundle、clock、authority 和 dependencies 只能由独立受保护部署代码供应，不能来自 DAG conf/XCom/Variable/Connection 内容；本类不实现批准签发或当前注册表分发。旧注册表重放仍需平台防护，远程长期写入须另接逐写授权。默认 services、schema entry、adapter 写入及 publish 仍 UNWIRED，adapter0.1.31；I01–I07 OPEN、G1–G10 PENDING/evidence=null。


## 第92轮：固定小时 Schema 捕获候选（2026-12-15）

- 新增 `PinnedSchemaCaptureCandidate`，固定部署/DAG/timezone/config、目录、metastore 与完整 source→two-target scope；运行参数不能覆盖目录、target 或 isolation。构造输入必须来自独立保护部署，不接受 conf/XCom/Variables 自声明批准。
- 首先验证 readiness 内容与批次字节预算，在必需的 `SchemaCaptureIsolation.hold` 中重新检查真实目录与固定 receipt 完全一致；业务 `.parquet`、Schema `.json`，同目录单 `done.json`，无额外 Landing 控制文件或 Manager 就绪表。
- Schema 对象按固定列表与 IfMatch 完整读至 EOF；所有对象解析及原始顶层 `ts_ms` 的 schema_hour 归属验证完成、两类目录再复检后，才执行现有 ingestion；拒绝未配置 table，批次本地预算 16 MiB / 10,000 events。该预算只是候选保护，不是生产容量验收。
- 复用国内 latest/history 两表及现有 ingestion/capture，逐表捕获固定 A/V/C；空 Schema 小时也必须有每张表已有 baseline，不能初始化或空成功。A/V/C bytes 完整绑定 request/config/readiness/metastore/two-target；最后再次复检目录。
- ingestion 与逐表 capture 分别提交，**不是批次或全链路事务**。后续表缺失、目录变化或 isolation 退出失败可留下之前已提交的元数据/audit，必须失败且不得宣称自动回滚。中断/错误不能被无效 context suppression 转成 None/成功，cleanup 不覆盖主错误。
- 28项新增场景覆盖有效/空目录、混合小时、后续坏对象不提前入仓、对象替换、目录变化、未配置来源、超限、baseline缺失、部分提交、context suppression/cleanup/中断、固定参数与默认UNWIRED。使用合成 S3/isolation/ingestion 和本地 DB 形态，不是真实身份、权限、排他或源覆盖证据。
- 本组件**没有 `capture_and_publish`**，不接线 Cloud 默认 services/schema entry，不执行 Delta/publish/租约释放；`SchemaCaptureIsolation` 没有默认实现。独立批准及当前snapshot分发、producer freeze/源覆盖的真实隔离、immutable input publication/remote access、远程逐写guard仍需实现并认证验收。I01–I07 和 G1–G10 均不因此关闭。
- 本轮属于 I01 实现增量，不为新功能虚构“修复前”缺陷或新增 CLOSED_LOCAL 编号。adapter 0.1.32 新目录独立构建/安装，原历史安装和快照不改。实际重跑与保留新鲜度复验分开记录；结果见 `round92_evidence_notes.md` 和实际 JSON。


## 第93轮：固定版本 S3 输入发布候选（2026-12-15）

- 新增 `S3InputPublisherCandidate` 与 `PublishedInputCandidate`，固定部署、DAG/timezone、配置、release/workspace/job/metastore、完整 source→two-target、S3 region/bucket/prefix、ExpectedBucketOwner 和 KMS key ARN。运行参数不允许覆盖这些值，部署来源仍必须独立保护。
- 发布对象是已有 `FrozenPlan` 的单个规范运行输入 bundle，**不是新增 Landing manifest、done 或控制目录协议**。Landing 保持业务 Parquet、Schema JSON Lines，各自数据目录单 done.json；本候选与任意 Landing 根目录重叠即拒绝。未启用该候选时不增加生产存储约束。
- 内容寻址 key + `IfNoneMatch='*'` 条件 PUT；要求非 null VersionId 与固定 KMS 响应，随后按 VersionId/IfMatch/owner GET，全 EOF、长度与实际 bytes/SHA 校验。仅准确 412 PreconditionFailed 比较已有完整对象；409/403/超时/未知结果均失败，不无条件重试、删除不确定对象或释放租约。
- 读取时对独立固定上下文与 persisted FrozenPlan 再验证，不重新捕获当前 schema。缺字段、版本/ETag/长度/KMS或bytes不同、短读/截断、超限、close失败、中断均不得成功；异常脱敏，已有主错误不能被 cleanup 覆盖。
- **条件写、VersionId、KMS参数和hash只证明候选局部一致性**，不证明真实认证、权限、retention/Object Lock、独立批准、producer freeze、源覆盖、physical fencing或全链路原子性。默认 Cloud services/schema/adapter 写入与 publish 仍UNWIRED；没有 capture_and_publish，也不接入 remote authority。I01–I07、G1–G10均不因此关闭。
- 新增32项合成场景和5项真实boto3/botocore Stubber请求形状/StreamingBody场景；不把新功能或测试夹具ARN修正虚构为既有产品缺陷关闭。独立adapter0.1.33在新目录构建、安装；实际重跑6类96项，与8类61项保留新鲜度复验分开记录，结果见round93_evidence_notes.md。

## 第96轮：快照坐标与字段存在性（2026-12-15）

- R114：同坐标冲突规则原不一致。普通dbt及独立adapter质量测试将不同PK的合法snapshot read误判冲突，而Worker漏检跨PK的流式事件坐标冲突，且漏检非正epoch。修订为所有事件按PK+coordinate校验重复内容；非r流式事件另按全局coordinate校验。源表固定路由和真实row次序要求不变；PK变更事件需真实row分辨，禁止伪造序号绕过。仓库重建仍须对完整ODS历史写前检查，不靠当前小时测试替代。
- R115：payload指纹原只to_json原始payload，未固定ignoreNullFields且遗漏物理schema/presence。改为payload+固定物理schema+行镜像presence，显式ignoreNullFields=false；不纳入Landing小时/revision/URI。保守的物理形状差异会产生不同指纹，不假定兼容投影可合并。指纹格式变更是迁移闸门：若已有ODS旧指纹数据，必须冻结源、保留完整baseline并按新版本全量重新投影/回填，再原子切换；不得将新旧指纹混入历史或只重载新小时后宣称完整。真实timestamp/map/decimal/编码与序列化确定性仍属G5/G6/I05待验。
- 专项12个测试方法：修订前7条失败断言（含epoch两个subtest，6个失败方法、6个成功方法），修订后12个方法PASS。SQLite执行实际生成的只读校验SQL，表达式检查不是Databricks执行。初次修订CTE名与输入表冲突的4ERROR报告原样保留，改为派生表后实际重跑通过。
- adapter0.1.36新staging/wheel/install，不改封存旧包。默认回归1,091项/115项CLOSED_LOCAL与依赖结论以round96实际封版为准；9类117case计划实际重跑，另5类47case仅保留fixture/source/content新鲜度复验。
- 本轮官方web工具未返回正文；经批准读取并保存Databricks to_json、Apache Spark JSON选项、Debezium MySQL快照官方正文3份，源URL/HTTP200/raw/text/hash在round96_official_documents/index.json。官方明确snapshot read共享binlog position；JSON NULL选项可配置。不是版本BOM/真实Cloud兼容/SQL执行证明。
- I01–I07仍OPEN，G1–G10仍PENDING/evidence=null；Cloud默认runtime/schema/adapter写入/publish仍UNWIRED，总体NOT_ACCEPTED。

## 第97轮：源epoch基线及删除生命周期（2026-12-15）

- R116：旧Worker仅拦截全历史首条UPDATE，漏检DELETE后直接UPDATE和新epoch首条UPDATE。本轮完整历史event/coordinate校验后，按PK+坐标去重，再按PK+epoch检验首条与前条op；拒绝缺失CREATE/READ的恢复，保留合法墓碑、重建和重放。12专项原5FAIL、修订12PASS，实际Worker写前guard语句在SQLite执行，不是Databricks执行。
- source_epoch是显式baseline切换，不自动承认跨epoch日志连续；业务当前态SQL与load_plan的文案检查项不是独立授权或真实baseline证据。新增函数与Worker补丁不意味着Cloud adapter已接通；真实部署必须写前执行全历史同等屏障，G10行级对账/空小时修正/跨epoch及回滚必验。
- adapter0.1.37独立构建/安装，9类117case受影响校验实际重跑，其余5类47case仅保留内容/来源/新鲜度；默认回归和封存结果见round97_evidence_notes.md与对应报告。官方lag HTTP200/raw/text/hash仅文档证据。
- I01–I07 OPEN、G1–G10 PENDING/evidence=null，Cloud runtime/schema/adapter写入/publish仍UNWIRED，总体NOT_ACCEPTED。

## 第98轮：schema主键覆盖校验（本地修订，不是Cloud验收）

R117已复现：直接desired_columns/evolve/publish允许空主键，pending历史声明主键缺列仍可提交覆盖。现要求非空唯一合法PK且每个A/C快照包含全部PK；保留合法复合主键、历史列乱序、目标保留列和显式history ID发布。固定Cloud输入此前已有相关拒绝校验，不能算作Cloud接线完成。10项专项修订前6FAIL/4PASS、修订后10PASS；当前证据见docs/review_evidence_20261214/round98_evidence_notes.md，真实G1–G10及I01–I07不变。

## 第99轮：数值声明映射审核

R118不再按括号前基类型自动映射参数化FLOAT/DOUBLE及ZEROFILL；要求显式reviewed override，支持普通整数显示宽度，保留Decimal/unsigned和原始schema策略。专项、原始字节重放、独立安装算法及实际离线回归见本轮证据报告；真实connector/Parquet/Delta仍待G4/G5/G6实证，不视为Cloud已实现。

## 第100轮：独立source_epoch的数仓carry隔离（R119）

- 原generation/carry窗口仅按PK/CREATE-READ世代分组，新source_epoch首条合法DELETE缺列时会取到旧epoch值。仅修订lifecycle guard不能消除此串值；不能为修补投影而禁止合法墓碑。
- 共享dwd_current_select的generation及carry窗口加入source_epoch，Worker与固定dbt load-plan同用。仍保留同epoch缺列补值、显式NULL、DELETE→CREATE/READ和回放去重；旧epoch残余键的整体处置不在本次修补范围。
- 13项专项修订前5FAIL（4项执行生成SQL的行级串值与1项load-plan结构），修订后13PASS。SQLite仅严格lowering last_value(struct,true).value/array_contains，不是Databricks语义或性能证明；实际dbt编译、独立安装wheel及封版报告另有证据。
- adapter0.1.40新制品，不覆写99及以前。G6/G9/G10/I01/I06必须在真实SQL Warehouse验证跨epoch缺列/显式NULL墓碑、same-epoch carry和baseline切换；不将本地PASS或官方文档当作Cloud通过。
- 证据：docs/review_evidence_20261214/round100_evidence_notes.md；真实验收执行计划round100_live_gate_acceptance_plan.md。I01–I07 OPEN，G1–G10 PENDING/evidence=null，总体NOT_ACCEPTED。

## 第101轮：Schema JSON Lines物理分帧（R120）

schema_ingestion原先使用str.splitlines，将JSON字符串中合法的U+0085/U+2028/U+2029拆成记录，注释和DDL被拒绝；同时将VT/FF/ASCII记录分隔/裸CR等非法JSONL分隔拆成两个有效事件，并把非法Unicode空白行静默跳过。现仅按LF物理分帧，JSON ASCII whitespace接受CRLF，保留既有ASCII空白行兼容；Unicode字符串及转义内容保持原值，非法分隔必须strict_json拒绝。

17个完整方法修订前含15个失败subtest/完整方法记录及10个error记录（不是25个独立方法）；修订后17PASS。原始bytes/独立安装包另行复验。新adapter0.1.41，不改100及以前封存。Python/Databricks官方文档只证明公开解析选项/字符串语义，不证明Cloud BOM或真实Sink事件字节。G3/G4需真实UTF8 JSONL、LF/CRLF、非ASCII注释/DDL以及非法分隔拒绝、无发布证据；I01–I07/G1–G10仍未关闭。

## 第102轮：事务BEGIN失败隔离（R121）

BEGIN命令可能已到服务端但响应丢失；原helper在清理边界外执行BEGIN，导致异常或任务中断后连接仍可复用。现对BEGIN单独捕获BaseException，尽力关闭专用连接并原样抛出主异常；不执行事务体、不重试、不发ROLLBACK/COMMIT。关闭失败不得覆盖主异常，正常commit/body失败rollback语义不变。

13方法修订前11FAIL/0ERROR/2PASS，修订后13PASS，保留最初夹具错误（10FAIL/1ERROR/2PASS）不计产品缺陷。SQLite实际启动事务后丢响应、MySQLRunStore及远端coordinator无提交反例为本地证明；不能替代真实MySQL断线/锁释放、Cloud中断恢复、Delta物理写入与发布闸门。G4/G7/G8须补充真实BEGIN响应丢失、关闭失败、无远端提交及恢复的身份/请求/台账/服务端事务证据。默认生产入口继续UNWIRED。

## 第103轮：运行时文档目录引用隔离（R122，阶段本地验收）

RuntimeSpec.document原来直接导出DirectorySpec.__dict__，即使dataclass标记frozen，编辑导出文档仍改变原bucket/root/kind和runtime摘要；显式legacy/workflow assembly也会消费改变后的目录。现仅在序列化边界复制目录字典，保持原有canonical字节、摘要、格式、资源关闭和固定批准校验。此修补不防恶意代码直接修改对象内部，不替代独立授权、InputAuthority、目录冻结或远端物理写入guard。

10方法修订前7FAIL/0ERROR/3PASS、修订后10PASS，原始bytes与独立安装0.1.43复验；默认回归及受影响实际依赖报告见round103_evidence_notes.md。本轮完成仅代表本地阶段验收；I01–I07及G1–G10仍未关闭，整体NOT_ACCEPTED。方案维持Airflow3 managed Cloud、小时加载、单done同目录、Landing Parquet与两层Delta Managed，不引入STG/Avro/分钟事件或cdc-manager就绪表。


## 2026-12-15 目录导航与后续模式增量

本节为目录说明补充，保留前述历史审核记录，不更新旧 seal、adapter 0.1.43 或历史验收数字。

- [内容/运行边界库](overseas_cdc/README.md)：Schema ingestion/evolve、S3 done、cur 及新模式生成器。
- [SQL 示例与模式说明](sql/README.md)：ODS 小时/cur、独立 hi/di/hf/df 内容候选、执行库迁移。
- [本地测试说明](tests/README.md)：内容回归与真实集成的区别。
- [独立 adapter 候选](dbt_adapter_candidate/README.md)、[多表 workflow 候选](job_workflow_candidate/README.md)。
- [Airflow 3 Cloud 模板](../airflow/README.md)、[dbt 项目](../dbt/databricks_cdc/README.md)、[总索引](../README.md)。

现有数仓运行路径仍限 cur；本次 hi/di/hf/df 为新增内容模板，不是 Cloud/dbt/演进/发布接线，也未补齐国内 di/df 接入昨日快照。当前 README 和模式文件改变源码清单，旧指纹及旧 wheel 不覆盖新增内容；不得据历史报告声明当前树全量通过。生产 runtime/publish 继续 UNWIRED，整体 NOT_ACCEPTED。
