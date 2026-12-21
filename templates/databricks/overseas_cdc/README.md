# overseas_cdc 内容与运行边界库

本目录提供海外 Schema、S3 就绪、Delta SQL、远程运行和发布的 Python 候选模块。作为不可变 bundle 使用时需正确安装/配置包路径；它不是可独立启用的生产服务。

## 模块导航

| 模块组 | 职责 |
| --- | --- |
| [contracts.py](contracts.py)、[readiness.py](readiness.py)、[readiness_input.py](readiness_input.py) | 严格字段、小时、对象和目录版本契约；业务/Schema 各自 done 检测内容 |
| [schema_ingestion.py](schema_ingestion.py)、[schema_input.py](schema_input.py)、[schema_capture_candidate.py](schema_capture_candidate.py) | Schema JSON → 国内对齐 latest/history 元数据；固定快照输入，不创建 readiness 表 |
| [schema_evolve.py](schema_evolve.py)、[warehouse_progress.py](warehouse_progress.py) | 固定 A/V/C 演进、Managed Delta 物理核验与数仓配置进度；现有数仓路径限 cur |
| [loading_sql.py](loading_sql.py)、[dbt_load_plan.py](dbt_load_plan.py) | exact-file typed Parquet、小时覆盖、cur 全历史重建及只读 preflight 内容 |
| [warehouse_modes_candidate.py](warehouse_modes_candidate.py) | 本次新增 hi/di/hf/df 独立全历史重放 SQL 内容计划；未接入已有 cur 路径 |
| [dbt_quality.py](dbt_quality.py)、[dbt_release.py](dbt_release.py)、[dbt_stage_input.py](dbt_stage_input.py) | 固定模型/test、构建内容与阶段输入；不是认证发布证明 |
| [cloud_schedule.py](cloud_schedule.py)、[cloud_assembly.py](cloud_assembly.py)、[approved_runtime_candidate.py](approved_runtime_candidate.py)、[input_publication_candidate.py](input_publication_candidate.py) | 固定部署、持久小时 slot、全源路由、身份与输入 assembly 候选 |
| [cloud_runtime.py](cloud_runtime.py)、[dbt_adapter_runtime.py](dbt_adapter_runtime.py) | 默认未接线/不授权写；不可用 flag 或动态导入开启 |
| [remote_jobs.py](remote_jobs.py)、[mysql_run_store.py](mysql_run_store.py)、[mysql_tls.py](mysql_tls.py)、[remote_release.py](remote_release.py)、[databricks_rest.py](databricks_rest.py) | 原 run、持久 lease、MySQL TLS、OAuth/REST 内容候选与资源关闭 |
| [worker.py](worker.py) | 旧本地原型，仅参考，不作为 Cloud 生产替代 |

## 数据与 Schema

保留业务 S3 Parquet；单 done 与数据同目录。Schema JSON 事件也需自己的数据目录 done，不读取 cdc-manager 就绪状态。Schema 元数据不存储业务数据或业务小时就绪。

Schema 演进固定 A/V/C，采用增列/超集、经核验的显式类型策略与物理核验后发布；不自动回放源 DDL 或放开 type widening。顶层 Schema `ts_ms` 与业务 `source.ts_ms` 可能跨小时，`schema_hour` 不是覆盖证据。数仓进度复用 `cdc_dwd_table.evolved_schema_version`，不引入第三张 Schema progress 表；共享元数据正在另行改造，字段/迁移以对应最新审核设计为准，不由本 README 自动创建或升级。

## 数仓模式与接口

[模式生成器](warehouse_modes_candidate.py) 提供 `build_warehouse_mode_plan(...)`：显式 mode、ODS/目标 FQN、已核验 columns/PK、hour、baseline、完整历史内容前提和 UTC 契约，返回 SELECT、分区覆盖与 4 条只读 preflight；**不执行、不捕获最新元数据、不授权、不发布**。

新增模式全历史回放与国内“上一快照 ∪ 当前窗口”算法不同，是保守内容参考；输入保留有缺口时拒绝以 flag 自证。详细范围见 [SQL README](../sql/README.md#warehouse-modes)。`di/df` 接入昨日 op=r 快照、非 UTC/DST、生产演进、dbt 和 workflow 接线均未完成。

旧 Worker CLI 阶段为 `validate/schema_ingestion/schema_evolve/ods_load/dwd_evolve/dwd_load`，接收 `--config/--hour/--schema-hour/--stage`；保留 dwd 名是兼容命名，不新增一层。它不支持新增模式；不能通过把 `warehouse_mode='cur'` 改成新值运行。

## 验证与状态

见 [本地测试说明](../tests/README.md) 与 [模板总索引](../../README.md)。现有 runtime、adapter 前写和 publish 默认失败关闭；远程成功不等于质量/认证/物理提交完成。历史封存不覆盖新增内容，所有生产接线需独立新回归及真实 G1–G10 验收。
