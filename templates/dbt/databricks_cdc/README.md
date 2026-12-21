# databricks_cdc：海外 dbt 项目候选

项目/profile 名为 `databricks_cdc`，版本见 [dbt_project.yml](dbt_project.yml)。本项目服务 S3 Landing → ODS（binlog）→ ODS（数仓）；两个目标均须先完成 Managed Delta 建表与演进核验。**当前不可用于生产写入。**

## 文件职责

| 目录/文件 | 职责 |
| --- | --- |
| [profiles.yml.example](profiles.yml.example) | stock `databricks` profile 示例；只引用环境变量，无真实 endpoint/凭据 |
| [models/](models/README.md) | `ods_binlog` 小时事件保全；`ods_warehouse` 当前态全历史重建 |
| [macros/](macros/README.md) | `cdc_replace` 条件覆盖、schema 名保持和必须的前写门禁 |
| [tests/](tests/README.md) | 4 个 severity=error singular tests；随选定模型 blocking build |

## 固定输入契约

- `cdc_target_table`：三段 FQN，须与 dbt `this`、实际物理目标和批准租约一致。
- `cdc_load_model`：只选择 `ods_binlog` 或 `ods_warehouse`。
- `cdc_select_sql`：由可信固定输入加载器生成并按真实目标物理列序排列，不接受用户任意 SQL 作为授权。
- `cdc_hour`、`cdc_primary_keys`：固定小时与非空已核验主键。
- `cdc_full_history_confirmed`：`cur` 的完整历史内容前提；flag 本身不能证明基线、保留完整性或授予写入权。

`cdc_replace` 要求目标已存在，小时模式按 `__landing_hour` 覆盖，`cur_rebuild` 按 `true` 全表覆盖；设置 UTC/ANSI 会话后调用 [cdc_remote_prewrite.sql](macros/cdc_remote_prewrite.sql)。该门禁目前 **始终抛 UNWIRED 编译错误**；不得删改成 true 绕过。

## 认证与运行边界

示例环境变量：`CDC_DBT_CATALOG`、`CDC_DBT_SCHEMA`、`DATABRICKS_SERVER_HOSTNAME`、`DATABRICKS_HTTP_PATH`、`DATABRICKS_TOKEN`。Token profile 是内容示例，不证明已完成 Cloud OAuth/RunAs 接线；凭据由供应商 Secrets 管理，不写入源码、Git、XCom 或文案。

此项目使用 stock `databricks` type，与 [adapter 候选](../../databricks/dbt_adapter_candidate/README.md) 的 `overseas_cdc_candidate` type 不可混用。远程应使用独立固定 Git 提交、profile、版本和包；不把旧已封存 wheel 当成包含当前新增文件的新包。

`dbt build` 的模型和阻断测试、完整 actual run/task 身份、原 run/lease、Schema/基线、物理提交与产物认证共同构成后续发布前提；`manifest.json`/`run_results.json` 内容或编译成功单独不能放行。

## hi/di/hf/df

本项目 **尚未支持这些模式**。新增 [模式生成器](../../databricks/overseas_cdc/warehouse_modes_candidate.py) 与 [SQL 示例说明](../../databricks/sql/README.md#warehouse-modes) 为独立内容候选。后续需新增 mode/partition/baseline 身份、对应模型与按 `(dh|ds, PK)` 验证的测试、Managed 表演进与逐写门禁，再接入 workflow；不能把现有仅 PK 唯一测试直接用于多分区表。

## 本地验证

在仓库根目录：

```powershell
python -B -m unittest discover -s templates/databricks/tests -p "test_dbt_loading.py" -v
python -B -m unittest discover -s templates/databricks/tests -p "test_warehouse_modes_candidate.py" -v
```

[validate_dbt_offline.py](../../databricks/validate_dbt_offline.py) 是独立已固定依赖下的禁网 parse/compile 验证器，需全新输出目录；不执行 materialization 或质量测试 SQL，不覆盖旧封存报告。更多说明见 [测试 README](../../databricks/tests/README.md)。
