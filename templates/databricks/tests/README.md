# 海外候选本地测试与验收范围

本目录是 Python unittest 契约/模拟/内容回归，不是 Cloud 或真实 Delta 集成测试。测试可能使用 synthetic SDK、runtime、dbt artifact；模拟通过不能当作真实认证、基线或物理提交证据。

## 主要测试入口

| 范围 | 示例文件 |
| --- | --- |
| 小时编排与持久输入 | [test_airflow_hour_input.py](test_airflow_hour_input.py)、[test_cloud_schedule.py](test_cloud_schedule.py) |
| done/对象/Schema | [test_readiness_input.py](test_readiness_input.py)、[test_schema_loading.py](test_schema_loading.py)、[test_schema_event_hour.py](test_schema_event_hour.py) |
| dbt/cur/模式内容 | [test_dbt_loading.py](test_dbt_loading.py)、[test_warehouse_progress.py](test_warehouse_progress.py)、[test_warehouse_modes_candidate.py](test_warehouse_modes_candidate.py)（本次新增） |
| 远程 Job / 租约 | [test_remote_jobs.py](test_remote_jobs.py)、[test_job_workflow.py](test_job_workflow.py)、[test_mysql_run_store.py](test_mysql_run_store.py) |
| 产物下载/留存/汇总 | [test_artifact_download.py](test_artifact_download.py)、[test_artifact_retention.py](test_artifact_retention.py)、[test_artifact_collection.py](test_artifact_collection.py) |
| 审核清单/指纹 | [test_static_integrity.py](test_static_integrity.py)、[test_acceptance_integrity.py](test_acceptance_integrity.py) |

## 运行方法

在仓库根目录、独立已配置依赖环境中：

```powershell
# 本次新增模式专项，仅检查生成内容/输入拒绝/示例一致性
python -B -m unittest discover -s templates/databricks/tests -p "test_warehouse_modes_candidate.py" -v
# 既有 dbt 内容边界
python -B -m unittest discover -s templates/databricks/tests -p "test_dbt_loading.py" -v
# 下一阶段完整回归入口（不等于阶段验收通过）
python -B -m unittest discover -s templates/databricks/tests -v
```

全量测试依赖当时的审核清单与指纹。新增 README/模式文件后，历史“精确当前源码清单”断言可能不再覆盖；应在新阶段独立审核新清单/新证据，不能修改旧 seal 伪装成新鲜通过。权限错误不能通过 skip/mock 掩盖。

[validate_dbt_offline.py](../validate_dbt_offline.py) 和其他 `validate_*_offline.py` 为不同固定依赖/安装/编译范围的验证器；需先查看参数和输出限制，使用全新输出目录，不覆盖 `round103` 等历史封存产物。parse/compile 不执行 materialization 或测试 SQL。

## 历史与当前范围

历史封存 1226 PASS、下载/留存专项与汇总模块 14 项日志分别有自己的范围，不重复加总。当前模式与 README 是新增增量，旧包/指纹不包含它们；本轮专项通过仅证明本轮内容边界，不能宣称全量或真实 Cloud 验收通过。

真实 G1–G10 PENDING、I01–I07 OPEN、整体 NOT_ACCEPTED。阶段结论见 [阶段结束与移交](../../../docs/海外CDC-阶段结束与移交-20261215.md)。
