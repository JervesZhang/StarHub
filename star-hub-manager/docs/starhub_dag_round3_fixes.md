# StarHub DAG 第三轮 review 两项整改

日期：2026-12-29。用户要求修复的两项问题已完成并通过本地回归：**2 项已修复，0 项本轮未解决发现**。原 [第三轮 review](starhub_dag_delivery_review_round3.md) 和 [缺陷复现证据](starhub_dag_delivery_review_round3_evidence.json) 保留为整改前记录；当前结果见 [结构化验证快照](starhub_dag_validation_evidence.json)。代码未提交或部署，真实环境验收仍待执行。

## 修复行为

| 发现 | 当前行为 | 回归覆盖 |
| --- | --- | --- |
| P1：两个完成标记缺失，旧执行接管新租约并回退 latest | 入口在历史探测前保存目标租约及 ETag，结合原 request/submission/intent/inputs/artifact 和精确分区索引判断旧尝试。分区证明、签名、绑定与 artifact 可验证时只读返回历史结果；证明不足且已不持有原未完成租约时明确失败，不写 latest、索引或租约，不调用远程 Jobs。获取租约使用探测前的 ETag，交错完成时失败并提示恢复，不能刷新为较新租约的 ETag。 | 两个标记均丢失，索引保留/缺失；新租约 completed/running/finalizing/缺失；仅保留任一原持久化对象；探测与获取租约之间原执行和下一小时交错完成。 |
| P2：初始历史 JSON 损坏，异常缺少恢复诊断 | JSON/编码/对象结构损坏统一报 `HistoricalExecutionUnconfirmed`，包含执行 base、具体 S3 证据路径、原因、`latest unchanged` 和 `recovery required`，保留异常链。现存 JSON null 不再当成对象缺失，历史摘要 receipt 必须与验证后的签名 receipt 一致。全新执行的存储服务错误保留原异常类型。 | completed.json 与 receipt.json 两个入口的截断 JSON、非法编码、null、列表、字符串、数字、布尔值、空对象和错误字段对象；初始及扩展探测的基础设施失败均零写入。 |

原 `running`/`finalizing` 租约仍属于本执行时，允许复用原 run 完成中断恢复；`finalizing` 沿用原索引/latest ETag。明确 `aborted_unsubmitted` 且无提交 intent/submission/业务 artifact 时，允许原请求重新执行。新的配置与新窗口可以正常获取已完成目标的租约。

两项修复及回归入口：[execution.py](../../templates/airflow/starhub_runtime/execution.py)、[test_round3_fixes.py](../../templates/airflow/tests/test_round3_fixes.py)。获取租约的旧直接调用方式保留；运行入口使用保存的观测结果。

## 验证结果

| 检查 | 结果 |
| --- | --- |
| 运行包、恢复、代码制品全量 | **156 passed**，包含本轮新增 **44** 项回归。外部业务服务为内存模拟。 |
| bundle 语法/发现/同源契约 | 通过。 |
| 真实 Airflow 3.1.8 | **14 DAG 变体、1,458 次月末边界检查、14 DAG 独立进程插件反序列化通过**；解析与独立进程网络尝试均为 **0**。见 [本轮 Airflow 证据](starhub_dag_round3_fixes_airflow.json)。 |
| git diff 空白与证据哈希 | 通过；当前源文件和本轮交付制品 SHA256 更新到验证快照。历史 SHA256 与整改前缺陷证据保留。 |
| 未改模块 | 沿用 Manager **668 passed、6 skipped、956 subtests passed**，前端 **23** 项、类型检查/构建及 Spark **9** 案的已有记录；本轮未重复执行。 |

从仓库根目录运行：

```powershell
star-hub-manager/.venv/Scripts/python.exe -m pytest -q templates/airflow/tests --basetemp .cdc-review-tests/round3-fixes-runtime -p no:cacheprovider --tb=short
star-hub-manager/.venv/Scripts/python.exe templates/airflow/validate_starhub_bundle.py
star-hub-manager/.venv/Scripts/python.exe templates/airflow/validate_starhub_airflow.py --dependency-dir .cdc-airflow-review-runtime --output star-hub-manager/docs/starhub_dag_round3_fixes_airflow.json
git diff --check
```

原 `starhub_dag_delivery_review_round3_repro.py` 是整改前缺陷断言脚本，断言通过表示缺陷存在，不作为当前验收入口；原证据 JSON 未重写。

## 恢复与环境边界

历史分区证明或签名/业务制品不足时，不从远程 SUCCESS 自动重建最新发布指针，也不接管其他执行。异常给出原执行与证据路径，需按原 request/run 审查和恢复；人工不能只改状态来制造成功。租约在历史探测后变化时，`ExecutionAcquisitionConflict` 明确要求重新检查所有权和恢复。

本轮完成本地源码整改与验证。真实 MySQL/MWAA/Databricks/UC/Delta/JDBC 验收、MWAA 匹配插件安装、远端 CI 和实际回滚演练未执行；未进行 commit、DDL、S3 发布、远程 Job 提交或业务数据写入。后续环境验收见 [交付清单](starhub_dag_delivery_checklist.md)。
