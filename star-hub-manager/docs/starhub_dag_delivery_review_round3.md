# StarHub DAG 第三轮交付 review

> 本报告为整改前历史发现。两项问题均已修复并通过本地回归，当前结果见 [第三轮整改交付](starhub_dag_round3_fixes.md)。下文保留原 review 结论与证据，原缺陷证据 JSON 未重写。

日期：2026-12-29。结论：**暂不通过交付验收**。第二轮修复后的工作树确认 2 项剩余问题：1 个 P1、1 个 P2。两项均已用确定性脚本复现；现有测试通过记录保留，不替代本轮发现。

本轮检查运行完成、历史重试、月末 timetable/插件、发布前校验、状态同步及前端配置链路。只新增复现脚本、证据和同步交付状态；没有修改生产代码、提交、部署、执行真实 DDL 或调用云端业务服务。

## 1. [P1] 两个完成标记缺失时，旧执行仍可重新取得租约并回退 latest

定位：[execution.py:365](../../templates/airflow/starhub_runtime/execution.py#L365)、[execution.py:367](../../templates/airflow/starhub_runtime/execution.py#L367)、[execution.py:237](../../templates/airflow/starhub_runtime/execution.py#L237)、[execution.py:441](../../templates/airflow/starhub_runtime/execution.py#L441)。`completed_execution()` 仅用 `runs/<base>/completed.json` 和 `receipt.json` 判断是否存在历史完成证据；两者都缺失时直接返回 None，没有检查原 request/submission、分区签名索引或已有目标所有权。随后 `acquire()` 允许接管 completed 租约。

确定性复现：08 时执行成功，提交 100；09 时成功，提交 101，latest 指向 09 时。仅移除 08 时的两个完成标记，保留原 request/submission、签名 envelope、artifact 和分区索引，远程旧 run 的成功输出仍可读取。重试 08 时：取得目标租约，复用 run 100，进入新的 finalizing 阶段，此时保存的是 09 时 latest 的 ETag，条件写合法通过，把 latest 写回 08 时。返回 `historical=false,current=true,commit_id=100`，目标租约 owner 也变回旧 base；远程提交数仍为 2。

即使同时移除旧分区索引，该路径也会成功回退。第二轮的原始 ETag/finalizer 保护能阻断重叠完成者，但无法阻断被入口误判为待完成的新一次最终确认。

建议：在取得租约前，结合持久化 request/submission、目标租约及精确分区证据识别历史尝试。仍持有原未完成租约时可恢复完成；否则核验签名历史索引并直接返回历史结果，无法确认时明确失败并保持 latest/新目标 owner 不变。不能因两个标记缺失就接管较新执行的 completed 租约。增加“两个标记均缺失，分区索引保留/缺失”回归。

## 2. [P2] 历史完成记录的 JSON 解析错误仍绕过恢复异常封装

定位：[execution.py:362](../../templates/airflow/starhub_runtime/execution.py#L362)、[execution.py:365](../../templates/airflow/starhub_runtime/execution.py#L365)、[execution.py:369](../../templates/airflow/starhub_runtime/execution.py#L369)。为保留全新执行的基础设施异常类型，初始两个 `storage.get()` 被放到 try 之外；但 `storage.get()` 同时执行 JSON 解析。因此已存在的历史证据如果内容截断或格式损坏，异常也会在封装前抛出。

复现：完成执行后，将 `completed.json` 或 `receipt.json` 内容替换为非法 JSON。两种情况都仅报 `JSONDecodeError: Expecting property name enclosed in double quotes: line 1 column 2 (char 1)`，没有 `HistoricalExecutionUnconfirmed`、执行 base/证据键、`latest unchanged` 或 `recovery required`。本轮验证写入为零；问题是恢复诊断未满足约定。

建议：区分初始读取的基础设施失败与已读取历史对象的 JSON/结构损坏。保留网络/存储异常原语义，同时将历史解析错误转为包含 base、具体证据键及恢复提示的明确异常，保留异常链。补充原始 JSON 损坏回归，覆盖完成记录和 receipt 两个入口。

## 验证与证据

- [本轮复现脚本](starhub_dag_delivery_review_round3_repro.py) 的 4 个缺陷场景断言通过；通过表示缺陷被成功复现。S3、Jobs、KMS 全部为内存组件，网络请求被阻断且尝试数为 0。
- [结构化复现证据](starhub_dag_delivery_review_round3_evidence.json) 包含回退前后 latest、旧 run 的返回值、租约 owner、异常内容及源文件 SHA256。
- 运行包、恢复、代码制品全量：**112 passed**。
- Manager 配置/发布/第二轮回归：**62 passed**。
- 前端 Node：**23 passed**。
- [真实 Airflow 3.1.8](starhub_dag_delivery_review_round3_airflow.json)：**14 DAG 变体、1,458 次月末边界检查、14 DAG 独立进程插件反序列化通过**，两个进程网络尝试均为 0。
- 本轮未重复 Manager 全量 668/6/956、前端类型检查/生产构建和 Spark 9 案；沿用 [第二轮整改](starhub_dag_round2_fixes.md) 的通过记录。生产源文件未改动。月调度 1–27/倒数第 N 天、旧日期迁移、发布前 cron、统一 cron 观测及回滚隐藏文件，本轮未发现额外问题。

从仓库根目录复现：

```powershell
star-hub-manager/.venv/Scripts/python.exe star-hub-manager/docs/starhub_dag_delivery_review_round3_repro.py --output star-hub-manager/docs/starhub_dag_delivery_review_round3_evidence.json
```

两项本地问题待修复。MWAA 插件安装、真实 MySQL/Databricks/UC/Delta/JDBC 验收及远端 CI/回滚演练仍未执行，沿用既有环境边界。
