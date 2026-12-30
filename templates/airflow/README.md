# 海外 CDC Airflow 模板

本目录面向 **Airflow 3 managed Cloud、小时调度**，不是分钟级文件事件通知或 Auto Loader 方案。当前仅编排候选，不能直接部署启用。

## 文件与入口

| 文件 | 用途与状态 |
| --- | --- |
| [overseas_cdc_cloud_hourly.py](overseas_cdc_cloud_hourly.py) | 主路径工厂 `OverseasCloudHourlyDagFactory(...).build()`；由独立批准的不可变部署包注册，没有模块级 DAG 自动注册 |
| [overseas_cdc_hourly.py](overseas_cdc_hourly.py) | 旧 Worker-local 原型，仅保留参考；不是 Cloud 生产备选 |
| [overseas_cdc_config.example.json](overseas_cdc_config.example.json) | 旧原型配置示例，含路由、S3、类型和历史前提；不是 Cloud RuntimeSpec |
| [requirements-cloud.in](requirements-cloud.in) | 采购/P0 provider 与依赖候选清单，不是可安装或已批准 BOM |

主链：`prepare_frozen_inputs → wait_remote_job → verify_and_publish`。目录 done 检测、Schema ingestion 及不可变输入发布由获准 Cloud runtime 承载；当前 [cloud_runtime.services](../databricks/overseas_cdc/cloud_runtime.py) 明确未接线，不能通过改 flag 启用。

## 调度与输入

- `CronDataIntervalTimetable('0 * * * *', timezone=...)`；固定有时区 `start_date`、固定部署摘要和区域 pool。
- `catchup=False`、`max_active_runs=1`、初始暂停。普通小时使用 `data_interval_start`，不按实际启动时间推算小时。
- DagRun conf 仅允许 `hour`、`schema_hour`；显式回补仍须验证原输入、目标租约和历史依赖。
- Schema 顶层 `ts_ms` 与业务 `source.ts_ms` 可能跨小时；相同 `schema_hour` 不证明 Schema 覆盖。
- Sensor 使用 `mode='reschedule'`、120 秒 poke；不是 deferrable。短周期检测不改变小时加载粒度。
- done 缺失等待；权限错误、格式错误、目录/版本变化失败关闭，不能当成合法空输入或成功 skip。
- 超时/清理不自动取消远程 run 或释放持久租约；远程 SUCCESS 后仍需质量、产物、提交与发布门禁。

## 配置与依赖前提

Cloud 厂商提供 Airflow core、Python 和兼容 constraints；客户 extra dependencies 不得升级 Airflow core。Amazon/Databricks/Standard providers、boto3、MySQL TLS 和可选 SDK 需供应商固定 BOM 实测。dbt 与 adapter 位于远程 Job 独立锁定，不要求 Worker 本地安装运行。

旧 JSON 默认 `deployment_environment='cloud'`、`allow_local_worker_prototype=false`，多个确认项和版本尚未填写，因此故意不可直接运行。配置示例不是审批；不要将 Secrets 放入 Git、XCom、命令日志或 README。

## ODS（数仓）模式编排

现有 Cloud workflow 仍是 `cur` 候选。新增 `hi/di/hf/df` SQL 内容说明见 [SQL README](../databricks/sql/README.md#warehouse-modes)，尚未增加远程任务/模式身份/发布接线。

后续 `hi/hf` 按小时，`di/df` 常规只在日终执行；日模式需全部责任小时 ODS 就绪及质量通过，不能把“未到日终”标作已产出日快照。首次接入昨日快照必须单独批准和实现；同表多模式目标需独立且全局唯一。海外不复用国内 Manager 加载记录就绪机制。

## 安全本地验证

从仓库根目录执行（使用独立的已配置 Python 环境）：

```powershell
python -B -m unittest discover -s templates/databricks/tests -p "test_airflow_hour_input.py" -v
python -B -m unittest discover -s templates/databricks/tests -p "test_cloud_schedule.py" -v
```

这些是本地内容/模拟测试，不证明供应商 DAG 导入、序列化、身份、网络或远程物理执行兼容。状态仍为 **UNWIRED / NOT_ACCEPTED**；阅读 [总索引](../README.md) 和 [采购基线](../../docs/海外CDC-Airflow3-Cloud采购与实施基线.md) 后再进入真实集成阶段。

## StarHub Manager JSON Factory（新增控制面接入）

`starhub_dags.py` / `starhub_factory/` 提供本地 JSON 读取、v1 契约校验和五种模板的 DAG 构造入口。与上面的海外 CDC 候选隔离，不修改 UNWIRED / NOT_ACCEPTED 门禁。当前自带五类运行适配器和固定 Databricks Notebook，保留输入、目标所有权、签名及真实业务发布证据检查。部署布局、契约和验证命令见 [STARHUB_FACTORY.md](STARHUB_FACTORY.md)；固定环境配置、发布与恢复见 [STARHUB_DEPLOYMENT.md](STARHUB_DEPLOYMENT.md)。真实环境尚未验收。
