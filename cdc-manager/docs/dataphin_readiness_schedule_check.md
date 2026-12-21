# Dataphin hi/hf 小时调度巡检

脚本：`scripts/check_dataphin_readiness_schedule.py`。**只读**，不创建、提交、发布任务，不读写 CDC 元数据库，不修改 manager 的调度创建逻辑。

## 检测范围与判定

检查 hi/hf 就绪任务的**线上周期为 HOURLY，且 cron 符合当前 manager 提交的起点格式 `0 M 0 * * ?`**。M 为任意合法分钟（0～59），不比较 15/30 分钟，不比较自定义间隔、单位或起止时间，也不读取 `DATAPHIN_DWD_READINESS_CRON` 作为分钟基准。

当前 `app/services/dataphin.py::_submit_schedule` 接受配置中的 `0 M * * * ?`，但提交前会转换成 `0 M 0 * * ?`。**输入配置格式与线上提交格式不能混为一谈**：线上 `0 30 * * * ?` 的小时位仍为 `*`，不符合当前实现，应为 MISMATCH。此结论是配置格式不一致，不代表仅凭该 cron 就能证明它在按天执行。

- `OK`：已确认线上节点身份，线上周期为 `HOURLY`，cron 符合 `0 M 0 * * ?`。分钟值不同、`custom=null` 不影响此判定。**只代表周期和起点格式检查通过，不代表完整调度配置、任务执行或发布状态都正常。**
- `MISMATCH`：线上返回非小时周期，例如 `DAILY`、`WEEKLY`、`MINUTELY`；或线上为 HOURLY 但 cron 不符合起点格式（如小时位为 `*`、非零起点小时、分钟越界、格式错误）。输出对应字段差异。
- `UNKNOWN`：没有找到线上节点、线上必要周期或 cron 字段未返回，或无法确认项目/生产版本。不得从 cron 或代码任务配置猜测线上周期。
- `ERROR`：查询失败、节点身份不一致、多个同名周期任务等。继续检测后续任务。

例如用户确认正确的任务 `FileId=7334211332843584`，线上周期 `HOURLY`、cron `0 30 0 * * ?`、`custom=null`，按 **OK** 处理；不会与本地 15 分钟作差异比较。

错误样例 `FileId=7346291787616896` 即使线上 `ScheduleType=HOURLY`，cron `0 30 * * * ?` 仍判 **MISMATCH**，差异为 `CronExpression`，期望格式 `0 M 0 * * ?`。batch 缺少周期而显示 UNKNOWN，不会覆盖此线上结果。

## 使用

在 `cdc-manager` 目录执行，使用项目已有 Python 环境和 `.env`：

```powershell
# 复查已知正确任务，--all 会打印正常任务
py -3 scripts/check_dataphin_readiness_schedule.py --env PROD --file-id 7334211332843584 --all --output single-schedule.json

# 扫描全部目标任务；终端默认只打印非 OK，JSON 包含全部结果
py -3 scripts/check_dataphin_readiness_schedule.py --env PROD --output readiness-schedule.json

# 限定实例目录，递归查找
py -3 scripts/check_dataphin_readiness_schedule.py --env PROD --dir /readiness/cdc-i012 --all
```

需要已有 `DATAPHIN_ENABLED=true`、连接地址、AK、租户和项目配置；沿用 `DATAPHIN_IGNORE_SSL`。默认环境为 `DATAPHIN_CONSOLE_ENV`，生产巡检建议显式指定 `--env PROD`。不依赖计算模板 ID。

若 `.env` 显式设置 `DATAPHIN_IGNORE_SSL=true`，SDK 不校验 HTTPS 证书，可能产生 `InsecureRequestWarning`；这不是调度检测失败。脚本会输出一次安全提示，只在本次巡检内屏蔽目标 Dataphin 主机的重复同类告警，不屏蔽其它主机或其它警告，也不修改 SSL 配置。**仅限可信内网使用**；建议修复服务端证书链或配置可信 CA 后将其设为 `false`。不要为了消除告警而开启此配置。

脚本匹配 `ods_cdc_{schema}__{table}_{instance}_hi/hf`，兼容历史 `cdc_dwd_readiness_..._hi/hf`；不检查 di/df、cur/chain 或其它任务。`--file-id` 可重复传入。

`--cron` 已弃用，仅兼容旧命令；传入时会提示并忽略，不影响结果。

## 线上数据源

1. `ListFiles` 递归发现目标任务，或使用指定 FileId。
2. 原始 `GetBatchTaskInfo` 读取任务名称与定位线索，记录独立的 `batch_check`。
3. 有有效 `NodeId` 时直查物理节点；否则 `ListNodes` 在项目/环境内精确匹配名称，使用当前 manager 的 `ScheduleType=NORMAL`（周期任务类型，不是小时周期过滤）。不设置 `SchedulePeriodList`，也不提前过滤暂停状态，仍能发现天调度任务。
4. `ListNodes` 接口报错时，按返回的 `NodeOutputNameList`、任务名尝试 `GetPhysicalNodeByOutputName`。保留原始错误，不通过降级掩盖重复节点等校验错误。
5. 原始 `GetPhysicalNode.NodeInfo` 校验 NodeId、名称和项目，再检查线上周期和 cron 起点格式；最终 `status` 不使用 batch 配置兜底。

对于物理节点，`ScheduleType=HOURLY/DAILY` 是周期字段；对于代码任务，`ScheduleType` 是任务类型，不能当周期字段。支持外层 `SchedulePeriod` 及已知大小写/控制台字段别名。输出名反查后的物理节点若缺少项目 Id，或 PROD 的 ListNodes 明确返回 `HasProd=false`，保持 UNKNOWN。

## 报告与诊断

JSON 的 `expected` 为 `{"SchedulePeriod": "HOURLY", "CronExpression": "0 M 0 * * ?"}`，`checked_fields` 为 `SchedulePeriod` 和 `CronExpression`。`M` 是格式说明，不是可直接提交的 cron。`ignored_fields` 为 `CronExpression.minute` 和 `CustomScheduleConfig`；自定义时间段仅展示，cron 检查结构但不比较具体分钟值。

`batch_check` 与线上结果分开记录；暂停、发布状态单独展示。`batch_node_id`、`node_lookup_source`、`lookup_output_name` 展示定位路径，`lookup_errors` 保留接口错误链。未调用 ListNodes 时 `paused` / `has_prod` 可能为空，不用 batch 值补齐。

若所有定位接口均失败，保持 ERROR；不能据此认为天调度，也不能列入调度修复清单。若线上周期未返回，或线上为 HOURLY 但 cron 未返回，保持 UNKNOWN；自定义时间段未返回则不影响判定。

逐一修复 MISMATCH 后可按 FileId 复查。脚本不会自动调整、提交或发布任何任务。

退出码：`0` 全部周期与 cron 起点格式检查通过；`1` 存在周期或 cron 格式不一致；`2` 有未知、查询失败或零目标。JSON 不保存代码、模板参数或 AK。

## 单测

```powershell
py -3 -m unittest discover -s tests -p test_dataphin_readiness_schedule_check.py -v
```
