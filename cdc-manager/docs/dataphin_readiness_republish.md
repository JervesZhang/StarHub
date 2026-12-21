# 批量修订就绪任务调度与失败重试

脚本：`scripts/republish_dataphin_readiness.py`。仅支持现有 BASIC 发布路径，不新增发布接口、不查询待发布列表、不直接访问 Dataphin。

## 执行前

1. 将本次后端修订部署到 cdc-manager，设置服务环境中的以下配置：
   - `DATAPHIN_DWD_READINESS_CRON`：cur/chain/hi/hf 小时调度。
   - `DATAPHIN_DWD_READINESS_DAY_CRON`：di/df 天调度。
   - `DATAPHIN_READINESS_RETRY_INTERVAL`、`DATAPHIN_READINESS_RETRY_TIMES`：必须同时配置，次数可为 0。间隔按目标 Dataphin 的 API 原值填写，不换算单位。
2. **先重启后台 cdc-manager，使其读取最新配置**。脚本必须使用与后台相同的环境变量、`.env`、数据库和 Dataphin 项目配置。脚本自动将工作目录设为 cdc-manager，读取该目录 `.env`；环境变量优先。脚本不能替仍运行的旧进程刷新配置，也不会把配置快照固化进队列。
3. 脚本依据本地配置与 `cdc_dataphin_task.ops_status` 过滤，不回读 Dataphin。若曾在 Dataphin 控制台直接暂停/下线节点，先通过现有就绪任务「同步运维状态」更新本地记录，再执行。未知状态默认跳过，避免意外拉起。

脚本要求显式配置就绪任务失败重试组；缺少这组配置时拒绝执行，因为首次发布路径在未配置时保留远端策略，不能声称已修订失败重试。

## 命令

在服务的 cdc-manager 目录执行（使用服务自身的 Python/虚拟环境）：

```bash
# 默认只读预览：输出目标调度、重试配置、每项操作/跳过原因。
python scripts/republish_dataphin_readiness.py

# 可先按实例和库缩小范围，验证后再全量处理。
python scripts/republish_dataphin_readiness.py --instance i030 --schema bigdata
python scripts/republish_dataphin_readiness.py --instance i030 --schema bigdata --apply

# 全部符合条件的就绪任务入队。可重定向 JSON 输出，保留任务 id 清单。
python scripts/republish_dataphin_readiness.py --apply > readiness-republish.json
```

`--schema` 必须配合 `--instance`；`--operator` 可设置队列审计操作者，默认 `readiness-republish`。不带 `--apply` 不写数据库、不调用 Dataphin。

## 筛选与变更范围

仅扫描已存在的 `task_kind=dwd_readiness`，不创建缺失的本地任务，不触及 ingestion/evolve/ods/dwd/stg 链路任务，也不启动全局排水。

只有以下条件全部满足才入队：

- 源库 `cdc_schema`、接入源表 `cdc_table`、ODS 配置 `cdc_dwd_table` 均存在、未软删除且 `enabled=1`。提前规划、尚未接入的源表也跳过。
- 本地任务为 `succeeded` 或 `failed`，`ops_status=published`，且有 NodeId。已失败的重新发布若仍明确为已发布状态，也可重发。
- 形态是 cur/chain/hi/hf/di/df。

暂停、下线、未知运维状态、cancelled、pending/running 均跳过，不清空其状态。输出中包含每个跳过原因，例如 `dwd_table_disabled_or_missing`、`paused_or_unpublished`、`already_queued`、`unknown_ops_status`。

执行时对任务及相关来源加行锁，复用 `publish_task` 入队；按形态选现行就绪模板，保留其他模板参数与 FileId/NodeId，清空旧提交与运维态，刷新就绪任务的空上游。整批使用一个事务；提交前发生错误时回滚整批。重复执行会跳过仍在队列中的任务；已再次发布完成的任务会再次入队。

JSON 中 `eligible` 为符合条件数，`queued` 为本次入队数，`skipped` 为跳过数，**不代表线上发布成功数**。`target_config` 是脚本进程读取的配置及首次发布序列化结果，不是远端现状。

## 发布结果确认

退出码 0 仅表示预览或入队成功；退出码 2 为配置/执行错误。后台 worker 按既有流程复用文件、提交并发布，本次提交成功返回 NodeId 后才写回 `succeeded/published`。检查 JSON 清单中的任务状态以及后台错误日志；`pending` 时等待 worker，`failed` 时排查后按现有重试入口处理。脚本不会把旧已发布状态当成本次发布成功。

仅入队不会更新线上调度。若后台未运行、配置不齐或提交失败，参数仍不会生效。需要最终确认远端参数时，可使用已有控制台/巡检能力；脚本本身不进行远端验证。

## 停用任务后续重新启用

- **ODS 配置从停用 `enabled=0` 切换到启用 `enabled=1`**，以及软删除配置重新创建且启用时，本次修订会强制重新入队，复用 FileId、刷新现行模板参数。即使停用时 Dataphin 配置不齐、未完成下线而保留旧“已发布”状态，也不再因此跳过重新提交。
- 后台真正提交时读取当前小时/天调度与就绪失败重试配置，因此这些停用任务本次可以不处理，待以后重新启用并发布成功时应用当时最新的配置。
- 条件是 Dataphin 连接和全部必需计算模板配置齐全，后台已加载新配置并正常执行。未配置重试组时仍保留远端原策略；配置不齐时启用本身不会入队，补齐后需用现有「创建/重新发布」入口补发。
- **仅修改已启用配置或仅重新启用源库，不等于把所有 ODS 就绪任务重新发布。** 源库启用流程只自动入队库级链路。仍为 `enabled=1` 的就绪配置没有 0→1 事件，需要用本脚本或单项重新发布。
- 手工暂停/下线节点但未停用 ODS 配置，也不等于 ODS 的重新启用事件；脚本不会恢复它们，需显式选择发布。
