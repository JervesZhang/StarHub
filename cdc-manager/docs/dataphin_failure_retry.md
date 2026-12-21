# Dataphin 执行失败自动重试

这是 Dataphin 周期实例执行失败后的自动重试策略，不是 CDC Manager 创建、提交、发布任务失败后的队列重试。

## 配置

在服务 `.env` 中按需添加以下配置（示例数值，不是默认值）：

```dotenv
# 接入 DAG：schema_ingestion、schema_evolve、ods_load、dwd_load，以及存量 stg_load
DATAPHIN_INGESTION_RETRY_INTERVAL=60
DATAPHIN_INGESTION_RETRY_TIMES=3

# DWD 就绪检测：小时级和天级均使用这组配置
DATAPHIN_READINESS_RETRY_INTERVAL=60
DATAPHIN_READINESS_RETRY_TIMES=5
```

- 按计算模板区分任务类别，不依赖任务名、目录或调度周期。
- 每组间隔和次数必须同时配置，允许只配置一组；另一组保留任务原有策略。
- 间隔为正整数，次数为非负整数，0 会显式传给 API，不会因假值判断而被忽略；最终可用范围以服务端校验为准。
- 两组默认均不配置，SubmitCommand 不传 ExecuteRerunConfig，保留任务当前策略。
- **间隔按 CustomRerunInterval 的 API 原值传递，不做单位换算。当前接口文档未注明单位及上限，请按目标 Dataphin 环境控制台的约定填写，不能直接假定为秒或分钟。**
- 不要把未配置的整数项写成空值；保持整组省略或注释。

## 更新和发布

仅支持 BASIC 项目：准备提交内容（包含队列依赖、当前调度与已配置的重试参数）→ SubmitBatchTask。首次发布与重新发布复用同一路径，本次成功响应返回 NodeId 即直接生效，不要求 SubmitId、不查待发布记录、不调用独立发布接口，也不额外回读配置。**不追加 UpdateBatchTask 调用，无需配置项目模式**。

在现有 SubmitCommand 的模板、调度、上游等字段之外，附加完整的 ExecuteRerunConfig。以下仅展示重试相关字段：

```json
{
  "ProjectId": 10121101,
  "FileId": 12113111,
  "ExecuteRerunConfig": {
    "FollowSystem": false,
    "CustomRerunInterval": "60",
    "CustomRerunTimes": "3"
  }
}
```

接口说明：ExecuteRerunConfig 不传时保留当前配置，传入时整体替换，所以每次同时传递三个字段。自定义间隔和次数为字符串类型。不会传 RetryOnTimeoutEnable，也不会改动代码、调度和上游依赖。

SubmitBatchTask 仍使用 SDK 模型，序列化时补回旧 SDK 2.12.0 from_map 丢弃的 ExecuteRerunConfig，并继续过滤自动生成的空 ParamList。模板、调度和依赖仍由原 SDK 模型序列化。重试配置与其他任务参数在一次提交中生效，提交失败不会继续发布。

修改配置后需要重启服务以重新加载配置。新建或重新入队的任务在下一次提交时应用对应策略。**存量已发布任务不会自动批量修改**：在任务行点「重新发布」（`POST /api/v1/dataphin/tasks/{id}/publish`；就绪任务也可用 `POST /api/v1/dataphin/readiness/publish`），将任务复位为 `pending`，后台复用 FileId 后沿用首次发布路径重新提交，不先下线或删除节点。未发布节点也统一入队提交，无需先在控制台提交待发布记录。排队中 / 处理中禁止重复发布，已停用或删除的源库 / DWD 不允许发布。失败后可使用队列「重试」；就绪任务也可使用创建 / 重新入队接口。仅同步状态或重启服务不会应用新策略。本次成功响应必须返回 NodeId，不能使用旧生产状态判定提交成功。排队 / 执行期间拒绝重复发布及手工下线，避免刚下线又被后台重新发布；停用 / 删除源表仍由原流程取消队列并下线。

移除配置也不会重置已写入 Dataphin 的策略；如需恢复跟随系统设置，应在 Dataphin 控制台调整。

## 批量就绪任务修订

使用 `python scripts/republish_dataphin_readiness.py` 预览、加 `--apply` 入队；过滤已停用/删除来源及暂停/下线等任务，复用 BASIC 首次发布路径。ODS 配置以后从停用切换为启用时强制重新入队，并在后台提交时读取最新配置。执行条件、状态过滤和结果确认详见 [操作说明](dataphin_readiness_republish.md)。

## 官方接口

[阿里云 SubmitBatchTask 文档](https://help.aliyun.com/zh/dataphin/semimanaged-v4/user-guide/api-dataphin-public-2023-06-30-submitbatchtask)
