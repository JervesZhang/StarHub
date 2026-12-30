# star-hub-manager

StarHub 海外接入控制面。每个数据中心独立部署、独立配置。保留 CDC Connector、接入队列、位点、binlog、Schema 元数据、审批、RBAC、告警、审计与 SSO/登录；Landing 为本区唯一 S3，调度改为 Airflow DAG 登记，仓改为 Databricks Unity Catalog。

接入类型为 CDC 同步、湖仓同步、二三方采集。`ingest_type` 为 `cdc` / `jdbc` / `api`。湖仓同步只允许跨数据中心读取其它中心 StarRocks 公共数仓。二三方采集通过 `POST /api/v1/collect/jobs` 创建入湖任务，通过 `POST /api/v1/collect/jobs/{job_id}/partitions/{partition_key}/push` 推送数据，由 Manager 写入本区 S3。

成功响应为业务 JSON；失败为 `{"detail": ...}`。`downstream_refs` 与审批 `approval_required` 仍返回 409 / 202。

## 初始化数据库

```bash
mysql < sql/mysql_schema.sql
# 已有 CDC 元数据库升级：
# mysql < sql/mysql_alter_starhub.sql
# mysql < sql/mysql_alter_prd_v241.sql
# 已有 StarHub 库升级到 PRD v2.41：
# mysql < sql/mysql_alter_prd_v241.sql
```

库名默认 `starhub_metadata`。控制面 `DATETIME` 存 UTC；API 绝对时间按 `PARTITION_TIMEZONE`（默认 `Asia/Singapore`）输出带偏移量的 ISO8601。

## 运行

```bash
cd star-hub-manager
python -m venv .venv
.venv\Scripts\activate
.venv\Scripts\python -m pip install -r requirements.txt
copy .env.example .env
python run.py
```

默认监听 `0.0.0.0:8080`，可用 `STARHUB_MANAGER_PORT` 覆盖。健康检查 `GET /health` 返回 `{status, timezone, region, env}`；Airflow / S3 / Databricks 仅在实际探测后才出现对应字段。

一个 Manager 只配置一个 S3 源，由管理员或数据治理登记。当前数据中心全部集成任务写入该 S3，接入请求不可指定 bucket。`POST /api/v1/jobs` 提交后进入 `pending_approval` → `enabled`。Connector 与 DAG 仅在接入审批通过后创建。全部任务入湖，不登记 `done_ready`。一期不做数据标注。

Airflow 对接 AWS MWAA Airflow 3.3.1：Manager 用 IAM 调用 `create_web_login_token`，再 `POST /pluginsv2/aws_mwaa/login` 换 JWT，随后访问 `/api/v2`。自建环境仍可用 `POST /auth/token`。Airflow / S3 / Databricks / 湖仓引擎未配置时，相关查询返回 503，不会假装 DAG 已运行。

## DAG 发布现状与设计文档

已实现 **异步配置发布 → S3 不可变版本/current 条件写入 → Airflow 精确版本确认 → 恢复/暂停 → 状态观测** 的控制面链路，以及独立事务 API/组件审计。已补齐五类内置运行适配器、代码制品发布/回滚、前端期望/发布/实际状态与审计查询。真实环境尚未验收，不能把本地测试等同于已部署。详见 [实现状态与验收边界](docs/starhub_dag_implementation_status.md)。

原始设计与迁移上下文见：

- [`D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_design_index.md`](D:\program\personal\StarHub\star-hub-manager\docs\starhub_dag_design_index.md)

当前设计基线包括：

1. 发布走**异步**。
2. 数据模型**一步到位拆分**。
3. **CDC / JDBC / API 一起做**。
4. **统一审计一起做**。
5. MWAA DAG 配置路径前缀采用 **`starhub/dags/`**。

设计文档保留原始决策；当前可用能力、已知限制与上线前检查以实现状态文档为准。发布受理为 HTTP 202，不等于后台任务已成功。已有库需先手工执行审核后的 `sql/mysql_alter_starhub_dag_release.sql`，启动不自动补表。

当前 AWS 身份模型分两层：

- **Manager 运行身份**：来自部署环境默认 AWS 凭证，例如 EKS ServiceAccount IAM Role / EC2 Instance Role。当前用于调用 MWAA `create_web_login_token`，以及对登记的 S3 `role_arn` 执行 `sts:AssumeRole`。
- **Manager S3 Role**：登记在 S3 源配置中的目标角色，只负责 Landing 数据面读写。当前实现不是让 Manager 直接以运行身份读写 Landing，而是先由运行身份 `AssumeRole` 到该角色后再访问 S3。

命名建议：运行身份使用 `*-runtime` / `*-workload`，不要命名成 `*-s3`；Landing 数据面角色单独使用 `*-s3`。

## 部署提示

- **EKS 部署**：当前部署清单 [`D:\program\personal\StarHub\docs\eks\cdc-manager.yaml`](D:\program\personal\StarHub\docs\eks\cdc-manager.yaml) 使用 `serviceAccountName: cdc-manager`。建议将 Manager 运行身份绑定到该 ServiceAccount，方式可选 IRSA 或 EKS Pod Identity。
- **EC2 / 虚机部署**：建议将 Manager 运行身份绑定到 Instance Profile，由进程直接使用实例默认 AWS 凭证。
- **S3 权限边界**：不要把业务 Landing 的读写权限直接堆到 Manager 运行身份上。当前实现已经支持在 S3 源中登记独立的 `role_arn`，由运行身份先 `AssumeRole` 到 Manager S3 Role，再访问 Landing。
- **排障口径**：若 MWAA 登录失败，先查运行身份是否正确下发；若 S3 探测失败，先查运行身份是否具备 `sts:AssumeRole`，再查 Manager S3 Role 的 Bucket / Object 权限。

## 主要 API

见前端 PRD §8。不暴露 `/api/v1/dataphin/*`。CDC 内部仍使用 `cdc_*` 表；海外任务使用 `hub_*` 表。

本次研发交付、会话同步与验证结果见 [交付清单](docs/starhub_dag_delivery_checklist.md)；固定 Job、部署 manifest、权限和恢复步骤见 [部署手册](../templates/airflow/STARHUB_DEPLOYMENT.md)。
