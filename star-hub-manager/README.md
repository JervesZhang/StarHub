# star-hub-manager

StarHub 海外接入控制面。保留 CDC Connector、接入队列、位点、binlog、Schema 元数据、审批、RBAC、告警、审计与 SSO/登录；Landing 改为 S3，调度改为 Airflow DAG 登记，仓改为 Databricks Unity Catalog。

成功响应为业务 JSON；失败为 `{"detail": ...}`。`downstream_refs` 与审批 `approval_required` 仍返回 409 / 202。

## 初始化数据库

```bash
mysql < sql/mysql_schema.sql
# 已有 CDC 元数据库升级：
# mysql < sql/mysql_alter_starhub.sql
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

CDC 新建/启用必须使用已登记 S3 源，默认本区 Landing。`POST /api/v1/jobs` 提交后进入 `pending_classify` → `pending_approval` → `enabled`。Connector 与 DAG 仅在接入审批通过后创建。

Airflow / S3 / Databricks / 湖仓引擎未配置时，相关查询返回 503，不会假装 DAG 已运行。

## 主要 API

见前端 PRD §8。不暴露 `/api/v1/dataphin/*`。CDC 内部仍使用 `cdc_*` 表；海外任务使用 `hub_*` 表。
