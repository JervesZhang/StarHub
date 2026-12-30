# cdc-manager curl 操作手册（ECS）

> 本文仅供查阅旧版 CDC 控制台。StarHub 已移除 Dataphin 调度、手动 finalize 和删除加载记录接口。当前接口及鉴权要求见[后端接口文档](后端接口文档.md)。

前端未就绪时，在 **ECS Linux** 上用 `curl` 操作控制面。本文按日常接入顺序给出可复制命令。API 总表见 [README](../README.md)。

服务默认 `http://127.0.0.1:8080`。从其他机器调用时把 `BASE` 改成 ECS 内网地址。安全组只放行 VPC，不要把 `8080` 开到公网。

失败体一律 `{"detail":"..."}`。标识符（实例/库/表名）仅允许 `[A-Za-z0-9_]`。

---

## 1. 环境变量

整段操作只改这一处：

```bash
BASE=http://127.0.0.1:8080
INSTANCE=shop
SCHEMA=orders
TABLE=order
HOUR=$(TZ=Asia/Shanghai date -d '1 hour ago' +%Y%m%d%H)   # 上一业务小时 yyyyMMddHH
```

`HOUR` / `biz_hour_key` 必须是 **`PARTITION_TIMEZONE`** 下的 `yyyyMMddHH`，与 Sink `timezone`、OSS `hr=`、Dataphin `bizdate`/`bizhour` 一致。国内默认 `Asia/Shanghai`。控制面 MySQL `DATETIME` 仍按 UTC 写入。

当前时区：

```bash
curl -sS "$BASE/health"
# {"status":"ok","timezone":"Asia/Shanghai"}
```

---

## 2. 鉴权

写接口（接入 / 实例 / Connector 变更、刷新、采集 offset、删除加载记录、审计）需要登录。例外：

| 接口 | 鉴权 |
| --- | --- |
| `GET /health`、列表/详情、`GET /status/*`（不含 refresh/collect）、`GET /schema/*` | 不强制 |
| `POST /status/readiness/evaluate`、`POST /status/readiness/.../finalize` | 不强制（Dataphin 直调，靠 VPC 隔离） |
| `DELETE /status/load-records/...`、其余写接口、`GET /audit` | 需要 Bearer |

### 2.1 保持鉴权（推荐）

默认引导账号 `admin` / `admin`（`AUTH_BOOTSTRAP_*`）。生产务必改密。

```bash
TOKEN=$(curl -sS -X POST "$BASE/api/v1/auth/login" \
  -H 'Content-Type: application/json' \
  -d '{"username":"admin","password":"admin"}' \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['token'])")

AUTH=(-H "Authorization: Bearer $TOKEN")

curl -sS "${AUTH[@]}" "$BASE/api/v1/auth/me"
```

token 默认 7 天（`AUTH_TOKEN_TTL_SEC=604800`）。过期重新登录。也可打开 `http://<ecs>:8080/docs` 在 Authorize 里填 Bearer。

### 2.2 临时关闭鉴权

`.env`：

```env
AUTH_ENABLED=false
```

必须重启 uvicorn（`get_settings` 有缓存）。之后写接口不再要 token，操作人用请求头：

```bash
AUTH=(-H "X-Operator: ops")
```

不传则审计记 `anonymous`。也可 `?operator=ops`。仅本机 / 内网临时联调用；共享环境保持鉴权开启。

后面写接口一律带 `"${AUTH[@]}"`。

---

## 3. 日常接入顺序

### 3.1 查模板与实例

```bash
curl -sS "$BASE/api/v1/templates"
curl -sS "$BASE/api/v1/templates/source"
curl -sS "$BASE/api/v1/instances"
```

系统模板 `source` / `sink` / `schema_sink` 禁删、role 固定。接入时只读表渲染 Connector，不要手搓 `POST /connectors`。

### 3.2 建实例

```bash
curl -sS -X POST "$BASE/api/v1/instances" \
  "${AUTH[@]}" \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "'"$INSTANCE"'",
    "db_host": "rm-xxxx.mysql.rds.aliyuncs.com",
    "db_port": 3306,
    "db_user": "cdc",
    "db_password": "REPLACE_ME"
  }'
```

改连接信息（密码留空或不传表示不改）：

```bash
curl -sS -X PUT "$BASE/api/v1/instances/$INSTANCE" \
  "${AUTH[@]}" \
  -H 'Content-Type: application/json' \
  -d '{
    "db_host": "rm-xxxx.mysql.rds.aliyuncs.com",
    "db_port": 3306,
    "db_user": "cdc",
    "db_password": "REPLACE_ME"
  }'
```

详情（含库/表，密码脱敏）：

```bash
curl -sS "$BASE/api/v1/instances/$INSTANCE"
```

### 3.3 接入库 + 表

先列源库（SHOW DATABASES），再看源库有哪些表、哪些已接入（`onboarded`）。库级 latest **默认不带 columns**：

```bash
curl -sS "$BASE/api/v1/schema/mysql/databases?instance=$INSTANCE"
curl -sS "$BASE/api/v1/schema/mysql/latest?instance=$INSTANCE&schema=$SCHEMA"
```

接入：本服务 **先预建全部业务 Topic、schema history topic 与启用 schema change 时的 `topic.prefix`**，再按模板创建 Source + Sink；全局复用 `kafka2oss-schema_changes`。已有 schema topic 会只读校验单分区、副本数和无限保留配置；不安全或没有读取权限时阻断接入，不自动修正 Kafka 配置。

```bash
curl -sS -X POST "$BASE/api/v1/instances/$INSTANCE/schemas" \
  "${AUTH[@]}" \
  -H 'Content-Type: application/json' \
  -d '{
    "schema_name": "'"$SCHEMA"'",
    "tables": ["order", "order_item"],
    "topic_partitions": 1
  }'
```

可选字段：`kafka_hosts`、`oss_endpoint`、`oss_bucket`、`oss_region`（默认 `cn-hangzhou`）、`workspace_name`。

Topic 预建失败返回 **502**，未动 Connect、DB 事务回滚。排障后原命令重试即可。

命名约定：

| 对象 | 名称 |
| --- | --- |
| Source | `cdc2kafka-{instance}-{schema}` |
| Sink | `kafka2oss-{instance}-{schema}` |
| Schema Sink | 全局唯一 `kafka2oss-schema_changes` |
| 数据 Topic | `cdc.{instance}.{schema}.{table}` |
| `topic.prefix` | 固定 `cdc.{instance}` |

schema_sink 不健康 **不阻断** 业务落地。旧名 `kafka2oss-schema_changes-{instance}` 应下线，避免双写。

列库：

```bash
curl -sS "$BASE/api/v1/instances/$INSTANCE/schemas"
```

### 3.4 增删表

```bash
# 加表：入队（queued=true）。接入队列在 init connector 空闲时串行执行：
# 预建 Topic → PUT 增量 Source table.include.list（PUT 会重配并重启 task，不要再 POST restart）
# → 合并本库全部 pending 任务表启动一轮 init connector 全量初始化
# 该表正在初始化执行中则 409；执行失败写在任务 error_message，回退 pending 重试
curl -sS -X PATCH "$BASE/api/v1/instances/$INSTANCE/schemas/$SCHEMA/tables" \
  "${AUTH[@]}" \
  -H 'Content-Type: application/json' \
  -d '{"add":["refund"],"remove":[]}'

# 停用表：只 enabled=0，PUT include.list，不 POST restart，不删 Connector
curl -sS -X PATCH "$BASE/api/v1/instances/$INSTANCE/schemas/$SCHEMA/tables" \
  "${AUTH[@]}" \
  -H 'Content-Type: application/json' \
  -d '{"add":[],"remove":["refund"]}'
```

### 3.5 手动全量初始化

PATCH 新增表会自动入队初始化。补跑或指定表：

```bash
curl -sS -X POST "$BASE/api/v1/instances/$INSTANCE/schemas/$SCHEMA/snapshot" \
  "${AUTH[@]}" \
  -H 'Content-Type: application/json' \
  -d '{"tables":["order"]}'
```

初始化只入队（`queued=true`），不再发 Debezium signal。接入队列在 init connector
（`cdc2kafka-init-{instance}-{schema}`，`snapshot.mode=initial_only`）空闲时把该库全部
pending 任务合并为一轮：先确认增量 connector **存在且已有落盘位点**（判据是位点已提交、
而非 RUNNING：消费起点 P1 由已提交位点确定，位点未落盘时本库任务回 pending、下一 tick
再来，不做预建 / PUT），再删除旧 init connector 与其 offsets、**确认位点已清空**后重建（`stop → DELETE
offsets → 确认 → DELETE connector → POST /connectors`），冷启动即快照。确认不可省：
`DELETE /connectors/{name}` 不删 offsets，对不存在的 connector 删 offsets 可能 404，stop 后还可能有
迟到提交写回位点；残留位点若不带 `snapshot=true` 标记，同名重建会被 Debezium 判为「快照已完成」而跳过，
本轮不产数据却会被判成功。确认放在 `DELETE connector` 之前（connector 还在，`GET /connectors/{name}/offsets`
即有权威答案），只有本轮开始时 connector 本就不存在时才退化为扫 `connect-offsets` topic；扫到残留时按扫描读到的
**原始 key 字节 + 所在分区**重放 tombstone 自救（官方 `DELETE .../offsets` 对已不存在的 connector 只剩 404；
分区必须取自扫描结果，手工拼 key 或让分区器重算都可能写错分区而静默失效），写后仍要再次确认为空才建连，
修复尝试按 5 分钟冷却节流。读到任何残留位点或读不到结论都不带旧位点建连（本库任务回 pending 下一 tick 再来）。
轮次不存在 resume/续跑，要么成功要么失败，故该 connector 不开放 resume / pause / restart（接口 409）。
监测线程（默认 60s，`INIT_MONITOR_INTERVAL_SEC`）在快照结束（本轮清空 offsets 后新写入
的位点存在且无 `snapshot=true`；轮次启动不足 `INIT_MONITOR_MIN_AGE_SEC` 默认 120s 不判定）
后 stop connector 并把任务标记成功。该判定不要求监测到 `snapshot=true`，快照再快也能收尾；
若 connector 已 STOPPED 而本轮位点始终没落盘（`init connector stopped without offsets`）
或仍带 `snapshot=true`（`init connector stopped before snapshot completed`），该轮判失败——
连接器已停则快照不可能再完成，重新入队即触发全新冷启动轮次。Connect 侧报 FAILED
（含 task 已 FAILED 而 connector 仍报 RUNNING 的未自愈情形）同样直接判失败，不受最小观察期约束。
同表正在初始化或已在队列中则 409。轮次运行期间 `GET /status/readiness` 的
init 仅挡本轮表清单：清单内未落地表 `snapshot_in_progress=true`；不再整库强制 `all_landing_ready=false`。返回 `init_rounds`（含 tables）。

---

## 4. Connector 运维

```bash
curl -sS "$BASE/api/v1/connectors"
curl -sS "$BASE/api/v1/connectors?instance=$INSTANCE&schema=$SCHEMA"
curl -sS "$BASE/api/v1/connectors?role=source"

curl -sS "$BASE/api/v1/connectors/cdc2kafka-$INSTANCE-$SCHEMA"
curl -sS "$BASE/api/v1/connectors/kafka2oss-$INSTANCE-$SCHEMA"
curl -sS "$BASE/api/v1/connectors/kafka2oss-schema_changes"

curl -sS -X POST "$BASE/api/v1/connectors/cdc2kafka-$INSTANCE-$SCHEMA/pause"   "${AUTH[@]}"
curl -sS -X POST "$BASE/api/v1/connectors/cdc2kafka-$INSTANCE-$SCHEMA/resume"  "${AUTH[@]}"
curl -sS -X POST "$BASE/api/v1/connectors/cdc2kafka-$INSTANCE-$SCHEMA/stop"    "${AUTH[@]}"
curl -sS -X POST "$BASE/api/v1/connectors/cdc2kafka-$INSTANCE-$SCHEMA/restart" "${AUTH[@]}"
```

改配置用 PUT。响应里的 `***` **禁止原样 PUT 回去**（会把密钥写成星号）。只提交要改的键；未改的 secret 由服务端合并。键值为 `null` 表示从配置中删除（例如 Schema Sink 从 `topics` 切到 `topics.regex`）。

```bash
curl -sS -X PUT "$BASE/api/v1/connectors/cdc2kafka-$INSTANCE-$SCHEMA/config" \
  "${AUTH[@]}" \
  -H 'Content-Type: application/json' \
  -d '{"config":{"snapshot.mode":"when_needed"}}'
```

全局 Schema Sink 订阅 `cdc.{instance}`（`include.schema.changes`），正则须为 `cdc\.[^.]+`，且不能同时带 `topics`：

```bash
curl -sS "$BASE/api/v1/connectors/kafka2oss-schema_changes"
curl -sS "$BASE/api/v1/templates/schema_sink"

curl -sS -X PUT "$BASE/api/v1/connectors/kafka2oss-schema_changes/config" \
  "${AUTH[@]}" \
  -H 'Content-Type: application/json' \
  -d '{"config":{"topics.regex":"cdc\\.[^.]+","topics":null}}'

curl -sS -X POST "$BASE/api/v1/connectors/kafka2oss-schema_changes/restart" "${AUTH[@]}"
```

库里模板 `ON DUPLICATE KEY` 不会覆盖已有 `config_json`。现网 `GET /templates/schema_sink` 若仍是 `topics`，把整份 `config` 改成与 `kafka2oss-schema_changes.json` 一致再 `PUT /api/v1/templates/schema_sink`。

已存在的 Sink 不会因改 `.env` 自动换 `timezone`。换时区后需 PUT 配置或停用库后重建。

日常不要 `POST /api/v1/connectors` 手搓新建（会绕过模板）。

---

## 5. 运行状态与落地闸门

后台循环：Connector status 默认 30s；**采集与就绪评估同节拍**，Kafka 消费位点 + Binlog 消费进度采集默认 300s（`OFFSET_INTERVAL_SEC`），每轮采集 commit 后立即评估（评估读到本轮最新样本）；就绪评估起评闸为分区时区分钟 >= `READINESS_EVAL_START_MINUTE`（默认 :05），上一小时落地就绪后本小时不再重评，`READINESS_EVAL_INTERVAL_MIN`（默认 0=每轮都评）可进一步节流；init connector 监测默认 60s；接入队列默认 15s；`cdc_consumer_offset` 与 `cdc_binlog_offset_history` 按 `OFFSET_HISTORY_RETENTION_DAYS`（默认 30 天）天级清理。落地 Signal② 为 **小时结束 + `QUIET_WINDOW_SEC`（默认 300s）**，不再 List OSS。

```bash
# Signal⓪ Connector 健康
curl -sS "$BASE/api/v1/status/connectors?instance=$INSTANCE&schema=$SCHEMA"
curl -sS -X POST "$BASE/api/v1/status/connectors/refresh" "${AUTH[@]}"

# 已接入实例/库/表 + Connector + 分区推进（默认不含 config）
curl -sS "$BASE/api/v1/status/inventory?instance=$INSTANCE&schema=$SCHEMA&biz_hour_key=$HOUR"

# 落地/分区就绪。Dataphin 闸门看 all_landing_ready（按结束小时）
# 已启用但无就绪行的表列入 missing_tables 并阻断该值
# init 仅挡本轮表清单；清单内未落地表 snapshot_in_progress=true，不再整库强制 all_landing_ready=false
curl -sS "$BASE/api/v1/status/readiness?instance=$INSTANCE&schema=$SCHEMA&biz_hour_key=$HOUR"
curl -sS "$BASE/api/v1/status/readiness?instance=$INSTANCE&schema=$SCHEMA&from_hour=${HOUR}&to_hour=${HOUR}"

# 立即评估（可不登录）
curl -sS -X POST "$BASE/api/v1/status/readiness/evaluate?biz_hour_key=$HOUR&instance=$INSTANCE&schema=$SCHEMA"

# Signal③ ODS 后 finalize（一般由 Dataphin 调，可不登录）
curl -sS -X POST "$BASE/api/v1/status/readiness/$INSTANCE/$SCHEMA/$TABLE/$HOUR/finalize" \
  -H 'Content-Type: application/json' \
  -d '{"ods_consumed":true}'

# Offset（from/to 为 UTC ISO，筛 collect_ts）
curl -sS "$BASE/api/v1/status/offsets?instance=$INSTANCE&schema=$SCHEMA&table=$TABLE&limit=50"
curl -sS -X POST "$BASE/api/v1/status/offsets/collect" "${AUTH[@]}"

# Binlog 消费进度（source/source_init 双角色；含源库当前位点与落后字节）
# master_binlog_file_bytes / master_binlog_expire_sec 为该轮从源库取回的
# max_binlog_size 与 binlog 保留窗口；behind_bytes 按前者估算（无需手工配置）
# init connector 仅在运行中（快照/初始化阶段）采集，收尾停止后其最新位点行已清理，不再返回
curl -sS "$BASE/api/v1/status/binlog-offsets?instance=$INSTANCE&schema=$SCHEMA&limit=50"
curl -sS -X POST "$BASE/api/v1/status/binlog-offsets/collect" "${AUTH[@]}"

# ODS/DWD 加载记录（Dataphin 直连 MySQL 写入 cdc_load_record；layer=stg 仅存量）
curl -sS "$BASE/api/v1/status/load-records?instance=$INSTANCE&schema=$SCHEMA&layer=ods&from_hour=$HOUR&to_hour=$HOUR"
curl -sS "$BASE/api/v1/status/load-summary?biz_hour_key=$HOUR&instance=$INSTANCE&schema=$SCHEMA"
curl -sS "$BASE/api/v1/status/ingest-volume?from_hour=${HOUR:0:8}0000&to_hour=$HOUR"
curl -sS "$BASE/api/v1/status/dwd-stats?instance=$INSTANCE&schema=$SCHEMA"

# 强制重跑：删控制面幂等键（不删仓内数据；删 ods 同时解开 Signal③），再重提 Dataphin 对应层任务
curl -sS -X DELETE "$BASE/api/v1/status/load-records/$INSTANCE/$SCHEMA/$TABLE/ods/$HOUR" "${AUTH[@]}"
```

`layer`：`ods` | `dwd_cur` | `dwd_chain` | `dwd_hi` | `dwd_di` | `dwd_hf` | `dwd_df`（`stg` 仅存量）。`status`：`ok` | `failed` | `skipped`。新链路强制重跑只删 `ods` 及对应 DWD 层。

就绪查询还可筛 `landing_ready=true|false`、`is_ready=true|false`。

---

## 6. Schema 查询

读 StarRocks `ingestion_cdc`（需 `STARROCKS_HOST`）。仓内 ODS 表名 `ods_{schema}__{table}_{instance}_hi`；存量 `stg_*` 仅割接核对后 DROP。DWD `ods_cdc_{schema}__{table}_{instance}_{mode}`。仓内库/表下拉分别 `GET /schema/warehouse/schemas?instance=`、`GET /schema/warehouse/tables?instance=&schema=`（读控制面 `cdc_schema` / `cdc_table`，可再加 `layer=`；`layer=dwd` 时表清单读 `cdc_dwd_table`）。

库级 latest 默认 `include_columns=false`（无 `columns`、不算列数）。新建 DWD 选表加 `onboarded_only=true`。单表 latest / 对照才带 columns。仓内结构列表同样用库级 warehouse latest（默认不拉物理列）。`layer=stg` 单表 latest 含 `struct_fields`（`after` STRUCT 拆解），仅存量。

```bash
curl -sS "$BASE/api/v1/schema/mysql/latest?instance=$INSTANCE&schema=$SCHEMA"
curl -sS "$BASE/api/v1/schema/mysql/latest?instance=$INSTANCE&schema=$SCHEMA&include_columns=false&onboarded_only=true"
curl -sS "$BASE/api/v1/schema/mysql/latest?instance=$INSTANCE&schema=$SCHEMA&table=$TABLE"
curl -sS "$BASE/api/v1/schema/mysql/history?instance=$INSTANCE&schema=$SCHEMA&table=$TABLE&limit=20"
curl -sS "$BASE/api/v1/schema/mysql/history?instance=$INSTANCE&schema=$SCHEMA&table=$TABLE&ddl_type=ALTER&evolved=false&from=2026-08-01T00:00:00Z&to=2026-08-19T00:00:00Z"

curl -sS "$BASE/api/v1/schema/warehouse/schemas?instance=$INSTANCE"
curl -sS "$BASE/api/v1/schema/warehouse/tables?instance=$INSTANCE&schema=$SCHEMA"
curl -sS "$BASE/api/v1/schema/warehouse/tables?instance=$INSTANCE&schema=$SCHEMA&layer=dwd"
curl -sS "$BASE/api/v1/schema/warehouse/ods/latest?instance=$INSTANCE&schema=$SCHEMA"
curl -sS "$BASE/api/v1/schema/warehouse/ods/latest?instance=$INSTANCE&schema=$SCHEMA&table=$TABLE"
curl -sS "$BASE/api/v1/schema/warehouse/dwd/latest?instance=$INSTANCE&schema=$SCHEMA"
curl -sS "$BASE/api/v1/schema/warehouse/dwd/latest?instance=$INSTANCE&schema=$SCHEMA&table=$TABLE&mode=hi"
curl -sS "$BASE/api/v1/schema/warehouse/ods/history?instance=$INSTANCE&schema=$SCHEMA&table=$TABLE&evolved_only=true"
# 存量 STG（割接前确认 DROP）
curl -sS "$BASE/api/v1/schema/warehouse/stg/latest?instance=$INSTANCE&schema=$SCHEMA&table=$TABLE"
curl -sS "$BASE/api/v1/schema/warehouse/stg/history?instance=$INSTANCE&schema=$SCHEMA&table=$TABLE"
curl -sS "$BASE/api/v1/schema/warehouse/dwd/history?instance=$INSTANCE&schema=$SCHEMA&table=$TABLE"
```

`layer=dwd` 按 `cdc_dwd_table.mode` 拆行（`warehouse_table=ods_cdc_{schema}__{table}_{instance}_{mode}`，`warehouse_db=business_db`）。`applied_to_dwd` 来自 `last_evolved_at >= schema_evolved_at`（按表+mode 近似）；`evolved_only` 仍滤 `schema_evolved`。分页 `limit`/`offset` 按源事件。

`instance+schema` 且不带 `table` 时，`/schema/mysql/latest` 列出源库全部 BASE TABLE，并带 `onboarded`。

---

## 7. DWD 表配置

Dataphin DWD 任务读 `cdc_dwd_table`，不经 HTTP 写加载记录。

```bash
curl -sS "$BASE/api/v1/instances/$INSTANCE/schemas/$SCHEMA/dwd-tables"
curl -sS "$BASE/api/v1/instances/$INSTANCE/schemas/$SCHEMA/dwd-tables?table=$TABLE"

curl -sS -X POST "$BASE/api/v1/instances/$INSTANCE/schemas/$SCHEMA/dwd-tables" \
  "${AUTH[@]}" \
  -H 'Content-Type: application/json' \
  -d '{
    "src_table": "order",
    "table_mode": "hi",
    "business_db": "dw",
    "pk_columns": ["id"],
    "track_columns": [],
    "enabled": true
  }'

curl -sS -X PUT "$BASE/api/v1/instances/$INSTANCE/schemas/$SCHEMA/dwd-tables/order/hi" \
  "${AUTH[@]}" \
  -H 'Content-Type: application/json' \
  -d '{"enabled":true,"pk_columns":["id"]}'

curl -sS -X DELETE "$BASE/api/v1/instances/$INSTANCE/schemas/$SCHEMA/dwd-tables/order/hi" \
  "${AUTH[@]}"
```

`table_mode`：`cur` | `chain` | `hi` | `di` | `hf` | `df`。可选 `partition_live_number`（≥1）。

---

## 8. 模板与审计

```bash
curl -sS -X PUT "$BASE/api/v1/templates/source" \
  "${AUTH[@]}" \
  -H 'Content-Type: application/json' \
  -d '{"remark":"prod source"}'

curl -sS "${AUTH[@]}" "$BASE/api/v1/audit?limit=50"
curl -sS "${AUTH[@]}" "$BASE/api/v1/audit?operator=admin&target=$INSTANCE&limit=20"
curl -sS "${AUTH[@]}" "$BASE/api/v1/audit?action=create_schema&from=2026-08-01T00:00:00Z&to=2026-08-18T00:00:00Z"
```

改仓库 `templates/kafka-connector/*.json` 后：`python3 scripts/gen_template_seed.py`，再执行种子 SQL。`ON DUPLICATE KEY` **不覆盖**已有 config。模板 secret 键只允许 `${placeholder}`。

审计 `operator` 与目录 `created_by` / `updated_by` 取自登录用户；后台循环记 `system`。

---

## 9. 停用与删除

停用/删除若存在下游引用，返回 **HTTP 409**：

```json
{"detail":{"code":"downstream_refs","message":"无法停用库：存在下游引用（DWD 配置 order_item.hi）。请先处理后再试。","refs":[{"kind":"dwd","name":"order_item.hi"}]}}
```

须先删 DWD，再移出表/停用库；须先停用全部已启用库，再删实例。无 `force` 级联。

```bash
# 停用库并删除该库 Source/Sink（该库有 DWD 时 409）
curl -sS -X DELETE "$BASE/api/v1/instances/$INSTANCE/schemas/$SCHEMA" "${AUTH[@]}"

# 删单个 Connector（所属库仍启用时 409；一般走停用库）
curl -sS -X DELETE "$BASE/api/v1/connectors/cdc2kafka-$INSTANCE-$SCHEMA" "${AUTH[@]}"

# 删实例（有已启用库时 409）
curl -sS -X DELETE "$BASE/api/v1/instances/$INSTANCE" "${AUTH[@]}"
```

---

## 10. 排障

| 现象 | 处理 |
| --- | --- |
| `401 not authenticated` | 登录取 token，或确认 `AUTH_ENABLED` 与是否已重启 |
| `401 invalid token` / `token expired` | 重新 `POST /auth/login` |
| `400` Connect 配置非法 | 看 `detail` 中 Connect REST 原文，改配置后重试 |
| `502` 接入 / 加表 | Kafka 不可达或副本数不足。Topic 预建失败已回滚，修好重试 |
| `503` 依赖未就绪 | `confluent_kafka_not_installed`：venv 内 `pip install 'confluent-kafka[avro]>=2.6.0'` 后重启；`kafka_bootstrap_empty`：配 `KAFKA_BOOTSTRAP` |
| `504` 上游超时 | Connect / Kafka / 源库 / StarRocks 超时，查网络与对端负载后重试 |
| Connector 不健康 | `GET /status/connectors` → 按实际态 pause/resume/stop/restart（互斥则 409）；看 Connect 日志 |
| `all_landing_ready=false` | 看 `missing_tables`、各表 `landing_ready`、quiet window、offset lag、binlog 追平（notes 里 `binlog_not_caught_up`）；表级 `snapshot_in_progress=true` 表示该表仍在本轮 init 清单且未落地 |
| `409` 表正在初始化 | 该表在执行中的 init 轮次里；等监测线程 stop connector 收尾（`GET …/onboard-tasks` 看进度），或停用库 |
| 空表挡闸门 | 预建 Topic 后空 Topic 按 lag=0 通过，不应再挡整库 |
| Schema 查询空 / 连不上 | 配 `STARROCKS_HOST`；源表 latest 会连源库 |
| 密码/配置回显 `***` | 只写不读；禁止把 `***` PUT 回 config |
| 改 `.env` 不生效 | 重启进程 |
| 换时区后 Sink 仍旧 | PUT Sink `timezone` 或停用库后重建 |

禁止在 Dataphin `cdc_ods_load` / `cdc_schema_ingestion` 中调用 Connect REST；落地闸门只 HTTP 查本服务。
