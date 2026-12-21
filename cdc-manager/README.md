# cdc-manager

MySQL CDC 控制面：Kafka Connector 配置与启停、Connector 健康监测（Signal⓪）、表分区落地/分区就绪（Signal①②③）。分区时区由 **`PARTITION_TIMEZONE`**（IANA）配置，须与 Sink `timezone`、OSS `hr=`、Dataphin `bizdate`/`bizhour` 一致。国内 Dataphin 常用 `Asia/Shanghai`，后续美东可用 `America/New_York`。

Dataphin 代码任务 **不再** 调用 Connect REST；落地闸门只 HTTP 查询本服务。

## Docker 镜像

在仓库根目录构建（构建上下文为 `cdc-manager`，无需复制仓库的其他目录）。**反复打包优先使用下方的独立依赖镜像流程**；原来的一步构建仍然支持：

```sh
docker build -t cdc-manager:local ./cdc-manager
```

运行时注入配置，不把本地 `.env` 或密钥打包进镜像：

```sh
docker network create cdc-network
docker run -d --name cdc-manager --network cdc-network --env-file ./cdc-manager/.env -p 8080:8080 -v cdc-manager-logs:/app/logs cdc-manager:local
```

- 首次运行先参考 `.env.example` 准备 `.env`；供 `--env-file` 使用时采用 `KEY=value` 格式，不要给值包裹引号（Docker 不会像 python-dotenv 一样去掉引号）。
- `MYSQL_DSN`、`KAFKA_CONNECT_URL`、`KAFKA_BOOTSTRAP` 等地址必须能从容器访问；容器内的 `127.0.0.1` 不是宿主机。Docker Desktop 访问宿主机可使用 `host.docker.internal`。
- 元数据库需要按下文“快速开始”预先完成 SQL 初始化；启动阶段会连接数据库，镜像不会附带或自动创建 MySQL、Kafka。
- 上线前替换 `AUTH_SECRET`、`CREDENTIAL_SECRET`、初始管理员密码，并设置正确的 `PARTITION_TIMEZONE`。
- 默认端口为 8080，可用 `CDC_MANAGER_PORT` 覆盖（同时调整端口映射）。健康检查访问 `/health`，日志目录为 `/app/logs`；绑定宿主机目录时需确保 UID/GID 10001 可写。
- 镜像以 UID/GID 10001 运行，保持单进程，不要额外配置多个 Uvicorn worker。
- 基础镜像可通过 `--build-arg PYTHON_BASE=python:3.11-slim` 覆盖；EKS Dockerfile 同样支持 `dependencies` 阶段和 `DEPENDENCIES_IMAGE` 参数。

### 推荐：先构建依赖基础镜像，再打业务镜像

Dockerfile 提供 `dependencies` 阶段。首次下载/解析 requirements.txt 并验收后，后续代码打包指定 `DEPENDENCIES_IMAGE` 直接复用，不再访问 pip 源。requirements.txt 变化时会拒绝旧依赖镜像，需重新准备依赖；Python base/架构变化、安全更新也需要重建。

构建机先更新本次 Dockerfile，在**仓库根目录**执行（Linux/Bash，同一终端）：

```bash
PYTHON_BASE='m.daocloud.io/docker.io/library/python:3.11-slim-bookworm'
PIP_INDEX_URL='https://pypi.tuna.tsinghua.edu.cn/simple'
DEPS_TAG="py311-amd64-$(date -u +%Y%m%d%H%M%S)"
DEPS_IMAGE="cdc-manager-deps:$DEPS_TAG"

# 1. 首次或依赖变化时准备；下载/解析慢只发生在这个阶段。
docker build --progress=plain --platform linux/amd64 \
  --target dependencies \
  --build-arg "PYTHON_BASE=$PYTHON_BASE" \
  --build-arg "PIP_INDEX_URL=$PIP_INDEX_URL" \
  -t "$DEPS_IMAGE" ./cdc-manager &&
docker run --rm --network none --entrypoint python "$DEPS_IMAGE" -m pip check &&
docker run --rm --network none --entrypoint python "$DEPS_IMAGE" \
  -c 'import fastapi, confluent_kafka, pymysql, oss2; print("dependency imports ok")'
```

确认上述整组命令成功后，再执行：

```bash
# 2. 日常代码打包：DEPS_IMAGE 填上面已验收的镜像，不要重新生成一个未构建的标签。
docker build --progress=plain --platform linux/amd64 \
  --build-arg "DEPENDENCIES_IMAGE=$DEPS_IMAGE" \
  -t cdc-manager:1.0.0 ./cdc-manager &&
docker run --rm --network none --entrypoint python cdc-manager:1.0.0 \
  -c 'import fastapi, confluent_kafka; from app.config import Settings; print("application imports ok")'
```

完整的 requirements hash/实际版本记录、ECR 发布并固定依赖 digest、多构建机复用见《[cdc-manager 依赖基础镜像构建指导](../docs/cdc-manager%20依赖基础镜像构建指导.md)》。生产业务镜像使用唯一发布标签/digest，不覆盖回退产物；Kite 的 `CDC_MANAGER_IMAGE` 仍填最终业务镜像，**不能填依赖镜像**。

保持 BuildKit 开启；首次解析仍可能因依赖回溯耗时，基础镜像拉取也有独立网络需求。当前清单是 `>=` 约束，不是 lockfile；复用依赖镜像固定安装结果，但相同清单重新构建可能得到新版本。`PIP_INDEX_URL` 示例仅用于公开源，不得在构建参数中带入私有源账号/密码/Token；源地址与 Python 镜像均需平台审批和实际可达验证。最终 UID/GID、健康检查、配置注入、单进程启动保持不变。

### 构建排障：Dockerfile 语法前端拉取超时

如果日志停在 `resolve image config for docker-image://docker.io/docker/dockerfile:1`，并且 Dockerfile 第1行是 `# syntax=docker/dockerfile:1`，失败的是外部 Dockerfile 语法前端拉取；尚未执行 Python 依赖安装或编译应用。当前默认 Dockerfile 已移除这项不必要的远端依赖，使用 BuildKit 自带前端；仍保留 BuildKit，不关闭构建缓存或修改应用启动方式。

构建机仍使用旧源码时，在仓库根目录执行下面的 Linux/Bash 命令，备份后仅删除第1行的 syntax 指令，然后重试：

```bash
set -euo pipefail
MANAGER_DOCKERFILE="$PWD/cdc-manager/Dockerfile"
cp -p "$MANAGER_DOCKERFILE" "$MANAGER_DOCKERFILE.bak.$(date -u +%Y%m%d%H%M%S)"
sed -i '1{/^# syntax=docker\/dockerfile:/d;}' "$MANAGER_DOCKERFILE"
docker build --progress=plain -t cdc-manager:local "$PWD/cdc-manager"
```

**这不是完全离线构建。** 后续仍需拉取 `python:3.11-slim`（未缓存时），并访问 pip 软件源；三个阶段的网络故障分别排查：

| 失败阶段 | 下一步 |
| --- | --- |
| `docker/dockerfile:1` 元数据超时 | 更新默认 Dockerfile/移除 syntax 指令；确认 CI 没有通过 `BUILDKIT_SYNTAX` 再指定外部前端 |
| `python:3.11-slim` 元数据或镜像层拉取超时 | 让平台配置批准的镜像缓存/仓库或 Docker daemon 代理；可以通过 `PYTHON_BASE` 指定已审批的 Python 3.11 Debian slim 基础镜像（需支持 groupadd/useradd） |
| `RUN python -m pip install` 下载超时 | 排查构建容器的出口、代理和批准的软件源；移除 syntax 指令不会解决这一阶段 |

使用平台基础镜像时（不要原样运行占位符）：

```bash
APPROVED_PYTHON_BASE='<平台已审批的Python3.11-Debian-slim镜像完整地址或digest>'
docker build --progress=plain --build-arg "PYTHON_BASE=$APPROVED_PYTHON_BASE" \
  -t cdc-manager:local "$PWD/cdc-manager"
```

不修改 /etc/hosts 强行绑定 Docker Hub IP，不关闭 TLS 校验，不随意使用公共镜像代理。拉取镜像使用 Docker daemon 的网络/代理配置，不等同于构建容器的代理；daemon 配置变更可能需重启 Docker，由运维评估现有服务影响。不要为了这条错误全局设置 `DOCKER_BUILDKIT=0`。

核对依据：[Dockerfile frontend](https://docs.docker.com/build/buildkit/frontend/)、[Docker daemon proxy](https://docs.docker.com/engine/daemon/proxy/)、[Docker CLI/build proxy](https://docs.docker.com/engine/cli/proxy/)。

## AWS EKS 部署

部署 Namespace 默认 `rootdata-prod`，可通过 `CDC_NAMESPACE` 环境变量或渲染脚本的 `--namespace` 参数设置，清单及 Service DNS 同步渲染；已有 Namespace 可复用，不创建嵌套 Namespace。

当前首次部署清单使用 Kafka PLAINTEXT 无认证配置：Kafka 协议和客户端文件由 ConfigMap 提供，不需要 Kafka 认证 Secret；`cdc-manager-secrets` 及实际需要的存储凭据仍按敏感数据管理。Connect、Registry、manager、front 和 Topic Job 均包含 `role=rootdata:NoSchedule` toleration；若要限定节点池需平台提供实际节点标签后另配 nodeSelector/nodeAffinity。

EKS 已就绪并通过 Kite 管理时，参见《[通过 Kite 部署 AWS EKS CDC 组件](../docs/通过%20Kite%20部署%20AWS%20EKS%20CDC%20组件.md)》，按 Namespace/基础配置（含独立 `02-cdc-manager-config.yaml`）→ 平台 Secret → Topic Job → Registry → Connect → manager → front 分阶段导入。`06-cdc-manager.yaml` 只含 Service 和 Deployment，通过引用读取独立 ConfigMap/Secret；已有经审批的 manager ConfigMap 时跳过默认配置导入，不会在导入 06 时覆盖它。

已有 EKS 平台团队时，可使用《[AWS EKS CDC 部署总览](../docs/AWS%20EKS%20CDC%20部署总览.md)》及《[cdc-manager EKS 生产部署](../docs/cdc-manager%20EKS%20生产部署.md)》。配套文档包含 [Kafka Connect](../docs/Kafka%20Connect%20EKS%20生产部署.md)、[Schema Registry](../docs/Confluent%20Schema%20Registry%20EKS%20生产部署.md) 、[cdc-manager-front](../docs/cdc-manager-front%20EKS%20生产部署.md) 和 [Debezium 2.5→2.7 EKS 升级](../docs/Kafka%20Connect%20Debezium%202.5%20至%202.7%20EKS%20升级指导.md)，Kubernetes 示例在 `docs/eks/`。

四个应用的 AZ 分布均为 `ScheduleAnyway`，允许单 AZ 调度；Connect/Registry 保留各自强制跨节点反亲和。新增前端使用独立 `02-cdc-manager-front-config.yaml` 和 `07-cdc-manager-front.yaml`，需设置 `CDC_MANAGER_FRONT_IMAGE`；新包为七阶段、九个 YAML 文件。manager 的 Connect/Registry URL、Connect 的 Converter 和前端代理均使用普通 Service，实例自己的广播地址仍使用 Headless DNS。

**当前限制**：manager 只部署 **1 Pod × 1 进程**；直接 Kafka 客户端尚无 SASL/SSL/IAM 配置接入，建库与落地模板仍为 OSS 分支。EKS 计算迁移不等于已支持 MSK/S3 全链路，详见部署文档的上线门禁。原 API、数据库模板与分区时区约束保持不变。

## 存储选型

| 数据 | 存哪 | 原因 |
| --- | --- | --- |
| 实例/库/表目录、Connector 期望配置、启停意图 | **MySQL `lute_cdc_metadata`（SoR）** | 事务、唯一键、频繁点查/UPDATE；与 StarRocks 仓主机分离 |
| Connector 最新状态、分区就绪当前行 | **MySQL** | 监测循环高频 UPSERT；REST 以 MySQL 为准 |
| Kafka 消费位点 / Binlog 消费进度 | **MySQL** | Kafka `cdc_consumer_offset` 时序追加；Binlog `cdc_binlog_offset` 最新 + `cdc_binlog_offset_history` 历史。按 `OFFSET_HISTORY_RETENTION_DAYS`（默认 30 天）清理 Kafka 时序表与 binlog 历史 |
| 告警内容与投递结果 | **MySQL `cdc_alert`** | 告警先落库，再推送飞书机器人；保留 `sent` / `skipped` / `failed` 状态与失败原因 |
| ODS/schema history | **StarRocks `ingestion_cdc`** | 已有入仓链路；OSS 即 Landing，仓内不再落 STG |
| 就绪只读副本（可选） | StarRocks `ods_cdc_partition_readiness` | Dataphin 无 HTTP 出网时用 SQL 挡 DWD |

密钥只存 MySQL：源仓密码（`cdc_instance.db_password`）与 Connector 配置中的 secret 键落库前经 Fernet 加密（前缀 `enc:v1:`，密钥 `CREDENTIAL_SECRET`，空则回退 `AUTH_SECRET`；**生产单独设置且勿轮转丢失**）。启动时自动把历史明文迁为密文。API 响应脱敏，不同步到 StarRocks。`topic.prefix` 固定 `cdc.{instance}`。schema increment、schema init、instance increment 的 `database.server.id` 全部由 `cdc_server_id_allocation` 从 184000 起统一全局分配；三类 Connector 不再使用独立号段或固定偏移。已有库升级时须先手工迁移历史 ID，原值注册并永久保留，避免 MySQL replication client 身份漂移。

Connector 配置模板 SoR 为 `cdc_connector_template`（系统行 `source` / `source_instance` / `source_init` / `sink` / `schema_sink`）。**由 SQL 初始化脚本写入**（`mysql_schema.sql` / `mysql_seed_templates.sql`），与仓库 `templates/kafka-connector/*.json` 对齐；接入时**只读表**渲染 Connector，不再回退文件。模板 secret 键只允许 `${placeholder}`。改仓库 JSON 后执行 `py -3 scripts/gen_template_seed.py` 再重跑种子 SQL（`ON DUPLICATE KEY` 不覆盖已有 config）。

增量 Source 模板（`source` / `source_instance`）使用 `snapshot.mode=no_data`；全量初始化模板 `source_init` 保持 `initial_only`。已有元数据库模板可审查并执行 `sql/mysql_alter_source_snapshot_no_data.sql`：仅将存活的增量 Source 模板中的 `schema_only` 改为 `no_data`，保留 `recovery` 等其他模式及自定义配置。该脚本不修改运行中的 Connector、位点或 Schema History；既有 Connector 如需切换，通过控制台配置保存同步，处于 recovery 的 Connector 须先确认恢复完成。

MySQL 8.0.36 自建 ECS 环境可参考《[MySQL 8.0.36 阿里云 ECS Docker Compose 生产部署](../docs/MySQL%208.0.36%20阿里云%20ECS%20Docker%20Compose%20生产部署.md)》，其中包含 `lute_cdc_metadata` 初始化、连接池预算、备份恢复和 CDC/binlog 参数。

### 元数据库结构由 SQL 手动维护

`sql/mysql_schema.sql` 是完整建表基线，所有控制面表使用 `BIGINT AUTO_INCREMENT id` 主键，原业务标识由唯一索引约束。ORM 按业务键显式查询，API 仍沿用实例名、库名、表名、用户名等业务标识。

**cdc-manager 不再自动创建、修改或检测元数据库 schema，也不再兼容旧表结构。** 部署/升级前先停服务、备份元数据库，人工对照建表 SQL 和 ORM 对齐表、字段、主键、索引及种子数据，然后启动服务；`CREATE TABLE IF NOT EXISTS` 不会修改已有表。审批执行租约字段和 Dataphin 任务队列表已纳入完整建表脚本。默认登录账号初始化、历史明文加密、业务 server ID 分配仍是数据操作，不负责 schema 维护。

该约定只针对 MySQL 控制面元数据库；源库结构查询、业务 schema evolve 和 Dataphin 任务编排保持原有功能。

历史 `mysql_alter*.sql` 仅是对应功能的手工升级参考，不是可按顺序重跑的完整升级方案。其建表定义已与当前基线对齐，但已有表的自增主键、业务唯一键、字段、注释及种子数据仍须人工核对；执行任何历史 ALTER 前先确认当前结构，避免重复加列或漏迁移。

### 从 c121bfe 到 04e735f 的停服迁移

脚本：`sql/mysql_migrate_c121bfe_to_04e735f.sql`。区间为 **`c121bfe9d542a12e5e4ef400b330d190f7e7a81c`（含）到 `04e735fc7d461f02afc398e3a6bf9840015fbd1c`**；起点提交本身未变更 schema。
这是针对旧线上结构的**一次性普通 SQL**，不使用存储过程、动态 SQL、临时断言或重复执行兼容逻辑。

执行前：停止所有后端副本和元数据库写入者，备份整个 `lute_cdc_metadata`，先在恢复库演练。此脚本假定尚未迁移实例级接入及 10 张表的 `id` 主键，分配器、新表和备份表名均不存在，且没有自定义外键/触发器；**不要再执行 `mysql_alter_instance_source.sql`**。

迁移内容：

1. 直接新建 `cdc_server_id_allocation`，从活动 `cdc_connector.config_json` 导入 Source/Init/实例 Source 的 ID；缺少活动 Connector 的库从 `cdc_schema` 保留增量 ID，旧 Init 沿用历史 `+10000000` 占位。包含禁用/软删除库，分配器起始值至少 184000。执行前人工确认 ID 为 `1..4294967295`、不同用途无重复，且线上 Connect 配置与元数据一致；本次不再自动做复杂冲突检查，重复键仍会直接报错。
2. 10 张自然主键表按目标结构新建为 `*_new_c121bfe`，显式 `INSERT ... SELECT` 导入所有原字段，生成新 `id`，保留原业务 UNIQUE 键。`cdc_schema` 的两个 server-id 从分配器读取；已有库仍用 `source_connector_mode='schema'`。复制完成后统一 `RENAME TABLE` 替换，源表保留为 `*_bak_c121bfe`，**不自动删除备份表**。
3. 其余已有表仅对变更的字段定义、默认值、可空性、注释直接 `ALTER`；不会重建已有自增 ID。覆盖 binlog 当前/历史位点、接入队列、stall guard 的实例级 `schema_name=NULL` 支持。
4. 不重复创建 `cdc_dataphin_task`，也不重复补/改审批租约字段：历史 `mysql_alter_dataphin_task.sql` 已定义队列表，当前 `mysql_alter_rbac_approval.sql` 的建表定义含 `execution_token`、`execution_heartbeat_at`，旧版本启动逻辑也会补这两列。**请确认线上已有表/列**；历史 `CREATE TABLE IF NOT EXISTS` 不会给已有表补列，不能把重新执行建表脚本当作补列。
5. 五个系统模板直接插入/更新为当前种子（**覆盖同名系统模板配置**），保留原创建信息和软删除状态；同时将所有 `source_init` 模板中的旧 `${db_server_id_init}` 改为 `${db_server_id}`。其它自定义模板仅修正该占位符。

执行方式（MySQL 8.0，部署基线 8.0.36；下面的重定向命令使用 Bash/cmd，不是 PowerShell）：

```bash
# 从 cdc-manager 目录执行，替换主机和账号；密码由 CLI 提示。
mysql --default-character-set=utf8mb4 -h <metadata-host> -u <migration-user> -p < sql/mysql_migrate_c121bfe_to_04e735f.sql
```

使用新建专用连接、`autocommit=1`、strict SQL mode、正常反斜杠转义；**不要使用 `--force` 或“忽略错误继续执行”**。DDL 会隐式提交，并非整段事务；出错后不要盲目重跑，先检查已完成的步骤。未提交 DML 随 CLI 退出/断开回滚，持久连接须立即停止并 `ROLLBACK`。脚本的行数查询只供人工核对，不是自动断言；输出 `DONE` 也只表示 SQL 执行结束。核对记录数、主键/索引、Source ID、模板及审批/队列表后再启动新版，验收完再另行清理备份表。

重新生成与离线验证：

```bash
python scripts/gen_metadata_migration.py
python -m pytest tests/test_metadata_migration.py tests/test_metadata_models.py tests/test_hybrid_source_connectors.py -q -p no:cacheprovider
```

初始化：

```bash
mysql < sql/mysql_schema.sql
# 已有库升级登录/操作人：
# mysql < sql/mysql_alter_auth.sql
# 已有库升级 RBAC 与审批队列：
# mysql < sql/mysql_alter_rbac_approval.sql
# 已有库升级资源可见性/操作审批配置：
# mysql < sql/mysql_alter_resource_permissions.sql
# 已有库升级自定义角色，并将 cdc_role 切换为自增 ID 主键：
# mysql < sql/mysql_alter_custom_roles.sql
# 已有库升级密码加密列 + 模板表 + 种子：
# mysql < sql/mysql_alter_crypto.sql
# 仅补模板种子（表已存在）：
# mysql < sql/mysql_seed_templates.sql
# 已有库升级 ODS/DWD 加载记录表（layer=stg 仅存量）：
# mysql < sql/mysql_alter_load_record.sql
# 已有库升级 DWD 表配置 + load_record.layer：
# mysql < sql/mysql_alter_dwd.sql
# 已有库升级配置表软删除 deleted_at：
# mysql < sql/mysql_alter_soft_delete.sql
# 已有库：就绪表补齐 partition_dt/hr、行数、watermark_ts、quiet_window_sec，
# 并补就绪评估回扫索引（已有库升级必须执行，否则每个采集节拍都全表扫）：
# mysql < sql/mysql_alter_readiness.sql
# 已有库：双 Connector 架构迁移（source 模板改 schema_only、新增 source_init、删挡闸表；
# 进度表须人工按 mysql_schema.sql 对齐）：
# mysql < sql/mysql_alter_dual_connector.sql
# 已有库：库级接入队列表（须手工维护）：
# mysql < sql/mysql_alter_onboard_task.sql
# 已有库：Dataphin 任务队列表（须手工维护）：
# mysql < sql/mysql_alter_dataphin_task.sql
# 已有库：告警持久化表（须手工维护）：
# mysql < sql/mysql_alter_alert.sql
# 已有库：增加 schema/instance 混合 Source、实例共享 server ID 与 nullable schema 位点：
# mysql < sql/mysql_alter_instance_source.sql
# 该手工脚本仅执行一次，须先停 cdc-manager 并备份元数据库；它优先保留活动
# Connector config 中的 database.server.id，发现非法值或冲突会直接失败，不会静默换 ID。
# 禁止依赖应用自动迁移；执行手工脚本后，人工对照 mysql_schema.sql 和 ORM 完成对齐。
# 刷新五个系统模板种子（含 source_instance）：
# mysql < sql/mysql_seed_templates.sql
# 可选就绪副本（须 STARROCKS_SYNC_READINESS=true）
# mysql -h $STARROCKS_HOST -P 9030 -u root < sql/starrocks_readiness.sql
```

MySQL 控制面 `DATETIME` 仍按 **UTC** 写入。`biz_hour_key` / Sink `timezone` / OSS `hr=` 使用 `PARTITION_TIMEZONE`。

## 运行

```bash
cd cdc-manager
python -m venv .venv
.venv\Scripts\activate   # Linux: source .venv/bin/activate
.venv/bin/python -m pip install -r requirements.txt
copy .env.example .env   # Linux: cp .env.example .env
```

启动（日志写入 `logs/cdc-manager.log`，按天轮转，默认保留 30 天）：

```bash
# Linux / macOS（首次 chmod +x start.sh stop.sh）
./start.sh          # 后台
./stop.sh

# Windows
.\start.ps1
.\stop.ps1
```

前台调试：`./start.sh -f` 或 `.\start.ps1 -Foreground`。监听 `0.0.0.0:8080`，可用环境变量 `CDC_MANAGER_HOST` / `CDC_MANAGER_PORT` 覆盖。当前日志 `logs/cdc-manager.log`，历史按天切分为 `cdc-manager.log.yyyy-MM-dd`。

MySQL 连接池默认 `MYSQL_POOL_SIZE=10`、`MYSQL_MAX_OVERFLOW=20`、`MYSQL_POOL_TIMEOUT_SEC=10`、`MYSQL_POOL_RECYCLE_SEC=3600`。单进程连接上限为 `MYSQL_POOL_SIZE + MYSQL_MAX_OVERFLOW`；如改为多 Uvicorn worker，总上限还要乘 worker 数，并为 MySQL 管理连接和其他应用预留余量。连接池耗尽时 API 返回 503，而不是把请求误报为内部 500。


后台循环：Connector status 默认 30s；**采集与就绪评估同节拍**（`OFFSET_INTERVAL_SEC` 默认 300s：每轮先采 Kafka 消费位点 + Binlog 消费进度并 commit，再立即评估，保证判定读到本轮最新样本，评估最多白等不再有一个评估周期）；就绪评估起评闸为分区时区分钟 >= `READINESS_EVAL_START_MINUTE`（默认 :05，即 `QUIET_WINDOW_SEC` 之后），上一小时整库落地就绪后本小时不再重评，`READINESS_EVAL_INTERVAL_MIN`（默认 0=每轮都评）可进一步节流；初始化 connector 监测默认 60s（`INIT_MONITOR_INTERVAL_SEC`，本轮清空 offsets 后新写入的位点无 `snapshot=true` 即 stop；轮次启动后 `INIT_MONITOR_MIN_AGE_SEC` 默认 120s 内不判定，且位点读取不吃缓存旧值，避免把上一轮位点当本轮产物；connector 报 FAILED——含 task 已 FAILED 而 connector 仍报 RUNNING 的未自愈情形——直接判失败，不受观察期约束）；**源连接器停滞自愈默认 60s**（`SOURCE_STALL_INTERVAL_SEC`，见下）；接入队列（新建库虚拟任务 / 加表 / 全量初始化）默认 15s；`cdc_consumer_offset` 与 `cdc_binlog_offset_history` 按 `OFFSET_HISTORY_RETENTION_DAYS`（默认 30 天）天级作业清理。落地 Signal② 为 **小时结束 + `QUIET_WINDOW_SEC`（默认 300s）**，不再 List OSS。ODS 行数与 `loaded_at` 来自 `cdc_load_record`（`layer=stg` 仅存量）。启动时校验 `PARTITION_TIMEZONE` 为合法 IANA 名。**已存在的 Sink** 不会自动改 `timezone`，换时区后需 PUT 配置或停用库后重建。

源连接器停滞自愈（`cdc_source_stall_guard`，见 `app/services/source_stall.py`）：唯一触发条件是 **binlog 位点停滞**——取「不晚于 `now - SOURCE_STALL_MINUTES`（默认 10 分钟）」的最新历史样本作基线，与最新样本比较 `binlog_file`/`binlog_pos`，两者相同即判定停滞（要求最新样本足够新，即采集循环自身未停摆；`snapshot_in_progress` 与停用库不判定）。判定后**只重启一次**：`POST /connectors/{name}/restart?includeTasks=true`，随后进入观察窗 `SOURCE_STALL_RESTART_GRACE_SEC`（默认 600s，给连接器重新拉流的时间），窗内不重复动作也不告警；观察窗结束位点仍未推进即判定重启无效，只告警等人工介入（重启一次解决不了的问题，重启多次基本同样解决不了）。`SOURCE_STALL_RESTART_MAX` 默认 1，置 0 表示只告警不重启。**PURGE 保护**：`SOURCE_STALL_PURGE_GUARD`（默认开）在重启前读源库 `SHOW BINARY LOGS` 首行，若连接器位点已早于保留起点，则**拒绝重启**并直接 `CRITICAL` 告警——此时重启必然触发 `Error 1236` 并要求全量重新初始化（`SOURCE_STALL_RESTART_MAX=0` 可整体停用自动重启）。位点恢复推进并持续 `SOURCE_STALL_RESET_AFTER_SEC`（默认 900s）后复位重启计数。**审计**：每次处置都写 `cdc_audit_log`（operator=`system`），动作名区分实际发生的事——`auto_restart_stalled_source`（已重启）、`auto_restart_stalled_source_failed`（重启调用失败）、`refuse_restart_stalled_source_purged`（因 PURGE 拒绝重启）、`alert_stalled_source_no_recovery`（重启无效或已停用重启，只剩告警）、`stalled_source_recovered`（位点恢复推进），便于按动作复盘完整时间线；每次同样推送告警。**前提**：源端须配 `heartbeat.interval.ms`（连接器模板已含 `10000`），否则空闲库位点本就不推进、无法区分「无 DML」与「连接卡死」——缺该配置的 connector 会被跳过并打印一次警告。告警会先写入 MySQL `cdc_alert`，再由 `FEISHU_WEBHOOK_URL` 指定的飞书自定义机器人推送；留空或 `ALERT_ENABLED=false` 时记录为 `skipped` 并只写日志。机器人启用签名校验时配置 `FEISHU_WEBHOOK_SECRET`。旧 `ALERT_WEBHOOK_URL` 仍兼容，但新部署应使用 `FEISHU_WEBHOOK_URL`。

`behind_bytes` 跨文件缺口按**每轮从源库取回的 `max_binlog_size`** 估算（与 `master_file`/`master_pos` 同一次采集、同一连接读回，各实例各取各值），随该轮样本一并写入 `cdc_binlog_offset` / `cdc_binlog_offset_history` 的 `master_binlog_file_bytes`；同批取回的 `binlog_expire_logs_seconds`（binlog 保留窗口）记入 `master_binlog_expire_sec`。仅当该次读不到（权限或版本差异）时，回退内置兜底值 500MiB（`app/services/connect_offsets.py` 的 `_ASSUMED_BINLOG_FILE_BYTES`）。位点表两列已纳入 `mysql_schema.sql`；已有库须人工对照脚本补齐，不再由应用自动修改结构。

`cdc_binlog_offset`（最新位点）行在 **connector 停止/删除动作内同步清理**：库级停用与 connector 删除走 `_soft_delete_connector_rows`，init connector 快照收尾走 `_mark_stopped`；采集侧同时收紧目标集——**init connector 只在 `desired_state=RUNNING`（快照/初始化阶段）时采集**，收尾 stop 后即不再回写。两者配合保证被清掉的行不会在下一轮采集里复活，前端不再残留 `caught_up=1` 的幽灵行（不再每轮采集扫目录做全表比对）。历史表仍按 `OFFSET_HISTORY_RETENTION_DAYS` 留存。同一时机也清 `cdc_source_stall_guard` 状态行（`purge_stall_guards`）：既不随历史 connector 名无界增长，也避免同名重建的 connector 继承上一轮的 `restart_count`/`alerted_stage` 而一轮就判「已达上限」不再自愈；停用后重新启用视为新生命周期。

前端未就绪时在 ECS 上用 curl 操作，见 [docs/curl操作手册.md](docs/curl操作手册.md)。有控制台时见仓库《[CDC 控制台用户操作手册](../docs/CDC%20控制台用户操作手册.md)》。

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/v1/auth/login` | 简易登录，返回 Bearer token |
| GET | `/api/v1/auth/me` | 当前用户 |
| GET | `/api/v1/audit` | 审计日志（含 operator） |
| POST/GET/PUT/DELETE | `/api/v1/instances` | 实例；DELETE 软删除；有已启用库则 409 `downstream_refs` |
| POST | `/api/v1/instances/{name}/schemas` | **先预建全部业务及 Source schema Topics（失败 502 阻断）**，再按模板创建增量 Source（`schema_only`）+Sink；全局复用 `kafka2oss-schema_changes`；写入 `create_schema` 接入任务，由队列创建 init connector（`initial_only`）做全量初始化 |
| PATCH | `/api/v1/instances/{name}/schemas/{schema}/tables` | **加表入队**（`queued=true`），init connector 空闲时按 `created_at` 串行，**同库 pending 任务合并为一轮初始化**（PUT 增量 include.list + init 轮次）。remove 仍同步 PUT，该表在初始化执行中则 409；同时从 pending 任务剔除该表（空任务则取消）；该表有 DWD 则 409 |
| GET | `/api/v1/instances/{name}/schemas/{schema}/onboard-tasks` | 接入队列（新建库虚拟任务 / 加表）；`queued_tables` 为排队中表名 |
| POST | `/api/v1/instances/{name}/schemas/{schema}/onboard-tasks/{id}/cancel` | 取消 pending 加表任务；running 409 |
| POST | `/api/v1/instances/{name}/schemas/{schema}/snapshot` | **全量初始化入队**（`queued=true`）；正在初始化或已在队列中的表 409。init connector 空闲时与其它 pending 任务合并为一轮初始化 |
| DELETE | `/api/v1/instances/{name}/schemas/{schema}` | 停用库：删除该库全部接入表（软删）与库级 Connector，并下线库级 Dataphin 任务（`cdc_schema_evolve` / `cdc_ods_load` / `cdc_dwd_load`）；目录 `enabled=0` 保留。schema 模式 Source / Source Init 走 `stop → DELETE offsets → DELETE connector`（停用期位点大概率过期）；instance 模式共享 Source 在非最后成员停用时只刷新聚合清单，最后一个成员停用时只删除 Connector、**保留实例级 offsets**；Sink 只 `DELETE connector`、**不删位点**（否则启用重建会从 Kafka 最早位点重新消费）。Connect 中不存在（404）按幂等跳过；其余 Connect 失败**整单抛出回滚**（502/504），不会留下「目录已停用 / Connect 仍在运行」的假状态，重试可收敛。有 DWD 则 409 `downstream_refs` |
| POST | `/api/v1/instances/{name}/schemas/{schema}/enable` | 启用已停用库：直接复用新建接入流程，body `{ "tables": [...] }` 须重新选表；按模板重建 Source/Sink、预建业务 Topic 并入队全量初始化（位点重新开始）。**仅对既有且 `enabled=0` 的库生效**（不存在 404、已启用 409）。Dataphin 库级任务目录行保留复用，不重复创建 |
| GET/POST/PUT/DELETE | `/api/v1/connectors` | Connector CRUD；配置表 DELETE 写 `deleted_at`（Connect 侧仍物理删除）；所属库仍启用则 409 |
| GET/POST/PUT/DELETE | `/api/v1/templates` | Connector 配置模板 CRUD；系统行 `source`/`source_init`/`sink`/`schema_sink` 禁删、role 固定 |
| POST | `/api/v1/connectors/{name}/pause\|resume\|restart` | 启停；**init connector（`source_init`）一律 409**：轮次由接入队列删旧建新自管，要么成功要么失败，无续跑 |
| GET | `/api/v1/status/connectors` | Signal⓪ |
| GET | `/api/v1/status/inventory?instance=&schema=&biz_hour_key=` | 已接入实例/库/表 + Connector + 分区推进；默认不含 config |
| GET | `/api/v1/status/readiness?biz_hour_key=&from_hour=&to_hour=&instance=&schema=` | 落地/分区就绪；闸门字段按结束小时；`all_landing_ready` 供 Dataphin；init 仅挡本轮表清单，返回表级 `snapshot_in_progress` / `init_rounds` |
| POST | `/api/v1/status/readiness/evaluate` | 立即评估 |
| POST | `/api/v1/status/readiness/{i}/{s}/{t}/{hour}/finalize` | Signal③（ODS 后） |
| GET | `/api/v1/status/offsets?instance=&schema=&from=&to=` | 消费延迟；`from`/`to` 筛 collect_ts |
| GET | `/api/v1/status/load-records?instance=&schema=&table=&layer=&from_hour=&to_hour=` | ODS/DWD 加载记录（Dataphin 任务直连 MySQL 写入；`layer=stg` 仅存量） |
| GET | `/api/v1/status/load-summary?biz_hour_key=` | 上一小时 ODS/DWD 落地总览；enabled 只计对该小时有责任的表（`first_hour_key` 空或 ≤ 该小时）；`layers.stg` 仅存量 |
| GET | `/api/v1/status/ingest-volume?from_hour=&to_hour=&instance=&schema=&table=` | 接入数据量曲线（ODS `status=ok` 的 `rows_hint` 汇总）；默认全局；≤7 天按小时，最长 31 天按日 |
| GET | `/api/v1/status/dwd-stats` | 实例库 DWD 启用/停用统计 |
| DELETE | `/api/v1/status/load-records/{instance}/{schema}/{table}/{layer}/{biz_hour_key}` | 删加载记录以强制 Dataphin 重跑该层；不删仓内数据；删 `ods` 同时解开该小时 Signal③；需登录 |
| GET/POST | `/api/v1/instances/{name}/schemas/{schema}/dwd-tables` | DWD 表配置（`table_mode=cur\|chain\|hi\|di\|hf\|df`） |
| PUT/DELETE | `/api/v1/instances/{name}/schemas/{schema}/dwd-tables/{table}/{mode}` | 更新 / 删除 DWD 表配置 |
| GET | `/api/v1/schema/mysql/databases?instance=` | 源实例 SHOW DATABASES（排除系统库；onboarded） |
| GET | `/api/v1/schema/mysql/latest?instance=&schema=&table=` | 控制面 MySQL `cdc_schema_latest`；库级默认不回 `columns`、不算列数，带 `table` 默认带列；`onboarded_only=true` 仅已接入表；无 source 参数/源库或旧仓库回退 |
| GET | `/api/v1/schema/mysql/history?instance=&schema=&table=` | 控制面 MySQL `cdc_schema_history` 源表变更历史（`from`/`to`） |
| GET | `/api/v1/schema/warehouse/databases` | DWD 目标库（business_db）下拉；`default_db` 为第一项，来自 `DWD_BUSINESS_DBS`，未配置回退 `STARROCKS_DB` |
| GET | `/api/v1/schema/warehouse/schemas?instance=` | 仓内库下拉；按实例读控制面 `cdc_schema` |
| GET | `/api/v1/schema/warehouse/tables?instance=&schema=&layer=` | 仓内表下拉；按实例+库读 `cdc_table`；`layer=dwd` 读 `cdc_dwd_table` |
| GET | `/api/v1/schema/warehouse/{stg\|ods}/latest?instance=&schema=&table=` | 仓内表最新物理 Schema；库级默认不回 `columns`；带 `table` 默认带列。`layer=stg` 仅存量，附 `struct_fields`（after STRUCT）；ODS 按需附 binlog 完整成功快照；STG 不附 binlog 成功状态 |
| GET | `/api/v1/schema/warehouse/dwd/latest?instance=&schema=&table=&mode=` | DWD 物理 Schema；库级默认不回 `columns`；表名 `ods_cdc_{schema}__{table}_{instance}_{mode}`，单表默认 `mode=hi` |
| GET | `/api/v1/schema/warehouse/{stg\|ods\|dwd}/history?instance=&schema=&table=` | 仓内表演进历史（已 evolve 的 history 事件）。DWD 按 `cdc_dwd_table.table_mode` 拆行；应用状态来自本层成功版本/完整快照，不比较 last_evolved_at |
| GET | `/api/v1/dataphin/tasks?instance=&schema=&ops_status=&kind=&status=` | Dataphin 任务队列。`ops_status=published\|paused\|unpublished`；`status=pending\|running\|succeeded\|failed\|cancelled`；每项含 `ops_url` / `instance_url` / `create_url`；响应含 `console` / `create_enabled` / `missing_templates` |
| GET | `/api/v1/dataphin/create-url?directory=` | 控制台落地 URL。有已同步任务则用其 `file_id`；否则进程缓存 / 缺则建目录。打开该目录下文件，空则 `dev` 首页 |
| POST | `/api/v1/dataphin/tasks/sync` | 同步任务：反查已有文件/节点写入本队列（只展开 `enabled=1` 的库与 DWD 表）。`enqueue_missing` 把 Dataphin 找不到的约定任务入队创建；`include_readiness` 默认 true；接入详情 Dataphin Tab 传 false 只同步链路 4 个任务（ingestion/evolve/ods/dwd） |
| POST | `/api/v1/dataphin/tasks/sync-ops` | 同步接入链路任务运维状态（ingestion → evolve → ods/dwd；存量 stg_load 仍刷新）。body：`instance`/`schema_name`。不扫全项目 |
| POST | `/api/v1/dataphin/tasks/{id}/sync-ops` | 同步单条任务运维状态 |
| POST | `/api/v1/dataphin/tasks/{id}/retry` | failed/cancelled 复位 pending，后台按计算模板创建-提交-发布 |
| POST | `/api/v1/dataphin/tasks/{id}/publish` | 任务统一入队，复用首次发布路径重新提交配置（返回 `pending`） |
| POST | `/api/v1/dataphin/readiness/create` | 入队创建/重新发布 DWD 就绪任务（复用 FileId，不删节点） |
| POST | `/api/v1/dataphin/readiness/publish` | 发布 DWD 就绪任务 |
| POST | `/api/v1/dataphin/readiness/offline` | 下线 DWD 就绪任务生产调度 |
| POST | `/api/v1/dataphin/readiness/sync-ops` | 同步就绪任务运维状态；`tables` 可只刷当前页 |
| POST | `/api/v1/dataphin/tasks/{id}/offline` | 下线生产调度（保留代码节点） |
| GET | `/health` | 探活 |

读 StarRocks `ingestion_cdc`（需配置 `STARROCKS_HOST`）。仓内库/表下拉走 `/schema/warehouse/schemas?instance=` 与 `/schema/warehouse/tables?instance=&schema=`（读控制面 `cdc_schema` / `cdc_table`，`layer=dwd` 时表清单读 `cdc_dwd_table`）。`/schema/mysql/latest?instance=&schema=` 连源库列出全部 BASE TABLE（默认不含 `columns`），`onboarded` 表示已在 `cdc_table` 且 enabled。仓内库级 `warehouse/{stg|ods|dwd}/latest` 同样默认不含 `columns`（`exists` 来自 `SHOW TABLES`）。仓内表名 `ods_{schema}__{table}_{instance}_hi`；存量 `stg_*` 仅割接核对后 DROP。DWD `ods_cdc_{schema}__{table}_{instance}_{mode}`。`layer=stg` 单表 latest 把 `after` STRUCT 拆成 `struct_fields`。history 支持 `limit`/`offset`；源表可筛 `ddl_type`、`evolved`。仓内演进 `layer=dwd` 按 mode 拆行，分页仍按源事件；`applied_to_dwd` 为 `last_evolved_at >= schema_evolved_at` 的近似（非 per-event）。

`biz_hour_key` 为 `PARTITION_TIMEZONE` 下的 `yyyyMMddHH`，与 OSS `hr=`、Sink `timezone` 一致。`GET /health` 返回当前 `timezone`。

**DWD 起点维护**

六种模式（`hi` / `di` / `hf` / `df` / `chain` / `cur`）统一由 cdc-manager 维护 `cdc_dwd_table.first_hour_key`：

| 操作 | 起点规则 |
| --- | --- |
| 新建并启用 DWD | 使用源表当前有效的 `cdc_table.first_hour_key`，不再从历史 `created_at` 推算。新建但未启用时保持 NULL，首次启用再校准。 |
| 删除后重新加入、停用后重新启用 DWD | 根据当前源表起点校准，取已有 DWD 起点与源表起点的较大值；已有更晚起点不回退。 |
| 源表新接入或重新接入，DWD 配置已存在 | 在同一事务内将匹配配置的起点推进到 `max(已有 DWD 起点, 新源表起点)`；NULL 起点补齐。涵盖未软删除的启用/停用配置，不自动启用或复活 DWD。 |
| 普通配置编辑、重复启用已启用配置/源表 | 不改变起点。 |

源表不存在、已软删除或旧记录的起点为 NULL 时，新建 DWD 保持 NULL，重新加入/启用保留已有起点；不以 `created_at` 或当前时间兜底。同步按实例、库、源表匹配，仅由上述生命周期操作触发，不批量迁移历史元数据。

**队列加表的接入起点按 running 定义**：在队列执行时才启用的源表（新接入、删除后重新加入、停用后重新启用），使用本批次 `started_at` 在 `PARTITION_TIMEZONE` 下的小时作为源表起点，并用同一小时同步 DWD 起点。即使任务于北京时间 `2026-12-08 10:59:59` 进入 running、源表于 `11:00:01` 才实际启用，接入责任起点仍为 `2026120810`；`created_at` / `updated_at` 等审计时间仍记录实际操作时间。未提供 `started_at` 时保持原有按操作时间取小时的行为；已启用源表不因重复加表改起点，库级接入在入队前启用源表的既有路径不变。

**全量初始化是独立的冷重建规则**：无论由接入自动触发还是人工触发，已启用且未软删除的 `hf` / `df` / `chain` / `cur` 起点均按本轮 running 小时重新标记，允许覆盖刚同步或已有的起点；这不是上述生命周期 `max` 规则的回退缺陷。`hi` / `di` 不参与全量初始化的冷重建起点重置。加载模板保留现有清表后重新加载处理，本次不修改模板。

running 起点是保守的加载责任下界，不保证快照全部落入该小时分区。快照跨小时的完整性核对、必要的补载/重建暂由管理员人工处理，不增加跨小时快照基线逻辑。源表重新接入与相关 DWD 重新启用暂按管理员审批串行操作保障，须等待接入任务成功收尾后再执行后续启用；并发旧值覆盖防护暂不扩展。

增量 Source 采用按 schema 选择的混合模式：默认库级 `cdc2kafka-{instance}-{schema}`；中低流量库可选择实例共享 `cdc2kafka-{instance}`。共享 Connector 只聚合 `enabled=1 AND source_connector_mode=instance` 的库表，固定 `tasks.max=1`；高表量/高吞吐/反压风险库继续使用 schema 模式。已启用库不在线切换，停用后重新启用时可重选；停用一个共享成员只刷新清单并保留 offsets；最后一个成员停用时删除共享 Source，但仍保留实例级 offsets，DB 事务回滚时按删除前实际配置重建 Connector。运行状态、Binlog progress、readiness 与 stall 使用 effective Source 并按 Connector 去重。

Connector 名与仓库模板一致：增量 `cdc2kafka-{instance}-{schema}`（`snapshot.mode=schema_only`）、初始化 `cdc2kafka-init-{instance}-{schema}`（`snapshot.mode=initial_only`，使用全局分配的 `init_server_id`，schema history topic 带 `init` 前缀）、`kafka2oss-{instance}-{schema}`、全局唯一 `kafka2oss-schema_changes`（无实例/库级 schema_sink；目录 `instance_name=_global`）。旧名 `kafka2oss-schema_changes-{instance}` 应下线，避免双写。schema_sink 不健康 **不阻断** 业务落地。

Source 创建/更新前预建渲染后配置中的 `schema.history.internal.kafka.topic`，以及启用 `include.schema.changes` 时的 schema change topic（`topic.prefix`）。覆盖库级增量、实例共享增量与 init connector；init 默认不发 schema change，只预建自身 history topic。两类 schema topic 均为单分区、`cleanup.policy=delete`、`retention.ms=-1`、`retention.bytes=-1`，History 副本数取 Source 的 `topic.creation.default.replication.factor`（缺省 3），schema change 副本数按 `topic.creation.groups` 顺序匹配 include/exclude 正则列表，取匹配组配置，未匹配时取 default。History 使用 `schema.history.internal.kafka.bootstrap.servers`，业务/schema change 使用 `KAFKA_BOOTSTRAP`；已有 schema topic 必须通过单分区、最低副本数和上述保留/清理策略的只读验证；不安全或无法读取时阻断，不自动修改已有配置。管理端 Kafka 账号须具有这些 topic 的元数据与配置读取权限。实例共享 Source 的 schema topic 结果一并写入接入审计。预创建失败时阻断 Connect 写操作，init 不会清理旧 connector 或位点。


全量初始化（双 Connector）：增量 connector 只捕获 schema + binlog（`schema_only`），全量数据由同库 **init connector**（`initial_only`）分轮次执行。新建库 / 加表 / `POST …/snapshot`（body `{ "tables": ["t1"] }`）都只是**入队**（`cdc_schema_onboard_task`）；接入队列（默认 15s）在 init connector 空闲（无轮次运行）时把该库全部 pending 任务合并为一轮：**先确认增量 connector 存在且已有落盘位点**（判据是「位点已提交」而非「RUNNING」——消费起点 P1 由已提交位点确定，任务刚起、位点未 flush 时 P1 仍会前移，此时开快照会让快照点早于 P1 而丢数；连接器与位点任一不满足即让位：本库任务回 pending 下一 tick 再来，不做预建 / PUT、不产生任何 Connect 侧副作用，避免整条队列被一个库堵住），再应用加表变更（预建 Topic + PUT 增量 include.list），然后按本轮全部表**删除旧 init connector 与其 offsets 后重建**（`stop → DELETE offsets → 确认位点为空 → DELETE connector → POST /connectors`，冷启动即快照；connector 已不存在时也先清残留位点，否则新建的 connector 会续跑旧位点——本轮没快照却会被判成功；**清空后还要确认位点确为空再建连**（`DELETE /connectors/{name}` 不删 offsets、对不存在的 connector 删 offsets 可能 404、stop 后还可能有迟到提交，而位点形态看不出「是上一轮的还是本轮的」）。确认的时机决定代价：常规路径（connector 还在）把确认插在 `delete connector` **之前**，此时 `GET /connectors/{name}/offsets` 是权威且毫秒级的答案；只有本轮开始时 connector 本就不存在（首次轮次 / 被绕过控制面删除 / 停用流程对已消失 connector 幂等跳过，均为少数路径）才退化为扫 `connect-offsets` topic 确认，且**扫到残留会按扫描读到的原始 key 字节与分区重放 tombstone 自救**（官方 `DELETE .../offsets` 以 connector 为操作对象，connector 不在只剩 404；写后必须再次确认为空才建连，故即使写入无效也只会判失败重试，不会静默跳过快照；修复尝试按 5 分钟冷却节流，避免每 tick 反复扫 topic 拖住串行队列。此路径需要本服务对 `connect-offsets` 有 Produce 权限，ACL 拒绝时报错重试、不降级为带旧位点建连）。读到任何残留位点或读不到结论都不带旧位点建连，本库任务回 pending 下一 tick 再来并打印告警。**轮次不存在 resume/续跑**：一轮要么成功、要么失败，绝不从半途接着跑（位点不清零则 `initial_only` 跳过快照，等于把上一轮续跑下去），故 init connector **不开放 resume / pause / restart 动作**（`allowed_actions` 按角色裁剪，接口 409），受管轮次未收尾时队列只等待（409 下轮重试）而不接管。独立监测线程（`INIT_MONITOR_INTERVAL_SEC`，默认 60s）检测**本轮清空 offsets 后新写入**的位点无 `snapshot=true` 即 stop connector 并把该轮任务标记成功（位点清空在建连前已确认、且读取不吃缓存旧值，读到的位点必为本轮产物；轮次启动不足 `INIT_MONITOR_MIN_AGE_SEC` 默认 120s 内不判定完成，队列重建 connector 的窗口也按该观察期豁免「connector 不存在」）。判定**不要求监测到 `snapshot=true`**，快照再快也能正常收尾；反之 connector 已 STOPPED 而本轮位点始终没落盘（`init connector stopped without offsets`）或仍带 `snapshot=true`（`init connector stopped before snapshot completed`）时该轮判失败——连接器已停则快照不可能再完成，任务收尾后队列不再被卡住，重新入队即触发全新冷启动轮次。轮次运行中：该库不新锁存 `landing_ready`（启动时间不晚于该小时结束的小时），`GET /status/readiness` 的 `all_landing_ready` / `all_partition_ready` 强制为 false 并返回 `init_rounds`；同表再次触发初始化 409（其它表可继续排队）。停用库会删除该库全部接入表与库级 Connector（Source / Source Init 先删位点，Sink 保留位点）、下线库级 Dataphin 任务；「启用」直接复用新建接入流程——重新选表、重建 Connector（位点重新开始）并入队全量初始化，Dataphin 库级任务沿用原有目录行。队列执行失败写在任务 `error_message`，恢复循环会把 stale running 任务回退 pending 重试。

数据 Topic 创建：业务 Topic（`cdc.{instance}.{schema}.{table}`）**一律由本服务预建，且先于 Source 创建 / 表变更执行**，Source 启动时 Topic 已存在，杜绝 Debezium `topic.creation` 自动建数据 Topic（该 default 组配置仅为 Connect 对 schema-group 的形式要求）。预建失败（Kafka 不可达、副本数不足等）**返回 502 阻断接入 / 变更**——此时未动 Connect、DB 事务回滚，无残留副作用，排障后重试即可。分区/副本取 Source `topic.creation.default.*`（默认 1/3），已存在则跳过。该顺序同时覆盖空表：空表（快照零行）无事件，预建后 offset 采集按目录期望 Topic 补齐未提交分区，空 Topic 以 lag=0 通过水位判定，不再挡整库落地闸门。

## 登录与操作人

写接口（接入/实例/Connector 变更、刷新、采集 offset、删除加载记录、审计查询）需要 `Authorization: Bearer`。例外：`POST /status/readiness/evaluate` 与 `POST /status/readiness/.../finalize` 不强制登录（供 Dataphin 代码任务直调，部署时靠 VPC 网络隔离）。ODS/DWD 加载记录由 Dataphin 任务 **直连 MySQL** 写入 `cdc_load_record`；强制重跑由控制台 **DELETE** 该行后重提 Dataphin 任务。新链路强制重跑只删 `layer=ods`（及对应 DWD 层）。表清单读 `cdc_table`，DWD 模式读 `cdc_dwd_table`，不经 HTTP。`POST /api/v1/auth/login` 默认引导账号 `admin` / `admin`（`AUTH_BOOTSTRAP_*`）。审计 `cdc_audit_log.operator` 与目录 `created_by` / `updated_by` 取自登录用户。后台循环记 `system`。Dataphin 只读闸门 `GET /status/readiness` 等不强制登录。`AUTH_ENABLED=false` 时可用 `X-Operator` 或 `?operator=`。

## Dataphin

见 `templates/dataphin/`（落地闸门、ODS/DWD load、schema evolve）。禁止在 `cdc_ods_load` / `cdc_schema_ingestion` 中恢复 Connect REST。

### 任务创建、同步与下线（OpenAPI）

仅支持 BASIC 项目。首次发布与重新发布复用同一提交路径，成功依据为本次 Submit 成功响应的 NodeId，不要求 SubmitId、不查询待发布列表、不调用独立发布接口。提交仍包含队列依赖、当前调度和已配置的失败重试参数。修改配置后重启后端，再对任务重试或重新发布；无需配置项目模式。

Create 只传 Directory/Name/ProjectId/Description/ScheduleType/TaskType。Submit 对齐生产调试：`OfflineCodeTemplateId` + `OfflineCodeTemplateParams` + `CronExpression` + 上游（含根节点）。SDK 为 `alibabacloud-dataphin-public20230630`。配置 `DATAPHIN_*`（AK、租户、项目、计算模板 Id）后：新增库 / 新增或重新启用 DWD 表自动入队，后台创建-提交-发布；也可同步已有节点、重新提交任务配置、下线：

- **自动创建**：新建库入队 `schema_ingestion`（实例第一库）+ `evolve/ods/dwd`；新建/重新启用 DWD 表入队就绪检测。后台按依赖顺序创建-提交-发布，**创建前先探查任务是否已存在**：`ListFiles` 精确目录 → 父目录 → 队列已记录 `FileId`（`GetBatchTaskInfo` 名字一致），命中即复用该 `FileId` 只做提交发布，不重复 `CreateBatchTask`；`CreateBatchTask` 报已存在时同样反查复用。上游未发布成功的挂起到下一轮。
- **小时调度**：`DATAPHIN_HOURLY_CRON` 与 `DATAPHIN_DWD_READINESS_CRON` 支持 `0 M * * * ?`（每小时第 M 分钟）或控制台起点写法 `0 M 0 * * ?`，M 为 0～59。提交时必须同时传外层 `SchedulePeriod=HOURLY`、起点 `CronExpression` 和完整 `CustomScheduleConfig`；私有化接口的 **`CustomScheduleConfig.SchedulePeriod=DAY`** 对应控制台 `customIntervalPeriod=DAY`，表示每天重复时间段，不能照搬外层 `HOURLY`（否则触发 `CustomIntervalPeriodEnum.HOURLY` 枚举错误）；例如配置 `0 15 * * * ?` 会提交起点 `0 15 0 * * ?`，时间段 `00:15`～`23:15`、间隔 60 分钟（`Interval=60`、`IntervalUnit=MINUTE`）。Dataphin 小时自定义时间段中的 cron **只表示起点**，不能只靠 cron 表示重复规则。复杂小时 cron 会明确报错，避免无声丢失时间限制。天级 `DATAPHIN_DWD_READINESS_DAY_CRON` 原样提交，不附加小时自定义时间段。存量任务需重新提交、发布才会更新调度，重启或仅发布旧提交记录不会修正配置。
- **执行失败自动重试**：接入 DAG 使用 `DATAPHIN_INGESTION_RETRY_INTERVAL` / `DATAPHIN_INGESTION_RETRY_TIMES`，DWD 就绪检测使用 `DATAPHIN_READINESS_RETRY_INTERVAL` / `DATAPHIN_READINESS_RETRY_TIMES`。每组必须同时配置；默认不设置、保留任务当前策略。配置后直接在 `SubmitBatchTask.SubmitCommand.ExecuteRerunConfig` 中设置 `FollowSystem=false` 与自定义间隔、次数，不追加 UpdateBatchTask 调用；提交成功后才继续发布。间隔按 OpenAPI 原值传递；存量任务需重新入队、提交并发布才生效，单纯重启服务或发布旧提交不更新策略。详见 [配置说明](docs/dataphin_failure_retry.md)。
- **队列失败重试**：`POST /api/v1/dataphin/tasks/{id}/retry`；就绪检测也可 `POST /api/v1/dataphin/readiness/create`。重试 / 重新入队把行复位 `pending` 并清空 `submit_id` / `ops_status` / `ops_synced_at`（避免排队中仍显示上次的「已发布」），保留 `file_id` / `node_id`：FileId 供复用，NodeId 供下线判断与控制台深链。同步时 `enqueue_missing=true` 把 Dataphin 找不到的约定任务入队创建；命中已有文件/节点的写回 `FileId`（队列中仍 `pending` 的保持排队，由后台探查后复用 `FileId` 只做提交发布）。停用后再启用库/表，已下线的任务（`ops_status=unpublished`）会重新入队，复用自己的 `FileId` 重新提交发布。
- **控制台深链**：配置 `DATAPHIN_CONSOLE_BASE`（例 `https://dataphin.luteos.com`）后：`ops_url` 运维周期任务（`pageFrom=monitor&tab=script`）；`instance_url` 周期实例列表（按 `nodeId` 过滤）；`create_url` 有 FileId 时为 `dev/codeManage/{fileId}`，否则为 `dev` 首页。未配或尚无 `node_id` 时运维/实例 URL 为 `null`。租户/项目用 `DATAPHIN_TENANT_ID` / `DATAPHIN_PROJECT_ID`，环境默认 `DATAPHIN_CONSOLE_ENV=PROD`。
- **自签证书**：私有化 OpenAPI（如 `dataphin-openapi.luteos.com`）若为自签证书，设 `DATAPHIN_IGNORE_SSL=true`，否则 SDK HTTPS 校验失败。仅内网可信环境使用。
- **约定目录**：库级 `cdc_schema_evolve_{instance}_{schema}` → 并行的 `cdc_ods_load_…` / `cdc_dwd_load_…`（`{DATAPHIN_INGESTION_DIR}/cdc-{instance}/{schema}`）；实例级 `cdc_schema_ingestion_{instance}`（`{DATAPHIN_INGESTION_DIR}/cdc-{instance}`）；DWD 就绪检测任务名即物理表 `ods_cdc_{schema}__{table}_{instance}_{mode}`（`{DATAPHIN_READINESS_DIR}/cdc-{instance}/{schema}`），无上游。
- **DAG 与数据依赖**：`schema_ingestion → schema_evolve → (ods_load ∥ dwd_load)`，保留原调度依赖。evolve 依赖同实例 ingestion，ODS/DWD 都依赖对应库的同周期 evolve 成功；运行时仍用独立成功快照门禁，调度成功不能替代结构一致性校验。DWD 仍按表等待本小时 ODS `cdc_load_record`，保留日终完整性/前置模式门禁及 KEEP 规则。手工发布/重试刷新存量队列依赖，但普通同步不保证更新已发布任务，迁移须统一显式重发全部任务。同表同小时强制重载需审核账本失效范围，并按 ODS → DWD 串行执行，避免旧成功提前放行。
- **历史同步**：`POST /api/v1/dataphin/tasks/sync` 按控制面已启用（`enabled=1`）的库 / DWD 表展开约定任务名，反查 Dataphin 目录文件与生产节点，写入本队列。默认**不**创建；`enqueue_missing=true` 时把找不到的入队由后台创建。未发布的代码节点也会写入（`ops_status=unpublished`）。已有生产 `node_id` 的跳过。控制台 URL 中 `/dev/` 表示数据开发模块，不是 DEV 环境。
- **发布 / 重新发布**：`POST /api/v1/dataphin/tasks/{id}/publish`（就绪检测也可用 `POST /api/v1/dataphin/readiness/publish`）统一将任务复位 `pending`，复用 FileId，入队前按首次创建的现行 DAG 刷新该任务的上游依赖，后台沿用首次发布路径提交新依赖、当前调度与执行失败重试参数，**不先下线、不删除节点**。重新入队清空旧提交 / 运维态，保留 FileId / NodeId；本次 Submit 成功返回 NodeId 后写回生产状态，不要求新 SubmitId，不能用旧生产版本的 Published 标志兜底。提交失败或缺少本次 NodeId 时标记失败并保留旧生产标识。队列态 `pending` / `running` 拒绝重复发布和手工下线，发布 / 手工下线请求对同一任务加行锁；源库 / DWD 已停用或删除时拒绝发布。配置变更需先重启后端加载；已暂停节点重新发布可能恢复调度，前端二次确认提示。不会自动批量重新发布或迁移存量 DAG；模板参数保留队列已有配置。
- **下线**：停用库 / 停用或删除 DWD 表会对已发布节点调用 `OfflineBatchTask`（保留代码节点）。手动：`POST /api/v1/dataphin/tasks/{id}/offline` 或 `POST /api/v1/dataphin/readiness/offline`。运维状态 `ops_status`（`published` / `paused` / `unpublished`）落在本表，**列表加载不打 Dataphin**。单条：`POST /api/v1/dataphin/tasks/{id}/sync-ops`。接入链路：`POST /api/v1/dataphin/tasks/sync-ops`。就绪状态：`POST /api/v1/dataphin/readiness/sync-ops`（可带 `tables` 只刷当前页；会先按约定任务名反查 Dataphin 手动创建的节点写回本表，再刷新 `ops_status`）。

## 批量修订就绪任务调度与失败重试

使用 `python scripts/republish_dataphin_readiness.py` 默认只读预览，确认后添加 `--apply` 批量入队；支持按 `--instance` / `--schema` 缩小范围。仅处理来源仍启用、明确已发布的就绪任务，跳过停用/删除来源、暂停/下线、未知运维状态及排队中的任务。后台须先重启加载相同的最新配置，随后复用 BASIC 首次发布路径应用调度与失败重试；入队不代表发布完成。ODS 配置重新启用（0→1）或软删除后重新创建且启用时强制重新入队，不再被旧已发布状态跳过。详见 [操作说明](docs/dataphin_readiness_republish.md)。

## hi/hf 就绪任务调度巡检

存量就绪任务误建成天调度时，使用只读脚本 `scripts/check_dataphin_readiness_schedule.py` 检查 hi/hf 线上周期是否为 HOURLY 及 cron 是否符合当前提交起点格式 `0 M 0 * * ?`，输出字段差异、FileId 和 JSON 报告；不比较 15/30 等分钟值或自定义时间段，不会创建、提交、发布任务或修改元数据库。运行方式与修复后复查见 [巡检说明](docs/dataphin_readiness_schedule_check.md)。

## 控制面 MySQL 会话时区

`app/db.py` 为本应用每个新建 MySQL 池连接设置 `SET SESSION time_zone = '+00:00'`，与 `app/tz.py` 的 UTC-naive 时间契约及 Dataphin runtime 的 UTC 会话对齐。它让数据库生成的 `NOW()`、`CURRENT_TIMESTAMP`（包括默认值与自动更新时间）按 UTC 取值，并影响 `TIMESTAMP` 的会话转换；不会对已存储的 `DATETIME` 自动转换时区。此设置作用于该连接访问的所有控制面表，不仅是新 schema 元数据表；它不是 `SET GLOBAL`，不修改服务器或其他客户端的会话。

这不是 CDC 源数据或业务分区时区配置，不替代 `PARTITION_TIMEZONE` / `ODS_TIMESTAMP_TIMEZONE`。设置也不会修正历史时间；测试验收与数据迁移必须确认既有数据库默认时间和历史数据的实际时区，必要的历史归一化须单独审核，不可仅靠连接设置完成。

## Schema 元数据与上线验收

控制面 MySQL 是唯一 schema 元数据源；不保留旧运行模式、authority 开关、双写或自动回退。StarRocks 继续承担业务 DDL/加载/物理核验。history/latest 与每层独立完整成功快照分离；DWD 应用历史按成功版本和可归因源事件判断，不再按时间近似，也不向旧 history 合并标记。

先在测试环境完成真实验收与迁移预演，再批准生产停止窗口、备份、结构升级、审核导入和全部模板/任务统一重发；不混部署、不只替换 writer。状态与实测结果见 [实施进度](docs/schema_metadata_refactor_progress.md)，执行要求见 [上线与验收手册](docs/schema_metadata_cutover_runbook.md)。本地回归及默认跳过不是环境验收通过。

### 加载端演进补充（2026-12-15）

保留 `schema_evolve` 当前完整演进逻辑及原 ingestion → evolve → ODS/DWD load DAG；ODS / DWD load 额外在各自加载前演进、核验并发布本层成功快照。ODS 不演进 DWD，DWD 不抢 binlog 演进职责；双库/单模式失败独立处理，已加载、空小时、日内跳过及回填不得绕过本层门禁。原 evolve 任务失败仍由调度器阻断下游。任务演进参数与 evolve 统一，测试环境完整验收与迁移预演后再上线。
