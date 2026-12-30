# cdc-manager EKS 生产部署

> **部署对象**　本文针对原 cdc-manager 系列及其配套资源。部署 StarHub 时请分别核对 star-hub-manager / star-hub-front 镜像、区域时区、服务名、DAG 配置桶与执行身份，见[组件权限](./组件对接与账号权限配置指导.md)。共享 Kafka 组件可按对应章节复用。

本文将《[cdc-manager README](../cdc-manager/README.md)》的本机/进程部署改为 EKS 应用部署。先读《[AWS EKS CDC 部署总览](AWS%20EKS%20CDC%20部署总览.md)》中的首次部署配置和兼容性门禁。

> **当前生产基线只能是 1 Pod × 1 Python 进程。** `/health` 正常不代表 Kafka/数据库/入仓可用。本文不修改应用代码，也不把 MSK/S3 适配当成配置文件已经完成的功能。

## Namespace 配置

目标 Namespace 默认是 **`rootdata-prod`**，由 `render.py` 的 `--namespace` 参数或 `CDC_NAMESPACE` 环境变量配置，优先级为 **命令行参数 > 环境变量 > 默认值**。渲染会同步修改资源命名空间和组件间 Service DNS；资源名称、Kafka group/Topic、Secret 名称不变。

```bash
export CDC_NAMESPACE=rootdata-prod   # 替换为平台允许的实际 Namespace
```

PowerShell 对应 `$env:CDC_NAMESPACE = 'rootdata-prod'`。已有该 Namespace 时核对后复用；Kite 跳过 `01-namespace.yaml`，CLI 的 `base.yaml` 则应由平台审核 Namespace 对象，避免覆盖平台标签。Secret、RBAC、NetworkPolicy、工作负载角色等必须按目标 Namespace 配套配置。

**本次按首次构建部署操作：**设置 Namespace 后直接生成新清单，不包含旧 `cdc` 包兼容或资源迁移流程。总览/Kite 清单生成步骤必须使用同一个变量；文中非命令的 DNS 示例按默认值展示，自定义名称时以渲染结果为准。改变量只影响新生成的清单，不会重命名集群里已有资源。

## 本次调度要求

本组件的 `spec.template.spec.tolerations` 已配置 `key: role`、`operator: Equal`、`value: rootdata`、`effect: NoSchedule`；内部 Topic Job 同样配置。它容忍节点污点 `role=rootdata:NoSchedule`，不强制只调度到该节点池；若要限定节点，需平台确认实际标签后另配 nodeSelector/required nodeAffinity。本次四个应用的 AZ 分布统一为 `ScheduleAnyway`，允许同 AZ 调度；Connect/Registry 强制跨节点反亲和和资源约束保留，manager 仍为单副本/Recreate。完整规则见《[AWS EKS CDC 部署总览](AWS%20EKS%20CDC%20部署总览.md)》的“节点污点与调度”。

## 1. 代码约束与单副本原因

`app/main.py` 的 lifespan 每进程启动：Connector 状态、位点/就绪采集、接入队列、Dataphin 任务、init 监测、源停滞自愈、历史清理共七类后台循环。

因此：

- [eks/cdc-manager.yaml](eks/cdc-manager.yaml) 使用 `replicas: 1` 与 `strategy: Recreate`。
- 启动 `python run.py`，不加 `uvicorn --workers`、Gunicorn 多 worker、`--reload` 或 HPA。
- Recreate 避免正常更新时有意新旧 Pod 重叠，**不是分布式锁/fencing**。节点失联后旧进程仍可能运行；不要立即强制删除 Pod 并在另一节点拉新进程。
- 替换失联节点上的实例前，平台确认旧进程已停止或旧节点已隔离（数据库/Kafka/REST 写能力被封禁），再启动新实例。
- 节点维护和镜像更新会造成短暂控制面中断；Connect 可以继续处理数据，但队列推进/状态采集/自动操作会暂停。不能宣称当前 manager 已实现多 AZ 主动双活。

未来要多副本：先拆分 API/后台执行器或实现 Leader Election + 数据库租约/任务抢占/外部写 fencing 与幂等，再做并发故障演练。仅加 PDB 或 Deployment 副本数不能解决重复执行。

## 2. AWS 原生兼容性上线门禁

| 能力 | 现状 |
| --- | --- |
| 通过 REST 管理 EKS Connect/Registry | 可通过 ClusterIP 配置 URL，仍需网络/认证匹配 |
| Kafka 业务 Topic 预建与 offset 读取 | Python Kafka 客户端当前只有 `bootstrap.servers`，无 SASL/SSL/IAM 配置传入 |
| 当前完整 OSS/StarRocks/Dataphin 链路 | 依赖原 OSS 参数与模板，跨云网络必须实际可达 |
| 全链路 MSK SCRAM/IAM/TLS-only | **未完成适配，不能直接承诺可上线** |
| 全链路原生 S3 | **未完成 API/模板映射/队列适配，不能只新增 S3 环境变量** |

代码定位：

- `app/config.py`：`Settings` 使用 `extra="ignore"`，不存在的环境变量会被忽略。
- `app/services/kafka_topics.py`、`app/services/offsets.py`：直接创建 Kafka 客户端，当前没有认证参数。
- `app/services/catalog.py`、`onboard_tasks.py` 与 `app/templating.py`：当前落地字段和允许的变量仍是 OSS 分支。
- `cdc_connector_template`：数据库模板是运行时权威；仓库 S3 JSON 不会因应用部署到 AWS 自动被选择。

如果目标 Kafka 不允许私网 PLAINTEXT：先完成真实的客户端适配、建 Topic/offset/错误场景测试再发布新 manager 镜像。不要新增 `KAFKA_SASL_*`、`S3_BUCKET` 等代码不认识的参数后就宣布支持；也不要关闭生产认证来迁就现代码。

## 3. cdc-manager 镜像：独立构建或使用已审批产物

已提供截图中的开源镜像没有 cdc-manager。Connect/Registry 不需要重建，但本组件仍需一份经测试的应用镜像。默认使用总览指定的 ECR（`590183969241`、`us-east-1`），**manager 仓库路径未提供，必须由平台确认/创建后设置 `CDC_MANAGER_REPOSITORY`**，不能假定 `rootdata/cdc-manager` 已存在。如平台已提供 manager digest，直接导出 `CDC_MANAGER_IMAGE` 并跳过构建。

以下构建步骤适用于尚无应用镜像的情况：

文件：

- [eks/cdc-manager.Dockerfile](eks/cdc-manager.Dockerfile)
- [eks/cdc-manager.Dockerfile.dockerignore](eks/cdc-manager.Dockerfile.dockerignore)

推荐先按《[cdc-manager 依赖基础镜像构建指导](cdc-manager%20依赖基础镜像构建指导.md)》准备、扫描并发布依赖镜像。将其中 `MANAGER_DOCKERFILE` 设置为 `"$PWD/docs/eks/cdc-manager.Dockerfile"`，或用默认 Dockerfile 准备依赖；两者的依赖阶段一致。然后设置 `DEPENDENCIES_IMAGE` 为获批依赖镜像的完整 ECR digest。

从仓库根目录构建，**build context 是 `cdc-manager/`，不是整个仓库**；下面只构建业务镜像，不再 pip 下载：

```bash
# 先在同一终端执行总览第3.2节，定义 ECR/ECR_REGION/ecr_digest_image。
: "${ECR:?请先设置总览中的ECR变量}"
: "${CDC_MANAGER_REPOSITORY:?请设置平台批准并已创建的manager仓库路径}"
: "${DEPENDENCIES_IMAGE:?请先按依赖基础镜像指导准备并设置获批依赖镜像digest}"
# 先在已安装 Python 的构建机确认源码是 UTF-8 可解析文件。
python3 -m compileall -q cdc-manager/app cdc-manager/run.py cdc-manager/scripts
# requirements 应由 CI 能读取/安装的普通 UTF-8 文本提供。
export APP_COMMIT="$(git rev-parse --short=12 HEAD)"
# 首次发布可用 commit；重复构建同commit时另用审批后的唯一build tag，勿覆盖回滚产物。
export CDC_MANAGER_TAG="${CDC_MANAGER_TAG:-$APP_COMMIT}"
aws ecr get-login-password --region "$ECR_REGION" |
  docker login --username AWS --password-stdin "$ECR"
docker build --platform linux/amd64 -f docs/eks/cdc-manager.Dockerfile \
  --build-arg "DEPENDENCIES_IMAGE=$DEPENDENCIES_IMAGE" \
  -t "$ECR/$CDC_MANAGER_REPOSITORY:$CDC_MANAGER_TAG" cdc-manager &&
# Dockerfile 专用 ignore 在现代 Docker/BuildKit 中优先于 context 根的 ignore。
docker run --rm --network none --entrypoint python "$ECR/$CDC_MANAGER_REPOSITORY:$CDC_MANAGER_TAG" -m pip check &&
docker run --rm --network none --entrypoint python "$ECR/$CDC_MANAGER_REPOSITORY:$CDC_MANAGER_TAG" \
  -c 'import fastapi, confluent_kafka, pymysql, oss2; from app.config import Settings; print("imports ok")' &&
docker push "$ECR/$CDC_MANAGER_REPOSITORY:$CDC_MANAGER_TAG" &&
CDC_MANAGER_IMAGE=$(ecr_digest_image "$CDC_MANAGER_REPOSITORY" "$CDC_MANAGER_TAG") &&
export CDC_MANAGER_IMAGE
```

使用受控 CI/干净源码副本，别把本机安全软件加密的 Python、二进制伪源码或实际 `.env` 打入镜像。Dockerfile 也进行 compileall；失败先定位源文件，**不把修复应用/安全软件问题混入本次文档变更**。

依赖阶段基础为 Python 3.11-slim，可由 `PYTHON_BASE` 固定审批后的基础 digest，公开 pip 源由 `PIP_INDEX_URL` 设置；业务阶段指定 `DEPENDENCIES_IMAGE` 时不再安装依赖。`requirements.txt` 是下限约束，并非 lockfile：同 commit 重新构建依赖镜像不保证解析出相同版本。依赖镜像保存输入清单和 `/opt/cdc-manager-deps/resolved-requirements.txt`；发布记录实际版本、扫描结果与依赖/业务 digest。业务构建校验本次清单与依赖镜像一致，变更后必须重建依赖镜像。

Dockerfile 仅复制 app/run/requirements/sql/scripts；如应用新增运行时资源，先扩充 COPY 与专用 dockerignore 白名单。最终 UID/GID `10001:10001`，与 YAML 一致。

### 3.1 Docker Hub 构建依赖超时

默认 `docker build -t cdc-manager:local ./cdc-manager` 使用 `cdc-manager/Dockerfile`。如果旧源码第1行的 `# syntax=docker/dockerfile:1` 导致下载语法前端超时，更新源码或仅删除该指令；当前默认 Dockerfile 已使用 BuildKit 自带前端，本节 `docs/eks/cdc-manager.Dockerfile` 原本也没有外部 syntax 指令。具体备份、重试和分阶段网络排障见 [manager README 的构建排障](../cdc-manager/README.md#构建排障dockerfile-语法前端拉取超时)。

该调整不解决后续 Python 基础镜像或 pip 源的网络问题；平台可用 `--build-arg PYTHON_BASE=<已审批的Python3.11-Debian-slim镜像>` 指定可信基础镜像。无需变更 EKS Service、ConfigMap、Secret 或应用启动参数，实际构建、扫描与镜像 digest 验收仍在构建环境完成。

### 3.2 日常业务打包与依赖更新

- **只改业务代码**：复用上一批次审批后的 `DEPENDENCIES_IMAGE`，按第3节生成新的业务发布镜像。
- **依赖输入变化**：出现 `requirements.txt changed: rebuild the dependencies image before packaging` 时，先重建、验收和发布依赖镜像，再构建业务镜像。比较已规范化 CRLF/LF 和 UTF-8 BOM。
- **Python base、架构变化或安全修复**：即使清单没有变化，也需重建依赖镜像并回归；amd64 与 arm64 镜像不得混用。
- **兼容的一步构建**：不传 `DEPENDENCIES_IMAGE` 时自动构建本地依赖阶段，仍支持原命令；频繁发布推荐独立依赖镜像。
- **保持 BuildKit**：它会跳过外部依赖镜像模式下未引用的本地 pip 安装阶段。业务构建不访问 pip，不代表外部镜像拉取/仓库元数据查询完全无网络。
- Kite 仍部署最终业务镜像：只需按原流程设置 `CDC_MANAGER_IMAGE` 并更新 Deployment，不新增“依赖服务”或改变 ConfigMap/Secret、调度、Recreate、单副本/单进程配置。

命令、实际版本记录及 ECR 跨构建机复用见《[依赖基础镜像构建指导](cdc-manager%20依赖基础镜像构建指导.md)》。

## 4. 外部数据库准备与模板

### 4.1 元数据 MySQL/RDS

由数据库团队准备 `lute_cdc_metadata`、网络/备份/PITR、参数和账号。不要与源库或 StarRocks 共用一套无边界账号。

**新建环境**在受控 SQL 客户端执行，密码通过登录配置/提示输入，不作为命令参数：

```bash
# 配置文件须 chmod 600，并填写批准的连接/TLS 参数。
mysql --defaults-extra-file=/secure/cdc/metadata-mysql.cnf < cdc-manager/sql/mysql_schema.sql
mysql --defaults-extra-file=/secure/cdc/metadata-mysql.cnf \
  --database=lute_cdc_metadata < cdc-manager/sql/mysql_seed_templates.sql
```

**已有环境**先备份/演练恢复，对照当前 README 的 `mysql_alter_*.sql` 与实际 schema 选择迁移，不能盲目把所有 ALTER 重跑一遍。应用启动本身会执行部分 ensure/bootstrap/敏感值迁移，运行账号当前并非纯 SELECT/DML 账号；DBA 要根据实际版本授予必要权限，不能宣称完全不需要 DDL。未来拆为独立迁移 Job 时再收紧运行权限。

RDS 要求 TLS 时：按当前 SQLAlchemy/PyMySQL 支持的连接参数配置 DSN并挂载信任 CA，验证证书和主机名校验，必要时扩展 YAML；本文不发明 `MYSQL_SSL_MODE` 等应用不存在的环境开关，也不以关闭 TLS 校验解决连接问题。

### 4.2 Connector 模板不是仓库 JSON 自动回退

`cdc_connector_template` 需要四个角色：`source`、`source_init`、`sink`、`schema_sink`。核验：

```sql
SELECT name, role, name_pattern FROM cdc_connector_template ORDER BY role;
```

种子 SQL 的 `ON DUPLICATE KEY UPDATE name = name` 有意不覆盖已有配置。改变仓库 JSON/重跑 seed **不会更新现有数据库模板**；应通过经审批的模板管理/SQL 更新并留审计，保存完整配置备份。

- Source/source_init 保持原增量/全量策略、history Topic 和唯一 server-id 规划。
- SCRAM Kafka 的 history 安全字段按 Connect 文档合并到两套 Source 模板。
- S3 适配不仅是把模板中的 `oss_*` 文案改名；要同步配置/API/映射/队列/Schema Sink 和原分区路径测试。
- 源 MySQL 开启 ROW/FULL binlog、足够保留窗口，提供原项目规定的复制与快照读取权限；管理端位点观测需要的权限也要核验。

## 5. ConfigMap 与 Secret

本次 Kafka 已按 PLAINTEXT 无认证配置，不需要 Kafka 认证 Secret；**仍必须创建 `cdc-manager-secrets`**，它保存数据库密码、登录/加密密钥等，与 Kafka 认证无关。

**通过 Kite 可视化创建 / Resource 导入：**按《[通过 Kite 创建 cdc-manager Secret](通过%20Kite%20创建%20cdc-manager%20Secret.md)》操作。包含 `rootdata-prod` 的可复制 `Opaque/stringData` 模板、六个基础 key、两个 StarRocks 凭据 key 和两个 Dataphin AK key、字段编码、Secrets 列表验收和安全门禁；不要求在本机运行 kubectl。独立占位文件见 [cdc-manager-secrets.example.yaml](eks/examples/cdc-manager-secrets.example.yaml)，不随七阶段非敏感包导入。

**非敏感服务配置统一通过 `cdc-manager-config` 传入。** 独立清单 [eks/cdc-manager-config.yaml](eks/cdc-manager-config.yaml) 已补齐 StarRocks、OSS、Dataphin、ERP、告警及运行策略；单独 Resource 模板见 [cdc-manager-config.example.yaml](eks/examples/cdc-manager-config.example.yaml)，操作与独立配置管理说明见《[通过 Kite 配置 CDC 服务 ConfigMap](通过%20Kite%20配置%20CDC%20服务%20ConfigMap.md)》。密码、密钥、AK、含 token 的飞书 Webhook URL 和 `MYSQL_DSN` 仍保留在 Secret。

先修改渲染后的 `cdc-manager-config.yaml`（Kite 包对应 `02-cdc-manager-config.yaml`）：配置先独立导入；`cdc-manager.yaml` / `06-cdc-manager.yaml` 只含 Service、Deployment 和配置引用。已有经审批的同名 ConfigMap 时直接复用，不导入默认配置覆盖它。

| 参数 | 说明 |
| --- | --- |
| `KAFKA_CONNECT_URL` | `http://kafka-connect.rootdata-prod.svc.cluster.local:8083` |
| `SCHEMA_REGISTRY_URL` | `http://schema-registry.rootdata-prod.svc.cluster.local:8081` |
| `KAFKA_BOOTSTRAP` | 通过 `kafka-common` 引入；当前应用直接 Kafka 接口只支持上述受控 PLAINTEXT 路径 |
| `CONNECT_OFFSETS_TOPIC` | 通过 `kafka-common` 引入，必须与 Worker 的 offset Topic 一致 |
| `OSS_ENDPOINT`、`OSS_BUCKET`、`OSS_REGION`、`OSS_WORKSPACE_NAME` | 原链路真实可达配置；示例 endpoint/bucket 留空，**未填不能做建库业务验收** |
| `STARROCKS_HOST/PORT/DB` | 原入仓链路真实配置，不填占位域名 |
| `PARTITION_TIMEZONE` | 默认 Asia/Shanghai；与 Sink timezone、`hr=`、调度时区一致，不因部署到 AWS 自动切换 |
| `SOURCE_STALL_RESTART_MAX` | 平时按原策略；Worker 升级时置0或停止 manager，防止干扰维护 |
| `DATAPHIN_ENABLED`、`STARROCKS_SYNC_READINESS` | 示例false；生产若依赖对应功能，复制 README 的真实设置并补充所有必需参数/SQL |

完整变量以 [cdc-manager/.env.example](../cdc-manager/.env.example) 和当前代码 `Settings` 为准；示例不是功能清单的删减版。

受控本地 `cdc-manager-secrets.env` 示例（内容是占位格式，不可原样部署）：

```dotenv
MYSQL_DSN=mysql+pymysql://cdc_user:URL_ENCODED_PASSWORD@RDS_ENDPOINT:3306/lute_cdc_metadata
AUTH_SECRET=NEW_DEPLOYMENT_INDEPENDENT_STRONG_RANDOM
CREDENTIAL_SECRET=NEW_DEPLOYMENT_DIFFERENT_INDEPENDENT_STRONG_RANDOM
AUTH_BOOTSTRAP_USER=admin
AUTH_BOOTSTRAP_PASSWORD=STRONG_UNIQUE_PASSWORD
AUTH_BOOTSTRAP_DISPLAY_NAME=管理员
STARROCKS_USER=YOUR_USER
STARROCKS_PASSWORD=YOUR_PASSWORD
DATAPHIN_ACCESS_KEY_ID=YOUR_DATAPHIN_ACCESS_KEY_ID
DATAPHIN_ACCESS_KEY_SECRET=YOUR_DATAPHIN_ACCESS_KEY_SECRET
```

StarRocks/Dataphin 凭据按实际启用的功能填写，不使用时删除相应两项，不保留占位值。Dataphin AK 使用原始值，不进行 URL/base64 编码；在 `cdc-manager-config` 中配置 `DATAPHIN_ENABLED`、`DATAPHIN_ENDPOINT`、`DATAPHIN_TENANT_ID`、`DATAPHIN_PROJECT_ID`，仅填 Secret 不会自动启用集成。根据原功能补充 `FEISHU_WEBHOOK_URL/SECRET`、ERP 凭据等真实代码参数。DSN 密码含 `@:/#%` 等字符时按 URL 编码；不要把 Secret 的整行值额外套一对 shell 引号，kubectl env 文件不是 shell 配置。

**密钥规则：**

1. 新建环境生成独立高强度 `AUTH_SECRET` 与 `CREDENTIAL_SECRET`，不要使用 example 的 admin/admin/change-me。
2. 已有环境迁移保留原 `CREDENTIAL_SECRET` **原始值**；实现会对该值派生 Fernet key，并不要求它本身是 Fernet 编码字符串。
3. 如果旧环境未设 `CREDENTIAL_SECRET`，历史密文由旧 `AUTH_SECRET` 派生。迁移时将旧 raw 值作为新显式 `CREDENTIAL_SECRET`，先验证解密；**不能直接随机生成一个新值**。
4. `AUTH_SECRET` 轮转会影响登录 Token；`CREDENTIAL_SECRET` 轮转必须有旧钥解密/重加密流程，不做普通 Secret 替换。数据库备份必须能和对应密钥一起恢复。
5. 不把生产 Secret 写入 `.env` 打进镜像，不将 DB 敏感字段/Connector 备份输出到 CI 日志。

```bash
kubectl -n "$CDC_NAMESPACE" create secret generic cdc-manager-secrets \
  --from-env-file=/secure/cdc/cdc-manager-secrets.env --dry-run=client -o yaml |
  kubectl apply -f -
```

所有 key 均为已有应用参数；不新增虚构的 Kafka/S3/日志目录环境变量。

## 6. 安装、入口与健康检查

Connect、Registry、DB 与业务依赖先验收，再启动唯一 manager：

```bash
# 已由运维管理并验收 ConfigMap 时跳过下面两行，不覆盖现有配置。
kubectl apply --dry-run=server -f "$RENDER_DIR/cdc-manager-config.yaml"
kubectl apply -f "$RENDER_DIR/cdc-manager-config.yaml"
# 确认同 Namespace 的 ConfigMap / Secret 已就绪，再启动工作负载。
kubectl apply --dry-run=server -f "$RENDER_DIR/cdc-manager.yaml"
kubectl apply -f "$RENDER_DIR/cdc-manager.yaml"
kubectl -n "$CDC_NAMESPACE" rollout status deployment/cdc-manager --timeout=900s
kubectl -n "$CDC_NAMESPACE" logs deployment/cdc-manager --tail=200
kubectl -n "$CDC_NAMESPACE" port-forward service/cdc-manager 18080:8080
# 新终端
curl -fsS http://127.0.0.1:18080/health
```

`/health` 只返回进程状态和时区，**没有 DB/Kafka/Connect 下游深度检查**。不能把一次200作为全链路上线依据；下游检查和位点/任务指标必须另配。不要在下游故障时用强 liveness 不断重启，放大控制面问题。

初期使用 port-forward/企业内网网关访问。需要 ALB 时由平台沿用已有 AWS Load Balancer Controller 与私有 Ingress 模板，使用内部 scheme、TLS/认证、访问来源限制；本文不重复安装控制器。仅开放 manager 必要接口，Connect/Registry REST 不经公网暴露。

`AUTH_ENABLED=true` 并不表示所有 GET `/status/*` 都要求登录，原项目就绪查询有只读免登录设计；入口与 NetworkPolicy 仍要限制调用方。前端静态页面已由独立清单纳入第七阶段，见《[cdc-manager-front EKS 生产部署](cdc-manager-front%20EKS%20生产部署.md)》；平台入口、TLS、SSO 集成仍需单独审批和交付。

## 7. 日志和运行资源

- `app/logging_setup.py` 在 `/app/logs/cdc-manager.log` 写日志（日轮转保留30份），也输出 stdout。
- YAML 挂载 `/app/logs` 和 `/tmp` emptyDir，同时启用只读根文件系统。不存在可配置的 `LOG_DIR` 参数。
- Pod 删除后本地文件消失；集中采集 stdout，按安全要求脱敏、设保留期。2Gi 日志卷需要实际检查轮转量，避免本地留30天与容量冲突。
- 初始请求0.5CPU/1Gi、限制2CPU/2Gi，依据元数据量、队列和 Kafka offset 扫描压力压测调整。
- 数据库最大连接约 `MYSQL_POOL_SIZE + MYSQL_MAX_OVERFLOW`（示例30）；多进程会重复后台任务并扩大连接数，不能拿调大连接池替代架构改造。

## 8. 业务验收

按照 [README API](../cdc-manager/README.md) 与原 [curl操作手册](../cdc-manager/docs/curl操作手册.md) 走真实接入，不跳过控制面直接 PUT Source：

1. 正式 bootstrap 用户登录，鉴权写接口/只读接口权限符合预期。
2. 测试实例注册，源密码落库是密文且重启后可解密。
3. 建库先预建全部业务 Topic；失败时阻断并有可诊断错误，不出现 Source 已启动但 Topic/队列缺失。
4. 增量+Sink 创建，init 排队/运行/收尾正确；加表入队与同库合并无重复执行。
5. offset/binlog/分区就绪持续采集，时区与落地路径一致，真实 insert/update/delete/加列走通。
6. StarRocks/Dataphin 如生产依赖，应实际完成查询/入仓/任务测试；不是设为false就算原链路验收通过。
7. 飞书告警落库/投递按真实机器人设置验证。
8. manager 单实例重启后状态恢复且后台任务只有一个执行者；受控节点维护观察暂停窗口。
9. 恢复演练：元数据库 + 对应 CREDENTIAL_SECRET，能够读取密文配置并继续管理既有 Connector。

## 9. 更新与回退

1. 冻结新接入/配置写操作，备份元数据库、模板和独立密钥，记录旧镜像 digest及 schema 版本。
2. GitOps 暂停调谐或将变更写入正式配置；检查没有第二个 manager（包括旧 EC2/Compose）。
3. 更新唯一 Deployment 镜像，Recreate 会先退出旧 Pod，再启动新 Pod；观察退出和数据库迁移日志。
4. 等进程/队列/offset/真实接入验收后再恢复写入。
5. 镜像回退前判断新版本有无不可逆 schema/数据变化；`kubectl rollout undo` **不是数据库回退**。

失联节点操作先做旧实例 fencing。不要 force delete 然后凭新 Pod Ready 声称没有双执行。

## 10. 对应清单

[eks/cdc-manager.yaml](eks/cdc-manager.yaml) 默认单副本；敏感数据只来自 `cdc-manager-secrets`，Kafka公共参数来自 `kafka-common`，业务非敏感参数来自 `cdc-manager-config`。ConfigMap/Secret 更新后，必须按上述单实例策略重启才会刷新环境变量。

## 11. 专线与外部域名入口（可选）

[Kite 内网 ALB 域名接入指导](通过%20Kite%20配置%20CDC%20内网%20ALB%20域名访问.md) 本次按方案 C 复用已存在的两个 `nginx` Ingress 和共享网关入口；核对 manager API 的 `/api` Prefix 指向 `cdc-manager:8080`，不剥离 API 路径、不覆盖现有 TLS/annotations。无需新增 ALB/业务 TGB，ALB/NLB 类型与私有入口配置由平台核实。A/B 仅为独立替代架构。保持 manager 单实例；总部浏览器直连 API 时，仍需落实 CORS 来源白名单与鉴权验收，当前硬编码跨域配置不是已完成的可配置功能。
