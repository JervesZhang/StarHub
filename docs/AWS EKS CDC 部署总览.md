# AWS EKS CDC 部署总览

> **部署对象**　本文针对原 cdc-manager 系列及其配套资源。部署 StarHub 时请分别核对 star-hub-manager / star-hub-front 镜像、区域时区、服务名、DAG 配置桶与执行身份，见[组件权限](./组件对接与账号权限配置指导.md)。共享 Kafka 组件可按对应章节复用。

适用对象：已有基础运维团队维护 EKS，首次部署 Kafka Connect、Confluent Schema Registry、cdc-manager 和 cdc-manager-front 的团队。本次 Kafka 使用已批准的私网 PLAINTEXT listener。

> 本文是**应用安装文档**，不是 EKS 集群创建手册；不在 EKS 中安装 Kafka Broker、元数据 MySQL 或 StarRocks。Kafka 使用现有集群或 MSK Provisioned，元数据使用外部 MySQL/RDS。先确认下面的兼容性门禁，再部署。清单是待环境验证的起点，不是已在目标 EKS 验收的交付物。

EKS 已就绪且通过 Kite 管理时，直接按《[通过 Kite 部署 AWS EKS CDC 组件](通过%20Kite%20部署%20AWS%20EKS%20CDC%20组件.md)》分阶段操作；运行参数和上线门禁仍以本总览及组件文档为准。

## Namespace 配置

目标 Namespace 默认是 **`rootdata-prod`**，由 `render.py` 的 `--namespace` 参数或 `CDC_NAMESPACE` 环境变量配置，优先级为 **命令行参数 > 环境变量 > 默认值**。渲染会同步修改资源命名空间和组件间 Service DNS；资源名称、Kafka group/Topic、Secret 名称不变。

```bash
export CDC_NAMESPACE=rootdata-prod   # 替换为平台允许的实际 Namespace
```

PowerShell 对应 `$env:CDC_NAMESPACE = 'rootdata-prod'`。已有该 Namespace 时核对后复用；Kite 跳过 `01-namespace.yaml`，CLI 的 `base.yaml` 则应由平台审核 Namespace 对象，避免覆盖平台标签。Secret、RBAC、NetworkPolicy、工作负载角色等必须按目标 Namespace 配套配置。

**本次按首次构建部署操作：**设置 Namespace 后直接生成新清单，不包含旧 `cdc` 包兼容或资源迁移流程。总览/Kite 清单生成步骤必须使用同一个变量；文中非命令的 DNS 示例按默认值展示，自定义名称时以渲染结果为准。改变量只影响新生成的清单，不会重命名集群里已有资源。

## 本次 Kafka 无认证配置

**本次首次部署按经平台批准的私网 `PLAINTEXT` listener 配置：无 SASL、无 TLS。** 如果实际是 TLS-only（无用户名密码但仍加密），不能直接使用这些清单，必须先修订所有 Kafka 客户端协议和证书配置。不要为了部署关闭现有 Kafka 安全策略。

- Connect 的 Worker、producer、consumer、admin 协议在 `kafka-connect-config` ConfigMap 中显式设为 `PLAINTEXT`。
- Registry 的 `SCHEMA_REGISTRY_KAFKASTORE_SECURITY_PROTOCOL` 在 `schema-registry-config` ConfigMap 中设为 `PLAINTEXT`。
- `base.yaml` 包含 `connect-kafka-client-files`、`kafka-admin-client` 两个 ConfigMap，文件内容仅为 `security.protocol=PLAINTEXT`；挂载路径保持 `/etc/kafka-connect/secrets/kafka.properties` 和 `/etc/kafka-admin/client.properties`。
- **不创建 Kafka 认证 Secret。** 五类工作负载不再引用 `connect-kafka-auth`、`schema-registry-kafka-auth`，上述客户端文件也不再由 Secret 挂载。
- **仍需 `cdc-manager-secrets`** 保存数据库 DSN、登录密钥、凭据加密密钥和初始化账号密码等；`connect-storage-credentials` 仅在实际 OSS/S3 静态凭据链需要时创建。无 Kafka 认证不等于无其它敏感数据，也不等于不需要网络隔离。

ConfigMap 仅保存非敏感配置，不存密码/JAAS 私密凭据/私钥；官方说明：[Kubernetes ConfigMaps](https://kubernetes.io/docs/concepts/configuration/configmap/)。

## 节点污点与调度

五类 Pod 模板（Kafka Connect、Schema Registry、cdc-manager、cdc-manager-front、内部 Topic Job）均已包含平台要求的容忍项，位置是资源的 `spec.template.spec.tolerations`，不是容器的 `containers` 字段：

```yaml
tolerations:
  - key: role
    operator: Equal
    value: rootdata
    effect: NoSchedule
```

对应节点污点为 `role=rootdata:NoSchedule`。该配置允许 Pod 调度到带此污点的节点，**不保证只调度到 rootdata 节点池**；若需要限定节点池，必须由平台提供实际节点标签，再配置 `nodeSelector` 或 required nodeAffinity。污点不是节点标签，本文不擅自添加标签或修改节点污点。

本次只有一个 AZ；Kafka Connect、Schema Registry、cdc-manager 和 cdc-manager-front 的 AZ 分布均使用 `ScheduleAnyway` 软约束，允许同 AZ 调度。Connect/Registry 的强制跨节点反亲和仍保留，各自两副本需要至少两台满足全部约束的可用节点；manager 保持单副本/Recreate，前端默认两副本。资源、其它污点和节点标签约束继续生效，Pending 时以 Kite Events 为准；单 AZ 多副本不提供 AZ 故障容灾。

官方规则：[Kubernetes Taints and Tolerations](https://kubernetes.io/docs/concepts/scheduling-eviction/taint-and-toleration/)。

## 1. 推荐部署模式与边界

在**已有成熟 EKS 平台团队**的前提下，优先采用 EKS；不再给每个组件维护独立 EC2 Docker Compose 服务。建议使用按需 EC2 节点承载 CDC 工作负载，初期不要让 Spot 回收和激进自动缩容扩大 CDC 中断风险。

| 组件 | 本文工作负载 | 初始副本 | 原因/限制 |
| --- | --- | --- | --- |
| Kafka Connect | StatefulSet + Headless Service + ClusterIP | 2 | 稳定的 Worker REST 广播地址；方便逐 Worker 控制升级。持久状态在 Kafka，不需要 PVC |
| Schema Registry | StatefulSet + Headless Service + ClusterIP | 2 | 每个实例有可互通的广播地址；Schema 存在 Kafka `_schemas`，不需要 PVC |
| cdc-manager | Deployment / Recreate | **1 Pod × 1 Python 进程** | 代码每进程启动后台任务，尚无全局 Leader/Fencing；**不能直接扩为多副本** |
| cdc-manager-front | Deployment + ClusterIP | 2 | Nginx 静态页面；通过 manager Service 反向代理 `/api/` 和 `/health`，不在浏览器中访问集群 DNS |
| Kafka/MSK | 集群外部依赖 | 按 Kafka 方案 | Broker 数据盘、复制、恢复不由本套 YAML 管理 |
| MySQL/RDS | 集群外部依赖 | 按数据库方案 | 保存控制面元数据、加密配置、用户和任务队列 |

StatefulSet 是这里的部署选择，不意味着 Connect/Registry 需要共享磁盘；也不是引入 Strimzi/Confluent Operator 的前置条件。若平台已有 Operator，必须明确谁管理 Worker，**Connector 配置只允许 cdc-manager 或 Operator 中的一方写入，不能同时调谐**。

参考架构：

```text
用户浏览器 -> 内网入口或 port-forward -> cdc-manager-front Service (2)
                                          | /api/ -> manager Service
内部调度 ------------------------------> cdc-manager (1)
                                          | REST
                         +----------------+----------------+
                         v                                 v
                 Kafka Connect (2)                 Schema Registry (2)
                  |       |        \                  |
           源 MySQL     Kafka/MSK    OSS/S3           Kafka _schemas

cdc-manager -> 元数据 MySQL/RDS、Kafka、源 MySQL、StarRocks、可选 Dataphin/飞书
```

组件间客户端访问统一通过普通 Service：manager → `kafka-connect.rootdata-prod.svc.cluster.local:8083` / `schema-registry.rootdata-prod.svc.cluster.local:8081`，Connect Converter → Registry Service，前端 Nginx → `cdc-manager.rootdata-prod.svc.cluster.local:8080`。浏览器使用前端同源 `/api/`，不直接访问集群 DNS；Connect/Registry 自身的广播地址保留每 Pod 的 Headless DNS。详见 Kite 文档“10.1 四个服务的内部访问路径”。

## 2. 本次部署依赖与后续 AWS 原生适配边界

### A. 本次首次部署：已有 Kafka 的私网 PLAINTEXT 链路

这是当前代码不改动即可优先验证的路径：EKS 部署应用，仍接入原有 Kafka、OSS、StarRocks/Dataphin。

- cdc-manager 当前直接连接 Kafka 的客户端只配置 `bootstrap.servers`，**只适用于经安全审批允许的私网 PLAINTEXT 入口**。
- EKS VPC 不会自动访问阿里云 Kafka/OSS/StarRocks 的 `internal` 地址；平台必须提供跨云 VPN/专线、路由、DNS、回程和安全组规则。不能照抄原 ECS 文档中的内网域名。
- Worker 的 OSS 凭据与现网 Sink 配置保持一致，通过 Secret 提供，不放 ConfigMap/镜像。跨云延迟、出口成本和故障恢复窗口需要专项评估。

### B. 后续可选：改为 AWS 原生 MSK + S3（不是本次操作）

Connect 与 Schema Registry 可按各自客户端配置接入 MSK SASL/SCRAM + TLS；**这不代表当前 cdc-manager 已完成 AWS 原生适配**。

| 门禁 | 当前代码事实 | 上线前必须完成 |
| --- | --- | --- |
| cdc-manager Kafka 认证 | `app/services/kafka_topics.py`、`offsets.py` 仅传 `bootstrap.servers`；`Settings` 没有 Kafka SSL/SASL/IAM 字段 | 扩展配置并传给所有 AdminClient/Consumer；验证建 Topic、offset 扫描和故障处理。不能只新增环境变量 |
| S3 接入 | 建库 API、队列与 `_sink_mapping` 仍使用 OSS 字段；支持的模板变量中没有 `s3_bucket_name`/`s3_region` | 修改配置/API/渲染/队列、数据库模板和测试，保留旧 OSS 分支；仓库存在 S3 JSON **不等于已自动选中它** |
| MSK IAM / Serverless | 不能照搬 SCRAM Secret；Worker、Registry、Python Kafka 客户端都需要匹配的认证实现 | 单独适配与测试；本文不提供“现代码直接连 Serverless”的承诺 |
| S3 工作负载身份 | 固定 Sink 10.5.25 所带 AWS SDK/STS 依赖与凭据链需要验证 | 对**实际镜像**验证 IRSA/Pod Identity 和角色权限，不因平台支持某种身份就假定旧插件支持 |

**不允许为让文档跑通而降低生产 MSK 的认证要求。** 如果环境只提供 TLS/SCRAM/IAM Kafka，当前完整控制面上线应等待适配，而不是绕过预建 Topic 流程。

## 3. 版本基线

版本沿用原文档的变更边界，**不是 2026 年最新版本推荐，也不替代漏洞扫描和供应商支持周期审核**。

| 组件 | 基线 |
| --- | --- |
| Connect 基础镜像 | `confluentinc/cp-kafka-connect:7.7.0` |
| Schema Registry | `confluentinc/cp-schema-registry:7.7.0` |
| Avro Converter | `7.7.0` |
| S3 Sink（也用于原 OSS S3 兼容链路） | `10.5.25` |
| Debezium MySQL 新部署 | `2.7.4.Final` |
| Debezium 升级源版本 | `2.5.4.Final` |
| cdc-manager | 本仓库经测试的 commit + 构建镜像 digest |
| Kubernetes/EKS | 使用平台已验收、处于 AWS 支持范围的集群版本，不在本变更中顺带升级 |

所有镜像应发布到受控 ECR，优先以 digest 部署。CP、插件与 Python 基础镜像的安全补丁升级另开变更单，不能与故障修复、跨云迁移混在同一次操作中。

### 3.1 已提供的镜像：默认直接使用，不重复构建

按已提供的本机镜像清单，ECR 地址为 **`590183969241.dkr.ecr.us-east-1.amazonaws.com`**。下表仓库路径均相对此地址；这是本次部署的默认镜像映射。

| ECR 仓库 | Tag | 本次用途 |
| --- | --- | --- |
| `rootdata/cp-kafka-connect-cdc` | `7.7.0-dbz2.7.4` | **新部署/升级目标 Connect**；必须验收实际 Debezium 2.7.4、Converter、Sink 内容 |
| `rootdata/cp-kafka-connect-cdc` | `7.7.0` | 旧 CDC 镜像候选；只在确认插件/配置与现网一致后用于回滚，不能仅凭 tag 推断为 Debezium 2.5.4 |
| `rootdata/cp-kafka-connect` | `7.7.0` | 基础 Worker 镜像；**不替代带 Debezium/Converter/Sink 的 CDC 镜像** |
| `rootdata/cp-schema-registry` | `7.7.0` | Schema Registry |
| `rootdata/cp-kafka` | `7.7.0` | Topic 初始化 Job 的 Kafka CLI；不启动 Broker |
| `rootdata/kafka` | `3.9.0` | Broker 镜像；**不在本套 YAML 中使用，不据此升级现有 Kafka** |
| cdc-manager（仓库路径待平台确认） | 经测试 commit | 截图未提供；仍按 manager 文档独立构建/推送，或填写已审批镜像 digest |

`docker images` 仅证明镜像在本机存在，不证明已推送到 ECR。本机 IMAGE ID 也不是用于部署的 registry manifest digest；以下检查成功后才可采用。镜像已构建不等于插件内容、漏洞、运行 UID 或节点架构已经验收。

### 3.2 只读检查远端 ECR 并固定 digest

在 Linux/Bash 运维终端执行。AWS CLI 身份需要目标仓库的 `ecr:DescribeImages` 权限；跨账号访问应由平台审批授权。失败、找不到 tag 或返回 `None` 时立即停止，不使用猜测的 digest，也不自动重建/覆盖镜像。

```bash
set -euo pipefail
export ECR_ACCOUNT_ID=590183969241
export ECR_REGION=us-east-1
export ECR="$ECR_ACCOUNT_ID.dkr.ecr.$ECR_REGION.amazonaws.com"
aws sts get-caller-identity

# 返回 repo@sha256:...；函数自身检查退出码，不依赖 export 的退出码。
ecr_digest_image() {
  local repo="$1" tag="$2" digest
  digest=$(aws ecr describe-images \
    --registry-id "$ECR_ACCOUNT_ID" --region "$ECR_REGION" \
    --repository-name "$repo" --image-ids "imageTag=$tag" \
    --query 'imageDetails[0].imageDigest' --output text) || return 1
  if [[ ! "$digest" =~ ^sha256:[0-9a-f]{64}$ ]]; then
    printf '无有效远端 digest: %s:%s (%s)\n' "$repo" "$tag" "$digest" >&2
    return 1
  fi
  printf '%s/%s@%s\n' "$ECR" "$repo" "$digest"
}

CONNECT_IMAGE=$(ecr_digest_image rootdata/cp-kafka-connect-cdc 7.7.0-dbz2.7.4) || exit 1
SCHEMA_REGISTRY_IMAGE=$(ecr_digest_image rootdata/cp-schema-registry 7.7.0) || exit 1
KAFKA_ADMIN_IMAGE=$(ecr_digest_image rootdata/cp-kafka 7.7.0) || exit 1
export CONNECT_IMAGE SCHEMA_REGISTRY_IMAGE KAFKA_ADMIN_IMAGE
printf 'Connect=%s\nRegistry=%s\nTopicCLI=%s\n' \
  "$CONNECT_IMAGE" "$SCHEMA_REGISTRY_IMAGE" "$KAFKA_ADMIN_IMAGE"
```

保留查询出的 digest/扫描与插件验收记录，并在审核后的清单中固定它；后续 tag 移动不会使既有 digest 自动跟随。升级时旧镜像的查询与现网核对见升级文档，初次部署无需拉取全部六个镜像。

### 3.3 EKS 拉取镜像的前置条件

- **ECR 区域是 `us-east-1`；EKS 区域使用独立变量 `EKS_REGION`**。EKS 不在此区域时，平台应核实跨区域拉取链路/成本；可经审批复制至集群所在区域 ECR，再重新查询目的端 digest/替换地址。不因为一张截图就假定 EKS 也在美国东部。
- 托管/自管 EC2 节点通过**节点 IAM Role**拉取私有 ECR；Fargate 使用 **Pod execution role**。本文默认仍是 EC2 节点承载 CDC，Fargate 不属于已验收路径。
- 按 AWS ECR/EKS 文档配置必要拉取权限（`ecr:GetAuthorizationToken`、`ecr:BatchGetImage`、`ecr:GetDownloadUrlForLayer`、`ecr:BatchCheckLayerAvailability`）；跨账号时同时核对目标仓库策略/身份授权。运维终端可查询/登录，**不代表节点能拉取**。
- 节点需能访问**实际 ECR 区域**的认证/Registry 端点及镜像层下载链路。私有节点由平台提供可用的出口或合适的 VPC 端点；集群本区域的 ECR 端点不能被当作自动代理另一地区仓库。
- **IRSA/Pod Identity 用于容器运行时 AWS 调用，不会自动替代节点/Fargate 的镜像拉取角色**。不在 YAML 写固定 AWS 密钥，不把 `docker login` 凭据或过期 ECR token 固化为长期部署依赖。
- 在构建/验收终端可用 `docker buildx imagetools inspect "$CONNECT_IMAGE"`（以及 Registry/CLI 镜像）检查远端架构，核对 `kubectl get nodes -L kubernetes.io/arch`。仅有 amd64 镜像时选择匹配节点池；不能因 Java/Python 跨平台就假定镜像支持 arm64。 集群若有混合架构，应在 Connect、Registry、manager 和 Topic Job 的 Pod 模板中按实际镜像增加 `nodeSelector: {kubernetes.io/arch: amd64}` 或对应架构约束；示例清单默认未限定架构，不只看一次节点列表就认为安全。

## 4. 团队职责与前置资源

**平台团队**：EKS 版本/节点、VPC CNI/DNS、私有网络、ECR 拉取、日志指标采集、Secret 同步、ServiceAccount 权限、备份及告警平台、节点维护窗口。

**CDC 团队**：插件镜像、Connector 模板、数据库迁移、Topic/ACL、业务接入、快照压力、offset/lag 监测、升级/回滚验收。

### 4.1 容量与调度

示例请求总量约 **5.7 vCPU / 27.25 GiB 内存**（Connect 2×2CPU/10Gi，Registry 2×0.5CPU/3Gi，manager 0.5CPU/1Gi，front 2×0.1CPU/128Mi），不含系统 DaemonSet、临时 Job 和镜像缓存。它是容量起点，不是性能保证。

- 本次只有一个 AZ：四个应用的 AZ 分布全部为 `ScheduleAnyway`（优先均衡、不作为硬性阻塞）。Connect/Registry 保留各自强制跨节点反亲和，两副本仍需至少 2 台满足全部条件的可用节点，并预留维护冗余；同 AZ 不等于同节点。
- manager 保持 1 Pod × 1 进程、Recreate；前端为两副本、跨节点偏好而非强制。只有一个参与计算的 AZ 不会必然因 AZ 分布而 Pending，仍需按实际 Events 判断；单 AZ 多副本不能抵御整个 AZ 故障。
- 保证每个计划运行 Connect 的节点在扣除系统预留后，能容纳它的 10Gi 请求及其他 Pod；初期预留替换节点容量。
- 五类 Pod 已包含 `role=rootdata:NoSchedule` toleration；若平台还要求专用节点池，按实际节点标签另加 nodeSelector/nodeAffinity。不能把污点当成标签，不自动修改节点。
- 节点数量/资源不足、其它未容忍污点或标签约束仍可能导致 Pending；Connect 的 AZ 软约束不会豁免这些条件。不要简单删除节点反亲和/PDB 掩盖容量问题。
- Connect 不预配 HPA；增加 Worker 不一定增加单个 MySQL Source 并行度。依据 task 分布、lag、CPU/GC 和快照压测人工扩容。

### 4.2 网络与访问

| 起点 -> 终点 | 端口/用途 |
| --- | --- |
| Connect Worker <-> Worker | TCP 8083；REST 请求转发必须能访问每 Pod Headless DNS |
| Connect/manager -> Registry；Registry <-> Registry | TCP 8081；读取/注册 Schema、主实例转发 |
| Connect/Registry/manager/Topic Job -> Kafka | **按所选 Kafka listener 的端口**；MSK 常用私网 9092 PLAINTEXT、9094 TLS、9096 SCRAM、9098 IAM，以 AWS 返回地址为准 |
| Connect/manager -> 源 MySQL；manager -> 元数据 MySQL | 通常 TCP 3306，按实际地址/端口 |
| Connect -> OSS/S3 | TCP 443；私有终端节点或经过批准的出口 |
| manager -> StarRocks、Dataphin、飞书等 | StarRocks SQL 通常 9030；HTTPS 443；按功能最小授权 |
| 所有 Pod -> DNS | 按平台 DNS 模式开放 UDP/TCP 53，包括 NodeLocal DNS 情况 |

Bootstrap 能连不代表全部 Kafka Broker 的 advertised 地址可达。新旧环境迁移时还要验证 Kafka 消费组成员之间的 REST 广播地址互通。

清单仅创建 ClusterIP，不向公网暴露 8083/8081。**ClusterIP 不是鉴权或安全隔离**：上线前由平台实现实际生效的 NetworkPolicy/安全组/RBAC；允许组件间互访、DNS 和必要外部依赖，限制其它命名空间访问 REST。先验证 VPC CNI/网络插件确实执行策略，不能只创建一份空有形式的 NetworkPolicy。

示例使用受限网络内 HTTP REST。若生产要求全链路 TLS/mTLS 或 Registry REST 鉴权，需要同步补充证书、Converter/manager 客户端和探针配置，不能只改一个 Service 端口。Connect REST 是高权限配置面，不直接挂公网 ALB。

### 4.3 持久状态与灾备

- Connect 的配置/offset/status、Debezium history、Registry `_schemas` 在 Kafka；无 PVC 不等于无状态/无需备份。
- cdc-manager 状态在 MySQL；独立 `CREDENTIAL_SECRET` 是解密源库密码和敏感配置的必要条件，随数据库恢复方案妥善保管。
- stdout 接入集中日志；Pod 临时盘和 `/app/logs` emptyDir **不是备份**。
- RPO/RTO 按源 MySQL binlog 保留时间、Kafka 数据、元数据库和落地对象联合定义；Kafka/Mysql 跨集群迁移不包含在本套应用迁移命令内。

## 5. 文件清单

| 文件 | 用途 |
| --- | --- |
| [eks/base.yaml](eks/base.yaml) | Namespace、五个 ServiceAccount、共享 Kafka 配置和两个客户端文件 ConfigMap |
| [eks/kafka-topics-job.yaml](eks/kafka-topics-job.yaml) | 预建/展示四个内部 Topic；不自动修正已有配置 |
| [eks/kafka-connect.yaml](eks/kafka-connect.yaml) | Worker StatefulSet、Service、ConfigMap、PDB |
| [eks/schema-registry.yaml](eks/schema-registry.yaml) | Registry StatefulSet、Service、ConfigMap、PDB |
| [eks/cdc-manager-config.yaml](eks/cdc-manager-config.yaml) | 独立 manager 非敏感 ConfigMap，先于工作负载创建，可复用已验收对象 |
| [eks/cdc-manager.yaml](eks/cdc-manager.yaml) | 仅单副本 manager Deployment、临时日志卷、Service；引用 ConfigMap/Secret |
| [eks/cdc-manager-front-config.yaml](eks/cdc-manager-front-config.yaml) | 独立 Nginx ConfigMap，代理 manager Service，挂载配置文件 |
| [eks/cdc-manager-front.yaml](eks/cdc-manager-front.yaml) | 前端 ClusterIP Service、两副本 Deployment、PDB；不含公开入口 |
| [cdc-manager-front EKS 生产部署](cdc-manager-front%20EKS%20生产部署.md) | 前端镜像兼容性、Kite 导入与 Service 互联验收 |
| [eks/render.py](eks/render.py) | 替换非敏感占位符，输出到独立目录 |
| [eks/prepare-kite.py](eks/prepare-kite.py) | 将已渲染清单整理为七阶段、九文件 Kite 粘贴包，拆 Namespace 并固定唯一 Job name；不含 Secret |
| [eks/kafka-connect.Dockerfile](eks/kafka-connect.Dockerfile) | 可选：需要后续重新构建插件时使用，不是当前安装前置步骤 |
| [eks/cdc-manager.Dockerfile](eks/cdc-manager.Dockerfile) | Python 镜像构建 |
| [eks/cdc-manager.Dockerfile.dockerignore](eks/cdc-manager.Dockerfile.dockerignore) | 专用构建上下文白名单，排除本机 `.env`/日志/虚拟环境 |

本次 Kafka Connect 复用运维提供的 S3 ServiceAccount：设置 `CONNECT_SERVICE_ACCOUNT` 为真实名称，Kite 打包时使用 `--reuse-connect-service-account`，只排除该已有 SA。名称默认 `kafka-connect`，Namespace 仍由 `CDC_NAMESPACE` 配置。操作见《[通过 Kite 配置 Kafka Connect S3 ServiceAccount](通过%20Kite%20配置%20Kafka%20Connect%20S3%20ServiceAccount.md)》；普通 CLI 的 `base.yaml` 仍包含该 SA，使用 CLI 时也需先由平台排除已有 SA 文档，避免覆盖平台管理对象。

## 6. 渲染与安装顺序

以下操作示例使用 **Linux/Bash 运维终端**，从仓库根目录执行；Windows 用户可在 WSL/CI 使用等价流程。不要直接在原 YAML 上替换并提交生产信息，**不要执行 `kubectl apply -f docs/eks/`**。

```bash
export CDC_NAMESPACE=rootdata-prod           # 与本文 Namespace 配置及渲染目标保持一致
export EKS_REGION=us-east-1                 # 示例；替换为实际 EKS 区域，独立于 ECR_REGION
export EKS_CLUSTER=your-approved-cluster
aws eks update-kubeconfig --region "$EKS_REGION" --name "$EKS_CLUSTER"
kubectl config current-context
kubectl get nodes -L topology.kubernetes.io/zone
kubectl auth can-i create statefulsets -n "$CDC_NAMESPACE"

# 先在同一终端执行第3.2节，取得现有三份开源组件的远端 digest。
# cdc-manager 不在截图中，按其文档构建/推送，或使用另行提供的审批 digest。
: "${CONNECT_IMAGE:?请先完成第3.2节镜像检查}"
: "${SCHEMA_REGISTRY_IMAGE:?请先完成第3.2节镜像检查}"
: "${KAFKA_ADMIN_IMAGE:?请先完成第3.2节镜像检查}"
: "${CDC_MANAGER_IMAGE:?请先完成manager镜像发布并导出CDC_MANAGER_IMAGE}"
: "${CDC_MANAGER_FRONT_IMAGE:?请先提供已审批的根路径前端镜像tag或digest}"
export KAFKA_BOOTSTRAP='broker1:9092,broker2:9092,broker3:9092' # 实际经审批入口
export RENDER_DIR="$(mktemp -d /tmp/cdc-eks.XXXXXX)"
python3 docs/eks/render.py "$RENDER_DIR" --namespace "$CDC_NAMESPACE"
```

渲染后先人工审核：首次部署确认 `base.yaml` 的 group/topic 名、PLAINTEXT listener、两个 Kafka 客户端 ConfigMap 和五类 Pod 的 tolerations；在独立 `cdc-manager-config.yaml` 中调整 manager 的 OSS/StarRocks 参数，在 `cdc-manager-front-config.yaml` 中核对 manager Service DNS 和页面代理路径；工作负载中调整平台节点标签、资源、存储身份和网络策略。将最终非敏感配置纳入经审批的 GitOps/IaC，Secret 独立管理。

```bash
kubectl apply --dry-run=client -f "$RENDER_DIR/base.yaml"
kubectl apply -f "$RENDER_DIR/base.yaml"
# Kafka 无认证，不创建 Kafka 认证 Secret；创建 manager/实际需要的存储 Secret，完成元数据库初始化。
# 再做 server-side dry-run（缺 Namespace/准入依赖时先补齐，不绕过准入）。
kubectl apply --dry-run=server -f "$RENDER_DIR/schema-registry.yaml"
kubectl apply --dry-run=server -f "$RENDER_DIR/kafka-connect.yaml"
kubectl apply --dry-run=server -f "$RENDER_DIR/cdc-manager-config.yaml"
kubectl apply --dry-run=server -f "$RENDER_DIR/cdc-manager.yaml"
kubectl apply --dry-run=server -f "$RENDER_DIR/cdc-manager-front-config.yaml"
kubectl apply --dry-run=server -f "$RENDER_DIR/cdc-manager-front.yaml"

# Job 使用 generateName，必须 create；重复运行将得到不同名字。
JOB=$(kubectl create -f "$RENDER_DIR/kafka-topics-job.yaml" -o jsonpath='{.metadata.name}')
kubectl -n "$CDC_NAMESPACE" wait --for=condition=complete "job/$JOB" --timeout=600s
kubectl -n "$CDC_NAMESPACE" logs "job/$JOB"
# 人工验收 Topic 已有配置，不以 Job complete 替代 Topic 配置验收。

kubectl apply -f "$RENDER_DIR/schema-registry.yaml"
kubectl -n "$CDC_NAMESPACE" rollout status statefulset/schema-registry --timeout=900s
kubectl apply -f "$RENDER_DIR/kafka-connect.yaml"
kubectl -n "$CDC_NAMESPACE" rollout status statefulset/kafka-connect --timeout=1200s
# 完成 manager 兼容性门禁/DB 初始化后再应用，未完成不要执行。
# 已有独立管理并验收的 manager ConfigMap 时跳过其 apply，不覆盖生产配置。
kubectl apply -f "$RENDER_DIR/cdc-manager-config.yaml"
kubectl apply -f "$RENDER_DIR/cdc-manager.yaml"
kubectl -n "$CDC_NAMESPACE" rollout status deployment/cdc-manager --timeout=900s
# manager 验收通过后放行前端；已管理并验收的前端 ConfigMap 不重复覆盖。
kubectl apply -f "$RENDER_DIR/cdc-manager-front-config.yaml"
kubectl apply -f "$RENDER_DIR/cdc-manager-front.yaml"
kubectl -n "$CDC_NAMESPACE" rollout status deployment/cdc-manager-front --timeout=600s
kubectl -n "$CDC_NAMESPACE" get pods,svc,pdb -o wide
```

已有生产 Kafka 上执行 Topic Job 不会清理数据，但 `--if-not-exists` 不会调和分区、副本和配置；已有 `_schemas`/Connect Topic 不能随便改名或重建。只拥有较小测试 Kafka 时，要同步修改 Job/Worker/Registry 中副本因子与 minISR；不把 RF1 测试配置带入生产。

本次仅 manager 和实际存储凭据需要 Secret，创建方法见组件文档；Kafka 客户端文件 ConfigMap 已包含在 base 中。若平台已有 External Secrets/Secrets Store CSI 等服务，沿用其同步方式并生成相同 Secret 名；不在应用项目重复安装平台控制器。Secret 轮转后 envFrom 不自动刷新，要按组件策略重启；文件卷更新与连接器重载也必须验收。

## 7. 从 Compose/EC2 迁移时的额外限制

1. 在预发先完成网络与逐 Pod 广播地址测试，并验证相同插件版本。
2. 独立生产 Kafka 迁移不是“换 bootstrap”：需要 offset/配置/history/Schema ID/对象分区的一致性方案，本文不提供直接复制 Topic 的假保证。
3. **保留同一 Kafka 时**，必须保留 Connect group、三个内部 Topic、Source history、Connector 名与 `_schemas`。迁移不是重新建库接入，不重做原已完成的初始化。
4. 基线迁移采用维护窗口：冻结接入/配置写操作，停旧 manager，优雅停旧 Connect 后启动 EKS Connect，验证续读，再启动唯一 manager。旧/新 Worker 使用同一 group 会组成同一个集群，不是两个独立环境；仅在双方 REST 广播地址全互通且有专门混部方案时才考虑重叠迁移。
5. Registry 保持相同 `_schemas`、选举 group 和兼容性；旧新实例若选举 group 不同却写同一 `_schemas`，可能出现多主写入风险。不能把新组当成无害配置。
6. 回退时先停止 EKS 中的写入者再恢复旧实例；不能同时运行两个 manager。升级 Debezium 的步骤见独立指导，初次迁移不要顺便改快照语义。

## 8. 组件文档与验收

- [通过 Kite 部署 AWS EKS CDC 组件](通过%20Kite%20部署%20AWS%20EKS%20CDC%20组件.md)
- [Kafka Connect EKS 生产部署](Kafka%20Connect%20EKS%20生产部署.md)
- [Confluent Schema Registry EKS 生产部署](Confluent%20Schema%20Registry%20EKS%20生产部署.md)
- [cdc-manager EKS 生产部署](cdc-manager%20EKS%20生产部署.md)
- [Kafka Connect Debezium 2.5 至 2.7 EKS 升级指导](Kafka%20Connect%20Debezium%202.5%20至%202.7%20EKS%20升级指导.md)

验收不能止于 Pod Ready：逐 Worker 插件一致、Connector/task 正常、源位点推进、Schema ID 连续、落地数据和分区正确、manager 队列/就绪采集正常，最后做一次受控 Worker 重启与单节点维护演练。

## 9. 官方参考

部署时对照固定版本的配置，不直接套用 `current/latest` 中新版本专属选项。

- [AWS ECR 镜像用于 EKS：拉取角色与权限](https://docs.aws.amazon.com/AmazonECR/latest/userguide/ECR_on_EKS.html)
- [AWS CLI ECR describe-images：查询远端 manifest digest](https://docs.aws.amazon.com/cli/latest/reference/ecr/describe-images.html)
- [AWS ECR 仓库策略示例](https://docs.aws.amazon.com/AmazonECR/latest/userguide/repository-policy-examples.html)
- [AWS EKS 用户指南](https://docs.aws.amazon.com/eks/latest/userguide/what-is-eks.html)
- [MSK 端口说明](https://docs.aws.amazon.com/msk/latest/developerguide/port-info.html)
- [EKS Pod Identity 支持的 SDK 版本](https://docs.aws.amazon.com/eks/latest/userguide/pod-id-minimum-sdk.html)
- [Kubernetes StatefulSet](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/)
- [Kubernetes PodDisruptionBudget](https://kubernetes.io/docs/tasks/run-application/configure-pdb/)
