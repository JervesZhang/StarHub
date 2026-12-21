# Kafka Connect EKS 生产部署

本文对应原《[Kafka Connect 阿里云 ECS Docker Compose 生产部署](Kafka%20Connect%20阿里云%20ECS%20Docker%20Compose%20生产部署.md)》及《[Debezium 2.5 至 2.7 升级指导](Kafka%20Connect%20Debezium%202.5%20至%202.7%20升级指导.md)》。公共前提、渲染目录和安装顺序见《[AWS EKS CDC 部署总览](AWS%20EKS%20CDC%20部署总览.md)》。

> 部署模式：默认 2 个分布式 Worker，StatefulSet + 每 Pod 稳定 DNS + ClusterIP。持久状态在 Kafka，没有 PVC。本文不安装 Broker，不直接在 EKS 主机上执行 docker compose。

## Namespace 配置

目标 Namespace 默认是 **`rootdata-prod`**，由 `render.py` 的 `--namespace` 参数或 `CDC_NAMESPACE` 环境变量配置，优先级为 **命令行参数 > 环境变量 > 默认值**。渲染会同步修改资源命名空间和组件间 Service DNS；资源名称、Kafka group/Topic、Secret 名称不变。

```bash
export CDC_NAMESPACE=rootdata-prod   # 替换为平台允许的实际 Namespace
```

PowerShell 对应 `$env:CDC_NAMESPACE = 'rootdata-prod'`。已有该 Namespace 时核对后复用；Kite 跳过 `01-namespace.yaml`，CLI 的 `base.yaml` 则应由平台审核 Namespace 对象，避免覆盖平台标签。Secret、RBAC、NetworkPolicy、工作负载角色等必须按目标 Namespace 配套配置。

**本次按首次构建部署操作：**设置 Namespace 后直接生成新清单，不包含旧 `cdc` 包兼容或资源迁移流程。总览/Kite 清单生成步骤必须使用同一个变量；文中非命令的 DNS 示例按默认值展示，自定义名称时以渲染结果为准。改变量只影响新生成的清单，不会重命名集群里已有资源。

## 本次调度要求

本组件的 `spec.template.spec.tolerations` 已配置 `key: role`、`operator: Equal`、`value: rootdata`、`effect: NoSchedule`；内部 Topic Job 同样配置。它容忍节点污点 `role=rootdata:NoSchedule`，不强制只调度到该节点池；若要限定节点，需平台确认实际标签后另配 nodeSelector/required nodeAffinity。本次只有一个 AZ，Connect 的 AZ 分布采用 `ScheduleAnyway` 软约束，允许两个 Worker 在同一 AZ 的不同节点运行；`kubernetes.io/hostname` 的强制节点反亲和及资源请求保持不变，仍需至少两台合格节点。此设置不提供 AZ 故障容灾，也不保证解决所有 Pending。完整规则见《[AWS EKS CDC 部署总览](AWS%20EKS%20CDC%20部署总览.md)》的“节点污点与调度”。

## 1. 版本和现有镜像

固定 CP 7.7.0、Avro Converter 7.7.0、S3 Sink 10.5.25；新部署采用已提供的 **Debezium MySQL 2.7.4.Final CDC 镜像**。已有 2.5.4 生产集群必须走独立升级文档，不能让 GitOps 自动一次性刷新所有 Worker。

### 1.1 默认路径：验收并使用已构建镜像

目标 tag 为 **`590183969241.dkr.ecr.us-east-1.amazonaws.com/rootdata/cp-kafka-connect-cdc:7.7.0-dbz2.7.4`**。先在同一终端执行总览第3.2节，导出远端 digest 形式的 `CONNECT_IMAGE`；安装无需再执行 Docker build、下载 Debezium 或安装 Hub 插件。

**不使用**裸 `rootdata/cp-kafka-connect:7.7.0` 替代 CDC 镜像。`rootdata/cp-kafka-connect-cdc:7.7.0` 是旧镜像候选，不凭 tag 假定其中插件版本或直接上线。

在有 Docker 的 CI/验收终端检查（不是在 EKS 节点装 Docker）：

```bash
: "${CONNECT_IMAGE:?请先执行总览第3.2节}"
aws ecr get-login-password --region "$ECR_REGION" |
  docker login --username AWS --password-stdin "$ECR"
docker buildx imagetools inspect "$CONNECT_IMAGE"
docker pull "$CONNECT_IMAGE"
# 强制使用 YAML 中的 UID/GID 验证可读取插件；同时审查镜像原始 USER/启动命令。
docker image inspect "$CONNECT_IMAGE" \
  --format '{{json .Config.User}} {{json .Config.Entrypoint}} {{json .Config.Cmd}}'
docker run --rm --user 1000:1000 --entrypoint bash "$CONNECT_IMAGE" -ec '
  id
  java -version
  ls /usr/share/confluent-hub-components
  ls /usr/share/confluent-hub-components/debezium-connector-mysql |
    grep -E "debezium-connector-mysql|mysql-binlog"
'
```

确认 MySQL JAR 为 `2.7.4.Final`、binlog 客户端满足原修复要求 `>=0.29.1`；Converter/S3 Sink 与基线一致，没有额外旧 Debezium 目录被 plugin.path 扫到。还要验证镜像提供清单所用的 Bash/curl、Confluent 环境变量启动脚本、Secret 文件读取及运行目录权限。**tag 不是插件版本证据**：实际目录/入口不匹配时停止部署，由镜像提供方修正或明确调整清单，不在 Pod 启动时补下载。

平台保留提供方的构建记录、基础镜像/最终 digest、插件校验与漏洞扫描结果；预发启动后继续用每个 Worker 的 `/connector-plugins` 和实际 Source/Sink 验收。Docker 登录只是构建终端权限，EKS 拉取权限另按总览第3.3节配置。

### 1.2 可选：后续需要重新构建时

**跳过本节即可使用现有镜像安装。** 仅在镜像缺少必要插件、需打补丁或另开供应链变更时，使用 [eks/kafka-connect.Dockerfile](eks/kafka-connect.Dockerfile)。以下从仓库根目录在受控 CI 执行；仓库/新 tag 先由平台批准，**不覆盖截图中的现有 tag**。

```bash
# ECR/ECR_REGION 来自总览；仓库须预先创建且 CI 身份有推送权限。
export CONNECT_BUILD_REPOSITORY=rootdata/cp-kafka-connect-cdc
: "${CONNECT_BUILD_TAG:?请设置审批后的新tag，不覆盖现有7.7.0或7.7.0-dbz2.7.4}"
: "${DEBEZIUM_SHA512:?请提供目标2.7.4.Final产物经审核的SHA512}"
aws ecr get-login-password --region "$ECR_REGION" |
  docker login --username AWS --password-stdin "$ECR"
# 示例为 amd64；架构必须与选定节点池一致。
docker build --platform linux/amd64 -f docs/eks/kafka-connect.Dockerfile \
  --build-arg DEBEZIUM_VER=2.7.4.Final \
  --build-arg DEBEZIUM_SHA512="$DEBEZIUM_SHA512" \
  -t "$ECR/$CONNECT_BUILD_REPOSITORY:$CONNECT_BUILD_TAG" docs/eks
docker push "$ECR/$CONNECT_BUILD_REPOSITORY:$CONNECT_BUILD_TAG"
CONNECT_IMAGE=$(ecr_digest_image "$CONNECT_BUILD_REPOSITORY" "$CONNECT_BUILD_TAG") || exit 1
export CONNECT_IMAGE
```

新构建也必须完成第1.1节验收。Hub 安装 S3/Converter，Debezium 使用校验过的 Maven tar.gz；不假定 Hub 能安装 2.5/2.7。生产镜像在 CI 固定插件，不在 Pod 启动时安装。

## 2. 本次 Kafka 无认证配置（PLAINTEXT）

本次清单使用已批准的私网 **PLAINTEXT** listener，既无 SASL 认证，也无 TLS。若实际只有“无用户名密码”但仍使用 TLS，不能照此部署；先按所有客户端实际协议修订清单。无需认证不等于无需网络控制。

### 2.1 Worker 配置与客户端文件

`kafka-connect-config` ConfigMap 已显式包含：

```yaml
CONNECT_SECURITY_PROTOCOL: "PLAINTEXT"
CONNECT_PRODUCER_SECURITY_PROTOCOL: "PLAINTEXT"
CONNECT_CONSUMER_SECURITY_PROTOCOL: "PLAINTEXT"
CONNECT_ADMIN_SECURITY_PROTOCOL: "PLAINTEXT"
```

先应用渲染后的 `base.yaml`（Kite 使用 `02-base.yaml`，已有 Namespace 跳过 `01`）。其中两个 ConfigMap 已包含下列非敏感文件：

| ConfigMap | key | 容器路径 | 使用者 |
| --- | --- | --- | --- |
| `connect-kafka-client-files` | `kafka.properties` | `/etc/kafka-connect/secrets/kafka.properties` | Debezium history FileConfigProvider |
| `kafka-admin-client` | `client.properties` | `/etc/kafka-admin/client.properties` | 预建 Topic Job 的 `--command-config` |

```properties
security.protocol=PLAINTEXT
```

**不创建 `connect-kafka-auth`、`schema-registry-kafka-auth`，也不创建上述两个同名 Kafka 客户端文件 Secret。**这些文件只来自 ConfigMap；无需单独执行 `kubectl create secret`。保持文件路径不变，不放入密码、JAAS 私密凭据或私钥。

### 2.2 Debezium history 的协议配置

history producer/consumer 独立于 Worker 客户端；在元数据库的 `source` / `source_init` 模板中，按需要合并如下协议字段：

```json
{
  "schema.history.internal.producer.security.protocol": "${file:/etc/kafka-connect/secrets/kafka.properties:security.protocol}",
  "schema.history.internal.consumer.security.protocol": "${file:/etc/kafka-connect/secrets/kafka.properties:security.protocol}"
}
```

这是需合并的片段，不是完整 Source JSON；本次文件没有 SASL 属性，**不要添加 `sasl.mechanism` / `sasl.jaas.config` 文件引用**，不要为本次引入认证参数。模板渲染器须保留 `${file:...}` 原样；所有 Worker 已启用 FileConfigProvider 并挂载同一配置路径。

### 2.3 哪些 Secret 仍需保留

- `connect-storage-credentials`：仅真实 OSS/S3 静态凭据链需要时创建，详见第5节；使用已验证的工作负载角色时不需要长期 AK Secret。
- `cdc-manager-secrets`：数据库 DSN、登录/加密密钥、初始化账号密码等仍是敏感数据，按 manager 文档创建；无 Kafka 认证不影响这些要求。

### 2.4 后续启用 Kafka 认证（不是本次部署）

当前清单不是通用 SASL/TLS 清单。以后启用认证时，另行变更 Worker 的存储/producer/consumer/admin、Registry、Topic Job 和 history 客户端，并将密码/私密客户端文件改用 Secret；不能把密码放进本次 ConfigMap。直接创建旧名称 Secret 不会生效，因为当前清单已经不引用它们。manager 也必须完成真实 Kafka SASL/TLS/IAM 配置传入与测试。

## 3. Kafka Topic、ACL 与消息大小

| Topic | 分区 | 复制因子 | 策略 |
| --- | --- | --- | --- |
| `connect-configs` | **1** | 3 | `cleanup.policy=compact`，minISR2 |
| `connect-offsets` | 25 | 3 | compact，minISR2 |
| `connect-status` | 5 | 3 | compact，minISR2 |
| `_schemas` | **1** | 3 | compact，minISR2；Registry 文档详述 |
| `schema-changes.${instance_name}.${schema}` | **1** | 3 | Debezium 内部 history，无限 retention.ms/bytes，不随便清理 |
| `schema-changes.init.${instance_name}.${schema}` | **1** | 3 | init 独立内部 history；按项目生命周期管理 |
| `cdc.${instance_name}` | **1** | 3 | 当前模板公开 DDL 事件 Topic，非内部 history；无限保留 |
| `cdc.${instance_name}.${schema}.${table}` | 按业务模板 | 3 | 业务数据策略，结合回放窗口验收 |

前三个名称与 `base.yaml`、现网 group/topic 配置一致。Job 只创建四个共享内部 Topic；**manager 按建库流程预建业务 Topic，再启动 Source**。不要为绕过认证问题自行 curl 创建 Source，破坏入队/全量初始化流程。

生产 Kafka 至少 3 个 Broker；用管理员身份核验已有 Topic 复制与策略。Topic Job 成功不能证明已有配置正确，也不会把 RF1 自动升到 RF3。

ACL 按实际集群授权模型制定：Worker 对内部 Topic 的读/写/描述与自身 group、Source 对业务/history Topic 写入及 history 读取、Sink 对输入 Topic/消费组读取、topic 创建所需管理权限；Registry 对 `_schemas`/选举 group 的权限。manager 还需建/查业务 Topic、读取 offset/消费组相关数据权限，且其客户端要真正支持该认证方式。别直接给所有组件 cluster-admin。

清单保留 producer `max.request.size=5MiB`、consumer 最大拉取 `6MiB`；Broker `message.max.bytes`、副本拉取和业务 Topic 的消息限制需对应调整。仅增大 Worker 端限制不会让 Broker 接受超限消息。

## 4. REST 广播地址与安装

[eks/kafka-connect.yaml](eks/kafka-connect.yaml) 中：

```text
对外服务：kafka-connect.rootdata-prod.svc.cluster.local:8083
每个 Worker：kafka-connect-0.kafka-connect-headless.rootdata-prod.svc.cluster.local:8083
            kafka-connect-1.kafka-connect-headless.rootdata-prod.svc.cluster.local:8083
```

共享 Service 适合 manager/人工调用；`CONNECT_REST_ADVERTISED_HOST_NAME` 必须是**本 Pod 地址**，不能填共享 Service/ALB，否则内部转发可能访问错误 Worker。

Headless Service 发布未 Ready 地址是为了启动和成员互通；普通 Service 仍根据 readiness 选择端点。Pod Ready 仅证明 REST 可响应，不代表 Connector 健康或 binlog 在推进。

Secret、Topic、Registry 先就绪：

```bash
kubectl apply --dry-run=server -f "$RENDER_DIR/kafka-connect.yaml"
kubectl apply -f "$RENDER_DIR/kafka-connect.yaml"
kubectl -n "$CDC_NAMESPACE" rollout status statefulset/kafka-connect --timeout=1200s
for i in 0 1; do
  kubectl -n "$CDC_NAMESPACE" exec "kafka-connect-$i" -- curl -fsS http://127.0.0.1:8083/
  kubectl -n "$CDC_NAMESPACE" exec "kafka-connect-$i" -- curl -fsS http://127.0.0.1:8083/connector-plugins
  for j in 0 1; do
    kubectl -n "$CDC_NAMESPACE" exec "kafka-connect-$i" -- curl -fsS \
      "http://kafka-connect-$j.kafka-connect-headless.${CDC_NAMESPACE}.svc.cluster.local:8083/"
  done
done
kubectl -n "$CDC_NAMESPACE" logs kafka-connect-0 --tail=200
```

以上按默认2副本检查所有Worker互访；若调整了副本数，应同步调整检查范围。`/connector-plugins` 反映**响应此请求的 Worker**，经负载均衡查一次不能证明所有 Pod 版本一致。

人工访问：

```bash
kubectl -n "$CDC_NAMESPACE" port-forward service/kafka-connect 18083:8083
# 新终端
curl -fsS 'http://127.0.0.1:18083/connectors?expand=status'
```

只读排障优先；写接口由 manager 管理。不要把 REST 端口直接暴露公网。

## 5. OSS/S3 身份与落地

### 5.1 保留原 OSS 链路

确认 EKS 可访问目标 OSS endpoint。原 Sink 使用 S3 兼容 API 与 OSS 参数，保留原模板、`store.url`、bucket、region、路径和时区。

如果现网通过 AWS 默认凭据链环境变量传递 OSS AccessKey，在受控文件 `connect-storage.env` 放置 `AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY`，然后创建可选的 `connect-storage-credentials` Secret；不要复制明文值到 YAML：

```bash
kubectl -n "$CDC_NAMESPACE" create secret generic connect-storage-credentials \
  --from-env-file=/secure/cdc/connect-storage.env --dry-run=client -o yaml |
  kubectl apply -f -
```

凭据方式必须与原 Sink 实际实现一致；一个 Worker 池使用进程级环境凭据意味着其中 Sink 共用身份，如需多租户隔离要另设计 Worker 池或受控 provider。

### 5.2 原生 S3（应用适配完成后）

- 优先用专用 ServiceAccount 工作负载角色，不继承节点实例的宽泛权限。
- 固定 10.5.25 镜像先检查 S3 插件 AWS SDK/STS JAR、默认凭据链及 IRSA/Pod Identity 支持；用**真实 Sink 写入**测试角色，不以另一镜像的 awscli 成功代替插件测试。
- IRSA 使用 OIDC/角色信任与 `eks.amazonaws.com/role-arn` SA 注解；Pod Identity 使用平台 Agent 与 EKS association，二者配置机制不同。按平台选型配置，不能只加 IRSA 注解就声称 Pod Identity 已完成。
- Connect ServiceAccount 名称由 `CONNECT_SERVICE_ACCOUNT` 环境变量配置，默认 `kafka-connect`；本次运维已提供账号，设置 `$env:CONNECT_SERVICE_ACCOUNT = 'xxx'`（替换为真实名称），Pod 的 `spec.template.spec.serviceAccountName` 将同步引用该账号。Kite 打包增加 `--reuse-connect-service-account`，不再导入已有 Connect SA、不覆盖其身份绑定；仍需导入其它基础资源。
- 具体 Kite 操作及可选 IRSA 独立模板见《[通过 Kite 配置 Kafka Connect S3 ServiceAccount](通过%20Kite%20配置%20Kafka%20Connect%20S3%20ServiceAccount.md)》。若使用角色，不创建长期 AK Secret，且清理可能抢先被凭据链读取的旧 `AWS_ACCESS_KEY_ID`/secret。
- 角色按 bucket/prefix 限权，验证 ListBucket/GetBucketLocation、PutObject 和多段上传/必要读权限；SSE-KMS 另核对 KMS key policy 与所需数据密钥权限。节点出网/私有 S3 和 STS 访问也需通畅。
- 不能在没有验证兼容性的情况下替换单个 SDK JAR；依赖更换属于新镜像版本与测试变更。
- cdc-manager 的 S3 配置/API/模板/队列适配是独立上线门禁，详见总览及 manager 文档。

## 6. 资源、滚动和维护

清单每 Worker 请求 2CPU/10Gi、限制 4CPU/16Gi、Heap 6Gi，预留堆外、压缩、Parquet、线程栈等空间。它不是安全承载任何快照的保证：原模板 `max.queue.size=1000000`、较大 snapshot fetch 会放大内存压力，应按表宽与全量压测调整 Connector 参数，而不是只加 Pod limit。

- `terminationGracePeriodSeconds=180`、task shutdown 120 秒给任务退出/位点提交留窗口，但外部依赖异常时仍可能超时。
- TCP liveness 较保守，避免把 Kafka 短暂不可用直接放大为连续 Pod 重启；Connector FAILED/lag 另设业务告警。
- 默认 `replicas=2`，保留 StatefulSet；PDB `maxUnavailable=1` 不变。两副本时仅剩一个 Worker 的维护窗口，必须确认其资源能承载重分配后的 task，并观察位点和 lag。
- PDB `maxUnavailable=1` 仅约束支持 eviction 的自愿中断，不保证零 rebalance，不阻止所有控制器更新，也不抵御节点/AZ 故障。
- 节点 drain/节点升级一次只处理合理范围，并观察 task 重分配和数据进度；manager 仍存在单副本维护中断。
- ConfigMap/Secret env 变更要触发经过审批的 Pod rollout，不能以 `kubectl apply configmap` 当作已生效。
- 小版本/插件升级采用 StatefulSet partition 分段发布，见 [EKS 升级指导](Kafka%20Connect%20Debezium%202.5%20至%202.7%20EKS%20升级指导.md)。

## 7. 生产验收和常见故障

1. 逐 Pod 验插件/JAR 一致、Worker cluster/version、广播地址与 group。
2. 使用 manager 测试实例建库/入队，确认先预建 Topic；增量 Source、init Source、业务 Sink、schema Sink 状态正确。
3. insert/update/delete、加列、初始化结束、小时切分和目标时区数据验收；Source/task RUNNING 之外，还要证实 file/pos/GTID 和落地数据在推进。
4. 一个 Worker 受控重启后 task 自动重分配，无 offset/history/schema 丢失，允许的重复投递按原链路语义处理，不承诺任意场景 exactly-once。
5. 建立 OOM、GC、CPU throttling、task FAILED、lag、offset flush、Broker 不可达、Schema 注册和对象写入失败告警。

| 症状 | 优先排查 |
| --- | --- |
| Pod Pending | 在 Kite Events 看 FailedScheduling；AZ 已是 ScheduleAnyway 软约束，重点核对第二台合格节点、节点反亲和、资源不足和其它 taint/标签；旧 Pending Pod 是否已使用新模板 |
| REST 转发报错/持续 rebalance | 本 Pod advertised DNS、Pod 互访、跨云旧 Worker 地址 |
| Worker 正常但 Source history 认证失败 | 独立 history producer/consumer 协议字段和 FileConfigProvider ConfigMap/文件 |
| 消息过大 | Worker/Broker/Topic 三端限制是否匹配 |
| Sink 403 | 实际插件凭据链、角色/bucket/KMS 权限、OSS/S3 endpoint |
| GTID 大事务反序列化失败 | 逐 Pod 验 DBZ/binlog JAR，按独立升级单处置，不删 offset |

## 8. 官方参考

- [Confluent Connect 用户指南](https://docs.confluent.io/platform/current/connect/userguide.html)
- [Worker 配置参考](https://docs.confluent.io/platform/current/connect/references/allconfigs.html)
- [Debezium MySQL 2.7 文档](https://debezium.io/documentation/reference/2.7/connectors/mysql.html)
- [Confluent S3 Sink](https://docs.confluent.io/kafka-connectors/s3-sink/current/overview.html)

以上 `current` 页面仅供索引；参数需与本次固定版本核对。
