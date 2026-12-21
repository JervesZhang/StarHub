# Confluent Schema Registry EKS 生产部署

对应《[Confluent Schema Registry 阿里云 ECS Docker Compose 生产部署](Confluent%20Schema%20Registry%20阿里云%20ECS%20Docker%20Compose%20生产部署.md)》。集群、网络、公共 Secret/Topic 与安装顺序见《[AWS EKS CDC 部署总览](AWS%20EKS%20CDC%20部署总览.md)》。

## Namespace 配置

目标 Namespace 默认是 **`rootdata-prod`**，由 `render.py` 的 `--namespace` 参数或 `CDC_NAMESPACE` 环境变量配置，优先级为 **命令行参数 > 环境变量 > 默认值**。渲染会同步修改资源命名空间和组件间 Service DNS；资源名称、Kafka group/Topic、Secret 名称不变。

```bash
export CDC_NAMESPACE=rootdata-prod   # 替换为平台允许的实际 Namespace
```

PowerShell 对应 `$env:CDC_NAMESPACE = 'rootdata-prod'`。已有该 Namespace 时核对后复用；Kite 跳过 `01-namespace.yaml`，CLI 的 `base.yaml` 则应由平台审核 Namespace 对象，避免覆盖平台标签。Secret、RBAC、NetworkPolicy、工作负载角色等必须按目标 Namespace 配套配置。

**本次按首次构建部署操作：**设置 Namespace 后直接生成新清单，不包含旧 `cdc` 包兼容或资源迁移流程。总览/Kite 清单生成步骤必须使用同一个变量；文中非命令的 DNS 示例按默认值展示，自定义名称时以渲染结果为准。改变量只影响新生成的清单，不会重命名集群里已有资源。

## 本次调度要求

本组件的 `spec.template.spec.tolerations` 已配置 `key: role`、`operator: Equal`、`value: rootdata`、`effect: NoSchedule`；内部 Topic Job 同样配置。它容忍节点污点 `role=rootdata:NoSchedule`，不强制只调度到该节点池；若要限定节点，需平台确认实际标签后另配 nodeSelector/required nodeAffinity。本次四个应用的 AZ 分布统一为 `ScheduleAnyway`，允许同 AZ 调度；Connect/Registry 强制跨节点反亲和和资源约束保留，manager 仍为单副本/Recreate。完整规则见《[AWS EKS CDC 部署总览](AWS%20EKS%20CDC%20部署总览.md)》的“节点污点与调度”。

## 1. 方案与版本

- 保持 Schema Registry 7.7.0；直接使用已提供的 `590183969241.dkr.ecr.us-east-1.amazonaws.com/rootdata/cp-schema-registry:7.7.0`，核对远端 digest/扫描后部署。
- 2 副本 StatefulSet + Headless Service（实例间广播）+ ClusterIP（客户端调用）。无 PVC，Schema 数据在 `_schemas`。
- HA 来自 Kafka 存储和 Registry 主实例选举/转发，不是两份独立磁盘；两实例共用同一 Kafka、`_schemas` 和 `schema.registry.group.id`。
- 例子默认 REST 内网 HTTP，没有配置 Basic Auth/mTLS。必须通过真正生效的网络策略限制访问；若要求 REST 鉴权，需同时修改 Converter、manager、探针和证书/凭据挂载。

### 1.1 默认路径：使用现有 ECR 镜像

先在同一终端执行总览第3.2节，取得 `SCHEMA_REGISTRY_IMAGE` 和 `KAFKA_ADMIN_IMAGE` 的 digest。前者来自 `rootdata/cp-schema-registry:7.7.0`，后者来自 `rootdata/cp-kafka:7.7.0`。**无需重新 pull 上游、tag 或 push**；Topic Job 只运行 Kafka CLI，不部署 Kafka Broker。

在有 Docker 的验收终端检查现成镜像（EKS 节点拉取权限另按总览配置）：

```bash
: "${SCHEMA_REGISTRY_IMAGE:?请先执行总览第3.2节}"
: "${KAFKA_ADMIN_IMAGE:?请先执行总览第3.2节}"
aws ecr get-login-password --region "$ECR_REGION" |
  docker login --username AWS --password-stdin "$ECR"
docker buildx imagetools inspect "$SCHEMA_REGISTRY_IMAGE"
docker buildx imagetools inspect "$KAFKA_ADMIN_IMAGE"
docker pull "$SCHEMA_REGISTRY_IMAGE"
docker pull "$KAFKA_ADMIN_IMAGE"
docker run --rm --user 1000:1000 --entrypoint bash "$SCHEMA_REGISTRY_IMAGE" -ec '
  id
  command -v curl
  test -x /etc/confluent/docker/run
  command -v schema-registry-start
  find /usr/share/java -maxdepth 2 -name "*schema-registry*.jar" -print
'
docker run --rm --user 1000:1000 --entrypoint bash "$KAFKA_ADMIN_IMAGE" -ec '
  id
  kafka-topics --version
'
```

对照节点架构、运行 UID 与 Bash/curl/CLI/启动入口；保留远端 digest 与供应链/漏洞扫描记录。自定义构建若改变了 Confluent 环境变量入口或工具路径，必须先修订并验收清单，不能只因 tag 为7.7.0就认为兼容。

### 1.2 可选：后续镜像迁移/更新

当前安装跳过此步骤。仅当平台要求迁移到另一 ECR 区域/仓库或单独批准补丁变更时，再复制/发布镜像；确认源产物 digest、目的架构与供应链一致性，重新查询目的端 digest 并更新变量。不要覆盖已作为生产/回滚基线的 tag，也不要把 `rootdata/kafka:3.9.0` 当作本次 Kafka 升级计划。

## 2. Kafka 存储与选举

| 参数 | 示例 | 要点 |
| --- | --- | --- |
| `kafkastore.bootstrap.servers` | 共享 `kafka-common.KAFKA_BOOTSTRAP` | 使用选定安全协议入口，Broker advertised 地址全可达 |
| `kafkastore.topic` | `_schemas` | **1 分区**，RF3，compact，minISR2 |
| `schema.registry.group.id` | `schema-registry-prod` | 多实例一致；从旧环境迁移必须核对现网值 |
| 全局兼容性 | `BACKWARD` | 沿用项目基线；既有全局/subject 覆盖需以 REST 实际值核验 |
| `host.name` | 每 Pod Headless FQDN | 主从请求转发必须到真实实例 |
| `inter.instance.protocol` | `http` | 与实例监听协议一致；不是 Kafka 安全协议 |

Confluent 环境变量由前缀和配置 key 转換：`SCHEMA_REGISTRY_SCHEMA_REGISTRY_GROUP_ID` 对应 **`schema.registry.group.id`**；不是 `SCHEMA_REGISTRY_GROUP_ID`。`SCHEMA_REGISTRY_HOST_NAME` 在 Pod 内动态生成本实例 FQDN。

Kafka Topic Job 预建 `_schemas`，不改已有 Topic。不能删除 `_schemas`“重新安装”，否则现有 Avro 消息中的 Schema ID 与注册信息可能失配。原 Kafka 迁移至 MSK 时必须单独设计 Schema ID/Topic 迁移，不能直接挂空 `_schemas`。

## 3. 本次 Kafka 无认证配置

本次使用经批准的私网 **PLAINTEXT** Kafka listener（无 SASL、无 TLS）。`schema-registry-config` ConfigMap 已包含：

```yaml
SCHEMA_REGISTRY_KAFKASTORE_SECURITY_PROTOCOL: "PLAINTEXT"
```

**不创建 `schema-registry-kafka-auth` Secret**，StatefulSet 已移除该 `secretRef`；也不从其它 Secret 读取 Kafka 用户名/密码。Bootstrap 地址来自 `kafka-common`，必须与实际 PLAINTEXT listener 一致，所有 Broker advertised 地址均可达。

无需 Kafka 认证不代表无需网络访问控制，也不会自动为 Registry REST 增加鉴权；REST 仍仅允许受控访问。无认证但仍 TLS 的 listener 不适用此清单。

后续启用 SASL/TLS/IAM 时另行变更 Registry、所有使用它的客户端以及 manager/Worker/Job/history 的认证配置；敏感值由 Secret 提供，不能放入 ConfigMap。仅创建旧认证 Secret 不会生效。

## 4. 安装与逐实例检查

使用 [eks/schema-registry.yaml](eks/schema-registry.yaml)，先完成总览的 Namespace/共享 ConfigMap/Topic 步骤（Kafka 无认证，无 Kafka Secret 前置条件）：

```bash
kubectl apply --dry-run=server -f "$RENDER_DIR/schema-registry.yaml"
kubectl apply -f "$RENDER_DIR/schema-registry.yaml"
kubectl -n "$CDC_NAMESPACE" rollout status statefulset/schema-registry --timeout=900s
for i in 0 1; do
  kubectl -n "$CDC_NAMESPACE" exec "schema-registry-$i" -- curl -fsS http://127.0.0.1:8081/subjects
  kubectl -n "$CDC_NAMESPACE" exec "schema-registry-$i" -- curl -fsS http://127.0.0.1:8081/config
  for j in 0 1; do
    kubectl -n "$CDC_NAMESPACE" exec "schema-registry-$i" -- curl -fsS \
      "http://schema-registry-$j.schema-registry-headless.${CDC_NAMESPACE}.svc.cluster.local:8081/subjects"
  done
done
kubectl -n "$CDC_NAMESPACE" logs schema-registry-0 --tail=200
kubectl -n "$CDC_NAMESPACE" logs schema-registry-1 --tail=200
kubectl -n "$CDC_NAMESPACE" port-forward service/schema-registry 18081:8081
# 新终端
curl -fsS http://127.0.0.1:18081/config
curl -fsS http://127.0.0.1:18081/subjects
```

检查双方互访（包括0到1）及主实例选举/转发日志。不要将 `host.name` 改为共享 ClusterIP/ALB 域名。

清单每实例请求 0.5CPU/3Gi、限制 2CPU/4Gi、Heap 2Gi；基于实际 subject 数、Schema 缓存、并发注册和 GC 调整。`/subjects` 探针只说明 REST 可访问，另设 Kafka 存储/注册失败告警。

## 5. 功能与 HA 验收

在**预发专用 subject**测试注册，不能修改生产业务兼容性来让测试通过：

```bash
curl -fsS -X POST http://127.0.0.1:18081/subjects/eks-smoke-value/versions \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  --data '{"schema":"{\"type\":\"record\",\"name\":\"EksSmoke\",\"fields\":[{\"name\":\"id\",\"type\":\"long\"}]}"}'
curl -fsS http://127.0.0.1:18081/subjects/eks-smoke-value/versions/latest
```

验收内容：

1. 两实例分别读取同一 subject/Schema ID，向非主实例注册时能转发成功。
2. Connect AvroConverter 能注册和读取 Schema，Sink 能解析既有消息，subject 兼容性符合原策略。
3. 受控重启一个 Registry Pod，另一个仍提供读写，记录选举期间允许的短暂重试/中断；不承诺零中断。
4. 迁移既有服务时，原业务 subject/版本/ID、全局和 subject 兼容性前后一致。

原《[兼容性策略详解](Confluent%20Schema%20Registry%20兼容性策略详解.md)》继续适用。更新 ConfigMap 默认 BACKWARD 不等于重置 Kafka 中已有的全局/subject 配置。

## 6. 更新、备份与故障排查

- PDB `maxUnavailable=1` 用于自愿 eviction，不替代 Kafka 容灾，也不保证控制器 rollout 只中断可接受的业务范围。
- 更新镜像/配置一次一个实例，等待 Kafka 初始化、选举和实际 Schema 读写正常，再继续。使用 StatefulSet partition 控制与 Connect 升级同类的节奏。
- Debezium 2.5→2.7 的变更不更新 Registry；不要“顺手”执行镜像升级。
- `_schemas` 备份/复制必须保留 Schema ID、一致性与恢复顺序；元数据盘不在 Registry Pod，无需备份 Pod emptyDir 来恢复 Schema。
- ConfigMap env 更新需显式重启实例；本次不使用 Kafka 认证 Secret。后续认证变更需先验证真实客户端身份/读写权限再滚动。

| 症状 | 排查 |
| --- | --- |
| 一实例正常，另一实例注册失败 | `host.name`、Headless DNS/8081、选举 group 一致性 |
| `PORT is deprecated` 后退出 | 按第6.1节检查 Service links / 显式 `SCHEMA_REGISTRY_PORT`，在 Pod 模板设置 `enableServiceLinks: false` |
| 启动/存储初始化失败 | Broker advertised 地址、认证、ACL、`_schemas` 分区/复制/策略 |
| 新注册 HTTP 409 | subject 兼容性与 Schema 演进，不立即改成 NONE |
| Pod Ready 但 Converter 失败 | REST 鉴权/TLS、真实 URL、Kafka 存储、Schema ID/subject |
| Pending/OOM | 节点容量与反亲和、subject 缓存/堆和容器限制 |

### 6.1 Kite：启动停在 `PORT is deprecated`

若日志为 `Configuring ...` 后打印 `PORT is deprecated. Please use SCHEMA_REGISTRY_LISTENERS instead.`，不要当作可忽略的警告。Confluent 7.7.x 的 `/etc/confluent/docker/configure` 检测到非空 `SCHEMA_REGISTRY_PORT` 后会 `exit 1`。先在 Kite 的 Containers / Events 核对退出码、重启次数和容器实际状态；截图本身不能证明全部根因。

本清单已有 `SCHEMA_REGISTRY_LISTENERS: "http://0.0.0.0:8081"`，未显式设置旧变量。最可能的冲突是同 Namespace 中先创建的 `schema-registry` Service：Kubernetes 的 Service links 按名称生成 `SCHEMA_REGISTRY_PORT=tcp://<ClusterIP>:8081`，镜像把它识别成旧配置。**即使已设置 LISTENERS，非空旧变量仍会触发退出。**

修复位置是 StatefulSet 的 **`spec.template.spec.enableServiceLinks`**，不是 ConfigMap、Service、顶层 StatefulSet spec 或 containers 下面：

```yaml
# 仅说明编辑位置；这是片段，不作为独立 Resource 导入。
spec:
  template:
    spec:
      enableServiceLinks: false
      serviceAccountName: schema-registry
      tolerations:
        - key: role
          operator: Equal
          value: rootdata
          effect: NoSchedule
      # containers、envFrom、env、探针和安全/调度约束保留现有值。
```

通过 Kite 修复现有对象：

1. 核对目标集群和 Namespace `rootdata-prod`，进入 **StatefulSets → schema-registry → YAML / 编辑**（不是截图中的 Pod YAML）。
2. 在现有 StatefulSet 完整 YAML 的 `spec.template.spec` 添加或修改 `enableServiceLinks: false`，与 `serviceAccountName`、`containers` 同级；核对差异只有该 Pod 模板字段，然后保存 / Apply。保留实际镜像、ConfigMap 内容、tolerations、两副本、亲和/拓扑、安全配置及探针。
3. 观察 StatefulSet revision、Pods / Events 和容器日志。模板修改会使控制器按现有 RollingUpdate 策略重建 Pod；新 Pod 才有新的环境设置。**仅重启旧 Pod 中的容器不会改变旧 Pod spec。**
4. 若首次部署的 `schema-registry-0` 持续失败，控制器仍保留旧模板 Pod，核对失败 Pod 的 YAML 是否仍没有该字段。在 StatefulSet 模板已更新且确认该 Pod 不提供业务服务后，通过 Kite 普通 Delete 这个失败 Pod，让控制器重建；不使用 Force Delete，不删 StatefulSet、Service、ConfigMap 或 `_schemas`。已有正常业务实例时必须按维护门禁逐实例操作，不照搬首次部署删 Pod 步骤。
5. 验收新 Pod 的 YAML 为 `enableServiceLinks: false`；日志越过 configuring 阶段、容器不再因该旧变量退出，并完成两个实例的 `/subjects`、互访、选举和 Schema 读写验收。不要只以错误行消失判定全链路健康。

若修复后仍出现同一行，检查 `schema-registry-config`、容器 `env`、额外 `envFrom`、自定义镜像/启动脚本是否显式提供 `SCHEMA_REGISTRY_PORT`。去除已废弃变量，继续使用 LISTENERS；`enableServiceLinks: false` 只关闭 Service links，不会移除显式配置或镜像自带 ENV。避免导出整个环境（可能含凭据）。容器能稳定进入 Terminal 时可只检查该键：`printenv SCHEMA_REGISTRY_PORT`。

源码 [eks/schema-registry.yaml](eks/schema-registry.yaml) 已加入该字段，重新渲染/打包后的 `04-schema-registry.yaml` 会携带修复。旧目录不会自动变化。**现网修复优先只编辑现有 StatefulSet，不重新导入带默认值的整个 04 去覆盖平台已维护的 ConfigMap。**

关闭 Service links 不删除 Service，也不影响基于 DNS 的发现或显式 `env` / `envFrom` / `configMapKeyRef` 引用；本清单的 Headless 地址、Kafka bootstrap 和 LISTENERS 保持原配置。

## 7. 官方参考

- [Confluent Schema Registry 部署](https://docs.confluent.io/platform/current/schema-registry/installation/deployment.html)
- [Schema Registry 配置](https://docs.confluent.io/platform/current/schema-registry/installation/config.html)
- [Docker 镜像环境变量转换](https://docs.confluent.io/platform/current/installation/docker/config-reference.html)

部署时核对 CP 7.7 对应配置；`current` 页面可能包含新版本选项。

- [Confluent 7.7.x Registry 启动配置脚本](https://github.com/confluentinc/schema-registry-images/blob/7.7.x/schema-registry/include/etc/confluent/docker/configure)（分支源码，不替代自定义镜像验收）
- [Kubernetes Service 环境变量发现](https://kubernetes.io/docs/concepts/services-networking/service/#environment-variables)
- [Kubernetes 关闭 Service links](https://kubernetes.io/docs/tutorials/services/connect-applications-service/)
