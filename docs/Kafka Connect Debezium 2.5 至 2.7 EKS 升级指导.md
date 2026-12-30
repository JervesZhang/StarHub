# Kafka Connect Debezium 2.5 至 2.7 EKS 升级指导

> 旧值 schema_only 只用于存量升级语境。当前两套控制面的新装种子使用 no_data，独立初始化使用 initial_only。插件升级时不要重置已有增量位点。

本文把原《[Debezium MySQL 2.5.4 → 2.7.4 升级指导](Kafka%20Connect%20Debezium%202.5%20至%202.7%20升级指导.md)》迁移为 EKS **逐 Worker** 操作。它用于既有 EKS 集群插件升级，不是从 ECS迁移计算平台的完整步骤。

> 只升级 Debezium MySQL **2.5.4.Final → 2.7.4.Final**。不升级 CP 7.7.0、Avro Converter 7.7.0、S3 Sink 10.5.25、Registry 7.7.0、Kafka，也不改 `snapshot.mode` 或重建 Connector/offset/history。修复背景仍是 DBZ-7757 GTID 大事务反序列化故障。

## Namespace 配置

目标 Namespace 默认是 **`rootdata-prod`**，由 `render.py` 的 `--namespace` 参数或 `CDC_NAMESPACE` 环境变量配置，优先级为 **命令行参数 > 环境变量 > 默认值**。渲染会同步修改资源命名空间和组件间 Service DNS；资源名称、Kafka group/Topic、Secret 名称不变。

```bash
export CDC_NAMESPACE=rootdata-prod   # 替换为平台允许的实际 Namespace
```

PowerShell 对应 `$env:CDC_NAMESPACE = 'rootdata-prod'`。已有该 Namespace 时核对后复用；Kite 跳过 `01-namespace.yaml`，CLI 的 `base.yaml` 则应由平台审核 Namespace 对象，避免覆盖平台标签。Secret、RBAC、NetworkPolicy、工作负载角色等必须按目标 Namespace 配套配置。

**首次部署不需要执行本文的升级、旧版本备份或回滚步骤。**直接使用已提供的 Debezium 2.7.4 镜像，按《[通过 Kite 部署 AWS EKS CDC 组件](通过%20Kite%20部署%20AWS%20EKS%20CDC%20组件.md)》生成新清单并部署；不包含旧 `cdc` 包兼容流程。后续真正执行插件升级时，本节变量必须与已部署 Namespace 一致。

## 1. 变更边界与中断预期

- 默认使用已提供的新/旧 CDC 镜像，先验证只有 Debezium 产物改变；旧镜像实际 digest 保留。镜像不满足此边界时另开构建/供应链变更，不因 tag 看起来相似就直接滚动。
- 本文基于名为 `kafka-connect`、容器名为 `kafka-connect` 的 StatefulSet，副本数由现场读取。
- Worker 滚动会触发任务重分配/rebalance，Source/Sink可能短暂停顿，可能按既有语义重放；不承诺零中断或全链路 exactly-once。
- PDB 不能替代分段 rollout；默认 partition0 自动滚动会跳过业务人工门禁，必须先锁住 partition。
- 2.7仍接受 `schema_only`（弃用别名 `no_data`）；本次不修改快照配置，不引入 3.x 参数语义。
- 升级中会临时混合插件版本；只能短时间、预发验证后进行，不将混部当长期方案，不修改 Connector 配置以依赖新版本独有功能。

## 2. 前置检查与备份

1. 预发复现故障/回放压力，验证目标镜像、各插件目录和真实 Source/Sink。
2. 源库 binlog 保留时间覆盖升级和恢复窗口，故障 file/pos/GTID仍可读取。`SHOW BINARY LOGS` 核对旧位点所在文件未purge；如已purge，本升级不能找回数据，另案全量恢复。
3. 所有Worker基础版本、group/三个内部Topic、Source history、Registry `_schemas`/选举group与原配置一致。
4. 记录Connector/task状态、Source file/pos/GTID、Sink lag和小时落地样本。不只记录 Pod Ready。
5. 元数据库备份与独立CREDENTIAL_SECRET、Kafka内部状态保护措施按现有灾备方案执行；不要以清空Topic“备份重建”。

```bash
kubectl -n "$CDC_NAMESPACE" get statefulset kafka-connect -o wide
kubectl -n "$CDC_NAMESPACE" get pods -l app=kafka-connect -o wide
kubectl -n "$CDC_NAMESPACE" get statefulset kafka-connect \
  -o jsonpath='{.spec.template.spec.containers[0].image}{"\n"}'
for p in $(kubectl -n "$CDC_NAMESPACE" get pods -l app=kafka-connect -o name); do
  kubectl -n "$CDC_NAMESPACE" exec "$p" -- bash -ec '
    ls /usr/share/confluent-hub-components/debezium-connector-mysql |
      grep -E "debezium-connector-mysql|mysql-binlog"
    curl -fsS http://127.0.0.1:8083/connector-plugins
  '
done
```

Connector配置备份可能包含密码和安全字段，使用受限加密存储，不打印到工单/CI日志。可在受控维护终端 port-forward后导出：

```bash
# 先另开终端运行 kubectl -n "$CDC_NAMESPACE" port-forward service/kafka-connect 18083:8083
umask 077
export BACKUP_DIR="$(mktemp -d /secure/cdc-upgrade.XXXXXX)"
curl -fsS 'http://127.0.0.1:18083/connectors?expand=info&expand=status' \
  > "$BACKUP_DIR/connectors-before.json"
kubectl -n "$CDC_NAMESPACE" get statefulset kafka-connect -o yaml > "$BACKUP_DIR/worker-before.yaml"
```

没有 `/secure` 时先由平台准备受控目录；不将实际Connector配置/含密钥环境变量的资源写到仓库。

## 3. 采用已提供的新/旧镜像并固定 digest

**不需要重新构建升级目标**。默认对应关系如下，均位于 `590183969241.dkr.ecr.us-east-1.amazonaws.com`：

| 角色 | 仓库/tag | 采用条件 |
| --- | --- | --- |
| 升级目标 | `rootdata/cp-kafka-connect-cdc:7.7.0-dbz2.7.4` | MySQLConnector 2.7.4.Final，binlog 客户端 >=0.29.1；其余插件/CP 与现网一致 |
| 回滚候选 | `rootdata/cp-kafka-connect-cdc:7.7.0` | 必须证实包含现网旧 Debezium（2.5.4.Final）及相同 Converter/Sink/CP；tag 本身不是证据 |

先按《[Connect EKS 部署](Kafka%20Connect%20EKS%20生产部署.md)》第1.1节验收目标镜像，按总览第3.2节查询远端 digest；旧候选镜像也做插件/启动/架构验收。只有目标镜像不合格或需单独改建时才使用可选 Dockerfile，不能在升级窗口临时构建未知产物。**不要覆盖旧 tag，不要改用裸 cp-kafka-connect。**

在同一终端保留总览的 `ecr_digest_image` 函数和变量，再执行：

```bash
: "${CONNECT_IMAGE:?请先执行总览第3.2节并验收目标镜像}"
NEW_IMAGE="$CONNECT_IMAGE"
ROLLBACK_CANDIDATE_IMAGE=$(ecr_digest_image rootdata/cp-kafka-connect-cdc 7.7.0) || exit 1
CURRENT_IMAGE=$(kubectl -n "$CDC_NAMESPACE" get statefulset kafka-connect \
  -o jsonpath='{.spec.template.spec.containers[0].image}')
kubectl -n "$CDC_NAMESPACE" get pods -l app=kafka-connect \
  -o 'custom-columns=NAME:.metadata.name,IMAGE:.spec.containers[0].image,IMAGE_ID:.status.containerStatuses[0].imageID'
printf 'current=%s\nrollback-candidate=%s\n' "$CURRENT_IMAGE" "$ROLLBACK_CANDIDATE_IMAGE"

# 若现网本已固定 digest，沿用它；否则必须人工核对真实运行产物并填写审批的旧digest。
case "$CURRENT_IMAGE" in
  *@sha256:*) OLD_IMAGE="$CURRENT_IMAGE" ;;
  *)
    : "${APPROVED_OLD_IMAGE:?请核对运行中旧Pod的imageID/构建记录并填入可拉取的旧镜像digest}"
    OLD_IMAGE="$APPROVED_OLD_IMAGE"
    ;;
esac
[[ "$OLD_IMAGE" =~ @sha256:[0-9a-f]{64}$ ]] || { echo '旧镜像未固定有效digest，停止'; exit 1; }
[[ "$NEW_IMAGE" =~ @sha256:[0-9a-f]{64}$ ]] || { echo '新镜像未固定有效digest，停止'; exit 1; }
N=$(kubectl -n "$CDC_NAMESPACE" get statefulset kafka-connect -o jsonpath='{.spec.replicas}')
[[ "$N" =~ ^[1-9][0-9]*$ ]] || exit 1
test "$NEW_IMAGE" != "$OLD_IMAGE"
export NEW_IMAGE OLD_IMAGE N ROLLBACK_CANDIDATE_IMAGE
# 保存旧image/副本数/原配置到受控变更记录。
printf 'workers=%s\nold=%s\nnew=%s\n' "$N" "$OLD_IMAGE" "$NEW_IMAGE"
```

若现网以 tag 部署，**不要把 ECR 中今天该 tag 指向的 digest 自动当成旧 Pod 实际运行的镜像**。只有运行产物、构建/插件验收与远端保留记录一致，才可将 `ROLLBACK_CANDIDATE_IMAGE` 填为 `APPROVED_OLD_IMAGE`；否则使用实际旧产物的归档 digest，并验证可拉取。多架构镜像的 index digest 与运行时 platform manifest imageID 可能不同，应按实际节点架构核对映射，不靠字符串表面相等判定。将 tag 解析为回滚 digest 不需要事先更新生产 StatefulSet，也不能为“规范旧镜像”先触发一次无门禁 rollout。

先等待所有现有 Worker 正常 Ready、无正在进行的扩缩容/节点维护，确认 S3/OSS、Registry 和 Kafka 没有同时变更。回滚源镜像的 GTID 缺陷可能仍在，回滚不保证故障自动消失。

## 4. 冻结自动操作与GitOps

- 冻结UI/API的新接入、加表、启停、配置写操作；禁止操作员同时发REST写请求。
- 暂停此应用的GitOps调谐，或通过平台发布系统以同样的partition分段执行；否则手动patch会被覆盖。
- 本文采用最明确的**停唯一manager**方法，暂停其全部后台操作，在维护期间人工监控位点/告警。旧EC2/Compose实例也必须确认停掉。
- 若必须保留manager查询/采集，则先设置 `SOURCE_STALL_RESTART_MAX=0` 并按Recreate重启生效，但它**只禁用停滞自动重启**，其它后台队列/初始化操作仍会写Connect；还需可靠地冻结其它写入者。不要把这个参数当成全局维护开关。

```bash
export MANAGER_REPLICAS="$(kubectl -n "$CDC_NAMESPACE" get deployment cdc-manager -o jsonpath='{.spec.replicas}')"
test "$MANAGER_REPLICAS" = 1
kubectl -n "$CDC_NAMESPACE" scale deployment/cdc-manager --replicas=0
# 必须观察旧Pod真正退出；失联实例需要fencing，不能只确认API记录消失。
kubectl -n "$CDC_NAMESPACE" get pods -l app=cdc-manager -w
# 确认完全退出后 Ctrl-C 离开观察。
```

不要删除/停止Source来“准备升级”，不要重建业务Topic或清offset。

## 5. 先锁定滚动，再更新镜像

**顺序不可倒置**：先 `partition=N`（没有 ordinal满足 >=N），再设镜像。使用 `OnDelete`、Operator等其它控制方式的现场环境需改为对应流程，不能照搬此命令。

```bash
kubectl -n "$CDC_NAMESPACE" patch statefulset kafka-connect --type=merge \
  -p "{\"spec\":{\"updateStrategy\":{\"type\":\"RollingUpdate\",\"rollingUpdate\":{\"partition\":$N}}}}"
kubectl -n "$CDC_NAMESPACE" set image statefulset/kafka-connect kafka-connect="$NEW_IMAGE"
kubectl -n "$CDC_NAMESPACE" get statefulset kafka-connect \
  -o jsonpath='{.spec.updateStrategy.rollingUpdate.partition}{"\n"}{.spec.template.spec.containers[0].image}{"\n"}'
```

预期旧Pod暂时仍运行旧镜像。此时若主动/非主动删除旧Pod，StatefulSet会按partition规则选择版本；不能在维护中同时进行节点排空。不要用一次 `rollout restart` 代替受控插件升级。

## 6. 逐ordinal放行

默认2副本时，先按实际 `N=2` 锁定 `partition=2`，再依次放行 **1 → 0**。若现场副本数不同，始终按实际 `N-1 → … → 0` 操作，不硬编码副本数。一次只降partition一级。下面是**一个步骤的模板**，先设置要升级的ordinal，完成所有检查/人工批准后再手动进入下一个，不自动一口气循环到0。

```bash
# 第一次 i=N-1；后续手动设置 i=N-2 ... 0。
export i=$((N-1))
export POD="kafka-connect-$i"
export BEFORE_UID="$(kubectl -n "$CDC_NAMESPACE" get pod "$POD" -o jsonpath='{.metadata.uid}')"
kubectl -n "$CDC_NAMESPACE" patch statefulset kafka-connect --type=merge \
  -p "{\"spec\":{\"updateStrategy\":{\"rollingUpdate\":{\"partition\":$i}}}}"

# 等待Pod确实被替换，不能只wait旧Pod的Ready条件。
updated=0
for attempt in $(seq 1 120); do
  uid=$(kubectl -n "$CDC_NAMESPACE" get pod "$POD" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)
  image=$(kubectl -n "$CDC_NAMESPACE" get pod "$POD" -o jsonpath='{.spec.containers[0].image}' 2>/dev/null || true)
  if [ -n "$uid" ] && [ "$uid" != "$BEFORE_UID" ] && [ "$image" = "$NEW_IMAGE" ]; then
    updated=1
    break
  fi
  sleep 10
done
test "$updated" = 1 || { echo 'Pod未完成目标替换，停止放行并排障'; exit 1; }
kubectl -n "$CDC_NAMESPACE" wait --for=condition=Ready "pod/$POD" --timeout=900s
kubectl -n "$CDC_NAMESPACE" get pod "$POD" \
  -o jsonpath='{.status.containerStatuses[0].imageID}{"\n"}'
kubectl -n "$CDC_NAMESPACE" exec "$POD" -- bash -ec '
  ls /usr/share/confluent-hub-components/debezium-connector-mysql |
    grep -E "debezium-connector-mysql|mysql-binlog"
  curl -fsS http://127.0.0.1:8083/connector-plugins
'
kubectl -n "$CDC_NAMESPACE" logs "$POD" --tail=300
```

每步**人工门禁**：

1. 运行时imageID对应目标digest，逐Pod确认JAR和插件版本。
2. REST广播与全部Worker互通，rebalance趋稳，所有原RUNNING Connector/task恢复正常。
3. 查看故障Source当前被分配到哪个Worker；如果尚在旧Worker，不宣布GTID故障修复完成。待任务迁到新版Worker后按下节条件验收。
4. 未受原故障影响的Source真实file/pos/GTID推进、Sink lag不持续异常扩大、Registry注册与对象写入正常。原先FAILED且尚分配在旧Worker的Source，保留其已知故障例外，不反复重启、不宣称恢复；待它迁到新版Worker后，必须完成第7节恢复和位点推进验收，整体完成前不允许保留此例外。
5. 无OOM、持续GC/CPU throttling、重复反序列化故障或新异常。
6. 至少观察项目既定窗口（建议覆盖原offset采集/提交节拍及实际对象落地周期，以流量/恢复SLO为准），才放行下一ordinal。

若有失败，**保持当前partition，不继续降到下一位**。`rollout status`/Pod Ready无法替代上述门禁。

## 7. 原FAILED Source的恢复

Worker升级后失败task不一定自行恢复。确认该task将运行的Worker已安装目标插件后，才人工执行针对失败task的重启：

```bash
export CONNECTOR='YOUR_EXISTING_FAILED_SOURCE_NAME'
curl -fsS "http://127.0.0.1:18083/connectors/$CONNECTOR/status"
curl -fsS -X POST \
  "http://127.0.0.1:18083/connectors/$CONNECTOR/restart?includeTasks=true&onlyFailed=true"
# 持续查状态、源位点、日志和落地样本；HTTP成功不代表已追上。
```

这是对**既有Connector失败任务**的恢复，不是删除重建。不DELETE、不清`connect-offsets`、不跳GTID、不用新名字重新注册Source，不把snapshot.mode改成initial来掩盖故障。

## 8. 完成与恢复控制面

所有ordinal完成且业务门禁通过：

```bash
kubectl -n "$CDC_NAMESPACE" rollout status statefulset/kafka-connect --timeout=1200s
kubectl -n "$CDC_NAMESPACE" get statefulset kafka-connect \
  -o jsonpath='{.status.currentRevision}{"\n"}{.status.updateRevision}{"\n"}{.spec.updateStrategy.rollingUpdate.partition}{"\n"}'
# 预期revision一致，partition=0；再逐Pod确认运行imageID/插件。
kubectl -n "$CDC_NAMESPACE" scale deployment/cdc-manager --replicas="$MANAGER_REPLICAS"
kubectl -n "$CDC_NAMESPACE" rollout status deployment/cdc-manager --timeout=900s
```

按变更方案恢复原自愈参数（若修改过）、接入写入口和GitOps；GitOps最终配置应记录新digest/partition0/manager1，防止下一次同步回退。观察一个完整分区落地/调度周期，保存前后位点、版本、lag、Schema与样本验收记录。

## 9. 回退与StatefulSet卡住的处理

触发条件：新插件严重兼容问题、新版task持续失败/数据不正确、资源异常且不能在窗口内排除。先冻结写操作/manager，记录已经更新的Pod集合和业务位点，保持旧镜像可拉取。

- **回退不是清offset**，不改group/Topic/history/Connector名。
- 已更新Worker可能写了状态/历史信息；先用预发结果判断旧插件能否续读，不把镜像回退视为自动数据回退。
- 旧2.5.4包含原GTID故障；回退后该故障可能回来，回退仅撤销新兼容问题，不是解决大事务故障的方案。

StatefulSet的失败滚动可能卡在一个未Ready Pod；单纯恢复模板镜像不一定自动替换该坏Pod。按Kubernetes StatefulSet的强制回退处理原则，**先恢复旧镜像模板，再只删除已确认卡住的坏Pod**，等待旧镜像恢复，不能直接批量删除全部Worker：

```bash
# 再锁住partition并恢复镜像；保持manager停止，确认GitOps不覆盖。
kubectl -n "$CDC_NAMESPACE" patch statefulset kafka-connect --type=merge \
  -p "{\"spec\":{\"updateStrategy\":{\"rollingUpdate\":{\"partition\":$N}}}}"
kubectl -n "$CDC_NAMESPACE" set image statefulset/kafka-connect kafka-connect="$OLD_IMAGE"
# 仅当确有失败Pod阻塞、且模板已恢复时；填现场确认的具体坏Pod。
# kubectl -n "$CDC_NAMESPACE" delete pod kafka-connect-1
# 不force、不批量、不绕过失联节点fencing。
```

其余已升级Pod的受控回退也采用partition逐ordinal放行、等待真实旧imageID与业务门禁；如partition规则导致坏Pod重建版本与预期不一致，先检查当前revision/模板/ordinal，不继续盲删。回退完成且状态确认后才恢复唯一manager和写操作。

## 10. 官方参考与原故障说明

- [原项目升级指导与故障验证](Kafka%20Connect%20Debezium%202.5%20至%202.7%20升级指导.md)
- [DBZ-7757](https://issues.redhat.com/browse/DBZ-7757)
- [Debezium 2.7 MySQL](https://debezium.io/documentation/reference/2.7/connectors/mysql.html)
- [StatefulSet 分区更新/强制回退](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/)
- [PDB的作用与限制](https://kubernetes.io/docs/tasks/run-application/configure-pdb/)
