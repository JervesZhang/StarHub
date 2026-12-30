# 通过 Kite 部署 AWS EKS CDC 组件

> **部署对象**　本文针对原 cdc-manager 系列及其配套资源。部署 StarHub 时请分别核对 star-hub-manager / star-hub-front 镜像、区域时区、服务名、DAG 配置桶与执行身份，见[组件权限](./组件对接与账号权限配置指导.md)。共享 Kafka 组件可按对应章节复用。

适用场景：**EKS 已准备好，已通过 Kite 管理目标集群，镜像已提供**。本文按**首次部署**操作，只部署 Kafka Connect、Confluent Schema Registry、cdc-manager 和 cdc-manager-front；不安装 EKS/Kite/Kafka Broker/MySQL，不调整集群级安全策略。

> 本文的 Kite 指 [kite-org/kite](https://github.com/kite-org/kite)，界面/行为按官方 **v0.16.0** 源码核对（核对日期：2026-11-04），不代表你的已安装版本，也不要求为了本文升级 Kite。如果你使用的是另一款同名工具，或实际版本入口不同，应以平台核验结果为准，不照搬未确认的按钮。

## Namespace 配置

目标 Namespace 默认是 **`rootdata-prod`**，由 `render.py` 的 `--namespace` 参数或 `CDC_NAMESPACE` 环境变量配置，优先级为 **命令行参数 > 环境变量 > 默认值**。渲染会同步修改资源命名空间和组件间 Service DNS；资源名称、Kafka group/Topic、Secret 名称不变。

```bash
export CDC_NAMESPACE=rootdata-prod   # 替换为平台允许的实际 Namespace
export CONNECT_SERVICE_ACCOUNT=xxx  # 本次复用运维提供的账号，替换为真实名称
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

## 1. 先确定边界与操作权限

### 1.1 本次部署对象

| 对象 | 形式 | 初始副本 | 关键约束 |
| --- | --- | --- | --- |
| Kafka Connect | StatefulSet + Headless/ClusterIP Service | 2 | 每 Worker 广播自己的 DNS；不装 PVC，首次部署确认 group 和内部 Topic 配置 |
| Schema Registry | StatefulSet + Headless/ClusterIP Service | 2 | 使用已准备的 Kafka；首次部署确认 `_schemas` 和选举 group |
| cdc-manager | Deployment / Recreate | **1 Pod × 1 Python 进程** | 无全局 fencing，不能通过 Kite Scale 增加副本或启动多进程 |
| cdc-manager-front | Deployment + ClusterIP Service | 2 | Nginx 根路径静态页面，`/api/` 代理 manager Service；AZ 软约束，无前端 Secret |
| 内部 Topic 初始化 | 一次性 Job | 1 次 | 预建四个 Topic，不自动修正已有配置，不启动 Broker |

**先通过上线门禁：**参见《[AWS EKS CDC 部署总览](AWS%20EKS%20CDC%20部署总览.md)》第2节。当前 manager 的直接 Kafka 客户端没有完整 SASL/SSL/IAM 配置传入，API/模板/队列仍为 OSS 分支；GUI 管理和镜像构建不会补齐这些代码能力。若目标 Kafka 只有 TLS/SCRAM/IAM，先完成 manager 适配，不能为上线降低生产认证。Connect/Registry 可以先独立验收，但不要放行不兼容的完整控制面。

本次没有旧 CDC 工作负载需要停机或迁移，跳过总览及组件文档中的迁移/升级步骤；仍需完成首次安装的配置、Secret、内部 Topic 和业务验收。

### 1.2 Kite 与 Kubernetes 是两层权限

- 先核对 Kite 当前选中的**集群名称**，每次提交前再核对；不要只看浏览器标签。
- Namespace `rootdata-prod` 可由平台提前创建。创建 Namespace 是集群范围权限，不需要为了应用部署给 CDC 用户永久 cluster-admin。
- Kite 用户需要 `rootdata-prod` 范围内所需资源的查看、创建、更新权限；平台提供的集群连接身份也必须具备对应 Kubernetes 权限。
- 初次部署所需对象：ServiceAccount、ConfigMap、Service、StatefulSet、Deployment、Job、PodDisruptionBudget；检查 Events/Logs 另需相应读取权限，Pod Terminal 另需 exec 权限。
- Secret 由平台同步/受控终端创建；不因本文而向普通应用用户开放所有 Secret 的读取/历史导出权限。
- 若已有 Argo CD/Flux/Operator 管理这些对象，先约定唯一调谐来源：把变更纳入正式 GitOps，或按审批暂停此应用的调谐。不能让 Kite 与 GitOps 相互覆盖；Connector 配置仍只允许一个控制方写入。

### 1.3 内置 kubectl 终端不是默认前置条件

以下源码核对仅适用于审阅的 v0.16.0：Kite 内置 kubectl 终端需管理员角色及平台启用，并通过**集群内临时 Agent Pod**执行；实现会确保一个带 `cluster-admin` 绑定的专用 ServiceAccount，关闭会话只清理 Agent Pod，不自动删除该授权。

因此本指导默认采用：**受控本地/堡垒机准备非敏感 YAML + Kite GUI 部署和观察**。不要求启用该高权限终端，不教普通 CDC 用户绕过角色限制。若平台已经批准使用它，先核对权限/Agent 镜像拉取/临时 Pod 与长期授权治理；在集群 Agent 的终端中先设置 `CDC_NAMESPACE` 为目标名称，执行命令必须显式指定 `-n "$CDC_NAMESPACE"`。本机环境变量不会自动传入 Agent。

Pod 详情的 **Terminal/终端** 是进入应用容器，与内置 **kubectl 终端**不同。不要在应用容器里执行假定已安装的 kubectl、AWS CLI 或 Python 构建命令。

## 2. Kite 的 YAML 操作规则（先读）

在具备权限的资源列表/全局操作处打开 **Create Resource / 创建资源**；审阅版本的弹窗包含 **Template、Namespace、YAML Configuration、Apply**。入口布局可能随版本/语言/侧栏配置变化，本文以弹窗和资源类型为定位点，不假设固定右上角按钮或支持文件上传。

导入方式：选择空模板，将**本阶段一个文件的完整内容**粘贴到 YAML 编辑器，核对集群/Namespace 后 Apply。文件可含 `---` 分隔的多个资源。

必须理解：

1. **Namespace 选择会覆盖命名空间级资源 YAML 中的 namespace。** 所有本套应用资源必须归于 `rootdata-prod`；Namespace 对象单独提交，避免与未创建的命名空间混在一次操作中。
2. **Apply 不等于 kubectl apply/server-side apply。** 审阅实现会逐对象创建，或读取已有对象后执行 Update；不要假定三方合并/字段冲突保护。重贴旧清单可能覆盖已调整的镜像、partition、副本、ConfigMap、SA 注解等。
3. **批量 Apply 不是事务。** 后一个对象失败时前面的可能已创建，界面报错后先检查已有对象，不删除整个 Namespace“重试”。
4. **Applied successfully 不是部署完成。** 它只表示对象提交成功；仍需观察工作负载、Events、日志和数据进度。
5. **必须有 `metadata.name`。** 审阅的 Apply API 不接受仅有 `generateName` 的 Job，因此不能原样粘贴 `docs/eks/kafka-topics-job.yaml`；使用下文整理后的带唯一 name 版本。
6. **默认不通过这个 Apply 入口提交真实 Secret。** 审阅实现把当前和上一版资源 YAML 写入 ResourceHistory，该路径未做 Secret 内容脱敏。`stringData` 明文和 `data` base64 都可能成为额外历史副本，base64 不是加密。其它 Secret 编辑入口也不能未经平台审计就假定安全。详情和历史导出、浏览器剪贴板/录屏也应纳入敏感数据管理。若必须通过 Kite 可视化创建，先经平台批准，按 [Kite Secret 创建指导](通过%20Kite%20创建%20cdc-manager%20Secret.md) 的门禁与独立 Resource 模板操作，不将真实 Secret 合入非敏感部署包。

上述实现定位见第13节官方源码。不同版本若已有修复/不同语义，由平台复核后再调整操作方式；不要将版本差异当成跳过安全门禁的理由。

## 3. 准备可粘贴的非敏感清单（受控终端）

### 3.1 镜像及依赖

已提供的 ECR：`590183969241.dkr.ecr.us-east-1.amazonaws.com`。

| 变量 | 镜像来源/取值 |
| --- | --- |
| `CONNECT_IMAGE` | ECR 完整地址 + `rootdata/cp-kafka-connect-cdc:7.7.0-dbz2.7.4`，也可固定远端 digest |
| `SCHEMA_REGISTRY_IMAGE` | ECR 完整地址 + `rootdata/cp-schema-registry:7.7.0`，也可固定远端 digest |
| `KAFKA_ADMIN_IMAGE` | ECR 完整地址 + `rootdata/cp-kafka:7.7.0`，也可固定远端 digest，仅用于 CLI Job |
| `CDC_MANAGER_IMAGE` | 另行构建/提供的已审批应用镜像 tag 或 digest；截图未提供 |
| `CDC_MANAGER_FRONT_IMAGE` | 已审批的根路径 `/` 前端镜像 tag 或 digest；静态目录 `/usr/share/nginx/html`，详见前端部署文档 |
| `KAFKA_BOOTSTRAP` | 实际 Kafka listener 地址；不是 ECR 地址，也不是假定的 localhost |

可以直接设置以上已提供镜像的完整 ECR tag 地址，无需先转换为 digest；生产建议使用不可变版本 tag 或固定 digest。需要固定 digest 时，在同一 Linux/Bash 终端执行总览第3.2节的远端 ECR 查询；按 [manager 部署文档](cdc-manager%20EKS%20生产部署.md)发布/指定应用镜像。无需重复构建已提供的开源镜像。ECR 位于 `us-east-1`，**实际 EKS Region 仍以平台配置为准**。节点角色/网络拉取权限、镜像架构与固定插件内容按总览第3.3节和组件文档验收，Docker 本机镜像 ID 不能作为 registry digest。

### 3.2 生成七阶段部署包（九个 YAML 文件）

本次模板已更新无认证配置、tolerations，并将 manager ConfigMap 从工作负载清单中独立拆出。之前生成的目录不会自动更新；请按下面流程生成新的渲染目录和新的 Kite 包，不继续导入旧输出。

工具：[render.py](eks/render.py)、[prepare-kite.py](eks/prepare-kite.py)。两者只需要 Python 3 标准库（`prepare-kite.py` 同目录引用 `render.py`）；不需要在 Kite 或应用 Pod 内安装。两者不调用 AWS/Kubernetes API，也不读取 Secret。

从仓库根目录，在已导出上述镜像变量的同一终端执行：

```bash
set -euo pipefail
: "${CDC_NAMESPACE:?请先配置目标Namespace}"
: "${CONNECT_IMAGE:?请先设置已提供镜像的完整tag或digest地址}"
: "${SCHEMA_REGISTRY_IMAGE:?请先设置已提供镜像的完整tag或digest地址}"
: "${KAFKA_ADMIN_IMAGE:?请先设置已提供镜像的完整tag或digest地址}"
: "${CDC_MANAGER_IMAGE:?请先提供manager审批镜像tag或digest}"
: "${CDC_MANAGER_FRONT_IMAGE:?请先提供已审批的根路径前端镜像tag或digest}"
export KAFKA_BOOTSTRAP='broker1:9092,broker2:9092,broker3:9092' # 替换为实际获批listener
export RENDER_DIR="$(mktemp -d /tmp/cdc-render.XXXXXX)"
export KITE_DIR="$(mktemp -d /tmp/cdc-kite.XXXXXX)"
export TOPIC_JOB_NAME="cdc-internal-topics-$(date -u +%Y%m%d%H%M%S)"
python3 docs/eks/render.py "$RENDER_DIR" --namespace "$CDC_NAMESPACE"
python3 docs/eks/prepare-kite.py "$RENDER_DIR" "$KITE_DIR" --job-name "$TOPIC_JOB_NAME" --namespace "$CDC_NAMESPACE" --reuse-connect-service-account
printf 'Kite package=%s\nJob=%s\n' "$KITE_DIR" "$TOPIC_JOB_NAME"
```

Windows 运维人员可直接按第3.3节 PowerShell 操作，也可在 WSL/CI 执行等价流程；没有 Python/AWS CLI 的 Kite GUI 不承担这个准备步骤。**本机 `$KITE_DIR` 文件不会自动出现在 Kite 的 Agent/Pod Terminal 内**；准备完成后在自己的编辑器打开文件并按阶段粘贴。

| 文件 | 对象数 | 用途/导入时机 |
| --- | --- | --- |
| `01-namespace.yaml` | 1 | Namespace；平台已创建时先核对，非必要不覆盖现有 Namespace 标签 |
| `02-base.yaml` | 7（不复用时8） | 本次排除已有 Connect ServiceAccount；保留其它四个 ServiceAccount + `kafka-common` + 两个 Kafka 客户端文件 ConfigMap |
| `02-cdc-manager-config.yaml` | 1 | 独立 manager ConfigMap；在 06 之前导入，已由运维管理并验收时跳过 |
| `02-cdc-manager-front-config.yaml` | 1 | 独立 Nginx ConfigMap；在 07 之前导入，核对 manager Service DNS |
| **平台 Secret 准备** | 不含在包内 | 仅 manager 及实际需要的存储凭据；无 Kafka 认证 Secret |
| `03-kafka-topics-job.yaml` | 1 | 使用明确的唯一 Job name 预建/展示内部 Topic |
| `04-schema-registry.yaml` | 5 | Registry ConfigMap、两种 Service、StatefulSet、PDB |
| `05-kafka-connect.yaml` | 5 | Connect ConfigMap、两种 Service、StatefulSet、PDB |
| `06-cdc-manager.yaml` | 2 | 仅 manager Service、单副本 Deployment；引用已有 ConfigMap 和 Secret |
| `07-cdc-manager-front.yaml` | 3 | 前端 Service、两副本 Deployment、PDB；manager 验收后导入 |

共九个文件、26 个资源（本次复用已有 Connect ServiceAccount；不复用时27个。已有 Namespace 时跳过 01；已有运维管理并验收的 manager/前端 ConfigMap 时跳过对应独立文件）。第二阶段有三个 YAML 文件，按上表顺序单独导入，不一次全包 Apply。脚本拆分 Namespace、改 Job name、按顺序复制清单；`--reuse-connect-service-account` 仅排除已存在的 Connect ServiceAccount 文档，保留 Pod 引用和其它资源，不改变镜像/认证/业务语义；拒绝未渲染占位符、Secret 文档、无效 Job 名和非空输出目录。不要把真正凭据塞入 ConfigMap/容器 env 明文，再称它为非敏感包。

### 3.3 Windows PowerShell 生成部署包

以下块作为整体执行，任一步失败即停止；使用项目已有 Python 的完整路径，避免 WindowsApps 执行别名。镜像支持明确版本 tag 或 digest（生产建议固定 digest/不可变版本 tag），不强制 digest。把 manager/前端镜像占位符、Kafka 地址换成真实值再执行；不在此处填写 Secret。

```powershell
& {
    Set-StrictMode -Version Latest
    $ErrorActionPreference = 'Stop'
    $Python = 'D:\program\databricks-cdc\cdc-manager\.venv\Scripts\python.exe'
    if (-not (Test-Path -LiteralPath $Python -PathType Leaf)) {
        throw '请将 $Python 改为本机实际 Python 3 解释器的完整路径'
    }
    & $Python --version
    if ($LASTEXITCODE -ne 0) { throw "Python 启动失败：$LASTEXITCODE" }

    $env:CDC_NAMESPACE = 'rootdata-prod' # 唯一 Namespace 配置入口
    $env:CONNECT_SERVICE_ACCOUNT = 'xxx' # 本次复用运维已创建并绑定 S3 权限的账号，改为真实名称
    $env:CONNECT_IMAGE = '590183969241.dkr.ecr.us-east-1.amazonaws.com/rootdata/cp-kafka-connect-cdc:7.7.0-dbz2.7.4'
    $env:SCHEMA_REGISTRY_IMAGE = '590183969241.dkr.ecr.us-east-1.amazonaws.com/rootdata/cp-schema-registry:7.7.0'
    $env:KAFKA_ADMIN_IMAGE = '590183969241.dkr.ecr.us-east-1.amazonaws.com/rootdata/cp-kafka:7.7.0'
    $env:CDC_MANAGER_IMAGE = '<实际manager镜像仓库地址>:<实际版本tag>'
    $env:CDC_MANAGER_FRONT_IMAGE = '<实际前端镜像仓库地址>:<实际根路径版本tag>'
    $env:KAFKA_BOOTSTRAP = '<实际获批Kafka PLAINTEXT listener地址列表>'

    foreach ($name in @('CDC_NAMESPACE', 'CONNECT_SERVICE_ACCOUNT', 'CONNECT_IMAGE', 'SCHEMA_REGISTRY_IMAGE',
                        'KAFKA_ADMIN_IMAGE', 'CDC_MANAGER_IMAGE', 'CDC_MANAGER_FRONT_IMAGE', 'KAFKA_BOOTSTRAP')) {
        $value = [Environment]::GetEnvironmentVariable($name, 'Process')
        if ([string]::IsNullOrWhiteSpace($value) -or $value.Contains('<') -or $value.Contains('>')) {
            throw "${name}: 请填写真实环境变量值"
        }
    }
    $env:RENDER_DIR = Join-Path ([IO.Path]::GetTempPath()) ('cdc-render-' + [guid]::NewGuid().ToString('N'))
    $env:KITE_DIR = Join-Path ([IO.Path]::GetTempPath()) ('cdc-kite-' + [guid]::NewGuid().ToString('N'))
    New-Item -ItemType Directory -Path $env:RENDER_DIR | Out-Null
    New-Item -ItemType Directory -Path $env:KITE_DIR | Out-Null
    $env:TOPIC_JOB_NAME = 'cdc-internal-topics-' + [DateTime]::UtcNow.ToString('yyyyMMddHHmmss')

    & $Python 'D:\program\databricks-cdc\docs\eks\render.py' $env:RENDER_DIR --namespace $env:CDC_NAMESPACE
    if ($LASTEXITCODE -ne 0) { throw "render.py 执行失败：$LASTEXITCODE" }
    & $Python 'D:\program\databricks-cdc\docs\eks\prepare-kite.py' $env:RENDER_DIR $env:KITE_DIR --job-name $env:TOPIC_JOB_NAME --namespace $env:CDC_NAMESPACE --reuse-connect-service-account
    if ($LASTEXITCODE -ne 0) { throw "prepare-kite.py 执行失败：$LASTEXITCODE" }
    Write-Host "Namespace=$env:CDC_NAMESPACE"
    Write-Host "Kite package=$env:KITE_DIR"
    Write-Host "Job=$env:TOPIC_JOB_NAME"
    Get-ChildItem -LiteralPath $env:KITE_DIR
}
```

目标 Namespace 已存在时不 Apply 01 文件；在 Kite 下拉框选择与 `$env:CDC_NAMESPACE` 相同的名称。变更 Namespace 后必须生成新包；`prepare-kite.py --namespace` 是一致性断言，不会单独更改输入包的 Namespace。Pod Terminal 的命令使用 Pod 已有的 `POD_NAMESPACE`；本机 kubectl 则用 `$env:CDC_NAMESPACE`（Bash 用 `$CDC_NAMESPACE`）。

**本次已有运维提供的 Connect ServiceAccount：**先将代码块中的 `CONNECT_SERVICE_ACCOUNT` 改为真实名称，再使用 `--reuse-connect-service-account` 生成包。脚本从已渲染输入核对 Pod 引用与基础 ServiceAccount 一致，只从 `02-base.yaml` 排除该 SA，不查询集群，也不替你验证 S3 IAM 绑定；已有 Namespace 同样跳过 01。**不要因为复用一个 SA 就跳过整份 02-base。** 若未来改成创建新 SA，去掉复用参数并由平台完成角色绑定后再部署。详细可视化步骤见《[通过 Kite 配置 Kafka Connect S3 ServiceAccount](通过%20Kite%20配置%20Kafka%20Connect%20S3%20ServiceAccount.md)》。

### 3.4 导入前审核

各服务非敏感配置采用 ConfigMap，凭据采用 Secret。manager 的完整非敏感 Resource 模板与可视化操作见《[通过 Kite 配置 CDC 服务 ConfigMap](通过%20Kite%20配置%20CDC%20服务%20ConfigMap.md)》；配置在 `02-cdc-manager-config.yaml` 独立管理，`06-cdc-manager.yaml` 只引用它，不再包含或覆盖 ConfigMap。

- `02-base.yaml`：首次部署确认并审批 group、三个内部 Topic 名及 Kafka 地址，再采用相应配置。
- `04/05`：已审批镜像 tag/digest、实际架构/节点池、资源、反亲和/AZ 约束、`PLAINTEXT` 协议、客户端 ConfigMap 和必要凭据引用正确；不能为了 Pending 删除安全/调度约束。
- `02-cdc-manager-config.yaml`：OSS/StarRocks endpoint/bucket/region/workspace/功能开关按实际业务填写；保持正确时区。已由运维配置并验收时不要用默认模板覆盖。
- `06`：确认 ConfigMap/Secret 引用、DB schema/模板初始化、独立密钥和 manager 兼容性门禁；不再在工作负载文件里填写应用配置。
- ServiceAccount 的 IRSA 注解/Pod Identity association 由平台按实际 Sink SDK 支持设置；基础清单没有替你完成工作负载身份。平台已配置的 SA 不能被过期无注解 YAML 全量覆盖。
- 如果混合 amd64/arm64 节点，所有四类应用和 Topic Job 都按实际镜像添加匹配的架构调度约束。
- 入口为 ClusterIP；按平台真正生效的 NetworkPolicy/安全组/RBAC 限制访问，不在 Kite 一键改成公网 LoadBalancer。

有受控 EKS kubectl 上下文时，平台可在 Namespace/Secret/准入依赖齐备后对后续文件执行 server-side dry-run。**Kite 的 Apply 是真实提交，没有 dry-run 保证**；无 CLI 时交由平台验证，不把正式集群当语法测试环境。

## 4. 第一步：Namespace 和共享配置

1. 在 Kite 确认目标 EKS 集群。在 Namespace 资源列表检查 `rootdata-prod` 是否存在。
2. 不存在时由平台创建，或将 `01-namespace.yaml` 单独粘贴至 Create Resource → Apply；这是集群范围对象。存在时只核对，不覆盖平台标签/配额治理。
3. 切换 Namespace 筛选到 **`rootdata-prod`**，在创建弹窗也明确选 `rootdata-prod`。
4. 粘贴 `02-base.yaml` → 核对八个对象（五个 SA、三个 ConfigMap）→ Apply。
5. 单独粘贴审核后的 `02-cdc-manager-config.yaml` → 核对唯一对象 `cdc-manager-config` → Apply。若该 ConfigMap 已由运维提前创建并验收，跳过本步。
6. 单独粘贴审核后的 `02-cdc-manager-front-config.yaml` → 核对唯一对象 `cdc-manager-front-config`，确认代理目标为 manager Service → Apply；已由运维管理并验收时跳过。
7. 分别在 ServiceAccounts/ConfigMaps 列表检查运维提供的 Connect 账号（本次 `xxx`，以真实名称为准）及其它四个账号，以及 `kafka-common`、`connect-kafka-client-files`、`kafka-admin-client`。平台给 Connect SA 加的运行时角色仍应保留；缺失则停止让平台补齐。

平台可先创建/审核这些基础资源，再交 CDC 用户后续阶段权限。不要把应用工作负载改为使用 Kite 自己的 ServiceAccount。

## 5. 第二步：准备应用/存储 Secret（平台同步优先）

**Kafka 无认证，跳过 Kafka 认证 Secret 的创建。** `02-base.yaml` 已提供 Job/history 所需的两个客户端 ConfigMap。仍要为 manager 和实际存储凭据完成下列准备：

| Secret 名 | 使用者 | 必要内容/说明 |
| --- | --- | --- |
| `cdc-manager-secrets` | manager envFrom，必需 | `MYSQL_DSN`、`AUTH_SECRET`、`CREDENTIAL_SECRET`、正式 bootstrap 账号/密码；使用 StarRocks 时提供 `STARROCKS_USER/PASSWORD`，使用 Dataphin 时提供 `DATAPHIN_ACCESS_KEY_ID`、`DATAPHIN_ACCESS_KEY_SECRET` |
| `connect-storage-credentials` | Connect envFrom，可选 | 实际 OSS/S3 静态凭据链需要时提供；使用已验证工作负载角色时不创建长期 AK Secret |

优先沿用现有 External Secrets/Secrets Store 等平台方案，生成同名 Kubernetes Secret；不要另装一套控制器。仅挂 CSI 文件但不生成 envFrom 需要的 Secret 时，须由平台改清单并验收。

没有同步服务时，可由受控终端按 [manager Secret](cdc-manager%20EKS%20生产部署.md) 和 [Connect 存储凭据](Kafka%20Connect%20EKS%20生产部署.md) 的命令创建。**需要 Kite 可视化创建或 Resource 导入时，使用《[通过 Kite 创建 cdc-manager Secret](通过%20Kite%20创建%20cdc-manager%20Secret.md)》**：先获得平台对 Secret 历史保存与权限的批准，在 Create Resource 中选择目标 Namespace，粘贴独立模板、填入真实值后 Apply；在导入 `06-cdc-manager.yaml` 前完成。未获批准不将真实 Secret 粘贴到 Kite。无论方式如何，都不将真实凭据、解码内容或中间 Secret YAML 放入 Git/共享日志；Kite 日常只核对名称、Namespace 和同步状态，内容正确性由平台受控验收。

首次部署生成独立、高强度 `AUTH_SECRET`、`CREDENTIAL_SECRET` 和初始管理员密码，受控保存；无旧 `cdc` 包密钥导入步骤。

**分阶段停止门禁：**Job/Registry/Connect 启动前，核对 Kafka `PLAINTEXT` listener、所需 ConfigMap 和网络；manager 启动前，必须完成 `cdc-manager-secrets`、元数据库和网络验收。存储 Secret 可选不代表真实 Sink 的存储凭据已可用。

## 6. 第三步：内部 Topic Job

1. 在 Jobs 列表 / Create Resource 中选择 `rootdata-prod`，粘贴 **`03-kafka-topics-job.yaml`**。
2. 核对 `metadata.name` 等于本次记录的 `$TOPIC_JOB_NAME`，镜像为已审批的 `rootdata/cp-kafka` tag/digest；Apply。
3. 在 Jobs 列表找到该名称，查看 Overview/关联 Pod、Events、Logs。正常应在600秒期限内完成；最终核对 **Complete=True、成功 Pod 数1**，失败时停止后续上线。
4. 日志应展示四个 Topic 的分区/副本/配置；已有 Topic 的配置要人工确认。

| Topic | 分区 | 生产副本/配置 |
| --- | --- | --- |
| 当前 `CONNECT_CONFIG_TOPIC`（示例 `connect-configs`） | 1 | RF3、compact、minISR2 |
| 当前 `CONNECT_OFFSETS_TOPIC`（示例 `connect-offsets`） | 25 | RF3、compact、minISR2 |
| 当前 `CONNECT_STATUS_TOPIC`（示例 `connect-status`） | 5 | RF3、compact、minISR2 |
| `_schemas` | 1 | RF3、compact、minISR2 |

Job 不创建全部业务/history Topic，不让 manager 跳过预建业务 Topic 流程；Kafka 少于3 Broker 不能用 RF1 蒙混生产验收。`--if-not-exists` 不会自动调和已有分区/副本/保留策略，Complete 也不是配置正确的证明。

**再次运行：**重新准备一个新 `--job-name` 到新/空输出目录，只导入新包中的 `03`；保留审批和日志。重复 Apply 同名已完成 Job **不会重跑**，修改同名 Job 的 Pod 模板可能报 immutable。不要删除 `_schemas` 或 offset/history Topic 来修复 Job；Job TTL为一天，日志/验收证据需及时纳入正式记录。

## 7. 第四步：Schema Registry

**启动保护：**`04-schema-registry.yaml` 的 StatefulSet 已设置 `spec.template.spec.enableServiceLinks: false`，避免 Service 自动注入的 `SCHEMA_REGISTRY_PORT` 让 Confluent 启动脚本退出。旧包不会自动更新。现有失败 Pod 的可视化修复见《[Registry 部署指导第6.1节](Confluent%20Schema%20Registry%20EKS%20生产部署.md#61-kite启动停在-port-is-deprecated)》：只编辑现有 StatefulSet Pod 模板，不通过全量导入覆盖已维护的 ConfigMap。

1. 在 `rootdata-prod` Create Resource 粘贴 `04-schema-registry.yaml`，核对五个对象后 Apply。
2. 在 Services 检查 `schema-registry`（8081）和 `schema-registry-headless`；在 StatefulSets 打开 `schema-registry`。
3. 观察两个 Pod：`schema-registry-0`、`schema-registry-1`；实际容器 Ready、重启次数稳定、Events 无拉取/权限/调度错误。对象存在不等于 Pod 就绪。
4. 使用 StatefulSet/Pod 详情的 Logs/Events/YAML 检查实际 digest、选举 group、Kafka PLAINTEXT 协议和主实例转发。
5. 有 exec 权限时，在 **`schema-registry-0` 的 Pod Terminal**运行以下只读检查，再在 `schema-registry-1` 检查到0的反向互通（`POD_NAMESPACE` 来自 Pod 的 Downward API）：

```bash
curl -fsS http://127.0.0.1:8081/subjects
curl -fsS http://127.0.0.1:8081/config
curl -fsS http://schema-registry-1.schema-registry-headless.${POD_NAMESPACE}.svc.cluster.local:8081/subjects
```

host.name 必须广播本实例 Headless DNS，不填共享 Service/ALB 域名；保持原 `_schemas`、选举 group 和已有全局/subject 兼容性。`/subjects` 探针只代表 REST 可用；预发专用 subject 的注册/读取及主实例切换验收见 [Registry 文档](Confluent%20Schema%20Registry%20EKS%20生产部署.md)，不要为烟测修改生产兼容性。

## 8. 第五步：Kafka Connect

1. Registry/Kafka/客户端 ConfigMap/实际存储凭据/网络通过门禁后，粘贴 `05-kafka-connect.yaml` → Apply。
2. 在 StatefulSets 打开 `kafka-connect`，检查 `kafka-connect-0`、`kafka-connect-1`；两副本全部就绪，Pod Events/日志无持续 rebalance、OOM、权限或认证错误。
3. Services 中检查 `kafka-connect`（8083）和 `kafka-connect-headless`。YAML 中 `CONNECT_REST_ADVERTISED_HOST_NAME` 是由 Pod 名动态生成的本 Worker FQDN，不改为共享 Service。
4. 在**每个 Worker 的 Pod Terminal**验收插件版本、Worker REST，并测试互访。以下互访示例在0号 Pod执行；1号 Pod 也需验收本地 REST/插件，并反向访问0号 Worker（把目标名改为 `kafka-connect-0`）：

```bash
curl -fsS http://127.0.0.1:8083/
curl -fsS http://127.0.0.1:8083/connector-plugins
ls /usr/share/confluent-hub-components/debezium-connector-mysql |
  grep -E 'debezium-connector-mysql|mysql-binlog'
curl -fsS http://kafka-connect-1.kafka-connect-headless.${POD_NAMESPACE}.svc.cluster.local:8083/
```

验收 MySQL Connector为 `2.7.4.Final`、binlog 客户端满足原修复要求，Converter/Sink 与基线一致。镜像 tag 不是插件证据。history 的 PLAINTEXT 协议/FileConfigProvider 引用仍要在数据库模板中正确配置，不能只改 Worker ConfigMap；本次不添加 SASL 属性引用。

新环境这一步可能还没有 Connector；按 manager 正式接入流程创建业务。迁移环境应核对原 Connector/task、Source binlog file/pos/GTID、Sink lag 与落地样本持续推进，**Pod Ready 不能替代 Connector/task 和业务验收**。

### 8.1 默认副本数与已部署对象的调整

源模板 `eks/kafka-connect.yaml` 默认 `spec.replicas: 2`；新生成的 `05-kafka-connect.yaml` 会保留此设置，工作负载仍为 StatefulSet。已生成的旧包不会自动更新，首次部署前应重新渲染并整理到新目录。

如果已经在 Kite 部署了三副本：在目标 Namespace 的 StatefulSets → `kafka-connect` → YAML → Edit/Save 中审阅当前对象，**只把 `spec.replicas` 改为 `2`**；不要修改 `spec.template` 下的字段，不重贴旧安装包覆盖线上 ConfigMap/镜像/partition。若由 GitOps 管理，同步修改唯一配置来源，避免被恢复。正在进行插件升级时不要同时缩容。

保存后确认 `kafka-connect-2` 已退出，`kafka-connect-0/1` 均 Ready，再核验 task 重分配、Source 位点和 Sink lag/落地推进。缩容可能产生短暂 rebalance，需维护审批并确认剩余 Worker 容量；不要手工删除 Pod 代替副本数调整。

**Worker 两实例不等于 Kafka 两 Broker。** 内部 Topic 的 RF3、minISR2、group/Topic 名均不变；Kafka 仍按至少三 Broker 的基线部署。PDB 保留 `maxUnavailable: 1`，它不是缩容/控制器更新的业务安全保证。

### 8.2 单 AZ：四个应用都允许在同一可用区调度

四个应用模板的 AZ 约束均为 `ScheduleAnyway`，不要追加相同 topologyKey/whenUnsatisfiable 的重复条目。它优先考虑 AZ 均衡，但允许不均衡；Connect/Registry 的强制跨节点反亲和仍有效，各自两个实例需要两台合格节点，同 AZ 不等于同节点。manager 保持单副本/Recreate；前端默认两副本且跨节点反亲和为偏好。

| Kite 工作负载 | 类型 | `labelSelector.matchLabels.app` |
| --- | --- | --- |
| `kafka-connect` | StatefulSet | `kafka-connect` |
| `schema-registry` | StatefulSet | `schema-registry` |
| `cdc-manager` | Deployment | `cdc-manager` |
| `cdc-manager-front` | Deployment | `cdc-manager-front` |

已有工作负载时，在 Kite 分别打开上表对应的 StatefulSet/Deployment → YAML → Edit/Save，只修改现有 AZ 条目的 `whenUnsatisfiable`；没有此字段的 Deployment 才添加完整约束。selector 必须匹配该应用，保留其它配置。以下以 Connect 为例：

```yaml
# 局部示意：不是完整 Resource 导入文件。
spec:
  template:
    spec:
      topologySpreadConstraints:
        - maxSkew: 1
          topologyKey: topology.kubernetes.io/zone
          whenUnsatisfiable: ScheduleAnyway
          labelSelector:
            matchLabels:
              app: kafka-connect
```

不要修改为带 Markdown 链接的 `topologyKey`，YAML 值就是上面的标签键。保存前核对当前 partition 和发布状态；这是 Pod 模板变更，按维护审批执行，不与插件升级混做，GitOps 管理时同步唯一配置来源。

保存后确认四个应用新创建的 Pod YAML 使用 `ScheduleAnyway`；已有 Pod 不会仅因模板修改就原地更新此调度字段，StatefulSet 按更新策略/partition 决定替换，Deployment 按各自策略更新。manager 仍按 Recreate 且确认旧执行者退出，不强删失联 Pod。若控制器卡在旧的、从未就绪的 Pending Pod，先确认模板已保存、该 Pod 是旧 revision 且无运行中的服务，再在 Kite 对**这个旧 Pending Pod**执行普通 Delete，让控制器重建；不 Force Delete、不删除已就绪 Worker、不删除 StatefulSet。新 Pod 仍 Pending 时继续查 Events，不循环删 Pod。

| Pending Pod 的 FailedScheduling 原因 | 下一步 |
| --- | --- |
| `didn't match pod topology spread constraints` | 核对该 Pod 的实际配置是否已是 ScheduleAnyway，以及是否存在其它硬性分布约束 |
| `didn't match pod anti-affinity rules` | 需要第二台符合条件的节点；AZ 软约束不会解除跨节点反亲和 |
| `Insufficient memory` / `Insufficient cpu` / `Insufficient ephemeral-storage` | 核对对应应用的实际 requests；Connect 每 Pod 为 CPU 2、内存 10Gi、临时存储 4Gi，补充可分配容量 |
| `untolerated taint` / node affinity/selector 不匹配 | 核对实际污点及节点标签，现有 role=rootdata toleration 不能豁免其它约束 |

单 AZ 本身不一定是 Pending 根因，`ScheduleAnyway` 也不是解决所有 Pending 的开关。两副本就绪后仍要确认插件、task、Source 位点与 Sink lag/落地；单 AZ 多副本不提供 AZ 故障容灾。新安装包请重新渲染并整理到新目录；不要反复导入旧工作负载文件覆盖已修改配置。

## 9. 第六步：cdc-manager

提交前确认：元数据库 schema/升级 SQL/模板初始化已完成，模板内容以数据库为准；历史密钥可解密；跨云/业务网络可达；Kafka/S3 兼容性门禁通过；旧 manager 已停止或已 fencing。

1. 先在目标 Namespace 的 ConfigMaps/Secrets 列表确认 `cdc-manager-config`、`kafka-common` 和 `cdc-manager-secrets` 已就绪且配置验收通过，再粘贴审核后的 `06-cdc-manager.yaml` → 核对仅 Service、Deployment 两个对象 → Apply。
2. 在 Deployments 打开 `cdc-manager`，核对 **replicas=1、strategy=Recreate、command=python run.py**；不改成 RollingUpdate，不加多 worker、HPA 或第二副本。
3. 观察唯一 Pod Ready，日志无数据库/解密/模块/只读路径错误。`/app/logs` 和 `/tmp` emptyDir 挂载已保留，不添加代码不认识的 `LOG_DIR`。
4. 在 Pod Terminal 中可用现成 Python 做进程端点检查（不假定镜像内有 curl）：

```bash
python -c 'from urllib.request import urlopen; print(urlopen("http://127.0.0.1:8080/health", timeout=10).read().decode())'
```

`/health` 不检查所有下游。还需正式登录/权限、测试实例建库/业务 Topic 预建、init 队列、insert/update/delete、Schema变化、位点/分区就绪、真实落地/入仓、后台单执行者和告警验收，详见 [manager 文档](cdc-manager%20EKS%20生产部署.md)。不能为“上线完成”直接 curl PUT Source 绕过控制面流程。

### 9.1 第七步：cdc-manager-front

1. 核对 `CDC_MANAGER_FRONT_IMAGE` 是根路径 `/` 静态页面镜像，文件目录 `/usr/share/nginx/html`，浏览器 API 使用同源 `/api/`；不能直接套用构建为 `/cdc/` + `/cdc-api` 的另一套镜像。已有兼容镜像无需重新构建。
2. 在 ConfigMaps 中确认第二阶段的 `cdc-manager-front-config` 已审核；Nginx `/api/` 和 `/health` 指向 `http://cdc-manager.rootdata-prod.svc.cluster.local:8080`（自定义 Namespace 看渲染结果）。
3. 通过 Create Resource / YAML 导入 `07-cdc-manager-front.yaml`，核对 Service、Deployment、PDB 三个对象；Deployment 两副本、AZ 为 ScheduleAnyway、role=rootdata toleration。
4. 两 Pod Ready 后，在前端 Pod Terminal 检查 `nginx -t -c /etc/cdc-manager-front/nginx.conf`、本机 `/healthz` 和代理 `/health`；再通过受控入口检查页面、深链接、登录、API 与业务。静态探针 Ready 不代表后端健康。
5. 清单不包含公开 Ingress、LoadBalancer、证书或 SSO 配置，不将 Connect/Registry 暴露到公网。

完整镜像兼容性、配置挂载和验收见《[cdc-manager-front EKS 生产部署](cdc-manager-front%20EKS%20生产部署.md)》。

## 10. 访问服务与证据记录

ClusterIP 只供集群内访问；Kite 资源详情能看见 Service，不代表电脑可以打开该 DNS。先用受控**本机/堡垒机**的 port-forward，每个命令在独立终端保持运行；浏览器须访问绑定所在机器，不能把 Kite Agent 的 localhost 当成你的电脑：

```bash
kubectl -n "$CDC_NAMESPACE" port-forward service/cdc-manager 18080:8080
# 另一个终端：kubectl -n "$CDC_NAMESPACE" port-forward service/kafka-connect 18083:8083
# 再一个终端：kubectl -n "$CDC_NAMESPACE" port-forward service/schema-registry 18081:8081
```

manager 进程检查路径为 `http://127.0.0.1:18080/health`。新增前端已纳入第七阶段，可另一个终端运行 `kubectl -n "$CDC_NAMESPACE" port-forward service/cdc-manager-front 18082:80`，浏览器打开 `http://127.0.0.1:18082/`；前端同源 `/api/` 经 Nginx 转发到 manager Service。正式入口、TLS、SSO 和来源限制仍由平台单独交付；只开放前端及必要的 manager 接口，Connect/Registry 不挂公网。

记录：审批/实际集群/Namespace、七阶段资源清单、镜像 digest/插件、Job 名/结果、Pod UID/imageID、服务互访、Connector/task 与位点/落地样本、唯一 manager 和业务测试结果。只保留脱敏证据，不导出 Secret/明文 Connector 配置。Kite 的 History 不是 Kafka/元数据库/密钥备份，也不能替代正式 GitOps/IaC 变更记录。

### 10.1 四个服务的内部访问路径

应用客户端统一使用普通 ClusterIP Service，不写 Pod IP：

| 调用方 | 被调用方 | 默认 Namespace 下的地址/路径 |
| --- | --- | --- |
| cdc-manager | Kafka Connect | `http://kafka-connect.rootdata-prod.svc.cluster.local:8083` |
| cdc-manager | Schema Registry | `http://schema-registry.rootdata-prod.svc.cluster.local:8081` |
| Kafka Connect Converter | Schema Registry | `http://schema-registry.rootdata-prod.svc.cluster.local:8081` |
| cdc-manager-front Nginx | cdc-manager | `http://cdc-manager.rootdata-prod.svc.cluster.local:8080`，代理 `/api/` 与 `/health`，保留路径 |
| 用户浏览器 | cdc-manager-front | 平台批准的前端入口；浏览器发送同源 `/api/...`，不访问 `.svc.cluster.local` |

因此 manager ConfigMap 中下面两项符合 Service 访问预期：

```yaml
KAFKA_CONNECT_URL: "http://kafka-connect.rootdata-prod.svc.cluster.local:8083"
SCHEMA_REGISTRY_URL: "http://schema-registry.rootdata-prod.svc.cluster.local:8081"
```

这些地址要求资源在同一目标 Namespace、Service selectors 对应 Ready Pod、集群 DNS 正常、NetworkPolicy/安全组放通 TCP 8083/8081；前端到 manager 则放通 TCP 8080。现有模板按 `cluster.local` 集群域名编写，若平台采用自定义集群域名，需统一修订 DNS 模板后重渲染。Service 端口是 Connect 8083、Registry 8081、manager 8080、front 80（前端容器 8080）。

**Headless 例外：**Connect 的 `CONNECT_REST_ADVERTISED_HOST_NAME` 和 Registry 的 `SCHEMA_REGISTRY_HOST_NAME` 仍使用各自 Pod 的 Headless DNS，用于精确定位 Worker/实例的内部转发；不要改成共享 ClusterIP，否则可能把定向转发再次负载到其它实例。客户端 URL 与实例广播地址用途不同。`ScheduleAnyway` 只影响调度，不改变这些 Service 地址。

在 Kite 检查 Services 的 selector、端口和对应 EndpointSlice/Ready endpoints；可在 manager Pod Terminal 做无凭据的基础 HTTP 连通检查（只输出状态，不打印 Connector 配置）：

```bash
python -c 'import os; from urllib.request import urlopen; print("connect:", urlopen(os.environ["KAFKA_CONNECT_URL"].rstrip("/") + "/", timeout=10).status); print("registry:", urlopen(os.environ["SCHEMA_REGISTRY_URL"].rstrip("/") + "/subjects", timeout=10).status)'
```

HTTP 200 仅说明对应接口可达，仍须完成业务、权限和数据验收。ConfigMap 更新不会自动刷新 manager 的环境变量，按单实例维护策略受控更新。

## 11. 日常修改、受控升级与回退

### 11.1 日常操作

- 在工作负载详情的 YAML → Edit/Save（名称按版本）修改**当前线上对象**，先审阅差异。不要反复粘贴初次安装包覆盖后续变更。
- ConfigMap/Secret env 更新不会自动刷新进程。Connect/Registry 走审批的逐实例更新；manager Recreate 更新前确认旧实例退出，可能有控制面暂停窗口。
- 不把 Kite Restart 当作所有组件通用无风险按钮，不批量删 Pod；PDB 不约束所有控制器操作，也不是业务健康保证。
- 节点失联时先隔离旧节点/旧进程写能力，不能 Force Delete manager 后在另一节点拉起第二个实际执行者。网络失联不等于进程已停止。

### 11.2 在 Kite 做 Debezium 2.5→2.7 的操作映射

本文不替代《[Debezium EKS 逐 Worker 升级指导](Kafka%20Connect%20Debezium%202.5%20至%202.7%20EKS%20升级指导.md)》的完整检查、备份、故障例外和回滚流程。下面只是 GUI 映射，不是“一键升级”步骤：

| 顺序 | Kite 操作 | 门禁 |
| --- | --- | --- |
| 1 | 冻结接入和其它 REST 写入/GitOps；manager Scale 到0 | 确认旧 Pod/进程真正停止，记录原副本=1；失联实例先 fencing |
| 2 | 打开当前 `kafka-connect` StatefulSet YAML，先只设置 `spec.updateStrategy.rollingUpdate.partition=N` 并 Save | `type=RollingUpdate`，现场读取副本数；**此时不改 image**，确认 partition 已持久保存 |
| 3 | 再打开最新 YAML，保持 partition=N，只把 Connect container image 改为已验收 NEW_IMAGE digest，Save | 不能重新导入 partition=0 的安装包；确认尚未替换 Pod |
| 4 | 手工把 partition 降为 N-1，Save | 等该 ordinal 的 Pod UID 确实更换，确认 imageID/插件/task和实际数据推进 |
| 5 | 每次只降一级，默认2副本先锁定partition=2，再依次1→0 | 每级业务批准后才继续；失败就停止，不通过 Restart/批量删 Pod 强行放行 |
| 6 | 最终业务验收，正式配置纳入 GitOps，再恢复唯一 manager到1 | 所有 Worker 目标版本、task/位点/落地正常，无遗留故障例外 |

旧镜像按实际运行产物固定 digest；`cp-kafka-connect-cdc:7.7.0` 只是候选，不能凭 tag 推断为2.5.4或认为可安全回滚。回退遵循原升级文档的逐 Worker 门禁；不清空 offset/history/`_schemas`，不因 Kite 提供 History 就一键恢复数据库或历史密钥。manager 镜像回退前另核对 schema/数据变化，镜像回退不是数据库回退。

## 12. 常见问题（在 Kite 看什么）

| 现象 | Kite 检查入口 | 下一步 |
| --- | --- | --- |
| Create Resource 报 Forbidden | 当前集群/Namespace、用户角色 | 区分 Kite RBAC 与其连接身份的 Kubernetes 权限；由平台最小授权，不永久授予应用 cluster-admin |
| Apply 失败但部分对象存在 | 各阶段资源列表/Events | 批次可能部分成功，逐对象核对，不删除 Namespace 或全量重建 |
| Job 报缺 metadata.name | YAML | 使用整理后的03文件，不原样导入 generateName Job |
| 同名 Job 不重跑/immutable | Job 状态/YAML | 新审批 Job 名到新包，只提交03；不要重建 Kafka Topic |
| ImagePullBackOff | Pod Events | 检查远端 tag/digest、ECR实际区域、节点拉取角色/跨账号仓库策略/网络及架构；不是给应用随意加 AWS 明文密钥 |
| Pending | Pod Events/Nodes | 请求内存、默认两副本至少2个合格可用节点及维护冗余、AZ/反亲和、taint/节点架构；调整容量，不直接删约束 |
| CreateContainerConfigError | Pod Events | Secret/ConfigMap 名称、namespace、key、同步状态 |
| CrashLoopBackOff / OOMKilled | Pod Logs、Last State、Events | 上次退出原因、Heap/堆外、权限/入口；manager另查真实源码/数据库/日志卷 |
| Worker正常但 task FAILED | Connect日志/业务状态 | history独立客户端协议/文件、源binlog保留、Schema注册、Sink凭据/网络；不能只反复重启 Pod |
| 保存 YAML 后被恢复 | 当前对象/发布记录 | GitOps/Operator重新调谐，统一唯一配置来源 |
| 浏览器打不开 ClusterIP | Service/Endpoint 与访问位置 | 使用受控本机 port-forward 或平台私有入口，不随意公网暴露 |
| Secret已更新但程序仍用旧值 | 当前 Pod/发布时间 | envFrom需受控重启；密钥轮转需解密/重加密流程，不当普通配置刷新 |

## 13. 关联文档与官方核对依据

可选入口见 [Kite 内网 ALB 域名接入指导](通过%20Kite%20配置%20CDC%20内网%20ALB%20域名访问.md)：本次按方案 C 复用已存在的两个 `nginx` Ingress 及共享入口，链路为专线 → 现有入口 LB → Ingress Controller → 业务 Service；不创建新 ALB/业务 TGB，不直接 Apply 精简模板覆盖现有配置。ALB/NLB 类型、私有属性与控制器由平台确认；A/B 为独立替代架构。入口模板不纳入七阶段包、不自动创建入口。

本仓库运行参数/上线门禁：

- [AWS EKS CDC 部署总览](AWS%20EKS%20CDC%20部署总览.md)
- [Kafka Connect EKS 生产部署](Kafka%20Connect%20EKS%20生产部署.md)
- [Confluent Schema Registry EKS 生产部署](Confluent%20Schema%20Registry%20EKS%20生产部署.md)
- [cdc-manager EKS 生产部署](cdc-manager%20EKS%20生产部署.md)
- [Debezium EKS 升级指导](Kafka%20Connect%20Debezium%202.5%20至%202.7%20EKS%20升级指导.md)
- [非敏感清单整理脚本](eks/prepare-kite.py)

Kite 版本化官方源码（不是对你当前实例的远程验收）：

- [Kite v0.16.0 Create Resource 弹窗](https://github.com/kite-org/kite/blob/v0.16.0/ui/src/components/create-resource-dialog.tsx)：多文档粘贴、Namespace选择与Apply。
- [Kite v0.16.0 Apply 后端](https://github.com/kite-org/kite/blob/v0.16.0/pkg/resources/apply_handler.go)：必须具备name、逐对象Create/Update、Namespace覆盖及资源历史保存。
- [Kite v0.16.0 kubectl Terminal](https://github.com/kite-org/kite/blob/v0.16.0/pkg/terminal/kubectl_terminal_handler.go)：管理员开关、Agent Pod及专用高权限授权生命周期。
- [Kite v0.16.0 StatefulSet详情](https://github.com/kite-org/kite/blob/v0.16.0/ui/src/pages/statefulset-detail.tsx)：YAML编辑、Logs/Events/Terminal及Scale。
- [Kubernetes Job](https://kubernetes.io/docs/concepts/workloads/controllers/job/)：一次性任务、Pod模板与任务生命周期。

**完成定义：**所有阶段门禁和业务/故障恢复验收通过、正式配置已留档、唯一控制面和权限边界明确。不是机械地点击 Apply 或所有 Pod 显示绿色。
