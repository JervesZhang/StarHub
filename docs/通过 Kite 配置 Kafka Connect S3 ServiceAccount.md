# 通过 Kite 配置 Kafka Connect S3 ServiceAccount

> 本文仅授予 Kafka Connect 写入 CDC 数据对象的身份。Manager 关闭 CDC 分区、JDBC 发布和 Airflow 回写分别授权，见[组件权限](./组件对接与账号权限配置指导.md)。

适用场景：EKS 和 Kite 已就绪，Kafka Connect 以两副本 StatefulSet 部署，需要使用工作负载 IAM 身份访问 **AWS 原生 S3**。默认 Namespace 是 `rootdata-prod`。在本文口径中，该 IAM role 就是 **Connect 运行身份**，当前同时承担 S3 访问权限，而不是运行时再额外 `AssumeRole` 到第二个 S3 目标角色。本指导不创建 EKS、不安装身份组件、不自动修改 AWS IAM，也不改变 Kafka PLAINTEXT 配置。

> `serviceAccountName` 只是选择 Kubernetes ServiceAccount；**只有该 ServiceAccount 已通过 IRSA 或 EKS Pod Identity 关联获批 IAM 角色，且插件凭据链和网络通过验收，Pod 才能访问 S3**。这里的 IAM 角色应理解为 Connect 运行身份。Kubernetes Role/RoleBinding 不是 S3 权限。AWS IAM 也不能替代阿里云 OSS AccessKey。

## 1. 优先复用运维提供的 ServiceAccount

请运维明确：目标集群、Namespace、ServiceAccount 名称、绑定方式（IRSA / EKS Pod Identity）、Connect 运行身份 IAM Role ARN、允许的 S3 bucket/prefix、所在 region，以及是否使用 SSE-KMS。

若运维提供 `rootdata-prod` 下的 `xxx`，在生成部署包的同一个 PowerShell 终端追加：

```powershell
$env:CDC_NAMESPACE = 'rootdata-prod'
$env:CONNECT_SERVICE_ACCOUNT = 'xxx' # 替换为运维提供的真实 ServiceAccount 名
```

未设置 `CONNECT_SERVICE_ACCOUNT` 时默认 `kafka-connect`；设置为空或不合法名称会拒绝渲染。随后按《[Kite 部署指导第3.3节](通过%20Kite%20部署%20AWS%20EKS%20CDC%20组件.md#33-windows-powershell-生成部署包)》生成**新的** render/Kite 目录。该节整体代码块里也有此变量，执行时必须将其中的默认值同步改为 `xxx`，避免覆盖刚设置的值。

渲染后：
- render 输出的 `base.yaml` 中 Connect ServiceAccount 的 `metadata.name` 为 `xxx`；Kite 打包使用复用开关后，`02-base.yaml` 不再含这个已有账号。
- `05-kafka-connect.yaml` 中 StatefulSet 使用同一个名称：

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: kafka-connect
  namespace: rootdata-prod
spec:
  template:
    spec:
      serviceAccountName: xxx
```

上面是**位置示意，不能作为完整 StatefulSet 导入**；该字段位于 `spec.template.spec`，与 `containers`、`tolerations` 同级，不在容器 env 或 ConfigMap 中。ServiceAccount 必须存在于 **同一 Namespace**，不能引用其它 Namespace 的同名账号。

已有其它镜像/Kafka 环境变量并准备好新的空输出目录时，关键两条 PowerShell 命令为：

```powershell
# $Python 为本机 Python 3 完整路径；沿用部署指导中的环境变量与新/空目录。
& $Python 'D:\program\databricks-cdc\docs\eks\render.py' $env:RENDER_DIR --namespace $env:CDC_NAMESPACE
if ($LASTEXITCODE -ne 0) { throw "render.py 执行失败：$LASTEXITCODE" }
& $Python 'D:\program\databricks-cdc\docs\eks\prepare-kite.py' $env:RENDER_DIR $env:KITE_DIR --job-name $env:TOPIC_JOB_NAME --namespace $env:CDC_NAMESPACE --reuse-connect-service-account
if ($LASTEXITCODE -ne 0) { throw "prepare-kite.py 执行失败：$LASTEXITCODE" }
```

### Kite 复用操作

1. 选择目标集群和 `rootdata-prod`，在 ServiceAccounts 资源列表或通用资源页找到 `xxx`，核对 Namespace、名称及平台确认的身份绑定。
2. **平台已有 ServiceAccount 时，不重复导入它。** 生成 Kite 包时给 `prepare-kite.py` 增加 `--reuse-connect-service-account`；脚本从 `02-base.yaml` 自动排除 Connect 对应的整个 ServiceAccount 文档，保留其它资源。不读取集群或环境变量来猜身份，不覆盖平台已有注解、标签或 GitOps 所有权。不要跳过整份 02-base，否则会遗漏共享 ConfigMap 和其它 ServiceAccount。
3. 首次部署前完成角色绑定，再按原顺序导入 `05-kafka-connect.yaml`。不要将业务 Pod 改成使用 Kite 自己的 ServiceAccount。
4. 如 StatefulSet 已存在，在 Kite 打开 `kafka-connect` 的 YAML 编辑页，只改 `spec.template.spec.serviceAccountName` 为获批名称，保留其余现网配置；不通过重新导入全包覆盖运维维护过的 ConfigMap。该 Pod 模板变更将按现有 RollingUpdate 设置更新 Pod，须先批准维护窗口并监控 task rebalance、位点和 lag。
5. 如果仅修改了 SA 注解或 EKS association，而 Pod 模板未变，不把 Apply 当成已有 Pod 已得到身份：由运维在 Kite 按维护流程滚动重建 Pod。两个 Worker 都要验收，不能只验证其中一个。

## 2. 需要新建时：按平台身份机制二选一

### 2.1 IRSA：Kite 导入 ServiceAccount YAML

模板：[kafka-connect-serviceaccount-irsa.example.yaml](eks/examples/kafka-connect-serviceaccount-irsa.example.yaml)。它是**独立可选模板**，不会自动进入 render/Kite 七阶段包。

运维先准备：
- 当前集群的 IAM OIDC provider。
- IAM Role trust 允许 `sts:AssumeRoleWithWebIdentity`，Federated principal 指向该集群 OIDC provider。
- trust 的 `aud` 精确匹配 `sts.amazonaws.com`，`sub` 精确匹配 `system:serviceaccount:rootdata-prod:kafka-connect`；若使用 `xxx` 或其它 Namespace，必须同步修改 trust，不使用整个 Namespace 的通配信任。
- 角色附加获批的 S3 最小权限；IRSA admission 注入路径及 STS 网络已验证。

在 Kite 的 **Create Resource** 中：
1. 选择目标 Namespace。
2. 打开独立模板，修改 `metadata.name`、`metadata.namespace` 与渲染变量一致，将 `REPLACE_APPROVED_S3_IAM_ROLE_ARN` 替换为真实 ARN。
3. 审核后 Apply。只创建 ServiceAccount，不创建 Namespace、Secret 或 Kubernetes ClusterRole。
4. 既然已单独创建，按第1节使用 `--reuse-connect-service-account` 打包，排除这一个 ServiceAccount 文档；或由运维直接在生成包该文档中添加同一获批注解后导入，**两条创建路径不要重复使用**。
5. 核对 StatefulSet 引用相同名称，再按原阶段启动。

不要手工往 Deployment/StatefulSet 里写临时 `AWS_ACCESS_KEY_ID` 等凭据，也不要为了 IRSA 自建长期 ServiceAccount token Secret。模板不设置 `automountServiceAccountToken: false`；投射身份令牌/临时凭据机制由平台配置和验收，勿删除注入的 volume/env。

### 2.2 EKS Pod Identity：普通 ServiceAccount + AWS association

**不使用 IRSA 注解模板。** 平台确认身份 Agent/等效平台机制正常、选定节点池支持，并提供相应 Connect 运行身份 IAM role；Pod Identity 的角色信任主体是 `pods.eks.amazonaws.com`，需 `sts:AssumeRole` 和 `sts:TagSession`，按平台规则进一步限制。

新建 ServiceAccount 可直接用渲染包 `02-base.yaml` 中普通 ServiceAccount 文档；已有则按第1节复用。随后由运维在 **AWS EKS 控制台 → 目标集群 → Access → Pod Identity → Pod Identity associations → Create**，绑定目标 IAM role、Namespace、ServiceAccount（实际界面入口以平台版本为准）。**association 是 AWS EKS 资源，不是向 Kite 导入 SA YAML 就会自动生成的资源。** 绑定完成后再启动/滚动重建 Connect Pod。

本项目固定 S3 Sink 10.5.25 属于 10.x，不要照抄 11.x 的 SDK v2 provider 类名。Pod Identity 对 SDK 版本有最低要求（AWS 当前文档：Java v1 至少 1.12.746，Java v2 至少 2.21.30）；必须核对**实际镜像内 S3 插件依赖**及默认凭据链。版本不满足时由镜像团队完整升级依赖并回归，不能只换一个 JAR。另一镜像中的 awscli 成功不证明 S3 Sink 可用。

## 3. IAM、凭据链及网络门禁

- **无长期 AK Secret 的路径：**使用 IRSA/Pod Identity 时，不创建 `connect-storage-credentials` 来存 AWS AK。检查已存在的可选 Secret 是否通过 envFrom 注入了 `AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY`、`AWS_SESSION_TOKEN`；静态凭据可能抢先被默认凭据链选中。平台批准后清理相关注入并滚动 Pod，不能盲删其它链路仍在用的 Secret。
- **同一 Worker 池共享身份：**若该池还在用 OSS 环境 AK，则不能声称 S3 已切到 Connect 运行身份；须先解决 provider/Worker 池隔离或完成获批的整池迁移。OSS 和 AWS S3 身份不能混用。
- Connector 使用实际 S3 bucket 和 region，不继续使用 OSS `store.url`/endpoint；自定义凭据 provider 不得绕过已验证的默认链。原生 S3 模板/API 适配仍是独立上线门禁。
- IAM 将 bucket 级操作与对象级 ARN 分开。按插件实际调用批准 `s3:ListBucket`、`s3:GetBucketLocation`、`s3:ListBucketMultipartUploads`；目标 prefix 下批准 `s3:PutObject`；按多段上传/读回实际需求核对 `s3:AbortMultipartUpload`、`s3:ListMultipartUploadParts`、`s3:GetObject` 等权限，不默认授权 `s3:*`。
- 可直接挂到 **Connect 运行身份** 的 S3 策略样例如下：

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ConnectLandingBucket",
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket",
        "s3:GetBucketLocation",
        "s3:ListBucketMultipartUploads"
      ],
      "Resource": "arn:aws:s3:::<bucket-name>"
    },
    {
      "Sid": "ConnectLandingObjects",
      "Effect": "Allow",
      "Action": [
        "s3:PutObject",
        "s3:AbortMultipartUpload",
        "s3:ListMultipartUploadParts",
        "s3:GetObject"
      ],
      "Resource": "arn:aws:s3:::<bucket-name>/starhub/data_integration/cdc/*"
    }
  ]
}
```

  若插件最终确认不需要 `GetObject` 或多段上传相关动作，可继续按最小权限收紧。
- 跨账号访问还需目标 bucket policy；SSE-KMS 另核对 KMS IAM/key policy 中所需 `kms:GenerateDataKey`/`kms:Decrypt` 等权限；S3/VPC endpoint policy、组织 SCP、显式 Deny 都可能阻止访问。
- 验证目标 region 的 S3 HTTPS/DNS 可达。IRSA 还需 SDK 实际使用的 STS endpoint 可达；Pod Identity 还需平台 Agent、EKS Auth 及 Pod→Agent 链路可用。IAM 绑定不会自动打通 NetworkPolicy、安全组、VPC endpoint 或出口。
- 不额外给 Registry、manager、front 或 Topic Job 复用同一个 Connect 运行身份；ECR 镜像拉取权限仍归节点等拉取身份，不由本次 Pod 运行身份替代。

## 4. Kite 验收及常见问题

1. 在 StatefulSet YAML 和两个 Pod 的 YAML 中分别核对 `serviceAccountName`；确认 Pod 是模板变更后的新实例。
2. IRSA：平台受控检查 SA 的 `eks.amazonaws.com/role-arn`、Pod 注入的 `AWS_ROLE_ARN`/`AWS_WEB_IDENTITY_TOKEN_FILE` 及投射文件；Pod Identity：核对 AWS association 与该 Pod 注入的容器凭据配置/Agent 状态。**不要打印 token、临时 AK、session token 或调用凭据 endpoint 后复制响应。**
3. 由平台用获批诊断方式核对 caller identity；Connect 运行身份正确只是诊断证据，不是业务写入验收。没有 awscli 的业务镜像无需现场下载安装。
4. 用专用测试 Topic/bucket prefix 启动真实 S3 Sink，验证对象落地、数据内容、分区/格式及异常日志；通过获批滚动维护让 task 在两个 Worker 上分别运行并写入，确认二者身份都有效。保留实际 S3 访问/角色审计证据。
5. 写入失败则停止上线，不以 Pod Ready 或 Connector/task RUNNING 作为落地成功的证明。

| 问题 | 优先排查 |
| --- | --- |
| Pod 无法创建，提示 ServiceAccount 不存在 | 名称拼写、Namespace、是否已创建；查看 Kite Events |
| IRSA WebIdentity/STS 错误 | OIDC provider、trust sub/aud、注解 ARN、STS 网络、插件 STS 依赖 |
| Pod Identity 未注入/凭据错误 | association 的集群/Namespace/SA、Agent/选定节点池、SDK 最低版本、旧 Pod |
| 角色绑定正确但使用了旧 AK | 可选 Secret envFrom、Connector 自定义 provider、其它优先凭据来源 |
| S3 AccessDenied | Connect 运行身份、bucket/prefix IAM、bucket/endpoint policy、SCP 与 KMS key policy |
| S3/STS 超时 | 目标 region、DNS、NetworkPolicy、SG、VPC endpoint/出口 |

## 5. 官方依据

- [AWS：为 ServiceAccount 配置 IRSA](https://docs.aws.amazon.com/eks/latest/userguide/associate-service-account-role.html)
- [AWS：创建 EKS Pod Identity association](https://docs.aws.amazon.com/eks/latest/userguide/pod-id-association.html)
- [AWS：Pod Identity SDK 最低版本](https://docs.aws.amazon.com/eks/latest/userguide/pod-id-minimum-sdk.html)
- [Confluent：S3 Sink 凭据链及 11.x SDK 迁移说明](https://docs.confluent.io/kafka-connectors/s3-sink/current/overview.html)

以上为架构/凭据机制依据，不是对当前私有镜像或目标集群的验收结论；当前文档的 11.x 示例不作为固定 10.5.25 的可直接替换配置。


