# 通过 Kite 创建 cdc-manager Secret

> **部署对象**　本文针对原 cdc-manager 系列及其配套资源。部署 StarHub 时请分别核对 star-hub-manager / star-hub-front 镜像、区域时区、服务名、DAG 配置桶与执行身份，见[组件权限](./组件对接与账号权限配置指导.md)。共享 Kafka 组件可按对应章节复用。

适用于本次首次部署：EKS 和 Namespace 已准备好、Kafka 使用 PLAINTEXT 无认证，通过 Kite 可视化创建 Kubernetes Resource。这里不需要 PowerShell、kubectl 或再次导入 Namespace。

> **生产安全门禁：**已核对的 Kite v0.16.0 Resource Apply 会将提交的 YAML 和上一版 YAML 保存到 ResourceHistory，未对 Secret 内容脱敏。以下是平台批准后可采用的操作方式，不是安全保管凭据的替代方案。由运维确认当前版本、Secret 历史/访问控制、审计与备份策略后再输入真实值；未批准时由现有 External Secrets 等平台方案生成同名 Kubernetes Secret，Kite 只检查状态。不要认为换成 base64 就安全，也不要假定独立 Secret 编辑表单不记录历史。

## 1. 应创建什么资源

| 项目 | 取值 |
| --- | --- |
| 资源种类 | Secret |
| 名称 | `cdc-manager-secrets`，须与 Deployment 的 `secretRef.name` 一致 |
| Namespace | `rootdata-prod`；自定义时与整个部署包的 `CDC_NAMESPACE` 保持一致 |
| 类型 | `Opaque` |
| 部署时机 | 在导入 `06-cdc-manager.yaml` **之前** |

Kafka 无认证只免除 Kafka 认证凭据；这个 Secret 保存 manager 的元数据库连接、登录签名和源数据库凭据加密密钥，仍然必需。Secret 是独立命名空间级资源，不需要再创建 Namespace，也不是给 Namespace 配置密码。

## 2. 在 Kite 的 Resource 创建入口操作

1. 确认 Kite 当前选中的是目标 EKS 集群，Namespace 选择 **`rootdata-prod`**。
2. 在 Secrets 资源列表检查同名 Secret 是否已经存在。若已由平台同步创建，不再导入一份；若不清楚已有内容的来源，先让运维核对，不用模板覆盖。
3. 打开 **Create Resource / 创建资源**。具体入口位置随版本变化；使用与此前导入 Deployment/ConfigMap 相同的 Resource 创建入口即可，不依赖专门的 Secret 表单。
4. 在弹窗里选择空模板，Namespace 明确选择 `rootdata-prod`，将下一节的完整 YAML 粘贴到 **YAML Configuration**。
5. 在批准的受控会话中替换全部 `REPLACE_*` 占位值，再检查资源名称、Namespace、实际启用功能所需的 key（完整模板 10 个）、YAML 语法。不要使用在线编码网站处理密码，不录屏、不把填好的 YAML 发到聊天/工单或提交到 Git。
6. 核对后点击 **Apply**。这是实际创建/更新，不是 dry-run。第一次部署只提交这个 Secret 对象，不和七阶段非敏感部署文件合并。

Namespace 下拉选择会影响命名空间级对象，必须与 YAML 中的 `metadata.namespace` 一致。若你部署到另一 Namespace，修改这两处，并重新生成相同 Namespace 的工作负载包；只修改 Secret 的 Namespace 不会改变 Deployment 的引用范围。

## 3. 可导入 YAML 模板

可直接复制下方内容，也可打开 [占位模板文件](eks/examples/cdc-manager-secrets.example.yaml) 后复制整个文件。该模板放在 examples 子目录，**不会被 `render.py` 自动渲染或打入七阶段 Kite 包**。Kite 的文件上传按钮不是本指导的前置条件；Resource 编辑器粘贴即可。

```yaml
# Placeholder template only. Replace EVERY REPLACE_* value in an approved secure session.
# Do not commit the filled file or include it in the non-secret render/Kite package.
# Kite Apply may retain Secret contents in ResourceHistory; platform approval is required.
apiVersion: v1
kind: Secret
metadata:
  name: cdc-manager-secrets
  namespace: rootdata-prod
type: Opaque
stringData:
  MYSQL_DSN: 'mysql+pymysql://cdc_user:REPLACE_URL_ENCODED_DB_PASSWORD@REPLACE_DB_HOST:3306/lute_cdc_metadata'
  AUTH_SECRET: 'REPLACE_WITH_INDEPENDENT_RANDOM_64_HEX_CHARACTERS'
  CREDENTIAL_SECRET: 'REPLACE_WITH_DIFFERENT_INDEPENDENT_RANDOM_64_HEX_CHARACTERS'
  AUTH_BOOTSTRAP_USER: 'admin'
  AUTH_BOOTSTRAP_PASSWORD: 'REPLACE_WITH_STRONG_UNIQUE_ADMIN_PASSWORD'
  AUTH_BOOTSTRAP_DISPLAY_NAME: '管理员'
  # Required when the manager uses StarRocks. Password is raw text, NOT URL-encoded.
  STARROCKS_USER: 'REPLACE_WITH_STARROCKS_USER'
  STARROCKS_PASSWORD: 'REPLACE_WITH_RAW_STARROCKS_PASSWORD'
  # Required when DATAPHIN_ENABLED is true. Use raw values, not URL/base64 encoding.
  DATAPHIN_ACCESS_KEY_ID: 'REPLACE_WITH_DATAPHIN_ACCESS_KEY_ID'
  DATAPHIN_ACCESS_KEY_SECRET: 'REPLACE_WITH_RAW_DATAPHIN_ACCESS_KEY_SECRET'
```

使用 `stringData` 输入普通字符串，**无需自行 base64 编码**。提交后 Kubernetes 将其存入 `data`；不要把原始值直接放到 `data` 字段。Secret 不是默认加密保险箱，应由平台确认 EKS 静态加密和访问控制。

### 字段如何填写

| Key | 实际填写内容 |
| --- | --- |
| `MYSQL_DSN` | 已初始化 manager 元数据/模板的 MySQL 或 RDS 连接串；主机应是 Pod 可达的真实端点，不是 `localhost`。这里的 `cdc_user`、端口、数据库名也应按实际替换 |
| `AUTH_SECRET` | 新环境独立生成的登录 Token 签名密钥；建议使用密码管理器的安全随机生成器，生成至少 32 随机字节，例如其 64 字符十六进制表示 |
| `CREDENTIAL_SECRET` | **另一次独立生成**的至少 32 随机字节，用于源数据库密码等落库加密；不要与 `AUTH_SECRET` 共用值，不要求使用 Fernet 格式 |
| `AUTH_BOOTSTRAP_USER` | 首次管理员用户名，示例 `admin` 可保留 |
| `AUTH_BOOTSTRAP_PASSWORD` | **原始密码，不进行 URL 编码或手动 base64 编码**；独立强密码，建议至少 20 个随机字符，不得使用默认 `admin` 或模板占位值 |
| `AUTH_BOOTSTRAP_DISPLAY_NAME` | 管理员显示名称，示例可保留 |
| `STARROCKS_USER` | manager 访问 StarRocks 的专用账号，按实际查询/写入功能授予必要权限，不使用默认 root 空密码 |
| `STARROCKS_PASSWORD` | 上述账号的**原始密码**；不是 DSN 组成部分，因此不进行 URL 编码，也不手动 base64 编码 |
| `DATAPHIN_ACCESS_KEY_ID` | 有权访问目标 Dataphin 租户/项目的 AccessKey ID，填写原始值，按实际功能授予必要权限 |
| `DATAPHIN_ACCESS_KEY_SECRET` | 与上述 ID 配对的 AccessKey Secret，填写**原始值**，不进行 URL 编码，也不手动 base64 编码 |

**编码是两件不同的事：**DSN 中用户名/密码的 URL 编码不是 Secret 的 base64 编码。密码含 `@`、`:`、`/`、`#`、`%` 等字符时，须仅对连接串中的用户名/密码部分按 URL 百分号编码，不要把整条 DSN 编码。示例密码 `p@ss:word` 在 DSN 中应为 `p%40ss%3Aword`；该例不可用于生产。

模板使用 YAML 单引号保护特殊字符；实际值含单引号时，在 YAML 中用两个单引号表示一个，例如密码 `ab'cd` 写成 `'ab''cd'`。这些引号是 YAML 语法，不是密码本身。不要仅删除引号后粘贴可能含 `#`、冒号或反斜杠的密码。

若数据库要求 TLS，仍须按 [manager 数据库部署要求](cdc-manager%20EKS%20生产部署.md) 配置驱动连接参数和可信 CA 并验收；这个示例不自动提供 TLS，也不应关闭校验来绕过连接问题。

### 按实际功能追加凭据

其它服务的非敏感地址、ID、开关统一放在 `cdc-manager-config`，见《[Kite ConfigMap 配置指导](通过%20Kite%20配置%20CDC%20服务%20ConfigMap.md)》和 [ConfigMap Resource 模板](eks/examples/cdc-manager-config.example.yaml)。密码/密钥、Dataphin AK 和含 token 的飞书 Webhook URL 不移入 ConfigMap。

模板已包含 `STARROCKS_USER`、`STARROCKS_PASSWORD`，使用 StarRocks 时必须替换两项占位值。不使用 StarRocks 的环境可删除这两项，并保持 ConfigMap 的 `STARROCKS_HOST` 为空、`STARROCKS_SYNC_READINESS` 为 `false`；不要把占位值当成真实凭据部署。

在独立 `02-cdc-manager-config.yaml`（或 Kite 中已单独管理的 `cdc-manager-config`）的 `data` 中配置真实 `STARROCKS_HOST`、`STARROCKS_PORT`（示例 `9030`，实际 FE MySQL 协议端口）、`STARROCKS_DB`。密码只放 Secret，地址等非敏感参数放 ConfigMap。`STARROCKS_SYNC_READINESS: "false"` **只关闭就绪表同步，不会关闭 StarRocks Schema 查询**：当前代码以 `STARROCKS_HOST` 是否非空判定 StarRocks 配置。若要启用就绪表同步，先完成对应表、权限和功能验收，再按实际需要设为 `true`；本次不自动切换功能开关。

模板同时包含 `DATAPHIN_ACCESS_KEY_ID`、`DATAPHIN_ACCESS_KEY_SECRET`。使用 Dataphin 时必须替换两项占位值，并在 `cdc-manager-config` 的 `data` 中按实际填写 `DATAPHIN_ENDPOINT`、`DATAPHIN_TENANT_ID`、`DATAPHIN_PROJECT_ID`；确认凭据权限、网络和目标租户/项目后，将 `DATAPHIN_ENABLED: "true"`。仅提供 AK 不会自动启用集成；不要为解决连接问题关闭 TLS 校验。不使用 Dataphin 时可删除这两项，并保持 `DATAPHIN_ENABLED: "false"`，不要导入未替换的占位值。

其它启用的业务集成参照 [当前 .env.example](../cdc-manager/.env.example) 和 [Settings](../cdc-manager/app/config.py) 补齐真实参数；不要凭空新增应用不认识的 Kafka/S3 环境变量。

## 4. 可视化验收，然后部署 manager

1. 在 Kite 的 **Secrets** 列表刷新，确认 Name=`cdc-manager-secrets`、Namespace=`rootdata-prod`、Type=`Opaque`。完整模板含 **10 个 key**（6 个基础 + 2 个 StarRocks + 2 个 Dataphin）；仅启用其中一种集成并删除另一组凭据时为 8 个，两种都不使用并删除两组时为 6 个，追加其它集成凭据后更多。
2. 在具有必要权限的界面核对 key 名，不点击密码明文展示、不导出 Secret YAML，不把内容截图到工单。对象存在/键数正确不能单独证明密码可用。
3. 确认 DB schema/模板已初始化、连接和权限已验收，再导入 `06-cdc-manager.yaml`。Deployment 已配置 `envFrom.secretRef.name: cdc-manager-secrets`，无需逐个追加 env 或挂载 Secret 文件。
4. 在 Deployments/Pods 检查唯一 manager Pod 的 Events 和状态。缺 Secret/缺 ConfigMap 会导致容器配置失败；进程启动后的数据库认证、网络或 schema 错误须另排查。保持 **1 Pod × 1 Python 进程、Recreate**。
5. 使用首次管理员登录，做源实例凭据保存与单实例重启后的解密验收，不以 Pod Ready 或 `/health` 的 200 替代业务验收。

## 5. 后续更新注意事项

### 已有 Secret 只追加 Dataphin 两项（Kite）

1. 先确认 `cdc-manager-secrets` 的管理来源。如果由 External Secrets 等平台方案同步，更新上游凭据并等待同步，**不要在 Kite 覆盖控制器管理的 Secret**。
2. 如果由 Kite 手工管理，先通过本文的生产安全门禁，再在目标 Namespace 的 Secrets 列表打开已有 `cdc-manager-secrets`，使用资源 YAML 编辑/Apply 入口。**保留全部已有 key 和值**；不要用占位模板覆盖已有 Secret，不重新生成 `AUTH_SECRET` 或 `CREDENTIAL_SECRET`。
3. 已有 YAML 若使用 `data`，保持现有 `data` 不变，另加顶层 `stringData`，在其下填入下面两项的真实原始值；若已有 `stringData`，合并进该字段，不创建重复的 `stringData`。若 `data` 中已有同名 key，`stringData` 会在提交时覆盖它；本次不要意外轮转其它凭据。此片段只是**追加字段**，不是独立可创建的 Resource。

   ```yaml
   stringData:
     DATAPHIN_ACCESS_KEY_ID: 'REPLACE_WITH_DATAPHIN_ACCESS_KEY_ID'
     DATAPHIN_ACCESS_KEY_SECRET: 'REPLACE_WITH_RAW_DATAPHIN_ACCESS_KEY_SECRET'
   ```

4. 检查名称、Namespace 与原有字段未被删改后 Apply，并按实际更新独立 `cdc-manager-config` 中的 Dataphin 开关、端点、租户和项目配置。
5. Deployment 和 `06-cdc-manager.yaml` 已通过 `envFrom.secretRef` 引入整个 Secret，**无需追加逐项 env，也无需重新生成服务 YAML 或构建镜像**。配置完成后冻结控制面写操作，在 Kite 按单实例 Recreate 策略受控重启；确认旧 Pod/执行进程已停止，再启动新的唯一实例（可先将副本数从 1 调至 0，确认停止后调回 1）。不要在旧 Pod 状态不明时强删或启动第二实例。
6. 验收新 Pod Ready 与 Dataphin 实际功能/权限，勿输出或截图 AK。

### 密钥与运行时注意事项

- 将首次生成的两把密钥保存到平台批准的密码库，数据库备份与对应 `CREDENTIAL_SECRET` 必须可一起恢复；后续换镜像/重建 Pod不要重新随机生成密钥。
- `AUTH_SECRET` 变化会影响现有 Token；`CREDENTIAL_SECRET` 变化可能导致已有密文无法解密，必须使用经审批的解密/重加密方案，不把普通 Apply 当作密钥轮转。
- 代码的 `ensure_bootstrap_user` 只在数据库不存在该用户名时创建账号。**修改 `AUTH_BOOTSTRAP_PASSWORD` 不会重置已存在管理员的密码**，应走应用支持的改密/恢复流程。
- 已运行容器通过 envFrom 获取的环境变量不会因 Secret 更新自动刷新。确需更新时冻结控制面写操作，按单实例 Recreate 策略受控重启，防止出现两个后台执行者；不要通过增副本或强制删除失联 Pod来刷新。

## 6. Kite v0.12.2 中文显示乱码排查

截图中的 Kite v0.12.2 在 Secret Data 页面使用 `atob(value)` 解码 Base64，但未将得到的字节再按 UTF-8 解码。已核对该版本的 [key-value-data-viewer.tsx](https://github.com/kite-org/kite/blob/v0.12.2/ui/src/components/key-value-data-viewer.tsx)；其 [secret-detail.tsx](https://github.com/kite-org/kite/blob/v0.12.2/ui/src/pages/secret-detail.tsx) 的 YAML “Decode Values”也直接调用 `atob`。因此，中文“管理员”的 UTF-8 字节可以已正确存入 Secret，但 Data 页面仍显示乱码。**仅凭这个界面不能断定导入失败，也不要 URL 编码中文来修复显示。**

### 只验证非敏感显示名称，不导出完整 Secret

1. 在 Kite 打开 `rootdata-prod` → Secrets → `cdc-manager-secrets` → YAML，保持默认 **Show Base64** 视图。不要切换到解码视图再保存，不点击 Data 的复制按钮去复制乱码，也不要复制、导出或截图整个 Secret。
2. 只查看 `data.AUTH_BOOTSTRAP_DISPLAY_NAME`。若原始名称为“管理员”，正确的 UTF-8 Base64 为：

   ```yaml
   data:
     AUTH_BOOTSTRAP_DISPLAY_NAME: 566h55CG5ZGY
   ```

   此片段只是核对一个字段，不是独立导入资源；值相同时，这个字段存储正确，不用重建 Secret 或重启 Pod来修复 Kite 的显示。
3. 若使用其它名称，只复制这个**非敏感字段的 Base64 值**，在 PowerShell 严格按 UTF-8 解码：

   ```powershell
   $EncodedName = Read-Host '粘贴 AUTH_BOOTSTRAP_DISPLAY_NAME 的 Base64 值（不是密码）'
   $Utf8Strict = [System.Text.UTF8Encoding]::new($false, $true)
   $Utf8Strict.GetString([System.Convert]::FromBase64String($EncodedName.Trim()))
   ```

   输出正确中文：Kite 显示问题；输出已有乱码：存储内容也有问题；抛出 UTF-8 解码异常：该字段字节不是有效 UTF-8，需要从可信原始值修复。不要把上述验证改成导出/解码全部 Secret。
4. 如果 manager 已运行，也可在 Kite 的该 Pod Terminal 中只核对这个环境变量，避免依赖终端中文字形：

   ```bash
   python -c 'import os; print(ascii(os.environ.get("AUTH_BOOTSTRAP_DISPLAY_NAME", "")))'
   ```

   “管理员”应输出 `'\u7ba1\u7406\u5458'`。Pod 环境变量是启动时快照，Secret 修改后未重启的 Pod仍可能持有旧值。

### 如果存储值确实错误

- 经平台安全审批后，从 YAML 的 **Base64 原始视图**编辑已有对象，保留其它所有 `data` 项，只增加/合并顶层 `stringData` 下的 `AUTH_BOOTSTRAP_DISPLAY_NAME: '管理员'`，再 Apply；由平台同步的 Secret 应改上游。不要从 “Decode Values”产生的乱码 YAML 保存回去，否则可能把其它含非 ASCII 字符的值一起改坏。
- 提交后重新核对该字段 Base64。若需刷新运行中的环境变量，按第 5 节的单实例受控重启操作；**仅修复 Kite 显示问题不需要重启**。
- 应用 `ensure_bootstrap_user` 只在账号不存在时初始化。已有管理员的显示名称不会随 `AUTH_BOOTSTRAP_DISPLAY_NAME` 修改/重启自动更新，应通过应用支持的用户管理流程修改，不通过删库、删账号重建解决。
- 首次部署如希望临时避免该 UI 的中文乱码，可使用 ASCII 显示名称 `AUTH_BOOTSTRAP_DISPLAY_NAME: 'Admin'`。这只是显示规避方案，并不意味着 Kubernetes Secret 不能保存中文；本模板仍保留“管理员”。升级/修补 Kite 是否解决问题，应由运维核对目标版本并验收，本指导不承诺某个更新版本已修复。

## 7. 官方核对依据

- [Kite v0.16.0 Create Resource](https://github.com/kite-org/kite/blob/v0.16.0/ui/src/components/create-resource-dialog.tsx)：Namespace、YAML 编辑器和 Apply。
- [Kite v0.16.0 Apply 后端](https://github.com/kite-org/kite/blob/v0.16.0/pkg/resources/apply_handler.go)：Namespace 覆盖、对象创建/更新、ResourceHistory 的当前/上一版 YAML。此处不是对你当前 Kite 实例的安全验收。
- [Kubernetes Secret](https://kubernetes.io/docs/concepts/configuration/secret/)：Opaque、stringData/data 和安全注意事项。
- [Secret 环境变量更新限制](https://kubernetes.io/docs/tasks/inject-data-application/distribute-credentials-secure/)：容器重启后才会看到更新的环境变量。
