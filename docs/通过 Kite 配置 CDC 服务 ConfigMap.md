# 通过 Kite 配置 CDC 服务 ConfigMap

> **部署对象**　本文针对原 cdc-manager 系列及其配套资源。部署 StarHub 时请分别核对 star-hub-manager / star-hub-front 镜像、区域时区、服务名、DAG 配置桶与执行身份，见[组件权限](./组件对接与账号权限配置指导.md)。共享 Kafka 组件可按对应章节复用。

本次部署统一采用：**非敏感服务参数 → ConfigMap；密码、密钥、AK 和含 token 的 URL → Secret**。不修改应用连接格式，不将含密码的 `MYSQL_DSN` 移入 ConfigMap。

## 1. 各组件配置来源

| ConfigMap | 用途 | 七阶段包中的文件 |
| --- | --- | --- |
| `kafka-common` | Kafka bootstrap、Connect group 和内部 Topic | `02-base.yaml` |
| `connect-kafka-client-files` | Connect history 使用的 PLAINTEXT 客户端文件 | `02-base.yaml` |
| `kafka-admin-client` | Topic Job 的 PLAINTEXT 客户端文件 | `02-base.yaml` |
| `schema-registry-config` | Registry listener、Kafka 协议、选举和运行参数 | `04-schema-registry.yaml` |
| `kafka-connect-config` | Worker listener、Converter、插件、协议和运行参数 | `05-kafka-connect.yaml` |
| `cdc-manager-config` | manager 组件 URL、StarRocks/OSS/Dataphin/ERP 非敏感参数及运行策略 | `02-cdc-manager-config.yaml`（独立配置文件） |
| `cdc-manager-front-config` | 完整 Nginx 配置；同源 API 代理 manager Service | `02-cdc-manager-front-config.yaml`（独立配置文件） |

Kafka 公共参数用 `configMapKeyRef` 读取；应用配置用 `envFrom.configMapRef` 读取；客户端配置文件用 ConfigMap 卷挂载；前端 Nginx 配置也用卷挂载，显式 `nginx -c /etc/cdc-manager-front/nginx.conf`，不是 envFrom。Pod 名称/Namespace 等动态信息继续由 Downward API 提供，不写死成所有副本共用的广播地址。镜像、资源、探针、tolerations 和副本数仍属于工作负载 spec，不是应用 ConfigMap 参数。

## 2. manager ConfigMap 独立 Resource 模板

已落地 [cdc-manager-config.example.yaml](eks/examples/cdc-manager-config.example.yaml)，Namespace 为 `rootdata-prod`。与独立源清单 [eks/cdc-manager-config.yaml](eks/cdc-manager-config.yaml) 的默认 Namespace 渲染结果一致，包含：

- Connect / Schema Registry URL。
- MySQL 连接池配置（不含 DSN/密码）。
- 位点采集、历史保留、就绪评估、接入/初始化队列、源停滞策略、缓存、超时和时区。
- OSS endpoint/bucket/region/workspace；StarRocks FE host/port/db、DWD 库和就绪同步开关。
- Dataphin endpoint、tenant/project/template IDs、目录、调度和功能开关。
- ERP/SSO endpoint、路径、TLS 校验、会话和速率限制策略。
- 登录策略和 Token TTL；告警开关、飞书超时。

现有已显式配置参数保持原值；新增运行项按当前 `app/config.py` 默认值显式配置。Dataphin 与 StarRocks 就绪同步仍为 false，ERP URL 仍为空，TLS 跳过校验默认 false。增加配置项不等于启用或验收对应集成。

## 3. 在 Kite 可视化创建 / 导入

1. 核对目标 EKS 集群，Namespace 选择 `rootdata-prod`；已有 Namespace 不再次创建。
2. 选择 **Create Resource / 创建资源 → 空模板 → YAML Configuration**。
3. 打开生成包中的 `02-cdc-manager-config.yaml`（推荐，已自动替换 Namespace），或独立 example 模板，二选一复制完整内容，在批准的配置版本中修改真实服务地址、ID 和策略。未启用的集成保持禁用/空值；不要填演示域名充当实际配置。所有 `data` 值均为字符串，端口、布尔值、cron 也保留引号。
4. 粘贴后核对 `kind: ConfigMap`、name=`cdc-manager-config`、Namespace 与工作负载一致，再 Apply。
5. 在 ConfigMaps 列表查看该对象和非敏感配置；保持 Secret 独立创建，不将密码夹在这份 Resource 中。

**配置与工作负载已真正拆分：**`06-cdc-manager.yaml` 只含 Service 和 Deployment，通过 `envFrom.configMapRef` 引用已有 `cdc-manager-config`，不会随 06 导入覆盖该 ConfigMap。先单独导入 `02-cdc-manager-config.yaml`，或通过 example 提前创建同名对象；若已由运维管理并验收，跳过配置导入，不用生成包的默认值覆盖它。后续修改配置只维护独立 ConfigMap，不向 06 重新添加 ConfigMap 文档。

已生成的 Kite 包不会跟随源码自动变化。本次拆分后需要重新渲染、打包到新目录，输出为七个编号阶段、九个 YAML 文件；旧 06 仍带 ConfigMap，不继续导入。对独立配置文件审核并填好目标环境配置。**重新渲染会恢复源码默认配置，不会读取你在 Kite 中已经修改的值**；最终实际配置必须纳入唯一审批/调谐来源。

自定义 Namespace 时使用 `render.py --namespace` 生成主包；直接使用独立 example 则同时修改 `metadata.namespace` 和 Connect/Registry Service DNS 中的 Namespace，Kite 下拉也选择相同值。独立 example 不由渲染脚本自动处理。

### 3.1 前端配置导入

在 Kite 同样通过 Create Resource / YAML 单独导入 `02-cdc-manager-front-config.yaml`，确认 name=`cdc-manager-front-config` 和目标 Namespace。Nginx `/api/`、`/health` 代理 manager 的普通 Service：`http://cdc-manager.rootdata-prod.svc.cluster.local:8080`，不是某个 Pod IP。自定义 Namespace 由渲染脚本同步替换；无需前端 Secret。`07-cdc-manager-front.yaml` 仅引用 ConfigMap，不包含该对象，不会在导入工作负载时覆盖它。

配置挂载后虽可能更新文件，Nginx 不会自动重载；变更按审批执行配置检查和受控发布。Vite 的路径/API 环境参数属于构建时配置，不能靠运行时 ConfigMap 修改已编译页面。详见《[cdc-manager-front EKS 生产部署](cdc-manager-front%20EKS%20生产部署.md)》。

## 4. ConfigMap / Secret 边界

| 配置类别 | 放置位置 |
| --- | --- |
| Kafka 无认证 bootstrap、group、Topic、PLAINTEXT 协议 | 上述 Kafka ConfigMap |
| Connect/Registry URL，StarRocks host/port/db，OSS endpoint/bucket/region/workspace | `cdc-manager-config` |
| Dataphin endpoint、tenant/project/template IDs，ERP URL/路径，运行开关/超时/cron | `cdc-manager-config` |
| `MYSQL_DSN`（含元数据库用户名/密码） | `cdc-manager-secrets`，保持现有 DSN 格式 |
| `AUTH_SECRET`、`CREDENTIAL_SECRET`、bootstrap 账号配置 | `cdc-manager-secrets` |
| `STARROCKS_USER`、`STARROCKS_PASSWORD` | `cdc-manager-secrets`，密码为原始值 |
| `DATAPHIN_ACCESS_KEY_ID`、`DATAPHIN_ACCESS_KEY_SECRET`（启用时） | `cdc-manager-secrets`，在 stringData 中追加真实值 |
| `FEISHU_WEBHOOK_URL`、`FEISHU_WEBHOOK_SECRET`（启用时） | `cdc-manager-secrets`；Webhook URL 含机器人 token，不能当普通公开 endpoint |
| Connect 使用的 OSS/S3 静态存储凭据（确需时） | `connect-storage-credentials`；凭据名和机制以实际 Sink 为准 |

不要在 ConfigMap 和 Secret 重复配置同一个 key，避免 envFrom 来源遮蔽。不要新增 `MYSQL_PASSWORD` 等应用不读取的参数来替代 `MYSQL_DSN`。ConfigMap 参数也可能被 Kite 历史保存，导入前仍应检查 URL 是否含 userinfo、token 或其他凭据。

## 5. 生效与验收

- 第一次部署：先审核 ConfigMap 与 Secret，再启动 manager，检查真实下游连接/权限/schema 及业务，不以 `/health` 或对象存在替代全链路验收。
- 已运行容器通过环境变量获取的 ConfigMap/Secret 不会自动刷新；按组件维护策略受控重启。manager 仍保持 **1 Pod × 1 进程、Recreate**，不增加副本，不强删失联节点上的 Pod。
- 不因新增 ConfigMap 参数而盲目重启所有组件。涉及 Connect Worker/group/内部 Topic 的变更必须专门审核，避免位点和任务语义变化。
- StarRocks 查询由非空 `STARROCKS_HOST` 启用；`STARROCKS_SYNC_READINESS: "false"` 只关闭就绪同步。启用同步前完成表与权限验收。
- Dataphin 启用前补齐 Secret AK、真实 IDs、模板、网络和运行验收；ERP/告警同样按实际功能验收。部署到 AWS 不意味着应用已支持 MSK 认证或原生 S3。

参考：[当前 Settings](../cdc-manager/app/config.py)、[启动入口](../cdc-manager/run.py)、[Kite 总体部署指导](通过%20Kite%20部署%20AWS%20EKS%20CDC%20组件.md)、[Kite Secret 创建指导](通过%20Kite%20创建%20cdc-manager%20Secret.md)、[Kubernetes ConfigMap](https://kubernetes.io/docs/concepts/configuration/configmap/)。
