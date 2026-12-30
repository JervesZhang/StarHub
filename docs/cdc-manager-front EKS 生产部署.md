# cdc-manager-front EKS / Kite 生产部署

> **部署对象**　本文针对原 cdc-manager 系列及其配套资源。部署 StarHub 时请分别核对 star-hub-manager / star-hub-front 镜像、区域时区、服务名、DAG 配置桶与执行身份，见[组件权限](./组件对接与账号权限配置指导.md)。共享 Kafka 组件可按对应章节复用。

本次在已有 EKS 和 Namespace 中部署前端；与 [Kite 主部署指导](通过%20Kite%20部署%20AWS%20EKS%20CDC%20组件.md) 共用渲染脚本和安装顺序。后端参考 [cdc-manager EKS 生产部署](cdc-manager%20EKS%20生产部署.md)。

## 1. 本次部署基线

- 前端：Deployment，默认 **2 副本**，普通 ClusterIP Service，端口 **80 → Pod 8080**。
- 独立非敏感配置：`cdc-manager-front-config` ConfigMap；不包含后端 Secret，不给前端传数据库或登录签名密钥。
- Namespace：默认 `rootdata-prod`，统一通过 `CDC_NAMESPACE` / `render.py --namespace` 配置。
- 四个服务的 AZ 分布均采用 `ScheduleAnyway`；前端节点反亲和是 preferred，优先分散到不同节点。Connect/Registry 的节点反亲和仍是 required，manager 仍为 1 Pod × 1 进程/Recreate。
- 所有四个服务与 Topic Job 保留 `role=rootdata:NoSchedule` toleration。
- 不自动创建公网 LoadBalancer、Ingress、证书或 SSO；正式入口由平台批准并接入已有私有网关。

## 2. 镜像必须符合根路径方案

当前前端目录存在两套 Dockerfile，**不是可互换的发布产物**：

| 构建来源 | 静态文件/浏览器路由 | 本次模板是否直接匹配 |
| --- | --- | --- |
| `cdc-manager-front/Dockerfile` | 静态文件在 `/usr/share/nginx/html`，站点根路径 `/`，`VITE_API_BASE` 为空 | 是，本次基线 |
| `cdc-manager-front/deploy/Dockerfile` | 通常 `/cdc/`、`/cdc-api`，已有外部后端方案 | 否，需要独立子路径适配，不能直接替换本次镜像 |

已有符合第一行基线的镜像可以直接使用，不强制重新构建。镜像提供方需确认静态文件、Nginx 可执行文件/模块/MIME 文件、实际构建参数和 UID 101 读取权限，生产推荐固定 digest。

Vite 参数编译进静态 JS，向运行中 Pod 添加 `VITE_API_BASE` 不会修改已构建产物。本模板直接用 `nginx -c /etc/cdc-manager-front/nginx.conf -g 'daemon off;'` 启动，绕过镜像原入口及 envsubst；上游地址以挂载的 ConfigMap 为准，镜像的 `CDC_API_UPSTREAM` ENV 不参与本次配置。

如果没有匹配的镜像，可在获批 CI 上构建（不是在 EKS 节点上构建）：


```powershell
docker build -t "<实际前端仓库>:<获批版本>" --build-arg VITE_API_BASE= --build-arg VITE_AUTH_ENV=PROD ./cdc-manager-front
if ($LASTEXITCODE -ne 0) { throw "前端镜像构建失败：$LASTEXITCODE" }
# 按平台 CI/ECR 权限与流程推送，不在这里填写 AWS 长期密钥。
```

不读取/复制本地 `.env.local`；不要把后端密码、Token 或 AK 作为 Vite build-arg。

### 2.1 国内构建源与语法前端超时

根目录前端 Dockerfile 默认 `NODE_BASE=m.daocloud.io/docker.io/library/node:24-bookworm-slim`、`NGINX_BASE=m.daocloud.io/docker.io/library/nginx:stable-alpine`，npm 默认 `https://registry.npmmirror.com`，均支持 build-arg 覆盖。已删除 `# syntax=docker/dockerfile:1`，使用 BuildKit 自带前端；不要仅换 Node/Nginx 镜像而保留旧 syntax 指令，否则构建仍会先访问 Docker Hub。

Linux 旧归档的一次性备份、移除指令与显式国内源构建命令，见 [前端 README 构建排障](../cdc-manager-front/README.md#linux-构建机仍使用旧归档时)。`deploy/Dockerfile` 同步更换其 Node 22/Nginx 代理来源，但保持 ACK 子路径语义，不作为本 EKS 根路径方案的替代产物。

第三方公共镜像代理有白名单、缓存与限流；应在实际构建机分别拉取并验收，不宣称所有标签一直可用。生产将基础镜像与最终镜像同步到审批仓库并固定 digest；pnpm/依赖下载仍需批准的软件源与出口网络。本次不修改前端业务、锁文件、API 代理或 EKS Service。

## 3. PowerShell：追加镜像变量并生成新包

在原有 CONNECT_IMAGE、SCHEMA_REGISTRY_IMAGE、KAFKA_ADMIN_IMAGE、CDC_MANAGER_IMAGE、KAFKA_BOOTSTRAP 基础上增加：


```powershell
$env:CDC_MANAGER_FRONT_IMAGE = '<实际前端镜像仓库>:<获批版本>'  # 或 @sha256:<真实digest>
$env:CDC_NAMESPACE = 'rootdata-prod'
```

地址必须替换成实际已推送、获批且节点可拉取的前端镜像，本文不虚构前端 ECR 仓库/tag。按照 [Kite 主指导第3.3节](通过%20Kite%20部署%20AWS%20EKS%20CDC%20组件.md) 重新渲染到新目录并 prepare；旧包不会自动增加前端。

新包共 **七个编号阶段、九个 YAML 文件、27 个资源**，不含 Secret；已有 Namespace 时跳过 01。新增：

| 文件 | 导入时机 | 对象 |
| --- | --- | --- |
| `02-base.yaml` | 第2阶段 | 新增 `cdc-manager-front` ServiceAccount，base 共5个 SA + 3个 ConfigMap |
| `02-cdc-manager-front-config.yaml` | 第2阶段，在前端前 | 独立 Nginx ConfigMap |
| `07-cdc-manager-front.yaml` | manager 验收后 | Service + Deployment + PDB，不含 ConfigMap |

## 4. Service 互联：符合四服务预期


```text
浏览器 -> 私有入口 -> cdc-manager-front Service:80 -> 前端 Nginx
                         /api/、/health -> cdc-manager Service:8080
                         manager -> kafka-connect Service:8083
                         manager -> schema-registry Service:8081
                         Connect -> schema-registry Service:8081
```

其中 manager 的配置保持：


```yaml
KAFKA_CONNECT_URL: "http://kafka-connect.rootdata-prod.svc.cluster.local:8083"
SCHEMA_REGISTRY_URL: "http://schema-registry.rootdata-prod.svc.cluster.local:8081"
```

Connect 的两个 Avro Converter 也使用普通 `schema-registry` Service。前端 Nginx 的两处 `proxy_pass` 都指向普通 `cdc-manager` Service；不指向后端 Pod IP，也不调用现网外部后端。不要给 proxy_pass 追加尾部 `/`，否则可能移除后端原有 `/api/` 前缀。

Connect/Registry 实例自己的广播地址仍使用对应 Headless Service 下的**每 Pod DNS**；共享 Service 面向调用者，不能代替内部定向转发地址。AZ 调度偏好不改变 Service 名称、端口或 DNS。

浏览器只访问前端入口，不访问 `*.svc.cluster.local`。前端 Nginx在集群内代理 API；Kite 能看到 Service 并不代表用户电脑能直接打开 ClusterIP。

## 5. 在 Kite 可视化创建 / Resource 导入

1. 选择实际集群和 `rootdata-prod`（或统一配置的 Namespace）；已有 Namespace 不再次导入。
2. 在 ServiceAccounts 确认 `cdc-manager-front`。首次部署从更新后的 02-base 导入；已有 base 不用全文件覆盖平台 SA/ConfigMap，只创建缺失的前端 SA。
3. Create Resource → YAML Configuration：导入审核后的 `02-cdc-manager-front-config.yaml`，确认两处后端 Service DNS 和 Namespace。已有同名、已验收 ConfigMap 时复用，不覆盖线上配置。
4. manager Service 存在、唯一后端 Pod Ready、接口/数据库/登录验收通过后，导入 `07-cdc-manager-front.yaml`。
5. 在 Deployments 中确认前端 2 副本；Pod YAML 为 `ScheduleAnyway`、正确 image、配置卷、UID 101、端口8080、探针 `/healthz`；在 Services 中确认80端口和两个就绪端点。
6. 在每个前端 Pod Terminal 检查（实际镜像须带 shell/wget；没有时使用平台批准的诊断方式）：


```sh
nginx -t -c /etc/cdc-manager-front/nginx.conf
wget -qO- http://127.0.0.1:8080/healthz
wget -qO- http://127.0.0.1:8080/health
```

`/healthz` 只检测 Nginx，不证明后端/数据库可用；`/health` 是代理后的 manager 健康接口，也不代表完整业务验收。还要通过批准入口验登录、任务列表、权限、接入与 API 返回，刷新 Vue 深链接不能404，缺失 assets 不能返回 SPA HTML。

## 6. 访问入口与变更

本次 Kite 已存在 `cdc-manager-front-ingress` / `cdc-manager-ingress`，Class 为 `nginx` 且共享入口地址，按 [Kite 内网 ALB 域名接入指导](通过%20Kite%20配置%20CDC%20内网%20ALB%20域名访问.md) 的方案 C 复用现有网关，核对前端 backend 为 `cdc-manager-front:80`、后端为 `cdc-manager:8080`。不创建新 ALB/业务 TGB、不将 Class 改为 `alb`；已有资源先审核并仅编辑获批字段，不用精简示例覆盖现有 TLS/annotations。ALB/NLB 类型、私有属性及实际控制器由平台确认。A/B 为独立替代架构，入口模板不进入默认 Kite 包。

- 正式入口：平台私有 TLS Ingress/网关指向 `cdc-manager-front:80`，站点根路径部署；保留 `/api/` 原路径，不自动增加 rewrite 或绕过后端鉴权。
- 外部 TLS 网关须按平台规则传递并校验代理头；本 Nginx使用其自身 `$scheme` 设置后端 X-Forwarded-Proto，不据此声称公网 TLS/可信代理已配置。需要外部 HTTPS感知时由平台审核完整转发链。
- 临时访问可使用受控本机终端：


```powershell
kubectl -n $env:CDC_NAMESPACE port-forward service/cdc-manager-front 18082:80
# 终端保持运行，浏览器访问 http://127.0.0.1:18082/
```

- ConfigMap 更新不会自动触发 Deployment rollout，运行中的 Nginx 也不会自动 reload。按审批更新配置来源并对前端做受控滚动；更换挂载文件不等于进程已生效。不要重贴旧07覆盖新镜像/资源配置。
- 前端可多副本，**不代表 manager 可以扩为多副本**；两个前端共享同一个后端 Service。
- 本文仅新增本地清单和指导，不代表 ECR镜像已构建/拉取验收，或 EKS资源已创建。

## 7. 官方核对依据

- [Kubernetes Pod Topology Spread Constraints](https://kubernetes.io/docs/concepts/scheduling-eviction/topology-spread-constraints/)
- [Nginx command-line parameters](https://nginx.org/en/docs/switches.html)
- [Vite Env Variables and Modes](https://vite.dev/guide/env-and-mode)
