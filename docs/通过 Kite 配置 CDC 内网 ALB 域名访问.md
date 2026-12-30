# 通过 Kite 配置 CDC 内网 ALB 域名访问

> **部署对象**　本文针对原 cdc-manager 系列及其配套资源。部署 StarHub 时请分别核对 star-hub-manager / star-hub-front 镜像、区域时区、服务名、DAG 配置桶与执行身份，见[组件权限](./组件对接与账号权限配置指导.md)。共享 Kafka 组件可按对应章节复用。

## 1. 本次采用的资源边界：复用现有 Ingress 网关（方案 C）

你提供的 Kite 截图已显示 Namespace=`rootdata-prod` 下存在以下资源：

| Ingress | Ingress Class | 入口地址 |
| --- | --- | --- |
| `cdc-manager-ingress` | `nginx` | 与前端相同的 AWS ELB 域名 |
| `cdc-manager-front-ingress` | `nginx` | 与后端相同的 AWS ELB 域名 |

这与 **共享负载均衡入口 → 已有 Nginx Ingress Controller → 业务 Service** 的架构一致。本次按方案 C 对齐，之前把方案 A 当作首选不适用于当前已存在的网关入口。Ingress 是声明域名/路径路由的 Kubernetes 资源，真正接收请求并执行规则的是对应的 Ingress Controller。

**不能仅凭 ELB 域名断定它是 ALB 还是 NLB**，也不能由该列表确认 Scheme=internal、TLS 终止位置或资源所有权。平台应在 AWS 控制台核实负载均衡器 Type、Scheme、监听器/Target Group，并在集群核实 `IngressClass.spec.controller`、网关入口 Service 和实际控制器。Class 名称 `nginx` 不等于已确认具体发行版或其注解规范。

| 方案 | AWS 侧 | Kubernetes 侧 | 本次使用 |
| --- | --- | --- | --- |
| **C：已有 Ingress 网关** | 复用平台现有私有入口 LB、证书、监听器、目标注册和 DNS | 维护现有两个 `nginx` Ingress，引用现有业务 Service | **当前方案** |
| A：AWS 外置 ALB 直连业务 Pod | 运维管理 internal ALB、监听器、ACM、两个专用业务 Target Group、安全组、DNS | 两个 TargetGroupBinding，引用业务 Service | 独立替代架构，见第 3–5 节 |
| B：控制器管理业务 ALB | AWS Load Balancer Controller 根据业务 Ingress 创建/调谐 ALB 等资源 | 一个 ALB Class Ingress，引用业务 Service | 独立替代架构，见第 6 节 |

**三种架构按需选择，不叠加到同一 CDC 入口。** 采用 C 时，不为本次接入创建新 ALB、不安装第二套 Ingress Controller、不导入方案 A 的业务 TGB，也不把现有 `nginx` Class 改为 `alb`。平台已有网关可能使用 TGB/LoadBalancer Service 管理入口，那是平台网关的生命周期，不由业务模板重复管理。

方案 A 不是通过 Ingress 再创建一个 ALB；方案 B 的 `alb.ingress.kubernetes.io/load-balancer-name` 不是接管任意既有 ALB 的开关，`group.name` 也不是手工 ALB 的接入参数。

入口模板均放在 `docs/eks/examples`，**不加入 `render.py` 和七阶段 Kite 包**，避免默认生成/提交额外入口资源。默认 Namespace 为 `rootdata-prod`；修改时须同时修改模板中所有 `metadata.namespace`，并与现有 Service 一致。不再创建 Namespace，不改变 manager 单实例/Recreate 或已有污点、ScheduleAnyway 配置。

## 2. 本次现有网关访问链路与 Kite 操作（方案 C）

### 2.1 访问链路

```text
总部浏览器 / 总部前端
  → 私有域名解析 + 专线路由
  → 已有 AWS 私有入口负载均衡器（具体类型由平台确认）
  → 已有 Nginx Ingress Controller 网关入口
    ├─ FRONT_HOST + / → cdc-manager-front Service:80 → front Pod:8080
    │    └─ front Nginx 的 /api/* 同源代理 → cdc-manager Service:8080
    └─ API_HOST + /api → cdc-manager Service:8080 → manager Pod:8080
```

以上是本次要核对的路由目标，**截图未展示 backend/path，不能据此声称现网规则已经全部正确**。Ingress 的 backend 引用同 Namespace 的 Service；Controller 实际如何转发到端点由平台网关实现决定，不把 Ingress 当作独立服务器。

自己的前端继续使用空 `VITE_API_BASE` 和 Nginx 同源代理；API 原路径 `/api/` 不重写。总部前端若由浏览器直接请求 API_HOST，仍需按第 7 节处理跨域与鉴权。Kafka Connect/Schema Registry 的内部 Service DNS 不变，不增加外部入口。

### 2.2 在 Kite 查看并有限编辑现有资源

模板：[cdc-existing-gateway-ingress.example.yaml](eks/examples/cdc-existing-gateway-ingress.example.yaml)。它包含与截图同名的两个独立 Ingress，供规则核对；当前资源已经存在，**不要直接 Apply 精简模板覆盖现有配置**。

1. 选择目标 EKS、Namespace=`rootdata-prod`，打开 Traffic → Ingresses。
2. 分别打开 `cdc-manager-front-ingress` 和 `cdc-manager-ingress`，在详情/YAML 视图保存现有配置用于审核和回滚。截图为 Kite v0.12.2，其他版本的查看/编辑按钮位置可能不同，按实际 UI 操作。
3. 保留 `spec.ingressClassName: nginx`，核对 host 为运维批准的真实域名，不从截图打码内容推断域名。检查现有 annotations、tls、labels 及平台配置来源；若由 Helm/GitOps 管理，应在唯一配置来源修改，Kite 不直接覆盖。
4. 核对下表的 backend 和端口；前端 Service 的 80 转到 Pod 的 8080，后端 Service 与 Pod 都为 8080。manager 示例仅公开 `/api` Prefix，不开放全站点文档端点。

   | Ingress | host | path / pathType | backend Service | Service port |
   | --- | --- | --- | --- | --- |
   | `cdc-manager-front-ingress` | FRONT_HOST | `/` / Prefix | `cdc-manager-front` | **80** |
   | `cdc-manager-ingress` | API_HOST | `/api` / Prefix | `cdc-manager` | **8080** |

5. 不添加剥离 `/api` 的 rewrite。只有运维确认现有规则与批准目标不一致时，才通过 Kite 的编辑资源入口修改获批字段；保留平台已有 TLS/annotations，不直接替换整份示例。**若资源尚未创建**，替换模板两个 host 和 Namespace 后可用 Create Resource 导入；同名已存在时不走默认新建流程。
6. 在 Traffic → Services 核对两个 Service 的 selector、port/targetPort；在详情中检查 EndpointSlice/Ready Pod。查看两个 Ingress 的 Events，并由平台确认 IngressClass 对应的 Controller 已加载规则；仅有 Load Balancer 地址不证明路由/后端已健康。
7. 运维确认两个业务域名指向同一个既有私有入口，并从总部网络检查解析、专线路由、证书、站点及 API。**专线不自动提供私有 DNS 转发**；Private Hosted Zone 与总部 DNS 的连通仍由平台处理。
8. 若出现 404，先核对 Host/path、Class 与控制器路由；若 502/503，检查 Service Ready 端点、端口、NetworkPolicy/安全组以及网关到业务的连通性。TLS/超时问题按平台现有入口配置排查，不通过重建 ALB 或删除 Ingress 试错。

### 2.3 平台入口的核对边界

- 若入口确为 ALB，运维确认其现有 Listener/Target Group 转发到的是 **Ingress 网关入口**，而不是再次为 CDC 两个业务 Pod 创建专用 Target Group；实际 target type、网关 Service 端口和目标注册由平台负责。
- 若入口是 NLB 或其他平台 LB，同样复用既有网关，本业务 Ingress 的 Service backend 不因此改变。
- 入口是否 private/internal、准入网段、TLS 在 LB 还是 Controller 终止、证书续期、可信代理头及请求超时由平台核实；模板不猜测 `tls.secretName`、不添加控制器专属注解。若要求网关终止 TLS，平台须提供其实际证书/配置方式，不能直接套用 ALB 的 ACM 注解。
- 运维应核实实际控制器发行版、维护状态和安全更新来源。若 `IngressClass.spec.controller` 和控制器镜像确认是社区 `ingress-nginx`，官方已宣布于 **2026 年 3 月**停止维护（不再提供版本、缺陷或安全修复）；现有入口能工作不代表仍受维护，应由平台评估受维护替代方案/迁移计划。此提醒不适用于所有名为 `nginx` 的 Class，也不要求业务自行安装第二套控制器。
- manager 仍为 1 Pod × 1 Python 进程、Recreate；不要因配置入口增加 worker、副本或 HPA。Connect、Registry、front 的现有调度和副本要求保持不变。

> 第 3–5 节仅属于方案 A，第 6 节仅属于方案 B。当前使用方案 C，**无需执行下面的 ALB/TGB 创建步骤**；它们作为平台明确更换架构后的独立参考。

## 3. 仅方案 A：运维准备 AWS 资源（非 Kite 操作）

### 3.0 方案 A 的访问链路（直连业务 Pod）

```text
总部/业务网络 → 专线 → 内网 ALB（HTTPS 443）
  ├─ FRONT_HOST，全部站点路径 → front Target Group（ip）
  │    → cdc-manager-front Service:80 对应的 Pod:8080
  │         └─ /api/* → cdc-manager Service:8080
  └─ API_HOST，/api 与 /api/* → manager Target Group（ip）
       → cdc-manager Service:8080 对应的 Pod:8080
```

Service 是 TGB 用于发现端点的 Kubernetes 引用；**ip 模式下 ALB 实际转发到 Pod IP，不是向 ClusterIP 发 HTTP 请求**。不要手工长期维护 Pod IP targets，Pod 重建会换 IP；由控制器自动登记/注销。

自己的前端继续使用空 `VITE_API_BASE` 和 Nginx 同源代理，API 原路径 `/api/` 不重写。总部前端若由浏览器直接请求 API_HOST，仍需按第 7 节处理跨域与鉴权。


### 3.1 入口、网络与证书

1. 创建或复用审批的 **Application Load Balancer，Scheme=internal**，不要建 internet-facing ALB。本模板假定与 EKS/TG 同账号、同 Region、同 VPC 的已验证接入；跨账号/跨 VPC 不直接套用。
2. 普通区域 ALB 选至少两个不同 AZ 的合格子网。工作节点只在一个 AZ 不妨碍此条件，但只有一个 ALB 可用子网时应先补齐；`ScheduleAnyway` 不解决 ALB 子网要求。
3. 确认总部到 ALB 子网的专线路由、回程路由和 NACL，ALB 到 Pod IP 可达（通常 AWS VPC CNI）；不是仅在 AWS 创建 ALB 就自动完成专线连通。
4. ALB 安全组 443 入口只允许批准的总部/业务网段。80 仅在需要 HTTP→HTTPS 重定向时开放相同批准来源，不允许全公网或无边界全内网。
5. ALB 到两个服务的实际目标端口均为 **TCP 8080**。平台按实际节点安全组/Pod 安全组授权 ALB 安全组，并核对 ALB 出站及现有 NetworkPolicy；**前端 Service 的 80 不等于 Pod 的 80**。本 TGB 模板不填写 `networking` 字段，由平台管理安全组，不将它当作自动放通网络的声明。
6. 配置同 Region 的 ACM 证书，覆盖 FRONT_HOST 和 API_HOST，并确保总部客户端信任该证书链。TLS 在 ALB 终止，本示例后端为 VPC 内 HTTP；如要求端到端 TLS，须另行配置应用/代理及 Target Group，不能只修改协议字符串。

### 3.2 创建两个专用 Target Group

不得复用其他应用、其他集群或控制器生成的 TGB 正在管理的 Target Group；本方案由这两个手工 TGB 独占目标注册，避免调谐删除他人的 targets。ALB 可复用，Target Group 要独立。

| 项目 | front Target Group | manager Target Group |
| --- | --- | --- |
| Target type | **IP addresses / ip** | **IP addresses / ip** |
| VPC | 与本接入方案一致的 VPC | 同左 |
| Protocol / 默认 Port | HTTP / **8080** | HTTP / **8080** |
| Health check protocol | HTTP | HTTP |
| Health check port | traffic port | traffic port |
| Health check path | **/healthz**（只查 Nginx） | **/health** |
| Success codes | 200 | 200 |
| TGB serviceRef | `cdc-manager-front:80` | `cdc-manager:8080` |

创建 Target Group 时不手填临时 Pod IP，后续由 TGB 注册。控制台 Target Group 默认端口与注册的 target 端口是不同概念；本方案直接设 8080，与两种 Pod 的实际端口一致。确认两个 Target Group ARN，分别对应模板的 FRONT/MANAGER 占位值。

### 3.3 ALB 监听器与规则

创建 HTTPS:443 监听器并关联证书；默认动作建议固定返回 404，不默认转发 manager。增加以下规则（优先级不与已有规则冲突）：

| Host 条件 | Path 条件 | Forward 动作 |
| --- | --- | --- |
| FRONT_HOST | 全部站点路径 | front Target Group |
| API_HOST | `/api` 与 `/api/*` | manager Target Group |

不对 `/api` 做路径剥离或 rewrite，不默认暴露 manager 的 `/docs`/`/openapi.json`。健康检查直接访问 target，不需要将健康接口开放给外部域名。若当前 ALB 被其他服务使用，先审查既有默认动作、规则、证书与访问边界，不覆盖其配置。

按已批准的长请求/查询超时审查 ALB idle timeout。前端 Nginx 的 960 秒代理超时不会自动改变 ALB 的超时；不得仅以页面可打开完成验收。

### 3.4 DNS

为 FRONT_HOST、API_HOST 创建指向该 internal ALB 的内部 DNS 记录。使用 Route 53 Private Hosted Zone 时，须让总部 DNS 能解析该私有区域；专线不自动提供私有 DNS 转发。平台按现有 DNS 方案配置条件转发/Route 53 Resolver 等，避免为了能解析而将内网域名改为公开入口。

## 4. 仅方案 A：导入 TGB 前的停止门禁

- 运维确认已有 **开源 AWS Load Balancer Controller**、其 admission webhook 和 `targetgroupbindings.elbv2.k8s.aws` CRD 健康；此模板使用 `elbv2.k8s.aws/v1beta1`。不要将它当作 EKS Auto Mode API 模板，也不要由业务自行重复安装控制器。
- 控制器具备读取上述 TG、登记/注销目标的审批 IAM 权限；不是给 manager/front 容器添加 AWS AK。
- Kite 当前用户有该 Namespace 创建/更新 TGB 的授权；TGB 可影响 AWS Target Group，必须审查 ARN 归属和资源权限，不授予业务 cluster-admin。
- 两个既有 Service 和对应 EndpointSlice/Ready Pod 已存在；manager 保持 1 Pod × 1 Python 进程，front 按当前副本配置。
- 两个 TG 的 `targetType` 确为 ip，且没有其他所有者；ALB、安全组、监听规则与 DNS 已准备好。

CRD 未安装时 Apply 会提示 kind 无匹配；IAM/webhook 问题也不能通过删除 Namespace、临时给应用明文密钥解决。平台自行安装/维护控制器，本次只提供业务资源模板。

## 5. 在 Kite 导入方案 A

模板：[cdc-external-alb-targetgroupbindings.example.yaml](eks/examples/cdc-external-alb-targetgroupbindings.example.yaml)。

1. 选择目标 EKS、Namespace=`rootdata-prod`；自定义 Namespace 时同时修改两份对象。
2. 打开 Create Resource，将模板粘贴到 YAML 编辑器。
3. 将 `REPLACE_FRONT_TARGET_GROUP_ARN`、`REPLACE_MANAGER_TARGET_GROUP_ARN` 分别替换为运维批准的真实 ARN，不互换；`serviceRef.port` 保持 **前端 80、后端 8080**。
4. 核对恰好两个 `TargetGroupBinding` 对象，无 Ingress/Namespace/Secret/LoadBalancer Service，确认所有占位值已替换后 Apply。
5. 在 Kite 的自定义资源列表查 TGB（列表位置随版本变化），观察 Events、控制器错误和 `observedGeneration` 等状态；不要臆造 `Ready=True` 条件。若 Kite 未展示该 CRD，交由平台通过已有管理入口核验。
6. 在 AWS Target Groups 的 Targets 页检查当前 Ready Pod 对应的 IP:8080 是否登记并 healthy；manager 通常 1 个、front 通常 2 个，以实际 Ready 端点为准。注册成功不等于健康检查/业务成功。
7. 从总部实际网络验 HTTPS 证书、DNS、站点及 API；未携带有效凭据的受保护 API 应被拒绝，合法凭据仍需业务权限。

不要为了显示正常反复删除 TGB：删除可能注销目标，造成流量中断；本方案的卸载/回滚要先审查 ALB 规则和 target 注册影响。前端滚动更新时应由平台评估 target health readiness gate，不能只以 Kubernetes Ready 声称零中断，也不要自行覆盖平台 Namespace 标签。

## 6. 仅在改用控制器管理 ALB 时导入 Ingress（方案 B）

模板：[cdc-internal-alb-ingress.example.yaml](eks/examples/cdc-internal-alb-ingress.example.yaml)。这是控制器管理业务 ALB 的独立替代模板，**不是手工 ALB 的绑定模板**。

运维明确授权控制器创建/拥有 ALB 后，替换所有 `REPLACE_*` 字段：实际 IngressClass、**新建控制器所属 ALB 名称（不超过 32 字符）**、两个不同 AZ 子网、同 Region ACM ARN、批准来源 CIDR、两个 host 和 Namespace。保持 `scheme: internal`、`target-type: ip`、HTTPS 与原路径。通过 Kite Create Resource 单独 Apply，等待控制器生成 ALB 地址，再配置内部 DNS。

一个 Ingress 配置两个 host，前端 `/` 指向 `cdc-manager-front:80`，API `/api` 指向 `cdc-manager:8080`。不使用跨团队共享 IngressGroup，也不为两个 Service 分别创建 LoadBalancer。

该备选的两个 TG 统一使用 `/health` 健康检查：后端直接响应，前端转发到 manager，因此前端 target 健康还依赖 manager；与方案 A 的前端独立 `/healthz` 检查不同。不可直接在两种方案之间切换所有权，必须按平台迁移/回滚计划处理。

## 7. 多前端接入与生产上线门禁

- 当前后端 `app/main.py` 的 CORS 是代码写死 `allow_origins=["*"]`，**还没有 ConfigMap 可配置的来源列表**。总部浏览器直连 API 域名时，应先实现来源白名单配置并验预检、Authorization 和认证流程；随意增加一个 CORS 环境变量不会生效。本次入口模板不修改鉴权/跨域代码，不把它表述为已完成生产安全验收。
- 总部服务端代理调用可避免浏览器直连跨域，但仍须鉴权和权限控制。保持 `AUTH_ENABLED=true`，不因为有专线就关闭登录，也不能只信任自定义操作人请求头。
- 自己的前端保留空 `VITE_API_BASE`，无需为外部域名重建它；如果改变 Vite 编译期 API 配置才需重建镜像，ConfigMap 不能修改已编译的 Vite 变量。
- 当前前端 Nginx 以 `$scheme` 设置 `X-Forwarded-Proto`，ALB TLS 终止后它收到 HTTP，可能覆盖外层 HTTPS 信息；需要 HTTPS 感知时由平台审核可信代理链，不能盲目信任外来转发头。入口域名不是完整 SSO 接入验收。
- Kafka Connect、Schema Registry 不加入此入口，保持集群内部 Service 访问；不要把管理接口一并暴露到总部网络。
- manager 的受控单实例维护仍可能产生暂停窗口；增加入口资源不是增加 manager 副本的理由。

## 8. 官方核对依据

- [Kubernetes Ingress](https://kubernetes.io/docs/concepts/services-networking/ingress/)：Ingress 是路由资源，需要对应的 Controller；Class 和实际控制器应分别核实。
- [社区 Ingress NGINX 退役公告](https://kubernetes.io/blog/2025/11/11/ingress-nginx-retirement/)：2026 年 3 月停止维护的范围是社区 `ingress-nginx` 项目，不可仅凭 Class 名称套用到其他实现。

- [AWS Load Balancer Controller：TargetGroupBinding](https://kubernetes-sigs.github.io/aws-load-balancer-controller/latest/guide/targetgroupbinding/targetgroupbinding/) 与 [官方源码文档](https://github.com/kubernetes-sigs/aws-load-balancer-controller/blob/main/docs/guide/targetgroupbinding/targetgroupbinding.md)：使用 Kubernetes Service 管理既有 AWS Target Group 的 targets；平台须按实际已安装版本验收。
- [TGB API spec](https://kubernetes-sigs.github.io/aws-load-balancer-controller/latest/guide/targetgroupbinding/spec/)：serviceRef.port 是 ServicePort，ip targets 使用 Pod 端点，networking 为可选字段。
- [ALB Ingress 注解](https://kubernetes-sigs.github.io/aws-load-balancer-controller/latest/guide/ingress/annotations/)：scheme、target-type、subnets、ACM、监听器和访问控制。
- [AWS ALB 子网](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/application-load-balancers.html#subnets-load-balancer)：普通区域 ALB 的可用区/子网条件。
- [Route 53 到 ELB 的域名配置](https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/routing-to-elb-load-balancer.html) 和 [混合网络 DNS](https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/resolver.html)。

完成定义：本次方案 C 的两个 Ingress 规则被现有 Controller 加载、Service Ready 端点与路由正确、平台入口健康、专线 DNS/路由/证书/访问控制通过、总部与本地前端业务/鉴权验收完成，并纳入平台唯一配置来源。若改用 A/B，还需检查对应 TG healthy 和目标注册/注销。仅在 Kite Apply 成功或看到 Load Balancer 地址不等于入口上线完成。
