# CDC 前端部署

部署结构与 `rootdata-web-assets/deploy` 一致：Jenkins 构建镜像、推送 ACR、生成 K8s 清单、经堡垒机发布到 ACK。

## 默认路由

- 前端：`/cdc/`
- 后端 API：浏览器访问同域 `/cdc-api`
- 测试后端：`http://8.138.230.248:8080`
- 生产后端：`https://bigdatacdc-manager-cn.luteos.com`
- 测试域名：`rootdata.luteos.site`
- 生产域名：`rootdata.luteos.com`

ACK Ingress 将 `/cdc`、`/cdc-api` 都转到 `rootdata-cdc-frontend-service:80`。前端 Nginx 再把 `/cdc-api/` 反向代理到外部后端，并移除该前缀：

```text
测试：/cdc-api/api/v1/tasks → http://8.138.230.248:8080/api/v1/tasks
生产：/cdc-api/api/v1/tasks → https://bigdatacdc-manager-cn.luteos.com/api/v1/tasks
```

这样浏览器保持同源请求，不需要 CDC 后端额外配置 CORS。Jenkins 根据 `TARGET_ENV` 在构建镜像时选择后端地址；前端 `VITE_API_BASE` 始终为 `/cdc-api`。测试发布前需确认 ACK 前端 Pod 能连接测试后端的 `8.138.230.248:8080`。

## Jenkins

1. 新建 Pipeline 任务。
2. 使用 `deploy/jenkins/cdc-frontend-pipeline.groovy`。
3. 确认凭据存在：
   - `codeup`：拉取代码。
   - `ali-harbor`：推送 ACR。
   - `lute-k8s-master`：SSH 登录堡垒机。
4. 选择 `BRANCH`、`TARGET_ENV` 后构建。Pipeline 使用粘贴的脚本，仓库脚本更新后需同步到 Jenkins 任务配置。

## 国内基础镜像与构建网络

`deploy/Dockerfile` 不再通过 syntax 指令下载外部 Dockerfile 前端；默认 `NODE_BASE=m.daocloud.io/docker.io/library/node:22-slim`、`NGINX_BASE=m.daocloud.io/docker.io/library/nginx:alpine`。两项均可通过 `--build-arg` 覆盖为已审批的内部镜像，Node 主版本及原 ACK 路由/发布行为保持不变。

`deploy/.npmrc.docker` 已使用国内 npm 软件源。本次只改变基础镜像拉取方式，不改变 Corepack/pnpm 安装流程；Corepack 的 pnpm 自举下载仍需构建容器网络可达，不能因配置了 npm 源就认定全部依赖离线。第三方公共镜像代理存在白名单/限流，生产建议同步到内部镜像仓库、固定 digest 并扫描。根路径 EKS 镜像使用根目录 Dockerfile，不能直接套用本目录的 `/cdc/` + `/cdc-api` 产物。

## 本地镜像验证

```bash
docker build \
  --build-arg BUILD_ENV=test \
  --build-arg VITE_BASE_PATH=/cdc/ \
  --build-arg VITE_API_BASE=/cdc-api \
  --build-arg CDC_API_UPSTREAM=http://8.138.230.248:8080 \
  --build-arg CDC_API_HOST=8.138.230.248 \
  -t rootdata-cdc-frontend:local \
  -f deploy/Dockerfile \
  .

docker run --rm -p 8080:80 rootdata-cdc-frontend:local
curl -I http://127.0.0.1:8080/cdc/
curl http://127.0.0.1:8080/healthz
```
