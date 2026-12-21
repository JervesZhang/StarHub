# cdc-web

This template should help get you started developing with Vue 3 in Vite.

## Recommended IDE Setup

[VS Code](https://code.visualstudio.com/) + [Vue (Official)](https://marketplace.visualstudio.com/items?itemName=Vue.volar) (and disable Vetur).

## Recommended Browser Setup

- Chromium-based browsers (Chrome, Edge, Brave, etc.):
  - [Vue.js devtools](https://chromewebstore.google.com/detail/vuejs-devtools/nhdogjmejiglipccpnnnanhbledajbpd)
  - [Turn on Custom Object Formatter in Chrome DevTools](http://bit.ly/object-formatters)
- Firefox:
  - [Vue.js devtools](https://addons.mozilla.org/en-US/firefox/addon/vue-js-devtools/)
  - [Turn on Custom Object Formatter in Firefox DevTools](https://fxdx.dev/firefox-devtools-custom-object-formatters/)

## Type Support for `.vue` Imports in TS

TypeScript cannot handle type information for `.vue` imports by default, so we replace the `tsc` CLI with `vue-tsc` for type checking. In editors, we need [Volar](https://marketplace.visualstudio.com/items?itemName=Vue.volar) to make the TypeScript language service aware of `.vue` types.

## Customize configuration

See [Vite Configuration Reference](https://vite.dev/config/).

## Project Setup

```sh
pnpm install
```

### Compile and Hot-Reload for Development

```sh
pnpm dev
```

### Type-Check, Compile and Minify for Production

```sh
pnpm build
```

### Lint with [ESLint](https://eslint.org/)

```sh
pnpm lint
```

## Docker 镜像（独立部署）

Dockerfile 默认使用国内代理/软件源，可通过 build-arg 覆盖：

| 参数 | 默认值 |
| --- | --- |
| `NODE_BASE` | `m.daocloud.io/docker.io/library/node:24-bookworm-slim` |
| `NGINX_BASE` | `m.daocloud.io/docker.io/library/nginx:stable-alpine` |
| `NPM_REGISTRY` | `https://registry.npmmirror.com` |

不再使用 `# syntax=docker/dockerfile:1`，避免构建前额外从 Docker Hub 拉取语法前端；仍使用 BuildKit 自带前端。Node/pnpm 版本、构建步骤、同源 API 和运行方式不因镜像源变更而改变。


在仓库根目录构建，使用前端自身目录作为构建上下文：

```sh
docker build -t cdc-manager-front:local ./cdc-manager-front
```

后端按 `cdc-manager/README.md` 启动并加入 `cdc-network` 后，运行前端：

```sh
docker run -d --name cdc-manager-front --network cdc-network -p 8081:80 -e CDC_API_UPSTREAM=http://cdc-manager:8080 cdc-manager-front:local
```

浏览器访问 `http://localhost:8081/`。默认在站点根路径部署；Vue Router 深链接由 Nginx 回退到 `index.html`。

- Node 24 + pnpm 构建并执行类型检查，最终镜像仅包含 Nginx 和 `dist` 静态产物，不包含 Node 或 `node_modules`。
- 默认 `VITE_API_BASE` 为空，通过同源 `/api/` 和 `/health` 代理后端，避免浏览器直连容器地址。
- `CDC_API_UPSTREAM` 是**运行时**环境变量，填写协议、主机和端口，**不要添加尾部斜杠或路径前缀**。默认 `http://cdc-manager:8080`，需要容器启动时该主机名可解析；更改地址后重新创建容器。访问宿主机后端时可用 `http://host.docker.internal:8080`（Docker Desktop）。
- `VITE_API_BASE`、`VITE_AUTH_ENV`（默认 `PROD`）、`VITE_SQL_QUERY_DOMAIN` 是**构建时**参数，用 `docker build --build-arg KEY=value` 指定；`docker run -e VITE_...` 不会改变已编译的前端。
- 本地 `.env*`、`.npmrc` 不参与构建。依赖使用锁文件；下载源默认 `https://registry.npmmirror.com`，可用 `--build-arg NPM_REGISTRY=<批准的软件源URL>` 覆盖，pnpm 版本可通过 `PNPM_VERSION` 覆盖。
- 健康检查 `/healthz` 只检查 Nginx；`/health` 会转发到后端。
- 现有 ACK/Jenkins 的 `deploy/Dockerfile` 同步移除外部 syntax 指令并改用国内 Node 22/Nginx 基础镜像代理，可用 `NODE_BASE` / `NGINX_BASE` 覆盖；原构建、路由和发布配置保持不变。需要 `/cdc/` 子路径及 `/cdc-api` 代理时继续使用 `deploy/README.md` 中的部署方式。

### Linux 构建机仍使用旧归档时

如果日志仍显示第1行 `# syntax=docker/dockerfile:1`，说明服务器上的 Dockerfile 尚未更新。`NODE_BASE` / `NGINX_BASE` 参数不能替换这份语法前端镜像，必须先移除该指令。进入包含前端 Dockerfile 的源码目录，然后整块执行（不在交互 Shell 打开 `set -e`，避免失败时退出终端）：

```bash
set +e
cp -p ./Dockerfile "./Dockerfile.bak.$(date -u +%Y%m%d%H%M%S)" \
&& sed -i '1{/^# syntax=docker\/dockerfile:/d;}' ./Dockerfile \
&& docker build --progress=plain \
  --build-arg NODE_BASE=m.daocloud.io/docker.io/library/node:24-bookworm-slim \
  --build-arg NGINX_BASE=m.daocloud.io/docker.io/library/nginx:stable-alpine \
  --build-arg NPM_REGISTRY=https://registry.npmmirror.com \
  -t cdc-manager-front:local .
```

此命令针对根目录 Dockerfile，保持根路径 `/` 与同源 API。不要使用 ACK 的 `deploy/Dockerfile` 代替这份 EKS 基线；ACK 的默认 Node 标签及页面路由不同。

可先单独 `docker pull` 表中两个镜像，确认当前构建机出口与镜像代理允许拉取。DaoCloud 是第三方公共代理，具有白名单、限流与缓存规则，不承诺每个标签/每台机器一直可用；生产应扫描后同步到自己的可信镜像仓库并固定 digest。国内基础镜像不会让构建完全离线：pnpm/npm 下载仍需访问软件源，锁文件里的显式 URL、Git 来源或包自身下载也可能访问其它域名。不要修改锁文件来盲目绕过依赖验证。

若再次出现外部语法前端下载，检查是否构建了其它 Dockerfile，或 CI 通过 `--build-arg BUILDKIT_SYNTAX=...` 覆盖；不要以关闭 BuildKit/TLS 作为默认修复。

核对依据：[DaoCloud 镜像代理](https://github.com/DaoCloud/public-image-mirror)、[Dockerfile frontend](https://docs.docker.com/build/buildkit/frontend/)。
