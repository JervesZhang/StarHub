# star-hub-front

StarHub 海外数据接入运营台。技术栈与国内 CDC 控制台对齐：Vue 3 + TypeScript + Ant Design Vue 4 + Pinia + vue-router。

## 开发

```sh
pnpm install
pnpm dev
```

开发端口 `5176`。Vite 将 `/api`、`/health` 代理到 `VITE_PROXY_TARGET`（默认 `http://127.0.0.1:8080`）。

登录默认走 SSO；本地兜底使用 `/login?local=1`。

## 构建

```sh
pnpm type-check
pnpm build
```

## 部署

静态产物由 Nginx 托管，同源反代 `/api/` 与 `/health` 到 `star-hub-manager`。区域与环境由 `GET /health` 返回，前端只展示。
