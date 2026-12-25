# star-hub-front

StarHub 海外数据接入运营台。技术栈与国内 CDC 控制台对齐：Vue 3 + TypeScript + Ant Design Vue 4 + Pinia + vue-router。

## 开发

```sh
pnpm install
pnpm dev
```

开发端口 `5176`。Vite 将 `/api`、`/health` 代理到当前数据中心 Manager。默认目标为 `VITE_PROXY_TARGET`（`http://127.0.0.1:8080`）。多数据中心列表由 `VITE_REGIONS` 提供，项含 `region`、展示名、Manager 入口。

登录默认走 SSO；本地兜底使用 `/login?local=1`。

接入类型为 CDC 同步、湖仓同步、二三方采集。控制台可新建 CDC 同步与湖仓同步。二三方采集由采集系统调用 Manager 接口创建任务并 push 数据。新建接入不展示 S3 源，任务由后端绑定本区唯一 S3。提交后进入接入审批。一期不做数据标注。

## 构建

```sh
pnpm type-check
pnpm build
```

## 部署

静态产物由 Nginx 托管。一套前端配置多个数据中心；用户角标切换后，同源 `/api/` 与 `/health` 反代到该数据中心独立部署的 `star-hub-manager`。区域、环境、时区由当前 Manager `GET /health` 返回，前端只展示。
