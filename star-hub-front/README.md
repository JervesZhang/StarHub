# star-hub-front

StarHub 海外数据接入运营台。技术栈与国内 CDC 控制台对齐：Vue 3 + TypeScript + Ant Design Vue 4 + Pinia + vue-router。

## 开发

```sh
pnpm install
pnpm dev
```

开发端口 `5176`。未配置 `VITE_REGIONS` 时，Vite 将 `/api`、`/health` 代理到 `VITE_PROXY_TARGET`（默认 `http://127.0.0.1:8080`）。多数据中心列表由 `VITE_REGIONS` 提供，项含 `region`、展示名、Manager 入口；切换后前端直连该 Manager。

登录默认走 SSO；本地兜底使用 `/login?local=1`。

接入类型为 CDC 同步、湖仓同步、二三方采集。控制台可新建 CDC 同步与湖仓同步。二三方采集由采集系统调用 Manager 接口创建任务并 push 数据。新建接入不展示 S3 源，任务由后端绑定本区唯一 S3。提交后进入接入审批。一期不做数据标注。

## 构建

```sh
pnpm build
```

`build` 先运行 Vite，生成自动导入和组件类型声明，再执行 TypeScript 类型检查；任一步失败都会使构建失败。首次克隆时使用这个完整流程，避免并行类型检查早于声明生成。声明文件仍由插件生成并保持 Git 忽略。

声明已生成后，可用 `pnpm type-check` 单独检查类型。

## 部署

使用根目录 Dockerfile 构建时，可通过构建参数 `VITE_REGIONS` 指定数据中心列表。单中心同源代理默认指向 `http://star-hub-manager:8080`，可用容器环境变量 `CDC_API_UPSTREAM` 覆盖。

静态产物由 Nginx 托管。一套前端配置多个数据中心；用户角标切换后，前端直连该数据中心独立部署的 `star-hub-manager`。区域、时区由当前 Manager `GET /health` 返回，前端只展示。
