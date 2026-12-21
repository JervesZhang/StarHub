# CDC 前端本地联调配置；变量均可在 make 命令中覆盖。
FRONTEND_HOST ?= 127.0.0.1
FRONTEND_PORT ?= 5175

# 测试站点的 /cdc-api 由 CDC 前端 Nginx 转发到正式 CDC 后端。
TEST_BACKEND_URL ?= https://rootdata.luteos.site
TEST_BACKEND_PREFIX ?= /cdc-api

# CDC 当前只有正式后端。
PROD_BACKEND_URL ?= https://bigdatacdc-manager-cn.luteos.com
PROD_BACKEND_PREFIX ?=

.PHONY: dev-test dev-prod

# 使用测试站点的 CDC API 代理启动，最终仍访问正式 CDC 后端。
dev-test:
	VITE_AUTH_ENV=DEV \
	VITE_API_BASE= \
	VITE_PROXY_TARGET="$(TEST_BACKEND_URL)" \
	VITE_PROXY_PREFIX="$(TEST_BACKEND_PREFIX)" \
	corepack pnpm exec vite --host "$(FRONTEND_HOST)" --port "$(FRONTEND_PORT)"

# 直接代理到正式 CDC 后端启动。
dev-prod:
	VITE_AUTH_ENV=PROD \
	VITE_API_BASE= \
	VITE_PROXY_TARGET="$(PROD_BACKEND_URL)" \
	VITE_PROXY_PREFIX="$(PROD_BACKEND_PREFIX)" \
	corepack pnpm exec vite --host "$(FRONTEND_HOST)" --port "$(FRONTEND_PORT)"
