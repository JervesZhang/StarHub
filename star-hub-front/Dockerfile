# Use the bundled Dockerfile frontend; avoid a separate Docker Hub frontend pull.
ARG NODE_BASE=m.daocloud.io/docker.io/library/node:24-bookworm-slim
ARG NGINX_BASE=m.daocloud.io/docker.io/library/nginx:stable-alpine

FROM ${NODE_BASE} AS builder

ARG PNPM_VERSION=11.21.0
ARG NPM_REGISTRY=https://registry.npmmirror.com
ENV CI=true
WORKDIR /app

RUN npm install --global "pnpm@${PNPM_VERSION}" --registry="${NPM_REGISTRY}"
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml ./
RUN pnpm install --frozen-lockfile --ignore-scripts --registry="${NPM_REGISTRY}"

COPY . .

# Vite variables are compiled in, not read at container startup.
# An empty API base uses the same-origin /api and /health proxies.
ARG VITE_API_BASE=
ARG VITE_AUTH_ENV=PROD
ARG VITE_SQL_QUERY_DOMAIN=
ENV VITE_API_BASE=${VITE_API_BASE} \
    VITE_AUTH_ENV=${VITE_AUTH_ENV} \
    VITE_SQL_QUERY_DOMAIN=${VITE_SQL_QUERY_DOMAIN}
# Vite generates auto-import/component declarations required by vue-tsc.
RUN pnpm run build-only && pnpm run type-check

FROM ${NGINX_BASE} AS runtime

# The official entrypoint renders this template at startup. Limit substitution
# so Nginx variables such as $host and $uri stay intact.
ENV CDC_API_UPSTREAM=http://cdc-manager:8080 \
    NGINX_ENVSUBST_FILTER=^CDC_API_UPSTREAM$
COPY deploy/docker-nginx.conf.template /etc/nginx/templates/default.conf.template
COPY --from=builder /app/dist /usr/share/nginx/html

EXPOSE 80
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD wget -q -O /dev/null http://127.0.0.1/healthz || exit 1

CMD ["nginx", "-g", "daemon off;"]
