# Use the bundled Dockerfile frontend; avoid a separate Docker Hub frontend pull.
# Only image sources change; keep the existing ACK subpath delivery behavior.
ARG NODE_BASE=m.daocloud.io/docker.io/library/node:22-slim
ARG NGINX_BASE=m.daocloud.io/docker.io/library/nginx:alpine

# ── 构建阶段 ──────────────────────────────────────────────────────
FROM ${NODE_BASE} AS builder

ARG BUILD_ENV=prod
ARG VITE_BASE_PATH=/cdc/
ARG VITE_API_BASE=/cdc-api
ARG VITE_SQL_QUERY_DOMAIN=
ARG CDC_API_UPSTREAM=https://bigdatacdc-manager-cn.luteos.com
ARG CDC_API_HOST=bigdatacdc-manager-cn.luteos.com

ENV PNPM_HOME=/pnpm
ENV PATH="${PNPM_HOME}:${PATH}"
ENV CI=true
ENV VITE_API_BASE=${VITE_API_BASE}
ENV VITE_SQL_QUERY_DOMAIN=${VITE_SQL_QUERY_DOMAIN}

WORKDIR /app

RUN corepack enable && corepack prepare pnpm@10.16.0 --activate

# 先安装依赖，业务源码变化时复用依赖缓存。
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml ./
COPY deploy/.npmrc.docker .npmrc
RUN pnpm fetch && pnpm install --offline --frozen-lockfile --ignore-scripts

COPY . .

# Vite CLI 注入基础路径；BUILD_ENV 作为 mode，支持 test / prod。
RUN case "${BUILD_ENV}" in \
      dev|test|prod) ;; \
      *) echo "未知 BUILD_ENV: ${BUILD_ENV}，应为 dev、test 或 prod" && exit 1 ;; \
    esac && \
    case "${VITE_BASE_PATH}" in \
      /*/) ;; \
      *) echo "VITE_BASE_PATH 必须以 / 开头和结尾" && exit 1 ;; \
    esac && \
    pnpm exec vite build --mode "${BUILD_ENV}" --base "${VITE_BASE_PATH}" && \
    pnpm run type-check

# ── 运行阶段 ──────────────────────────────────────────────────────
FROM ${NGINX_BASE}

# nginx:alpine 的 IPv6 初始化脚本会调用 apk manifest；受限内存或无外网环境下可能卡死/OOM。
# 当前配置仅监听 IPv4，删除该脚本不影响服务能力。
RUN rm -f /docker-entrypoint.d/10-listen-on-ipv6-by-default.sh

ARG VITE_BASE_PATH=/cdc/
ARG CDC_API_UPSTREAM=https://bigdatacdc-manager-cn.luteos.com
ARG CDC_API_HOST=bigdatacdc-manager-cn.luteos.com

COPY --from=builder /app/dist /tmp/dist
RUN case "${VITE_BASE_PATH}" in \
      /*/) ;; \
      *) echo "VITE_BASE_PATH 必须以 / 开头和结尾" && exit 1 ;; \
    esac && \
    DEST="$(echo "${VITE_BASE_PATH}" | sed 's|^/||; s|/$||')" && \
    mkdir -p "/usr/share/nginx/html/${DEST}" && \
    cp -r /tmp/dist/. "/usr/share/nginx/html/${DEST}/" && \
    rm -rf /tmp/dist

COPY deploy/nginx.conf.template /tmp/nginx.conf.template
RUN BASE_PATH_NO_TRAILING_SLASH="${VITE_BASE_PATH%/}" && \
    sed \
      -e "s|{{BASE_PATH}}|${VITE_BASE_PATH}|g" \
      -e "s|{{BASE_PATH_NO_TRAILING_SLASH}}|${BASE_PATH_NO_TRAILING_SLASH}|g" \
      -e "s|{{CDC_API_UPSTREAM}}|${CDC_API_UPSTREAM}|g" \
      -e "s|{{CDC_API_HOST}}|${CDC_API_HOST}|g" \
      /tmp/nginx.conf.template > /etc/nginx/conf.d/default.conf && \
    rm -f /tmp/nginx.conf.template

EXPOSE 80

CMD ["nginx", "-g", "daemon off;"]
