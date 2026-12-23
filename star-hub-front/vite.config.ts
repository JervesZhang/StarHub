import { fileURLToPath, URL } from 'node:url'

import { defineConfig, loadEnv } from 'vite'
import vue from '@vitejs/plugin-vue'
import vueDevTools from 'vite-plugin-vue-devtools'
import AutoImport from 'unplugin-auto-import/vite'
import Components from 'unplugin-vue-components/vite'
import { AntDesignVueResolver } from 'unplugin-vue-components/resolvers'

// https://vite.dev/config/
export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), '')
  // 开发代理目标：默认指向本地后端，可通过 VITE_PROXY_TARGET 覆盖
  const proxyTarget = env.VITE_PROXY_TARGET || env.VITE_API_BASE || 'http://127.0.0.1:8080'
  const proxyPrefix = (env.VITE_PROXY_PREFIX || '').replace(/\/+$/, '')
  const rewriteProxyPath = proxyPrefix ? (path: string) => `${proxyPrefix}${path}` : undefined

  return {
  plugins: [
    vue(),
    vueDevTools(),
    AutoImport({
      imports: ["vue", "vue-router", "pinia"],
      dts: "src/auto-imports.d.ts",
      eslintrc: {
        enabled: true,
      },
    }),
    Components({
      resolvers: [
        AntDesignVueResolver({
          importStyle: false, // css in js
        }),
      ],
      dts: "src/components.d.ts",
    }),
  ],
  resolve: {
    alias: {
      "@": fileURLToPath(new URL("./src", import.meta.url)),
    },
  },
  server: {
    host: true,
    port: 5176,
    proxy: {
      "/api": {
        target: proxyTarget,
        changeOrigin: true,
        rewrite: rewriteProxyPath,
      },
      "/health": {
        target: proxyTarget,
        changeOrigin: true,
        rewrite: rewriteProxyPath,
      },
    },
  },
  }
})
