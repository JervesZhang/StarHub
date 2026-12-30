/// <reference types="vite/client" />

interface ImportMetaEnv {
  readonly VITE_API_BASE?: string
  readonly VITE_AUTH_ENV?: 'DEV' | 'PROD'
  readonly VITE_PROXY_TARGET?: string
  readonly VITE_PROXY_PREFIX?: string
  readonly VITE_REGIONS?: string
}

interface ImportMeta {
  readonly env: ImportMetaEnv
}
