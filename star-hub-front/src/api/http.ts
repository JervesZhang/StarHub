import axios, { type AxiosError } from 'axios'
import { clearAuthToken, readAuthToken } from '@/utils/auth-token'

export { USER_KEY } from '@/utils/auth-token'

type AuthReset = () => void
let authReset: AuthReset | null = null

export function bindAuthReset(fn: AuthReset | null): void {
  authReset = fn
}

export class ApiError extends Error {
  status: number
  detail: unknown
  code?: string
  refs?: { kind?: string; name?: string }[]

  constructor(message: string, status: number, detail: unknown) {
    super(message)
    this.name = 'ApiError'
    this.status = status
    this.detail = detail
    if (detail && typeof detail === 'object') {
      const d = detail as { code?: string; refs?: { kind?: string; name?: string }[]; message?: string }
      this.code = d.code
      this.refs = d.refs
    }
  }
}

function detailMessage(detail: unknown): string {
  if (detail == null) return '请求失败'
  if (typeof detail === 'string') return detail
  if (Array.isArray(detail)) {
    return detail
      .map((item) => {
        if (typeof item === 'string') return item
        if (item && typeof item === 'object' && 'msg' in item) return String((item as { msg: unknown }).msg)
        return JSON.stringify(item)
      })
      .join('; ')
  }
  if (typeof detail === 'object') {
    const d = detail as { message?: string; detail?: string }
    if (d.message) return d.message
    if (d.detail) return typeof d.detail === 'string' ? d.detail : JSON.stringify(d.detail)
    return JSON.stringify(detail)
  }
  return String(detail)
}

export function toApiError(err: unknown): ApiError {
  if (err instanceof ApiError) return err
  const ax = err as AxiosError<{ detail?: unknown }>
  const status = ax.response?.status ?? 0
  if (!ax.response) {
    const code = ax.code || ''
    const raw = (ax.message || '').toLowerCase()
    if (code === 'ECONNABORTED' || raw.includes('timeout')) {
      return new ApiError('请求超时，请稍后重试', 0, ax.message)
    }
    return new ApiError('网络不可用，请检查后端服务', 0, ax.message)
  }
  const detail = ax.response.data?.detail ?? ax.message ?? '请求失败'
  return new ApiError(detailMessage(detail), status, detail)
}

export function apiErrorMessage(err: unknown): string {
  return toApiError(err).message
}

const http = axios.create({
  baseURL: import.meta.env.VITE_API_BASE || '',
  timeout: 60000,
})

export function setApiBase(base: string): void {
  http.defaults.baseURL = base
}

export function getApiBase(): string {
  return String(http.defaults.baseURL || '')
}

http.interceptors.request.use((config) => {
  const token = readAuthToken()
  if (token) {
    config.headers.Authorization = `Bearer ${token}`
  }
  return config
})

http.interceptors.response.use(
  (res) => {
    const detail = res.data?.detail
    if (res.status === 202 && detail?.code === 'approval_required') {
      return Promise.reject(new ApiError(detailMessage(detail), 202, detail))
    }
    return res
  },
  (err: AxiosError<{ detail?: unknown }>) => {
    const apiErr = toApiError(err)
    const url = String(err.config?.url || '')
    if (apiErr.status === 401 && !url.includes('/auth/login')) {
      clearAuthToken()
      authReset?.()
      const basePath = import.meta.env.BASE_URL === '/' ? '' : import.meta.env.BASE_URL.replace(/\/$/, '')
      const routePath = window.location.pathname.startsWith(basePath)
        ? window.location.pathname.slice(basePath.length) || '/'
        : window.location.pathname
      const loginPath = `${basePath}/login`
      if (window.location.pathname !== loginPath) {
        const redirect = routePath + window.location.search
        window.location.href = `${loginPath}?redirect=${encodeURIComponent(redirect)}`
      }
    }
    return Promise.reject(apiErr)
  },
)

export default http
