const COOKIE_MAX_AGE_SEC = 20 * 24 * 3600
const LEGACY_TOKEN_KEY = 'cdc_token'

export const USER_KEY = 'cdc_user'

export type AuthEnv = 'DEV' | 'PROD'

function hostAuthEnv(host: string): AuthEnv | null {
  const name = host.trim().toLowerCase()
  if (!name) return null
  if (name.endsWith('.site')) return 'DEV'
  if (name.endsWith('.luteos.com')) return 'PROD'
  return null
}

function apiBaseHost(): string {
  const raw = String(import.meta.env.VITE_API_BASE || '').trim()
  if (!raw) return ''
  try {
    return new URL(raw, typeof window === 'undefined' ? 'http://localhost' : window.location.origin)
      .hostname
  } catch {
    return ''
  }
}

/** Cookie / SSO 环境：当前站点域名优先，本地开发再看后端 API 域名。 */
export function authEnv(): AuthEnv {
  const configured = String(import.meta.env.VITE_AUTH_ENV || '').trim().toUpperCase()
  if (configured === 'DEV' || configured === 'PROD') return configured

  if (typeof window !== 'undefined') {
    const fromPage = hostAuthEnv(window.location.hostname)
    if (fromPage) return fromPage
  }
  const fromApi = hostAuthEnv(apiBaseHost())
  if (fromApi) return fromApi
  return import.meta.env.PROD ? 'PROD' : 'DEV'
}

export function authCookieName(): string {
  return `AUTH-${authEnv()}-TOKEN`
}

function cookieDomain(): string | undefined {
  const host = window.location.hostname
  if (host === 'localhost' || host === '127.0.0.1' || host.endsWith('.local')) {
    return undefined
  }
  if (/^\d{1,3}(\.\d{1,3}){3}$/.test(host)) {
    return undefined
  }
  const parts = host.split('.')
  if (parts.length >= 2) {
    return `.${parts.slice(-2).join('.')}`
  }
  return undefined
}

function readCookie(name: string): string | null {
  const prefix = `${name}=`
  for (const part of document.cookie.split(';')) {
    const item = part.trim()
    if (item.startsWith(prefix)) {
      try {
        return decodeURIComponent(item.slice(prefix.length)) || null
      } catch {
        return item.slice(prefix.length) || null
      }
    }
  }
  return null
}

function writeCookie(name: string, value: string, maxAge: number): void {
  const attrs = [`${name}=${encodeURIComponent(value)}`, 'Path=/', `Max-Age=${maxAge}`, 'SameSite=Lax']
  const domain = cookieDomain()
  if (domain) {
    attrs.push(`Domain=${domain}`)
  }
  if (window.location.protocol === 'https:') {
    attrs.push('Secure')
  }
  document.cookie = attrs.join('; ')
}

function expireCookie(name: string): void {
  const base = `${name}=; Path=/; Max-Age=0; SameSite=Lax`
  document.cookie = base
  const domain = cookieDomain()
  if (domain) {
    document.cookie = `${base}; Domain=${domain}`
  }
}

export function readAuthToken(): string | null {
  const fromCookie = readCookie(authCookieName())
  if (fromCookie) {
    return fromCookie
  }
  const legacy = localStorage.getItem(LEGACY_TOKEN_KEY)
  if (legacy) {
    writeAuthToken(legacy)
    localStorage.removeItem(LEGACY_TOKEN_KEY)
    return legacy
  }
  return null
}

export function writeAuthToken(token: string): void {
  writeCookie(authCookieName(), token, COOKIE_MAX_AGE_SEC)
}

export function clearAuthToken(): void {
  expireCookie(authCookieName())
  localStorage.removeItem(LEGACY_TOKEN_KEY)
  localStorage.removeItem(USER_KEY)
}
