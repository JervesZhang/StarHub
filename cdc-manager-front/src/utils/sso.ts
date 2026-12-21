import { authEnv } from '@/utils/auth-token'

const PROD_SSO_URL = 'https://auth.luteos.com'
const DEV_SSO_URL = 'https://test-auth.luteos.site'

export function ssoIframeUrl(): string {
  return authEnv() === 'PROD' ? PROD_SSO_URL : DEV_SSO_URL
}

export function ssoTrustedOrigin(): string {
  try {
    return new URL(ssoIframeUrl()).origin
  } catch {
    return ''
  }
}

export function ssoNeedsLocalNetworkAccess(): boolean {
  try {
    const host = new URL(ssoIframeUrl()).hostname
    return host.endsWith('.site') || host.endsWith('.local') || host === 'localhost'
  } catch {
    return false
  }
}

export function isSsoTokenMessage(data: unknown): data is { token: string } {
  return Boolean(data) && typeof data === 'object' && typeof (data as { token?: unknown }).token === 'string'
}

export async function queryLocalNetworkAccess(): Promise<PermissionState | 'unsupported'> {
  try {
    const status = await navigator.permissions.query({
      name: 'local-network-access' as PermissionName,
    })
    return status.state
  } catch {
    return 'unsupported'
  }
}

export function watchLocalNetworkAccess(onChange: (state: PermissionState) => void): () => void {
  let cleanup: () => void = () => undefined
  void navigator.permissions
    .query({ name: 'local-network-access' as PermissionName })
    .then((status) => {
      const handler = () => onChange(status.state)
      status.addEventListener('change', handler)
      cleanup = () => status.removeEventListener('change', handler)
    })
    .catch(() => undefined)
  return () => cleanup()
}
