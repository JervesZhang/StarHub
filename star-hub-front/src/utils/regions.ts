export interface RegionConfig {
  region: string
  name: string
  manager: string
}

export const REGION_STORAGE_KEY = 'starhub.region'

export function parseRegions(raw?: string): RegionConfig[] {
  if (!raw || !raw.trim()) return []
  try {
    const parsed = JSON.parse(raw) as unknown
    if (!Array.isArray(parsed)) return []
    const out: RegionConfig[] = []
    for (const item of parsed) {
      if (!item || typeof item !== 'object') continue
      const row = item as { region?: unknown; name?: unknown; manager?: unknown }
      const region = typeof row.region === 'string' ? row.region.trim() : ''
      if (!region) continue
      out.push({
        region,
        name: typeof row.name === 'string' && row.name.trim() ? row.name.trim() : region,
        manager: typeof row.manager === 'string' ? row.manager.trim() : '',
      })
    }
    return out
  } catch {
    return []
  }
}

export function readStoredRegion(): string {
  try {
    return localStorage.getItem(REGION_STORAGE_KEY) || ''
  } catch {
    return ''
  }
}

export function persistRegion(region: string): void {
  try {
    if (region) localStorage.setItem(REGION_STORAGE_KEY, region)
    else localStorage.removeItem(REGION_STORAGE_KEY)
  } catch {
    /* ignore */
  }
}

export function managerBaseUrl(manager: string): string {
  const value = manager.replace(/\/+$/, '')
  if (!value) return import.meta.env.VITE_API_BASE || ''
  if (typeof window !== 'undefined' && value === window.location.origin) return ''
  return value
}
