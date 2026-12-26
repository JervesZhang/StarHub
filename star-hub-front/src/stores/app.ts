import { defineStore } from 'pinia'
import { ref, computed } from 'vue'
import axios from 'axios'
import { message } from 'ant-design-vue'
import { getConnectors, getHealth, getInstances, getInventoryPreferHour, getWarehouseCatalog, getWarehouseDatabases } from '@/api/index'
import { getApiBase, setApiBase } from '@/api/http'
import type { Connector, Instance, InventoryInstance } from '@/api/types'
import { previousHourKey, setDisplayTimezone } from '@/utils/time'
import { handleApiError } from '@/utils/error'
import {
  managerBaseUrl,
  parseRegions,
  persistRegion,
  readStoredRegion,
  type RegionConfig,
} from '@/utils/regions'
import { useOptionsCacheStore } from '@/stores/optionsCache'

export const WH_DB_DEFAULT = 'ingestion_cdc'

export const useAppStore = defineStore('app', () => {
  const timezone = ref('')
  const region = ref('')
  const env = ref('')
  const health = ref<Record<string, unknown> | null>(null)
  const warehouseDb = ref(WH_DB_DEFAULT)
  const warehouseDbs = ref<string[]>([])
  const warehouseCatalog = ref('')
  const warehouseBinlogSchema = ref('')
  const warehouseOdsSchema = ref('')
  const instances = ref<Instance[]>([])
  const inventory = ref<InventoryInstance[]>([])
  const connectors = ref<Connector[]>([])
  const regions = ref<RegionConfig[]>(parseRegions(import.meta.env.VITE_REGIONS))
  const currentRegion = ref('')

  const unhealthy = computed(() => connectors.value.filter((c) => c.status && !c.status.healthy))
  const regionOptions = computed(() =>
    regions.value.map((item) => ({ value: item.region, label: item.name })),
  )

  function schemasOf(inst?: string): string[] {
    const names = new Set<string>()
    for (const row of inventory.value) {
      if (inst && row.instance !== inst) continue
      for (const s of row.schemas) {
        names.add(s.schema_name)
      }
    }
    return [...names].sort()
  }

  function tablesOf(inst?: string, schema?: string): string[] {
    return collectTables(inst, schema, false)
  }

  function enabledTablesOf(inst?: string, schema?: string): string[] {
    return collectTables(inst, schema, true)
  }

  function collectTables(inst: string | undefined, schema: string | undefined, enabledOnly: boolean): string[] {
    const names = new Set<string>()
    for (const row of inventory.value) {
      if (inst && row.instance !== inst) continue
      for (const s of row.schemas) {
        if (schema && s.schema_name !== schema) continue
        for (const t of s.tables) {
          if (enabledOnly && !t.enabled) continue
          names.add(t.table_name)
        }
      }
    }
    return [...names].sort()
  }

  function regionOf(code: string): RegionConfig | undefined {
    return regions.value.find((item) => item.region === code)
  }

  function applyRegion(cfg: RegionConfig | null) {
    if (!cfg) {
      setApiBase(import.meta.env.VITE_API_BASE || '')
      currentRegion.value = ''
      return
    }
    setApiBase(managerBaseUrl(cfg.manager))
    currentRegion.value = cfg.region
    persistRegion(cfg.region)
  }

  function initRegion() {
    if (!regions.value.length) {
      applyRegion(null)
      return
    }
    const stored = readStoredRegion()
    const picked = regionOf(stored) || regions.value[0] || null
    applyRegion(picked)
  }

  function clearCaches() {
    instances.value = []
    inventory.value = []
    connectors.value = []
    warehouseDbs.value = []
    warehouseCatalog.value = ''
    warehouseBinlogSchema.value = ''
    warehouseOdsSchema.value = ''
    health.value = null
    try {
      useOptionsCacheStore().clearAll()
    } catch {
      /* pinia 尚未就绪时忽略 */
    }
  }

  async function probeHealth(manager: string): Promise<boolean> {
    const base = managerBaseUrl(manager)
    const url = `${base}/health`
    try {
      await axios.get(url, { timeout: 8000 })
      return true
    } catch {
      return false
    }
  }

  async function switchRegion(next: string): Promise<boolean> {
    const target = regionOf(next)
    if (!target) {
      message.error('未配置该数据中心')
      return false
    }
    if (target.region === currentRegion.value) return true
    const prev = regionOf(currentRegion.value) || null
    const prevBase = getApiBase()
    const ok = await probeHealth(target.manager)
    if (!ok) {
      message.error('目标数据中心不可达')
      return false
    }
    applyRegion(target)
    try {
      await loadHealth()
      clearCaches()
      return true
    } catch (e) {
      if (prev) applyRegion(prev)
      else {
        setApiBase(prevBase)
        currentRegion.value = ''
      }
      handleApiError(e, '切换数据中心失败')
      return false
    }
  }

  async function loadHealth() {
    const h = await getHealth()
    if (h.timezone) {
      timezone.value = h.timezone
      setDisplayTimezone(h.timezone)
    }
    region.value = h.region || currentRegion.value || region.value
    env.value = h.env || env.value
    health.value = h as unknown as Record<string, unknown>
    warehouseDb.value = h.starrocks_db || warehouseDb.value || WH_DB_DEFAULT
    return h
  }

  async function loadWarehouseCatalog() {
    const cat = await getWarehouseCatalog()
    warehouseCatalog.value = cat.catalog || ''
    warehouseBinlogSchema.value = cat.cdc_binlog_schema || cat.binlog_schema || cat.schema || ''
    warehouseOdsSchema.value = cat.ods_schema || cat.schema || ''
    return cat
  }

  async function loadWarehouseDatabases() {
    const fallback = warehouseDb.value || WH_DB_DEFAULT
    try {
      const res = await getWarehouseDatabases()
      const dbs = res.items?.map((i) => i.database) ?? []
      warehouseDbs.value = dbs.length ? dbs : [res.default_db || fallback]
    } catch {
      warehouseDbs.value = [fallback]
    }
    return warehouseDbs.value
  }

  async function loadInstances() {
    instances.value = await getInstances()
    return instances.value
  }

  async function loadCatalog() {
    const hour = previousHourKey(timezone.value)
    const [instR, invR, connsR] = await Promise.allSettled([
      getInstances(),
      getInventoryPreferHour({ biz_hour_key: hour }),
      getConnectors(),
    ])
    if (instR.status === 'fulfilled') instances.value = instR.value
    else handleApiError(instR.reason, '加载实例失败')
    if (invR.status === 'fulfilled') inventory.value = invR.value
    else handleApiError(invR.reason, '加载目录失败')
    if (connsR.status === 'fulfilled') connectors.value = connsR.value
    else handleApiError(connsR.reason, '加载 Connector 失败')
    if (instR.status === 'rejected' && invR.status === 'rejected') {
      throw instR.reason
    }
  }

  async function loadConnectors() {
    connectors.value = await getConnectors()
  }

  return {
    timezone,
    region,
    env,
    health,
    warehouseDb,
    warehouseDbs,
    warehouseCatalog,
    warehouseBinlogSchema,
    warehouseOdsSchema,
    instances,
    inventory,
    connectors,
    regions,
    currentRegion,
    regionOptions,
    unhealthy,
    schemasOf,
    tablesOf,
    enabledTablesOf,
    initRegion,
    switchRegion,
    clearCaches,
    loadHealth,
    loadWarehouseCatalog,
    loadWarehouseDatabases,
    loadInstances,
    loadCatalog,
    loadConnectors,
  }
})
