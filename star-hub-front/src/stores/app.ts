import { defineStore } from 'pinia'
import { ref, computed } from 'vue'
import { getConnectors, getHealth, getInstances, getInventoryPreferHour, getWarehouseDatabases } from '@/api/index'
import type { Connector, Instance, InventoryInstance } from '@/api/types'
import { previousHourKey, setDisplayTimezone } from '@/utils/time'
import { handleApiError } from '@/utils/error'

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
  const instances = ref<Instance[]>([])
  const inventory = ref<InventoryInstance[]>([])
  const connectors = ref<Connector[]>([])

  const unhealthy = computed(() => connectors.value.filter((c) => c.status && !c.status.healthy))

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

  async function loadHealth() {
    const h = await getHealth()
    if (h.timezone) {
      timezone.value = h.timezone
      setDisplayTimezone(h.timezone)
    }
    region.value = h.region || region.value
    env.value = h.env || env.value
    health.value = h as unknown as Record<string, unknown>
    warehouseDb.value = h.starrocks_db || warehouseDb.value || WH_DB_DEFAULT
    return h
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
    instances,
    inventory,
    connectors,
    unhealthy,
    schemasOf,
    tablesOf,
    enabledTablesOf,
    loadHealth,
    loadWarehouseDatabases,
    loadInstances,
    loadCatalog,
    loadConnectors,
  }
})
