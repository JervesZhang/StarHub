import { defineStore } from 'pinia'
import { reactive } from 'vue'
import { getMysqlDatabases, getMysqlLatest, getWarehouseSchemas, getWarehouseTables } from '@/api/index'
import type {
  MysqlDatabaseItem,
  MysqlLatestItem,
  WarehouseLayer,
  WarehouseSchemaItem,
  WarehouseTableOptionItem,
} from '@/api/types'
import type { SelectOption } from '@/utils/select'

const TTL_MS = 60_000

interface TablePack {
  items: MysqlLatestItem[]
  onboardedCount: number
}

interface WarehouseTablePack {
  items: WarehouseTableOptionItem[]
}

export interface TableCacheOpts {
  onboardedOnly?: boolean
  source?: boolean
  force?: boolean
}

export interface WarehouseOpts {
  layer?: WarehouseLayer
  force?: boolean
}

function tableKey(instance: string, schema: string, opts?: TableCacheOpts) {
  const onboardedOnly = !!opts?.onboardedOnly
  const source = opts?.source !== false
  return `${instance}.${schema}:${onboardedOnly ? 'on' : 'all'}:src${source ? 1 : 0}`
}

function warehouseSchemaKey(instance: string) {
  return instance
}

function warehouseTableKey(instance: string, schema: string, layer?: WarehouseLayer) {
  return `${instance}.${schema}:${layer === 'dwd' ? 'dwd' : 'all'}`
}

function warehouseSchemaLabel(d: WarehouseSchemaItem): string {
  if (!d.enabled) return `${d.schema_name}（已停用）`
  return d.schema_name
}

function warehouseTableLabel(t: WarehouseTableOptionItem): string {
  if (!t.enabled) return `${t.table_name}（已停用）`
  return t.table_name
}

export const useOptionsCacheStore = defineStore('optionsCache', () => {
  const dbByInst = reactive<Record<string, MysqlDatabaseItem[]>>({})
  const tablesByKey = reactive<Record<string, TablePack>>({})
  const dbAt = new Map<string, number>()
  const tableAt = new Map<string, number>()
  const dbInflight = new Map<string, Promise<MysqlDatabaseItem[]>>()
  const tableInflight = new Map<string, Promise<TablePack>>()

  const whDbByKey = reactive<Record<string, WarehouseSchemaItem[]>>({})
  const whTablesByKey = reactive<Record<string, WarehouseTablePack>>({})
  const whDbAt = new Map<string, number>()
  const whTableAt = new Map<string, number>()
  const whDbInflight = new Map<string, Promise<WarehouseSchemaItem[]>>()
  const whTableInflight = new Map<string, Promise<WarehouseTablePack>>()

  function databasesOf(instance: string): MysqlDatabaseItem[] {
    return dbByInst[instance] ?? []
  }

  function databaseOptions(instance: string): SelectOption[] {
    return databasesOf(instance).map((d) => ({
      value: d.schema_name,
      label: d.onboarded ? `${d.schema_name}（已接入）` : d.schema_name,
    }))
  }

  function tablesOf(instance: string, schema: string, opts?: TableCacheOpts): MysqlLatestItem[] {
    if (!instance || !schema) return []
    return tablesByKey[tableKey(instance, schema, opts)]?.items ?? []
  }

  function tableOptions(instance: string, schema: string, opts?: TableCacheOpts): SelectOption[] {
    return tablesOf(instance, schema, opts).map((t) => ({
      value: t.table_name,
      label: t.table_name,
    }))
  }

  function onboardedCountOf(instance: string, schema: string, opts?: TableCacheOpts): number {
    if (!instance || !schema) return 0
    return tablesByKey[tableKey(instance, schema, opts)]?.onboardedCount ?? 0
  }

  function warehouseSchemasOf(instance: string): WarehouseSchemaItem[] {
    if (!instance) return []
    return whDbByKey[warehouseSchemaKey(instance)] ?? []
  }

  function warehouseSchemaOptions(instance: string): SelectOption[] {
    return warehouseSchemasOf(instance).map((d) => ({
      value: d.schema_name,
      label: warehouseSchemaLabel(d),
    }))
  }

  function warehouseTablesOf(
    instance: string,
    schema: string,
    layer?: WarehouseLayer,
  ): WarehouseTableOptionItem[] {
    if (!instance || !schema) return []
    return whTablesByKey[warehouseTableKey(instance, schema, layer)]?.items ?? []
  }

  function warehouseTableOptions(
    instance: string,
    schema: string,
    layer?: WarehouseLayer,
  ): SelectOption[] {
    return warehouseTablesOf(instance, schema, layer).map((t) => ({
      value: t.table_name,
      label: warehouseTableLabel(t),
    }))
  }

  async function loadDatabases(instance: string, force = false): Promise<MysqlDatabaseItem[]> {
    if (!instance) return []
    const cached = dbByInst[instance]
    if (!force && cached && Date.now() - (dbAt.get(instance) ?? 0) < TTL_MS) return cached
    const pending = dbInflight.get(instance)
    if (pending != null) return pending
    const req = getMysqlDatabases(instance)
      .then((res) => {
        const items = res.items ?? []
        dbByInst[instance] = items
        dbAt.set(instance, Date.now())
        return items
      })
      .finally(() => {
        dbInflight.delete(instance)
      })
    dbInflight.set(instance, req)
    try {
      return await req
    } catch (e) {
      if (cached?.length) return cached
      throw e
    }
  }

  async function loadTables(instance: string, schema: string, opts?: TableCacheOpts): Promise<TablePack> {
    const onboardedOnly = !!opts?.onboardedOnly
    const source = opts?.source !== false
    if (!instance || !schema) return { items: [], onboardedCount: 0 }
    const key = tableKey(instance, schema, { onboardedOnly, source })
    const cached = tablesByKey[key]
    if (!opts?.force && cached && Date.now() - (tableAt.get(key) ?? 0) < TTL_MS) return cached
    const pending = tableInflight.get(key)
    if (pending != null) return pending
    const req = getMysqlLatest({
      instance,
      schema,
      include_columns: false,
      onboarded_only: onboardedOnly || undefined,
      source,
    })
      .then((res) => {
        const pack: TablePack = {
          items: res.items ?? [],
          onboardedCount: res.onboarded_count ?? 0,
        }
        tablesByKey[key] = pack
        tableAt.set(key, Date.now())
        return pack
      })
      .finally(() => {
        tableInflight.delete(key)
      })
    tableInflight.set(key, req)
    try {
      return await req
    } catch (e) {
      if (cached) return cached
      throw e
    }
  }

  async function loadWarehouseSchemas(
    instance: string,
    opts?: WarehouseOpts,
  ): Promise<WarehouseSchemaItem[]> {
    if (!instance) return []
    const key = warehouseSchemaKey(instance)
    const cached = whDbByKey[key]
    if (!opts?.force && cached && Date.now() - (whDbAt.get(key) ?? 0) < TTL_MS) return cached
    const pending = whDbInflight.get(key)
    if (pending != null) return pending
    const req = getWarehouseSchemas({ instance })
      .then((res) => {
        const items = res.items ?? []
        whDbByKey[key] = items
        whDbAt.set(key, Date.now())
        return items
      })
      .finally(() => {
        whDbInflight.delete(key)
      })
    whDbInflight.set(key, req)
    try {
      return await req
    } catch (e) {
      if (cached?.length) return cached
      throw e
    }
  }

  async function loadWarehouseTables(
    instance: string,
    schema: string,
    opts?: WarehouseOpts,
  ): Promise<WarehouseTablePack> {
    if (!instance || !schema) return { items: [] }
    const key = warehouseTableKey(instance, schema, opts?.layer)
    const cached = whTablesByKey[key]
    if (!opts?.force && cached && Date.now() - (whTableAt.get(key) ?? 0) < TTL_MS) return cached
    const pending = whTableInflight.get(key)
    if (pending != null) return pending
    const req = getWarehouseTables({
      instance,
      schema,
      layer: opts?.layer === 'dwd' ? 'dwd' : undefined,
    })
      .then((res) => {
        const pack: WarehouseTablePack = { items: res.items ?? [] }
        whTablesByKey[key] = pack
        whTableAt.set(key, Date.now())
        return pack
      })
      .finally(() => {
        whTableInflight.delete(key)
      })
    whTableInflight.set(key, req)
    try {
      return await req
    } catch (e) {
      if (cached) return cached
      throw e
    }
  }

  function clearAll() {
    for (const key of Object.keys(dbByInst)) delete dbByInst[key]
    for (const key of Object.keys(tablesByKey)) delete tablesByKey[key]
    for (const key of Object.keys(whDbByKey)) delete whDbByKey[key]
    for (const key of Object.keys(whTablesByKey)) delete whTablesByKey[key]
    dbAt.clear()
    tableAt.clear()
    dbInflight.clear()
    tableInflight.clear()
    whDbAt.clear()
    whTableAt.clear()
    whDbInflight.clear()
    whTableInflight.clear()
  }

  return {
    databasesOf,
    databaseOptions,
    tablesOf,
    tableOptions,
    onboardedCountOf,
    loadDatabases,
    loadTables,
    warehouseSchemasOf,
    warehouseSchemaOptions,
    warehouseTablesOf,
    warehouseTableOptions,
    loadWarehouseSchemas,
    loadWarehouseTables,
    clearAll,
  }
})
