<script setup lang="ts">
import { ref, reactive, computed, onMounted, watch } from 'vue'
import { useRoute } from 'vue-router'
import { getMysqlHistory, getWarehouseHistory } from '@/api/index'
import type { MysqlHistoryItem, WarehouseHistoryItem } from '@/api/types'
import { useAppStore } from '@/stores/app'
import { useOptionsCacheStore } from '@/stores/optionsCache'
import { formatUtc, defaultTzDayRange, zonedRangeIso, HOURS_24 } from '@/utils/time'
import { filterSelectOption, toSelectOptions } from '@/utils/select'
import { handleApiError, withCatalogLoad } from '@/utils/error'
import { TABLE_PAGE_SIZE, tablePagination } from '@/utils/pagination'
import { useResourceTabs } from '@/composables/useResourceTabs'

const route = useRoute()
const app = useAppStore()
const cache = useOptionsCacheStore()

type HistTab = 'src' | 'wh'
type WarehouseHistoryLayer = 'ods' | 'dwd'

const filter = reactive({
  inst: '',
  schema: '',
  table: undefined as string | undefined,
  ddl_type: undefined as string | undefined,
  evolved: undefined as undefined | 'yes' | 'no',
})
const tab = ref<HistTab>('src')
const { visibleTabs, canSeeTab } = useResourceTabs(tab, [
  { key: 'src', resource: 'tab.schema.history.source' },
  { key: 'wh', resource: 'tab.schema.history.warehouse' },
])
const layer = ref<WarehouseHistoryLayer>('ods')
let prevLayer: WarehouseHistoryLayer = 'ods'
const evolvedOnly = ref(true)
const range = reactive(defaultTzDayRange(app.timezone))
const rows = ref<MysqlHistoryItem[] | WarehouseHistoryItem[]>([])
const loading = ref(false)
const page = ref(1)
const pageSize = ref(TABLE_PAGE_SIZE)
const total = ref(0)
const expanded = ref<Set<string>>(new Set())
let loadGen = 0

const schemaOptions = computed(() => {
  if (tab.value === 'wh') {
    const cached = cache.warehouseSchemaOptions(filter.inst)
    return cached.length ? cached : toSelectOptions(app.schemasOf(filter.inst))
  }
  const cached = cache.databaseOptions(filter.inst)
  return cached.length ? cached : toSelectOptions(app.schemasOf(filter.inst))
})
const tableLayer = computed(() => (tab.value === 'wh' && layer.value === 'dwd' ? 'dwd' : undefined))
const tableOptions = computed(() => {
  if (tab.value === 'wh') {
    const cached = cache.warehouseTableOptions(filter.inst, filter.schema, tableLayer.value)
    if (cached.length) return cached
    if (layer.value === 'dwd') return []
    return toSelectOptions(app.tablesOf(filter.inst, filter.schema))
  }
  const cached = cache.tableOptions(filter.inst, filter.schema)
  return cached.length ? cached : toSelectOptions(app.tablesOf(filter.inst, filter.schema))
})
const whColumns = computed(() => {
  const cols: { title: string; key: string; width?: number }[] = [
    { title: '时间', key: 'ts', width: 170 },
    { title: '源表 / 仓表', key: 'tbl', width: 280 },
    { title: 'DDL', key: 'ddl', width: 120 },
    { title: '应用到 ODS（Binlog）', key: 'ods', width: 150 },
  ]
  if (layer.value === 'dwd') {
    cols.push({ title: '应用到 ODS（数仓）', key: 'dwd', width: 160 })
  }
  cols.push({ title: 'evolve_note', key: 'note' })
  return cols
})

function resetPage() {
  page.value = 1
}

function resolveTotal(count: number, itemCount: number): number {
  if (count > itemCount) return count
  if (itemCount === pageSize.value) return (page.value - 1) * pageSize.value + itemCount + 1
  return (page.value - 1) * pageSize.value + itemCount
}

function applyHistoryPage(count: number, items: MysqlHistoryItem[] | WarehouseHistoryItem[]): boolean {
  if (count > items.length) {
    const maxPage = Math.max(1, Math.ceil(count / pageSize.value) || 1)
    if (page.value > maxPage) {
      page.value = maxPage
      return false
    }
  }
  rows.value = items
  total.value = resolveTotal(count, items.length)
  return true
}

function onPageChange(p: number, ps: number) {
  page.value = p
  pageSize.value = ps
  load()
}

function whRowKey(r: WarehouseHistoryItem): string {
  return r.table_mode ? `${r.event_id}-${r.table_mode}` : String(r.event_id)
}

function loadWarehouseTableOptions() {
  if (!filter.inst || !filter.schema) return
  cache.loadWarehouseTables(filter.inst, filter.schema, { layer: tableLayer.value }).catch(() => undefined)
}

const tableOnboarded = computed(() => {
  if (!filter.table) return true
  return app.enabledTablesOf(filter.inst, filter.schema).includes(filter.table)
})
const whDisabled = computed(() => !!filter.table && !tableOnboarded.value)

async function load() {
  if (!filter.inst || !filter.schema) {
    rows.value = []
    return
  }
  const gen = ++loadGen
  const inst = filter.inst
  const schema = filter.schema
  const { from, to } = zonedRangeIso(range, app.timezone)
  const limit = pageSize.value
  const offset = (page.value - 1) * pageSize.value
  loading.value = true
  try {
    if (tab.value === 'src') {
      const res = await getMysqlHistory({
        instance: inst,
        schema,
        table: filter.table,
        ddl_type: filter.ddl_type,
        evolved: filter.evolved === 'yes' ? true : filter.evolved === 'no' ? false : undefined,
        from,
        to,
        limit,
        offset,
      })
      if (gen !== loadGen) return
      if (!applyHistoryPage(res.count ?? 0, res.items ?? [])) return load()
    } else {
      const res = await getWarehouseHistory({
        layer: layer.value,
        instance: inst,
        schema,
        table: filter.table,
        evolved_only: evolvedOnly.value,
        from,
        to,
        limit,
        offset,
      })
      if (gen !== loadGen) return
      if (!applyHistoryPage(res.count ?? 0, res.items ?? [])) return load()
    }
  } catch (e) {
    if (gen !== loadGen) return
    rows.value = []
    total.value = 0
    handleApiError(e, '加载变更历史失败')
  } finally {
    if (gen === loadGen) loading.value = false
  }
}

function switchTab(next: HistTab) {
  if (next === 'wh' && whDisabled.value) return
  tab.value = next
  resetPage()
  if (next === 'wh' && filter.inst) {
    cache.loadWarehouseSchemas(filter.inst).catch(() => undefined)
    if (filter.schema) loadWarehouseTableOptions()
  }
  load()
}

function onInstChange() {
  loadGen += 1
  loading.value = false
  filter.schema = ''
  filter.table = undefined
  rows.value = []
  total.value = 0
  resetPage()
  if (!filter.inst) return
  if (tab.value === 'wh') cache.loadWarehouseSchemas(filter.inst).catch(() => undefined)
  else cache.loadDatabases(filter.inst).catch(() => undefined)
}

function onLayerChange(next: unknown) {
  const value = String(next) as WarehouseHistoryLayer
  const crossDwd = (prevLayer === 'dwd') !== (value === 'dwd')
  prevLayer = value
  if (crossDwd) filter.table = undefined
  resetPage()
  if (tab.value === 'wh') loadWarehouseTableOptions()
  if (filter.inst && filter.schema) load()
}

function onSchemaChange() {
  loadGen += 1
  loading.value = false
  filter.table = undefined
  rows.value = []
  total.value = 0
  resetPage()
  if (filter.inst && filter.schema) {
    if (tab.value === 'wh') loadWarehouseTableOptions()
    else cache.loadTables(filter.inst, filter.schema).catch(() => undefined)
    load()
  }
}

function toggleExpand(key: string) {
  const next = new Set(expanded.value)
  if (next.has(key)) next.delete(key)
  else next.add(key)
  expanded.value = next
}

function jsonText(v: unknown): string {
  if (v == null) return ''
  return typeof v === 'string' ? v : JSON.stringify(v, null, 2)
}

async function applyRouteQuery() {
  const q = route.query
  const inst = String(q.instance || q.inst || '')
  const schema = String(q.schema || '')
  const table = q.table ? String(q.table) : undefined
  if (q.tab === 'wh' || q.tab === 'src') tab.value = q.tab as HistTab
  if (q.layer === 'ods' || q.layer === 'dwd') layer.value = q.layer
  prevLayer = layer.value
  if (inst) filter.inst = inst
  else if (!filter.inst) filter.inst = app.instances[0]?.name ?? ''
  if (schema) filter.schema = schema
  else if (!filter.schema && filter.inst) filter.schema = app.schemasOf(filter.inst)[0] ?? ''
  filter.table = table
  if (filter.inst) {
    if (tab.value === 'wh') cache.loadWarehouseSchemas(filter.inst).catch(() => undefined)
    else cache.loadDatabases(filter.inst).catch(() => undefined)
  }
  if (filter.inst && filter.schema) {
    if (tab.value === 'wh') loadWarehouseTableOptions()
    else cache.loadTables(filter.inst, filter.schema).catch(() => undefined)
    await load()
  }
}

onMounted(async () => {
  Object.assign(range, defaultTzDayRange(app.timezone))
  await withCatalogLoad(() => app.loadCatalog())
  await applyRouteQuery()
})

watch(
  () => [route.query.instance, route.query.schema, route.query.table, route.query.tab, route.query.layer].join('\0'),
  async (next, prev) => {
    if (prev == null || next === prev) return
    await applyRouteQuery()
  },
)
</script>

<template>
  <div>
    <div class="crumb">数据集成 / CDC / 变更历史</div>
    <div class="page-h">
      <h1>变更历史</h1>
      <div style="flex: 1" />
    </div>
    <a-tabs :active-key="tab" size="small" @change="(k: string | number) => switchTab(String(k) as HistTab)">
      <a-tab-pane v-if="canSeeTab('src')" key="src" tab="源变更" />
      <a-tab-pane v-if="canSeeTab('wh')" key="wh" :tab="'仓内演进'" :disabled="whDisabled" />
    </a-tabs>
    <a-empty v-if="!visibleTabs.length" description="当前角色无可见标签页" />
    <p v-if="visibleTabs.length && whDisabled" class="st-warn" style="margin: 0 0 8px">该表未接入，无仓内演进。</p>

    <div v-if="visibleTabs.length" class="filters">
      <div class="f">
        <span>开始 ({{ app.timezone }})</span>
        <div style="display: flex; gap: 4px">
          <a-input v-model:value="range.fromDate" type="date" style="width: 140px" />
          <a-select v-model:value="range.fromHour" style="width: 80px" :options="HOURS_24.map((h) => ({ value: h, label: h }))" />
        </div>
      </div>
      <div class="f">
        <span>结束 ({{ app.timezone }})</span>
        <div style="display: flex; gap: 4px">
          <a-input v-model:value="range.toDate" type="date" style="width: 140px" />
          <a-select v-model:value="range.toHour" style="width: 80px" :options="HOURS_24.map((h) => ({ value: h, label: h }))" />
        </div>
      </div>
      <div class="f">
        <span>实例 *</span>
        <a-select
          v-model:value="filter.inst"
          style="width: 150px"
          show-search
          :filter-option="filterSelectOption"
          :options="app.instances.map((i) => ({ value: i.name, label: i.name }))"
          @change="onInstChange"
        />
      </div>
      <div class="f">
        <span>库 *</span>
        <a-select
          v-model:value="filter.schema"
          style="width: 150px"
          show-search
          :filter-option="filterSelectOption"
          :options="schemaOptions"
          @change="onSchemaChange"
        />
      </div>
      <div class="f">
        <span>表</span>
        <a-select
          v-model:value="filter.table"
          style="width: 170px"
          allow-clear
          placeholder="全部表"
          show-search
          :filter-option="filterSelectOption"
          :options="tableOptions"
        />
      </div>
      <div v-if="tab === 'src'" class="f">
        <span>ddl_type</span>
        <a-select v-model:value="filter.ddl_type" style="width: 110px" allow-clear placeholder="全部">
          <a-select-option value="CREATE">CREATE</a-select-option>
          <a-select-option value="ALTER">ALTER</a-select-option>
          <a-select-option value="DROP">DROP</a-select-option>
          <a-select-option value="RENAME">RENAME</a-select-option>
          <a-select-option value="TRUNCATE">TRUNCATE</a-select-option>
        </a-select>
      </div>
      <div v-if="tab === 'src'" class="f">
        <span>evolved</span>
        <a-select
          v-model:value="filter.evolved"
          style="width: 110px"
          allow-clear
          placeholder="全部"
          :options="[
            { value: 'yes', label: '已演进' },
            { value: 'no', label: '未演进' },
          ]"
        />
      </div>
      <div v-if="tab === 'wh'" class="f">
        <span>层</span>
        <a-select
          v-model:value="layer"
          style="width: 140px"
          :options="[
            { value: 'ods', label: 'ODS（Binlog）' },
            { value: 'dwd', label: 'ODS（数仓）' },
          ]"
          @change="onLayerChange"
        />
      </div>
      <a-button v-resource="'button.schema.history.query'" type="primary" @click="resetPage(); load()">查询</a-button>
      <a-checkbox v-if="tab === 'wh'" v-model:checked="evolvedOnly" @change="load">仅已应用到仓</a-checkbox>
    </div>

    <!-- 源变更 -->
    <a-table
      v-if="visibleTabs.length && tab === 'src'"
      :data-source="(rows as MysqlHistoryItem[])"
      :loading="loading"
      row-key="event_id"
      size="small"
      :pagination="
        tablePagination({
          current: page,
          pageSize,
          total,
          onChange: onPageChange,
        })
      "
      :columns="[
        { title: '时间', key: 'ts', width: 170 },
        { title: '表', key: 'tbl', width: 200 },
        { title: 'DDL', key: 'ddl', width: 120 },
        { title: '演进', key: 'evolved', width: 170 },
        { title: '注释同步', key: 'comment', width: 90 },
        { title: 'note', key: 'note' },
        { title: 'binlog', key: 'binlog', width: 170 },
      ]"
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.key === 'ts'">
          {{ formatUtc(record.event_ts) }}
          <div class="t2">event {{ record.event_id }}</div>
        </template>
        <template v-else-if="column.key === 'tbl'">
          <span class="mono">{{ record.database_name }}.{{ record.table_name }}</span>
        </template>
        <template v-else-if="column.key === 'ddl'">
          <span class="mono">{{ record.ddl_type }}</span>
          <a v-if="record.ddl_sql" style="margin-left: 6px" @click="toggleExpand(`ddl-${record.event_id}`)">{{
            expanded.has(`ddl-${record.event_id}`) ? '收起' : '展开'
          }}</a>
          <div v-if="expanded.has(`ddl-${record.event_id}`)" class="pre" style="margin-top: 4px">{{ record.ddl_sql }}</div>
        </template>
        <template v-else-if="column.key === 'evolved'">
          <span v-if="record.schema_evolved" class="st-ok">已 evolve</span>
          <span v-else class="st-muted">未</span>
          <div class="t2">{{ formatUtc(record.schema_evolved_at) }}</div>
        </template>
        <template v-else-if="column.key === 'comment'">
          <span v-if="record.comment_synced" class="st-ok">已同步</span>
          <span v-else class="st-muted">未同步</span>
        </template>
        <template v-else-if="column.key === 'note'">
          <a v-if="record.schema_evolve_note || record.comment_sync_note" @click="toggleExpand(`note-${record.event_id}`)">{{
            expanded.has(`note-${record.event_id}`) ? '收起' : '展开'
          }}</a>
          <div v-if="expanded.has(`note-${record.event_id}`)" class="pre" style="margin-top: 4px">
            {{ jsonText(record.schema_evolve_note) }}
            {{ jsonText(record.comment_sync_note) }}
          </div>
        </template>
        <template v-else-if="column.key === 'binlog'">
          <span class="mono t2">{{ record.source_file || '—' }}:{{ record.source_pos ?? '' }}</span>
        </template>
      </template>
      <template #emptyText><span class="st-muted">无源变更记录。</span></template>
    </a-table>

    <!-- 仓内演进 -->
    <a-table
      v-else-if="visibleTabs.length"
      :data-source="(rows as WarehouseHistoryItem[])"
      :loading="loading"
      :row-key="whRowKey"
      size="small"
      :pagination="
        tablePagination({
          current: page,
          pageSize,
          total,
          onChange: onPageChange,
        })
      "
      :columns="whColumns"
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.key === 'ts'">
          {{ formatUtc(record.schema_evolved_at || record.event_ts) }}
          <div class="t2">event {{ record.event_id }}</div>
        </template>
        <template v-else-if="column.key === 'tbl'">
          <div class="t1 mono">
            {{ record.src_table }}<span v-if="record.table_mode"> · {{ record.table_mode }}</span>
          </div>
          <div class="t2 mono">{{ record.warehouse_db }}.{{ record.warehouse_table }}</div>
        </template>
        <template v-else-if="column.key === 'ddl'">
          <span class="mono">{{ record.ddl_type }}</span>
          <a v-if="record.ddl_sql" style="margin-left: 6px" @click="toggleExpand(`wddl-${whRowKey(record as WarehouseHistoryItem)}`)">{{
            expanded.has(`wddl-${whRowKey(record as WarehouseHistoryItem)}`) ? '收起' : '展开'
          }}</a>
          <div v-if="expanded.has(`wddl-${whRowKey(record as WarehouseHistoryItem)}`)" class="pre" style="margin-top: 4px">{{ record.ddl_sql }}</div>
        </template>
        <template v-else-if="column.key === 'ods'">
          <a-tag v-if="record.applied_to_ods" color="success">已应用</a-tag>
          <a-tag v-else>无应用</a-tag>
        </template>
        <template v-else-if="column.key === 'dwd'">
          <a-tag v-if="record.applied_to_dwd" color="success">已应用</a-tag>
          <a-tag v-else>无应用</a-tag>
          <div class="t2">{{ formatUtc(record.last_evolved_at) }}</div>
        </template>
        <template v-else-if="column.key === 'note'">
          <a v-if="record.evolve_note" @click="toggleExpand(`wnote-${whRowKey(record as WarehouseHistoryItem)}`)">{{
            expanded.has(`wnote-${whRowKey(record as WarehouseHistoryItem)}`) ? '收起' : '展开'
          }}</a>
          <div v-if="expanded.has(`wnote-${whRowKey(record as WarehouseHistoryItem)}`)" class="pre" style="margin-top: 4px">
            {{ jsonText(record.evolve_note) }}
          </div>
        </template>
      </template>
      <template #emptyText><span class="st-muted">无仓内演进记录。</span></template>
    </a-table>

  </div>
</template>
