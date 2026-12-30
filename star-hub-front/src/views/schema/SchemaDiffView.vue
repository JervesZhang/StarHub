<script setup lang="ts">
import { ref, reactive, computed, onMounted, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { getMysqlLatest, getWarehouseLatest, ApiError } from '@/api/index'
import type { MysqlColumn, WarehouseColumn, WarehouseLatestResp } from '@/api/types'
import { useAppStore } from '@/stores/app'
import { colType, colName, colComment, ODS_BINLOG_TECH_COLUMNS, warehouseTechColumns } from '@/utils/columns'
import { handleApiError } from '@/utils/error'
import { tablePagination } from '@/utils/pagination'

const route = useRoute()
const router = useRouter()
const app = useAppStore()

const filter = reactive({ inst: '', schema: '', table: '', mode: 'hi' })
const returnLayer = ref<'ods' | 'dwd'>('ods')
const loading = ref(false)
const sourceCols = ref<MysqlColumn[]>([])
const odsCols = ref<WarehouseColumn[]>([])
const dwdCols = ref<WarehouseColumn[]>([])
const odsExists = ref(false)
const dwdExists = ref(false)
const showTech = ref(false)
let loadGen = 0

async function safeWarehouse(layer: 'ods' | 'dwd'): Promise<WarehouseLatestResp | null> {
  try {
    return await getWarehouseLatest({
      layer,
      instance: filter.inst,
      schema: filter.schema,
      table: filter.table,
      mode: layer === 'dwd' ? filter.mode : undefined,
      include_columns: true,
    })
  } catch (e) {
    if (e instanceof ApiError && e.status === 404) return null
    throw e
  }
}

async function load() {
  const gen = ++loadGen
  odsExists.value = false
  dwdExists.value = false
  if (!filter.inst || !filter.schema || !filter.table) {
    loading.value = false
    sourceCols.value = []
    odsCols.value = []
    dwdCols.value = []
    return
  }
  const inst = filter.inst
  const schema = filter.schema
  const table = filter.table
  loading.value = true
  try {
    const showDwd = showDwdCol.value
    const mysqlP = getMysqlLatest({
      instance: inst,
      schema,
      table,
      include_columns: true,
      source: true,
    }).catch((e) => {
      if (e instanceof ApiError && e.status === 404) return null
      throw e
    })
    const [mysqlR, odsR, dwdR] = await Promise.allSettled([
      mysqlP,
      safeWarehouse('ods'),
      showDwd ? safeWarehouse('dwd') : Promise.resolve(null),
    ])
    if (gen !== loadGen) return
    sourceCols.value = mysqlR.status === 'fulfilled' ? (mysqlR.value?.items?.[0]?.columns ?? []) : []
    const ods = odsR.status === 'fulfilled' ? odsR.value : null
    const dwd = showDwd && dwdR.status === 'fulfilled' ? dwdR.value : null
    odsCols.value = ods?.items?.[0]?.columns ?? []
    dwdCols.value = dwd?.items?.[0]?.columns ?? []
    odsExists.value = ods?.items?.[0]?.exists ?? false
    dwdExists.value = dwd?.items?.[0]?.exists ?? false
    if (mysqlR.status === 'rejected' || odsR.status === 'rejected' || dwdR.status === 'rejected') {
      const err = [mysqlR, odsR, dwdR].find((r) => r.status === 'rejected')
      if (err && err.status === 'rejected') handleApiError(err.reason, '加载仓内结构失败')
    }
  } finally {
    if (gen === loadGen) loading.value = false
  }
}

interface DiffCell {
  text: string
  cls: 'ok' | 'chg' | 'miss'
}

interface DiffRow {
  name: string
  srcType: string
  comment: string
  ods: DiffCell
  dwd: DiffCell
  rowCls: string
}

const showDwdCol = computed(() => returnLayer.value === 'dwd')

const odsBy = computed(() => {
  const m = new Map<string, string>()
  for (const c of odsCols.value) m.set(colName(c), c.type_normalized || colType(c) || '')
  return m
})
const dwdBy = computed(() => {
  const m = new Map<string, string>()
  for (const c of dwdCols.value) m.set(colName(c), c.type_normalized || colType(c) || '')
  return m
})

const sourceNames = computed(() => new Set(sourceCols.value.map((c) => colName(c))))

const diffColumns = computed(() => {
  const cols = [
    { title: '源字段名', key: 'name', width: 200 },
    { title: '源类型', key: 'src', width: 180 },
    { title: '注释', key: 'comment', width: 160 },
    { title: 'CDC（Binlog）类型', key: 'ods', width: 200 },
  ]
  if (showDwdCol.value) cols.push({ title: 'CDC（ODS）类型', key: 'dwd', width: 200 })
  return cols
})

function cell(type: string | undefined, exists: boolean, srcType: string): DiffCell {
  if (!exists) return { text: '表不存在', cls: 'miss' }
  if (!type) return { text: '—', cls: 'miss' }
  if (type !== srcType) return { text: type, cls: 'chg' }
  return { text: type, cls: 'ok' }
}

const diffRows = computed<DiffRow[]>(() => {
  return sourceCols.value.map((c) => {
    const name = colName(c)
    const srcType = colType(c)
    const ods = cell(odsBy.value.get(name), odsExists.value, srcType)
    const dwd = showDwdCol.value
      ? cell(dwdBy.value.get(name), dwdExists.value, srcType)
      : { text: '—', cls: 'miss' as const }
    const compared = showDwdCol.value ? [ods, dwd] : [ods]
    const anyPresent = compared.some((x) => x.text !== '—' && x.text !== '表不存在')
    const anyChg = compared.some((x) => x.cls === 'chg')
    let rowCls = ''
    if (!anyPresent) rowCls = 'diff-add'
    else if (anyChg) rowCls = 'diff-chg'
    return { name, srcType, comment: colComment(c), ods, dwd, rowCls }
  })
})

const techRows = computed(() => {
  // target_columns 仅含业务列；技术列按建表约定固定展示。
  const names = new Set<string>()
  if (odsExists.value) {
    for (const n of ODS_BINLOG_TECH_COLUMNS) {
      if (!sourceNames.value.has(n)) names.add(n)
    }
  }
  if (showDwdCol.value && dwdExists.value) {
    for (const n of warehouseTechColumns(filter.mode)) {
      if (!sourceNames.value.has(n)) names.add(n)
    }
  }
  return [...names].sort().map((n) => ({ name: n }))
})

async function applyRouteQuery() {
  const q = route.query
  filter.inst = String(q.instance || q.inst || app.instances[0]?.name || '')
  filter.schema = String(q.schema || '')
  filter.table = String(q.table || '')
  filter.mode = String(q.mode || 'hi')
  returnLayer.value = q.layer === 'dwd' ? 'dwd' : 'ods'
  await load()
}

onMounted(async () => {
  try {
    await app.loadCatalog().catch(() => undefined)
  } catch {
    /* ignore */
  }
  await applyRouteQuery()
})

watch(
  () => [route.query.instance, route.query.schema, route.query.table, route.query.mode, route.query.layer].join('\0'),
  async (next, prev) => {
    if (prev == null || next === prev) return
    await applyRouteQuery()
  },
)

function goBack() {
  router.push({
    path: '/schema/warehouse',
    query: { instance: filter.inst, schema: filter.schema, table: filter.table, layer: returnLayer.value },
  })
}

function goHistory() {
  router.push({
    path: '/schema/history',
    query: { instance: filter.inst, schema: filter.schema, table: filter.table, tab: 'wh', layer: returnLayer.value },
  })
}

function cellCls(c: DiffCell): string {
  if (c.cls === 'chg') return 'diff-chg'
  if (c.cls === 'miss') return 'diff-miss'
  return ''
}
</script>

<template>
  <div>
    <div class="crumb">数据集成 / Schema / 仓内结构 / 对照源表</div>
    <div class="page-h">
      <a-button @click="goBack">返回</a-button>
      <h1>对照源表</h1>
      <div style="flex: 1" />
      <a-button @click="showTech = !showTech">{{ showTech ? '收起技术列' : '展开技术列' }}</a-button>
      <a-button v-resource="'button.schema.warehouse.history'" @click="goHistory">变更历史</a-button>
    </div>
    <p class="hint" style="margin: 0 0 10px">
      对象：<span class="mono">{{ filter.inst }}.{{ filter.schema }}.{{ filter.table }}</span>
      <template v-if="showDwdCol"> · mode={{ filter.mode }}</template>
    </p>

    <a-table
      :data-source="diffRows"
      :loading="loading"
      row-key="name"
      size="small"
      :pagination="tablePagination()"
      :custom-row="(record: DiffRow) => ({ class: record.rowCls || '' })"
      :columns="diffColumns"
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.key === 'name'"><span class="mono">{{ record.name }}</span></template>
        <template v-else-if="column.key === 'src'"><span class="mono">{{ record.srcType }}</span></template>
        <template v-else-if="column.key === 'comment'"><span class="t2">{{ record.comment || '—' }}</span></template>
        <template v-else-if="column.key === 'ods'">
          <span class="mono" :class="cellCls(record.ods)">{{ record.ods.text }}</span>
        </template>
        <template v-else-if="column.key === 'dwd'">
          <span class="mono" :class="cellCls(record.dwd)">{{ record.dwd.text }}</span>
        </template>
      </template>
      <template #emptyText><span class="st-muted">请先选择实例、库、表。</span></template>
    </a-table>

    <template v-if="showTech && techRows.length">
      <p class="hint" style="margin: 16px 0 8px">技术列（仓有源无，折叠）</p>
      <a-table
        :data-source="techRows"
        row-key="name"
        size="small"
        :pagination="tablePagination()"
        :columns="[{ title: '字段名', key: 'name', width: 260 }, { title: '说明', key: 'note' }]"
      >
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'name'"><span class="mono st-muted">{{ record.name }}</span></template>
          <template v-else-if="column.key === 'note'"><span class="t2">技术列，源表无对应字段</span></template>
        </template>
      </a-table>
    </template>
  </div>
</template>
