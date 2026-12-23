<script setup lang="ts">
import { ref, reactive, computed, onMounted, onUnmounted, watch } from 'vue'
import { useRoute } from 'vue-router'
import { message, Modal } from 'ant-design-vue'
import { getDwdTables, createDwdTables, updateDwdTable, deleteDwdTable, getMysqlLatest, getDataphinTasks, syncDataphinReadinessOps } from '@/api/index'
import type { DataphinConsole, DataphinTask, DwdTable, DwdTableMode, MysqlLatestItem } from '@/api/types'
import { useAppStore } from '@/stores/app'
import { useOptionsCacheStore } from '@/stores/optionsCache'
import { formatUtc } from '@/utils/time'
import { filterSelectOption, toSelectOptions } from '@/utils/select'
import { confirmText, handleApiError, withCatalogLoad } from '@/utils/error'
import { readinessOf, readinessOpsSyncMessage, upsertDataphinTask } from '@/utils/dataphin'
import {
  applyOdsMode,
  defaultBizDb,
  DWD_MODE_HINTS,
  DWD_MODE_OPTIONS,
  needsPartitionLive,
  needsTrackColumns,
  newOdsRowCfg,
  type OdsRowCfg,
} from '@/utils/odsOnboard'
import { QuestionCircleOutlined } from '@ant-design/icons-vue'
import DataphinReadyCell from '@/components/DataphinReadyCell.vue'
import { tablePagination } from '@/utils/pagination'
import { dwdAnalysisSql, openSqlQueryAnalysis } from '@/utils/queryAnalysis'

const route = useRoute()
const app = useAppStore()
const cache = useOptionsCacheStore()
const filter = reactive({ inst: '', schema: '', table: undefined as string | undefined })
const rows = ref<DwdTable[]>([])
const loading = ref(false)
const dpEnabled = ref(false)
const dpTasks = ref<DataphinTask[]>([])
const dpConsole = ref<DataphinConsole | null>(null)
const syncingOps = ref(false)
let loadGen = 0
let pollTimer: ReturnType<typeof setInterval> | null = null
let pollBusy = false

function stopPoll() {
  if (pollTimer) {
    clearInterval(pollTimer)
    pollTimer = null
  }
}

function syncPoll() {
  const active = dpTasks.value.some((task) => task.status === 'pending' || task.status === 'running')
  if (!active) {
    stopPoll()
    return
  }
  if (pollTimer) return
  pollTimer = setInterval(async () => {
    if (loading.value || pollBusy) return
    pollBusy = true
    try {
      await load()
    } finally {
      pollBusy = false
    }
  }, 10000)
}

async function load() {
  if (!filter.inst || !filter.schema) {
    rows.value = []
    return
  }
  const gen = ++loadGen
  const inst = filter.inst
  const schema = filter.schema
  const table = filter.table
  loading.value = true
  try {
    const [next, dp] = await Promise.all([
      getDwdTables(inst, schema, table),
      getDataphinTasks({ instance: inst, schema, kind: 'dwd_readiness', limit: 200 }).catch(() => null),
    ])
    if (gen !== loadGen) return
    rows.value = next
    if (dp) {
      dpEnabled.value = dp.enabled
      dpTasks.value = dp.enabled ? dp.items : []
      dpConsole.value = dp.console ?? null
      syncPoll()
    }
  } catch (e) {
    if (gen !== loadGen) return
    rows.value = []
    handleApiError(e, '查询 ODS（数仓）失败')
  } finally {
    if (gen === loadGen) loading.value = false
  }
}

async function onDataphinChanged(task?: DataphinTask) {
  if (task) {
    dpTasks.value = upsertDataphinTask(dpTasks.value, task)
    syncPoll()
  }
  await load()
}

const schemaOptions = computed(() => {
  const cached = cache.warehouseSchemaOptions(filter.inst)
  return cached.length ? cached : toSelectOptions(app.schemasOf(filter.inst))
})
const tableOptions = computed(() => cache.warehouseTableOptions(filter.inst, filter.schema, 'dwd'))
const schemaEnabled = computed(() => {
  const hit = cache.warehouseSchemasOf(filter.inst).find((s) => s.schema_name === filter.schema)
  return hit ? hit.enabled : true
})

onMounted(async () => {
  await withCatalogLoad(() => app.loadCatalog())
  await app.loadWarehouseDatabases().catch(() => undefined)
  await applyRouteQuery()
})

onUnmounted(stopPoll)

const createOpen = ref(false)
const editOpen = ref(false)
const saving = ref(false)
const srcLoading = ref(false)
const srcTables = ref<MysqlLatestItem[]>([])
const configured = ref<DwdTable[]>([])
const configuredReady = ref(false)
const pick = ref<string[]>([])
const tableQ = ref('')
const handText = ref('')
const pkMap = reactive<Record<string, string>>({})
const trMap = reactive<Record<string, string>>({})
const odsMap = reactive<Record<string, OdsRowCfg>>({})
const editRow = ref<DwdTable | null>(null)
const editForm = reactive({ businessDb: '', pk: '', track: '', live: undefined as number | undefined, enabled: true })
const warehouseDbOptions = computed(() => app.warehouseDbs.map((d) => ({ value: d, label: d })))

function bizDbDefault() {
  return defaultBizDb(app.warehouseDbs, app.warehouseDb)
}

function takenModes(table: string): Set<string> {
  return new Set(configured.value.filter((d) => d.src_table === table).map((d) => d.table_mode))
}

function isTaken(table: string, mode?: string) {
  const m = mode || odsMap[table]?.mode || 'di'
  return takenModes(table).has(m)
}

function allModesTaken(table: string) {
  return DWD_MODE_OPTIONS.every((o) => takenModes(table).has(o.value))
}

function firstFreeMode(table: string): DwdTableMode {
  const taken = takenModes(table)
  const order = ['di', 'hi', 'df', 'hf', 'cur', 'chain'] as const
  return (order.find((m) => !taken.has(m)) ?? 'di') as DwdTableMode
}

function ensureOdsRow(name: string) {
  if (!odsMap[name]) odsMap[name] = newOdsRowCfg(bizDbDefault(), firstFreeMode(name))
  else if (odsMap[name].mode && isTaken(name, odsMap[name].mode)) {
    const free = firstFreeMode(name)
    if (free && !isTaken(name, free)) applyOdsMode(odsMap[name], free)
  }
  return odsMap[name]
}

function onOdsModeChange(name: string, mode: string) {
  if (!mode || isTaken(name, mode)) return
  applyOdsMode(ensureOdsRow(name), mode as DwdTableMode)
}
const filteredSrc = computed(() => {
  const q = tableQ.value.trim().toLowerCase()
  return srcTables.value.filter((t) => !q || t.table_name.toLowerCase().includes(q) || (t.table_comment || '').toLowerCase().includes(q))
})

async function openCreate() {
  if (!filter.inst || !filter.schema) {
    message.warning('请先选择实例和库')
    return
  }
  if (!schemaEnabled.value) {
    message.warning('该库已停用，不能新建 ODS（数仓）')
    return
  }
  const inst = filter.inst
  const schema = filter.schema
  pick.value = []
  tableQ.value = ''
  handText.value = ''
  for (const k of Object.keys(pkMap)) delete pkMap[k]
  for (const k of Object.keys(trMap)) delete trMap[k]
  for (const k of Object.keys(odsMap)) delete odsMap[k]
  srcTables.value = cache.tablesOf(inst, schema, { onboardedOnly: true })
  configured.value = []
  configuredReady.value = false
  createOpen.value = true
  srcLoading.value = true
  try {
    const pack = await cache.loadTables(inst, schema, { onboardedOnly: true })
    if (filter.inst !== inst || filter.schema !== schema) return
    srcTables.value = pack.items.length ? pack.items : srcTables.value
    try {
      configured.value = await getDwdTables(inst, schema)
      if (filter.inst !== inst || filter.schema !== schema) return
      configuredReady.value = true
    } catch (e) {
      if (filter.inst !== inst || filter.schema !== schema) return
      handleApiError(e, '无法获取已配置 ODS（数仓），请稍后重试')
    }
  } catch (e) {
    if (filter.inst !== inst || filter.schema !== schema) return
    const fallback = app.enabledTablesOf(inst, schema).map((name) => ({
      instance_name: inst,
      database_name: schema,
      table_name: name,
      event_id: null,
      event_ts: null,
      updated_at: null,
      ddl_type: null,
      table_comment: null,
      primary_keys: [] as string[],
      charset: null,
      columns: [],
      has_schema: false,
      onboarded: true,
    }))
    if (fallback.length) srcTables.value = fallback
    else if (!srcTables.value.length) handleApiError(e, '加载源表失败')
  } finally {
    if (filter.inst === inst && filter.schema === schema) srcLoading.value = false
  }
}

async function onInstChange() {
  const inst = filter.inst
  loadGen += 1
  loading.value = false
  filter.schema = ''
  filter.table = undefined
  rows.value = []
  if (!inst) return
  try {
    const dbs = await cache.loadWarehouseSchemas(inst)
    if (filter.inst !== inst) return
    filter.schema = dbs.find((d) => d.enabled)?.schema_name || dbs[0]?.schema_name || app.schemasOf(inst)[0] || ''
  } catch {
    if (filter.inst !== inst) return
    filter.schema = app.schemasOf(inst)[0] ?? ''
  }
  if (filter.inst === inst && filter.schema) {
    cache.loadWarehouseTables(inst, filter.schema, { layer: 'dwd' }).catch(() => undefined)
    cache.loadTables(inst, filter.schema, { onboardedOnly: true }).catch(() => undefined)
    await load()
  }
}

function onSchemaChange() {
  loadGen += 1
  loading.value = false
  filter.table = undefined
  rows.value = []
  if (filter.inst && filter.schema) {
    cache.loadWarehouseTables(filter.inst, filter.schema, { layer: 'dwd' }).catch(() => undefined)
    cache.loadTables(filter.inst, filter.schema, { onboardedOnly: true }).catch(() => undefined)
    load()
  }
}

async function applyRouteQuery() {
  const q = route.query
  if (q.inst) filter.inst = String(q.inst)
  else if (!filter.inst) filter.inst = app.instances[0]?.name ?? ''
  if (q.schema) filter.schema = String(q.schema)
  else if (q.inst) filter.schema = app.schemasOf(filter.inst)[0] ?? ''
  else if (!filter.schema && filter.inst) filter.schema = app.schemasOf(filter.inst)[0] ?? ''
  if (q.table) filter.table = String(q.table)
  else if (q.inst || q.schema) filter.table = undefined
  if (filter.inst) cache.loadWarehouseSchemas(filter.inst).catch(() => undefined)
  if (filter.inst && filter.schema) {
    cache.loadWarehouseTables(filter.inst, filter.schema, { layer: 'dwd' }).catch(() => undefined)
    cache.loadTables(filter.inst, filter.schema, { onboardedOnly: true }).catch(() => undefined)
    await load()
  }
  if (q.create) {
    editOpen.value = false
    openCreate()
    return
  }
  createOpen.value = false
  if (q.table && q.mode) {
    const row = rows.value.find(
      (r) => r.src_table === String(q.table) && r.table_mode === String(q.mode),
    )
    if (row) openEdit(row)
    else editOpen.value = false
    return
  }
  editOpen.value = false
}

watch(
  () => [route.query.inst, route.query.schema, route.query.table, route.query.create, route.query.mode].join('\0'),
  async (next, prev) => {
    if (prev == null || next === prev) return
    await applyRouteQuery()
  },
)

function srcPkOf(name: string): string {
  const row = srcTables.value.find((t) => t.table_name === name)
  return row?.primary_keys?.length ? row.primary_keys.join(',') : ''
}

watch([pick, srcTables], () => {
  for (const n of pick.value) {
    ensureOdsRow(n)
    if (pkMap[n] == null || pkMap[n] === '') pkMap[n] = srcPkOf(n)
    if (trMap[n] == null) trMap[n] = ''
  }
  void fillMissingPks()
})

async function fillMissingPks() {
  const inst = filter.inst
  const schema = filter.schema
  const need = pick.value.filter((n) => !(pkMap[n] || '').trim())
  if (!need.length || !inst || !schema) return
  await Promise.all(
    need.map(async (n) => {
      try {
        const res = await getMysqlLatest({
          instance: inst,
          schema,
          table: n,
          source: true,
          include_columns: false,
        })
        if (filter.inst !== inst || filter.schema !== schema) return
        const pks = res.items?.[0]?.primary_keys ?? []
        if (pks.length && !(pkMap[n] || '').trim()) pkMap[n] = pks.join(',')
      } catch {
        /* 无快照且源库失败时留空，提交前仍校验必填 */
      }
    }),
  )
}

function applyHand() {
  const names = [...new Set(handText.value.split(/[,，\s]+/).map((s) => s.trim()).filter(Boolean))]
  if (!names.length) {
    message.warning('请先填写手工表名')
    return
  }
  if (!configuredReady.value) {
    message.error('无法校验已配置 ODS（数仓），请稍后重试')
    return
  }
  const srcByLower = new Map(srcTables.value.map((t) => [t.table_name.toLowerCase(), t.table_name]))
  const added: string[] = []
  const created: string[] = []
  const missing: string[] = []
  const next = [...pick.value]
  for (const n of names) {
    const resolved = srcByLower.get(n.toLowerCase())
    if (!resolved) {
      missing.push(n)
      continue
    }
    if (allModesTaken(resolved)) {
      created.push(resolved)
      continue
    }
    if (!next.includes(resolved)) {
      next.push(resolved)
      added.push(resolved)
    }
  }
  pick.value = next
  handText.value = ''
  const parts = [`新增 ${added.length} 表`]
  if (created.length) parts.push(`${created.length} 表全部模式已配置`)
  if (missing.length) parts.push(`应用失败：${missing.map((m) => `${m} 表未接入`).join('、')}`)
  Modal[missing.length ? 'warning' : 'info']({
    title: '应用手工表名',
    content: parts.join('，'),
    okText: '知道了',
  })
}

async function submitCreate() {
  if (!configuredReady.value) {
    message.error('无法校验已配置 ODS（数仓），请关闭后重试')
    return
  }
  if (!pick.value.length) {
    message.error('至少选择 1 张表')
    return
  }
  for (const n of pick.value) {
    if (!(pkMap[n] || '').trim()) {
      message.error(`${n} 的 pk_columns 不能空`)
      return
    }
    const cfg = ensureOdsRow(n)
    if (isTaken(n, cfg.mode)) {
      message.error(`${n}.${cfg.mode} 已存在`)
      return
    }
    if (!cfg.business_db) {
      message.error(`${n} 的 business_db 不能空`)
      return
    }
  }
  saving.value = true
  try {
    const tables = pick.value.map((n) => {
      const cfg = ensureOdsRow(n)
      const pk = (pkMap[n] || '').split(/[,\s]+/).filter(Boolean)
      const track = (trMap[n] || '').split(/[,\s]+/).filter(Boolean)
      return {
        src_table: n,
        table_mode: cfg.mode as DwdTableMode,
        business_db: cfg.business_db || bizDbDefault(),
        pk_columns: pk,
        track_columns: needsTrackColumns(cfg.mode) ? track : [],
        partition_live_number: cfg.live || undefined,
        enabled: true,
      }
    })
    const result = await createDwdTables(filter.inst, filter.schema, tables)
    message.success(`已创建 ${result.created} 条 ODS（数仓）`)
    createOpen.value = false
    if (filter.inst && filter.schema) {
      cache.loadWarehouseTables(filter.inst, filter.schema, { layer: 'dwd', force: true }).catch(() => undefined)
    }
    load()
  } catch (e) {
    handleApiError(e, '批量创建 ODS（数仓）失败')
  } finally {
    saving.value = false
  }
}

function openEdit(row: DwdTable) {
  editRow.value = row
  editForm.businessDb = row.business_db
  editForm.pk = row.pk_columns.join(',')
  editForm.track = row.track_columns.join(',')
  editForm.live = row.partition_live_number ?? undefined
  editForm.enabled = row.enabled
  editOpen.value = true
}

async function submitEdit() {
  const row = editRow.value
  if (!row) return
  const pk = editForm.pk.split(/[,\s]+/).filter(Boolean)
  if (!pk.length) {
    message.error('pk_columns 至少 1 列')
    return
  }
  saving.value = true
  try {
    await updateDwdTable(row.src_instance, row.src_schema, row.src_table, row.table_mode, {
      business_db: editForm.businessDb,
      pk_columns: pk,
      track_columns: row.table_mode === 'chain' ? editForm.track.split(/[,\s]+/).filter(Boolean) : [],
      partition_live_number: editForm.live || undefined,
      enabled: editForm.enabled,
    })
    message.success('已更新 ODS（数仓）')
    editOpen.value = false
    load()
  } catch (e) {
    handleApiError(e, '更新 ODS（数仓）失败')
  } finally {
    saving.value = false
  }
}

async function confirmDel(row: DwdTable) {
  const ok = await confirmText(
    '删除 ODS（数仓）',
    `将删除 ${row.src_instance}.${row.src_schema}.${row.src_table}.${row.table_mode}。Dataphin 下次读表将看不到该行。若已发布则同步下线（不删除代码节点）。`,
    '删除',
    `${row.src_table}.${row.table_mode}`,
  )
  if (!ok) return
  try {
    await deleteDwdTable(row.src_instance, row.src_schema, row.src_table, row.table_mode)
    message.success('已删除 ODS（数仓）')
    cache.loadWarehouseTables(row.src_instance, row.src_schema, { layer: 'dwd', force: true }).catch(() => undefined)
    load()
  } catch (e) {
    handleApiError(e, '删除 ODS（数仓）失败')
  }
}

async function analyzeDwd(row: DwdTable) {
  const sql = dwdAnalysisSql(
    row.business_db,
    row.src_instance,
    row.src_schema,
    row.src_table,
    row.table_mode,
    app.timezone,
  )
  try {
    await openSqlQueryAnalysis(sql)
    message.success('已复制上一周期查询 SQL，可直接在查询分析页粘贴')
  } catch (e) {
    handleApiError(e, '复制查询 SQL 失败')
  }
}

async function syncOps() {
  if (!filter.inst || !filter.schema || !dpEnabled.value) return
  if (!rows.value.length) {
    message.info('当前页无 ODS（数仓）配置')
    return
  }
  syncingOps.value = true
  try {
    const out = await syncDataphinReadinessOps({
      instance: filter.inst,
      schema_name: filter.schema,
      tables: rows.value.map((r) => ({ table: r.src_table, mode: r.table_mode })),
    })
    const summary = readinessOpsSyncMessage(out)
    if ((out.missing ?? 0) > 0) message.warning(summary)
    else message.success(summary)
    await load()
  } catch (e) {
    handleApiError(e, '同步就绪任务状态失败')
  } finally {
    syncingOps.value = false
  }
}

function togglePick(name: string, checked: boolean) {
  if (checked) {
    if (allModesTaken(name)) {
      message.warning(`${name} 的全部模式已配置，不可重复创建`)
      return
    }
    ensureOdsRow(name)
    if (!pick.value.includes(name)) pick.value = [...pick.value, name]
  } else {
    pick.value = pick.value.filter((n) => n !== name)
  }
}

function srcCommentOf(name: string): string {
  return srcTables.value.find((t) => t.table_name === name)?.table_comment || '—'
}

const dwdCols = computed(() => {
  const cols = [
    { title: '源表', key: 'table', width: 140 },
    { title: '模式', dataIndex: 'table_mode', width: 96 },
    { title: '目标库', dataIndex: 'business_db', width: 120 },
    { title: '主键', key: 'pk', width: 120 },
    { title: '跟踪列', key: 'track' },
    { title: '分区保留', dataIndex: 'partition_live_number', width: 90 },
    { title: '启用', key: 'on', width: 70 },
    { title: '最近 evolve', key: 'evolved', width: 180 },
    { title: '更新', key: 'ts', width: 180 },
  ]
  if (dpEnabled.value) cols.push({ title: '就绪任务', key: 'ready', width: 160 })
  cols.push({ title: '操作', key: 'ops', width: 150 })
  return cols
})
</script>

<template>
  <div>
    <div class="crumb">数据集成 / CDC / ODS（数仓）</div>
    <div class="page-h">
      <h1>ODS（数仓）</h1>
      <div style="flex: 1" />
      <a-button
        v-if="filter.inst && filter.schema && dpEnabled"
        v-resource="'button.dwd.dataphin_readiness_sync_ops'"
        :loading="syncingOps"
        @click="syncOps"
        >同步就绪任务状态</a-button>
      <a-button v-if="filter.inst && filter.schema" v-resource="'button.dwd.create'" type="primary" :disabled="!schemaEnabled" style="margin-left: 8px" @click="openCreate">新建 ODS（数仓）</a-button>
    </div>
    <div class="filters">
      <div class="f">
        <span>实例 *</span>
        <a-select
          v-model:value="filter.inst"
          style="width: 160px"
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
          style="width: 140px"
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
          style="width: 140px"
          allow-clear
          placeholder="全部表"
          show-search
          :filter-option="filterSelectOption"
          :options="tableOptions"
        />
      </div>
      <a-button v-resource="'button.dwd.query'" type="primary" @click="load">查询</a-button>
    </div>

    <template v-if="filter.inst && filter.schema">
      <a-table
        :data-source="rows"
        :loading="loading"
        :row-key="(r: DwdTable) => `${r.src_table}.${r.table_mode}`"
        size="small"
        :pagination="tablePagination()"
        :columns="dwdCols"
      >
        <template #headerCell="{ column }">
          <template v-if="column.dataIndex === 'table_mode'">
            模式
            <a-tooltip placement="topLeft" :overlay-style="{ maxWidth: 'none' }" :overlay-inner-style="{ whiteSpace: 'nowrap' }">
              <template #title>
                <div v-for="line in DWD_MODE_HINTS" :key="line">{{ line }}</div>
              </template>
              <QuestionCircleOutlined style="color: var(--muted); cursor: help; margin-left: 4px" />
            </a-tooltip>
          </template>
          <template v-else>{{ column.title }}</template>
        </template>
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'table'">
            <div class="t1">{{ record.src_table }}</div>
            <div class="t2">{{ record.src_instance }}.{{ record.src_schema }}</div>
          </template>
          <template v-else-if="column.dataIndex === 'table_mode'"><span class="mono">{{ record.table_mode }}</span></template>
          <template v-else-if="column.dataIndex === 'business_db'"><span class="mono">{{ record.business_db }}</span></template>
          <template v-else-if="column.key === 'pk'"><span class="mono">{{ record.pk_columns.join(',') }}</span></template>
          <template v-else-if="column.key === 'track'"><span class="t2">{{ record.track_columns.join(',') || '—' }}</span></template>
          <template v-else-if="column.dataIndex === 'partition_live_number'">{{ record.partition_live_number ?? '—' }}</template>
          <template v-else-if="column.key === 'on'">
            <a-tag v-if="record.enabled" color="success">启用</a-tag>
            <a-tag v-else>停用</a-tag>
          </template>
          <template v-else-if="column.key === 'evolved'">
            <span v-if="record.last_evolved_at">{{ formatUtc(record.last_evolved_at) }}</span>
            <span v-else class="t2">从未</span>
          </template>
          <template v-else-if="column.key === 'ts'">
            {{ formatUtc(record.updated_at) }}
            <div class="t2">{{ record.updated_by_display_name || record.updated_by || '—' }}</div>
          </template>
          <template v-else-if="column.key === 'ready'">
            <DataphinReadyCell
              :task="readinessOf(dpTasks, record.src_instance, record.src_schema, record.src_table, record.table_mode)"
              :console="dpConsole"
              :instance="record.src_instance"
              :schema="record.src_schema"
              :table="record.src_table"
              :mode="record.table_mode"
              resource-prefix="button.dwd.dataphin"
              @changed="onDataphinChanged"
            />
          </template>
          <template v-else-if="column.key === 'ops'">
            <a-space>
              <a v-resource="'button.dwd.analysis'" @click="analyzeDwd(record as DwdTable)">去分析</a>
              <a v-resource="'button.dwd.update'" @click="openEdit(record as DwdTable)">编辑</a>
              <a v-resource="'button.dwd.delete'" style="color: #b91c1c" @click="confirmDel(record as DwdTable)">删除</a>
            </a-space>
          </template>
        </template>
        <template #emptyText>
          <span class="st-muted">无 ODS（数仓）配置。</span>
          <a v-if="schemaEnabled" v-resource="'button.dwd.create'" @click="openCreate">新建 ODS（数仓）</a>
        </template>
      </a-table>
    </template>
    <p v-else class="st-muted">请先选择实例和库。</p>

    <AppOverlay v-model:open="createOpen" :title="`新建 ODS（数仓） · ${filter.inst}.${filter.schema}`">
      <a-card size="small" style="margin-bottom: 12px">
        <template #title>选表 <a-tag>已选 {{ pick.length }} 张</a-tag></template>
        <a-input v-model:value="tableQ" placeholder="表名或描述" style="width: 200px; margin-bottom: 8px" allow-clear />
        <a-spin :spinning="srcLoading">
        <a-table
          :data-source="filteredSrc"
          row-key="table_name"
          size="small"
          :pagination="tablePagination()"
          :scroll="{ y: 320 }"
          :columns="[
            { title: '', key: 'chk', width: 40 },
            { title: '表名', dataIndex: 'table_name', width: 160 },
            { title: '表描述', dataIndex: 'table_comment' },
          ]"
        >
          <template #bodyCell="{ column, record }">
            <template v-if="column.key === 'chk'">
              <a-checkbox
                :checked="pick.includes(record.table_name)"
                :disabled="allModesTaken(record.table_name)"
                @change="(e: { target: { checked: boolean } }) => togglePick(record.table_name, e.target.checked)"
              />
            </template>
            <template v-else-if="column.dataIndex === 'table_name'">
              <span class="mono">{{ record.table_name }}</span>
            </template>
            <template v-else><span class="t2">{{ record.table_comment || '—' }}</span></template>
          </template>
        </a-table>
        </a-spin>
        <div class="f" style="margin-top: 12px">
          <span>手工填表（可选）</span>
          <a-textarea
            v-model:value="handText"
            placeholder="逗号或换行分隔"
            :auto-size="{ minRows: 3, maxRows: 6 }"
          />
        </div>
        <div style="display: flex; align-items: center; gap: 8px; margin-top: 8px">
          <a-button :disabled="srcLoading || !configuredReady" @click="applyHand">应用</a-button>
        </div>
      </a-card>
      <a-card title="已选配置" size="small">
        <a-table
          :data-source="pick.map((n) => ({ name: n }))"
          row-key="name"
          size="small"
          :scroll="{ x: 980 }"
          :pagination="tablePagination()"
          :columns="[
            { title: '表', dataIndex: 'name', width: 120 },
            { title: '表描述', key: 'comment', width: 120 },
            { title: '模式', key: 'mode', width: 168 },
            { title: 'business_db', key: 'db', width: 150 },
            { title: 'partition_live_number', key: 'live', width: 160 },
            { title: 'pk_columns', key: 'pk', width: 140 },
            { title: 'track_columns', key: 'tr', width: 160 },
          ]"
        >
          <template #headerCell="{ column }">
            <template v-if="column.key === 'mode'">
              模式
              <a-tooltip placement="topLeft" :overlay-style="{ maxWidth: 'none' }" :overlay-inner-style="{ whiteSpace: 'nowrap' }">
                <template #title>
                  <div v-for="line in DWD_MODE_HINTS" :key="line">{{ line }}</div>
                </template>
                <QuestionCircleOutlined style="color: var(--muted); cursor: help; margin-left: 4px" />
              </a-tooltip>
            </template>
            <template v-else>{{ column.title }}</template>
          </template>
          <template #bodyCell="{ column, record }">
            <template v-if="column.dataIndex === 'name'">
              <span class="mono">{{ record.name }}</span>
            </template>
            <template v-else-if="column.key === 'comment'"><span class="t2">{{ srcCommentOf(record.name) }}</span></template>
            <template v-else-if="column.key === 'mode'">
              <a-select
                :value="ensureOdsRow(record.name).mode"
                style="width: 148px"
                :disabled="allModesTaken(record.name)"
                @change="(m) => onOdsModeChange(record.name, String(m || ''))"
              >
                <a-select-option
                  v-for="opt in DWD_MODE_OPTIONS"
                  :key="opt.value"
                  :value="opt.value"
                  :disabled="isTaken(record.name, opt.value)"
                >
                  {{ opt.label }}
                  <a-tag v-if="isTaken(record.name, opt.value)" style="margin-left: 4px">已配置</a-tag>
                </a-select-option>
              </a-select>
            </template>
            <template v-else-if="column.key === 'db'">
              <a-select
                v-model:value="ensureOdsRow(record.name).business_db"
                style="width: 140px"
                show-search
                :filter-option="filterSelectOption"
                :options="warehouseDbOptions"
              />
            </template>
            <template v-else-if="column.key === 'live'">
              <a-input-number
                v-model:value="ensureOdsRow(record.name).live"
                :min="1"
                :disabled="!needsPartitionLive(ensureOdsRow(record.name).mode)"
                placeholder="hi/hf=720 di/df=90"
                style="width: 140px"
              />
            </template>
            <template v-else-if="column.key === 'pk'">
              <a-input v-model:value="pkMap[record.name]" placeholder="源表主键" style="width: 120px" />
            </template>
            <template v-else-if="column.key === 'tr'">
              <a-input
                v-model:value="trMap[record.name]"
                placeholder="chain 可选"
                :disabled="!needsTrackColumns(ensureOdsRow(record.name).mode)"
              />
            </template>
          </template>
          <template #emptyText><span class="st-muted">请勾选至少 1 张表</span></template>
        </a-table>
      </a-card>
      <template #footer>
        <a-space style="justify-content: flex-end; width: 100%">
          <a-button @click="createOpen = false">取消</a-button>
          <a-button v-resource="'button.dwd.create'" type="primary" :loading="saving" @click="submitCreate">创建</a-button>
        </a-space>
      </template>
    </AppOverlay>

    <ResizableDrawer v-if="editRow" v-model:open="editOpen" :title="`编辑 ODS（数仓） · ${editRow.src_table}.${editRow.table_mode}`" :width="480">
      <div class="f" style="margin-bottom: 12px">
        <span>源表 / 模式</span>
        <span class="mono">{{ editRow.src_table }} / {{ editRow.table_mode }}</span>
      </div>
      <div class="f" style="margin-bottom: 12px">
        <span>business_db</span>
        <a-select
          v-model:value="editForm.businessDb"
          style="width: 100%"
          show-search
          :filter-option="filterSelectOption"
          :options="warehouseDbOptions"
        />
      </div>
      <div class="f" style="margin-bottom: 12px">
        <span>pk_columns</span>
        <a-input v-model:value="editForm.pk" />
      </div>
      <div class="f" style="margin-bottom: 12px">
        <span>track_columns</span>
        <a-input v-model:value="editForm.track" placeholder="chain 可选" :disabled="editRow.table_mode !== 'chain'" />
      </div>
      <div class="f" style="margin-bottom: 12px">
        <span>partition_live_number</span>
        <a-input-number v-model:value="editForm.live" :min="1" style="width: 100%" />
      </div>
      <a-checkbox v-model:checked="editForm.enabled">启用</a-checkbox>
      <template #footer>
        <a-space style="justify-content: flex-end; width: 100%">
          <a-button @click="editOpen = false">取消</a-button>
          <a-button v-resource="'button.dwd.update'" type="primary" :loading="saving" @click="submitEdit">保存</a-button>
        </a-space>
      </template>
    </ResizableDrawer>
  </div>
</template>
