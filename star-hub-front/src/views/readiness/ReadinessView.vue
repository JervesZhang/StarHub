<script setup lang="ts">
import { ref, reactive, computed, onMounted, watch } from 'vue'
import { useRouter, useRoute } from 'vue-router'
import { message } from 'ant-design-vue'
import { getJobs, getReadiness, getSchemaReadiness, evaluateReadiness, getDoneObservations, refreshDoneObservations } from '@/api/index'
import type { DoneObservation, Job, ReadinessItem, ReadinessResp, SchemaReadinessItem, SchemaReadinessResp } from '@/api/types'
import DoneStatusTag from '@/components/DoneStatusTag.vue'
import HourRangeFilters from '@/components/HourRangeFilters.vue'
import PartitionRangeFilters from '@/components/PartitionRangeFilters.vue'
import { useAppStore } from '@/stores/app'
import {
  defaultHourRange,
  formatUtc,
  formatUtcShort,
  hourKeysFromRange,
  hourRangeError,
  hourRangeLabel,
  loadRangeError,
  zonedHourStartIso,
} from '@/utils/time'
import { handleApiError, withCatalogLoad } from '@/utils/error'
import { filterSelectOption, toSelectOptions } from '@/utils/select'
import { exemptFirstHourKey, filterReadiness, isReadinessExempt, landCls, landingCell, partitionCell, summarizeReadiness } from '@/utils/status'
import { tablePagination } from '@/utils/pagination'
import { useResourceTabs } from '@/composables/useResourceTabs'

/** quiet_window_sec 缺省值，与后端 QUIET_WINDOW_SEC 默认一致。 */
const DEFAULT_QUIET_WINDOW_SEC = 300

const router = useRouter()
const route = useRoute()
const app = useAppStore()

type ReadyTab = 'table' | 'schema' | 'other'
const activeTab = ref<ReadyTab>('table')
const { visibleTabs, canSeeTab } = useResourceTabs(activeTab, [
  { key: 'table', resource: 'tab.readiness.table' },
  { key: 'schema', resource: 'tab.readiness.schema' },
  { key: 'other', resource: 'tab.readiness.data' },
])

const filter = reactive({
  ...defaultHourRange('Asia/Shanghai'),
  inst: undefined as string | undefined,
  schema: undefined as string | undefined,
  table: undefined as string | undefined,
  land: undefined as string | undefined,
  ready: undefined as string | undefined,
})

const hourKeys = computed(() => hourKeysFromRange(filter))
const schemas = computed(() => app.schemasOf(filter.inst))
const tables = computed(() => app.tablesOf(filter.inst, filter.schema))
const schemaOptions = computed(() => toSelectOptions(schemas.value))
const tableOptions = computed(() => toSelectOptions(tables.value))
const instanceOptions = computed(() => app.instances.map((i) => ({ value: i.name, label: i.name })))

const resp = ref<ReadinessResp | null>(null)
const schemaResp = ref<SchemaReadinessResp | null>(null)
const loading = ref(false)
let loadGen = 0
const detailOpen = ref(false)
const detailRow = ref<ReadinessItem | null>(null)
const schemaDetailOpen = ref(false)
const schemaDetailRow = ref<SchemaReadinessItem | null>(null)
const doneRows = ref<DoneObservation[]>([])
const doneSummary = ref({ object_count: 0, done_valid: 0, ods_success: 0 })
const doneDetailOpen = ref(false)
const doneDetail = ref<DoneObservation | null>(null)
const otherFilter = reactive({
  ingest_type: undefined as string | undefined,
  job: '',
  status: undefined as string | undefined,
  fromMonth: '',
  toMonth: '',
})
const otherJobs = ref<Job[]>([])
const otherFrequency = computed(() => {
  const selected = otherJobs.value.find((j) => j.job_id === otherFilter.job)
  if (selected?.schedule?.frequency) return selected.schedule.frequency
  const pool = otherJobs.value.filter((j) => !otherFilter.ingest_type || j.ingest_type === otherFilter.ingest_type)
  const freqs = new Set(pool.map((j) => j.schedule?.frequency || 'hourly'))
  if (freqs.size === 1) return [...freqs][0] || 'hourly'
  return 'hourly'
})

async function loadTable() {
  const gen = ++loadGen
  loading.value = true
  try {
    const next = await getReadiness({
      from_hour: hourKeys.value.from_hour,
      to_hour: hourKeys.value.to_hour,
      instance: filter.inst || undefined,
      schema: filter.schema || undefined,
      table: filter.table || undefined,
    })
    if (gen !== loadGen) return
    resp.value = next
  } catch (e) {
    if (gen !== loadGen) return
    handleApiError(e, '查询就绪失败')
  } finally {
    if (gen === loadGen) loading.value = false
  }
}

async function loadSchema() {
  const gen = ++loadGen
  loading.value = true
  try {
    const next = await getSchemaReadiness({
      from_hour: hourKeys.value.from_hour,
      to_hour: hourKeys.value.to_hour,
      instance: filter.inst || undefined,
      is_ready: filter.ready === '1' ? true : filter.ready === '0' ? false : undefined,
    })
    if (gen !== loadGen) return
    schemaResp.value = next
  } catch (e) {
    if (gen !== loadGen) return
    handleApiError(e, '查询 Schema 就绪失败')
  } finally {
    if (gen === loadGen) loading.value = false
  }
}

async function loadOther() {
  const gen = ++loadGen
  loading.value = true
  try {
    const freq = otherFrequency.value
    let from_partition = hourKeys.value.from_hour
    let to_partition = hourKeys.value.to_hour
    if (freq === 'monthly') {
      from_partition = (otherFilter.fromMonth || '').replace('-', '')
      to_partition = (otherFilter.toMonth || '').replace('-', '')
    } else if (freq === 'daily' || freq === 'weekly') {
      from_partition = filter.fromDate.replace(/-/g, '')
      to_partition = filter.toDate.replace(/-/g, '')
    }
    const next = await getDoneObservations({
      from_partition,
      to_partition,
      ingest_type: otherFilter.ingest_type,
      job_id: otherFilter.job || undefined,
      status: otherFilter.status,
    })
    if (gen !== loadGen) return
    doneRows.value = next.items ?? []
    doneSummary.value = {
      object_count: next.summary?.object_count ?? doneRows.value.length,
      done_valid: next.summary?.done_valid ?? doneRows.value.filter((r) => r.status === 'valid' || r.status === 'empty_valid').length,
      ods_success: next.summary?.ods_success ?? 0,
    }
  } catch (e) {
    if (gen !== loadGen) return
    handleApiError(e, '查询其它就绪失败')
  } finally {
    if (gen === loadGen) loading.value = false
  }
}

async function load() {
  if (activeTab.value === 'other') {
    const freq = otherFrequency.value
    const range = freq === 'monthly'
      ? { fromDate: `${otherFilter.fromMonth}-01`, fromHour: '00', toDate: `${otherFilter.toMonth}-01`, toHour: '00' }
      : filter
    const err = freq === 'hourly' ? hourRangeError(filter) : loadRangeError(range, freq)
    if (err) {
      message.warning(err)
      return
    }
    return loadOther()
  }
  const err = hourRangeError(filter)
  if (err) {
    message.warning(err)
    return
  }
  if (activeTab.value === 'schema') return loadSchema()
  return loadTable()
}

function resetFilter() {
  Object.assign(filter, defaultHourRange(app.timezone || 'UTC'))
  filter.inst = undefined
  filter.schema = undefined
  filter.table = undefined
  filter.land = undefined
  filter.ready = undefined
  otherFilter.ingest_type = undefined
  otherFilter.job = ''
  otherFilter.status = undefined
  otherFilter.fromMonth = ''
  otherFilter.toMonth = ''
  load()
}

function onTabChange(key: string | number) {
  activeTab.value = String(key) as ReadyTab
  load()
}

onMounted(async () => {
  try {
    await app.loadHealth()
  } catch {
    /* ignore */
  }
  await withCatalogLoad(() => app.loadCatalog())
  otherJobs.value = await getJobs().catch(() => [])
  Object.assign(filter, defaultHourRange(app.timezone))
  if (route.query.inst) filter.inst = String(route.query.inst)
  if (route.query.schema) filter.schema = String(route.query.schema)
  if (route.query.table) filter.table = String(route.query.table)
  if (route.query.tab === 'schema' && canSeeTab('schema')) activeTab.value = 'schema'
  if (route.query.tab === 'other') activeTab.value = 'other'
  if (route.query.job_id) otherFilter.job = String(route.query.job_id)
  load()
})

watch(
  () => [filter.inst, filter.schema],
  () => {
    if (!filter.inst) filter.schema = undefined
    if (!filter.schema) filter.table = undefined
  },
)

async function doEvaluate() {
  const err = hourRangeError(filter)
  if (err) {
    message.warning(err)
    return
  }
  if (activeTab.value === 'other') {
    try {
      await refreshDoneObservations({
        from_partition: hourKeys.value.from_hour,
        to_partition: hourKeys.value.to_hour,
      })
      message.success('已刷新观测')
      await loadOther()
    } catch (e) {
      handleApiError(e, '刷新观测失败')
    }
    return
  }
  try {
    const out = (await evaluateReadiness({
      biz_hour_key: hourKeys.value.to_hour,
      instance: filter.inst,
      // Schema tab：只评实例级；表 tab：可带库/表缩小范围（无库表时顺带评 schema）
      schema: activeTab.value === 'table' ? filter.schema : undefined,
      table: activeTab.value === 'table' ? filter.table : undefined,
    })) as { evaluated?: number; schema_evaluated?: number; schema_error?: string }
    const parts = [`已刷新 ${hourKeys.value.to_hour}`]
    if (typeof out?.evaluated === 'number') parts.push(`表 ${out.evaluated}`)
    if (typeof out?.schema_evaluated === 'number') parts.push(`schema ${out.schema_evaluated}`)
    if (out?.schema_error) message.warning(`Schema 评估失败：${out.schema_error}`)
    else message.success(parts.join(' · '))
    load()
  } catch (e) {
    handleApiError(e, '评估失败')
  }
}

function goRelated(path: '/offsets' | '/runs') {
  const row = detailRow.value
  if (!row) return
  detailOpen.value = false
  void router.push({
    path,
    query: { inst: row.src_instance, schema: row.src_schema, table: row.src_table, hour: row.biz_hour_key },
  })
}

function goSchemaOffsets() {
  const row = schemaDetailRow.value
  if (!row) return
  schemaDetailOpen.value = false
  void router.push({
    path: '/offsets',
    query: { inst: row.src_instance, tab: 'schema', hour: row.biz_hour_key },
  })
}

const rows = computed(() => filterReadiness(resp.value?.items ?? [], filter.land))
const schemaRows = computed(() => schemaResp.value?.items ?? [])
const gateKey = computed(() => resp.value?.biz_hour_key || hourKeys.value.to_hour)
const gateRows = computed(() => rows.value.filter((r) => r.biz_hour_key === gateKey.value))
const gateSummary = computed(() => summarizeReadiness(gateRows.value))
const uniqueTables = computed(
  () => new Set(gateRows.value.map((r) => `${r.src_instance}.${r.src_schema}.${r.src_table}`)).size,
)
const schemaReadyCount = computed(() => schemaRows.value.filter((r) => r.is_ready).length)
const schemaInstances = computed(() => new Set(schemaRows.value.map((r) => r.src_instance)).size)

const HOUR_KEY_RE = /^\d{10}$/

function quietWindowSec(row: { quiet_window_sec?: number | null }): number {
  return row.quiet_window_sec ?? DEFAULT_QUIET_WINDOW_SEC
}

function rowKeyOf(row: ReadinessItem): string {
  return `${row.src_instance}.${row.src_schema}.${row.src_table}.${row.biz_hour_key}`
}

function schemaRowKeyOf(row: SchemaReadinessItem): string {
  return `${row.src_instance}.${row.biz_hour_key}`
}

/** 环节闸门时间（ISO 时刻）：小时结束（分区时区）+ 附加秒。① 用 0，② 用 quiet_window_sec。 */
function stageGateAt(row: { biz_hour_key: string }, extraSec: number): string | null {
  const key = String(row.biz_hour_key || '')
  if (!HOUR_KEY_RE.test(key)) return null
  const ymd = `${key.slice(0, 4)}-${key.slice(4, 6)}-${key.slice(6, 8)}`
  const startMs = new Date(zonedHourStartIso(ymd, key.slice(8, 10), app.timezone)).getTime()
  return new Date(startMs + 3600_000 + extraSec * 1000).toISOString()
}

/** 各环节时间（列表副文，分区时区紧凑）：① 目标小时结束 / ② 闸门 / 落地 / ODS 分区。 */
function buildRowTimes(row: ReadinessItem) {
  if (isReadinessExempt(row)) return { s1: '—', s2: '—', landing: '—', partition: '—' }
  return {
    s1: formatUtcShort(stageGateAt(row, 0)),
    s2: formatUtcShort(stageGateAt(row, quietWindowSec(row))),
    landing: formatUtcShort(row.landing_ready_at),
    partition: formatUtcShort(row.ready_at),
  }
}

function buildSchemaRowTimes(row: SchemaReadinessItem) {
  return {
    s1: formatUtcShort(stageGateAt(row, 0)),
    s2: formatUtcShort(stageGateAt(row, quietWindowSec(row))),
    ready: formatUtcShort(row.ready_at),
  }
}

/** 行级时间缓存：同一行在模板多处引用时避免重复做时区换算。 */
const rowTimesCache = computed(() => {
  const map = new Map<string, ReturnType<typeof buildRowTimes>>()
  for (const r of rows.value) map.set(rowKeyOf(r), buildRowTimes(r))
  return map
})

const schemaTimesCache = computed(() => {
  const map = new Map<string, ReturnType<typeof buildSchemaRowTimes>>()
  for (const r of schemaRows.value) map.set(schemaRowKeyOf(r), buildSchemaRowTimes(r))
  return map
})

function timesOf(row: ReadinessItem) {
  return rowTimesCache.value.get(rowKeyOf(row)) ?? buildRowTimes(row)
}

function schemaTimesOf(row: SchemaReadinessItem) {
  return schemaTimesCache.value.get(schemaRowKeyOf(row)) ?? buildSchemaRowTimes(row)
}

/** 详情抽屉：各环节判定 + 闸门 / 达成时间。 */
const detailStages = computed(() => {
  const r = detailRow.value
  if (!r) return []
  return [
    { label: '⓪ connector_healthy', ok: r.connector_healthy, at: '' },
    {
      label: '① consumer_progressed / group_stable / 源 Binlog 水位',
      ok: r.consumer_progressed && r.group_stable && r.watermark_passed,
      at: `目标小时结束 ${formatUtc(stageGateAt(r, 0))}`,
    },
    {
      label: `② quiet_window_passed · quiet_window_sec=${quietWindowSec(r)}`,
      ok: r.quiet_window_passed,
      at: formatUtc(stageGateAt(r, quietWindowSec(r))),
    },
    { label: '落地 landing_ready（锁存）', ok: r.landing_ready, at: formatUtc(r.landing_ready_at) },
    { label: '③ ods_consumed / is_ready', ok: r.is_ready, at: formatUtc(r.ready_at) },
  ]
})

const schemaDetailStages = computed(() => {
  const r = schemaDetailRow.value
  if (!r) return []
  return [
    { label: '⓪ schema_sink + 增量 source 健康', ok: r.connector_healthy, at: '' },
    {
      label: '① schema_sink 消费推进 / group_stable / 源 Binlog 水位',
      ok: r.consumer_progressed && r.group_stable && r.watermark_passed,
      at: `目标小时结束 ${formatUtc(stageGateAt(r, 0))}`,
    },
    {
      label: `② quiet_window_passed · quiet_window_sec=${quietWindowSec(r)}`,
      ok: r.quiet_window_passed,
      at: formatUtc(stageGateAt(r, quietWindowSec(r))),
    },
    { label: 'Schema 就绪 is_ready（锁存）', ok: r.is_ready, at: formatUtc(r.ready_at) },
  ]
})

const columns = [
  { title: '表', key: 'k', width: 240 },
  { title: '⓪', key: 'c0', width: 80 },
  { title: '①', key: 'c1', width: 130 },
  { title: '② quiet', key: 'c2', width: 130 },
  { title: '落地就绪', key: 'land', width: 130 },
  { title: 'ODS（Binlog）', key: 'part', width: 130 },
  { title: '检查', dataIndex: 'check_count', width: 60 },
  { title: '操作', key: 'ops', width: 70 },
]

const schemaColumns = [
  { title: '实例', key: 'k', width: 200 },
  { title: '⓪', key: 'c0', width: 80 },
  { title: '①', key: 'c1', width: 160 },
  { title: '② quiet', key: 'c2', width: 130 },
  { title: 'Schema 就绪', key: 'ready', width: 130 },
  { title: '落地就绪', key: 'done', width: 120 },
  { title: '检查', dataIndex: 'check_count', width: 60 },
  { title: '操作', key: 'ops', width: 70 },
]
</script>

<template>
  <div>
    <div class="crumb">数据集成 / 运行 / 落地就绪</div>
    <div class="page-h">
      <h1>落地就绪</h1>
      <div style="flex: 1" />
      <a-button
        v-if="visibleTabs.length"
        v-resource="'button.status.readiness_evaluate'"
        type="primary"
        @click="doEvaluate"
        >{{ activeTab === 'other' ? '刷新观测' : '刷新状态' }}</a-button>
      >
    </div>

    <a-tabs :active-key="activeTab" size="small" @change="onTabChange">
      <a-tab-pane v-if="canSeeTab('table')" key="table" tab="CDC 表就绪" />
      <a-tab-pane v-if="canSeeTab('schema')" key="schema" tab="CDC Schema 就绪" />
      <a-tab-pane v-if="canSeeTab('other')" key="other" tab="其它就绪" />
    </a-tabs>

    <a-empty v-if="!visibleTabs.length" description="当前角色无可见标签页" />

    <div v-if="visibleTabs.length" class="filters">
      <PartitionRangeFilters
        v-if="activeTab === 'other'"
        :frequency="otherFrequency"
        v-model:from-date="filter.fromDate"
        v-model:from-hour="filter.fromHour"
        v-model:to-date="filter.toDate"
        v-model:to-hour="filter.toHour"
        v-model:from-month="otherFilter.fromMonth"
        v-model:to-month="otherFilter.toMonth"
        :tz-label="app.timezone"
      />
      <HourRangeFilters
        v-else
        v-model:from-date="filter.fromDate"
        v-model:from-hour="filter.fromHour"
        v-model:to-date="filter.toDate"
        v-model:to-hour="filter.toHour"
        :tz-label="app.timezone"
      />
      <div v-if="activeTab !== 'other'" class="f">
        <span>实例</span>
        <a-select
          v-model:value="filter.inst"
          style="width: 140px"
          allow-clear
          placeholder="全部实例"
          show-search
          :filter-option="filterSelectOption"
          :options="instanceOptions"
          @change="filter.schema = undefined; filter.table = undefined"
        />
      </div>
      <template v-if="activeTab === 'table'">
        <div class="f">
          <span>库</span>
          <a-select
            v-model:value="filter.schema"
            style="width: 120px"
            allow-clear
            placeholder="全部库"
            show-search
            :filter-option="filterSelectOption"
            :options="schemaOptions"
            @change="filter.table = undefined"
          />
        </div>
        <div class="f">
          <span>表</span>
          <a-select
            v-model:value="filter.table"
            style="width: 120px"
            allow-clear
            placeholder="全部表"
            show-search
            :filter-option="filterSelectOption"
            :options="tableOptions"
          />
        </div>
        <div class="f">
          <span>落地就绪</span>
          <a-select v-model:value="filter.land" style="width: 110px" allow-clear placeholder="全部">
            <a-select-option value="1">是</a-select-option>
            <a-select-option value="0">否</a-select-option>
            <a-select-option value="exempt">无责任</a-select-option>
          </a-select>
        </div>
      </template>
      <template v-else-if="activeTab === 'schema'">
        <div class="f">
          <span>落地就绪</span>
          <a-select v-model:value="filter.ready" style="width: 90px" allow-clear placeholder="全部">
            <a-select-option value="1">是</a-select-option>
            <a-select-option value="0">否</a-select-option>
          </a-select>
        </div>
      </template>
      <template v-else>
        <div class="f"><span>类型</span>
          <a-select v-model:value="otherFilter.ingest_type" allow-clear placeholder="全部" style="width: 120px">
            <a-select-option value="jdbc">湖仓同步</a-select-option>
            <a-select-option value="api">二三方采集</a-select-option>
          </a-select>
        </div>
        <div class="f"><span>任务 / 表</span><a-input v-model:value="otherFilter.job" style="width: 180px" /></div>
        <div class="f"><span>done 状态</span>
          <a-select v-model:value="otherFilter.status" allow-clear placeholder="全部" style="width: 140px">
            <a-select-option value="valid">valid</a-select-option>
            <a-select-option value="empty_valid">empty_valid</a-select-option>
            <a-select-option value="waiting">waiting</a-select-option>
            <a-select-option value="missing">missing</a-select-option>
            <a-select-option value="invalid">invalid</a-select-option>
            <a-select-option value="not_applicable">not_applicable</a-select-option>
          </a-select>
        </div>
      </template>
      <a-button @click="resetFilter">重置</a-button>
      <a-button v-resource="'button.readiness.query'" type="primary" @click="load">查询</a-button>
    </div>

    <template v-if="visibleTabs.length && activeTab === 'table'">
      <div v-if="resp?.snapshot_in_progress" class="alert">
        全量初始化进行中（init connector 快照）：仅未落地的表暂不新锁存；已落地小时仍按 landing_ready 入仓，不阻断 Airflow 入湖。
        轮次：{{
          (resp?.init_rounds || [])
            .map((r) => `${r.instance_name}.${r.schema_name}(${(r.tables || []).join(',')})`)
            .join('；') || '—'
        }}
      </div>
      <div v-if="resp?.missing_tables?.length" class="alert">
        missing_tables：{{ resp.missing_tables.length }} 张表待首次评估（{{ resp.missing_tables.join(', ') }}），尚无本小时就绪行；不是失败态。演进与 ODS
        按表等待 landing_ready，不依赖整库 all_landing_ready。
      </div>

      <div style="display: grid; grid-template-columns: repeat(3, 1fr); gap: 12px; margin-bottom: 16px">
        <div class="stat-card">
          <div class="stat-v">{{ uniqueTables }}</div>
          <div class="stat-l">结束小时表数</div>
          <div class="t2">责任 {{ gateSummary.responsible }} · 无责任 {{ gateSummary.exempt }}</div>
        </div>
        <div class="stat-card">
          <div class="stat-v" :class="gateSummary.responsible ? 'st-warn' : 'st-muted'">{{ gateSummary.landed }} / {{ gateSummary.responsible }}</div>
          <div class="stat-l">对象存储落地</div>
        </div>
        <div class="stat-card">
          <div class="stat-v" :class="gateSummary.responsible ? 'st-info' : 'st-muted'">{{ gateSummary.ready }} / {{ gateSummary.responsible }}</div>
          <div class="stat-l">ODS（Binlog）</div>
        </div>
      </div>

      <p v-if="gateSummary.exempt" class="hint">接入前无责任小时无需落地或 ODS 加载，已从落地和 ODS 就绪统计中排除；调度放行不代表加载成功。</p>

      <a-table
        :columns="columns"
        :data-source="rows"
        :loading="loading"
        :row-key="rowKeyOf"
        size="small"
        :pagination="tablePagination()"
      >
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'k'">
            <div class="t1">{{ record.src_instance }}.{{ record.src_schema }}.{{ record.src_table }}</div>
            <div class="t2">hr={{ record.biz_hour_key }} · {{ hourRangeLabel(String(record.biz_hour_key).slice(-2), app.timezone) }}</div>
            <div v-if="isReadinessExempt(record as ReadinessItem)" class="t2">接入前无责任小时 · 免加载</div>
          </template>
          <template v-else-if="isReadinessExempt(record as ReadinessItem) && ['c0', 'c1', 'c2'].includes(String(column.key))">
            <span class="st-muted">不适用</span>
          </template>
          <template v-else-if="column.key === 'c0'">
            <span :class="record.connector_healthy ? 'st-ok' : 'st-warn'">{{ record.connector_healthy ? '通过' : '未过' }}</span>
          </template>
          <template v-else-if="column.key === 'c1'">
            <div>
              <span
                :class="record.consumer_progressed && record.group_stable && record.watermark_passed ? 'st-ok' : 'st-warn'"
                >{{ record.consumer_progressed && record.group_stable && record.watermark_passed ? '通过' : '未过' }}</span
              >
              <div class="t2">闸门 {{ timesOf(record as ReadinessItem).s1 }}</div>
            </div>
          </template>
          <template v-else-if="column.key === 'c2'">
            <div>
              <span :class="record.quiet_window_passed ? 'st-ok' : 'st-warn'">{{
                record.quiet_window_passed ? '通过' : '未过'
              }}</span>
              <div class="t2">闸门 {{ timesOf(record as ReadinessItem).s2 }}</div>
            </div>
          </template>
          <template v-else-if="column.key === 'land'">
            <DoneStatusTag :status="(record as ReadinessItem).done_status || ((record as ReadinessItem).landing_ready ? 'valid' : 'waiting')" />
          </template>
          <template v-else-if="column.key === 'part'">
            <div>
              <span :class="landCls(partitionCell(record as ReadinessItem))">{{ partitionCell(record as ReadinessItem) }}</span>
              <div class="t2">{{ timesOf(record as ReadinessItem).partition }}</div>
            </div>
          </template>
          <template v-else-if="column.key === 'ops'">
            <a v-resource="'button.readiness.detail'" @click="detailRow = record as ReadinessItem; detailOpen = true">详情</a>
          </template>
        </template>
      </a-table>
    </template>

    <template v-else-if="visibleTabs.length && activeTab === 'schema'">
      <div style="display: grid; grid-template-columns: repeat(2, 1fr); gap: 12px; margin-bottom: 16px">
        <div class="stat-card">
          <div class="stat-v">{{ schemaInstances }}</div>
          <div class="stat-l">实例数</div>
        </div>
        <div class="stat-card">
          <div class="stat-v st-info">{{ schemaReadyCount }} / {{ schemaRows.length }}</div>
          <div class="stat-l">Schema 就绪</div>
        </div>
      </div>

      <a-table
        :columns="schemaColumns"
        :data-source="schemaRows"
        :loading="loading"
        :row-key="schemaRowKeyOf"
        size="small"
        :pagination="tablePagination()"
      >
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'k'">
            <div class="t1">{{ record.src_instance }}</div>
            <div class="t2">hr={{ record.biz_hour_key }} · {{ hourRangeLabel(String(record.biz_hour_key).slice(-2), app.timezone) }} · topic=cdc.{{ record.src_instance }}</div>
          </template>
          <template v-else-if="column.key === 'c0'">
            <span :class="record.connector_healthy ? 'st-ok' : 'st-warn'">{{ record.connector_healthy ? '通过' : '未过' }}</span>
          </template>
          <template v-else-if="column.key === 'c1'">
            <div>
              <span
                :class="record.consumer_progressed && record.group_stable && record.watermark_passed ? 'st-ok' : 'st-warn'"
                >{{ record.consumer_progressed && record.group_stable && record.watermark_passed ? '通过' : '未过' }}</span
              >
              <div class="t2">闸门 {{ schemaTimesOf(record as SchemaReadinessItem).s1 }}</div>
            </div>
          </template>
          <template v-else-if="column.key === 'c2'">
            <div>
              <span :class="record.quiet_window_passed ? 'st-ok' : 'st-warn'">{{
                record.quiet_window_passed ? '通过' : '未过'
              }}</span>
              <div class="t2">闸门 {{ schemaTimesOf(record as SchemaReadinessItem).s2 }}</div>
            </div>
          </template>
          <template v-else-if="column.key === 'ready'">
            <div>
              <span :class="record.is_ready ? 'st-ok' : 'st-warn'">{{ record.is_ready ? '已就绪' : '未就绪' }}</span>
              <div class="t2">{{ schemaTimesOf(record as SchemaReadinessItem).ready }}</div>
            </div>
          </template>
          <template v-else-if="column.key === 'done'">
            <DoneStatusTag :status="(record as SchemaReadinessItem).done_status" />
          </template>
          <template v-else-if="column.key === 'ops'">
            <a
              v-resource="'button.readiness.detail'"
              @click="schemaDetailRow = record as SchemaReadinessItem; schemaDetailOpen = true"
              >详情</a
            >
          </template>
        </template>
      </a-table>
    </template>

    <template v-else-if="activeTab === 'other'">
      <div style="display: grid; grid-template-columns: repeat(3, 1fr); gap: 12px; margin-bottom: 16px">
        <div class="stat-card"><div class="stat-v">{{ doneSummary.object_count }}</div><div class="stat-l">结束分区对象数</div></div>
        <div class="stat-card"><div class="stat-v">{{ doneSummary.done_valid }}</div><div class="stat-l">done 有效</div></div>
        <div class="stat-card"><div class="stat-v">{{ doneSummary.ods_success }}</div><div class="stat-l">ODS 成功</div></div>
      </div>
      <a-table :data-source="doneRows" :loading="loading" :row-key="(r: DoneObservation) => `${r.job_id || r.object}.${r.partition_key}`" size="small" :pagination="tablePagination()" :columns="[{ title: '对象', key: 'obj' }, { title: 'partition_key', dataIndex: 'partition_key' }, { title: 'done 状态', key: 'st' }, { title: 'revision', dataIndex: 'revision' }, { title: 'file_count', dataIndex: 'file_count' }, { title: 'total_bytes', dataIndex: 'total_bytes' }, { title: 'completed_at', dataIndex: 'completed_at' }, { title: 'ODS 运行', dataIndex: 'ods_state' }, { title: '操作', key: 'ops' }]">
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'obj'">{{ record.object || record.table || record.job_id }}</template>
          <template v-else-if="column.key === 'st'"><DoneStatusTag :status="record.status" /></template>
          <template v-else-if="column.dataIndex === 'completed_at'">{{ formatUtc(record.completed_at) }}</template>
          <template v-else-if="column.key === 'ops'"><a @click="doneDetail = record as DoneObservation; doneDetailOpen = true">详情</a></template>
        </template>
      </a-table>
    </template>

    <ResizableDrawer v-model:open="detailOpen" :title="`就绪 · ${detailRow?.src_instance}.${detailRow?.src_schema}.${detailRow?.src_table}`" :width="640">
      <template v-if="detailRow">
        <p class="hint">hr={{ detailRow.biz_hour_key }} · {{ hourRangeLabel(String(detailRow.biz_hour_key).slice(-2), app.timezone) }} · 禁止只给一个布尔 · ② 为小时结束 + QUIET_WINDOW_SEC · 各环节时间为分区时区</p>
        <a-alert
          v-if="isReadinessExempt(detailRow)"
          type="info"
          show-icon
          message="无责任 / 免加载"
          :description="`目标小时早于接入起始小时 ${exemptFirstHourKey(detailRow)}，无需落地或 ODS 加载；就绪标志仅用于调度放行，不代表加载成功。`"
          style="margin-bottom: 12px"
        />
        <div
          v-for="s in detailStages"
          :key="s.label"
          style="display: flex; justify-content: space-between; align-items: flex-start; padding: 8px 0; border-bottom: 1px solid var(--line)"
        >
          <div>
            <div>{{ s.label }}</div>
            <div class="t2">{{ isReadinessExempt(detailRow) ? '—' : s.at || '—' }}</div>
          </div>
          <span :class="isReadinessExempt(detailRow) ? 'st-muted' : s.ok ? 'st-ok' : 'st-warn'">{{ isReadinessExempt(detailRow) ? '不适用' : s.ok ? '通过' : '未过' }}</span>
        </div>
        <p class="hint" style="margin-top: 8px">
          最近校验 {{ formatUtc(detailRow.check_ts) }} · check_count={{ detailRow.check_count ?? '—' }} ·
          ods_row_count={{ detailRow.ods_row_count ?? '—' }} · notes: {{ detailRow.notes || '—' }}
        </p>
        <p class="hint">done {{ detailRow.done_status || '—' }} · bucket {{ detailRow.done_bucket || '—' }} · key {{ detailRow.done_key || '—' }} · revision {{ detailRow.done_revision ?? '—' }}</p>
        <a-space style="margin-top: 12px">
          <a-button v-resource="'button.readiness.offsets'" @click="goRelated('/offsets')">同表消费延迟</a-button>
          <a-button @click="goRelated('/runs')">同表调度运行</a-button>
        </a-space>
      </template>
    </ResizableDrawer>

    <ResizableDrawer
      v-model:open="schemaDetailOpen"
      :title="`Schema 就绪 · ${schemaDetailRow?.src_instance}`"
      :width="640"
    >
      <template v-if="schemaDetailRow">
        <p class="hint">
          hr={{ schemaDetailRow.biz_hour_key }} ·
          {{ hourRangeLabel(String(schemaDetailRow.biz_hour_key).slice(-2), app.timezone) }} · topic=cdc.{{
            schemaDetailRow.src_instance
          }}
          · 供 schema_ingestion 闸门，无 Signal③
        </p>
        <div
          v-for="s in schemaDetailStages"
          :key="s.label"
          style="display: flex; justify-content: space-between; align-items: flex-start; padding: 8px 0; border-bottom: 1px solid var(--line)"
        >
          <div>
            <div>{{ s.label }}</div>
            <div class="t2">{{ s.at || '—' }}</div>
          </div>
          <span :class="s.ok ? 'st-ok' : 'st-warn'">{{ s.ok ? '通过' : '未过' }}</span>
        </div>
        <p class="hint" style="margin-top: 8px">
          最近校验 {{ formatUtc(schemaDetailRow.check_ts) }} · check_count={{ schemaDetailRow.check_count ?? '—' }} ·
          notes: {{ schemaDetailRow.notes || '—' }}
        </p>
        <p class="hint">done {{ schemaDetailRow.done_status || '—' }} · bucket {{ schemaDetailRow.done_bucket || '—' }} · key {{ schemaDetailRow.done_key || '—' }} · revision {{ schemaDetailRow.done_revision ?? '—' }}</p>
        <a-space style="margin-top: 12px">
          <a-button v-resource="'button.readiness.offsets'" @click="goSchemaOffsets">Schema Topic 消费延迟</a-button>
        </a-space>
      </template>
    </ResizableDrawer>

    <ResizableDrawer v-model:open="doneDetailOpen" title="done 观测详情" :width="640">
      <template v-if="doneDetail">
        <p>bucket {{ doneDetail.bucket || '—' }}</p>
        <p>key {{ doneDetail.key || '—' }}</p>
        <p>partition_key {{ doneDetail.partition_key }}</p>
        <p>timezone {{ doneDetail.timezone || '—' }}</p>
        <p>revision {{ doneDetail.revision ?? '—' }} · file_count {{ doneDetail.file_count ?? '—' }} · total_bytes {{ doneDetail.total_bytes ?? '—' }}</p>
        <p>completed_at {{ formatUtc(doneDetail.completed_at) }} · etag {{ doneDetail.etag || '—' }}</p>
        <p>{{ doneDetail.message || '—' }}</p>
        <a v-if="doneDetail.dag_id && doneDetail.run_id" @click="router.push(`/runs/${encodeURIComponent(doneDetail.dag_id)}/${encodeURIComponent(doneDetail.run_id)}`)">调度运行</a>
      </template>
    </ResizableDrawer>
  </div>
</template>
