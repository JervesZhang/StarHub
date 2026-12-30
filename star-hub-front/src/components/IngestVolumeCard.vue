<script setup lang="ts">
import { ref, computed, watch, onMounted, onUnmounted } from 'vue'
import dayjs, { type Dayjs } from 'dayjs'
import { RangePicker } from 'ant-design-vue/es/date-picker/dayjs'
import { getIngestVolume, getJdbcSources, getJobs } from '@/api/index'
import type { IngestVolume, Job, JdbcSource } from '@/api/types'
import { useAppStore } from '@/stores/app'
import { filterSelectOption, toSelectOptions, type SelectOption } from '@/utils/select'
import { handleApiError, withCatalogLoad } from '@/utils/error'
import { INGEST_TYPE_LABEL } from '@/utils/jobs'
import {
  MAX_VOLUME_DAY_SPAN,
  dayRangeError,
  defaultWeekHourRange,
  todayYmd,
  volumeHourKeys,
  ymdDayCount,
} from '@/utils/time'

const props = withDefaults(
  defineProps<{
    lockedInstance?: string
    lockedSchema?: string
    tableOptions?: SelectOption[]
    showInstance?: boolean
    showSchema?: boolean
    showTable?: boolean
    showIngestType?: boolean
  }>(),
  { showInstance: true, showSchema: true, showTable: true, showIngestType: false },
)

const CHART_H = 320
const PAD = { l: 56, r: 20, t: 16, b: 36 }
const chartW = ref(960)
const wrapRef = ref<HTMLElement | null>(null)
let resizeObs: ResizeObserver | null = null

const app = useAppStore()
const loading = ref(false)
const data = ref<IngestVolume | null>(null)
const inst = ref<string | undefined>()
const schema = ref<string | undefined>()
const table = ref<string | undefined>()
const ingestType = ref<string | undefined>()
const jobId = ref<string | undefined>()
const sourceRegion = ref<string | undefined>()
const jobs = ref<Job[]>([])
const jdbcSources = ref<JdbcSource[]>([])
const week0 = defaultWeekHourRange('Asia/Shanghai')
const dateRange = ref<[string, string]>([week0.fromDate, week0.toDate])
const picking = ref<Dayjs | null>(null)
const hoverIdx = ref(-1)
let loadGen = 0
let ready = false

const instanceOptions = computed(() => app.instances.map((i) => ({ value: i.name, label: i.name })))
const filterInst = computed(() => props.lockedInstance || inst.value || undefined)
const filterSchema = computed(() => props.lockedSchema || schema.value || undefined)
const schemaOptions = computed(() =>
  inst.value ? toSelectOptions(app.schemasOf(inst.value)) : [],
)
const resolvedTableOptions = computed(() => {
  if (props.tableOptions) return props.tableOptions
  if (!filterInst.value || !filterSchema.value) return []
  return toSelectOptions(app.enabledTablesOf(filterInst.value, filterSchema.value))
})
const schemaSelectable = computed(() => !!inst.value || !!props.lockedInstance)
const tableSelectable = computed(() => !!filterInst.value && !!filterSchema.value)
const showCdcObject = computed(() => !props.showIngestType || !ingestType.value || ingestType.value === 'cdc')
const showJdbcObject = computed(() => props.showIngestType && ingestType.value === 'jdbc')
const showApiObject = computed(() => props.showIngestType && ingestType.value === 'api')
const jobOptions = computed(() =>
  jobs.value
    .filter((j) => !ingestType.value || j.ingest_type === ingestType.value)
    .filter((j) => ingestType.value !== 'jdbc' || !sourceRegion.value || (j.source_region || j.source_ref) === sourceRegion.value)
    .map((j) => ({ value: j.job_id, label: j.job_name })),
)
const regionOptions = computed(() => jdbcSources.value.map((s) => ({ value: s.region, label: s.region })))

const scopeHint = computed(() => {
  if (jobId.value) return jobs.value.find((j) => j.job_id === jobId.value)?.job_name || jobId.value
  if (table.value) return `${filterInst.value}.${filterSchema.value}.${table.value}`
  if (filterInst.value && filterSchema.value) return `${filterInst.value}.${filterSchema.value} 全库`
  if (filterInst.value) return `${filterInst.value} 全实例`
  if (ingestType.value) return INGEST_TYPE_LABEL[ingestType.value as keyof typeof INGEST_TYPE_LABEL] || ingestType.value
  return '全局'
})

function onIngestTypeChange() {
  inst.value = undefined
  schema.value = undefined
  table.value = undefined
  jobId.value = undefined
  sourceRegion.value = undefined
}

function onInstChange() {
  schema.value = undefined
  table.value = undefined
}

function onSchemaChange() {
  table.value = undefined
}

function disabledDate(current: Dayjs) {
  if (!current) return false
  const cur = current.format('YYYY-MM-DD')
  if (cur > todayYmd(app.timezone)) return true
  const start = picking.value
  if (!start) return false
  const startYmd = start.format('YYYY-MM-DD')
  const from = cur < startYmd ? cur : startYmd
  const to = cur < startYmd ? startYmd : cur
  return ymdDayCount(from, to) > MAX_VOLUME_DAY_SPAN
}

function onCalendarChange(dates: unknown) {
  const pair = Array.isArray(dates) ? dates : []
  const first = pair[0]
  const second = pair[1]
  if (first && !second) {
    picking.value = typeof first === 'string' ? dayjs(first) : (first as Dayjs)
    return
  }
  picking.value = null
}

function fmtRows(n: number): string {
  const v = Math.round(n)
  if (v >= 100_000_000) return trimDotZero((v / 100_000_000).toFixed(1)) + '亿'
  if (v >= 10_000) return trimDotZero((v / 10_000).toFixed(1)) + '万'
  return v.toLocaleString('zh-CN')
}

function trimDotZero(text: string): string {
  return text.endsWith('.0') ? text.slice(0, -2) : text
}

function formatBucket(bucket: string): string {
  if (bucket.length === 10) {
    return `${bucket.slice(4, 6)}-${bucket.slice(6, 8)} ${bucket.slice(8, 10)}:00`
  }
  if (bucket.length === 8) {
    return `${bucket.slice(4, 6)}-${bucket.slice(6, 8)}`
  }
  return bucket
}

function niceMax(raw: number): number {
  if (raw <= 0) return 1
  const exp = 10 ** Math.floor(Math.log10(raw))
  const n = raw / exp
  let nice = 10
  if (n <= 1) nice = 1
  else if (n <= 2) nice = 2
  else if (n <= 5) nice = 5
  return nice * exp
}

function pickTicks<T>(items: T[], maxN: number): { i: number; item: T }[] {
  if (!items.length) return []
  if (items.length <= maxN) return items.map((item, i) => ({ i, item }))
  const out: { i: number; item: T }[] = []
  const step = (items.length - 1) / (maxN - 1)
  for (let k = 0; k < maxN; k++) {
    const i = Math.round(k * step)
    if (out.at(-1)?.i !== i) out.push({ i, item: items[i] as T })
  }
  return out
}

const chart = computed(() => {
  const W = Math.max(320, chartW.value)
  const H = CHART_H
  const points = data.value?.points ?? []
  const innerW = W - PAD.l - PAD.r
  const innerH = H - PAD.t - PAD.b
  const n = points.length
  const yMax = niceMax(Math.max(0, ...points.map((p) => p.rows)))
  const xAt = (i: number) => (n <= 1 ? PAD.l + innerW / 2 : PAD.l + (i / (n - 1)) * innerW)
  const yAt = (v: number) => PAD.t + innerH - (v / yMax) * innerH
  const coords = points.map((p, i) => ({
    ...p,
    x: xAt(i),
    y: yAt(p.rows),
    label: formatBucket(p.bucket),
  }))
  const line = coords.map((c, i) => `${i ? 'L' : 'M'}${c.x.toFixed(1)},${c.y.toFixed(1)}`).join(' ')
  // 仅在 n > 0 时使用；noUncheckedIndexedAccess 下需断言
  const last = coords[n - 1]!
  const first = coords[0]!
  const area =
    n > 0
      ? `${line} L${last.x.toFixed(1)},${(PAD.t + innerH).toFixed(1)} L${first.x.toFixed(1)},${(PAD.t + innerH).toFixed(1)} Z`
      : ''
  const yTicks = [0, 0.5, 1].map((r) => {
    const v = yMax * r
    return { v, y: yAt(v), label: fmtRows(v) }
  })
  return {
    W,
    H,
    coords,
    line,
    area,
    yTicks,
    xTicks: pickTicks(coords, 7),
    baseY: PAD.t + innerH,
    showDots: n > 0 && n <= 48,
  }
})

const hover = computed(() => {
  const i = hoverIdx.value
  if (i < 0 || i >= chart.value.coords.length) return null
  return chart.value.coords[i]
})

function onMove(e: MouseEvent) {
  const svg = e.currentTarget as SVGSVGElement
  const rect = svg.getBoundingClientRect()
  if (!rect.width) return
  const x = ((e.clientX - rect.left) / rect.width) * chart.value.W
  let best = -1
  let bestD = Infinity
  for (let i = 0; i < chart.value.coords.length; i++) {
    const d = Math.abs(chart.value.coords[i]!.x - x)
    if (d < bestD) {
      bestD = d
      best = i
    }
  }
  hoverIdx.value = best
}

async function load() {
  const [fromDate, toDate] = dateRange.value || ['', '']
  const err = dayRangeError(fromDate, toDate)
  if (err) return
  const keys = volumeHourKeys(fromDate, toDate, app.timezone)
  const gen = ++loadGen
  loading.value = true
  try {
    const next = await getIngestVolume({
      from_hour: keys.from_hour,
      to_hour: keys.to_hour,
      ingest_type: props.showIngestType ? ingestType.value : undefined,
      instance: showCdcObject.value ? filterInst.value : undefined,
      schema: showCdcObject.value && filterInst.value ? filterSchema.value : undefined,
      table: showCdcObject.value && filterInst.value && filterSchema.value ? table.value || undefined : undefined,
      job_id: jobId.value || undefined,
    })
    if (gen !== loadGen) return
    data.value = next
  } catch (e) {
    if (gen !== loadGen) return
    handleApiError(e, '加载接入数据量失败')
    data.value = null
  } finally {
    if (gen === loadGen) loading.value = false
  }
}

onMounted(async () => {
  resizeObs = new ResizeObserver((entries) => {
    const w = Math.round(entries[0]?.contentRect.width || 0)
    if (w > 0 && w !== chartW.value) chartW.value = w
  })
  if (wrapRef.value) resizeObs.observe(wrapRef.value)
  try {
    await app.loadHealth()
  } catch {
    /* ignore */
  }
  const week = defaultWeekHourRange(app.timezone)
  dateRange.value = [week.fromDate, week.toDate]
  if (!props.lockedInstance) {
    await withCatalogLoad(() => app.loadCatalog())
  }
  if (props.showIngestType) {
    jobs.value = await getJobs().catch(() => [])
    jdbcSources.value = await getJdbcSources().catch(() => [])
  }
  ready = true
  await load()
})

onUnmounted(() => {
  resizeObs?.disconnect()
  resizeObs = null
})

watch([dateRange, inst, schema, table, ingestType, jobId, sourceRegion], () => {
  if (ready) load()
})
</script>

<template>
  <a-card size="small" title="接入数据量">
    <template #extra>
      <span class="t2">{{ scopeHint }} · 合计 {{ fmtRows(data?.total_rows ?? 0) }} 行</span>
    </template>
    <div class="filters" style="margin-bottom: 8px">
      <div class="f">
        <span>时间范围</span>
        <RangePicker
          v-model:value="dateRange"
          value-format="YYYY-MM-DD"
          :allow-clear="false"
          :disabled-date="disabledDate"
          style="width: 240px"
          @calendar-change="onCalendarChange"
        />
      </div>
      <div v-if="showIngestType" class="f">
        <span>接入任务类型</span>
        <a-select
          v-model:value="ingestType"
          style="width: 140px"
          allow-clear
          placeholder="全部"
          @change="onIngestTypeChange"
        >
          <a-select-option value="cdc">CDC同步</a-select-option>
          <a-select-option value="jdbc">湖仓同步</a-select-option>
          <a-select-option value="api">二三方采集</a-select-option>
        </a-select>
      </div>
      <div v-if="showCdcObject && showInstance && !lockedInstance" class="f">
        <span>实例</span>
        <a-select
          v-model:value="inst"
          style="width: 140px"
          allow-clear
          placeholder="全部实例"
          show-search
          :filter-option="filterSelectOption"
          :options="instanceOptions"
          @change="onInstChange"
        />
      </div>
      <div v-if="showCdcObject && showSchema && !lockedSchema" class="f">
        <span>库</span>
        <a-select
          v-model:value="schema"
          style="width: 130px"
          allow-clear
          placeholder="全部库"
          :disabled="!schemaSelectable"
          show-search
          :filter-option="filterSelectOption"
          :options="schemaOptions"
          @change="onSchemaChange"
        />
      </div>
      <div v-if="showJdbcObject" class="f">
        <span>源 region</span>
        <a-select
          v-model:value="sourceRegion"
          style="width: 140px"
          allow-clear
          placeholder="全部"
          show-search
          :filter-option="filterSelectOption"
          :options="regionOptions"
          @change="jobId = undefined"
        />
      </div>
      <div v-if="showJdbcObject || showApiObject" class="f">
        <span>任务</span>
        <a-select
          v-model:value="jobId"
          style="width: 200px"
          allow-clear
          placeholder="全部任务"
          show-search
          :filter-option="filterSelectOption"
          :options="jobOptions"
        />
      </div>
      <div v-if="showCdcObject && showTable" class="f">
        <span>表</span>
        <a-select
          v-model:value="table"
          style="width: 150px"
          allow-clear
          placeholder="全部表"
          :disabled="!tableSelectable"
          show-search
          :filter-option="filterSelectOption"
          :options="resolvedTableOptions"
        />
      </div>
    </div>
    <a-spin :spinning="loading">
      <div ref="wrapRef" class="chart-wrap">
        <svg
          :viewBox="`0 0 ${chart.W} ${chart.H}`"
          class="chart"
          preserveAspectRatio="none"
          @mousemove="onMove"
          @mouseleave="hoverIdx = -1"
        >
          <line
            v-for="t in chart.yTicks"
            :key="t.label + t.y"
            :x1="PAD.l"
            :x2="chart.W - PAD.r"
            :y1="t.y"
            :y2="t.y"
            class="grid"
          />
          <text
            v-for="t in chart.yTicks"
            :key="'yl' + t.label + t.y"
            :x="PAD.l - 6"
            :y="t.y + 4"
            class="axis"
            text-anchor="end"
          >
            {{ t.label }}
          </text>
          <path v-if="chart.area" :d="chart.area" class="area" />
          <path v-if="chart.line" :d="chart.line" class="line" />
          <circle
            v-for="(c, i) in chart.showDots ? chart.coords : []"
            :key="c.bucket"
            :cx="c.x"
            :cy="c.y"
            :r="hoverIdx === i ? 4 : 2.5"
            class="dot"
          />
          <template v-if="hover">
            <line :x1="hover.x" :x2="hover.x" :y1="PAD.t" :y2="chart.baseY" class="cross" />
            <circle :cx="hover.x" :cy="hover.y" r="4.5" class="dot-h" />
          </template>
          <text
            v-for="t in chart.xTicks"
            :key="t.item.bucket"
            :x="t.item.x"
            :y="chart.H - 8"
            class="axis"
            text-anchor="middle"
          >
            {{ t.item.label }}
          </text>
        </svg>
        <div v-if="hover" class="tip" :style="{ left: `${Math.min(92, Math.max(8, (hover.x / chart.W) * 100))}%` }">
          <div>{{ hover.label }}</div>
          <div><b>{{ fmtRows(hover.rows) }}</b> 行</div>
        </div>
        <div v-if="!loading && (!data || !(data.points || []).length)" class="empty st-muted">暂无接入数据量</div>
      </div>
    </a-spin>
  </a-card>
</template>

<style scoped>
.chart-wrap {
  position: relative;
  width: 100%;
  min-height: 320px;
}
.chart {
  display: block;
  width: 100%;
  height: 320px;
}
.grid {
  stroke: #f0f0f0;
  stroke-width: 1;
  vector-effect: non-scaling-stroke;
}
.axis {
  fill: var(--muted);
  font-size: 10px;
}
.area {
  fill: rgba(31, 122, 77, 0.12);
}
.line {
  fill: none;
  stroke: #1f7a4d;
  stroke-width: 1.8;
  vector-effect: non-scaling-stroke;
}
.dot {
  fill: #1f7a4d;
}
.dot-h {
  fill: #fff;
  stroke: #1f7a4d;
  stroke-width: 2;
}
.cross {
  stroke: #1f7a4d;
  stroke-dasharray: 3 3;
  vector-effect: non-scaling-stroke;
  stroke-width: 1;
  opacity: 0.45;
}
.tip {
  position: absolute;
  top: 8px;
  transform: translateX(-50%);
  background: #fff;
  border: 1px solid var(--line);
  border-radius: 6px;
  padding: 6px 8px;
  font-size: 12px;
  pointer-events: none;
  box-shadow: 0 4px 12px rgb(0 0 0 / 8%);
  white-space: nowrap;
}
.empty {
  position: absolute;
  inset: 0;
  display: flex;
  align-items: center;
  justify-content: center;
}
</style>
