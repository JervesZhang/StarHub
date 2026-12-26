<script setup lang="ts">
import { onMounted, reactive, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { message } from 'ant-design-vue'
import { getJobs, getRuns } from '@/api/index'
import type { DagRun, Job } from '@/api/types'
import HourRangeFilters from '@/components/HourRangeFilters.vue'
import StatusTag from '@/components/StatusTag.vue'
import { useAppStore } from '@/stores/app'
import { defaultHourRange, formatUtc, hourKeysFromRange, hourRangeError, zonedRangeIso } from '@/utils/time'
import { handleApiError } from '@/utils/error'
import { filterSelectOption } from '@/utils/select'
import { tablePagination } from '@/utils/pagination'
import { RUN_KIND_LABEL } from '@/utils/jobs'

const router = useRouter()
const route = useRoute()
const app = useAppStore()

const loading = ref(false)
const rows = ref<DagRun[]>([])
const jobs = ref<Job[]>([])

const filter = reactive({
  ...defaultHourRange('UTC'),
  ingest_type: undefined as string | undefined,
  job_id: undefined as string | undefined,
  dag_id: '',
  state: undefined as string | undefined,
  run_kind: undefined as string | undefined,
})

function rangeError(): string | null {
  const err = hourRangeError(filter)
  if (err) return err
  const keys = hourKeysFromRange(filter)
  const from = Number(keys.from_hour)
  const to = Number(keys.to_hour)
  if (to - from > 7 * 24) return '时间范围不能超过 7 天'
  return null
}

async function load() {
  const err = rangeError()
  if (err) {
    message.warning(err)
    return
  }
  loading.value = true
  try {
    const iso = zonedRangeIso(filter, app.timezone || 'UTC')
    const res = await getRuns({
      from: iso.from,
      to: iso.to,
      ingest_type: filter.ingest_type,
      job_id: filter.job_id,
      dag_id: filter.dag_id || undefined,
      state: filter.state,
      run_kind: filter.run_kind,
      limit: 500,
    })
    rows.value = res.items ?? []
  } catch (e) {
    handleApiError(e, '查询调度运行失败')
  } finally {
    loading.value = false
  }
}

function resetFilter() {
  Object.assign(filter, defaultHourRange(app.timezone || 'UTC'), {
    ingest_type: undefined,
    job_id: undefined,
    dag_id: '',
    state: undefined,
    run_kind: undefined,
  })
  load()
}

onMounted(async () => {
  try {
    await app.loadHealth()
  } catch {
    /* ignore */
  }
  Object.assign(filter, defaultHourRange(app.timezone || 'UTC'))
  const to = defaultHourRange(app.timezone || 'UTC')
  const fromMs = Date.now() - 24 * 3600_000
  const p = new Intl.DateTimeFormat('en-CA', {
    timeZone: app.timezone || 'UTC',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    hourCycle: 'h23',
  }).formatToParts(new Date(fromMs))
  const map: Record<string, string> = {}
  for (const part of p) {
    if (part.type !== 'literal') map[part.type] = part.value
  }
  filter.fromDate = `${map.year}-${map.month}-${map.day}`
  filter.fromHour = map.hour || '00'
  filter.toDate = to.toDate
  filter.toHour = to.toHour
  if (route.query.job_id) filter.job_id = String(route.query.job_id)
  if (route.query.dag_id) filter.dag_id = String(route.query.dag_id)
  if (route.query.ingest_type) filter.ingest_type = String(route.query.ingest_type)
  if (route.query.run_kind) filter.run_kind = String(route.query.run_kind)
  if (route.query.state) filter.state = String(route.query.state)
  if (route.query.fromDate) filter.fromDate = String(route.query.fromDate)
  if (route.query.fromHour) filter.fromHour = String(route.query.fromHour)
  if (route.query.toDate) filter.toDate = String(route.query.toDate)
  if (route.query.toHour) filter.toHour = String(route.query.toHour)
  jobs.value = await getJobs().catch(() => [])
  await load()
})

const columns = [
  { title: 'DAG', key: 'name', width: 240 },
  { title: '运行', dataIndex: 'run_id', width: 180 },
  { title: '责任分区', key: 'part', width: 140 },
  { title: '类型', key: 'kind', width: 120 },
  { title: '状态', key: 'st', width: 90 },
  { title: '开始', dataIndex: 'started_at', width: 170 },
  { title: '结束', dataIndex: 'ended_at', width: 170 },
  { title: '操作', key: 'ops', width: 140, fixed: 'right' as const },
]
</script>

<template>
  <div>
    <div class="crumb">数据集成 / 运行 / 调度运行</div>
    <div class="page-h">
      <h1>调度运行</h1>
      <div style="flex: 1" />
    </div>
    <div class="filters">
      <HourRangeFilters
        v-model:from-date="filter.fromDate"
        v-model:from-hour="filter.fromHour"
        v-model:to-date="filter.toDate"
        v-model:to-hour="filter.toHour"
        :tz-label="app.timezone"
      />
      <div class="f">
        <span>接入类型</span>
        <a-select v-model:value="filter.ingest_type" allow-clear placeholder="全部" style="width: 120px">
          <a-select-option value="cdc">CDC同步</a-select-option>
          <a-select-option value="jdbc">湖仓同步</a-select-option>
          <a-select-option value="api">二三方采集</a-select-option>
        </a-select>
      </div>
      <div class="f">
        <span>任务</span>
        <a-select
          v-model:value="filter.job_id"
          allow-clear
          show-search
          :filter-option="filterSelectOption"
          :options="jobs.map((j) => ({ value: j.job_id, label: j.job_name }))"
          style="width: 180px"
        />
      </div>
      <div class="f"><span>DAG</span><a-input v-model:value="filter.dag_id" allow-clear style="width: 180px" /></div>
      <div class="f">
        <span>运行状态</span>
        <a-select v-model:value="filter.state" allow-clear placeholder="全部" style="width: 120px">
          <a-select-option value="queued">queued</a-select-option>
          <a-select-option value="running">running</a-select-option>
          <a-select-option value="success">success</a-select-option>
          <a-select-option value="failed">failed</a-select-option>
        </a-select>
      </div>
      <div class="f">
        <span>类型</span>
        <a-select v-model:value="filter.run_kind" allow-clear placeholder="全部" style="width: 140px">
          <a-select-option v-for="(label, key) in RUN_KIND_LABEL" :key="key" :value="key">{{ label }}</a-select-option>
        </a-select>
      </div>
      <a-button @click="resetFilter">重置</a-button>
      <a-button type="primary" @click="load">查询</a-button>
    </div>
    <a-table
      :columns="columns"
      :data-source="rows"
      :loading="loading"
      :row-key="(r: DagRun) => `${r.dag_id}.${r.run_id}`"
      size="small"
      :scroll="{ x: 1300 }"
      :pagination="tablePagination()"
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.key === 'name'">
          <div class="t1">{{ record.task_name || record.dag_id }}</div>
          <div class="t2">{{ record.subtitle || record.job_name || record.dag_id }}</div>
        </template>
        <template v-else-if="column.key === 'part'">{{ record.partition_key || '—' }}</template>
        <template v-else-if="column.key === 'kind'">{{ RUN_KIND_LABEL[record.run_kind as keyof typeof RUN_KIND_LABEL] || record.run_kind }}</template>
        <template v-else-if="column.key === 'st'"><StatusTag :value="record.state" /></template>
        <template v-else-if="column.dataIndex === 'started_at'">{{ formatUtc(record.started_at) }}</template>
        <template v-else-if="column.dataIndex === 'ended_at'">{{ formatUtc(record.ended_at) }}</template>
        <template v-else-if="column.key === 'ops'">
          <a-space>
            <a @click="router.push(`/runs/${encodeURIComponent(record.dag_id)}/${encodeURIComponent(record.run_id)}`)">详情</a>
            <a v-if="record.ops_url" :href="record.ops_url" target="_blank" rel="noreferrer">打开 Airflow</a>
          </a-space>
        </template>
      </template>
    </a-table>
  </div>
</template>
