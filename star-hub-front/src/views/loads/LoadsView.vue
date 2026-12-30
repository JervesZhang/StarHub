<script setup lang="ts">
import { computed, onMounted, reactive, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { message } from 'ant-design-vue'
import { getJobs, getLoadRecords } from '@/api/index'
import type { Job, LoadRecord } from '@/api/types'
import PartitionRangeFilters from '@/components/PartitionRangeFilters.vue'
import { useAppStore } from '@/stores/app'
import { defaultHourRange, formatUtc, hourKeysFromRange, loadRangeError } from '@/utils/time'
import { loadLayerLabel, loadStatusCls } from '@/utils/status'
import { handleApiError, withCatalogLoad } from '@/utils/error'
import { filterSelectOption, toSelectOptions } from '@/utils/select'
import { TABLE_PAGE_SIZE, tablePagination } from '@/utils/pagination'
import { INGEST_TYPE_LABEL } from '@/utils/jobs'

const route = useRoute()
const router = useRouter()
const app = useAppStore()
const filter = reactive({
  ...defaultHourRange('Asia/Shanghai'),
  ingest_type: undefined as string | undefined,
  job_id: undefined as string | undefined,
  inst: undefined as string | undefined,
  schema: undefined as string | undefined,
  table: undefined as string | undefined,
  layer: '' as string,
  status: '' as string,
  fromMonth: '',
  toMonth: '',
})
const rows = ref<LoadRecord[]>([])
const jobs = ref<Job[]>([])
const total = ref(0)
const loading = ref(false)
const page = ref(1)
const pageSize = ref(TABLE_PAGE_SIZE)
let loadGen = 0

const schemas = computed(() => app.schemasOf(filter.inst))
const tables = computed(() => app.tablesOf(filter.inst, filter.schema))
const schemaOptions = computed(() => toSelectOptions(schemas.value))
const tableOptions = computed(() => toSelectOptions(tables.value))
const instanceOptions = computed(() => app.instances.map((i) => ({ value: i.name, label: i.name })))
const jobOptions = computed(() =>
  jobs.value
    .filter((j) => !filter.ingest_type || j.ingest_type === filter.ingest_type)
    .map((j) => ({ value: j.job_id, label: j.job_name })),
)
const hourKeys = computed(() => hourKeysFromRange(filter))
const showCdcFilters = computed(() => filter.ingest_type === 'cdc')
const showJobFilter = computed(() => filter.ingest_type !== 'cdc')
const rangeFrequency = computed(() => {
  if (filter.ingest_type === 'cdc') return 'hourly'
  const selected = jobs.value.find((j) => j.job_id === filter.job_id)
  if (selected?.schedule?.frequency) return selected.schedule.frequency
  const pool = jobs.value.filter((j) => !filter.ingest_type || j.ingest_type === filter.ingest_type)
  const freqs = new Set(pool.map((j) => j.schedule?.frequency || 'hourly'))
  if (freqs.size === 1) return [...freqs][0] || 'hourly'
  return 'hourly'
})

watch(
  () => filter.ingest_type,
  () => {
    filter.job_id = undefined
    filter.inst = undefined
    filter.schema = undefined
    filter.table = undefined
  },
)

function objectMain(row: LoadRecord) {
  if (row.ingest_type === 'cdc') return row.src_table || row.object || '—'
  return row.job_name || row.object || '—'
}

function objectSub(row: LoadRecord) {
  if (row.ingest_type === 'cdc') {
    const inst = row.src_instance || ''
    const schema = row.src_schema || ''
    return inst && schema ? `${inst}.${schema}` : ''
  }
  return INGEST_TYPE_LABEL[(row.ingest_type || '') as keyof typeof INGEST_TYPE_LABEL] || row.ingest_type || ''
}

async function load() {
  const freq = rangeFrequency.value
  const hasRange = freq === 'monthly' ? !!(filter.fromMonth && filter.toMonth) : !!(filter.fromDate && filter.toDate)
  if (hasRange) {
    const range = freq === 'monthly'
      ? { fromDate: `${filter.fromMonth}-01`, fromHour: '00', toDate: `${filter.toMonth}-01`, toHour: '00' }
      : filter
    const err = loadRangeError(range, freq)
    if (err) {
      message.warning(err)
      return
    }
  }
  const gen = ++loadGen
  loading.value = true
  try {
    await fetchPage(gen)
  } catch (e) {
    if (gen !== loadGen) return
    handleApiError(e, '查询加载记录失败')
  } finally {
    if (gen === loadGen) loading.value = false
  }
}

function partitionKeys() {
  if (!filter.fromDate && !filter.toDate && !filter.fromMonth && !filter.toMonth) {
    return { from_partition: undefined, to_partition: undefined }
  }
  const freq = rangeFrequency.value
  if (freq === 'monthly') {
    return {
      from_partition: (filter.fromMonth || '').replace('-', '') || undefined,
      to_partition: (filter.toMonth || '').replace('-', '') || undefined,
    }
  }
  if (freq === 'daily' || freq === 'weekly') {
    return {
      from_partition: filter.fromDate ? filter.fromDate.replace(/-/g, '') : undefined,
      to_partition: filter.toDate ? filter.toDate.replace(/-/g, '') : undefined,
    }
  }
  return { from_partition: hourKeys.value.from_hour, to_partition: hourKeys.value.to_hour }
}

async function fetchPage(gen: number) {
  const keys = partitionKeys()
  const res = await getLoadRecords({
    ingest_type: filter.ingest_type,
    job_id: showJobFilter.value ? filter.job_id : undefined,
    instance: showCdcFilters.value ? filter.inst : undefined,
    schema: showCdcFilters.value ? filter.schema : undefined,
    table: showCdcFilters.value ? filter.table : undefined,
    layer: filter.layer || undefined,
    status: filter.status || undefined,
    from_partition: keys.from_partition,
    to_partition: keys.to_partition,
    limit: pageSize.value,
    offset: (page.value - 1) * pageSize.value,
  })
  if (gen !== loadGen) return
  const maxPage = Math.max(1, Math.ceil((res.total || 0) / pageSize.value) || 1)
  if (page.value > maxPage) {
    page.value = maxPage
    return fetchPage(gen)
  }
  rows.value = res.items
  total.value = res.total
}

function reset() {
  Object.assign(filter, defaultHourRange(app.timezone), {
    ingest_type: undefined,
    job_id: undefined,
    inst: undefined,
    schema: undefined,
    table: undefined,
    layer: '',
    status: '',
  })
  page.value = 1
  load()
}

onMounted(async () => {
  try {
    await app.loadHealth()
  } catch {
    /* ignore */
  }
  await withCatalogLoad(() => app.loadCatalog())
  jobs.value = await getJobs().catch(() => [])
  Object.assign(filter, defaultHourRange(app.timezone), {
    ingest_type: filter.ingest_type,
    job_id: filter.job_id,
    inst: filter.inst,
    schema: filter.schema,
    table: filter.table,
    layer: filter.layer,
    status: filter.status,
  })
  if (route.query.ingest_type) filter.ingest_type = String(route.query.ingest_type)
  if (route.query.job_id) filter.job_id = String(route.query.job_id)
  if (route.query.inst) filter.inst = String(route.query.inst)
  if (route.query.schema) filter.schema = String(route.query.schema)
  if (route.query.table) filter.table = String(route.query.table)
  load()
})

const columns = [
  { title: '对象', key: 'obj', width: 200 },
  { title: '接入类型', key: 'type', width: 110 },
  { title: '层', dataIndex: 'layer', width: 90 },
  { title: '分区', dataIndex: 'partition_key', width: 120 },
  { title: '状态', dataIndex: 'status', width: 80 },
  { title: '行数', dataIndex: 'rows_hint', width: 80 },
  { title: 'Delta 提交', dataIndex: 'commit_id', width: 140, ellipsis: true },
  { title: '入账时间', dataIndex: 'loaded_at', width: 180 },
  { title: '操作', key: 'ops', width: 90 },
]
</script>

<template>
  <div>
    <div class="crumb">数据集成 / 运行 / 加载记录</div>
    <div class="page-h"><h1>加载记录</h1></div>
    <p class="st-muted">此处展示 Manager 已入账的结果。Landing 的 done 仅表示落地完成。缺少记录时，请核对最终加载任务的发布和回写日志。</p>
    <div class="filters">
      <PartitionRangeFilters
        :frequency="rangeFrequency"
        v-model:from-date="filter.fromDate"
        v-model:from-hour="filter.fromHour"
        v-model:to-date="filter.toDate"
        v-model:to-hour="filter.toHour"
        v-model:from-month="filter.fromMonth"
        v-model:to-month="filter.toMonth"
        :tz-label="app.timezone"
      />
      <div class="f">
        <span>接入类型</span>
        <a-select v-model:value="filter.ingest_type" allow-clear placeholder="全部" style="width: 140px">
          <a-select-option value="cdc">CDC同步</a-select-option>
          <a-select-option value="jdbc">湖仓同步</a-select-option>
          <a-select-option value="api">二三方采集</a-select-option>
        </a-select>
      </div>
      <template v-if="showCdcFilters">
        <div class="f">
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
      </template>
      <div v-else class="f">
        <span>任务</span>
        <a-select
          v-model:value="filter.job_id"
          allow-clear
          show-search
          :filter-option="filterSelectOption"
          :options="jobOptions"
          style="width: 200px"
        />
      </div>
      <div class="f">
        <span>层</span>
        <a-select v-model:value="filter.layer" style="width: 120px">
          <a-select-option value="">全部</a-select-option>
          <a-select-option value="binlog">Binlog</a-select-option>
          <a-select-option value="ods">ODS</a-select-option>
        </a-select>
      </div>
      <div class="f">
        <span>状态</span>
        <a-select v-model:value="filter.status" style="width: 110px">
          <a-select-option value="">全部</a-select-option>
          <a-select-option value="ok">ok</a-select-option>
          <a-select-option value="failed">failed</a-select-option>
          <a-select-option value="skipped">skipped</a-select-option>
        </a-select>
      </div>
      <a-button @click="reset">重置</a-button>
      <a-button v-resource="'button.load.query'" type="primary" @click="page = 1; load()">查询</a-button>
    </div>

    <a-table
      :columns="columns"
      :data-source="rows"
      :loading="loading"
      :row-key="(r: LoadRecord, i?: number) => `${r.job_id || ''}.${r.layer}.${r.partition_key}.${i ?? 0}`"
      size="small"
      :pagination="
        tablePagination({
          current: page,
          pageSize,
          total,
          onChange: (p: number, ps: number) => {
            page = p
            pageSize = ps
            load()
          },
        })
      "
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.key === 'obj'">
          <div class="t1">{{ objectMain(record as LoadRecord) }}</div>
          <div class="t2">{{ objectSub(record as LoadRecord) }}</div>
        </template>
        <template v-else-if="column.key === 'type'">{{ INGEST_TYPE_LABEL[(record.ingest_type || '') as keyof typeof INGEST_TYPE_LABEL] || record.ingest_type || '—' }}</template>
        <template v-else-if="column.dataIndex === 'layer'">{{ loadLayerLabel(record.layer) }} {{ record.warehouse_mode?.toUpperCase() }}</template>
        <template v-else-if="column.dataIndex === 'partition_key'"><span class="mono">{{ record.partition_key }}</span></template>
        <template v-else-if="column.dataIndex === 'status'">
          <span :class="loadStatusCls(record.status)">{{ record.status }}</span>
        </template>
        <template v-else-if="column.dataIndex === 'rows_hint'">{{ record.status === 'ok' ? (record.rows_hint ?? '—') : '—' }}</template>
        <template v-else-if="column.dataIndex === 'commit_id'">
          <a-tooltip v-if="record.execution_id">
            <template #title>
              <div>执行 ID {{ record.execution_id }}</div>
              <div>Databricks Run {{ record.remote_run_id }}</div>
              <div v-if="record.receipt_sha256">回执 SHA-256 {{ record.receipt_sha256 }}</div>
            </template>
            <span class="mono">{{ record.commit_id ?? '未提交确认' }}</span>
          </a-tooltip>
          <span v-else>—</span>
        </template>
        <template v-else-if="column.dataIndex === 'loaded_at'">{{ formatUtc(record.loaded_at) }}</template>
        <template v-else-if="column.key === 'ops'">
          <a
            v-if="record.dag_id && record.run_id"
            @click="router.push(`/runs/${encodeURIComponent(record.dag_id)}/${encodeURIComponent(record.run_id)}`)"
          >调度运行</a>
          <span v-else>—</span>
        </template>
      </template>
      <template #emptyText><span class="st-muted">无加载记录</span></template>
    </a-table>
  </div>
</template>
