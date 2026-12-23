<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { useRouter } from 'vue-router'
import { getAlerts, getConnectors, getConsoleSummary, getInventory, getJobs, getRuns } from '@/api/index'
import type { Connector, ConsoleSummary, DagRun, Job } from '@/api/types'
import JobTypeTag from '@/components/JobTypeTag.vue'
import DoneStatusTag from '@/components/DoneStatusTag.vue'
import StatusTag from '@/components/StatusTag.vue'
import { useAppStore } from '@/stores/app'
import { connectorRun, connectorRunState } from '@/utils/status'
import { handleApiError } from '@/utils/error'
import { tablePagination } from '@/utils/pagination'
import { DONE_ALERT_GRACE_MINUTES } from '@/utils/jobs'

const router = useRouter()
const app = useAppStore()

const loading = ref(false)
const summary = ref<ConsoleSummary | null>(null)
const summaryFailed = ref(false)
const conns = ref<Connector[]>([])
const connFailed = ref(false)
const jobs = ref<Job[]>([])
const jobsFailed = ref(false)
const failedRuns = ref<DagRun[]>([])
const runsFailed = ref(false)
const inventoryFailed = ref(false)
const alertsFailed = ref(false)
const alertCount = ref(0)

const watchConns = computed(() =>
  conns.value.filter((c) => {
    const s = connectorRunState(c)
    if (c.role === 'source_init' && s === 'STOPPED') return false
    return s === 'FAILED' || s === 'PAUSED' || s === 'STOPPED'
  }),
)

const jobCounts = computed(() => {
  const counts = summary.value?.job_counts
  if (counts) return counts
  const next = { cdc: 0, s3: 0, jdbc: 0, api: 0 }
  for (const job of jobs.value) {
    if (job.ingest_type in next) next[job.ingest_type] += 1
  }
  return next
})

const jobTotal = computed(() => summary.value?.job_total ?? jobs.value.length)

function connLabel(c: Connector) {
  if (c.role === 'schema_sink') return { t1: 'Schema Sink', t2: '全局 · 不阻断闸门' }
  return { t1: `${c.instance_name}.${c.schema_name || ''}`, t2: c.role }
}

function doneAlertDue(): boolean {
  const now = new Date()
  return now.getUTCMinutes() >= DONE_ALERT_GRACE_MINUTES
}

const failRows = computed(() => {
  const rows: Array<{ key: string; object: string; reason: string; kind: string; href?: string }> = []
  if (!connFailed.value) {
    for (const c of watchConns.value) {
      rows.push({
        key: `conn.${c.name}`,
        object: connLabel(c).t1,
        reason: connectorRunState(c) === 'FAILED' && c.status?.error_trace ? c.status.error_trace : connectorRun(c)[0],
        kind: 'conn',
        href: `/connectors/${encodeURIComponent(c.name)}`,
      })
    }
  }
  if (summary.value?.failures?.length) {
    for (const f of summary.value.failures) {
      rows.push({
        key: `sum.${f.object || f.job_id || f.connector || rows.length}`,
        object: f.object || f.job_id || f.connector || '—',
        reason: f.reason || '—',
        kind: f.kind || 'summary',
        href: f.job_id ? `/jobs/${encodeURIComponent(f.job_id)}` : undefined,
      })
    }
  } else if (doneAlertDue()) {
    for (const job of jobs.value) {
      if (job.last_done_status === 'missing' || job.last_done_status === 'invalid') {
        rows.push({
          key: `done.${job.job_id}`,
          object: job.job_name,
          reason: job.last_done_status === 'missing' ? '上一分区 done 缺失' : '上一分区 done 异常',
          kind: 'done',
          href: `/jobs/${encodeURIComponent(job.job_id)}`,
        })
      }
    }
  }
  if (!runsFailed.value) {
    for (const run of failedRuns.value) {
      rows.push({
        key: `run.${run.dag_id}.${run.run_id}`,
        object: run.task_name || run.dag_id,
        reason: `DagRun ${run.state}`,
        kind: 'run',
        href: `/runs/${encodeURIComponent(run.dag_id)}/${encodeURIComponent(run.run_id)}`,
      })
    }
  }
  return rows
})

const partitionRows = computed(() => {
  const parts = summary.value?.partitions
  if (Array.isArray(parts) && parts.length) return parts
  return jobs.value.map((job) => ({
    job_id: job.job_id,
    job_name: job.job_name,
    ingest_type: job.ingest_type,
    extract: job.overview?.extract_status,
    done: job.last_done_status,
    schema_done: job.overview?.schema_done,
    ods: job.create_lake === false ? '不入湖' : job.overview?.ods_status,
  }))
})

async function load() {
  loading.value = true
  summaryFailed.value = false
  connFailed.value = false
  jobsFailed.value = false
  runsFailed.value = false
  inventoryFailed.value = false
  alertsFailed.value = false
  const [inv, connList, sum, runList, jobList, alertList] = await Promise.allSettled([
    getInventory(),
    getConnectors(),
    getConsoleSummary(),
    getRuns({ state: 'failed', limit: 50 }),
    getJobs(),
    getAlerts({ limit: 20 }),
  ])
  if (inv.status === 'fulfilled') app.inventory = inv.value
  else {
    inventoryFailed.value = true
    handleApiError(inv.reason, '加载目录失败')
  }
  if (connList.status === 'fulfilled') {
    conns.value = connList.value
    app.connectors = connList.value
  } else {
    connFailed.value = true
    conns.value = []
    handleApiError(connList.reason, '加载 Connector 失败')
  }
  if (sum.status === 'fulfilled') summary.value = sum.value
  else {
    summaryFailed.value = true
    summary.value = null
    handleApiError(sum.reason, '加载控制台汇总失败')
  }
  if (runList.status === 'fulfilled') failedRuns.value = runList.value.items ?? []
  else {
    runsFailed.value = true
    failedRuns.value = []
    handleApiError(runList.reason, '加载失败运行失败')
  }
  if (jobList.status === 'fulfilled') jobs.value = jobList.value
  else {
    jobsFailed.value = true
    jobs.value = []
    handleApiError(jobList.reason, '加载接入任务失败')
  }
  if (alertList.status === 'fulfilled') alertCount.value = alertList.value.items?.length ?? 0
  else {
    alertsFailed.value = true
    alertCount.value = 0
    handleApiError(alertList.reason, '加载告警摘要失败')
  }
  loading.value = false
}

onMounted(async () => {
  try {
    await app.loadHealth()
  } catch {
    /* ignore */
  }
  await load()
})
</script>

<template>
  <div>
    <div class="crumb">数据集成 / 接入 / 控制台</div>
    <div class="page-h">
      <h1>控制台</h1>
      <div style="flex: 1" />
      <a-button v-resource="'button.console.refresh'" :loading="loading" @click="load">刷新</a-button>
      <a-button v-resource="'action.job.create'" type="primary" @click="router.push({ path: '/jobs', query: { create: '1' } })">新建接入</a-button>
    </div>

    <div class="stat-row">
      <div class="stat-card">
        <div class="stat-v">{{ summaryFailed && jobsFailed ? '加载失败' : jobTotal }}</div>
        <div class="stat-l">接入任务数</div>
        <div class="t2">CDC {{ jobCounts.cdc ?? 0 }} · S3 {{ jobCounts.s3 ?? 0 }} · JDBC {{ jobCounts.jdbc ?? 0 }} · API {{ jobCounts.api ?? 0 }}</div>
      </div>
      <div class="stat-card">
        <div class="stat-v">
          {{ summaryFailed ? '加载失败' : `${summary?.done_valid ?? 0} / ${summary?.done_expected ?? 0}` }}
        </div>
        <div class="stat-l">上一分区业务 done（有效 / 应完成）</div>
      </div>
      <div class="stat-card">
        <div class="stat-v">{{ summaryFailed ? '加载失败' : (summary?.ods_success ?? 0) }}</div>
        <div class="stat-l">上一分区 ODS 成功</div>
      </div>
      <div class="stat-card">
        <div class="stat-v" :class="(summary?.failed_dags || failedRuns.length) ? 'st-warn' : 'st-ok'">
          {{ runsFailed && summaryFailed ? '加载失败' : (summary?.failed_dags ?? failedRuns.length) }}
        </div>
        <div class="stat-l">失败 DAG</div>
      </div>
    </div>

    <div class="two">
      <a-card title="失败与告警" size="small">
        <p v-if="connFailed || runsFailed || summaryFailed" class="st-warn">部分卡片加载失败</p>
        <p v-if="alertsFailed" class="st-warn">告警摘要加载失败</p>
        <p v-else-if="alertCount" class="t2">最近告警 {{ alertCount }} 条</p>
        <a-table
          :data-source="failRows"
          row-key="key"
          size="small"
          :pagination="tablePagination()"
          :columns="[
            { title: '对象', dataIndex: 'object', width: 180 },
            { title: '原因', dataIndex: 'reason' },
            { title: '详情', key: 'ops', width: 60 },
          ]"
        >
          <template #bodyCell="{ column, record }">
            <template v-if="column.key === 'ops'">
              <a v-if="record.href" @click="router.push(record.href)">详情</a>
              <span v-else>—</span>
            </template>
          </template>
          <template #emptyText><span class="st-ok">全部正常</span></template>
        </a-table>
      </a-card>

      <a-card title="接入任务" size="small">
        <p v-if="jobsFailed" class="st-warn">加载失败</p>
        <a-table
          v-else
          :data-source="jobs"
          row-key="job_id"
          size="small"
          :pagination="tablePagination()"
          :columns="[
            { title: '任务', key: 'job', width: 180 },
            { title: '类型', key: 'type', width: 70 },
            { title: '上一分区落地', key: 'done', width: 120 },
            { title: 'ODS', key: 'ods', width: 70 },
            { title: '', key: 'ops', width: 50 },
          ]"
        >
          <template #bodyCell="{ column, record }">
            <template v-if="column.key === 'job'">
              <div class="t1">{{ record.job_name }}</div>
            </template>
            <template v-else-if="column.key === 'type'"><JobTypeTag :type="record.ingest_type" /></template>
            <template v-else-if="column.key === 'done'"><DoneStatusTag :status="record.last_done_status" /></template>
            <template v-else-if="column.key === 'ods'">{{ record.create_lake === false ? '—' : (record.ods_count ?? '—') }}</template>
            <template v-else-if="column.key === 'ops'">
              <a @click="router.push(`/jobs/${encodeURIComponent(record.job_id)}`)">详情</a>
            </template>
          </template>
          <template #emptyText><span class="st-muted">暂无接入任务</span></template>
        </a-table>
      </a-card>
    </div>

    <a-card title="上一分区接入汇总" size="small" style="margin-top: 12px">
      <p v-if="inventoryFailed" class="t2">目录加载失败，汇总仍按任务列表展示。</p>
      <a-table
        :data-source="partitionRows"
        :row-key="(r: Record<string, unknown>) => String(r.job_id || r.job_name || '')"
        size="small"
        :pagination="tablePagination()"
        :columns="[
          { title: '任务', key: 'job' },
          { title: '抽取', key: 'extract', width: 100 },
          { title: '业务 done', key: 'done', width: 120 },
          { title: 'Schema done', key: 'schema', width: 120 },
          { title: 'ODS', key: 'ods', width: 100 },
        ]"
      >
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'job'">{{ record.job_name || record.job_id }}</template>
          <template v-else-if="column.key === 'extract'">
            <span v-if="record.ingest_type === 'jdbc'"><StatusTag :value="String(record.extract || '未开始')" /></span>
            <span v-else>—</span>
          </template>
          <template v-else-if="column.key === 'done'"><DoneStatusTag :status="String(record.done || '')" /></template>
          <template v-else-if="column.key === 'schema'">
            <span v-if="record.ingest_type === 'cdc'"><DoneStatusTag :status="String(record.schema_done || '')" /></span>
            <span v-else>—</span>
          </template>
          <template v-else-if="column.key === 'ods'">{{ record.ods || '—' }}</template>
        </template>
        <template #emptyText><span class="st-muted">无数据</span></template>
      </a-table>
    </a-card>
  </div>
</template>
