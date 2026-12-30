<script setup lang="ts">
import { computed, onMounted, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { getConsoleSummary, getLoadSummary } from '@/api/index'
import type { ConsoleSummary, LoadSummary, LoadSummarySchema } from '@/api/types'
import IngestVolumeCard from '@/components/IngestVolumeCard.vue'
import { useAppStore } from '@/stores/app'
import { handleApiError } from '@/utils/error'
import { tablePagination } from '@/utils/pagination'
import { INGEST_TYPE_LABEL } from '@/utils/jobs'
import { previousHourParts } from '@/utils/time'

const router = useRouter()
const route = useRoute()
const app = useAppStore()

const loading = ref(false)
const summary = ref<ConsoleSummary | null>(null)
const summaryFailed = ref(false)
const daily = ref<LoadSummary['daily']>()
const cdcRows = ref<LoadSummarySchema[]>([])
const cdcFailed = ref(false)
const activeTab = ref(route.query.tab === 'cdc' ? 'cdc' : 'volume')

const jobCounts = computed(() => summary.value?.job_counts || { cdc: 0, jdbc: 0, api: 0 })
const jobTotal = computed(() => summary.value?.job_total ?? 0)
const landing = computed(() => summary.value?.landing || { ready: 0, empty: 0, missing: 0, invalid: 0, waiting: 0 })
const odsLoad = computed(() => summary.value?.ods_load || { success: 0, failed: 0, running: 0, not_run: 0 })
const dagSummary = computed(() => summary.value?.dag_summary || { success: 0, failed: 0, running: 0, not_run: 0 })
const failRows = computed(() =>
  (summary.value?.failures || []).map((f, i) => ({
    key: `${f.kind || 'fail'}.${f.object || f.job_id || f.connector || i}`,
    object: f.object || f.job_id || f.connector || '—',
    reason: f.reason || '—',
    href: f.job_id
      ? `/jobs/${encodeURIComponent(f.job_id)}`
      : f.connector
        ? `/connectors/${encodeURIComponent(f.connector)}`
        : undefined,
  })),
)

function bucketText(row: LoadSummarySchema, prefix: 'binlog' | 'warehouse') {
  const ok = prefix === 'binlog' ? (row.binlog_ok ?? row.ods_ok ?? 0) : (row.warehouse_ok ?? row.dwd_ok ?? 0)
  const failed = prefix === 'binlog' ? (row.binlog_failed ?? row.ods_failed ?? 0) : (row.warehouse_failed ?? row.dwd_failed ?? 0)
  const skipped = prefix === 'binlog' ? (row.binlog_skipped ?? row.ods_skipped ?? 0) : (row.warehouse_skipped ?? row.dwd_skipped ?? 0)
  const total = prefix === 'binlog' ? (row.binlog_total ?? row.ods_total ?? 0) : (row.warehouse_total ?? row.dwd_total ?? 0)
  const enabled = prefix === 'binlog' ? row.enabled_tables : (row.warehouse_enabled ?? row.dwd_enabled ?? 0)
  return { ok, failed, skipped, total, enabled }
}

async function load() {
  loading.value = true
  summaryFailed.value = false
  cdcFailed.value = false
  try {
    summary.value = await getConsoleSummary()
  } catch (e) {
    summaryFailed.value = true
    summary.value = null
    handleApiError(e, '加载控制台汇总失败')
  }
  try {
    const sum = await getLoadSummary()
    daily.value = sum.daily
    cdcRows.value = sum.by_schema ?? []
  } catch (e) {
    cdcFailed.value = true
    daily.value = undefined
    cdcRows.value = []
    handleApiError(e, '加载上一小时 CDC 任务状态失败')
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

watch(activeTab, (tab) => {
  router.replace({ query: { ...route.query, tab } })
})

function previousHourQuery(): Record<string, string> {
  const p = previousHourParts(app.timezone || 'UTC')
  const ymd = `${p.year}-${p.month}-${p.day}`
  return { fromDate: ymd, fromHour: p.hour, toDate: ymd, toHour: p.hour }
}

function goRuns(extra: Record<string, string> = {}) {
  router.push({ path: '/runs', query: { ...previousHourQuery(), ...extra } })
}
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

    <div class="stat-row stat-row-2">
      <div class="stat-card" style="cursor: pointer" @click="router.push('/jobs')">
        <div class="stat-l">接入任务</div>
        <div class="stat-v">{{ summaryFailed ? '加载失败' : jobTotal }}</div>
        <div class="t2" style="margin-top: 8px" @click.stop>
          <div style="cursor: pointer" @click="router.push({ path: '/jobs', query: { ingest_type: 'cdc' } })">
            {{ INGEST_TYPE_LABEL.cdc }} {{ jobCounts.cdc ?? 0 }}
          </div>
          <div style="cursor: pointer" @click="router.push({ path: '/jobs', query: { ingest_type: 'jdbc' } })">
            {{ INGEST_TYPE_LABEL.jdbc }} {{ jobCounts.jdbc ?? 0 }}
          </div>
          <div style="cursor: pointer" @click="router.push({ path: '/jobs', query: { ingest_type: 'api' } })">
            {{ INGEST_TYPE_LABEL.api }} {{ jobCounts.api ?? 0 }}
          </div>
        </div>
      </div>
      <div class="stat-card">
        <div style="display: flex; justify-content: space-between; gap: 8px">
          <div class="stat-l">上一周期统计</div>
          <div class="t2" style="white-space: nowrap">{{ summary?.previous_window || '—' }}</div>
        </div>
        <div class="stat-grid" style="margin-top: 8px">
          <div style="cursor: pointer" @click="router.push('/readiness')">
            <div class="t2">落地就绪</div>
            <div>就绪 {{ landing.ready }} · 空分区 {{ landing.empty }} · 缺失 {{ landing.missing }}<span v-if="landing.invalid"> · 异常 {{ landing.invalid }}</span> · 等待中 {{ landing.waiting }}</div>
          </div>
          <div style="cursor: pointer" @click="goRuns()">
            <div class="t2">ODS 加载</div>
            <div>
              <span @click.stop="goRuns({ state: 'success' })">成功 {{ odsLoad.success }}</span>
              ·
              <span @click.stop="goRuns({ state: 'failed' })">失败 {{ odsLoad.failed }}</span>
              ·
              <span @click.stop="goRuns({ state: 'running' })">运行中 {{ odsLoad.running }}</span>
              · 未运行 {{ odsLoad.not_run }}
            </div>
          </div>
          <div style="cursor: pointer" @click="goRuns()">
            <div class="t2">DAG 汇总</div>
            <div>
              <span @click.stop="goRuns({ state: 'success' })">成功 {{ dagSummary.success }}</span>
              ·
              <span @click.stop="goRuns({ state: 'failed' })">失败 {{ dagSummary.failed }}</span>
              ·
              <span @click.stop="goRuns({ state: 'running' })">运行中 {{ dagSummary.running }}</span>
              · 未运行 {{ dagSummary.not_run }}
            </div>
          </div>
        </div>
      </div>
    </div>

    <a-card title="失败与告警" size="small" style="margin-bottom: 12px">
      <p v-if="summaryFailed" class="st-warn">加载失败</p>
      <a-table
        v-else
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

    <a-tabs v-model:active-key="activeTab" size="small">
      <a-tab-pane key="volume" tab="接入数据量">
        <IngestVolumeCard show-ingest-type />
      </a-tab-pane>
      <a-tab-pane key="cdc" tab="CDC 任务状态">
        <p v-if="daily">自然日 {{ daily.biz_date }} · DI / DF　成功 {{ daily.warehouse.ok }} / 应加载 {{ daily.warehouse.enabled }}　失败 {{ daily.warehouse.failed }}　跳过 {{ daily.warehouse.skipped }}</p>
        <h3>上一小时 · Binlog 与小时数仓</h3>
        <p v-if="cdcFailed" class="st-warn">加载失败</p>
        <a-table
          v-else
          :data-source="cdcRows"
          :row-key="(r: LoadSummarySchema) => `${r.instance}.${r.schema}`"
          size="small"
          :pagination="tablePagination()"
          :columns="[
            { title: '实例.库', key: 'name' },
            { title: 'ODS（Binlog）', key: 'binlog' },
            { title: 'ODS（数仓）', key: 'ods' },
          ]"
        >
          <template #bodyCell="{ column, record }">
            <template v-if="column.key === 'name'"><span class="mono">{{ record.instance }}.{{ record.schema }}</span></template>
            <template v-else-if="column.key === 'binlog'">
              <span>{{ bucketText(record as LoadSummarySchema, 'binlog').ok }} · </span>
              <span class="st-warn">{{ bucketText(record as LoadSummarySchema, 'binlog').failed }}</span>
              <span> · </span>
              <span class="st-info">{{ bucketText(record as LoadSummarySchema, 'binlog').skipped }}</span>
              <span> · {{ bucketText(record as LoadSummarySchema, 'binlog').total }} · {{ bucketText(record as LoadSummarySchema, 'binlog').enabled }}</span>
            </template>
            <template v-else-if="column.key === 'ods'">
              <span>{{ bucketText(record as LoadSummarySchema, 'warehouse').ok }} · </span>
              <span class="st-warn">{{ bucketText(record as LoadSummarySchema, 'warehouse').failed }}</span>
              <span> · </span>
              <span class="st-info">{{ bucketText(record as LoadSummarySchema, 'warehouse').skipped }}</span>
              <span> · {{ bucketText(record as LoadSummarySchema, 'warehouse').total }} · {{ bucketText(record as LoadSummarySchema, 'warehouse').enabled }}</span>
            </template>
          </template>
          <template #emptyText><span class="st-muted">无数据</span></template>
        </a-table>
      </a-tab-pane>
    </a-tabs>
  </div>
</template>
