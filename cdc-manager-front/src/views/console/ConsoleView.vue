<script setup lang="ts">
import { ref, computed, onMounted } from 'vue'
import { useRouter } from 'vue-router'
import { getInstances, getConnectors, getReadiness, getLoadSummary, getTasks, getDwdStats } from '@/api/index'
import type { Connector, Instance, LoadSummary, ReadinessItem, Task } from '@/api/types'
import LayerOverviewCards from '@/components/LayerOverviewCards.vue'
import IngestVolumeCard from '@/components/IngestVolumeCard.vue'
import { useAppStore } from '@/stores/app'
import { previousHourKey, previousHourLandingAlertDue } from '@/utils/time'
import { connectorRun, connectorRunState, isReadinessExempt, summarizeReadiness } from '@/utils/status'
import { handleApiError } from '@/utils/error'
import { tablePagination } from '@/utils/pagination'

const router = useRouter()
const app = useAppStore()
const instances = ref<Instance[]>([])
const conns = ref<Connector[]>([])
const unready = ref<ReadinessItem[]>([])
const loading = ref(false)
const landSummary = ref({ ok: 0, total: 0, exempt: 0 })
const landFailed = ref(false)
const loadSummary = ref<LoadSummary | null>(null)
const taskRows = ref<(Task & { dwdN: number })[]>([])

const watchConns = computed(() =>
  conns.value.filter((c) => {
    const s = connectorRunState(c)
    if (c.role === 'source_init' && s === 'STOPPED') return false
    return s === 'FAILED' || s === 'PAUSED' || s === 'STOPPED'
  }),
)

function connLabel(c: Connector) {
  if (c.role === 'schema_sink') return { t1: 'Schema Sink', t2: '全局 · 不阻断闸门' }
  return { t1: `${c.instance_name}.${c.schema_name || ''}`, t2: c.role }
}

function goTask(row: Task) {
  router.push(`/tasks/${row.instance}.${row.schema}`)
}

async function load() {
  loading.value = true
  try {
    const hour = previousHourKey(app.timezone)
    const [inst, connList] = await Promise.all([getInstances(), getConnectors()])
    instances.value = inst
    conns.value = connList
    app.connectors = connList
    const extras = await Promise.allSettled([
      getReadiness({ biz_hour_key: hour }),
      getLoadSummary({ biz_hour_key: hour }),
      getTasks({}, app.timezone),
      getDwdStats(),
    ])
    const readyR = extras[0]
    if (readyR.status === 'fulfilled') {
      const items = readyR.value.items ?? []
      landFailed.value = false
      const summary = summarizeReadiness(items)
      landSummary.value = { ok: summary.landed, total: summary.responsible, exempt: summary.exempt }
      unready.value = previousHourLandingAlertDue(app.timezone)
        ? items.filter((r) => !isReadinessExempt(r) && !r.landing_ready)
        : []
    } else {
      landFailed.value = true
      landSummary.value = { ok: 0, total: 0, exempt: 0 }
      unready.value = []
      handleApiError(readyR.reason, '加载落地快照失败')
    }
    loadSummary.value = extras[1].status === 'fulfilled' ? extras[1].value : null
    if (extras[1].status === 'rejected') handleApiError(extras[1].reason, '加载落地总览失败')
    const dwdMap = new Map<string, number>()
    if (extras[3].status === 'fulfilled') {
      for (const item of extras[3].value.items ?? []) {
        dwdMap.set(`${item.instance}.${item.schema}`, item.enabled)
      }
    } else {
      handleApiError(extras[3].reason, '加载 ODS（数仓）统计失败')
    }
    if (extras[2].status === 'fulfilled') {
      taskRows.value = extras[2].value.map((t) => ({
        ...t,
        dwdN: dwdMap.get(`${t.instance}.${t.schema}`) ?? 0,
      }))
    } else {
      taskRows.value = []
      handleApiError(extras[2].reason, '加载接入任务失败')
    }
  } catch (e) {
    handleApiError(e, '加载控制台失败')
  } finally {
    loading.value = false
  }
}
onMounted(async () => {
  try {
    await app.loadHealth()
  } catch {
    /* ignore */
  }
  load()
})

const failRows = computed(() => [
  ...watchConns.value.map((c) => ({ key: c.name, kind: 'conn' as const, conn: c, ready: null as ReadinessItem | null })),
  ...unready.value.map((r) => ({
    key: `${r.src_instance}.${r.src_schema}.${r.src_table}`,
    kind: 'ready' as const,
    conn: null as Connector | null,
    ready: r,
  })),
])

const layerRows = computed(() =>
  (loadSummary.value?.by_schema ?? []).map((r) => ({
    key: `${r.instance}.${r.schema}`,
    ods: { ok: r.ods_ok, failed: r.ods_failed ?? 0, skipped: r.ods_skipped ?? 0, total: r.ods_total ?? 0, enabled: r.enabled_tables },
    dwd: { ok: r.dwd_ok ?? 0, failed: r.dwd_failed ?? 0, skipped: r.dwd_skipped ?? 0, total: r.dwd_total ?? 0, enabled: r.dwd_enabled ?? 0 },
  })),
)
</script>

<template>
  <div>
    <div class="crumb">数据集成 / CDC / 控制台</div>
    <div class="page-h">
      <h1>控制台</h1>
      <div style="flex: 1" />
      <a-button v-resource="'button.console.refresh'" :loading="loading" @click="load">刷新</a-button>
      <a-button v-resource="'button.onboard.create'" type="primary" @click="router.push({ path: '/tasks', query: { create: '1' } })">新建接入</a-button>
    </div>

    <div class="stat-row">
      <div class="stat-card">
        <div class="stat-v">{{ instances.length }}</div>
        <div class="stat-l">实例</div>
      </div>
      <div class="stat-card">
        <div class="stat-v" :class="landFailed ? 'st-warn' : landSummary.ok && landSummary.ok === landSummary.total ? 'st-ok' : landSummary.total ? 'st-info' : 'st-muted'">
          {{ landFailed ? '加载失败' : landSummary.total ? `有数据 ${landSummary.ok}/${landSummary.total}` : landSummary.exempt ? '无责任' : '无数据' }}
        </div>
        <div class="stat-l">对象存储上一小时落地（仅责任表）</div>
        <div v-if="landSummary.exempt" class="t2">无责任 {{ landSummary.exempt }} 张表 · 已排除</div>
      </div>
      <LayerOverviewCards
        :ods="loadSummary?.layers.ods"
        :dwd="loadSummary?.layers.dwd"
      />
    </div>

    <div class="two">
      <a-card title="失败与告警" size="small">
        <a-table
          :data-source="failRows"
          row-key="key"
          size="small"
          :pagination="tablePagination()"
          :columns="[
            { title: '对象', key: 'obj', width: 180 },
            { title: '原因', key: 'reason' },
            { title: '', key: 'ops', width: 60 },
          ]"
        >
          <template #bodyCell="{ column, record }">
            <template v-if="column.key === 'obj'">
              <template v-if="record.kind === 'conn' && record.conn">
                <div class="t1">{{ connLabel(record.conn).t1 }}</div>
                <div class="t2">{{ connLabel(record.conn).t2 }}</div>
              </template>
              <template v-else-if="record.ready">
                <div class="t1">{{ record.key }}</div>
              </template>
            </template>
            <template v-else-if="column.key === 'reason'">
              <span
                :class="
                  record.kind === 'conn' && record.conn ? connectorRun(record.conn)[1] : 'st-warn'
                "
              >
                {{
                  record.kind === 'conn' && record.conn
                    ? connectorRunState(record.conn) === 'FAILED' && record.conn.status?.error_trace
                      ? record.conn.status.error_trace
                      : connectorRun(record.conn)[0]
                    : record.ready?.notes || '未就绪'
                }}
              </span>
            </template>
            <template v-else-if="column.key === 'ops'">
              <a
                v-if="record.kind === 'conn' && record.conn"
                v-resource="'button.console.connector_detail'"
                @click="router.push(`/connectors/${encodeURIComponent(record.conn.name)}`)"
                >详情</a
              >
              <a v-else v-resource="'button.readiness.detail'" @click="router.push('/readiness')">详情</a>
            </template>
          </template>
          <template #emptyText><span class="st-ok">全部运行中</span></template>
        </a-table>
      </a-card>

      <a-card title="接入任务" size="small">
        <a-table
          :data-source="taskRows"
          :row-key="(r: Task) => `${r.instance}.${r.schema}`"
          size="small"
          :pagination="tablePagination()"
          :columns="[
            { title: '实例', dataIndex: 'instance', width: 90 },
            { title: '库', dataIndex: 'schema', width: 110 },
            { title: '接入表', dataIndex: 'n', width: 70 },
            { title: 'ODS（数仓）', dataIndex: 'dwdN', width: 90 },
            { title: '', key: 'ops', width: 50 },
          ]"
        >
          <template #bodyCell="{ column, record }">
            <template v-if="column.dataIndex === 'schema'">
              <div class="t1">{{ record.schema }}</div>
              <div v-if="!record.enabled" class="t2">已停用</div>
            </template>
            <template v-else-if="column.key === 'ops'">
              <a v-resource="'button.console.task_detail'" @click="goTask(record as Task)">详情</a>
            </template>
          </template>
          <template #emptyText><span class="st-muted">暂无接入任务</span></template>
        </a-table>
      </a-card>
    </div>

    <IngestVolumeCard style="margin-top: 12px" />

    <a-card title="上一小时 ODS（Binlog） / ODS（数仓）" size="small" style="margin-top: 12px">
      <a-table
        :data-source="layerRows"
        row-key="key"
        size="small"
        :pagination="tablePagination()"
        :columns="[
          { title: '实例.库', key: 'k', width: 140 },
          { title: 'ODS（Binlog）', key: 'ods', width: 170 },
          { title: 'ODS（数仓）', key: 'dwd', width: 170 },
        ]"
      >
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'k'"><span class="t1">{{ record.key }}</span></template>
          <template v-else>
            <div class="mcell">
              ok <b>{{ record[column.key as string].ok }}</b> · failed
              <b :class="record[column.key as string].failed ? 'st-warn' : ''">{{ record[column.key as string].failed }}</b> · skipped
              <b :class="record[column.key as string].skipped ? 'st-info' : ''">{{ record[column.key as string].skipped }}</b> · total
              <b>{{ record[column.key as string].total }}</b> · enabled <b>{{ record[column.key as string].enabled }}</b>
            </div>
          </template>
        </template>
        <template #emptyText><span class="st-muted">无数据</span></template>
      </a-table>
    </a-card>
  </div>
</template>

<style scoped>
.mcell {
  font-size: 12px;
  color: var(--muted);
  line-height: 1.7;
}
.mcell b {
  font-weight: 650;
  color: var(--text);
}
</style>
