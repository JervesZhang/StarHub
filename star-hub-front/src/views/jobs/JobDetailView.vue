<script setup lang="ts">
import { computed, onMounted, ref, watch } from 'vue'
import { useRouter } from 'vue-router'
import { message } from 'ant-design-vue'
import {
  disableJob,
  enableJob,
  getAudit,
  getDoneObservations,
  getJob,
  getJobSchema,
  updateJob,
  updateJobOdsTarget,
  updateJobSchedule,
} from '@/api/index'
import type { AuditRow, DoneObservation, Job, JobRegisteredColumn, MonthDayMode } from '@/api/types'
import { handleApiError, confirmText } from '@/utils/error'
import { formatUtc } from '@/utils/time'
import { tablePagination } from '@/utils/pagination'
import JobTypeTag from '@/components/JobTypeTag.vue'
import PathPreview from '@/components/PathPreview.vue'
import DoneStatusTag from '@/components/DoneStatusTag.vue'
import CdcJobDetail from '@/views/jobs/CdcJobDetail.vue'
import ScheduleDagTable from './ScheduleDagTable.vue'
import CreateJobOverlay from '@/views/jobs/create/CreateJobOverlay.vue'
import ScheduleRunAtPicker from '@/components/ScheduleRunAtPicker.vue'
import MonthDayPicker from '@/components/MonthDayPicker.vue'
import JobReleaseStatus from '@/components/JobReleaseStatus.vue'
import { releaseBusy } from '@/utils/release'
import { useAppStore } from '@/stores/app'
import { injectWindowSql, jobRunKinds, windowBounds } from '@/utils/jobs'
import { monthlySchedule } from '@/utils/schedule'

const props = defineProps<{ jobId: string }>()
const router = useRouter()
const app = useAppStore()

const job = ref<Job | null>(null)
const loading = ref(false)
const releaseRefresh = ref(0)
const actionLoading = ref(false)
const loadFailed = ref(false)
const activeTab = ref('overview')
const schemaCols = ref<JobRegisteredColumn[]>([])
const dagTable = ref<InstanceType<typeof ScheduleDagTable>>()
const auditRows = ref<AuditRow[]>([])
const doneRows = ref<DoneObservation[]>([])
const enableOpen = ref(false)
const odsPk = ref('')
const odsLive = ref<number | undefined>()
const scheduleRunAt = ref('')
const scheduleWeekday = ref('1')
const scheduleMonthDay = ref(1)
const scheduleMonthDayMode = ref<MonthDayMode>('day')
const scheduleClock = ref('01:00')
const scheduleRetries = ref<Record<string, { retries: number; retry_delay_sec: number }>>({})

const isCdc = computed(() => job.value?.ingest_type === 'cdc' || (!job.value && props.jobId.includes('.')))
const cdcKey = computed(() => {
  if (job.value?.instance && job.value.schema_name) return `${job.value.instance}.${job.value.schema_name}`
  return props.jobId
})
const canEnable = computed(() => {
  const life = job.value?.lifecycle
  return !!job.value && !job.value.enabled && life !== 'pending_approval' && life !== 'rejected'
})

async function load() {
  loading.value = true
  loadFailed.value = false
  try {
    job.value = await getJob(props.jobId)
    odsPk.value = Array.isArray(job.value.ods_target?.pk_columns)
      ? job.value.ods_target?.pk_columns.join(',')
      : String(job.value.ods_target?.pk_columns || '')
    odsLive.value = job.value.ods_target?.partition_live_number ?? undefined
    scheduleRunAt.value = job.value.schedule?.run_at || ''
    const freq = job.value.schedule?.frequency || 'hourly'
    const raw = scheduleRunAt.value
    if (freq === 'weekly') {
      const [day, clock] = raw.split(/\s+/)
      scheduleWeekday.value = day || '1'
      scheduleClock.value = clock || '01:00'
    } else if (freq === 'monthly') {
      const [day, clock] = raw.split(/\s+/)
      scheduleMonthDay.value = Number(day) || 1
      scheduleMonthDayMode.value = job.value.schedule?.month_day_mode || 'day'
      scheduleClock.value = clock || '01:00'
    } else if (freq === 'daily') {
      scheduleClock.value = raw || '01:00'
    }
    const src = job.value.schedule?.retries_by_kind || {}
    const next: Record<string, { retries: number; retry_delay_sec: number }> = {}
    for (const kind of jobRunKinds(job.value)) {
      next[kind] = src[kind] || { retries: 3, retry_delay_sec: 60 }
    }
    scheduleRetries.value = next
  } catch (e) {
    if (props.jobId.includes('.')) {
      job.value = {
        job_id: props.jobId,
        job_name: props.jobId,
        ingest_type: 'cdc',
        enabled: true,
        instance: props.jobId.split('.')[0],
        schema_name: props.jobId.split('.').slice(1).join('.'),
      }
    } else {
      loadFailed.value = true
      handleApiError(e, '加载接入详情失败')
    }
  } finally {
    loading.value = false
  }
}

onMounted(load)
watch(() => props.jobId, load)

async function loadTab(tab: string) {
  if (!job.value) return
  try {
    if (tab === 'schema') {
      const res = await getJobSchema(job.value.job_id)
      schemaCols.value = res.columns ?? res.items ?? job.value.registered_schema ?? []
    }
    if (tab === 'log') {
      const res = await getAudit({ target: job.value.job_id, limit: 100 })
      auditRows.value = res.items
    }
    if (tab === 'ready') {
      const res = await getDoneObservations({ job_id: job.value.job_id })
      doneRows.value = res.items ?? []
    }
  } catch (e) {
    handleApiError(e, '加载详情失败')
  }
}

watch(activeTab, (tab) => {
  void loadTab(tab)
})

async function confirmDisable() {
  if (!job.value || actionLoading.value || releaseBusy(job.value)) return
  const ok = await confirmText(`停用接入 ${job.value.job_name}`, '停用后暂停对应 DAG。', '停用', job.value.job_name)
  if (!ok) return
  actionLoading.value = true
  try {
    const accepted = await disableJob(job.value.job_id)
    message.success(`停用请求已受理，发布任务 #${accepted.release_task_id}`)
    releaseRefresh.value++
    dagTable.value?.refresh()
    await load()
  } catch (e) {
    handleApiError(e, '停用失败')
  } finally { actionLoading.value = false }
}

const extractInjectedSql = computed(() => {
  const j = job.value
  if (!j?.extract?.sql || j.extract.load_mode !== 'incr') return ''
  const w = windowBounds(j.schedule?.frequency || 'hourly', app.timezone || 'UTC')
  return injectWindowSql(j.extract.sql, w.start, w.end)
})

async function saveSchedule() {
  if (!job.value || actionLoading.value || releaseBusy(job.value)) return
  actionLoading.value = true
  try {
    const freq = job.value.schedule?.frequency || 'hourly'
    let runAt = scheduleRunAt.value
    if (freq === 'weekly') runAt = `${scheduleWeekday.value} ${scheduleClock.value}`
    else if (freq === 'monthly') runAt = monthlySchedule(scheduleMonthDay.value, scheduleClock.value, scheduleMonthDayMode.value).run_at
    else if (freq === 'daily') runAt = scheduleClock.value
    const accepted = await updateJobSchedule(job.value.job_id, {
      run_at: runAt,
      ...(freq === 'monthly' ? { month_day_mode: scheduleMonthDayMode.value } : {}),
      retries_by_kind: scheduleRetries.value,
    })
    message.success(`调度请求已受理，发布任务 #${accepted.release_task_id}`)
    releaseRefresh.value++
    dagTable.value?.refresh()
    await load()
  } catch (e) {
    handleApiError(e, '更新调度失败')
  } finally { actionLoading.value = false }
}

async function saveOds() {
  if (!job.value) return
  try {
    await updateJobOdsTarget(job.value.job_id, {
      pk_columns: odsPk.value,
      partition_live_number: odsLive.value,
    })
    message.success('已更新湖仓表')
    await load()
  } catch (e) {
    handleApiError(e, '更新湖仓表失败')
  }
}

async function confirmEnable() {
  if (!job.value || actionLoading.value || releaseBusy(job.value)) return
  if (job.value.ingest_type === 'cdc') {
    enableOpen.value = true
    return
  }
  const ok = await confirmText(`启用接入 ${job.value.job_name}`, '将恢复对应 DAG。', '启用', job.value.job_name)
  if (!ok) return
  actionLoading.value = true
  try {
    const accepted = await enableJob(job.value.job_id)
    message.success(`启用请求已受理，发布任务 #${accepted.release_task_id}`)
    releaseRefresh.value++
    dagTable.value?.refresh()
    await load()
  } catch (e) {
    handleApiError(e, '启用失败')
  } finally { actionLoading.value = false }
}

async function resubmit() {
  if (!job.value) return
  try {
    await updateJob(job.value.job_id, { resubmit: true })
    message.success('已重新提交，进入接入审批')
    await load()
  } catch (e) {
    handleApiError(e, '重新提交失败')
  }
}
</script>

<template>
  <div v-if="loading && !job" style="padding: 40px; text-align: center"><a-spin /></div>
  <CdcJobDetail v-else-if="isCdc" :inst-schema="cdcKey" />
  <div v-else-if="loadFailed || !job">
    <a-result status="error" title="加载接入详情失败">
      <template #extra>
        <a-button type="primary" @click="load">重试</a-button>
        <a-button @click="router.push('/jobs')">返回列表</a-button>
      </template>
    </a-result>
  </div>
  <div v-else>
    <div class="crumb">数据集成 / 接入 / 接入任务 / {{ job.job_name }}</div>
    <div class="page-h" style="flex-wrap: wrap">
      <a-button @click="router.push('/jobs')">返回</a-button>
      <h1>{{ job.job_name }}</h1>
      <JobTypeTag :type="job.ingest_type" />
      <div style="flex: 1" />
      <a-button v-if="job.enabled" :disabled="releaseBusy(job)" :loading="actionLoading" danger @click="confirmDisable">停用</a-button>
      <a-button v-else-if="job.lifecycle === 'rejected'" type="primary" @click="resubmit">重新提交</a-button>
      <a-button v-else-if="canEnable" :disabled="releaseBusy(job)" :loading="actionLoading" type="primary" @click="confirmEnable">启用</a-button>
    </div>

    <JobReleaseStatus :job-id="job.job_id" :refresh-key="releaseRefresh" @refreshed="job = $event; dagTable?.refresh()" />
    <a-tabs v-model:active-key="activeTab" size="small">
      <a-tab-pane key="overview" tab="概览">
        <div class="stat-row stat-row-3">
          <div v-if="job.ingest_type === 'jdbc'" class="stat-card">
            <div class="stat-v">{{ job.overview?.extract_status || '未开始' }}</div>
            <div class="stat-l">抽取</div>
          </div>
          <div v-else class="stat-card">
            <div class="stat-v">{{ job.enabled ? '已登记' : '已停用' }}</div>
            <div class="stat-l">登记</div>
          </div>
          <div class="stat-card">
            <DoneStatusTag :status="job.last_done_status" />
            <div class="stat-l">数据抽取</div>
          </div>
          <div class="stat-card">
            <div class="stat-v">{{ job.overview?.ods_status || '未开始' }}</div>
            <div class="stat-l">ODS 加载</div>
          </div>
        </div>
        <p>接入方式 {{ job.landing?.load_mode || job.producer?.load_mode || job.extract?.load_mode || '—' }}</p>
        <p>存储 Bucket {{ job.landing?.bucket || '—' }}</p>
        <PathPreview :path="job.landing?.path" />
        <div v-if="job.ods_target" style="margin-top: 12px">
          <div class="form-grid">
            <div class="f"><span>catalog</span><a-input :value="job.ods_target.catalog" disabled /></div>
            <div class="f"><span>schema</span><a-input :value="job.ods_target.schema" disabled /></div>
            <div class="f"><span>table</span><a-input :value="job.ods_target.table" disabled /></div>
            <div class="f"><span>pk_columns</span><a-input v-model:value="odsPk" /></div>
            <div class="f"><span>partition_live_number</span><a-input-number v-model:value="odsLive" :min="1" /></div>
            <div class="f"><span>建模</span><a-input :value="job.overview?.modeled ? '已建模' : '未建模'" disabled /></div>
          </div>
          <a-button type="primary" style="margin-top: 8px" @click="saveOds">保存湖仓表</a-button>
        </div>
      </a-tab-pane>
      <a-tab-pane v-if="job.ingest_type === 'jdbc'" key="extract" tab="抽取">
        <p>接入模式 {{ job.extract?.mode }} · 接入方式 {{ job.extract?.load_mode }} · 源 region {{ job.source_region || job.source_ref }}</p>
        <p>增量字段 {{ job.extract?.incremental_column || '—' }}</p>
        <PathPreview :path="job.extract?.sql" />
        <p v-if="job.extract?.load_mode === 'incr'" class="hint">分区抽取样例</p>
        <PathPreview v-if="extractInjectedSql" :path="extractInjectedSql" />
      </a-tab-pane>
      <a-tab-pane v-if="job.ingest_type === 'jdbc'" key="mapping" tab="字段映射">
        <a-table :data-source="job.extract?.columns || []" row-key="src_name" size="small" :pagination="false" :columns="[{ title: '源字段', dataIndex: 'src_name' }, { title: '源类型', dataIndex: 'src_type' }, { title: '输出字段名', dataIndex: 'out_name' }, { title: '输出类型', dataIndex: 'out_type' }]" />
      </a-tab-pane>
      <a-tab-pane key="ready" tab="落地">
        <a-button style="margin-bottom: 8px" @click="router.push({ path: '/readiness', query: { tab: 'other', job_id: job.job_id } })">打开落地就绪</a-button>
        <a-table :data-source="doneRows" :row-key="(r: DoneObservation) => `${r.partition_key}-${r.table || ''}`" size="small" :pagination="tablePagination()" :columns="[{ title: '责任分区', dataIndex: 'partition_key' }, { title: '表', dataIndex: 'table' }, { title: '落地就绪', key: 'st' }, { title: 'file_count', dataIndex: 'file_count' }]">
          <template #bodyCell="{ column, record }">
            <template v-if="column.key === 'st'"><DoneStatusTag :status="record.status" /></template>
          </template>
        </a-table>
      </a-tab-pane>
      <a-tab-pane key="schedule" tab="调度">
        <p>存储 Bucket {{ job.landing?.bucket || '—' }} · 频率 {{ job.schedule?.frequency }} · partition_key {{ job.schedule?.partition_key_fmt || '只读' }}</p>
        <a-button style="margin-bottom: 8px" @click="router.push({ path: '/loads', query: { ingest_type: job.ingest_type, job_id: job.job_id } })">查看加载记录</a-button>
        <div class="form-grid" style="margin-bottom: 12px">
          <div v-if="(job.schedule?.frequency || 'hourly') === 'hourly'" class="f"><span>运行时间</span><ScheduleRunAtPicker v-model="scheduleRunAt" hourly /></div>
          <div v-else-if="job.schedule?.frequency === 'weekly'" class="f"><span>星期</span>
            <a-select v-model:value="scheduleWeekday" :options="[{value:'1',label:'周一'},{value:'2',label:'周二'},{value:'3',label:'周三'},{value:'4',label:'周四'},{value:'5',label:'周五'},{value:'6',label:'周六'},{value:'7',label:'周日'}]" />
          </div>
          <div v-else-if="job.schedule?.frequency === 'monthly'" class="f"><span>日期</span><MonthDayPicker v-model="scheduleMonthDay" v-model:mode="scheduleMonthDayMode" /></div>
          <div v-if="job.schedule?.frequency && job.schedule.frequency !== 'hourly'" class="f"><span>运行时间</span><ScheduleRunAtPicker v-model="scheduleClock" /></div>
        </div>
        <div v-for="(cfg, kind) in scheduleRetries" :key="kind" class="form-grid" style="margin-bottom: 8px">
          <div class="f"><span>{{ kind }} 重跑次数</span><a-input-number v-model:value="cfg.retries" :min="0" :max="10" /></div>
          <div class="f"><span>间隔（秒）</span><a-input-number v-model:value="cfg.retry_delay_sec" :min="1" /></div>
        </div>
        <a-button type="primary" :disabled="releaseBusy(job)" :loading="actionLoading" style="margin-bottom: 12px" @click="saveSchedule">保存调度</a-button>
        <ScheduleDagTable v-if="activeTab === 'schedule'" ref="dagTable" :job-id="job.job_id" :fallback-subtitle="job.job_name" />
      </a-tab-pane>
      <a-tab-pane key="schema" tab="Schema">
        <a-button @click="router.push({ path: '/schema/warehouse', query: { tab: 'other', job_id: job.job_id } })">仓内结构</a-button>
        <a-table :data-source="schemaCols" row-key="name" size="small" :pagination="false" :columns="[{ title: '字段名', dataIndex: 'name' }, { title: '类型', dataIndex: 'type' }, { title: '可空', dataIndex: 'nullable' }, { title: '注释', dataIndex: 'comment' }]" />
      </a-tab-pane>
      <a-tab-pane key="log" tab="日志">
        <a-table :data-source="auditRows" row-key="id" size="small" :pagination="tablePagination()" :columns="[{ title: '时间', dataIndex: 'created_at' }, { title: '操作人', dataIndex: 'operator' }, { title: 'action', dataIndex: 'action' }, { title: 'target', dataIndex: 'target' }]">
          <template #bodyCell="{ column, record }">
            <template v-if="column.dataIndex === 'created_at'">{{ formatUtc(record.created_at) }}</template>
          </template>
        </a-table>
      </a-tab-pane>
    </a-tabs>
    <CreateJobOverlay v-model:open="enableOpen" :enable-job-id="job.job_id" :enable-inst="job.instance || ''" :enable-schema="job.schema_name || ''" @created="load" />
  </div>
</template>

<style scoped>
.form-grid {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 12px 16px;
}
</style>
