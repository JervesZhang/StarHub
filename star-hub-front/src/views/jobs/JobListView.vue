<script setup lang="ts">
import { computed, onMounted, reactive, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { message, Modal } from 'ant-design-vue'
import { disableJob, enableJob, getJobs, getJdbcSources } from '@/api/index'
import type { Job } from '@/api/types'
import { useAppStore } from '@/stores/app'
import { formatUtc } from '@/utils/time'
import { filterSelectOption } from '@/utils/select'
import { confirmText, handleApiError } from '@/utils/error'
import { tablePagination } from '@/utils/pagination'
import { jobObjectText } from '@/utils/jobs'
import { jobRunLabel } from '@/utils/status'
import { actualJobLabel, observedRunStatus, releaseBusy, releaseErrorText, releaseLabel } from '@/utils/release'
import JobTypeTag from '@/components/JobTypeTag.vue'
import StatusTag from '@/components/StatusTag.vue'
import DoneStatusTag from '@/components/DoneStatusTag.vue'
import CreateJobOverlay from '@/views/jobs/create/CreateJobOverlay.vue'

const router = useRouter()
const route = useRoute()
const app = useAppStore()

const rows = ref<Job[]>([])
const loading = ref(false)
const showMore = ref(false)
const createOpen = ref(false)
const enableJobId = ref('')
const enableInst = ref('')
const enableSchema = ref('')
const jdbcSources = ref<{ region: string }[]>([])

const filter = reactive({
  q: '',
  ingest_type: undefined as string | undefined,
  source_ref: undefined as string | undefined,
  run_status: undefined as string | undefined,
  release_status: undefined as string | undefined,
  has_release_error: false,
  missing_done: false,
})

const sourceOptions = computed(() => {
  if (filter.ingest_type === 'cdc') return app.instances.map((i) => ({ value: i.name, label: i.name }))
  if (filter.ingest_type === 'jdbc') return jdbcSources.value.map((s) => ({ value: s.region, label: s.region }))
  if (filter.ingest_type === 'api') return []
  return [
    ...app.instances.map((i) => ({ value: i.name, label: i.name })),
    ...jdbcSources.value.map((s) => ({ value: s.region, label: s.region })),
  ]
})

watch(
  () => filter.ingest_type,
  () => {
    if (filter.source_ref && !sourceOptions.value.some((o) => o.value === filter.source_ref)) {
      filter.source_ref = undefined
    }
  },
)

async function load() {
  loading.value = true
  try {
    rows.value = await getJobs({
      q: filter.q || undefined,
      ingest_type: filter.ingest_type,
      source_ref: filter.source_ref,
      run_status: filter.run_status,
      release_status: filter.release_status,
      has_release_error: filter.has_release_error || undefined,
      missing_done: filter.missing_done || undefined,
    })
  } catch (e) {
    handleApiError(e, '加载接入任务失败')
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
  await app.loadInstances().catch(() => undefined)
  jdbcSources.value = await getJdbcSources().catch(() => [])
  if (route.query.ingest_type) filter.ingest_type = String(route.query.ingest_type)
  if (route.query.source_ref) filter.source_ref = String(route.query.source_ref)
  if (route.query.create) createOpen.value = true
  if (route.query.enable) {
    enableJobId.value = String(route.query.enable)
    createOpen.value = true
  }
  await load()
})

function resetFilter() {
  filter.q = ''
  filter.ingest_type = undefined
  filter.source_ref = undefined
  filter.run_status = undefined
  filter.release_status = undefined
  filter.has_release_error = false
  filter.missing_done = false
  load()
}

function openCreate() {
  enableJobId.value = ''
  enableInst.value = ''
  enableSchema.value = ''
  createOpen.value = true
}

async function confirmDisable(job: Job) {
  if (releaseBusy(job)) return
  const ok = await confirmText(`停用接入 ${job.job_name}`, '停用后保留历史对象。', '停用', job.job_name)
  if (!ok) return
  try {
    const accepted = await disableJob(job.job_id)
    message.success(`停用请求已受理，发布任务 #${accepted.release_task_id}`)
    await load()
  } catch (e) {
    handleApiError(e, '停用失败')
  }
}

async function confirmEnable(job: Job) {
  if (releaseBusy(job)) return
  if (job.ingest_type === 'cdc') {
    enableJobId.value = job.job_id
    enableInst.value = job.instance || job.source_ref || ''
    enableSchema.value = job.schema_name || ''
    createOpen.value = true
    return
  }
  Modal.confirm({
    title: '启用接入',
    content: '将恢复对应 DAG。',
    async onOk() {
      try {
        const accepted = await enableJob(job.job_id)
        message.success(`启用请求已受理，发布任务 #${accepted.release_task_id}`)
        await load()
      } catch (e) {
        handleApiError(e, '启用失败')
      }
    },
  })
}

const columns = [
  { title: '任务', key: 'job', width: 220 },
  { title: '对象', key: 'obj', width: 220 },
  { title: '运行状态', key: 'run', width: 110 },
  { title: 'DAG 发布 / 实际状态', key: 'release', width: 180 },
  { title: '上一分区落地', key: 'done', width: 120 },
  { title: 'ODS', key: 'ods', width: 70 },
  { title: '创建时间', dataIndex: 'created_at', width: 170 },
  { title: '更新时间', dataIndex: 'updated_at', width: 170 },
  { title: '创建人', key: 'cby', width: 90 },
  { title: '更新人', key: 'uby', width: 90 },
  { title: '操作', key: 'ops', width: 120, fixed: 'right' as const },
]
</script>

<template>
  <div>
    <div class="crumb">数据集成 / 接入 / 接入任务</div>
    <div class="page-h">
      <h1>接入任务</h1>
      <div style="flex: 1" />
      <a-button type="primary" @click="openCreate">新建接入</a-button>
    </div>
    <div class="filters">
      <div class="f"><span>关键词</span><a-input v-model:value="filter.q" allow-clear style="width: 180px" /></div>
      <div class="f">
        <span>类型</span>
        <a-select v-model:value="filter.ingest_type" allow-clear placeholder="全部" style="width: 120px">
          <a-select-option value="cdc">CDC同步</a-select-option>
          <a-select-option value="jdbc">湖仓同步</a-select-option>
          <a-select-option value="api">二三方采集</a-select-option>
        </a-select>
      </div>
      <div class="f">
        <span>数据源</span>
        <a-select v-model:value="filter.source_ref" allow-clear show-search :disabled="filter.ingest_type === 'api'" :filter-option="filterSelectOption" :options="sourceOptions" style="width: 160px" />
      </div>
      <div class="f">
        <span>运行状态</span>
        <a-select v-model:value="filter.run_status" allow-clear placeholder="全部" style="width: 140px">
          <a-select-option value="pending_approval">待审批</a-select-option>
          <a-select-option value="rejected">已驳回</a-select-option>
          <a-select-option value="running">运行中</a-select-option>
          <a-select-option value="partial">部分运行</a-select-option>
          <a-select-option value="mismatch">状态不一致</a-select-option>
          <a-select-option value="failed">失败</a-select-option>
          <a-select-option value="paused">已暂停</a-select-option>
          <a-select-option value="stopped">已停止</a-select-option>
          <a-select-option value="disabled">已停用</a-select-option>
          <a-select-option value="registered">已登记</a-select-option>
        </a-select>
      </div>
      <a-button @click="resetFilter">重置</a-button>
      <a-button type="primary" @click="load">查询</a-button>
    </div>
    <div style="margin-bottom: 8px; font-size: 12px">
      <a style="color: var(--brand)" @click="showMore = !showMore">更多筛选</a>
    </div>
    <div v-if="showMore" style="margin-bottom: 8px">
      <a-select v-model:value="filter.release_status" allow-clear placeholder="发布状态（全部）" style="width: 180px; margin-right: 12px" :options="['pending_publish','publishing','published','active','partially_active','disable_pending','disabled','parse_failed','sync_failed','failed'].map(value => ({value, label: releaseLabel(value)}))" />
      <a-checkbox v-model:checked="filter.has_release_error">仅看发布错误</a-checkbox>
      <a-checkbox v-model:checked="filter.missing_done">仅看上一分区 done 缺失</a-checkbox>
    </div>
    <a-table :columns="columns" :data-source="rows" :loading="loading" row-key="job_id" size="small" :scroll="{ x: 1400 }" :pagination="tablePagination()">
      <template #bodyCell="{ column, record }">
        <template v-if="column.key === 'job'">
          <div class="t1">{{ record.job_name }}</div>
          <JobTypeTag :type="record.ingest_type" />
        </template>
        <template v-else-if="column.key === 'obj'"><span class="mono">{{ jobObjectText(record as Job) }}</span></template>
        <template v-else-if="column.key === 'run'"><StatusTag :value="jobRunLabel(observedRunStatus(record as Job))" /></template>
        <template v-else-if="column.key === 'release'">
          <div :class="releaseErrorText(record) ? 'st-warn' : 'st-info'">{{ releaseLabel(record.release_status) }}</div>
          <div class="t2">期望：{{ record.enabled ? '启用' : '停用' }} · 实际：{{ actualJobLabel(record as Job) }}</div>
          <div v-if="releaseErrorText(record)" class="st-warn" :title="releaseErrorText(record)">{{ releaseErrorText(record) }}</div>
        </template>
        <template v-else-if="column.key === 'done'"><DoneStatusTag :status="record.last_done_status" /></template>
        <template v-else-if="column.key === 'ods'">{{ record.ods_count ?? '—' }}</template>
        <template v-else-if="column.dataIndex === 'created_at'">{{ formatUtc(record.created_at) }}</template>
        <template v-else-if="column.dataIndex === 'updated_at'">{{ formatUtc(record.updated_at) }}</template>
        <template v-else-if="column.key === 'cby'">{{ record.created_by_display_name || record.created_by || '—' }}</template>
        <template v-else-if="column.key === 'uby'">{{ record.updated_by_display_name || record.updated_by || '—' }}</template>
        <template v-else-if="column.key === 'ops'">
          <a-space>
            <a @click="router.push(`/jobs/${encodeURIComponent(record.job_id)}`)">详情</a>
            <a v-if="record.lifecycle === 'pending_approval'">待审批</a>
            <a v-else-if="record.lifecycle === 'rejected'" @click="router.push(`/jobs/${encodeURIComponent(record.job_id)}`)">已驳回</a>
            <span v-else-if="releaseBusy(record as Job)">发布中</span>
            <a v-else-if="!record.enabled" @click="confirmEnable(record as Job)">启用</a>
            <a-dropdown v-else>
              <a>更多</a>
              <template #overlay>
                <a-menu>
                  <a-menu-item v-if="record.ingest_type === 'cdc'" @click="router.push({ path: `/jobs/${encodeURIComponent(record.job_id)}`, query: { manage: '1' } })">管理表</a-menu-item>
                  <a-menu-item danger @click="confirmDisable(record as Job)">停用</a-menu-item>
                </a-menu>
              </template>
            </a-dropdown>
          </a-space>
        </template>
      </template>
    </a-table>
    <CreateJobOverlay
      v-model:open="createOpen"
      :enable-job-id="enableJobId"
      :enable-inst="enableInst"
      :enable-schema="enableSchema"
      @created="load"
    />
  </div>
</template>
