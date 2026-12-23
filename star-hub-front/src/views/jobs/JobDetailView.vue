<script setup lang="ts">
import { computed, onMounted, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { message } from 'ant-design-vue'
import {
  disableJob,
  enableJob,
  getAudit,
  getClassifyTasks,
  getDoneObservations,
  getJob,
  getJobSchema,
  getDags,
  getWarehouseSchemaList,
  updateJobOdsTarget,
  updateJobSchedule,
} from '@/api/index'
import type { AuditRow, ClassifyTask, DoneObservation, HubDag, Job, JobRegisteredColumn } from '@/api/types'
import { handleApiError, confirmText } from '@/utils/error'
import { formatUtc } from '@/utils/time'
import { tablePagination } from '@/utils/pagination'
import JobTypeTag from '@/components/JobTypeTag.vue'
import PipelineStrip from '@/components/PipelineStrip.vue'
import PathPreview from '@/components/PathPreview.vue'
import DoneStatusTag from '@/components/DoneStatusTag.vue'
import StatusTag from '@/components/StatusTag.vue'
import CdcJobDetail from '@/views/jobs/CdcJobDetail.vue'
import CreateJobOverlay from '@/views/jobs/create/CreateJobOverlay.vue'
import ExtractPartitionModal from '@/components/ExtractPartitionModal.vue'
import { useAppStore } from '@/stores/app'
import { injectWindowSql, jobRunKinds, windowBounds } from '@/utils/jobs'

const props = defineProps<{ jobId: string }>()
const router = useRouter()
const route = useRoute()
const app = useAppStore()

const job = ref<Job | null>(null)
const loading = ref(false)
const loadFailed = ref(false)
const activeTab = ref('overview')
const schemaCols = ref<JobRegisteredColumn[]>([])
const dags = ref<HubDag[]>([])
const extractOpen = ref(false)
const auditRows = ref<AuditRow[]>([])
const classifyRows = ref<ClassifyTask[]>([])
const doneRows = ref<DoneObservation[]>([])
const enableOpen = ref(false)
const odsSchema = ref('')
const odsPk = ref('')
const odsLive = ref<number | undefined>()
const warehouseSchemas = ref<string[]>([])
const scheduleRunAt = ref('')
const scheduleRetries = ref<Record<string, { retries: number; retry_delay_sec: number }>>({})

const isCdc = computed(() => job.value?.ingest_type === 'cdc' || (!job.value && props.jobId.includes('.')))
const cdcKey = computed(() => {
  if (job.value?.instance && job.value.schema_name) return `${job.value.instance}.${job.value.schema_name}`
  return props.jobId
})

async function load() {
  loading.value = true
  loadFailed.value = false
  try {
    job.value = await getJob(props.jobId)
    odsSchema.value = job.value.ods_target?.schema || ''
    odsPk.value = Array.isArray(job.value.ods_target?.pk_columns)
      ? job.value.ods_target?.pk_columns.join(',')
      : String(job.value.ods_target?.pk_columns || '')
    odsLive.value = job.value.ods_target?.partition_live_number ?? undefined
    scheduleRunAt.value = job.value.schedule?.run_at || ''
    const src = job.value.schedule?.retries_by_kind || {}
    const next: Record<string, { retries: number; retry_delay_sec: number }> = {}
    for (const kind of jobRunKinds(job.value)) {
      next[kind] = src[kind] || { retries: 3, retry_delay_sec: 60 }
    }
    scheduleRetries.value = next
    warehouseSchemas.value = await getWarehouseSchemaList().catch(() => [])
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
    if (tab === 'schedule') {
      dags.value = await getDags(job.value.job_id)
    }
    if (tab === 'log') {
      const res = await getAudit({ target: job.value.job_id, limit: 100 })
      auditRows.value = res.items
    }
    if (tab === 'classify') {
      classifyRows.value = await getClassifyTasks({ job_id: job.value.job_id })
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

const pipeline = computed(() => {
  const j = job.value
  if (!j) return []
  const lake = j.create_lake !== false
  if (j.ingest_type === 'jdbc') {
    const steps = [
      { key: 'extract', label: '抽取', status: String(j.overview?.extract_status || '未开始') },
      { key: 'done', label: '业务 done', status: j.last_done_status, done: true },
      { key: 'ready', label: 'done 就绪', status: String(j.overview?.done_ready || '未开始') },
    ]
    if (lake) steps.push({ key: 'ods', label: 'ODS', status: String(j.overview?.ods_status || '未开始') })
    return steps
  }
  const steps = [
    { key: 'reg', label: '采集/登记', status: j.enabled ? '已登记' : '已停用' },
    { key: 'done', label: 'S3 done', status: j.last_done_status, done: true },
    { key: 'ready', label: 'done 就绪', status: String(j.overview?.done_ready || '未开始') },
  ]
  if (lake) steps.push({ key: 'ods', label: 'ODS', status: String(j.overview?.ods_status || '未开始') })
  return steps
})

async function confirmDisable() {
  if (!job.value) return
  const ok = await confirmText(`停用接入 ${job.value.job_name}`, '停用后暂停对应 DAG。', '停用', job.value.job_name)
  if (!ok) return
  try {
    await disableJob(job.value.job_id)
    message.success('已停用')
    await load()
  } catch (e) {
    handleApiError(e, '停用失败')
  }
}

function confirmExtract() {
  if (!job.value) return
  extractOpen.value = true
}

const extractInjectedSql = computed(() => {
  const j = job.value
  if (!j?.extract?.sql || j.extract.load_mode !== 'incr') return ''
  const w = windowBounds(j.schedule?.frequency || 'hourly', app.timezone || 'UTC')
  return injectWindowSql(j.extract.sql, w.start, w.end)
})

async function saveSchedule() {
  if (!job.value) return
  try {
    await updateJobSchedule(job.value.job_id, {
      run_at: scheduleRunAt.value,
      retries_by_kind: scheduleRetries.value,
    })
    message.success('已更新调度')
    await load()
  } catch (e) {
    handleApiError(e, '更新调度失败')
  }
}

async function saveOds() {
  if (!job.value) return
  try {
    await updateJobOdsTarget(job.value.job_id, {
      schema: odsSchema.value,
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
  if (!job.value) return
  if (job.value.ingest_type === 'cdc') {
    enableOpen.value = true
    return
  }
  try {
    await enableJob(job.value.job_id)
    message.success('已启用')
    await load()
  } catch (e) {
    handleApiError(e, '启用失败')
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
      <template v-if="job.enabled">
        <a-button v-if="job.ingest_type === 'jdbc'" @click="confirmExtract">立即抽取</a-button>
        <a-button danger @click="confirmDisable">停用</a-button>
      </template>
      <a-button v-else-if="job.lifecycle !== 'pending_classify' && job.lifecycle !== 'pending_approval'" type="primary" @click="confirmEnable">启用</a-button>
    </div>

    <a-tabs v-model:active-key="activeTab" size="small">
      <a-tab-pane key="overview" tab="概览">
        <div class="stat-row">
          <div class="stat-card">
            <DoneStatusTag :status="job.last_done_status" />
            <div class="stat-l">上一分区 done</div>
          </div>
          <div class="stat-card">
            <div class="stat-v">{{ job.create_lake === false ? '不入湖' : (job.overview?.ods_status || '未开始') }}</div>
            <div class="stat-l">上一分区 ODS</div>
          </div>
          <div v-if="job.ingest_type === 'jdbc'" class="stat-card">
            <div class="stat-v">{{ job.overview?.extract_status || '未开始' }}</div>
            <div class="stat-l">上一分区抽取</div>
          </div>
        </div>
        <PipelineStrip :steps="pipeline" />
        <p>接入方式 {{ job.landing?.load_mode || job.producer?.load_mode || job.extract?.load_mode || '—' }}</p>
        <PathPreview :path="job.landing?.path" />
        <div v-if="job.create_lake !== false && job.ods_target" style="margin-top: 12px">
          <div class="form-grid">
            <div class="f"><span>catalog</span><a-input :value="job.ods_target.catalog" disabled /></div>
            <div class="f"><span>schema</span><a-select v-model:value="odsSchema" :options="warehouseSchemas.map((s) => ({ value: s, label: s }))" /></div>
            <div class="f"><span>table</span><a-input :value="job.ods_target.table" disabled /></div>
            <div class="f"><span>pk_columns</span><a-input v-model:value="odsPk" /></div>
            <div class="f"><span>partition_live_number</span><a-input-number v-model:value="odsLive" :min="1" /></div>
          </div>
          <a-button type="primary" style="margin-top: 8px" @click="saveOds">保存湖仓表</a-button>
        </div>
      </a-tab-pane>
      <a-tab-pane v-if="job.ingest_type === 'jdbc'" key="extract" tab="抽取">
        <p>模式 {{ job.extract?.mode }} · 接入方式 {{ job.extract?.load_mode }} · 源 {{ job.source_ref }}</p>
        <p>增量字段 {{ job.extract?.incremental_column || '—' }}</p>
        <PathPreview :path="job.landing?.path" />
        <PathPreview :path="job.extract?.sql" />
        <p v-if="job.extract?.load_mode === 'incr'" class="hint">Airflow 按 partition_key 注入窗口。当前分区注入预览：</p>
        <PathPreview v-if="extractInjectedSql" :path="extractInjectedSql" />
        <p class="hint">最近抽取取该 JDBC DAG 最近运行；无运行显示「未开始」。</p>
        <StatusTag :value="String(job.overview?.extract_status || '未开始')" />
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
        <p>入湖 {{ job.create_lake === false ? '否' : '是' }} · S3 源 {{ job.s3_source || '—' }} · 频率 {{ job.schedule?.frequency }} · partition_key {{ job.schedule?.partition_key_fmt || '只读' }}</p>
        <div class="form-grid" style="margin-bottom: 12px">
          <div class="f"><span>运行时间</span><a-input v-model:value="scheduleRunAt" /></div>
        </div>
        <div v-for="(cfg, kind) in scheduleRetries" :key="kind" class="form-grid" style="margin-bottom: 8px">
          <div class="f"><span>{{ kind }} 重跑次数</span><a-input-number v-model:value="cfg.retries" :min="0" :max="10" /></div>
          <div class="f"><span>间隔（秒）</span><a-input-number v-model:value="cfg.retry_delay_sec" :min="1" /></div>
        </div>
        <a-button type="primary" style="margin-bottom: 12px" @click="saveSchedule">保存调度</a-button>
        <p class="hint">查看运行与补数请打开 Airflow。</p>
        <a-table :data-source="dags" row-key="dag_id" size="small" :pagination="tablePagination()" :columns="[{ title: 'DAG', key: 'name' }, { title: '类型', dataIndex: 'run_kind' }, { title: '状态', key: 'st' }, { title: '操作', key: 'ops' }]">
          <template #bodyCell="{ column, record }">
            <template v-if="column.key === 'name'">
              <div class="t1">{{ record.dag_id }}</div>
              <div class="t2">{{ record.subtitle || record.ods_table || job.job_name }}</div>
            </template>
            <template v-else-if="column.key === 'st'">{{ record.paused ? '已暂停' : '运行' }}</template>
            <template v-else-if="column.key === 'ops'">
              <a v-if="record.ops_url" :href="record.ops_url" target="_blank" rel="noreferrer">打开 Airflow</a>
              <span v-else>—</span>
            </template>
          </template>
          <template #emptyText>无已登记 DAG</template>
        </a-table>
      </a-tab-pane>
      <a-tab-pane key="schema" tab="Schema">
        <a-button v-if="job.create_lake !== false" @click="router.push({ path: '/schema/warehouse', query: { tab: 'other', job_id: job.job_id } })">仓内结构</a-button>
        <a-table :data-source="schemaCols" row-key="name" size="small" :pagination="false" :columns="[{ title: '字段名', dataIndex: 'name' }, { title: '类型', dataIndex: 'type' }, { title: '可空', dataIndex: 'nullable' }, { title: '注释', dataIndex: 'comment' }]" />
      </a-tab-pane>
      <a-tab-pane key="classify" tab="分级分类">
        <a-table
          :data-source="classifyRows"
          row-key="task_id"
          size="small"
          :pagination="false"
          :columns="[{ title: '对象', dataIndex: 'table_name' }, { title: '表分级', dataIndex: 'table_level' }, { title: '字段进度', key: 'pg' }]"
        >
          <template #bodyCell="{ column, record }">
            <template v-if="column.key === 'pg'">{{ record.labeled_columns ?? 0 }} / {{ record.total_columns ?? 0 }}</template>
          </template>
        </a-table>
        <a-button v-if="job.lifecycle === 'pending_classify'" type="primary" style="margin-top: 8px" @click="router.push('/classify')">去标注</a-button>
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
    <ExtractPartitionModal v-model:open="extractOpen" :job="job" :timezone="app.timezone || 'UTC'" @done="load" />
  </div>
</template>

<style scoped>
.form-grid {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 12px 16px;
}
</style>
