<script setup lang="ts">
import { onMounted, reactive, ref } from 'vue'
import { useRouter } from 'vue-router'
import { getClassifyTasks } from '@/api/index'
import type { ClassifyTask } from '@/api/types'
import JobTypeTag from '@/components/JobTypeTag.vue'
import { handleApiError } from '@/utils/error'
import { tablePagination } from '@/utils/pagination'

const router = useRouter()
const loading = ref(false)
const rows = ref<ClassifyTask[]>([])
const filter = reactive({
  job_id: '',
  ingest_type: undefined as string | undefined,
  status: undefined as string | undefined,
})

async function load() {
  loading.value = true
  try {
    rows.value = await getClassifyTasks({
      job_id: filter.job_id || undefined,
      ingest_type: filter.ingest_type,
      status: filter.status,
    })
  } catch (e) {
    handleApiError(e, '加载分级分类任务失败')
  } finally {
    loading.value = false
  }
}

function resetFilter() {
  filter.job_id = ''
  filter.ingest_type = undefined
  filter.status = undefined
  load()
}

onMounted(load)

function tableLevelText(row: ClassifyTask) {
  return row.table_level || '未标注'
}

function progressText(row: ClassifyTask) {
  return `${row.labeled_columns ?? 0} / ${row.total_columns ?? row.columns?.length ?? 0}`
}

function statusText(row: ClassifyTask) {
  if (row.lifecycle === 'pending_approval' || row.status === 'pending_approval') return '待审批'
  return '待标注'
}
</script>

<template>
  <div>
    <div class="crumb">数据集成 / 治理 / 分级分类标注</div>
    <div class="page-h">
      <h1>分级分类标注</h1>
      <div style="flex: 1" />
      <a-button disabled>自动标注</a-button>
    </div>
    <div class="filters">
      <div class="f"><span>任务</span><a-input v-model:value="filter.job_id" allow-clear style="width: 180px" /></div>
      <div class="f">
        <span>类型</span>
        <a-select v-model:value="filter.ingest_type" allow-clear placeholder="全部" style="width: 120px">
          <a-select-option value="cdc">CDC</a-select-option>
          <a-select-option value="s3">S3</a-select-option>
          <a-select-option value="jdbc">JDBC</a-select-option>
          <a-select-option value="api">API</a-select-option>
        </a-select>
      </div>
      <div class="f">
        <span>状态</span>
        <a-select v-model:value="filter.status" allow-clear placeholder="全部" style="width: 120px">
          <a-select-option value="pending_classify">待标注</a-select-option>
          <a-select-option value="partial">部分标注</a-select-option>
        </a-select>
      </div>
      <a-button @click="resetFilter">重置</a-button>
      <a-button type="primary" @click="load">查询</a-button>
    </div>
    <a-table
      :data-source="rows"
      :loading="loading"
      row-key="task_id"
      size="small"
      :pagination="tablePagination()"
      :columns="[
        { title: '任务', key: 'job', width: 220 },
        { title: '对象', dataIndex: 'table_name', width: 180 },
        { title: '表分级', key: 'lv', width: 100 },
        { title: '字段进度', key: 'pg', width: 100 },
        { title: '接入状态', key: 'st', width: 100 },
        { title: '操作', key: 'ops', width: 80 },
      ]"
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.key === 'job'">
          <div class="t1">{{ record.job_name || record.job_id }}</div>
          <JobTypeTag :type="record.ingest_type" />
        </template>
        <template v-else-if="column.key === 'lv'">{{ tableLevelText(record as ClassifyTask) }}</template>
        <template v-else-if="column.key === 'pg'">{{ progressText(record as ClassifyTask) }}</template>
        <template v-else-if="column.key === 'st'">{{ statusText(record as ClassifyTask) }}</template>
        <template v-else-if="column.key === 'ops'">
          <a @click="router.push(`/classify/${encodeURIComponent(record.task_id)}`)">标注</a>
        </template>
      </template>
    </a-table>
  </div>
</template>
