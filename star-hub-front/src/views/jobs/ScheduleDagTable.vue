<script setup lang="ts">
import { ref, watch } from 'vue'
import { getDags, getDagPublications } from '@/api/index'
import type { HubDag, DagPublication } from '@/api/types'
import { handleApiError } from '@/utils/error'
import { RUN_KIND_LABEL } from '@/utils/jobs'
import { tablePagination } from '@/utils/pagination'
import { releaseLabel } from '@/utils/release'
import { formatUtc } from '@/utils/time'

const props = defineProps<{ jobId: string; fallbackSubtitle: string }>()
const dags = ref<HubDag[]>([])
const loading = ref(false)
const loadFailed = ref(false)
const refreshKey = ref(0)

const historyDag = ref('')
const history = ref<DagPublication[]>([])
const historyPage = ref(1)
const historyTotal = ref(0)
const historyLoading = ref(false)
watch([historyDag, historyPage, () => props.jobId], async ([dagId], _, onCleanup) => {
  let stale = false
  onCleanup(() => { stale = true })
  history.value = []
  if (!dagId) return
  historyLoading.value = true
  try {
    const result = await getDagPublications(dagId, (historyPage.value - 1) * 20)
    if (!stale) { history.value = result.items; historyTotal.value = result.count }
  } catch (e) { if (!stale) handleApiError(e, '加载发布历史失败') }
  finally { if (!stale) historyLoading.value = false }
})
watch(() => props.jobId, () => { historyDag.value = '' })
const columns = [
  { title: 'DAG', key: 'name' },
  { title: '类型', key: 'kind' },
  { title: '配置发布状态', key: 'publish' },
  { title: '配置版本', key: 'revision' },
  { title: '操作', key: 'ops' },
]

function refresh() {
  refreshKey.value++
}
defineExpose({ refresh })

watch([() => props.jobId, refreshKey], async ([jobId], [previousJobId], onCleanup) => {
  let stale = false
  onCleanup(() => { stale = true })
  if (jobId !== previousJobId) dags.value = []
  loading.value = true
  loadFailed.value = false
  try {
    const rows = await getDags(jobId)
    if (!stale) dags.value = rows
  } catch (e) {
    if (stale) return
    dags.value = []
    loadFailed.value = true
    handleApiError(e, '加载调度 DAG 失败')
  } finally {
    if (!stale) loading.value = false
  }
}, { immediate: true })
</script>

<template>
  <a-button style="margin: 0 0 8px 8px" :loading="loading" @click="refresh">刷新调度列表</a-button>
  <a-table :data-source="dags" row-key="dag_id" size="small" :loading="loading" :pagination="tablePagination()" :columns="columns">
    <template #bodyCell="{ column, record }">
      <template v-if="column.key === 'name'">
        <div class="t1">{{ record.dag_id }}</div>
        <div class="t2">{{ record.subtitle || record.ods_table || fallbackSubtitle }}</div>
      </template>
      <template v-else-if="column.key === 'kind'">{{ RUN_KIND_LABEL[record.run_kind as keyof typeof RUN_KIND_LABEL] || record.run_kind }}</template>
      <template v-else-if="column.key === 'publish'">
        <span :class="record.last_error_code ? 'st-warn' : 'st-info'">{{ releaseLabel(record.publish_status) }}</span>
        <div class="t2">期望：{{ (record.desired_paused ?? record.paused) ? '暂停' : '启用' }}</div>
        <div>实际：{{ record.actual_paused == null || !record.last_synced_at ? '尚未确认' : record.actual_paused ? '暂停' : '启用' }}</div>
        <div class="t2">{{ formatUtc(record.last_synced_at) }}</div>
        <div v-if="record.last_error_message" class="st-warn" style="overflow-wrap: anywhere">{{ record.last_error_code }} · {{ record.last_error_message }}</div>
      </template>
      <template v-else-if="column.key === 'revision'">
        <div>发布：{{ record.config_version ?? '—' }}</div>
        <div>Airflow 观测：{{ record.actual_schedule?.publish_version ?? '—' }}</div>
        <div class="t2">cron：{{ record.actual_schedule?.cron || '尚未确认' }}</div>
      </template>
      <template v-else-if="column.key === 'ops'">
        <a style="margin-right: 8px" @click="historyPage = 1; historyDag = record.dag_id">发布历史</a>
        <a v-if="record.ops_url" :href="record.ops_url" target="_blank" rel="noreferrer">打开 Airflow</a>
        <span v-else>—</span>
      </template>
    </template>
    <template #emptyText>{{ loadFailed ? '加载调度 DAG 失败' : '无已登记 DAG' }}</template>
  </a-table>
  <a-modal :open="!!historyDag" :title="`发布历史 · ${historyDag}`" :footer="null" width="1000px" @cancel="historyDag = ''">
    <a-table :data-source="history" row-key="id" size="small" :loading="historyLoading" :scroll="{ x: 900 }"
      :pagination="{current: historyPage, pageSize: 20, total: historyTotal, showSizeChanger: false, onChange: (page: number) => historyPage = page}"
      :columns="[{title:'版本',dataIndex:'publish_version'},{title:'动作',dataIndex:'action'},{title:'状态',dataIndex:'status'},{title:'制品',dataIndex:'config_key'},{title:'错误',dataIndex:'error_message'},{title:'时间',key:'time'}]">
      <template #bodyCell="{ column, record }"><template v-if="column.key === 'time'">{{ formatUtc(record.created_at) }}</template></template>
    </a-table>
  </a-modal>
</template>
