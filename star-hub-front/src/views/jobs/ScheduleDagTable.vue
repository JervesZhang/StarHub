<script setup lang="ts">
import { ref, watch } from 'vue'
import { getDags } from '@/api/index'
import type { HubDag } from '@/api/types'
import { handleApiError } from '@/utils/error'
import { RUN_KIND_LABEL } from '@/utils/jobs'
import { tablePagination } from '@/utils/pagination'

const props = defineProps<{ jobId: string; fallbackSubtitle: string }>()
const dags = ref<HubDag[]>([])
const loading = ref(false)
const loadFailed = ref(false)
const refreshKey = ref(0)

const publishStates: Record<NonNullable<HubDag['publish_status']>, { text: string; cls: string }> = {
  registered: { text: '仅登记（未配置发布）', cls: 'st-muted' },
  pending: { text: '待发布', cls: 'st-info' },
  syncing: { text: '等待解析', cls: 'st-info' },
  published: { text: '已生效', cls: 'st-ok' },
  paused: { text: '已暂停', cls: 'st-muted' },
  failed: { text: '发布失败，将重试', cls: 'st-warn' },
  retiring: { text: '下线中', cls: 'st-warn' },
}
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
        <span v-if="record.publish_status" :class="publishStates[record.publish_status as keyof typeof publishStates]?.cls">
          {{ publishStates[record.publish_status as keyof typeof publishStates]?.text || record.publish_status }}
        </span>
        <span v-else class="st-muted">未提供发布状态</span>
        <div class="t2">期望：{{ record.paused ? '暂停' : '启用' }}</div>
        <div v-if="record.publish_error" class="st-warn" style="overflow-wrap: anywhere">{{ record.publish_error }}</div>
      </template>
      <template v-else-if="column.key === 'revision'">
        <div>期望：<span class="mono" :title="record.revision">{{ record.revision?.slice(0, 12) || '—' }}</span></div>
        <div>已生效：<span class="mono" :title="record.applied_revision">{{ record.applied_revision?.slice(0, 12) || '—' }}</span></div>
      </template>
      <template v-else-if="column.key === 'ops'">
        <a v-if="record.ops_url" :href="record.ops_url" target="_blank" rel="noreferrer">打开 Airflow</a>
        <span v-else>—</span>
      </template>
    </template>
    <template #emptyText>{{ loadFailed ? '加载调度 DAG 失败' : '无已登记 DAG' }}</template>
  </a-table>
</template>
