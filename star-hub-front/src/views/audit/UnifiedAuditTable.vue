<script setup lang="ts">
import { reactive, ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import { message } from 'ant-design-vue'
import { getUnifiedAudit } from '@/api/index'
import type { UnifiedAuditRow } from '@/api/types'
import { useAppStore } from '@/stores/app'
import { defaultAuditRange, formatUtc, wallClockRangeError, wallClockToIso } from '@/utils/time'
import { handleApiError } from '@/utils/error'

const props = defineProps<{ kind: 'api' | 'component-calls' }>()
const app = useAppStore()
const route = useRoute()
const filter = reactive({ ...defaultAuditRange(app.timezone), trace_id: '', request_id: '', job_id: '', operator: '', component_type: '', result: undefined as string | undefined, release_task_id: undefined as number | undefined })
const rows = ref<UnifiedAuditRow[]>([])
const page = ref(1)
const total = ref(0)
const loading = ref(false)
const selected = ref<UnifiedAuditRow | null>(null)
const refresh = ref(0)
watch(() => route.query, q => {
  filter.trace_id = String(q.trace_id || '')
  filter.release_task_id = q.release_task_id ? Number(q.release_task_id) : undefined
  // Trace links also expose records outside the default recent range.
  if (filter.trace_id) { filter.from = ''; filter.to = '' }
  page.value = 1
  refresh.value++
}, { immediate: true })
watch([() => props.kind, page, refresh], async ([kind], _, onCleanup) => {
  let stale = false
  onCleanup(() => { stale = true })
  const error = wallClockRangeError(filter.from, filter.to)
  if (error) { message.warning(error); return }
  loading.value = true
  rows.value = []
  try {
    const result = await getUnifiedAudit(kind, {
      trace_id: filter.trace_id || undefined, request_id: filter.request_id || undefined, job_id: filter.job_id || undefined,
      ...(kind === 'api' ? { operator: filter.operator || undefined, result: filter.result } : {
        component_type: filter.component_type || undefined, release_task_id: filter.release_task_id,
        success: filter.result == null ? undefined : filter.result === 'success',
      }),
      from: wallClockToIso(filter.from, app.timezone), to: wallClockToIso(filter.to, app.timezone), limit: 20, offset: (page.value - 1) * 20,
    })
    if (!stale) { rows.value = result.items; total.value = result.count }
  } catch (e) { if (!stale) handleApiError(e, '查询统一审计失败') }
  finally { if (!stale) loading.value = false }
}, { immediate: true })
</script>

<template>
  <div class="filters">
    <div class="f"><span>开始 ({{ app.timezone }})</span><a-date-picker v-model:value="filter.from" show-time value-format="YYYY-MM-DD HH:mm:ss" /></div>
    <div class="f"><span>结束</span><a-date-picker v-model:value="filter.to" show-time value-format="YYYY-MM-DD HH:mm:ss" /></div>
    <div class="f"><span>trace_id</span><a-input v-model:value="filter.trace_id" allow-clear /></div>
    <div class="f"><span>request_id</span><a-input v-model:value="filter.request_id" allow-clear /></div>
    <div class="f"><span>job_id</span><a-input v-model:value="filter.job_id" allow-clear /></div>
    <div v-if="kind === 'api'" class="f"><span>操作人</span><a-input v-model:value="filter.operator" allow-clear /></div>
    <template v-else>
      <div class="f"><span>组件</span><a-input v-model:value="filter.component_type" allow-clear /></div>
      <div class="f"><span>发布任务</span><a-input-number v-model:value="filter.release_task_id" :min="1" /></div>
    </template>
    <div class="f"><span>结果</span><a-select v-model:value="filter.result" allow-clear style="width: 100px" :options="[{value:'success',label:'成功'},{value:'failed',label:'失败'}, ...(kind === 'api' ? [{value:'accepted',label:'已受理'}] : [])]" /></div>
    <a-button type="primary" :loading="loading" @click="page = 1; refresh++">查询</a-button>
  </div>
  <a-table :data-source="rows" row-key="id" size="small" :loading="loading" :scroll="{ x: 1100 }"
    :pagination="{current: page, pageSize: 20, total, showSizeChanger: false, onChange: (p: number) => page = p}"
    :columns="[{title:'时间',key:'time'},{title:'身份 / 组件',key:'identity'},{title:'操作',key:'action'},{title:'结果',key:'result'},{title:'耗时 / 重试',key:'duration'},{title:'trace_id',dataIndex:'trace_id'},{title:'外部请求',dataIndex:'external_request_id'},{title:'详情',key:'details'}]">
    <template #bodyCell="{ column, record }">
      <template v-if="column.key === 'time'">{{ formatUtc(record.created_at) }}</template>
      <template v-else-if="column.key === 'identity'">{{ record.operator || record.component_type }}<div class="t2">{{ record.caller_type || record.component_instance }}</div></template>
      <template v-else-if="column.key === 'action'">{{ record.http_method || record.action }} {{ record.path || record.target }}</template>
      <template v-else-if="column.key === 'result'"><span :class="record.result === 'success' || record.success ? 'st-ok' : 'st-warn'">{{ record.result || (record.success ? '成功' : '失败') }} {{ record.response_status }}</span><div class="st-warn">{{ record.error_code }}</div></template>
      <template v-else-if="column.key === 'duration'">{{ record.duration_ms }} ms / {{ record.retry_count || 0 }}</template>
      <template v-else-if="column.key === 'details'"><a @click="selected = record as UnifiedAuditRow">详情</a></template>
    </template>
  </a-table>
  <a-modal :open="!!selected" title="统一审计详情" :footer="null" width="850px" @cancel="selected = null">
    <pre style="white-space: pre-wrap; overflow-wrap: anywhere">{{ JSON.stringify(selected, null, 2) }}</pre>
  </a-modal>
</template>
