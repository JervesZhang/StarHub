<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { RouterLink } from 'vue-router'
import { getJob, getJobReleaseTasks } from '@/api/index'
import type { Job, ReleaseTask } from '@/api/types'
import { actualJobLabel, releaseErrorText, releaseLabel, shouldPollRelease } from '@/utils/release'
import { formatUtc } from '@/utils/time'
import { handleApiError } from '@/utils/error'

const props = defineProps<{ jobId: string; refreshKey?: number }>()
const emit = defineEmits<{ refreshed: [job: Job] }>()
const job = ref<Job | null>(null)
const tasks = ref<ReleaseTask[]>([])
const loading = ref(false)
const failed = ref(false)
const refresh = ref(0)
const releaseError = computed(() => releaseErrorText(job.value))

watch([() => props.jobId, () => props.refreshKey, refresh], ([jobId], _, onCleanup) => {
  let stale = false
  let timer: ReturnType<typeof setTimeout> | undefined
  job.value = null
  tasks.value = []
  onCleanup(() => { stale = true; clearTimeout(timer) })
  async function load() {
    loading.value = true
    try {
      const [next, history] = await Promise.all([getJob(jobId), getJobReleaseTasks(jobId)])
      if (stale) return
      job.value = next
      tasks.value = history.items
      failed.value = false
      emit('refreshed', next)
      if (shouldPollRelease(next, history.items)) timer = setTimeout(load, 5000)
    } catch (e) {
      if (stale) return
      failed.value = true
      handleApiError(e, '加载发布状态失败，请刷新重试')
    } finally { if (!stale) loading.value = false }
  }
  void load()
}, { immediate: true })
</script>

<template>
  <a-card size="small" title="DAG 发布与实际状态" style="margin-bottom: 12px">
    <template #extra><a-button size="small" :loading="loading" @click="refresh++">刷新</a-button></template>
    <a-alert v-if="failed" type="error" message="发布状态查询失败，请刷新重试" />
    <template v-if="job">
      <a-space wrap>
        <span>期望：{{ job.enabled ? '启用' : '停用' }}</span>
        <a-tag :color="job.release_status === 'failed' ? 'error' : 'processing'">{{ releaseLabel(job.release_status) }}</a-tag>
        <span>Airflow 实际：{{ actualJobLabel(job) }}</span>
        <span>解析就绪：{{ job.airflow_ready ? '是' : '否' }}</span>
        <span>最近确认：{{ formatUtc(job.last_synced_at) }}</span>
      </a-space>
      <p v-if="releaseError" class="st-warn">{{ releaseError }}</p>
      <p class="hint">请求受理后由后台发布配置并确认 Airflow；实际状态以最近确认时间为准。共享 DAG 可能因其他任务仍启用而继续运行。</p>
    </template>
    <a-collapse v-if="tasks.length" ghost>
      <a-collapse-panel key="tasks" :header="`发布任务历史（最近 ${tasks.length} 条）`">
        <a-table :data-source="tasks" row-key="id" size="small" :pagination="{ pageSize: 5 }" :scroll="{ x: 900 }"
          :columns="[{title:'任务',key:'task'},{title:'状态',key:'state'},{title:'重试',key:'attempt'},{title:'时间',key:'time'},{title:'错误',key:'error'},{title:'关联审计',key:'audit'}]">
          <template #bodyCell="{ column, record }">
            <template v-if="column.key === 'task'">#{{ record.id }} · {{ record.task_type }}</template>
            <template v-else-if="column.key === 'state'">{{ releaseLabel(record.status) }}</template>
            <template v-else-if="column.key === 'attempt'">{{ record.attempt_count }}/{{ record.max_attempts }}<div>{{ formatUtc(record.next_run_at) }}</div></template>
            <template v-else-if="column.key === 'time'">{{ formatUtc(record.finished_at || record.created_at) }}</template>
            <template v-else-if="column.key === 'error'">{{ record.error_code }} {{ record.error_message || '—' }}</template>
            <template v-else-if="column.key === 'audit'"><RouterLink :to="{ path: '/audit', query: { kind: 'component-calls', trace_id: record.trace_id, release_task_id: record.id } }">{{ record.trace_id || '审计' }}</RouterLink></template>
          </template>
        </a-table>
      </a-collapse-panel>
    </a-collapse>
  </a-card>
</template>
