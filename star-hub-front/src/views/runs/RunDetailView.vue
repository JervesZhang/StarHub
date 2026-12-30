<script setup lang="ts">
import { onMounted, ref, watch } from 'vue'
import { useRouter } from 'vue-router'
import { getRunDetail } from '@/api/index'
import type { DagRunDetail, DagRunTask } from '@/api/types'
import StatusTag from '@/components/StatusTag.vue'
import { formatUtc } from '@/utils/time'
import { handleApiError } from '@/utils/error'
import { tablePagination } from '@/utils/pagination'

const props = defineProps<{ dagId: string; runId: string }>()
const router = useRouter()
const loading = ref(false)
const detail = ref<DagRunDetail | null>(null)

async function load() {
  loading.value = true
  try {
    detail.value = await getRunDetail(props.dagId, props.runId)
  } catch (e) {
    detail.value = null
    handleApiError(e, '加载运行详情失败')
  } finally {
    loading.value = false
  }
}

onMounted(load)
watch(() => [props.dagId, props.runId], load)

function failedTasks(tasks: DagRunTask[] | undefined) {
  return (tasks ?? []).filter((t) => t.state === 'failed' || t.error)
}
</script>

<template>
  <div>
    <div class="crumb">数据集成 / 运行 / 调度运行 / 详情</div>
    <div class="page-h">
      <a-button @click="router.push('/runs')">返回</a-button>
      <h1>{{ detail?.task_name || dagId }}</h1>
      <div style="flex: 1" />
      <a v-if="detail?.ops_url" :href="detail.ops_url" target="_blank" rel="noreferrer">打开 Airflow</a>
    </div>
    <div v-if="loading" style="padding: 40px; text-align: center"><a-spin /></div>
    <template v-else-if="detail">
      <div class="stat-row stat-row-4">
        <div class="stat-card">
          <StatusTag :value="detail.state" />
          <div class="stat-l">DagRun 状态</div>
        </div>
        <div class="stat-card">
          <div class="stat-v" style="font-size: 14px">{{ detail.partition_key || detail.conf?.partition_key || '—' }}</div>
          <div class="stat-l">partition_key</div>
        </div>
        <div class="stat-card">
          <div class="stat-v" style="font-size: 14px">{{ detail.hour || '—' }}</div>
          <div class="stat-l">hour</div>
        </div>
        <div class="stat-card">
          <div class="stat-v" style="font-size: 14px">{{ detail.schema_hour || '—' }}</div>
          <div class="stat-l">schema_hour</div>
        </div>
      </div>
      <p class="hint">run_id {{ detail.run_id }} · 类型 {{ detail.run_kind }} · try {{ detail.try_number ?? '—' }} / {{ detail.max_tries ?? '—' }}</p>
      <p v-if="detail.retries_exhausted" class="st-warn">该 run 的 try 次数已用尽配置的失败重跑。</p>
      <p v-else-if="detail.state === 'failed'" class="hint">失败重跑由 Airflow 按任务配置自动执行。</p>
      <a-table
        :data-source="detail.tasks || []"
        row-key="task_id"
        size="small"
        :pagination="tablePagination()"
        :columns="[
          { title: 'task_id', dataIndex: 'task_id' },
          { title: '状态', key: 'st', width: 100 },
          { title: 'try', dataIndex: 'try_number', width: 60 },
          { title: '开始', dataIndex: 'started_at', width: 170 },
          { title: '结束', dataIndex: 'ended_at', width: 170 },
          { title: '日志', key: 'log', width: 80 },
        ]"
      >
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'st'"><StatusTag :value="record.state" /></template>
          <template v-else-if="column.dataIndex === 'started_at'">{{ formatUtc(record.started_at) }}</template>
          <template v-else-if="column.dataIndex === 'ended_at'">{{ formatUtc(record.ended_at) }}</template>
          <template v-else-if="column.key === 'log'">
            <a v-if="record.log_url" :href="record.log_url" target="_blank" rel="noreferrer">日志</a>
            <span v-else>—</span>
          </template>
        </template>
      </a-table>
      <div v-for="task in failedTasks(detail.tasks)" :key="task.task_id" class="alert" style="margin-top: 8px">
        {{ task.task_id }}：{{ task.error || '失败' }}
      </div>
    </template>
  </div>
</template>
