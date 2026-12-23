<script setup lang="ts">
/**
 * JDBC 立即抽取：按任务频率选择责任分区，确认后只触发抽取 DAG。
 */
import { computed, ref, watch } from 'vue'
import { message, Modal } from 'ant-design-vue'
import { extractJob } from '@/api/index'
import type { Job } from '@/api/types'
import { handleApiError } from '@/utils/error'
import { mondayYmd, previousPartitionKey } from '@/utils/jobs'
import { HOURS_24 } from '@/utils/time'

const props = defineProps<{
  open: boolean
  job: Job | null
  timezone: string
}>()

const emit = defineEmits<{
  'update:open': [value: boolean]
  done: []
}>()

const date = ref('')
const hour = ref('00')
const submitting = ref(false)

const frequency = computed(() => props.job?.schedule?.frequency || 'hourly')
const datePickerType = computed(() => (frequency.value === 'monthly' ? 'month' : 'date'))
const dateValueFormat = computed(() => (frequency.value === 'monthly' ? 'YYYY-MM' : 'YYYY-MM-DD'))

function applyDefault() {
  const key = previousPartitionKey(frequency.value, props.timezone || 'UTC')
  if (frequency.value === 'hourly') {
    date.value = `${key.slice(0, 4)}-${key.slice(4, 6)}-${key.slice(6, 8)}`
    hour.value = key.slice(8, 10) || '00'
    return
  }
  if (frequency.value === 'monthly') {
    date.value = `${key.slice(0, 4)}-${key.slice(4, 6)}`
    return
  }
  date.value = `${key.slice(0, 4)}-${key.slice(4, 6)}-${key.slice(6, 8)}`
}

function selectedPartitionKey(): string {
  if (!date.value) return ''
  if (frequency.value === 'monthly') return date.value.replace('-', '')
  if (frequency.value === 'hourly') {
    if (!hour.value) return ''
    return `${date.value.replace(/-/g, '')}${hour.value}`
  }
  if (frequency.value === 'weekly') return mondayYmd(date.value).replace(/-/g, '')
  return date.value.replace(/-/g, '')
}

watch(
  () => props.open,
  (open) => {
    if (open) applyDefault()
  },
)

function close() {
  emit('update:open', false)
}

async function submit() {
  const partitionKey = selectedPartitionKey()
  if (!partitionKey || !props.job) {
    message.error('请选择责任分区')
    return
  }
  submitting.value = true
  try {
    await extractJob(props.job.job_id, partitionKey)
    message.success('已触发抽取')
    emit('done')
    close()
  } catch (e) {
    handleApiError(e, '立即抽取失败')
  } finally {
    submitting.value = false
  }
}

function confirmSubmit() {
  const partitionKey = selectedPartitionKey()
  if (!partitionKey) {
    message.error('请选择责任分区')
    return
  }
  Modal.confirm({
    title: '立即抽取',
    content: `将触发抽取 DAG，责任分区 ${partitionKey}。`,
    okText: '确认',
    async onOk() {
      await submit()
    },
  })
}
</script>

<template>
  <a-modal
    :open="open"
    title="立即抽取"
    ok-text="确认"
    :confirm-loading="submitting"
    destroy-on-close
    @cancel="close"
    @ok="confirmSubmit"
  >
    <div class="form-grid">
      <div class="f">
        <span>责任日期</span>
        <a-date-picker
          :value="date || undefined"
          :picker="datePickerType"
          :value-format="dateValueFormat"
          style="width: 100%"
          @update:value="(v: unknown) => (date = typeof v === 'string' ? v : '')"
        />
      </div>
      <div v-if="frequency === 'hourly'" class="f">
        <span>责任小时</span>
        <a-select v-model:value="hour" style="width: 100%">
          <a-select-option v-for="h in HOURS_24" :key="h" :value="h">{{ h }}:00</a-select-option>
        </a-select>
      </div>
    </div>
    <p v-if="frequency === 'weekly'" class="hint">周分区键为所选日期所在周的周一。</p>
  </a-modal>
</template>
