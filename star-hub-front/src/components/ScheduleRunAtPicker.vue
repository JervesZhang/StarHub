<script setup lang="ts">
import type { Dayjs } from 'dayjs'

/**
 * 调度运行时间控件。
 * hourly 提交分钟 `mm`；其它频率提交 `HH:mm`。
 */
const props = withDefaults(
  defineProps<{
    modelValue: string
    hourly?: boolean
  }>(),
  { hourly: false },
)

const emit = defineEmits<{
  'update:modelValue': [string]
  change: []
}>()

const HOUR_MINUTE_RE = /^\d{2}:\d{2}$/
const MINUTE_RE = /^\d{1,2}$/

function pad2(n: number): string {
  return String(n).padStart(2, '0')
}

function normalizeMinute(raw: string): string {
  const text = String(raw || '').trim()
  const minuteText = text.includes(':') ? text.split(':')[1] || '' : text
  if (!MINUTE_RE.test(minuteText)) return '05'
  const minute = Number.parseInt(minuteText, 10)
  if (!Number.isFinite(minute) || minute < 0 || minute > 59) return '05'
  return pad2(minute)
}

function normalizeClock(raw: string): string {
  const text = String(raw || '').trim()
  if (HOUR_MINUTE_RE.test(text)) return text
  return '01:00'
}

const pickerValue = computed(() => (props.hourly ? normalizeMinute(props.modelValue) : normalizeClock(props.modelValue)))

function pickerText(value: string | Dayjs | null): string {
  if (!value) return ''
  if (typeof value === 'string') return value
  return props.hourly ? value.format('mm') : value.format('HH:mm')
}

function onUpdate(value: string | Dayjs | null) {
  const text = pickerText(value)
  if (!text) return
  emit('update:modelValue', props.hourly ? normalizeMinute(text) : normalizeClock(text))
  emit('change')
}
</script>

<template>
  <a-time-picker
    :value="pickerValue"
    :format="hourly ? 'mm' : 'HH:mm'"
    :value-format="hourly ? 'mm' : 'HH:mm'"
    :allow-clear="false"
    :show-now="false"
    :need-confirm="false"
    :placeholder="hourly ? '分钟' : 'HH:mm'"
    style="width: 120px"
    @update:value="onUpdate"
  />
</template>
