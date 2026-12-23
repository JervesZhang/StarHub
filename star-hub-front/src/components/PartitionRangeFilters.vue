<script setup lang="ts">
import { computed } from 'vue'
import HourRangeFilters from '@/components/HourRangeFilters.vue'
import type { ScheduleFrequency } from '@/api/types'

const props = defineProps<{
  frequency: ScheduleFrequency | string
  tzLabel: string
}>()

const fromDate = defineModel<string>('fromDate', { default: '' })
const fromHour = defineModel<string>('fromHour', { default: '00' })
const toDate = defineModel<string>('toDate', { default: '' })
const toHour = defineModel<string>('toHour', { default: '23' })
const fromMonth = defineModel<string>('fromMonth', { default: '' })
const toMonth = defineModel<string>('toMonth', { default: '' })

const hourly = computed(() => props.frequency === 'hourly' || !props.frequency)
const monthly = computed(() => props.frequency === 'monthly')
</script>

<template>
  <HourRangeFilters
    v-if="hourly"
    v-model:from-date="fromDate"
    v-model:from-hour="fromHour"
    v-model:to-date="toDate"
    v-model:to-hour="toHour"
    :tz-label="tzLabel"
  />
  <template v-else-if="monthly">
    <div class="f">
      <span>开始 {{ tzLabel }}</span>
      <a-date-picker
        :value="fromMonth || undefined"
        picker="month"
        value-format="YYYY-MM"
        allow-clear
        style="width: 148px"
        @update:value="(v: unknown) => (fromMonth = typeof v === 'string' ? v : '')"
      />
    </div>
    <div class="f">
      <span>结束 {{ tzLabel }}</span>
      <a-date-picker
        :value="toMonth || undefined"
        picker="month"
        value-format="YYYY-MM"
        allow-clear
        style="width: 148px"
        @update:value="(v: unknown) => (toMonth = typeof v === 'string' ? v : '')"
      />
    </div>
  </template>
  <template v-else>
    <div class="f">
      <span>开始 {{ tzLabel }}</span>
      <a-date-picker
        :value="fromDate || undefined"
        value-format="YYYY-MM-DD"
        allow-clear
        style="width: 148px"
        @update:value="(v: unknown) => (fromDate = typeof v === 'string' ? v : '')"
      />
    </div>
    <div class="f">
      <span>结束 {{ tzLabel }}</span>
      <a-date-picker
        :value="toDate || undefined"
        value-format="YYYY-MM-DD"
        allow-clear
        style="width: 148px"
        @update:value="(v: unknown) => (toDate = typeof v === 'string' ? v : '')"
      />
    </div>
  </template>
</template>
