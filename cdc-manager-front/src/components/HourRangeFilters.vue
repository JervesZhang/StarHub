<script setup lang="ts">
import { HOURS_24 } from '@/utils/time'

defineProps<{
  tzLabel: string
}>()

const fromDate = defineModel<string>('fromDate', { default: '' })
const fromHour = defineModel<string>('fromHour', { default: '00' })
const toDate = defineModel<string>('toDate', { default: '' })
const toHour = defineModel<string>('toHour', { default: '23' })
</script>

<template>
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
    <span>开始小时</span>
    <a-select v-model:value="fromHour" style="width: 100px">
      <a-select-option v-for="h in HOURS_24" :key="h" :value="h">{{ h }}:00</a-select-option>
    </a-select>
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
  <div class="f">
    <span>结束小时</span>
    <a-select v-model:value="toHour" style="width: 100px">
      <a-select-option v-for="h in HOURS_24" :key="h" :value="h">{{ h }}:00</a-select-option>
    </a-select>
  </div>
</template>
