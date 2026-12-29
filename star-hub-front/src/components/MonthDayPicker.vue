<script setup lang="ts">
import type { MonthDayMode } from '@/api/types'

const day = defineModel<number>({ required: true })
const mode = defineModel<MonthDayMode>('mode', { required: true })
</script>

<template>
  <a-space wrap>
    <a-select v-model:value="mode" style="width: 150px"
      :options="[{ value: 'day', label: '每月第 N 日' }, { value: 'from_end', label: '倒数第 N 天' }]" />
    <a-input-number v-model:value="day" :min="1" :max="27" :precision="0" />
    <span v-if="mode === 'from_end'" class="hint">倒数第 1 天为月末</span>
  </a-space>
</template>
