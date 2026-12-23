<script setup lang="ts">
import { CLASSIFY_LEVEL_HINT, CLASSIFY_LEVELS } from '@/utils/jobs'

defineProps<{
  disabled?: boolean
  placeholder?: string
}>()

const model = defineModel<string | undefined>({ default: undefined })
</script>

<template>
  <a-select
    v-model:value="model"
    :disabled="disabled"
    :placeholder="placeholder || '选择分级'"
    allow-clear
    style="width: 140px"
  >
    <a-select-option v-for="lv in CLASSIFY_LEVELS" :key="lv" :value="lv">
      {{ lv }} {{ CLASSIFY_LEVEL_HINT[lv] }}
    </a-select-option>
  </a-select>
</template>
