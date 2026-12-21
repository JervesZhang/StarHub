<script setup lang="ts">
import type { DataphinConsole, DataphinTask } from '@/api/types'
import { readinessLabel } from '@/utils/dataphin'
import DataphinTaskActions from '@/components/DataphinTaskActions.vue'

const props = defineProps<{
  task?: DataphinTask | null
  console?: DataphinConsole | null
  instance: string
  schema: string
  table: string
  mode: string
  resourcePrefix?: string
}>()

const emit = defineEmits<{
  changed: [task?: DataphinTask]
}>()
</script>

<template>
  <span class="ready-cell">
    <span :class="readinessLabel(task)[1]">{{ readinessLabel(task)[0] }}</span>
    <DataphinTaskActions
      :task="task"
      :console="props.console"
      :instance="instance"
      :schema="schema"
      :table="table"
      :mode="mode"
      :resource-prefix="props.resourcePrefix"
      @changed="emit('changed', $event)"
    />
  </span>
</template>

<style scoped>
.ready-cell {
  display: inline-grid;
  grid-template-columns: 3.5em auto;
  column-gap: 8px;
  align-items: center;
  white-space: nowrap;
}
</style>
