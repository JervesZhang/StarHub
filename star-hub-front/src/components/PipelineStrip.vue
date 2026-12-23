<script setup lang="ts">
import StatusTag from '@/components/StatusTag.vue'
import DoneStatusTag from '@/components/DoneStatusTag.vue'

export interface PipelineStep {
  key: string
  label: string
  status?: string | null
  done?: boolean
}

defineProps<{
  steps: PipelineStep[]
}>()
</script>

<template>
  <div class="pipe">
    <div v-for="step in steps" :key="step.key" class="pipe-step">
      <div class="k">{{ step.label }}</div>
      <DoneStatusTag v-if="step.done" :status="step.status" />
      <StatusTag v-else :value="step.status" />
    </div>
  </div>
</template>

<style scoped>
.pipe {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(120px, 1fr));
  gap: 8px;
  margin: 12px 0;
}
.pipe-step {
  border: 1px solid var(--line);
  background: #fff;
  padding: 10px 12px;
  min-height: 64px;
}
.k {
  font-size: 12px;
  color: var(--muted);
  margin-bottom: 4px;
}
</style>
