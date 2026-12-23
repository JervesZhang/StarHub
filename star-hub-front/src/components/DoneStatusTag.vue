<script setup lang="ts">
import { computed } from 'vue'

const props = defineProps<{
  status?: string | null
}>()

const MAP: Record<string, { text: string; cls: string }> = {
  valid: { text: 'done 有效', cls: 'st-ok' },
  empty_valid: { text: '空分区完成', cls: 'st-ok' },
  waiting: { text: '等待 done', cls: 'st-info' },
  missing: { text: '超时缺失', cls: 'st-warn' },
  invalid: { text: '校验失败', cls: 'st-warn' },
  not_applicable: { text: '无责任分区', cls: 'st-muted' },
}

const item = computed(() => MAP[props.status || ''] || { text: props.status || '—', cls: 'st-muted' })
</script>

<template>
  <span :class="item.cls">{{ item.text }}</span>
</template>
