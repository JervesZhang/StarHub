<script setup lang="ts">
import { computed } from 'vue'
import { runCls } from '@/utils/status'

const props = defineProps<{
  value?: string | null
}>()

const label = computed(() => props.value || '未知')
const cls = computed(() => runCls(label.value))
</script>

<template>
  <span :class="cls">{{ label }}</span>
</template>
