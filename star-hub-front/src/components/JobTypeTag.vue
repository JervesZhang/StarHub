<script setup lang="ts">
import { computed } from 'vue'
import { INGEST_TYPE_LABEL } from '@/utils/jobs'
import type { IngestType } from '@/api/types'

const props = defineProps<{
  type?: IngestType | string | null
}>()

const label = computed(() => INGEST_TYPE_LABEL[(props.type || '') as IngestType] || props.type || '—')
</script>

<template>
  <a-tag>{{ label }}</a-tag>
</template>
