<script setup lang="ts">
defineProps<{
  path?: string | null
}>()
</script>

<template>
  <div class="mono" style="white-space: pre-wrap; word-break: break-all; line-height: 1.5">
    {{ path || '—' }}
  </div>
</template>
