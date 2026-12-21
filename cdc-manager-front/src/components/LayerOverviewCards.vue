<script setup lang="ts">
import { computed } from 'vue'
import type { LoadLayerBucket } from '@/api/types'

const props = withDefaults(
  defineProps<{
    ods?: LoadLayerBucket | null
    dwd?: LoadLayerBucket | null
  }>(),
  {},
)

const layers = computed(() => [
  { label: 'ODS（Binlog）', bucket: props.ods },
  { label: 'ODS（数仓）', bucket: props.dwd },
])

function done(b?: LoadLayerBucket | null): number {
  return b ? b.ok + b.skipped : 0
}

function cardClass(b?: LoadLayerBucket | null) {
  const n = b?.enabled ?? 0
  const d = done(b)
  if (n && d === n) return 'st-ok'
  if (d) return 'st-info'
  return 'st-muted'
}

function mainText(b?: LoadLayerBucket | null) {
  return b ? `${done(b)} / ${b.enabled}` : '—'
}
</script>

<template>
  <div v-for="l in layers" :key="l.label" class="stat-card">
    <div class="stat-v" :class="cardClass(l.bucket)">{{ mainText(l.bucket) }}</div>
    <div class="stat-l">上一小时 {{ l.label }}</div>
    <div v-if="l.bucket" class="stat-brk">
      ok <b>{{ l.bucket.ok }}</b> · failed
      <b :class="l.bucket.failed ? 'st-warn' : ''">{{ l.bucket.failed }}</b> · skipped
      <b :class="l.bucket.skipped ? 'st-info' : ''">{{ l.bucket.skipped }}</b> · total
      <b>{{ l.bucket.total }}</b> · enabled <b>{{ l.bucket.enabled }}</b>
    </div>
    <div v-else class="stat-brk">—</div>
  </div>
</template>

<style scoped>
.stat-brk {
  font-size: 11px;
  color: var(--muted);
  margin-top: 5px;
  line-height: 1.6;
}
.stat-brk b {
  font-weight: 650;
}
</style>
