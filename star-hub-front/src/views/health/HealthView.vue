<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { getHealth } from '@/api/index'
import type { HealthResult } from '@/api/types'
import { useAppStore } from '@/stores/app'
import { handleApiError } from '@/utils/error'
import { setDisplayTimezone } from '@/utils/time'

const app = useAppStore()
const data = ref<HealthResult | null>(null)
const loading = ref(false)

const extraCards = computed(() => {
  const h = data.value
  if (!h) return []
  const cards: { key: string; label: string; value: string }[] = []
  if (h.airflow != null) cards.push({ key: 'airflow', label: 'Airflow', value: String(h.airflow) })
  if (h.s3 != null) cards.push({ key: 's3', label: 'S3', value: String(h.s3) })
  if (h.databricks != null) cards.push({ key: 'databricks', label: 'Databricks', value: String(h.databricks) })
  return cards
})

async function load() {
  loading.value = true
  try {
    data.value = await getHealth()
    if (data.value.timezone) {
      app.timezone = data.value.timezone
      setDisplayTimezone(data.value.timezone)
    }
    if (data.value.region) app.region = data.value.region
    if (data.value.env) app.env = data.value.env
  } catch (e) {
    handleApiError(e, '探活失败')
  } finally {
    loading.value = false
  }
}
onMounted(load)
</script>

<template>
  <div>
    <div class="crumb">数据集成 / 系统 / 服务健康</div>
    <h1 style="margin: 0 0 12px; font-size: 22px; font-weight: 700">服务健康</h1>
    <div v-if="loading" style="padding: 40px; text-align: center"><a-spin /></div>
    <template v-else-if="data">
      <div style="display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; margin-bottom: 16px">
        <div class="stat-card">
          <div class="stat-v st-ok">{{ data.status }}</div>
          <div class="stat-l">status</div>
        </div>
        <div class="stat-card">
          <div class="stat-v" style="font-size: 14px">{{ data.region || '—' }}</div>
          <div class="stat-l">region</div>
        </div>
        <div class="stat-card">
          <div class="stat-v" style="font-size: 14px">{{ data.env || '—' }}</div>
          <div class="stat-l">env</div>
        </div>
        <div class="stat-card">
          <div class="stat-v" style="font-size: 14px">{{ data.timezone }}</div>
          <div class="stat-l">timezone</div>
        </div>
        <div class="stat-card">
          <div class="stat-v">{{ data.connector_loop_sec ? `${data.connector_loop_sec}s` : '30s' }}</div>
          <div class="stat-l">Connector status 循环</div>
        </div>
        <div v-for="card in extraCards" :key="card.key" class="stat-card">
          <div class="stat-v" style="font-size: 14px">{{ card.value }}</div>
          <div class="stat-l">{{ card.label }}</div>
        </div>
      </div>
    </template>
  </div>
</template>
