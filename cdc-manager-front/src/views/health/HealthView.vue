<script setup lang="ts">
import { ref, onMounted } from 'vue'
import { getHealth } from '@/api/index'
import type { HealthResult } from '@/api/types'
import { useAppStore } from '@/stores/app'
import { handleApiError } from '@/utils/error'
import { setDisplayTimezone } from '@/utils/time'

const app = useAppStore()
const data = ref<HealthResult | null>(null)
const loading = ref(false)

async function load() {
  loading.value = true
  try {
    data.value = await getHealth()
    if (data.value.timezone) {
      app.timezone = data.value.timezone
      setDisplayTimezone(data.value.timezone)
    }
    if (data.value.starrocks_db) app.warehouseDb = data.value.starrocks_db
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
    <div class="crumb">数据集成 / CDC / 服务健康</div>
    <h1 style="margin: 0 0 12px; font-size: 22px; font-weight: 700">服务健康</h1>
    <div v-if="loading" style="padding: 40px; text-align: center"><a-spin /></div>
    <template v-else-if="data">
      <div style="display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; margin-bottom: 16px">
        <div class="stat-card">
          <div class="stat-v st-ok">{{ data.status }}</div>
          <div class="stat-l">GET /health status</div>
        </div>
        <div class="stat-card">
          <div class="stat-v" style="font-size: 14px">{{ data.timezone }}</div>
          <div class="stat-l">GET /health timezone</div>
        </div>
        <div class="stat-card">
          <div class="stat-v">30s</div>
          <div class="stat-l">Connector status 循环（服务配置）</div>
        </div>
        <div class="stat-card">
          <div class="stat-v" style="font-size: 14px">{{ data.starrocks_db || app.warehouseDb }}</div>
          <div class="stat-l">ODS（Binlog） 同库</div>
        </div>
      </div>
    </template>
  </div>
</template>
