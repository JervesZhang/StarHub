<script setup lang="ts">
import { ref, computed, onMounted, watch } from 'vue'
import { useRouter } from 'vue-router'
import { message } from 'ant-design-vue'
import { getConnector, updateConnectorConfig } from '@/api/index'
import type { Connector } from '@/api/types'
import { useAppStore } from '@/stores/app'
import { CONNECTOR_STATE_LABEL, connectorLanding, connectorRun, connectorRunState, landCls, mergeConnector } from '@/utils/status'
import { formatUtc } from '@/utils/time'
import { handleApiError, parseJsonObject, withCatalogLoad } from '@/utils/error'
import ConnectorActions from '@/components/ConnectorActions.vue'

const props = defineProps<{ name: string }>()
const router = useRouter()
const app = useAppStore()

const conn = ref<Connector | null>(null)
const loading = ref(false)
const cfgEditOpen = ref(false)
const cfgJson = ref('')
const saving = ref(false)

async function load() {
  loading.value = true
  try {
    await withCatalogLoad(() => app.loadCatalog())
    conn.value = await getConnector(props.name)
  } catch (e) {
    conn.value = null
    handleApiError(e, '加载 Connector 失败')
  } finally {
    loading.value = false
  }
}
watch(() => props.name, load)
onMounted(load)

const runLabel = computed(() => (conn.value ? connectorRun(conn.value)[0] : ''))
const runCls = computed(() => (conn.value ? connectorRun(conn.value)[1] : ''))
const landing = computed(() => (conn.value ? connectorLanding(conn.value, app.inventory) : '—'))
const runState = computed(() => (conn.value ? connectorRunState(conn.value) : ''))
const errorText = computed(() => {
  if (!conn.value) return ''
  const trace = conn.value.status?.error_trace || ''
  const httpErr = conn.value.status?.http_error || ''
  if (runState.value !== 'FAILED' && !trace) return ''
  return trace || httpErr
})

function openCfgEdit() {
  cfgJson.value = JSON.stringify(conn.value?.config ?? {}, null, 2)
  cfgEditOpen.value = true
}

async function submitCfg() {
  if (cfgJson.value.includes('***')) {
    message.error('禁止把脱敏 *** 提交回去')
    return
  }
  const parsed = parseJsonObject(cfgJson.value)
  if (!parsed) {
    message.error('JSON 必须是对象')
    return
  }
  saving.value = true
  try {
    await updateConnectorConfig(props.name, parsed)
    message.success('配置已 PUT 到 Connect')
    cfgEditOpen.value = false
    load()
  } catch (e) {
    handleApiError(e, '更新配置失败')
  } finally {
    saving.value = false
  }
}

function copyError() {
  const text = errorText.value
  if (!text) return
  void window.navigator.clipboard.writeText(text).then(
    () => message.success('已复制'),
    () => message.error('复制失败'),
  )
}

function onConnectorChanged(updated: Connector) {
  if (!conn.value) {
    conn.value = updated
    return
  }
  conn.value = mergeConnector(conn.value, updated)
}
</script>

<template>
  <div v-if="loading" style="padding: 40px; text-align: center"><a-spin /></div>

  <div v-else-if="!conn">
    <a-result status="404" title="Connector 不存在">
      <template #extra>
        <a-button type="primary" @click="router.push('/connectors')">返回列表</a-button>
      </template>
    </a-result>
  </div>

  <div v-else>
    <div class="crumb">数据集成 / 运行 / CDC Connector / {{ name }}</div>
    <div class="page-h" style="flex-wrap: wrap">
      <h1 class="mono" style="font-size: 18px">{{ name }}</h1>
      <div style="flex: 1" />
      <ConnectorActions
        :connector="conn"
        mode="buttons"
        @changed="onConnectorChanged"
        @deleted="router.push('/connectors')"
      />
    </div>
    <div class="hint" style="margin-bottom: 12px">
      role={{ conn.role }} ·
      {{
        conn.role === 'schema_sink'
          ? '全局复用 kafka2s3-schema_changes'
          : `${conn.instance_name}${conn.schema_name ? '.' + conn.schema_name : ''}`
      }}
      · desired={{ CONNECTOR_STATE_LABEL[conn.desired_state] || conn.desired_state }} · 优先停用库而非删除 Connector
    </div>

    <div style="display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; margin-bottom: 16px">
      <div class="stat-card">
        <div class="stat-v" :class="runCls">{{ runLabel }}</div>
        <div class="stat-l">实际态</div>
      </div>
      <div class="stat-card">
        <div class="stat-v mono" style="font-size: 13px">{{ conn.status?.worker_id || '—' }}</div>
        <div class="stat-l">worker_id</div>
      </div>
      <div class="stat-card">
        <div class="stat-v" style="font-size: 13px">{{ formatUtc(conn.status?.checked_at) }}</div>
        <div class="stat-l">checked_at</div>
      </div>
      <div class="stat-card">
        <div class="stat-v" :class="landCls(landing)">{{ landing }}</div>
        <div class="stat-l">库级落地</div>
      </div>
    </div>

    <a-card v-if="errorText" style="margin-bottom: 12px" size="small" title="error_trace">
      <pre class="pre">{{ errorText }}</pre>
      <a-button v-resource="'button.connector.error_copy'" size="small" style="margin-top: 8px" @click="copyError">复制</a-button>
    </a-card>

    <a-card size="small" style="margin-bottom: 12px">
      <template #title>
        配置（脱敏只读）
        <a-button v-resource="'button.connector.update'" size="small" style="margin-left: 8px" @click="openCfgEdit">编辑配置</a-button>
      </template>
      <pre class="pre">{{ JSON.stringify(conn.config, null, 2) }}</pre>
      <p class="hint">禁止把 *** 提交回去。secret 留空=不修改。</p>
    </a-card>

    <a-button
      v-if="conn.role !== 'schema_sink' && conn.schema_name"
      v-resource="'button.connector.task_detail'"
      @click="router.push(`/jobs/${encodeURIComponent(`${conn.instance_name}.${conn.schema_name}`)}`)"
      >打开接入详情</a-button
    >

    <ResizableDrawer v-model:open="cfgEditOpen" title="编辑配置" :width="640" destroy-on-close>
      <p class="hint">PUT /connectors/{{ name }}/config。secret 键留空表示不修改。禁止提交 ***</p>
      <a-textarea v-model:value="cfgJson" :rows="16" style="font-family: monospace; font-size: 12px" />
      <template #footer>
        <a-space style="justify-content: flex-end; width: 100%">
          <a-button @click="cfgEditOpen = false">取消</a-button>
          <a-button v-resource="'button.connector.update'" type="primary" :loading="saving" @click="submitCfg">确认 PUT</a-button>
        </a-space>
      </template>
    </ResizableDrawer>
  </div>
</template>
