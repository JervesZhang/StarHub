<script setup lang="ts">
import { onMounted, reactive, ref } from 'vue'
import { message } from 'ant-design-vue'
import { getSqlEngine, probeSqlEngine, saveSqlEngine } from '@/api/index'
import type { SqlEngineConfig } from '@/api/types'
import { handleApiError } from '@/utils/error'
import { omitSecrets } from '@/utils/jobs'

const loading = ref(false)
const saving = ref(false)
const probing = ref(false)
const configured = ref(true)
const form = reactive({
  engine_type: 'databricks_warehouse',
  workspace_url: '',
  warehouse_id: '',
  token: '',
})

function apply(cfg: SqlEngineConfig) {
  form.engine_type = cfg.engine_type || 'databricks_warehouse'
  form.workspace_url = cfg.workspace_url || ''
  form.warehouse_id = cfg.warehouse_id || ''
  form.token = ''
  configured.value = cfg.configured !== false && !!cfg.workspace_url && !!cfg.warehouse_id
}

async function load() {
  loading.value = true
  try {
    apply(await getSqlEngine())
  } catch (e) {
    configured.value = false
    handleApiError(e, '加载湖仓引擎失败')
  } finally {
    loading.value = false
  }
}

onMounted(load)

async function save() {
  if (!form.workspace_url || !form.warehouse_id) {
    message.warning('Workspace URL 与 Warehouse ID 必填')
    return
  }
  saving.value = true
  try {
    const body = omitSecrets(
      {
        engine_type: 'databricks_warehouse',
        workspace_url: form.workspace_url,
        warehouse_id: form.warehouse_id,
        token: form.token,
      },
      ['token'],
    )
    apply(await saveSqlEngine(body as { workspace_url: string; warehouse_id: string; token?: string; engine_type?: string }))
    message.success('已保存')
  } catch (e) {
    handleApiError(e, '保存湖仓引擎失败')
  } finally {
    saving.value = false
  }
}

async function probe() {
  probing.value = true
  try {
    await probeSqlEngine()
    message.success('探测成功')
  } catch (e) {
    handleApiError(e, '探测失败')
  } finally {
    probing.value = false
  }
}
</script>

<template>
  <div>
    <div class="crumb">数据集成 / 系统 / 湖仓引擎</div>
    <div class="page-h">
      <h1>湖仓引擎</h1>
      <div style="flex: 1" />
      <a-button :loading="probing" @click="probe">探测</a-button>
      <a-button type="primary" :loading="saving" @click="save">保存</a-button>
    </div>
    <a-alert v-if="!configured" type="warning" show-icon message="湖仓引擎未配置" style="margin-bottom: 12px" />
    <div v-if="loading" style="padding: 40px; text-align: center"><a-spin /></div>
    <div v-else class="form-grid">
      <div class="f"><span>引擎类型</span><a-input value="databricks_warehouse" disabled /></div>
      <div class="f"><span>Workspace URL</span><a-input v-model:value="form.workspace_url" /></div>
      <div class="f"><span>Warehouse ID</span><a-input v-model:value="form.warehouse_id" /></div>
      <div class="f"><span>Token</span><a-input-password v-model:value="form.token" placeholder="留空表示不修改" /></div>
    </div>
  </div>
</template>
