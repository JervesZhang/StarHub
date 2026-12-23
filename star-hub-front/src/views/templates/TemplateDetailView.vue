<script setup lang="ts">
import { ref, onMounted, watch } from 'vue'
import { useRouter } from 'vue-router'
import { message } from 'ant-design-vue'
import { getTemplate, updateTemplate, deleteTemplate } from '@/api/index'
import type { Template } from '@/api/types'
import { confirmText, handleApiError, parseJsonObject } from '@/utils/error'

const props = defineProps<{ name: string }>()
const router = useRouter()
const tpl = ref<Template | null>(null)
const loading = ref(false)
const editOpen = ref(false)
const saving = ref(false)
const cfgJson = ref('')
const remark = ref('')
const pattern = ref('')

async function load() {
  loading.value = true
  try {
    tpl.value = await getTemplate(props.name)
  } catch (e) {
    tpl.value = null
    handleApiError(e, '加载模板失败')
  } finally {
    loading.value = false
  }
}
watch(() => props.name, load)
onMounted(load)

function openEdit() {
  cfgJson.value = JSON.stringify(tpl.value?.config ?? {}, null, 2)
  remark.value = tpl.value?.remark ?? ''
  pattern.value = tpl.value?.name_pattern ?? ''
  editOpen.value = true
}

async function submitEdit() {
  if (cfgJson.value.includes('***')) {
    message.error('禁止把脱敏 *** 提交回去')
    return
  }
  const cfg = parseJsonObject(cfgJson.value)
  if (!cfg) {
    message.error('JSON 必须是对象')
    return
  }
  saving.value = true
  try {
    await updateTemplate(props.name, { config: cfg, remark: remark.value, name_pattern: pattern.value })
    message.success('模板已 PUT · 只影响此后新建接入')
    editOpen.value = false
    load()
  } catch (e) {
    handleApiError(e, '更新模板失败')
  } finally {
    saving.value = false
  }
}

async function confirmDel() {
  if (!tpl.value || tpl.value.system) return
  const ok = await confirmText('删除模板', '须输入模板名确认删除', '删除', props.name)
  if (!ok) return
  try {
    await deleteTemplate(props.name)
    message.success('已删除')
    router.push('/templates')
  } catch (e) {
    handleApiError(e, '删除失败')
  }
}
</script>

<template>
  <div v-if="loading" style="padding: 40px; text-align: center"><a-spin /></div>
  <div v-else-if="!tpl">
    <a-result status="404" title="模板不存在">
      <template #extra><a-button type="primary" @click="router.push('/templates')">返回</a-button></template>
    </a-result>
  </div>
  <div v-else>
    <div class="crumb">数据集成 / 系统 / CDC Connector 模板 / {{ tpl.name }}</div>
    <div class="page-h">
      <h1 class="mono" style="font-size: 18px">{{ tpl.name }}</h1>
      <div style="flex: 1" />
      <a-button v-resource="'button.template.update'" type="primary" @click="openEdit">编辑</a-button>
      <a-button v-if="!tpl.system" v-resource="'button.template.delete'" danger @click="confirmDel">删除</a-button>
    </div>
    <div class="hint" style="margin-bottom: 12px">
      {{ tpl.system ? '系统模板 · role 固定不可改 · 禁删' : '自定义模板 · 接入路径不使用' }} · role={{ tpl.role }}
    </div>
    <a-card title="配置" size="small">
      <p class="hint">保存后只影响此后新建接入；已存在 Connector 不会自动重渲染。</p>
      <pre class="pre">{{ JSON.stringify(tpl.config, null, 2) }}</pre>
    </a-card>

    <ResizableDrawer v-model:open="editOpen" :title="`编辑模板 · ${tpl.name}`" :width="640">
      <p class="hint">{{ tpl.system ? '系统行 role 固定。' : '自定义模板不参与新建接入。' }} secret 只允许 ${placeholder}。禁止 ***</p>
      <div class="f" style="margin-bottom: 12px">
        <span>name_pattern</span>
        <a-input v-model:value="pattern" />
      </div>
      <div class="f" style="margin-bottom: 12px">
        <span>remark</span>
        <a-input v-model:value="remark" />
      </div>
      <a-textarea v-model:value="cfgJson" :rows="16" style="font-family: monospace; font-size: 12px" />
      <template #footer>
        <a-space style="justify-content: flex-end; width: 100%">
          <a-button @click="editOpen = false">取消</a-button>
          <a-button v-resource="'button.template.update'" type="primary" :loading="saving" @click="submitEdit">确认 PUT</a-button>
        </a-space>
      </template>
    </ResizableDrawer>
  </div>
</template>
