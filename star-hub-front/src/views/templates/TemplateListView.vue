<script setup lang="ts">
import { ref, reactive, onMounted } from 'vue'
import { useRouter } from 'vue-router'
import { message } from 'ant-design-vue'
import { getTemplates, createTemplate, deleteTemplate } from '@/api/index'
import type { ConnectorRole, Template } from '@/api/types'
import { formatUtc } from '@/utils/time'
import { confirmText, handleApiError, parseJsonObject } from '@/utils/error'
import { tablePagination } from '@/utils/pagination'

const router = useRouter()
const rows = ref<Template[]>([])
const loading = ref(false)

async function load() {
  loading.value = true
  try {
    rows.value = await getTemplates()
  } catch (e) {
    handleApiError(e, '加载模板失败')
  } finally {
    loading.value = false
  }
}
onMounted(load)

const createOpen = ref(false)
const saving = ref(false)
const form = reactive({ name: '', role: 'source' as ConnectorRole, name_pattern: '', remark: '', config: '{\n  \n}' })

function openCreate() {
  Object.assign(form, { name: '', role: 'source', name_pattern: '', remark: '', config: '{\n  \n}' })
  createOpen.value = true
}

async function submitCreate() {
  if (!/^[A-Za-z0-9_]+$/.test(form.name)) {
    message.error('name 仅字母数字下划线')
    return
  }
  if (form.config.includes('***')) {
    message.error('禁止把脱敏 *** 提交回去')
    return
  }
  const cfg = parseJsonObject(form.config)
  if (!cfg) {
    message.error('config 必须是 JSON 对象')
    return
  }
  saving.value = true
  try {
    await createTemplate({
      name: form.name,
      role: form.role,
      name_pattern: form.name_pattern,
      remark: form.remark,
      config: cfg,
    })
    message.success('已创建模板（自定义模板不参与新建接入）')
    createOpen.value = false
    load()
  } catch (e) {
    handleApiError(e, '创建模板失败')
  } finally {
    saving.value = false
  }
}

async function confirmDel(t: Template) {
  if (t.system) return
  const ok = await confirmText('删除模板', `须输入模板名确认删除 ${t.name}`, '删除', t.name)
  if (!ok) return
  try {
    await deleteTemplate(t.name)
    message.success('已删除')
    load()
  } catch (e) {
    handleApiError(e, '删除模板失败')
  }
}
</script>

<template>
  <div>
    <div class="crumb">数据集成 / 系统 / CDC Connector 模板</div>
    <div class="page-h">
      <h1>CDC Connector 模板</h1>
      <div style="flex: 1" />
      <a-button v-resource="'button.template.create'" type="primary" @click="openCreate">新建模板</a-button>
    </div>
    <a-table
      :data-source="rows"
      :loading="loading"
      row-key="name"
      size="small"
      :pagination="tablePagination()"
      :columns="[
        { title: '名称', key: 'name', width: 160 },
        { title: '角色', dataIndex: 'role', width: 110 },
        { title: '命名', dataIndex: 'name_pattern' },
        { title: '说明', dataIndex: 'remark', width: 160 },
        { title: '更新', key: 'ts', width: 180 },
        { title: '操作', key: 'ops', width: 100 },
      ]"
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.key === 'name'">
          <div class="t1">{{ record.name }}</div>
          <a-tag v-if="record.system" color="success">系统</a-tag>
        </template>
        <template v-else-if="column.dataIndex === 'name_pattern'">
          <span class="mono t2">{{ record.name_pattern || '—' }}</span>
        </template>
        <template v-else-if="column.dataIndex === 'remark'"><span class="t2">{{ record.remark || '—' }}</span></template>
        <template v-else-if="column.key === 'ts'">
          {{ formatUtc(record.updated_at) }}
          <div class="t2">{{ record.updated_by_display_name || record.updated_by || '—' }}</div>
        </template>
        <template v-else-if="column.key === 'ops'">
          <a-space>
            <a v-resource="'button.template.detail'" @click="router.push(`/templates/${record.name}`)">详情</a>
            <a v-if="!record.system" v-resource="'button.template.delete'" style="color: #b91c1c" @click="confirmDel(record as Template)">删除</a>
          </a-space>
        </template>
      </template>
    </a-table>

    <ResizableDrawer v-model:open="createOpen" title="新建模板" :width="640" destroy-on-close>
      <div class="f" style="margin-bottom: 12px">
        <span>name</span>
        <a-input v-model:value="form.name" placeholder="custom_source" />
      </div>
      <div class="f" style="margin-bottom: 12px">
        <span>role</span>
        <a-select v-model:value="form.role" style="width: 100%">
          <a-select-option value="source">source</a-select-option>
          <a-select-option value="source_instance">source_instance</a-select-option>
          <a-select-option value="source_init">source_init</a-select-option>
          <a-select-option value="sink">sink</a-select-option>
          <a-select-option value="schema_sink">schema_sink</a-select-option>
        </a-select>
      </div>
      <div class="f" style="margin-bottom: 12px">
        <span>name_pattern</span>
        <a-input v-model:value="form.name_pattern" placeholder="cdc2kafka-{instance}-{schema}" />
      </div>
      <div class="f" style="margin-bottom: 12px">
        <span>remark</span>
        <a-input v-model:value="form.remark" />
      </div>
      <div class="f">
        <span>config JSON</span>
        <a-textarea v-model:value="form.config" :rows="12" style="font-family: monospace; font-size: 12px" />
      </div>
      <p class="hint">自定义模板不参与新建接入。secret 只允许 ${placeholder}。</p>
      <template #footer>
        <a-space style="justify-content: flex-end; width: 100%">
          <a-button @click="createOpen = false">取消</a-button>
          <a-button v-resource="'button.template.create'" type="primary" :loading="saving" @click="submitCreate">创建</a-button>
        </a-space>
      </template>
    </ResizableDrawer>
  </div>
</template>
