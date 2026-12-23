<script setup lang="ts">
import { ref, reactive, onMounted } from 'vue'
import { useRouter } from 'vue-router'
import { message } from 'ant-design-vue'
import { getInstances, getInventory, createInstance, updateInstance, deleteInstance } from '@/api/index'
import type { Instance, InventoryInstance } from '@/api/types'
import { formatUtc } from '@/utils/time'
import { confirmText, handleApiError } from '@/utils/error'
import { tablePagination } from '@/utils/pagination'

const router = useRouter()
const instances = ref<Instance[]>([])
const inventory = ref<InventoryInstance[]>([])
const loading = ref(false)

async function load() {
  loading.value = true
  try {
    ;[instances.value, inventory.value] = await Promise.all([getInstances(), getInventory()])
  } catch (e) {
    handleApiError(e, '加载实例失败')
  } finally {
    loading.value = false
  }
}
onMounted(load)

function counts(name: string) {
  const row = inventory.value.find((i) => i.instance === name)
  const schemas = (row?.schemas ?? []).filter((s) => s.enabled)
  const tables = schemas.reduce((n, s) => n + s.tables.filter((t) => t.enabled).length, 0)
  return { schemas: schemas.length, tables }
}

const columns = [
  { title: '实例', dataIndex: 'name', width: 120 },
  { title: '连接', key: 'conn', width: 240 },
  { title: '库', key: 'schemas', width: 60 },
  { title: '表', key: 'tables', width: 60 },
  { title: '更新', dataIndex: 'updated_at', width: 200 },
  { title: '操作', key: 'ops', width: 150 },
]

const drawerOpen = ref(false)
const saving = ref(false)
const editName = ref('')
const form = reactive({ name: '', db_host: '', db_port: 3306, db_user: 'cdc', db_password: '' })

function openCreate() {
  editName.value = ''
  Object.assign(form, { name: '', db_host: '', db_port: 3306, db_user: 'cdc', db_password: '' })
  drawerOpen.value = true
}

function openEdit(inst: Instance) {
  editName.value = inst.name
  Object.assign(form, {
    name: inst.name,
    db_host: inst.db_host,
    db_port: inst.db_port,
    db_user: inst.db_user,
    db_password: '',
  })
  drawerOpen.value = true
}

async function submitForm() {
  if (!/^[A-Za-z0-9_]+$/.test(form.name)) {
    message.error('name 仅字母数字下划线')
    return
  }
  if (!form.db_host.trim() || !form.db_user.trim()) {
    message.error('主机和用户不能为空')
    return
  }
  const port = Number(form.db_port)
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    message.error('端口无效')
    return
  }
  if (!editName.value && !form.db_password) {
    message.error('创建必须填密码')
    return
  }
  saving.value = true
  try {
    if (editName.value) {
      await updateInstance(editName.value, {
        db_host: form.db_host,
        db_port: port,
        db_user: form.db_user,
        db_password: form.db_password || undefined,
      })
      message.success('已更新实例（将同步 Source 连接）')
    } else {
      await createInstance({
        name: form.name,
        db_host: form.db_host,
        db_port: port,
        db_user: form.db_user,
        db_password: form.db_password,
      })
      message.success('已创建实例 ' + form.name)
    }
    drawerOpen.value = false
    load()
  } catch (e) {
    handleApiError(e, '保存实例失败')
  } finally {
    saving.value = false
  }
}

async function confirmDelete(name: string) {
  const ok = await confirmText(
    `删除实例 ${name}`,
    '将软删除实例。已停用库一并清理。仍有已启用接入库时会 409，请先停用。',
    '删除',
    name,
  )
  if (!ok) return
  try {
    await deleteInstance(name)
    message.success('已删除实例 ' + name)
    load()
  } catch (e) {
    handleApiError(e, '无法删除实例')
  }
}
</script>

<template>
  <div>
    <div class="crumb">数据集成 / CDC / 实例</div>
    <div class="page-h">
      <h1>实例</h1>
      <div style="flex: 1" />
      <a-button v-resource="'button.instance.create'" type="primary" @click="openCreate">新建实例</a-button>
    </div>
    <a-table :columns="columns" :data-source="instances" :loading="loading" row-key="name" size="small" :pagination="tablePagination()">
      <template #bodyCell="{ column, record }">
        <template v-if="column.dataIndex === 'name'"><span class="t1">{{ record.name }}</span></template>
        <template v-else-if="column.key === 'conn'">{{ record.db_user }}@{{ record.db_host }}:{{ record.db_port }}</template>
        <template v-else-if="column.key === 'schemas'">{{ counts(record.name).schemas }}</template>
        <template v-else-if="column.key === 'tables'">{{ counts(record.name).tables }}</template>
        <template v-else-if="column.dataIndex === 'updated_at'">{{ formatUtc(record.updated_at) }}</template>
        <template v-else-if="column.key === 'ops'">
          <a-space>
            <a v-resource="'button.instance.onboard'" @click="router.push({ path: '/tasks', query: { inst: record.name } })">接入</a>
            <a v-resource="'button.instance.update'" @click="openEdit(record as Instance)">编辑</a>
            <a v-resource="'button.instance.delete'" style="color: #b91c1c" @click="confirmDelete(record.name)">删除</a>
          </a-space>
        </template>
      </template>
    </a-table>

    <ResizableDrawer
      v-model:open="drawerOpen"
      :title="editName ? '编辑实例' : '新建实例'"
      :width="480"
      destroy-on-close
    >
      <div class="f" style="margin-bottom: 12px">
        <span>name</span>
        <a-input v-model:value="form.name" :disabled="!!editName" placeholder="mysql_c" />
      </div>
      <div class="f" style="margin-bottom: 12px">
        <span>db_host</span>
        <a-input v-model:value="form.db_host" />
      </div>
      <div class="f" style="margin-bottom: 12px">
        <span>db_port</span>
        <a-input-number v-model:value="form.db_port" style="width: 100%" :min="1" :max="65535" />
      </div>
      <div class="f" style="margin-bottom: 12px">
        <span>db_user</span>
        <a-input v-model:value="form.db_user" />
      </div>
      <div class="f" style="margin-bottom: 12px">
        <span>db_password</span>
        <a-input-password v-model:value="form.db_password" :placeholder="editName ? '不修改请留空' : '必填'" />
      </div>
      <template #footer>
        <a-space style="justify-content: flex-end; width: 100%">
          <a-button @click="drawerOpen = false">取消</a-button>
          <a-button v-resource="editName ? 'button.instance.update' : 'button.instance.create'" type="primary" :loading="saving" @click="submitForm">{{ editName ? '保存' : '创建' }}</a-button>
        </a-space>
      </template>
    </ResizableDrawer>
  </div>
</template>
