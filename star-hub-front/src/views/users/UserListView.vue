<script setup lang="ts">
import { computed, onMounted, reactive, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { Modal, message } from 'ant-design-vue'
import { createRole, deleteRole, getRoles, getUsers, updateRole, updateUserRole } from '@/api/index'
import type { RoleRow, UserRole, UserRow } from '@/api/types'
import { useAuthStore } from '@/stores/auth'
import { handleApiError } from '@/utils/error'
import { formatUtc } from '@/utils/time'
import RolePermissionView from '@/views/permissions/RolePermissionView.vue'
import { useResourceTabs } from '@/composables/useResourceTabs'

type RoleAccessTab = 'roles' | 'users' | 'permissions'

const auth = useAuthStore()
const route = useRoute()
const router = useRouter()
const loading = ref(false)
const saving = ref('')
const roleSaving = ref(false)
const rows = ref<UserRow[]>([])
const roles = ref<RoleRow[]>([])
const roleModalOpen = ref(false)
const editingRole = ref<RoleRow | null>(null)
const roleForm = reactive({ role_key: '', name: '', description: '' })
const activeTab = ref<RoleAccessTab>('roles')
const { canSeeTab } = useResourceTabs(activeTab, [
  { key: 'roles', resource: 'tab.role_access.roles' },
  { key: 'users', resource: 'tab.role_access.users' },
  { key: 'permissions', resource: 'tab.role_access.permissions' },
])
const roleCatalogVersion = ref(0)

const roleOptions = computed(() =>
  roles.value.map((role) => ({ label: role.name, value: role.role_key })),
)
const userColumns = [
  { title: '账号', dataIndex: 'username' },
  { title: '姓名', dataIndex: 'display_name' },
  { title: '邮箱', dataIndex: 'email' },
  { title: '角色', dataIndex: 'role', width: 200 },
  { title: '状态', dataIndex: 'enabled', width: 90 },
  { title: '更新时间', dataIndex: 'updated_at', width: 180 },
]
const roleColumns = [
  { title: 'ID', dataIndex: 'id', width: 90 },
  { title: '角色标识', dataIndex: 'role_key', width: 180 },
  { title: '角色名称', dataIndex: 'name', width: 180 },
  { title: '说明', dataIndex: 'description' },
  { title: '类型', dataIndex: 'builtin', width: 100 },
  { title: '用户数', dataIndex: 'user_count', width: 90 },
  { title: '操作', key: 'actions', width: 150 },
]

function normalizeTab(value: unknown): RoleAccessTab {
  return value === 'users' || value === 'permissions' ? value : 'roles'
}

function changeTab(value: string | number) {
  const tab = normalizeTab(String(value))
  activeTab.value = tab
  const query = { ...route.query, tab: tab === 'roles' ? undefined : tab }
  void router.replace({ path: '/roles-permissions', query })
}

function roleName(roleKey: string): string {
  return roles.value.find((item) => item.role_key === roleKey)?.name || roleKey
}

async function load() {
  loading.value = true
  try {
    const [userRows, roleRows] = await Promise.all([getUsers(), getRoles()])
    rows.value = userRows
    roles.value = roleRows
  } catch (e) {
    handleApiError(e, '加载用户与角色失败')
  } finally {
    loading.value = false
  }
}

async function changeRole(raw: unknown, value: unknown) {
  const row = raw as UserRow
  const role = value as UserRole
  const previous = row.role
  row.role = role
  saving.value = row.username
  try {
    await updateUserRole(row.username, role)
    if (previous !== role) {
      const previousRole = roles.value.find((item) => item.role_key === previous)
      const nextRole = roles.value.find((item) => item.role_key === role)
      if (previousRole) previousRole.user_count = Math.max(0, previousRole.user_count - 1)
      if (nextRole) nextRole.user_count += 1
    }
    if (row.username === auth.user?.username) {
      await auth.loadCurrentUser()
      if (!auth.isAdmin) {
        message.success(`已将 ${row.display_name || row.username} 设置为${roleName(role)}`)
        await router.replace({ name: 'Forbidden' })
        return
      }
    }
    message.success(`已将 ${row.display_name || row.username} 设置为${roleName(role)}`)
  } catch (e) {
    row.role = previous
    handleApiError(e, '修改角色失败')
  } finally {
    saving.value = ''
  }
}

function openCreateRole() {
  editingRole.value = null
  Object.assign(roleForm, { role_key: '', name: '', description: '' })
  roleModalOpen.value = true
}

function openEditRole(role: RoleRow) {
  editingRole.value = role
  Object.assign(roleForm, {
    role_key: role.role_key,
    name: role.name,
    description: role.description || '',
  })
  roleModalOpen.value = true
}

async function submitRole() {
  if (!roleForm.name.trim() || (!editingRole.value && !roleForm.role_key.trim())) {
    message.warning('请填写角色标识和角色名称')
    return
  }
  roleSaving.value = true
  try {
    if (editingRole.value) {
      await updateRole(editingRole.value.role_key, {
        name: roleForm.name.trim(),
        description: roleForm.description.trim(),
      })
      message.success('角色已更新')
    } else {
      await createRole({
        role_key: roleForm.role_key.trim(),
        name: roleForm.name.trim(),
        description: roleForm.description.trim(),
      })
      message.success('角色已创建')
    }
    roleModalOpen.value = false
    await load()
    roleCatalogVersion.value += 1
  } catch (e) {
    handleApiError(e, editingRole.value ? '更新角色失败' : '创建角色失败')
  } finally {
    roleSaving.value = false
  }
}

function confirmDeleteRole(role: RoleRow) {
  Modal.confirm({
    title: `删除角色“${role.name}”？`,
    content: '角色权限配置将同时删除，此操作不可撤销。',
    okText: '删除',
    okType: 'danger',
    cancelText: '取消',
    async onOk() {
      try {
        await deleteRole(role.role_key)
        message.success('角色已删除')
        await load()
        roleCatalogVersion.value += 1
      } catch (e) {
        handleApiError(e, '删除角色失败')
        throw e
      }
    },
  })
}

watch(
  () => route.query.tab,
  (value) => {
    activeTab.value = normalizeTab(value)
  },
  { immediate: true },
)

onMounted(load)
</script>

<template>
  <div>
    <div class="page-head">
      <div>
        <h2>角色与权限</h2>
      </div>
    </div>

    <a-tabs :active-key="activeTab" @change="changeTab">
      <a-tab-pane v-if="canSeeTab('roles')" key="roles" tab="角色管理">
        <a-card v-resource="'tab.role_access.roles'" :bordered="false">
          <template #extra>
            <a-space>
              <a-button v-resource="'button.role.query'" :loading="loading" @click="load">刷新</a-button>
              <a-button v-resource="'button.role.create'" type="primary" @click="openCreateRole">新建角色</a-button>
            </a-space>
          </template>
          <a-table
            v-resource="'button.role.query'"
            row-key="id"
            :columns="roleColumns"
            :data-source="roles"
            :loading="loading"
            :pagination="false"
          >
            <template #bodyCell="{ column, record }">
              <template v-if="column.dataIndex === 'builtin'">
                <a-tag :color="record.builtin ? 'blue' : 'default'">{{ record.builtin ? '内置' : '自定义' }}</a-tag>
              </template>
              <template v-else-if="column.key === 'actions'">
                <a-space>
                  <a v-resource="'button.role.update'" @click="openEditRole(record as RoleRow)">编辑</a>
                  <a-tooltip :title="record.builtin ? '内置角色不可删除' : record.user_count ? '请先移除该角色下的用户' : ''">
                    <a
                      v-resource="'button.role.delete'"
                      :class="{ disabled: record.builtin || record.user_count > 0 }"
                      @click="!record.builtin && !record.user_count && confirmDeleteRole(record as RoleRow)"
                    >删除</a>
                  </a-tooltip>
                </a-space>
              </template>
            </template>
          </a-table>
        </a-card>
      </a-tab-pane>

      <a-tab-pane v-if="canSeeTab('users')" key="users" tab="用户角色">
        <a-card v-resource="'tab.role_access.users'" :bordered="false">
          <template #extra>
            <a-button v-resource="'button.user.query'" :loading="loading" @click="load">刷新</a-button>
          </template>
          <a-table row-key="username" :columns="userColumns" :data-source="rows" :loading="loading" :pagination="false">
            <template #bodyCell="{ column, record }">
              <template v-if="column.dataIndex === 'role'">
                <a-select
                  v-resource="'button.user.role_update'"
                  :value="record.role"
                  :options="roleOptions"
                  :loading="saving === record.username"
                  style="width: 170px"
                  @change="(value) => changeRole(record, value)"
                />
              </template>
              <template v-else-if="column.dataIndex === 'enabled'">
                <a-tag :color="record.enabled ? 'success' : 'default'">{{ record.enabled ? '启用' : '停用' }}</a-tag>
              </template>
              <template v-else-if="column.dataIndex === 'updated_at'">{{ formatUtc(record.updated_at) }}</template>
            </template>
          </a-table>
        </a-card>
      </a-tab-pane>

      <a-tab-pane v-if="canSeeTab('permissions')" key="permissions" tab="角色权限">
        <RolePermissionView :key="roleCatalogVersion" v-resource="'tab.role_access.permissions'" />
      </a-tab-pane>
    </a-tabs>

    <a-modal
      v-model:open="roleModalOpen"
      :title="editingRole ? '编辑角色' : '新建角色'"
      :confirm-loading="roleSaving"
      ok-text="保存"
      @ok="submitRole"
    >
      <a-form layout="vertical">
        <a-form-item label="角色标识" required>
          <a-input
            v-model:value="roleForm.role_key"
            :disabled="!!editingRole"
            :maxlength="64"
            placeholder="如 operator，仅支持小写字母、数字、_、-"
          />
        </a-form-item>
        <a-form-item label="角色名称" required>
          <a-input v-model:value="roleForm.name" :maxlength="128" />
        </a-form-item>
        <a-form-item label="角色说明">
          <a-textarea v-model:value="roleForm.description" :rows="3" :maxlength="512" show-count />
        </a-form-item>
      </a-form>
    </a-modal>
  </div>
</template>

<style scoped>
.page-head { display: flex; justify-content: space-between; gap: 16px; align-items: flex-start; margin-bottom: 4px; }
h2 { margin: 0 0 4px; }
.disabled { color: #bfbfbf; cursor: not-allowed; }
</style>
