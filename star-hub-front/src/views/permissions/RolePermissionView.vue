<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { message } from 'ant-design-vue'
import { getRolePermissions, getRoles, updateRolePermissions } from '@/api'
import type { PermissionResource, ResourceType, RoleRow } from '@/api/types'
import { handleApiError } from '@/utils/error'
import { useAuthStore } from '@/stores/auth'

const auth = useAuthStore()
const loading = ref(false)
const saving = ref(false)
const roles = ref<RoleRow[]>([])
const selectedRole = ref('')
const resources = ref<PermissionResource[]>([])
let permissionRequestId = 0

const configurableRoles = computed(() => roles.value.filter((role) => role.role_key !== 'admin'))
const roleOptions = computed(() =>
  configurableRoles.value.map((role) => ({ label: role.name, value: role.role_key })),
)
const selectedRoleName = computed(() =>
  configurableRoles.value.find((role) => role.role_key === selectedRole.value)?.name || selectedRole.value,
)

const typeLabel: Record<ResourceType, string> = {
  module: '模块',
  menu: '菜单',
  tab: 'Tab',
  button: '按钮',
  action: 'Action',
}

const uiColumns = [
  { title: '页面资源', key: 'name', width: 360 },
  { title: '资源键', dataIndex: 'resource_key', key: 'resource_key', width: 360 },
  { title: '类型', key: 'resource_type', width: 90 },
  { title: '绑定 Action', key: 'action_key', width: 320 },
  { title: '角色可见', key: 'visible', width: 120, align: 'center' as const },
]

const actionColumns = [
  { title: '业务操作', key: 'name', width: 320 },
  { title: 'Action 键', dataIndex: 'resource_key', key: 'resource_key', width: 360 },
  { title: '展示分组', key: 'group_key', width: 260 },
  { title: '角色可执行', key: 'visible', width: 120, align: 'center' as const },
  { title: '变更需要审批', key: 'requires_approval', width: 140, align: 'center' as const },
]

const uiResources = computed(() => resources.value.filter((item) => item.resource_type !== 'action'))
const actionRows = computed(() =>
  resources.value
    .filter((item) => item.resource_type === 'action')
    .sort((left, right) => left.sort_order - right.sort_order),
)
const resourceByKey = computed(() => new Map(resources.value.map((item) => [item.resource_key, item])))

const resourceHierarchy = computed(() => {
  const source = uiResources.value
  const byKey = new Map(source.map((item) => [item.resource_key, item]))
  const sourceIndex = new Map(source.map((item, index) => [item.resource_key, index]))
  const childrenByParent = new Map<string | null, PermissionResource[]>()

  for (const item of source) {
    // 父资源缺失时按根节点展示，避免异常目录导致资源从配置表中消失。
    const parentKey = item.parent_key && byKey.has(item.parent_key) ? item.parent_key : null
    const children = childrenByParent.get(parentKey) ?? []
    children.push(item)
    childrenByParent.set(parentKey, children)
  }

  const compare = (left: PermissionResource, right: PermissionResource) =>
    left.sort_order - right.sort_order
    || (sourceIndex.get(left.resource_key) ?? 0) - (sourceIndex.get(right.resource_key) ?? 0)
  for (const children of childrenByParent.values()) children.sort(compare)

  const ordered: PermissionResource[] = []
  const depthByKey = new Map<string, number>()
  const visited = new Set<string>()
  const appendBranch = (item: PermissionResource, depth: number) => {
    if (visited.has(item.resource_key)) return
    visited.add(item.resource_key)
    ordered.push(item)
    depthByKey.set(item.resource_key, depth)
    for (const child of childrenByParent.get(item.resource_key) ?? []) {
      appendBranch(child, depth + 1)
    }
  }

  for (const root of childrenByParent.get(null) ?? []) appendBranch(root, 0)
  for (const item of [...source].sort(compare)) appendBranch(item, 0)

  return { rows: ordered, depthByKey }
})

const uiRows = computed(() => resourceHierarchy.value.rows)

function resourceLevel(key: string): number {
  return resourceHierarchy.value.depthByKey.get(key) ?? 0
}

function resourceRowClass(row: PermissionResource): string {
  return `resource-row-${row.resource_type}`
}

function groupName(row: PermissionResource): string {
  if (!row.group_key) return '通用能力'
  return resourceByKey.value.get(row.group_key)?.name || row.group_key
}

function descendants(key: string): PermissionResource[] {
  const found: PermissionResource[] = []
  const queue = [key]
  while (queue.length) {
    const parent = queue.shift()!
    for (const item of uiResources.value) {
      if (item.parent_key === parent) {
        found.push(item)
        queue.push(item.resource_key)
      }
    }
  }
  return found
}

function ancestors(key: string): PermissionResource[] {
  const byKey = new Map(uiResources.value.map((item) => [item.resource_key, item]))
  const found: PermissionResource[] = []
  let current = byKey.get(key)
  while (current?.parent_key) {
    const parent = byKey.get(current.parent_key)
    if (!parent) break
    found.push(parent)
    current = parent
  }
  return found
}

function setVisible(row: PermissionResource, checked: boolean) {
  row.visible = checked
  if (row.resource_type === 'action') {
    if (!checked) row.requires_approval = false
    return
  }
  if (checked) {
    for (const parent of ancestors(row.resource_key)) {
      if (parent.visibility_configurable) parent.visible = true
    }
  } else {
    for (const child of descendants(row.resource_key)) {
      child.visible = false
    }
  }
}

function setRequiresApproval(row: PermissionResource, checked: boolean) {
  if (row.resource_type !== 'action' || !row.approval_configurable || !row.visible) return
  row.requires_approval = checked
}

function resetDefaults() {
  for (const item of resources.value) {
    item.visible = item.visibility_configurable ? item.default_visible : false
    item.requires_approval = item.approval_configurable && item.default_requires_approval
  }
}

async function loadPermissions() {
  const role = selectedRole.value
  const requestId = ++permissionRequestId
  if (!role) {
    resources.value = []
    loading.value = false
    return
  }
  loading.value = true
  try {
    const result = await getRolePermissions(role)
    if (requestId === permissionRequestId && selectedRole.value === role) {
      resources.value = result.resources
    }
  } catch (err) {
    if (requestId === permissionRequestId) handleApiError(err, '加载角色权限失败')
  } finally {
    if (requestId === permissionRequestId) loading.value = false
  }
}

async function load() {
  loading.value = true
  try {
    roles.value = await getRoles()
    const candidates = configurableRoles.value
    if (!candidates.some((role) => role.role_key === selectedRole.value)) {
      selectedRole.value = candidates.find((role) => role.role_key === 'user')?.role_key || candidates[0]?.role_key || ''
    }
  } catch (err) {
    handleApiError(err, '加载角色列表失败')
    loading.value = false
    return
  }
  await loadPermissions()
}

async function changeRole(value: unknown) {
  selectedRole.value = String(value || '')
  await loadPermissions()
}

async function save() {
  if (!selectedRole.value) return
  saving.value = true
  try {
    const result = await updateRolePermissions(
      selectedRole.value,
      resources.value.map((item) => ({
        resource_key: item.resource_key,
        visible: item.visibility_configurable && item.visible,
        requires_approval: item.approval_configurable && item.requires_approval,
      })),
    )
    resources.value = result.resources
    if (auth.user?.role === selectedRole.value) await auth.loadPermissions(true)
    message.success(`${selectedRoleName.value}权限已保存`)
  } catch (err) {
    handleApiError(err, '保存角色权限失败')
  } finally {
    saving.value = false
  }
}

onMounted(load)
</script>

<template>
  <div class="page-shell">
    <div class="permission-head">
      <div>
        <h3>资源权限配置</h3>
        <p class="muted">页面资源控制入口可见性，Action 控制业务操作、接口访问和审批策略。</p>
      </div>
      <a-space>
        <a-button v-resource="'button.permission.reset'" :disabled="!selectedRole" @click="resetDefaults">恢复默认</a-button>
        <a-button
          v-resource="'button.permission.update'"
          type="primary"
          :disabled="!selectedRole"
          :loading="saving"
          @click="save"
        >保存配置</a-button>
      </a-space>
    </div>

    <a-card :bordered="false" style="margin-bottom: 16px">
      <a-space>
        <span>配置角色</span>
        <a-select
          :value="selectedRole"
          :options="roleOptions"
          :loading="loading && !roles.length"
          :disabled="saving"
          style="width: 220px"
          placeholder="请选择角色"
          @change="changeRole"
        />
      </a-space>
    </a-card>

    <a-alert
      type="info"
      show-icon
      message="模块、菜单、Tab 和按钮按页面层级继承可见性；Action 是独立业务能力，不继承页面可见性。一个 Action 可绑定多个页面按钮，关闭某个 Tab 只隐藏该页面入口，不影响其他页面复用同一 Action。"
      style="margin-bottom: 16px"
    />

    <a-card :bordered="false" title="页面资源" style="margin-bottom: 16px">
      <a-table
        row-key="resource_key"
        :columns="uiColumns"
        :data-source="uiRows"
        :loading="loading"
        :pagination="false"
        :scroll="{ x: 1250, y: 480 }"
        :row-class-name="resourceRowClass"
        sticky
        size="middle"
        bordered
      >
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'name'">
            <div :style="{ paddingLeft: `${resourceLevel(record.resource_key) * 22}px` }">
              <span class="resource-name">{{ record.name }}</span>
            </div>
          </template>
          <template v-else-if="column.key === 'resource_type'">
            <a-tag>{{ typeLabel[record.resource_type as ResourceType] }}</a-tag>
          </template>
          <template v-else-if="column.key === 'action_key'">
            <code v-if="record.action_key">{{ record.action_key }}</code>
            <span v-else class="muted">—</span>
          </template>
          <template v-else-if="column.key === 'visible'">
            <a-switch
              :checked="record.visible"
              :disabled="!record.visibility_configurable"
              @change="(checked) => setVisible(record as PermissionResource, !!checked)"
            />
          </template>
        </template>
      </a-table>
    </a-card>

    <a-card :bordered="false" title="业务 Action">
      <a-table
        row-key="resource_key"
        :columns="actionColumns"
        :data-source="actionRows"
        :loading="loading"
        :pagination="false"
        :scroll="{ x: 1200, y: 520 }"
        sticky
        size="middle"
        bordered
      >
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'name'">
            <span class="resource-name">{{ record.name }}</span>
          </template>
          <template v-else-if="column.key === 'group_key'">
            <span>{{ groupName(record as PermissionResource) }}</span>
          </template>
          <template v-else-if="column.key === 'visible'">
            <a-switch
              :checked="record.visible"
              :disabled="!record.visibility_configurable"
              @change="(checked) => setVisible(record as PermissionResource, !!checked)"
            />
          </template>
          <template v-else-if="column.key === 'requires_approval'">
            <a-switch
              v-if="record.approval_configurable"
              :checked="record.requires_approval"
              :disabled="!record.visible"
              @change="(checked) => setRequiresApproval(record as PermissionResource, !!checked)"
            />
            <span v-else class="muted">不适用</span>
          </template>
        </template>
      </a-table>
    </a-card>
  </div>
</template>

<style scoped>
.page-shell { min-width: 900px; }
.permission-head { display: flex; justify-content: space-between; gap: 16px; align-items: flex-start; margin-bottom: 16px; }
.permission-head h3 { margin: 0 0 4px; }
.permission-head p { margin: 0; }
.resource-name { font-weight: 500; }
.muted { color: #8c8c8c; }
code { font-size: 12px; }
:deep(.resource-row-module > td) { background: #f5f7f6 !important; font-weight: 600; }
:deep(.resource-row-menu > td:first-child) { border-left: 3px solid #d9e8df; }
:deep(.resource-row-button > td:first-child) { border-left: 3px solid #e6f4ff; }
</style>
