<script setup lang="ts">
import { ref, computed, onMounted, onUnmounted } from 'vue'
import { useRouter, useRoute } from 'vue-router'
import { firstAccessibleRouteName } from '@/router'
import { storeToRefs } from 'pinia'
import {
  Layout,
  LayoutHeader,
  LayoutSider,
  LayoutContent,
  Menu,
  MenuItemGroup,
  MenuItem,
  Badge,
  Avatar,
  Popover,
  Button,
  Select,
  message,
} from 'ant-design-vue'
import { useAuthStore } from '@/stores/auth'
import { useAppStore } from '@/stores/app'
import { getAlerts } from '@/api/index'
import type { AlertRow } from '@/api/types'
import { ApiError } from '@/api/http'
import { handleApiError } from '@/utils/error'
import { formatUtc } from '@/utils/time'

const router = useRouter()
const route = useRoute()
const authStore = useAuthStore()
const app = useAppStore()
const { user, isAdmin } = storeToRefs(authStore)
const { timezone, region, currentRegion, regionOptions } = storeToRefs(app)
const switchingRegion = ref(false)
const NAV_BASE = [
  {
    g: '接入',
    resource: 'module.ingest',
    items: [
      { key: 'console', label: '控制台', resource: 'menu.console' },
      { key: 'sources', label: '数据源', resource: 'menu.sources' },
      { key: 'jobs', label: '接入任务', resource: 'menu.jobs' },
    ],
  },
  {
    g: '运行',
    resource: 'module.runtime',
    items: [
      { key: 'connectors', label: 'CDC Connector', resource: 'menu.connectors' },
      { key: 'offsets', label: 'CDC 消费延迟', resource: 'menu.offsets' },
      { key: 'readiness', label: '落地就绪', resource: 'menu.readiness' },
      { key: 'runs', label: '调度运行', resource: 'menu.runs' },
      { key: 'loads', label: '加载记录', resource: 'menu.loads' },
      { key: 'alerts', label: '告警通知', resource: 'menu.alerts' },
    ],
  },
  {
    g: 'Schema',
    resource: 'module.schema',
    items: [
      { key: 'sch-mysql', label: 'CDC 源表结构', resource: 'menu.schema.mysql' },
      { key: 'sch-hist', label: 'CDC 变更历史', resource: 'menu.schema.history' },
      { key: 'sch-wh', label: '仓内结构', resource: 'menu.schema.warehouse' },
    ],
  },
  {
    g: '系统',
    resource: 'module.system',
    items: [
      { key: 'approvals', label: '操作审批', resource: 'menu.approvals' },
      { key: 'role-access', label: '角色与权限', resource: 'menu.role_access', adminOnly: true },
      { key: 'audit', label: '审计日志', resource: 'menu.audit' },
      { key: 'health', label: '服务健康', resource: 'menu.health' },
      { key: 'sql-engine', label: '湖仓引擎', resource: 'menu.sql_engine', adminOnly: true },
      { key: 'templates', label: 'CDC Connector 模板', resource: 'menu.templates' },
    ],
  },
]

const NAV = computed(() =>
  NAV_BASE.filter((group) => authStore.canSee(group.resource))
    .map((group) => ({
      ...group,
      items: group.items.filter(
        (item) => (!('adminOnly' in item) || !item.adminOnly || isAdmin.value) && authStore.canSee(item.resource),
      ),
    }))
    .filter((group) => group.items.length > 0),
)

const routeKeyMap: Record<string, string> = {
  '/': 'console',
  '/console': 'console',
  '/sources': 'sources',
  '/jobs': 'jobs',
  '/connectors': 'connectors',
  '/readiness': 'readiness',
  '/offsets': 'offsets',
  '/runs': 'runs',
  '/loads': 'loads',
  '/alerts': 'alerts',
  '/schema/mysql': 'sch-mysql',
  '/schema/warehouse': 'sch-wh',
  '/schema/history': 'sch-hist',
  '/approvals': 'approvals',
  '/roles-permissions': 'role-access',
  '/templates': 'templates',
  '/audit': 'audit',
  '/health': 'health',
  '/sql-engine': 'sql-engine',
}

const keyRouteMap: Record<string, string> = Object.fromEntries(
  Object.entries(routeKeyMap).map(([r, k]) => [k, r]),
)

const selectedKeys = computed(() => {
  const path = route.path
  if (path.startsWith('/jobs/')) return ['jobs']
  if (path.startsWith('/connectors/')) return ['connectors']
  if (path.startsWith('/runs/')) return ['runs']
  if (path.startsWith('/templates/')) return ['templates']
  if (path === '/schema/diff') return ['sch-wh']
  return [routeKeyMap[path] ?? 'console']
})

function onMenuClick({ key }: { key: string | number }) {
  const target = keyRouteMap[String(key)]
  if (target) router.push(target)
}

const attentionAlerts = ref<AlertRow[]>([])
const notificationsLoading = ref(false)
const notificationOpen = ref(false)
const hasBadge = computed(() => attentionAlerts.value.length > 0)
let notificationGen = 0
let alertPollTimer: ReturnType<typeof setInterval> | null = null

async function loadAttentionAlerts() {
  const gen = ++notificationGen
  notificationsLoading.value = true
  const startAt = new Date(Date.now() - 24 * 3_600_000).toISOString()
  const endAt = new Date().toISOString()
  try {
    const [critical, failed] = await Promise.allSettled([
      getAlerts({ level: 'critical', start_at: startAt, end_at: endAt, limit: 5, offset: 0 }),
      getAlerts({ delivery_status: 'failed', start_at: startAt, end_at: endAt, limit: 5, offset: 0 }),
    ])
    if (gen !== notificationGen) return
    const candidates = [
      ...(critical.status === 'fulfilled' ? critical.value.items : []),
      ...(failed.status === 'fulfilled' ? failed.value.items : []),
    ]
    const unique = new Map<number, AlertRow>()
    for (const row of candidates) unique.set(row.id, row)
    attentionAlerts.value = [...unique.values()]
      .sort((a, b) => new Date(b.created_at).getTime() - new Date(a.created_at).getTime())
      .slice(0, 5)
  } catch {
    if (gen === notificationGen) attentionAlerts.value = []
  } finally {
    if (gen === notificationGen) notificationsLoading.value = false
  }
}

function openAlert(alert: AlertRow) {
  notificationOpen.value = false
  router.push({ path: '/alerts', query: { id: String(alert.id) } })
}

function onNotificationOpenChange(open: boolean) {
  notificationOpen.value = open
  if (open && authStore.canUse('button.alert.query')) void loadAttentionAlerts()
  else {
    notificationGen += 1
    notificationsLoading.value = false
  }
}

const avatarLabel = computed(() => (user.value?.display ?? user.value?.username ?? '?').slice(0, 1))

const userProfileRows = computed(() => {
  const u = user.value
  if (!u) {
    return [{ label: '账号', value: '未登录' }]
  }
  const rows: { label: string; value: string }[] = [
    { label: '姓名', value: u.display || u.username },
    { label: '账号', value: u.username },
    {
      label: '角色',
      value: u.role === 'admin' ? '系统管理员' : u.role === 'user' ? '普通用户' : u.role,
    },
  ]
  if (u.email) {
    rows.push({ label: '邮箱', value: u.email })
  }
  if (u.memberCode) {
    rows.push({ label: '成员编号', value: u.memberCode })
  }
  return rows
})

async function onLogout(): Promise<void> {
  await authStore.logout()
  router.push('/login')
}

async function onRegionChange(next: string) {
  if (!next || next === currentRegion.value) return
  switchingRegion.value = true
  try {
    const ok = await app.switchRegion(next)
    if (!ok) return
    try {
      await authStore.loadCurrentUser()
    } catch {
      await authStore.loadPermissions(true)
    }
    message.success('已切换数据中心')
    await router.push('/console')
  } finally {
    switchingRegion.value = false
  }
}

onMounted(async () => {
  try {
    await authStore.loadCurrentUser()
  } catch (e: unknown) {
    if (!(e instanceof ApiError && e.status === 401)) {
      handleApiError(e, '获取用户信息失败')
    }
  }
  try {
    await app.loadHealth()
  } catch {
    /* ignore */
  }
  try {
    await app.loadConnectors()
  } catch {
    /* ignore */
  }
  if (authStore.canUse('button.alert.query')) await loadAttentionAlerts()
  alertPollTimer = setInterval(() => {
    if (authStore.canUse('button.alert.query')) void loadAttentionAlerts()
  }, 30_000)
})
onUnmounted(() => {
  if (alertPollTimer) clearInterval(alertPollTimer)
})
</script>

<template>
  <Layout style="height: 100vh">
    <LayoutHeader class="cdc-header">
      <div class="cdc-logo" @click="router.push({ name: firstAccessibleRouteName(authStore) })">
        <span class="starhub-logo">数据集成</span>
      </div>

      <div class="cdc-utils">
        <span class="cdc-tz">{{ region || currentRegion || '—' }} · {{ timezone || '—' }}</span>
        <Button type="text" size="small" @click="router.push('/health')">帮助</Button>

        <Popover v-if="authStore.canUse('button.alert.query')" v-model:open="notificationOpen" trigger="click" placement="bottomRight" @open-change="onNotificationOpenChange">
          <template #content>
            <div style="width: 340px; max-height: 380px; overflow: auto">
              <div class="popover-group">近 24 小时需关注告警 {{ attentionAlerts.length }}</div>
              <a-spin :spinning="notificationsLoading" size="small">
                <div
                  v-for="alert in attentionAlerts"
                  :key="alert.id"
                  v-resource="'button.alert.detail'"
                  class="popover-item"
                  @click="openAlert(alert)"
                >
                  <div class="t1">{{ alert.title }}</div>
                  <div class="t2">
                    {{ formatUtc(alert.created_at) }}
                    <span v-if="alert.level === 'critical'"> · 严重</span>
                    <span v-if="alert.delivery_status === 'failed'"> · 投递失败</span>
                  </div>
                </div>
                <div v-if="!attentionAlerts.length && !notificationsLoading" class="hint" style="padding: 12px">近 24 小时无严重告警或投递失败</div>
              </a-spin>
              <div v-resource="'menu.alerts'" class="popover-footer" @click="notificationOpen = false; router.push('/alerts')">查看全部告警</div>
            </div>
          </template>
          <Badge :dot="hasBadge" :offset="[-2, 2]">
            <Button type="text" size="small">通知</Button>
          </Badge>
        </Popover>

        <Popover trigger="hover" placement="bottomRight" :mouse-enter-delay="0.1" :mouse-leave-delay="0.3">
          <template #content>
            <div class="user-card">
              <div v-for="row in userProfileRows" :key="row.label" class="user-card-row">
                <span class="user-card-label">{{ row.label }}</span>
                <span class="user-card-value">{{ row.value }}</span>
              </div>
              <div v-if="regionOptions.length" class="user-card-row">
                <span class="user-card-label">Region</span>
                <Select
                  :value="currentRegion || undefined"
                  :options="regionOptions"
                  :loading="switchingRegion"
                  size="small"
                  style="flex: 1; min-width: 120px"
                  @change="(v) => onRegionChange(String(v || ''))"
                />
              </div>
              <Button danger type="link" size="small" class="user-card-logout" @click="onLogout">
                退出登录
              </Button>
            </div>
          </template>
          <Avatar
            :style="{ background: 'var(--brand)', cursor: 'pointer', fontSize: '12px' }"
            size="small"
          >
            {{ avatarLabel }}
          </Avatar>
        </Popover>
      </div>
    </LayoutHeader>

    <Layout>
      <LayoutSider width="220" class="cdc-sider">
        <Menu
          mode="inline"
          :selected-keys="selectedKeys"
          :inline-indent="16"
          style="height: 100%; border-right: 0; background: transparent"
          @click="onMenuClick"
        >
          <template v-for="group in NAV" :key="group.g">
            <MenuItemGroup :title="group.g">
              <MenuItem v-for="item in group.items" :key="item.key">
                {{ item.label }}
              </MenuItem>
            </MenuItemGroup>
          </template>
        </Menu>
      </LayoutSider>

      <LayoutContent class="cdc-main">
        <RouterView />
      </LayoutContent>
    </Layout>
  </Layout>
</template>

<style scoped>
.cdc-header {
  display: flex;
  align-items: center;
  gap: 16px;
  padding: 0 20px !important;
  background: #fff !important;
  border-bottom: 1px solid var(--line);
  height: var(--header-h) !important;
  line-height: var(--header-h) !important;
  position: relative;
  z-index: 10;
  flex-shrink: 0;
}

.cdc-logo {
  display: flex;
  align-items: center;
  width: 180px;
  cursor: pointer;
  flex-shrink: 0;
}

.starhub-logo {
  font-size: 18px;
  font-weight: 700;
  color: var(--brand);
  letter-spacing: 0.2px;
}

.cdc-utils {
  margin-left: auto;
  display: flex;
  align-items: center;
  gap: 10px;
  flex-shrink: 0;
}

.cdc-tz {
  font-size: 12px;
  color: var(--muted);
  white-space: nowrap;
}

.cdc-sider {
  background: var(--sidebar) !important;
  border-right: 1px solid var(--line);
  overflow-y: auto;
  padding-top: 8px;
}

.cdc-main {
  overflow: auto;
  padding: 16px 24px 40px;
  background: var(--page);
}

.popover-group {
  font-size: 11px;
  color: #999;
  padding: 8px 12px 4px;
}

.popover-item {
  padding: 8px 12px;
  cursor: pointer;
}

.popover-item:hover {
  background: var(--brand-soft);
}

.popover-footer {
  padding: 9px 12px;
  border-top: 1px solid var(--line);
  color: var(--brand);
  text-align: center;
  cursor: pointer;
}

.popover-footer:hover {
  background: var(--brand-soft);
}

.user-card {
  min-width: 220px;
  padding: 2px 0;
}

.user-card-row {
  display: flex;
  gap: 12px;
  align-items: baseline;
  padding: 4px 0;
  line-height: 1.4;
}

.user-card-label {
  flex: 0 0 56px;
  font-size: 12px;
  color: var(--muted);
}

.user-card-value {
  flex: 1;
  font-size: 12px;
  color: var(--text);
  word-break: break-all;
}

.user-card-logout {
  padding: 4px 0 0;
  height: auto;
}
</style>
