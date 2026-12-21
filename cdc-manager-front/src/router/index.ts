import { createRouter, createWebHistory, type RouteRecordRaw } from 'vue-router'
import { ApiError } from '@/api/http'
import { useAuthStore } from '@/stores/auth'

export const routes: RouteRecordRaw[] = [
  {
    path: '/login',
    name: 'Login',
    component: () => import('@/views/login/LoginView.vue'),
    meta: { layout: 'blank', public: true, title: '登录' },
  },
  {
    path: '/403',
    name: 'Forbidden',
    component: () => import('@/views/error/ForbiddenView.vue'),
    meta: { layout: 'blank', public: true, title: '无权限' },
  },
  {
    path: '/',
    name: 'Console',
    component: () => import('@/views/console/ConsoleView.vue'),
    meta: { resource: 'menu.console', title: '控制台' },
  },
  {
    path: '/instances',
    name: 'Instances',
    component: () => import('@/views/instances/InstancesView.vue'),
    meta: { resource: 'menu.instances', title: '实例' },
  },
  {
    path: '/tasks',
    name: 'Tasks',
    component: () => import('@/views/tasks/TaskListView.vue'),
    meta: { resource: 'menu.tasks', title: '接入任务' },
  },
  {
    path: '/tasks/:instSchema',
    name: 'TaskDetail',
    component: () => import('@/views/tasks/TaskDetailView.vue'),
    props: true,
    meta: { resource: 'menu.task.detail', title: '接入任务详情' },
  },
  {
    path: '/dwd',
    name: 'Dwd',
    component: () => import('@/views/dwd/DwdView.vue'),
    meta: { resource: 'menu.dwd', title: 'ODS（数仓）' },
  },
  {
    path: '/connectors',
    name: 'Connectors',
    component: () => import('@/views/connectors/ConnectorListView.vue'),
    meta: { resource: 'menu.connectors', title: 'Connector' },
  },
  {
    path: '/connectors/:name',
    name: 'ConnectorDetail',
    component: () => import('@/views/connectors/ConnectorDetailView.vue'),
    props: true,
    meta: { resource: 'menu.connector.detail', title: 'Connector 详情' },
  },
  {
    path: '/readiness',
    name: 'Readiness',
    component: () => import('@/views/readiness/ReadinessView.vue'),
    meta: { resource: 'menu.readiness', title: '落地就绪' },
  },
  {
    path: '/offsets',
    name: 'Offsets',
    component: () => import('@/views/offsets/OffsetsView.vue'),
    meta: { resource: 'menu.offsets', title: '消费延迟' },
  },
  {
    path: '/loads',
    name: 'Loads',
    component: () => import('@/views/loads/LoadsView.vue'),
    meta: { resource: 'menu.loads', title: '加载记录' },
  },
  {
    path: '/alerts',
    name: 'Alerts',
    component: () => import('@/views/alerts/AlertsView.vue'),
    meta: { resource: 'menu.alerts', title: '告警通知' },
  },
  {
    path: '/schema/mysql',
    name: 'SchMysql',
    component: () => import('@/views/schema/MysqlSchemaView.vue'),
    meta: { resource: 'menu.schema.mysql', title: '源表结构' },
  },
  {
    path: '/schema/warehouse',
    name: 'SchWarehouse',
    component: () => import('@/views/schema/WarehouseSchemaView.vue'),
    meta: { resource: 'menu.schema.warehouse', title: '仓内结构' },
  },
  {
    path: '/schema/diff',
    name: 'SchDiff',
    component: () => import('@/views/schema/SchemaDiffView.vue'),
    meta: { resource: 'button.schema.warehouse.diff', title: '对照源表' },
  },
  {
    path: '/schema/history',
    name: 'SchHistory',
    component: () => import('@/views/schema/SchemaHistoryView.vue'),
    meta: { resource: 'menu.schema.history', title: '变更历史' },
  },
  {
    path: '/templates',
    name: 'Templates',
    component: () => import('@/views/templates/TemplateListView.vue'),
    meta: { resource: 'menu.templates', title: 'Connector 模板' },
  },
  {
    path: '/templates/:name',
    name: 'TemplateDetail',
    component: () => import('@/views/templates/TemplateDetailView.vue'),
    props: true,
    meta: { resource: 'menu.templates', title: '模板详情' },
  },
  {
    path: '/approvals',
    name: 'Approvals',
    component: () => import('@/views/approvals/ApprovalView.vue'),
    meta: { resource: 'menu.approvals', title: '操作审批' },
  },
  {
    path: '/roles-permissions',
    name: 'RolesPermissions',
    component: () => import('@/views/users/UserListView.vue'),
    meta: { resource: 'menu.role_access', title: '角色与权限', admin: true },
  },
  {
    path: '/users',
    redirect: { path: '/roles-permissions', query: { tab: 'users' } },
  },
  {
    path: '/permissions',
    redirect: { path: '/roles-permissions', query: { tab: 'permissions' } },
  },
  {
    path: '/audit',
    name: 'Audit',
    component: () => import('@/views/audit/AuditView.vue'),
    meta: { resource: 'menu.audit', title: '审计日志' },
  },
  {
    path: '/health',
    name: 'Health',
    component: () => import('@/views/health/HealthView.vue'),
    meta: { resource: 'menu.health', title: '服务健康' },
  },
  {
    path: '/:pathMatch(.*)*',
    name: 'NotFound',
    component: () => import('@/views/error/NotFoundView.vue'),
    meta: { layout: 'blank', public: true, title: '页面不存在' },
  },
]

const LANDING_ROUTES = [
  { name: 'Console', resource: 'menu.console' },
  { name: 'Instances', resource: 'menu.instances' },
  { name: 'Tasks', resource: 'menu.tasks' },
  { name: 'Dwd', resource: 'menu.dwd' },
  { name: 'Connectors', resource: 'menu.connectors' },
  { name: 'Readiness', resource: 'menu.readiness' },
  { name: 'Offsets', resource: 'menu.offsets' },
  { name: 'Loads', resource: 'menu.loads' },
  { name: 'Alerts', resource: 'menu.alerts' },
  { name: 'SchMysql', resource: 'menu.schema.mysql' },
  { name: 'SchWarehouse', resource: 'menu.schema.warehouse' },
  { name: 'SchHistory', resource: 'menu.schema.history' },
  { name: 'Approvals', resource: 'menu.approvals' },
  { name: 'RolesPermissions', resource: 'menu.role_access', adminOnly: true },
  { name: 'Templates', resource: 'menu.templates' },
  { name: 'Audit', resource: 'menu.audit' },
  { name: 'Health', resource: 'menu.health' },
] as const

export function firstAccessibleRouteName(auth: ReturnType<typeof useAuthStore>): string {
  return (
    LANDING_ROUTES.find(
      (item) => (!('adminOnly' in item) || !item.adminOnly || auth.isAdmin) && auth.canSee(item.resource),
    )?.name ?? 'Forbidden'
  )
}

const router = createRouter({
  history: createWebHistory(import.meta.env.BASE_URL),
  routes,
  scrollBehavior(_to, _from, saved) {
    return saved ?? { top: 0 }
  },
})

router.beforeEach(async (to) => {
  const auth = useAuthStore()
  if (!to.meta.public && !auth.isAuthenticated) {
    return { name: 'Login', query: { redirect: to.fullPath } }
  }
  if (to.name === 'Login' && auth.isAuthenticated) {
    try {
      await auth.loadPermissions()
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        auth.clearSession()
        return
      }
      return { name: 'Forbidden' }
    }
    return { name: firstAccessibleRouteName(auth) }
  }
  if (!to.meta.public && auth.isAuthenticated) {
    try {
      await auth.loadPermissions()
      if (to.meta.admin) await auth.loadCurrentUser()
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        auth.clearSession()
        return { name: 'Login', query: { redirect: to.fullPath } }
      }
      return { name: 'Forbidden' }
    }
    if (to.meta.admin && !auth.isAdmin) return { name: 'Forbidden' }
    if (!auth.canUse(to.meta.resource as string | undefined)) return { name: 'Forbidden' }
  }
})

router.afterEach((to) => {
  const title = (to.meta.title as string | undefined) ?? 'CDC'
  document.title = `CDC · ${title}`
})

export default router
