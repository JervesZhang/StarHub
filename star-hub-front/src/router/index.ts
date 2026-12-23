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
    redirect: '/console',
  },
  {
    path: '/console',
    name: 'Console',
    component: () => import('@/views/console/ConsoleView.vue'),
    meta: { resource: 'menu.console', title: '控制台' },
  },
  {
    path: '/jobs',
    name: 'Jobs',
    component: () => import('@/views/jobs/JobListView.vue'),
    meta: { resource: 'menu.jobs', title: '接入任务' },
  },
  {
    path: '/jobs/:jobId',
    name: 'JobDetail',
    component: () => import('@/views/jobs/JobDetailView.vue'),
    props: true,
    meta: { resource: 'menu.job.detail', title: '接入详情' },
  },
  {
    path: '/sources',
    name: 'Sources',
    component: () => import('@/views/sources/SourcesView.vue'),
    meta: { resource: 'menu.sources', title: '数据源' },
  },
  {
    path: '/connectors',
    name: 'Connectors',
    component: () => import('@/views/connectors/ConnectorListView.vue'),
    meta: { resource: 'menu.connectors', title: 'CDC Connector' },
  },
  {
    path: '/connectors/:name',
    name: 'ConnectorDetail',
    component: () => import('@/views/connectors/ConnectorDetailView.vue'),
    props: true,
    meta: { resource: 'menu.connector.detail', title: 'CDC Connector 详情' },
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
    meta: { resource: 'menu.offsets', title: 'CDC 消费延迟' },
  },
  {
    path: '/runs',
    name: 'Runs',
    component: () => import('@/views/runs/RunListView.vue'),
    meta: { resource: 'menu.runs', title: '调度运行' },
  },
  {
    path: '/runs/:dagId/:runId',
    name: 'RunDetail',
    component: () => import('@/views/runs/RunDetailView.vue'),
    props: true,
    meta: { resource: 'menu.run.detail', title: '运行详情' },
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
    meta: { resource: 'menu.schema.mysql', title: 'CDC 源表结构' },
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
    meta: { resource: 'menu.schema.warehouse', title: '源 / 仓对照' },
  },
  {
    path: '/schema/history',
    name: 'SchHistory',
    component: () => import('@/views/schema/SchemaHistoryView.vue'),
    meta: { resource: 'menu.schema.history', title: 'CDC 变更历史' },
  },
  {
    path: '/classify',
    name: 'Classify',
    component: () => import('@/views/classify/ClassifyListView.vue'),
    meta: { resource: 'menu.classify', title: '分级分类标注' },
  },
  {
    path: '/classify/:taskId',
    name: 'ClassifyDetail',
    component: () => import('@/views/classify/ClassifyDetailView.vue'),
    props: true,
    meta: { resource: 'menu.classify.detail', title: '标注详情' },
  },
  {
    path: '/sql-engine',
    name: 'SqlEngine',
    component: () => import('@/views/engine/SqlEngineView.vue'),
    meta: { resource: 'menu.sql_engine', title: '湖仓引擎', admin: true },
  },
  {
    path: '/templates',
    name: 'Templates',
    component: () => import('@/views/templates/TemplateListView.vue'),
    meta: { resource: 'menu.templates', title: 'CDC Connector 模板' },
  },
  {
    path: '/templates/:name',
    name: 'TemplateDetail',
    component: () => import('@/views/templates/TemplateDetailView.vue'),
    props: true,
    meta: { resource: 'menu.template.detail', title: '模板详情' },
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
    path: '/instances',
    redirect: { path: '/sources', query: { tab: 'mysql' } },
  },
  {
    path: '/tasks',
    redirect: '/jobs',
  },
  {
    path: '/tasks/:instSchema',
    redirect: (to) => `/jobs/${encodeURIComponent(String(to.params.instSchema || ''))}`,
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
  { name: 'Sources', resource: 'menu.sources' },
  { name: 'Jobs', resource: 'menu.jobs' },
  { name: 'Connectors', resource: 'menu.connectors' },
  { name: 'Offsets', resource: 'menu.offsets' },
  { name: 'Readiness', resource: 'menu.readiness' },
  { name: 'Runs', resource: 'menu.runs' },
  { name: 'Alerts', resource: 'menu.alerts' },
  { name: 'SchMysql', resource: 'menu.schema.mysql' },
  { name: 'SchHistory', resource: 'menu.schema.history' },
  { name: 'SchWarehouse', resource: 'menu.schema.warehouse' },
  { name: 'Classify', resource: 'menu.classify' },
  { name: 'Approvals', resource: 'menu.approvals' },
  { name: 'RolesPermissions', resource: 'menu.role_access', adminOnly: true },
  { name: 'Audit', resource: 'menu.audit' },
  { name: 'Health', resource: 'menu.health' },
  { name: 'SqlEngine', resource: 'menu.sql_engine', adminOnly: true },
  { name: 'Templates', resource: 'menu.templates' },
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
    const redirect = typeof to.query.redirect === 'string' ? to.query.redirect : ''
    if (redirect.startsWith('/') && !redirect.startsWith('//')) return redirect
    if (auth.canSee('menu.console')) return { name: 'Console' }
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
    if (to.name === 'Console' && !auth.canSee('menu.console')) {
      return { name: firstAccessibleRouteName(auth) }
    }
  }
})

router.afterEach((to) => {
  const title = (to.meta.title as string | undefined) ?? 'StarHub'
  document.title = `StarHub · ${title}`
})

export default router
