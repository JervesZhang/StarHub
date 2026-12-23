import { defineStore } from 'pinia'
import { ref, computed } from 'vue'
import { login as apiLogin, logout as apiLogout, fetchErpCurrentUser, fetchMe, getMyPermissions } from '@/api/index'
import { ApiError, USER_KEY, bindAuthReset } from '@/api/http'
import { clearAuthToken, readAuthToken, writeAuthToken } from '@/utils/auth-token'
import type { PermissionResource, UserRole } from '@/api/types'

export interface UserInfo {
  username: string
  display: string
  email?: string
  memberCode?: string
  role: UserRole
}

function readStoredUser(): UserInfo | null {
  const s = localStorage.getItem(USER_KEY)
  if (!s) return null
  try {
    const u = JSON.parse(s) as Partial<UserInfo>
    if (!u || typeof u.username !== 'string' || !u.username) {
      localStorage.removeItem(USER_KEY)
      return null
    }
    return {
      username: u.username,
      display: typeof u.display === 'string' && u.display ? u.display : u.username,
      email: typeof u.email === 'string' ? u.email : '',
      memberCode: typeof u.memberCode === 'string' ? u.memberCode : '',
      role: typeof u.role === 'string' && u.role ? u.role : 'user',
    }
  } catch {
    localStorage.removeItem(USER_KEY)
    return null
  }
}

function persistUser(info: UserInfo | null): void {
  if (!info) {
    localStorage.removeItem(USER_KEY)
    return
  }
  localStorage.setItem(USER_KEY, JSON.stringify(info))
}

export const useAuthStore = defineStore('auth', () => {
  const token = ref<string | null>(readAuthToken())
  const user = ref<UserInfo | null>(readStoredUser())
  const resources = ref<PermissionResource[]>([])
  const permissionsLoaded = ref(false)
  let permissionsPromise: Promise<void> | null = null
  let currentUserPromise: Promise<void> | null = null
  let sessionVersion = 0

  const isAuthenticated = computed(() => !!token.value)
  const isAdmin = computed(() => user.value?.role === 'admin')
  const permissionMap = computed(() => new Map(resources.value.map((item) => [item.resource_key, item])))

  function canSee(resourceKey?: string): boolean {
    if (!resourceKey || isAdmin.value) return true
    // 普通用户在权限目录加载完成前按不可见处理，避免菜单、Tab 和按钮短暂泄露。
    if (!permissionsLoaded.value) return false
    return permissionMap.value.get(resourceKey)?.visible ?? false
  }

  function boundActionKey(resourceKey: string): string | null {
    return permissionMap.value.get(resourceKey)?.action_key ?? null
  }

  function canExecute(actionKey?: string | null): boolean {
    if (!actionKey || isAdmin.value) return true
    if (!permissionsLoaded.value) return false
    const resource = permissionMap.value.get(actionKey)
    return resource?.resource_type === 'action' && resource.visible
  }

  function canUse(resourceKey?: string): boolean {
    if (!resourceKey || isAdmin.value) return true
    if (!canSee(resourceKey)) return false
    return canExecute(boundActionKey(resourceKey))
  }

  function needsApproval(resourceKey: string): boolean {
    if (isAdmin.value) return false
    const actionKey = boundActionKey(resourceKey) || resourceKey
    return permissionMap.value.get(actionKey)?.requires_approval ?? false
  }

  async function loadPermissions(force = false): Promise<void> {
    const requestToken = token.value
    if (!requestToken) return
    if (permissionsLoaded.value && !force) return
    if (permissionsPromise) return permissionsPromise
    const requestVersion = sessionVersion
    const pending = (async () => {
      const result = await getMyPermissions()
      if (sessionVersion !== requestVersion || token.value !== requestToken) return
      resources.value = result.resources
      if (user.value && user.value.role !== result.role) {
        user.value = { ...user.value, role: result.role }
        persistUser(user.value)
      }
      permissionsLoaded.value = true
    })()
    permissionsPromise = pending
    try {
      await pending
    } finally {
      if (permissionsPromise === pending) permissionsPromise = null
    }
  }

  function applyToken(value: string): void {
    sessionVersion += 1
    token.value = value
    currentUserPromise = null
    permissionsPromise = null
    resources.value = []
    permissionsLoaded.value = false
    writeAuthToken(value)
  }

  function clearSession(): void {
    sessionVersion += 1
    token.value = null
    user.value = null
    currentUserPromise = null
    permissionsPromise = null
    resources.value = []
    permissionsLoaded.value = false
    clearAuthToken()
  }

  bindAuthReset(() => {
    sessionVersion += 1
    token.value = null
    user.value = null
    currentUserPromise = null
    permissionsPromise = null
    resources.value = []
    permissionsLoaded.value = false
    persistUser(null)
  })

  async function loadCurrentUser(): Promise<void> {
    const requestToken = token.value
    if (!requestToken) return
    if (currentUserPromise) {
      await currentUserPromise
      return
    }
    const requestVersion = sessionVersion
    const pending = (async () => {
      const me = requestToken.split('.').length === 3 ? await fetchErpCurrentUser() : await fetchMe()
      if (sessionVersion !== requestVersion || token.value !== requestToken) return
      if (!me?.username) {
        throw new Error('登录响应无效')
      }
      user.value = {
        username: me.username,
        display: me.display_name || me.username,
        email: me.email || '',
        memberCode: me.member_code || '',
        role: me.role || 'user',
      }
      persistUser(user.value)
      await loadPermissions(true)
    })()
    currentUserPromise = pending
    try {
      await pending
    } catch (err: unknown) {
      if (err instanceof ApiError && err.status === 403) {
        void import('@/router').then(({ default: router }) => {
          void router.push({ name: 'Forbidden' })
        })
      }
      throw err
    } finally {
      if (currentUserPromise === pending) {
        currentUserPromise = null
      }
    }
  }

  async function acceptSsoToken(value: string): Promise<void> {
    if (!value) return
    applyToken(value)
    try {
      await loadCurrentUser()
    } catch (err: unknown) {
      if (err instanceof ApiError && err.status === 401) {
        clearSession()
      }
      throw err
    }
  }

  async function login(params: { username: string; password: string }): Promise<void> {
    const result = await apiLogin(params)
    if (!result?.token || !result.user?.username) {
      throw new Error('登录响应无效')
    }
    applyToken(result.token)
    user.value = {
      username: result.user.username,
      display: result.user.display_name || result.user.username,
      role: result.user.role || 'user',
    }
    persistUser(user.value)
    await loadPermissions(true)
  }

  async function logout(): Promise<void> {
    await apiLogout()
    clearSession()
  }

  return {
    token,
    user,
    isAuthenticated,
    isAdmin,
    resources,
    permissionsLoaded,
    canSee,
    canExecute,
    canUse,
    boundActionKey,
    needsApproval,
    loadPermissions,
    applyToken,
    acceptSsoToken,
    loadCurrentUser,
    clearSession,
    login,
    logout,
  }
})
