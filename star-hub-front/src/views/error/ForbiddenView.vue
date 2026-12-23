<script setup lang="ts">
import { ref } from 'vue'
import { useRouter } from 'vue-router'
import { message } from 'ant-design-vue'
import { ApiError } from '@/api/http'
import { firstAccessibleRouteName } from '@/router'
import { useAuthStore } from '@/stores/auth'

const router = useRouter()
const auth = useAuthStore()
const loading = ref(false)

async function goToAllowedPage() {
  if (!auth.isAuthenticated) {
    await router.push({ name: 'Login' })
    return
  }
  loading.value = true
  try {
    await auth.loadPermissions()
    const target = firstAccessibleRouteName(auth)
    if (target === 'Forbidden') {
      message.warning('当前角色没有可访问页面')
      return
    }
    await router.push({ name: target })
  } catch (err) {
    if (err instanceof ApiError && err.status === 401) {
      auth.clearSession()
      await router.push({ name: 'Login' })
      return
    }
    message.error('权限加载失败，请稍后重试')
  } finally {
    loading.value = false
  }
}
</script>

<template>
  <div style="display:flex;align-items:center;justify-content:center;height:100vh;flex-direction:column;gap:16px">
    <h1 style="font-size:48px;margin:0;color:#ddd">403</h1>
    <p class="hint">无权限访问</p>
    <a-button type="primary" :loading="loading" @click="goToAllowedPage">返回可访问页面</a-button>
  </div>
</template>
