<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { useRouter, useRoute } from 'vue-router'
import { firstAccessibleRouteName } from '@/router'
import { message } from 'ant-design-vue'
import { useAuthStore } from '@/stores/auth'
import { ApiError } from '@/api/http'
import {
  isSsoTokenMessage,
  queryLocalNetworkAccess,
  ssoIframeUrl,
  ssoNeedsLocalNetworkAccess,
  ssoTrustedOrigin,
  watchLocalNetworkAccess,
} from '@/utils/sso'

const router = useRouter()
const route = useRoute()
const authStore = useAuthStore()

const username = ref('admin')
const password = ref('admin')
const loading = ref(false)
const iframeRef = ref<HTMLIFrameElement | null>(null)
const iframeNonce = ref(0)
const lanDenied = ref(false)

const useLocalForm = computed(() => route.query.local === '1')

const authUrl = computed(() => ssoIframeUrl())
const trustedOrigin = computed(() => ssoTrustedOrigin())
let ssoInflight = false

function redirectAfterLogin(): void {
  const raw = typeof route.query.redirect === 'string' ? route.query.redirect : ''
  const target = raw.startsWith('/') && !raw.startsWith('//')
    ? raw
    : { name: firstAccessibleRouteName(authStore) }
  void router.push(target)
}

async function receiveMessage(event: MessageEvent): Promise<void> {
  if (trustedOrigin.value && event.origin !== trustedOrigin.value) {
    return
  }
  if (iframeRef.value?.contentWindow && event.source !== iframeRef.value.contentWindow) {
    return
  }
  if (!isSsoTokenMessage(event.data) || ssoInflight) {
    return
  }
  ssoInflight = true
  try {
    await authStore.acceptSsoToken(event.data.token)
    redirectAfterLogin()
  } catch (e: unknown) {
    ssoInflight = false
    if (e instanceof ApiError && e.status === 403) {
      return
    }
    const msg = e instanceof Error ? e.message : '登录失败'
    message.error(msg)
  }
}

function reloadIframe(): void {
  iframeNonce.value += 1
  lanDenied.value = false
}

async function handleLogin() {
  if (!username.value || !password.value) {
    message.warning('请填写用户名和密码')
    return
  }
  loading.value = true
  try {
    await authStore.login({ username: username.value, password: password.value })
    redirectAfterLogin()
  } catch (e: unknown) {
    const msg = e instanceof Error ? e.message : '登录失败'
    message.error(msg.includes('invalid username') ? '用户名或密码错误' : msg)
  } finally {
    loading.value = false
  }
}

let stopWatchLan: (() => void) | undefined

onMounted(() => {
  window.addEventListener('message', receiveMessage, false)
  if (useLocalForm.value || !ssoNeedsLocalNetworkAccess()) {
    return
  }
  void queryLocalNetworkAccess().then((state) => {
    lanDenied.value = state === 'denied'
  })
  stopWatchLan = watchLocalNetworkAccess((state) => {
    if (state === 'granted') {
      reloadIframe()
      return
    }
    lanDenied.value = state === 'denied'
  })
})

onBeforeUnmount(() => {
  window.removeEventListener('message', receiveMessage, false)
  stopWatchLan?.()
})
</script>

<template>
  <div v-if="useLocalForm" class="login-wrap">
    <div class="login-card">
      <div class="login-logo">
        <span class="login-logo-mark">C</span>
        <span class="login-logo-text">CDC 控制台</span>
      </div>
      <p class="hint" style="margin-bottom: 20px">本地账号登录</p>

      <div style="display:flex;flex-direction:column;gap:12px">
        <div>
          <div style="font-size:13px;margin-bottom:4px">用户名</div>
          <a-input v-model:value="username" placeholder="用户名" allow-clear @pressEnter="handleLogin" />
        </div>
        <div>
          <div style="font-size:13px;margin-bottom:4px">密码</div>
          <a-input-password v-model:value="password" placeholder="密码" @pressEnter="handleLogin" />
        </div>
        <a-button
          type="primary"
          :loading="loading"
          block
          style="margin-top:8px"
          @click="handleLogin"
        >
          登录
        </a-button>
      </div>
    </div>
  </div>
  <div v-else class="rd-login">
    <div v-if="lanDenied" class="rd-login-hint">
      <h2>浏览器拦截了内网登录页</h2>
      <p>
        Chrome 的 Local Network Access 可能阻止 SSO iframe 访问公司内网。请在地址栏站点权限中允许「本地网络访问」，然后重新加载二维码。
      </p>
      <a-button type="primary" @click="reloadIframe">重新加载</a-button>
    </div>
    <iframe
      :key="iframeNonce"
      ref="iframeRef"
      class="rd-login-iframe"
      :class="{ 'rd-login-iframe--hidden': lanDenied }"
      crossorigin="anonymous"
      :src="authUrl"
      allow="local-network-access *; local-network *; loopback-network *"
      title="统一登录"
    />
  </div>
</template>

<style scoped>
.login-wrap {
  position: fixed;
  inset: 0;
  background: var(--page);
  display: flex;
  align-items: center;
  justify-content: center;
}

.login-card {
  width: 360px;
  background: #fff;
  border: 1px solid var(--line);
  border-radius: 8px;
  padding: 28px 24px;
}

.login-logo {
  display: flex;
  align-items: center;
  gap: 8px;
  margin-bottom: 8px;
}

.login-logo-mark {
  width: 28px;
  height: 28px;
  border-radius: 6px;
  background: var(--brand);
  color: #fff;
  display: grid;
  place-items: center;
  font-weight: 700;
  font-size: 14px;
}

.login-logo-text {
  font-size: 20px;
  font-weight: 700;
  color: var(--text);
}

.rd-login {
  position: fixed;
  inset: 0;
  background: #fff;
}

.rd-login-iframe {
  width: 100%;
  height: 100%;
  border: 0;
  display: block;
}

.rd-login-iframe--hidden {
  display: none;
}

.rd-login-hint {
  max-width: 480px;
  margin: 80px auto;
  padding: 0 24px;
  color: var(--text);
}

.rd-login-hint h2 {
  font-size: 18px;
  margin: 0 0 12px;
}

.rd-login-hint p {
  color: var(--muted);
  margin: 0 0 16px;
  line-height: 1.6;
}
</style>
