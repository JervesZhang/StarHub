<script setup lang="ts">
import { useRouter } from 'vue-router'
const router = useRouter()
</script>

<template>
  <div style="display:flex;align-items:center;justify-content:center;height:100vh;flex-direction:column;gap:16px">
    <h1 style="font-size:48px;margin:0;color:#ddd">404</h1>
    <p class="hint">页面不存在</p>
    <a-button type="primary" @click="router.push('/console')">返回控制台</a-button>
  </div>
</template>
