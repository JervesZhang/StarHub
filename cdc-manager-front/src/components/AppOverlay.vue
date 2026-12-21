<script setup lang="ts">
/**
 * 全屏表单层，对齐 PRD overlay（新建接入 / 实例 / DWD）。
 */
const props = withDefaults(
  defineProps<{
    open: boolean
    title: string
    destroyOnClose?: boolean
  }>(),
  { destroyOnClose: true },
)

const emit = defineEmits<{
  'update:open': [boolean]
}>()

function close() {
  emit('update:open', false)
}

function onKeydown(e: KeyboardEvent) {
  if (e.key === 'Escape') close()
}

watch(
  () => props.open,
  (opened) => {
    document.body.style.overflow = opened ? 'hidden' : ''
    if (opened) window.addEventListener('keydown', onKeydown)
    else window.removeEventListener('keydown', onKeydown)
  },
)

onUnmounted(() => {
  document.body.style.overflow = ''
  window.removeEventListener('keydown', onKeydown)
})
</script>

<template>
  <Teleport to="body">
    <div v-if="open || !destroyOnClose" v-show="open" class="app-overlay" role="dialog" aria-modal="true">
      <div class="ov-h">
        <h1>{{ title }}</h1>
        <div class="ov-spacer" />
        <a-button type="text" @click="close">关闭</a-button>
      </div>
      <div class="ov-b">
        <slot />
      </div>
      <div v-if="$slots.footer" class="ov-f">
        <slot name="footer" />
      </div>
    </div>
  </Teleport>
</template>
