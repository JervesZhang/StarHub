<script setup lang="ts">
/**
 * 可拖拽拉宽的右侧抽屉。拖左侧边缘调整宽度。
 */
const MIN_WIDTH = 400
const MAX_VIEWPORT_RATIO = 0.92

const props = withDefaults(
  defineProps<{
    open: boolean
    title?: string
    width?: number
    minWidth?: number
    maxWidth?: number
    destroyOnClose?: boolean
  }>(),
  {
    width: 560,
    minWidth: MIN_WIDTH,
    maxWidth: 1280,
    destroyOnClose: false,
  },
)

const emit = defineEmits<{
  'update:open': [boolean]
}>()

const currentWidth = ref(props.width)

watch(
  () => [props.open, props.width] as const,
  ([opened, w]) => {
    if (opened) currentWidth.value = w
  },
)

function clampWidth(next: number) {
  const cap = Math.min(props.maxWidth, Math.floor(window.innerWidth * MAX_VIEWPORT_RATIO))
  return Math.min(cap, Math.max(props.minWidth, next))
}

function onResizeStart(e: PointerEvent) {
  e.preventDefault()
  const startX = e.clientX
  const startW = currentWidth.value
  const target = e.currentTarget as HTMLElement
  target.setPointerCapture(e.pointerId)

  const onMove = (ev: PointerEvent) => {
    currentWidth.value = clampWidth(startW + (startX - ev.clientX))
  }
  const onUp = () => {
    target.removeEventListener('pointermove', onMove)
    target.removeEventListener('pointerup', onUp)
    target.removeEventListener('pointercancel', onUp)
  }
  target.addEventListener('pointermove', onMove)
  target.addEventListener('pointerup', onUp)
  target.addEventListener('pointercancel', onUp)
}
</script>

<template>
  <a-drawer
    :open="open"
    :title="title"
    placement="right"
    :width="currentWidth"
    :destroy-on-close="destroyOnClose"
    root-class-name="resizable-drawer"
    @update:open="emit('update:open', $event)"
  >
    <slot />
    <template v-if="$slots.footer" #footer>
      <slot name="footer" />
    </template>
  </a-drawer>
  <Teleport to="body">
    <div
      v-if="open"
      class="drawer-resize-handle"
      title="拖动拉宽"
      :style="{ right: Math.max(0, currentWidth - 6) + 'px' }"
      @pointerdown="onResizeStart"
    />
  </Teleport>
</template>
