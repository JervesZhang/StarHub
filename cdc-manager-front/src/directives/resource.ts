import type { Directive, DirectiveBinding } from 'vue'
import { effectScope, watchEffect, type EffectScope } from 'vue'
import { useAuthStore } from '@/stores/auth'

type ResourceElement = HTMLElement & {
  __resourceDisplay?: string
  __resourceScope?: EffectScope
}

function apply(el: ResourceElement, binding: DirectiveBinding<string>) {
  el.__resourceScope?.stop()
  el.__resourceDisplay ??= el.style.display
  const scope = effectScope()
  scope.run(() => {
    const auth = useAuthStore()
    watchEffect(() => {
      el.style.display = auth.canUse(binding.value) ? (el.__resourceDisplay || '') : 'none'
      if (auth.needsApproval(binding.value)) {
        el.dataset.requiresApproval = 'true'
        el.title = el.title || '该操作提交后需管理员审批'
      } else {
        delete el.dataset.requiresApproval
      }
    })
  })
  el.__resourceScope = scope
}

export const resourceDirective: Directive<ResourceElement, string> = {
  mounted: apply,
  updated: apply,
  unmounted(el) {
    el.__resourceScope?.stop()
  },
}
