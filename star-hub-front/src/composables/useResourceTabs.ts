import { computed, watchEffect, type Ref } from 'vue'
import { useAuthStore } from '@/stores/auth'

export interface ResourceTab<T extends string = string> {
  key: T
  resource: string
}

/** Keep the selected tab on the first resource the current user can see. */
export function useResourceTabs<K extends string, T extends ResourceTab<K>>(
  activeKey: Ref<K>,
  tabs: readonly T[],
) {
  const auth = useAuthStore()

  const visibleTabs = computed(() => tabs.filter((tab) => auth.canSee(tab.resource)))
  const canSeeTab = (key: K) => visibleTabs.value.some((tab) => tab.key === key)

  watchEffect(() => {
    if (!canSeeTab(activeKey.value) && visibleTabs.value[0]) {
      activeKey.value = visibleTabs.value[0].key
    }
  })

  return { visibleTabs, canSeeTab }
}
