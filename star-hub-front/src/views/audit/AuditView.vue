<script setup lang="ts">
import { ref, reactive, onMounted, watch } from 'vue'
import { useRoute } from 'vue-router'
import { message } from 'ant-design-vue'
import { getAudit } from '@/api/index'
import type { AuditRow } from '@/api/types'
import { useAppStore } from '@/stores/app'
import { defaultAuditRange, formatUtc, wallClockRangeError, wallClockToIso } from '@/utils/time'
import { handleApiError } from '@/utils/error'
import { TABLE_PAGE_SIZE, tablePagination } from '@/utils/pagination'
import UnifiedAuditTable from './UnifiedAuditTable.vue'

const app = useAppStore()
const route = useRoute()
const activeKind = ref('business')
watch(() => route.query.kind, kind => { activeKind.value = kind === 'api' || kind === 'component-calls' ? kind : 'business' }, { immediate: true })
const filter = reactive({
  action: '',
  target: '',
  operator: '',
  from: undefined as string | undefined,
  to: undefined as string | undefined,
})
const rows = ref<AuditRow[]>([])
const total = ref(0)
const loading = ref(false)
const page = ref(1)
const pageSize = ref(TABLE_PAGE_SIZE)
let loadGen = 0

async function load() {
  const err = wallClockRangeError(filter.from, filter.to)
  if (err) {
    message.warning(err)
    return
  }
  const gen = ++loadGen
  loading.value = true
  try {
    await fetchPage(gen)
    if (gen !== loadGen) return
  } catch (e) {
    if (gen !== loadGen) return
    handleApiError(e, '查询审计失败')
  } finally {
    if (gen === loadGen) loading.value = false
  }
}

async function fetchPage(gen: number) {
  const res = await getAudit({
    action: filter.action || undefined,
    target: filter.target || undefined,
    operator: filter.operator || undefined,
    from: wallClockToIso(filter.from, app.timezone),
    to: wallClockToIso(filter.to, app.timezone),
    limit: pageSize.value,
    offset: (page.value - 1) * pageSize.value,
  })
  if (gen !== loadGen) return
  const maxPage = Math.max(1, Math.ceil((res.count || 0) / pageSize.value) || 1)
  if (page.value > maxPage) {
    page.value = maxPage
    return fetchPage(gen)
  }
  rows.value = res.items
  total.value = res.count
}
onMounted(() => {
  const d = defaultAuditRange(app.timezone)
  filter.from = d.from
  filter.to = d.to
  load()
})

function detailText(d: unknown) {
  if (d == null) return '—'
  return typeof d === 'string' ? d : JSON.stringify(d)
}

function nowrapCell() {
  return { class: 'nowrap-cell' }
}
</script>

<template>
  <div>
    <div class="crumb">数据集成 / 系统 / 审计日志</div>
    <h1 style="margin: 0 0 12px; font-size: 24px; font-weight: 700">审计日志</h1>
    <a-radio-group v-model:value="activeKind" style="margin-bottom: 12px" button-style="solid">
      <a-radio-button value="business">业务审计</a-radio-button>
      <a-radio-button value="api">平台 API</a-radio-button>
      <a-radio-button value="component-calls">外部组件调用</a-radio-button>
    </a-radio-group>
    <UnifiedAuditTable v-if="activeKind === 'api' || activeKind === 'component-calls'" :key="activeKind" :kind="activeKind" />
    <template v-else>
    <div class="filters">
      <div class="f">
        <span>开始 ({{ app.timezone }})</span>
        <a-date-picker
          v-model:value="filter.from"
          show-time
          value-format="YYYY-MM-DD HH:mm:ss"
          placeholder="年 / 月 / 日 --:--"
          style="width: 200px"
        />
      </div>
      <div class="f">
        <span>结束 ({{ app.timezone }})</span>
        <a-date-picker
          v-model:value="filter.to"
          show-time
          value-format="YYYY-MM-DD HH:mm:ss"
          placeholder="年 / 月 / 日 --:--"
          style="width: 200px"
        />
      </div>
      <div class="f">
        <span>action</span>
        <a-input v-model:value="filter.action" placeholder="create_schema" style="width: 160px" allow-clear />
      </div>
      <div class="f">
        <span>target</span>
        <a-input v-model:value="filter.target" placeholder="mysql_a.orders" style="width: 180px" allow-clear />
      </div>
      <div class="f">
        <span>操作人</span>
        <a-input v-model:value="filter.operator" placeholder="admin" style="width: 120px" allow-clear />
      </div>
      <a-button v-resource="'button.audit.query'" type="primary" @click="page = 1; load()">查询</a-button>
    </div>
    <a-table
      :data-source="rows"
      :loading="loading"
      row-key="id"
      size="small"
      :pagination="
        tablePagination({
          current: page,
          pageSize,
          total,
          onChange: (p: number, ps: number) => {
            page = p
            pageSize = ps
            load()
          },
        })
      "
      :columns="[
        { title: '时间', dataIndex: 'created_at', customCell: nowrapCell },
        { title: '操作人', dataIndex: 'operator_display_name', customCell: nowrapCell },
        { title: 'action', dataIndex: 'action', customCell: nowrapCell },
        { title: 'target', dataIndex: 'target', customCell: nowrapCell },
        { title: 'detail', key: 'detail' },
      ]"
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.dataIndex === 'created_at'">{{ formatUtc(record.created_at) }}</template>
        <template v-else-if="column.dataIndex === 'target'"><span class="mono">{{ record.target }}</span></template>
        <template v-else-if="column.key === 'detail'"><span class="t2">{{ detailText(record.detail) }}</span></template>
      </template>
    </a-table>
    </template>
  </div>
</template>

<style scoped>
:deep(.nowrap-cell) {
  white-space: nowrap;
}
</style>
