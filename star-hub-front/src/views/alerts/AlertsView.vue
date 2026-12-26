<script setup lang="ts">
import { onMounted, reactive, ref, watch } from 'vue'
import { message } from 'ant-design-vue'
import { useRoute, useRouter } from 'vue-router'
import { getAlert, getAlerts } from '@/api/index'
import type { AlertLevel, AlertQuery, AlertRow, AlertDeliveryStatus } from '@/api/index'
import ResizableDrawer from '@/components/ResizableDrawer.vue'
import { useAppStore } from '@/stores/app'
import { copyText } from '@/utils/clipboard'
import { handleApiError } from '@/utils/error'
import { TABLE_PAGE_SIZE, tablePagination } from '@/utils/pagination'
import { datePartsInTz, formatUtc, wallClockRangeError, wallClockToIso } from '@/utils/time'

const app = useAppStore()
const route = useRoute()
const router = useRouter()

type QuickRange = '24h' | '7d' | '30d' | ''

const filter = reactive({
  from: undefined as string | undefined,
  to: undefined as string | undefined,
  level: '' as AlertLevel | '',
  delivery_status: '' as AlertDeliveryStatus | '',
  keyword: '',
})
const quickRange = ref<QuickRange>('7d')
const rows = ref<AlertRow[]>([])
const total = ref(0)
const loading = ref(false)
const page = ref(1)
const pageSize = ref(TABLE_PAGE_SIZE)
const stats = reactive({ today: 0, critical: 0, failed: 0, pending: 0 })
const detailOpen = ref(false)
const detailLoading = ref(false)
const detail = ref<AlertRow | null>(null)
let loadGen = 0
let detailGen = 0

function wallClock(date: Date): string {
  const p = datePartsInTz(app.timezone, date)
  return `${p.year}-${p.month}-${p.day} ${p.hour}:${p.minute}:${p.second}`
}

function setQuickRange(range: Exclude<QuickRange, ''>, reload = true) {
  const hours = range === '24h' ? 24 : range === '7d' ? 24 * 7 : 24 * 30
  const now = new Date()
  filter.from = wallClock(new Date(now.getTime() - hours * 3_600_000))
  filter.to = wallClock(now)
  quickRange.value = range
  page.value = 1
  if (reload) void load()
}

function baseQuery(): AlertQuery {
  return {
    keyword: filter.keyword.trim() || undefined,
    level: filter.level || undefined,
    delivery_status: filter.delivery_status || undefined,
    start_at: wallClockToIso(filter.from, app.timezone),
    end_at: wallClockToIso(filter.to, app.timezone),
  }
}

function countOf(result: PromiseSettledResult<Awaited<ReturnType<typeof getAlerts>>>): number {
  return result.status === 'fulfilled' ? result.value.total : 0
}

async function fetchStats(gen: number) {
  const range = {
    keyword: filter.keyword.trim() || undefined,
    start_at: wallClockToIso(filter.from, app.timezone),
    end_at: wallClockToIso(filter.to, app.timezone),
    limit: 1,
    offset: 0,
  } satisfies AlertQuery
  const now = new Date()
  const today = datePartsInTz(app.timezone, now)
  const todayStart = wallClockToIso(`${today.year}-${today.month}-${today.day} 00:00:00`, app.timezone)
  const results = await Promise.allSettled([
    getAlerts({ start_at: todayStart, end_at: now.toISOString(), limit: 1, offset: 0 }),
    getAlerts({ ...range, level: 'critical' }),
    getAlerts({ ...range, delivery_status: 'failed' }),
    getAlerts({ ...range, delivery_status: 'pending' }),
  ])
  if (gen !== loadGen) return
  stats.today = countOf(results[0]!)
  stats.critical = countOf(results[1]!)
  stats.failed = countOf(results[2]!)
  stats.pending = countOf(results[3]!)
}

async function fetchPage(gen: number) {
  const res = await getAlerts({
    ...baseQuery(),
    limit: pageSize.value,
    offset: (page.value - 1) * pageSize.value,
  })
  if (gen !== loadGen) return
  const maxPage = Math.max(1, Math.ceil(res.total / pageSize.value))
  if (page.value > maxPage) {
    page.value = maxPage
    return fetchPage(gen)
  }
  rows.value = res.items
  total.value = res.total
}

async function load() {
  const error = wallClockRangeError(filter.from, filter.to)
  if (error) {
    message.warning(error)
    return
  }
  const gen = ++loadGen
  loading.value = true
  try {
    await Promise.all([fetchPage(gen), fetchStats(gen)])
  } catch (error) {
    if (gen !== loadGen) return
    handleApiError(error, '查询告警失败')
  } finally {
    if (gen === loadGen) loading.value = false
  }
}

function reset() {
  filter.level = ''
  filter.delivery_status = ''
  filter.keyword = ''
  setQuickRange('7d')
}

function levelLabel(level: AlertLevel): string {
  return { critical: '严重', warning: '警告', info: '信息' }[level]
}

function levelColor(level: AlertLevel): string {
  return { critical: 'red', warning: 'orange', info: 'blue' }[level]
}

function deliveryLabel(status: AlertDeliveryStatus): string {
  return { pending: '待投递', sent: '已发送', skipped: '已跳过', failed: '发送失败' }[status]
}

function deliveryColor(status: AlertDeliveryStatus): string {
  return { pending: 'processing', sent: 'success', skipped: 'default', failed: 'error' }[status]
}

async function openAlert(id: number, syncRoute = true) {
  if (syncRoute && String(route.query.id || '') !== String(id)) {
    await router.replace({ query: { ...route.query, id: String(id) } })
    return
  }
  const gen = ++detailGen
  detailOpen.value = true
  detailLoading.value = true
  detail.value = null
  try {
    const row = await getAlert(id)
    if (gen === detailGen) detail.value = row
  } catch (error) {
    if (gen !== detailGen) return
    detailOpen.value = false
    handleApiError(error, '加载告警详情失败')
  } finally {
    if (gen === detailGen) detailLoading.value = false
  }
}

function setDetailOpen(open: boolean) {
  detailOpen.value = open
  if (!open) {
    detailGen += 1
    detail.value = null
    if (route.query.id) {
      const query = { ...route.query }
      delete query.id
      void router.replace({ query })
    }
  }
}

async function copy(value: string, label: string) {
  await copyText(value)
  message.success(`${label}已复制`)
}

function jsonText(value: Record<string, unknown> | null): string {
  return JSON.stringify(value || {}, null, 2)
}

const columns = [
  { title: '产生时间', dataIndex: 'created_at', width: 180 },
  { title: '级别', dataIndex: 'level', width: 90 },
  { title: '告警信息', key: 'content', minWidth: 300 },
  { title: '来源', dataIndex: 'source', width: 160 },
  { title: '飞书投递状态', dataIndex: 'delivery_status', width: 150 },
  { title: '投递时间', dataIndex: 'delivered_at', width: 180 },
  { title: '操作', key: 'ops', width: 70 },
]

watch(
  () => route.query.id,
  (value) => {
    const id = Number(value)
    if (Number.isSafeInteger(id) && id > 0) {
      void openAlert(id, false)
      return
    }
    if (detailOpen.value || detailLoading.value || detail.value) {
      detailGen += 1
      detailOpen.value = false
      detailLoading.value = false
      detail.value = null
    }
  },
  { immediate: true },
)

onMounted(() => {
  setQuickRange('7d', false)
  void load()
})
</script>

<template>
  <div>
    <div class="crumb">数据集成 / 运行 / 告警通知</div>
    <div class="page-h">
      <h1>告警通知</h1>
      <div class="spacer" />
      <a-button v-resource="'button.alert.query'" :loading="loading" @click="load">刷新</a-button>
    </div>

    <div class="stat-row stat-row-4 alert-stats">
      <div class="stat-card"><div class="stat-v">{{ stats.today }}</div><div class="stat-l">今日告警</div></div>
      <div class="stat-card"><div class="stat-v st-warn">{{ stats.critical }}</div><div class="stat-l">严重告警</div></div>
      <div class="stat-card"><div class="stat-v st-warn">{{ stats.failed }}</div><div class="stat-l">飞书投递失败</div></div>
      <div class="stat-card"><div class="stat-v st-info">{{ stats.pending }}</div><div class="stat-l">待投递</div></div>
    </div>

    <div class="filters">
      <div class="f">
        <span>开始 ({{ app.timezone }})</span>
        <a-date-picker
          v-model:value="filter.from"
          show-time
          value-format="YYYY-MM-DD HH:mm:ss"
          placeholder="年 / 月 / 日 --:--"
          style="width: 200px"
          @change="quickRange = ''"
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
          @change="quickRange = ''"
        />
      </div>
      <a-space class="quick-range">
        <a-button :type="quickRange === '24h' ? 'primary' : 'default'" @click="setQuickRange('24h')">近 24 小时</a-button>
        <a-button :type="quickRange === '7d' ? 'primary' : 'default'" @click="setQuickRange('7d')">近 7 天</a-button>
        <a-button :type="quickRange === '30d' ? 'primary' : 'default'" @click="setQuickRange('30d')">近 30 天</a-button>
      </a-space>
      <div class="f">
        <span>告警级别</span>
        <a-select v-model:value="filter.level" style="width: 120px">
          <a-select-option value="">全部级别</a-select-option>
          <a-select-option value="critical">严重</a-select-option>
          <a-select-option value="warning">警告</a-select-option>
          <a-select-option value="info">信息</a-select-option>
        </a-select>
      </div>
      <div class="f">
        <span>飞书投递状态</span>
        <a-select v-model:value="filter.delivery_status" style="width: 140px">
          <a-select-option value="">全部状态</a-select-option>
          <a-select-option value="pending">待投递</a-select-option>
          <a-select-option value="sent">已发送</a-select-option>
          <a-select-option value="skipped">已跳过</a-select-option>
          <a-select-option value="failed">发送失败</a-select-option>
        </a-select>
      </div>
      <div class="f">
        <span>关键词</span>
        <a-input
          v-model:value="filter.keyword"
          allow-clear
          placeholder="标题、正文、来源、附加字段"
          style="width: 240px"
          @press-enter="page = 1; load()"
        />
      </div>
      <a-button @click="reset">重置</a-button>
      <a-button v-resource="'button.alert.query'" type="primary" @click="page = 1; load()">查询</a-button>
    </div>

    <a-table
      :columns="columns"
      :data-source="rows"
      :loading="loading"
      row-key="id"
      size="small"
      :scroll="{ x: 1180 }"
      :pagination="tablePagination({
        current: page,
        pageSize,
        total,
        onChange: (p: number, ps: number) => {
          page = p
          pageSize = ps
          load()
        },
      })"
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.dataIndex === 'created_at'">{{ formatUtc(record.created_at) }}</template>
        <template v-else-if="column.dataIndex === 'level'">
          <a-tag :color="levelColor(record.level)">{{ levelLabel(record.level) }}</a-tag>
        </template>
        <template v-else-if="column.key === 'content'">
          <a v-resource="'button.alert.detail'" class="t1 alert-title" @click="openAlert(record.id)">{{ record.title }}</a>
          <div class="t2 alert-message" :title="record.message">{{ record.message }}</div>
        </template>
        <template v-else-if="column.dataIndex === 'source'"><span class="mono">{{ record.source }}</span></template>
        <template v-else-if="column.dataIndex === 'delivery_status'">
          <a-tag :color="deliveryColor(record.delivery_status)">{{ deliveryLabel(record.delivery_status) }}</a-tag>
          <div v-if="record.delivery_error" class="t2 alert-error" :title="record.delivery_error">{{ record.delivery_error }}</div>
        </template>
        <template v-else-if="column.dataIndex === 'delivered_at'">{{ formatUtc(record.delivered_at) }}</template>
        <template v-else-if="column.key === 'ops'"><a v-resource="'button.alert.detail'" @click="openAlert(record.id)">详情</a></template>
      </template>
      <template #emptyText><span class="st-muted">无匹配告警，请调整检索条件。</span></template>
    </a-table>

    <ResizableDrawer
      :open="detailOpen"
      :title="detail ? `告警详情 #${detail.id}` : '告警详情'"
      :width="680"
      @update:open="setDetailOpen"
    >
      <a-spin :spinning="detailLoading">
        <template v-if="detail">
          <div class="detail-title">
            <h2>{{ detail.title }}</h2>
            <a-tag :color="levelColor(detail.level)">{{ levelLabel(detail.level) }}</a-tag>
          </div>
          <div class="detail-section">
            <div class="section-head"><h3>告警正文</h3><a v-resource="'button.alert.copy'" @click="copy(detail.message, '正文')">复制正文</a></div>
            <div class="pre">{{ detail.message }}</div>
          </div>
          <div class="detail-section detail-grid">
            <div class="detail-key">来源</div><div class="mono">{{ detail.source }}</div>
            <div class="detail-key">产生时间</div><div>{{ formatUtc(detail.created_at) }}</div>
            <div class="detail-key">飞书状态</div><div><a-tag :color="deliveryColor(detail.delivery_status)">{{ deliveryLabel(detail.delivery_status) }}</a-tag></div>
            <div class="detail-key">投递时间</div><div>{{ formatUtc(detail.delivered_at) }}</div>
          </div>
          <div class="detail-section">
            <div class="section-head"><h3>extra_json</h3><a v-resource="'button.alert.copy'" @click="copy(jsonText(detail.extra_json), 'JSON')">复制 JSON</a></div>
            <div class="pre">{{ jsonText(detail.extra_json) }}</div>
          </div>
          <div v-if="detail.delivery_error" class="detail-section">
            <div class="section-head"><h3>投递错误</h3><a v-resource="'button.alert.copy'" @click="copy(detail.delivery_error || '', '错误信息')">复制错误</a></div>
            <div class="pre st-warn">{{ detail.delivery_error }}</div>
          </div>
        </template>
      </a-spin>
    </ResizableDrawer>
  </div>
</template>

<style scoped>
.alert-stats {
  margin-bottom: 12px;
}

.quick-range {
  align-self: flex-end;
  padding-bottom: 1px;
}

.alert-title {
  display: block;
}

.alert-message,
.alert-error {
  max-width: 520px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.detail-title,
.section-head {
  display: flex;
  align-items: center;
  gap: 10px;
}

.detail-title h2,
.section-head h3 {
  margin: 0;
}

.section-head {
  justify-content: space-between;
  margin-bottom: 8px;
}

.detail-section {
  margin-bottom: 18px;
}

.detail-grid {
  display: grid;
  grid-template-columns: 100px minmax(0, 1fr);
  gap: 10px 16px;
  padding: 12px;
  border: 1px solid var(--line);
  border-radius: 6px;
}

.detail-key {
  color: var(--muted);
}
</style>
