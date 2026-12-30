<script setup lang="ts">
import { ref, reactive, computed, onMounted, onUnmounted, watch } from 'vue'
import { message } from 'ant-design-vue'
import { getConnectors, refreshConnectors, getInstances } from '@/api/index'
import type { Connector, Instance } from '@/api/types'
import { useAppStore } from '@/stores/app'
import { CONNECTOR_STATE_LABEL, connectorLanding, connectorRun, connectorRunState, landCls, replaceConnector } from '@/utils/status'
import { handleApiError, withCatalogLoad } from '@/utils/error'
import { formatUtc } from '@/utils/time'
import { tablePagination } from '@/utils/pagination'
import ConnectorActions from '@/components/ConnectorActions.vue'
import { useResourceTabs } from '@/composables/useResourceTabs'

const POLL_MS = 30_000
const app = useAppStore()
const allConns = ref<Connector[]>([])
const instances = ref<Instance[]>([])
const loading = ref(false)
const activeTab = ref('all')
const CONNECTOR_TABS = [
  { key: 'all', label: '全部', resource: 'tab.connectors.all' },
  { key: 'source', label: 'Source', resource: 'tab.connectors.source' },
  { key: 'sink', label: 'Sink', resource: 'tab.connectors.sink' },
  { key: 'schema_sink', label: 'Schema Sink', resource: 'tab.connectors.schema_sink' },
] as const
const { visibleTabs } = useResourceTabs(activeTab, CONNECTOR_TABS)
const filter = reactive({
  q: '',
  inst: undefined as string | undefined,
  schema: undefined as string | undefined,
  run: undefined as string | undefined,
})
let pollTimer: ReturnType<typeof setInterval> | null = null

async function load(silent = false) {
  if (!silent) loading.value = true
  try {
    await withCatalogLoad(() => app.loadCatalog())
    ;[allConns.value, instances.value] = await Promise.all([getConnectors(), getInstances()])
  } catch (e) {
    if (!silent) handleApiError(e, '加载 Connector 失败')
  } finally {
    if (!silent) loading.value = false
  }
}
onMounted(() => {
  void load()
  pollTimer = setInterval(() => {
    const moreOpen = Array.from(document.querySelectorAll('.ant-dropdown')).some(
      (el) => !el.classList.contains('ant-dropdown-hidden'),
    )
    if (!moreOpen && !loading.value) void load(true)
  }, POLL_MS)
})
onUnmounted(() => {
  if (pollTimer) clearInterval(pollTimer)
})
watch(() => filter.inst, () => {
  filter.schema = undefined
})

function onConnectorChanged(updated: Connector) {
  allConns.value = replaceConnector(allConns.value, updated)
}

function onConnectorDeleted(name: string) {
  allConns.value = allConns.value.filter((c) => c.name !== name)
}

async function refresh() {
  try {
    await refreshConnectors()
    message.success('已刷新全部状态')
    load()
  } catch (e) {
    handleApiError(e, '刷新失败')
  }
}

function scopedConns() {
  let rows = allConns.value
  if (filter.inst) {
    rows = rows.filter((c) => c.instance_name === filter.inst || c.role === 'schema_sink')
  }
  if (filter.schema) {
    rows = rows.filter((c) => c.schema_name === filter.schema || c.role === 'schema_sink')
  }
  return rows
}

function matchTab(role: string, tab: string) {
  if (tab === 'all') return true
  if (tab === 'source') return role === 'source' || role === 'source_init'
  return role === tab
}

const displayConns = computed(() => {
  let rows = scopedConns().filter((c) => matchTab(c.role, activeTab.value))
  if (filter.run) rows = rows.filter((c) => connectorRunState(c) === filter.run)
  if (filter.q) {
    const q = filter.q.toLowerCase()
    rows = rows.filter((c) => `${c.name}${c.instance_name}${c.schema_name || ''}`.toLowerCase().includes(q))
  }
  return rows
})

function tabCount(role: string) {
  return scopedConns().filter((c) => matchTab(c.role, role)).length
}

function runOf(record: unknown) {
  return connectorRun(record as Connector)
}

function landOf(record: unknown) {
  return connectorLanding(record as Connector, app.inventory)
}

const columns = [
  { title: 'Connector', key: 'name', width: 300 },
  { title: '平台 / 类型', key: 'plat', width: 140 },
  { title: '运行状态', key: 'run', width: 100 },
  { title: '对象存储数据落地', key: 'land', width: 150 },
  { title: '创建 / 检查', key: 'times', width: 180 },
  { title: '操作', key: 'ops', width: 140 },
]
const schemaOptions = computed(() => app.schemasOf(filter.inst))
const runOptions = Object.entries(CONNECTOR_STATE_LABEL).map(([value, label]) => ({ value, label }))
</script>

<template>
  <div>
    <div class="crumb">数据集成 / 运行 / CDC Connector</div>
    <div class="page-h">
      <h1>CDC Connector</h1>
      <div style="flex: 1" />
      <a-button v-if="visibleTabs.length" v-resource="'button.status.connectors_refresh'" @click="refresh">刷新</a-button>
    </div>

    <a-tabs v-model:active-key="activeTab" size="small">
      <a-tab-pane
        v-for="tab in visibleTabs"
        :key="tab.key"
        :tab="`${tab.label} (${tabCount(tab.key)})`"
      />
    </a-tabs>

    <a-empty v-if="!visibleTabs.length" description="当前角色无可见标签页" />

    <div v-if="visibleTabs.length" class="filters">
      <div class="f">
        <span>关键词</span>
        <a-input v-model:value="filter.q" placeholder="Connector 名或实例.库" style="width: 220px" allow-clear />
      </div>
      <div class="f">
        <span>实例</span>
        <a-select v-model:value="filter.inst" style="width: 150px" allow-clear placeholder="全部实例" show-search>
          <a-select-option v-for="i in instances" :key="i.name" :value="i.name">{{ i.name }}</a-select-option>
        </a-select>
      </div>
      <div class="f">
        <span>库</span>
        <a-select v-model:value="filter.schema" style="width: 150px" allow-clear placeholder="全部库" show-search :disabled="!filter.inst">
          <a-select-option v-for="s in schemaOptions" :key="s" :value="s">{{ s }}</a-select-option>
        </a-select>
      </div>
      <div class="f">
        <span>运行状态</span>
        <a-select v-model:value="filter.run" style="width: 140px" allow-clear placeholder="全部" :options="runOptions" />
      </div>
      <a-button @click="filter.q = ''; filter.inst = undefined; filter.schema = undefined; filter.run = undefined">重置</a-button>
      <a-button v-resource="'button.connector.query'" type="primary" @click="load()">查询</a-button>
    </div>

    <a-table
      v-if="visibleTabs.length"
      :columns="columns"
      :data-source="displayConns"
      :loading="loading"
      row-key="name"
      size="small"
      :pagination="tablePagination()"
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.key === 'name'">
          <div class="t1 mono">{{ record.name }}</div>
          <div class="t2">
            {{
              record.role === 'schema_sink'
                ? '全局复用 · 不阻断闸门'
                : `#${record.role} · ${record.schema_name ? `${record.instance_name}.${record.schema_name}` : record.instance_name}`
            }}
          </div>
        </template>
        <template v-else-if="column.key === 'plat'">{{ record.instance_name || '—' }} / {{ record.role }}</template>
        <template v-else-if="column.key === 'run'">
          <span :class="runOf(record)[1]">{{ runOf(record)[0] }}</span>
        </template>
        <template v-else-if="column.key === 'land'">
          <a-tooltip v-if="record.role === 'schema_sink'" title="不阻断闸门">
            <span :class="landCls(landOf(record))">{{ landOf(record) }}</span>
          </a-tooltip>
          <span v-else :class="landCls(landOf(record))">{{ landOf(record) }}</span>
        </template>
        <template v-else-if="column.key === 'times'">
          <div>{{ formatUtc(record.created_at) }}</div>
          <div class="t2">{{ formatUtc(record.status?.checked_at) }}</div>
        </template>
        <template v-else-if="column.key === 'ops'">
          <ConnectorActions :connector="record as Connector" mode="menu" show-detail @changed="onConnectorChanged" @deleted="onConnectorDeleted" />
        </template>
      </template>
    </a-table>
  </div>
</template>
