<script setup lang="ts">
import { ref, reactive, computed, onMounted } from 'vue'
import { useRoute } from 'vue-router'
import { message } from 'ant-design-vue'
import { getOffsets, collectOffsets, getBinlogOffsets, collectBinlogOffsets } from '@/api/index'
import type { OffsetRow, BinlogOffsetRow } from '@/api/types'
import HourRangeFilters from '@/components/HourRangeFilters.vue'
import { useAppStore } from '@/stores/app'
import { formatUtc, hourRangeError, parseHourKey, previousToNextHourRange, zonedRangeIso } from '@/utils/time'
import { handleApiError, withCatalogLoad } from '@/utils/error'
import { filterSelectOption, toSelectOptions } from '@/utils/select'
import { tablePagination } from '@/utils/pagination'
import { useResourceTabs } from '@/composables/useResourceTabs'

const OFFSET_QUERY_LIMIT = 2000
const route = useRoute()
const app = useAppStore()

type OffsetTab = 'kafka' | 'binlog' | 'schema'
const activeTab = ref<OffsetTab>('kafka')
const { visibleTabs, canSeeTab } = useResourceTabs(activeTab, [
  { key: 'kafka', resource: 'tab.offsets.kafka' },
  { key: 'binlog', resource: 'tab.offsets.binlog' },
  { key: 'schema', resource: 'tab.offsets.schema' },
])

const filter = reactive({
  ...previousToNextHourRange('Asia/Shanghai'),
  inst: '' as string,
  schema: '' as string,
  table: undefined as string | undefined,
  role: undefined as string | undefined,
})
const schemas = computed(() => app.schemasOf(filter.inst))
const tables = computed(() => app.tablesOf(filter.inst, filter.schema))
const schemaOptions = computed(() => toSelectOptions(schemas.value))
const tableOptions = computed(() => toSelectOptions(tables.value))
const instanceOptions = computed(() => app.instances.map((i) => ({ value: i.name, label: i.name })))
const roleOptions = [
  { value: 'source', label: '增量 source' },
  { value: 'source_init', label: '初始化 source_init' },
]
const kafkaRows = ref<OffsetRow[]>([])
const schemaOffsetRows = ref<OffsetRow[]>([])
const binlogRows = ref<BinlogOffsetRow[]>([])
const loading = ref(false)
let loadGen = 0

async function loadKafka() {
  const gen = ++loadGen
  const inst = filter.inst
  const schema = filter.schema
  const table = filter.table
  loading.value = true
  try {
    const span = zonedRangeIso(filter, app.timezone)
    const next = await getOffsets({
      instance: inst,
      schema,
      table: table || undefined,
      from: span.from,
      to: span.to,
      limit: OFFSET_QUERY_LIMIT,
    })
    if (gen !== loadGen) return
    kafkaRows.value = next
  } catch (e) {
    if (gen !== loadGen) return
    handleApiError(e, '查询 offset 失败')
  } finally {
    if (gen === loadGen) loading.value = false
  }
}

async function loadSchemaOffsets() {
  const gen = ++loadGen
  const inst = filter.inst
  loading.value = true
  try {
    const span = zonedRangeIso(filter, app.timezone)
    const next = await getOffsets({
      instance: inst,
      kind: 'schema_sink',
      from: span.from,
      to: span.to,
      limit: OFFSET_QUERY_LIMIT,
    })
    if (gen !== loadGen) return
    schemaOffsetRows.value = next
  } catch (e) {
    if (gen !== loadGen) return
    handleApiError(e, '查询 Schema Topic offset 失败')
  } finally {
    if (gen === loadGen) loading.value = false
  }
}

async function loadBinlog() {
  const gen = ++loadGen
  const inst = filter.inst
  const schema = filter.schema
  const role = filter.role
  loading.value = true
  try {
    const span = zonedRangeIso(filter, app.timezone)
    const next = await getBinlogOffsets({
      instance: inst,
      schema,
      role: role || undefined,
      from: span.from,
      to: span.to,
      limit: OFFSET_QUERY_LIMIT,
    })
    if (gen !== loadGen) return
    binlogRows.value = next
  } catch (e) {
    if (gen !== loadGen) return
    handleApiError(e, '查询 binlog 消费失败')
  } finally {
    if (gen === loadGen) loading.value = false
  }
}

async function load() {
  const err = hourRangeError(filter)
  if (err) {
    message.warning(err)
    return
  }
  if (activeTab.value === 'schema') {
    if (!filter.inst) {
      message.warning('实例为必选')
      return
    }
    return loadSchemaOffsets()
  }
  if (!filter.inst || !filter.schema) {
    message.warning('实例和库为必选')
    return
  }
  if (activeTab.value === 'binlog') return loadBinlog()
  return loadKafka()
}

async function doCollect() {
  try {
    const r = activeTab.value === 'binlog' ? await collectBinlogOffsets() : await collectOffsets()
    message.success(`已采集 ${r.collected} 条`)
    if (activeTab.value === 'schema') {
      if (filter.inst) load()
    } else if (filter.inst && filter.schema) {
      load()
    }
  } catch (e) {
    handleApiError(e, '采集失败')
  }
}

function onTabChange(key: string | number) {
  activeTab.value = String(key) as OffsetTab
  if (activeTab.value === 'schema') {
    if (filter.inst) load()
    return
  }
  if (filter.inst && filter.schema) load()
}

function roleLabel(role: string): string {
  if (role === 'source_init') return '初始化'
  if (role === 'source') return '增量'
  return role
}

function formatEpoch(tsSec: number | null): string {
  if (!tsSec || tsSec <= 0) return '—'
  const d = new Date(tsSec * 1000)
  if (Number.isNaN(d.getTime())) return '—'
  return formatUtc(d.toISOString())
}

function formatBytes(bytes: number | null): string {
  if (bytes === null || bytes === undefined) return '—'
  if (bytes < 1024) return `${bytes} B`
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KiB`
  if (bytes < 1024 * 1024 * 1024) return `${(bytes / 1024 / 1024).toFixed(1)} MiB`
  return `${(bytes / 1024 / 1024 / 1024).toFixed(2)} GiB`
}

onMounted(async () => {
  try {
    await app.loadHealth()
  } catch {
    /* ignore */
  }
  await withCatalogLoad(() => app.loadCatalog())
  Object.assign(filter, previousToNextHourRange(app.timezone), {
    inst: filter.inst,
    schema: filter.schema,
    table: filter.table,
    role: filter.role,
  })
  if (route.query.inst) filter.inst = String(route.query.inst)
  else filter.inst = app.instances[0]?.name ?? ''
  if (route.query.schema) filter.schema = String(route.query.schema)
  else filter.schema = app.schemasOf(filter.inst)[0] ?? ''
  if (route.query.table) filter.table = String(route.query.table)
  const hour = parseHourKey(String(route.query.hour || ''))
  if (hour) Object.assign(filter, hour)
  if (route.query.tab === 'schema' && canSeeTab('schema')) activeTab.value = 'schema'
  if (activeTab.value === 'schema') {
    if (filter.inst) load()
  } else if (filter.inst && filter.schema) {
    load()
  }
})

const kafkaColumns = [
  { title: 'topic', dataIndex: 'topic' },
  { title: 'p', dataIndex: 'partition_id', width: 50 },
  { title: 'group', dataIndex: 'group_id', width: 220 },
  { title: 'state', dataIndex: 'group_state', width: 90 },
  { title: 'committed / high', key: 'offset', width: 160 },
  { title: 'lag', key: 'lag', width: 70 },
  { title: 'collect_ts', dataIndex: 'collect_ts', width: 200 },
]

const schemaOffsetColumns = [
  { title: '实例', dataIndex: 'src_instance', width: 140 },
  { title: 'topic', dataIndex: 'topic' },
  { title: 'p', dataIndex: 'partition_id', width: 50 },
  { title: 'group', dataIndex: 'group_id', width: 240 },
  { title: 'state', dataIndex: 'group_state', width: 90 },
  { title: 'committed / high', key: 'offset', width: 160 },
  { title: 'lag', key: 'lag', width: 70 },
  { title: 'collect_ts', dataIndex: 'collect_ts', width: 200 },
]

const binlogColumns = [
  { title: 'connector', dataIndex: 'connector_name', width: 260 },
  { title: '角色', dataIndex: 'connector_role', width: 90 },
  { title: '消费位点 (file:pos)', key: 'consumed', width: 240 },
  { title: '源库位点 (file:pos)', key: 'master', width: 240 },
  { title: '落后字节', key: 'behind', width: 110 },
  { title: '事件时间', key: 'ts_sec', width: 200 },
  { title: '状态', key: 'status', width: 90 },
  { title: 'collect_ts', dataIndex: 'collect_ts', width: 200 },
]

const collectResource = computed(() =>
  activeTab.value === 'binlog' ? 'button.status.binlog_collect' : 'button.status.offset_collect',
)
</script>

<template>
  <div>
    <div class="crumb">数据集成 / 运行 / CDC 消费延迟</div>
    <div class="page-h">
      <h1>CDC 消费延迟</h1>
      <div style="flex: 1" />
      <a-button
        v-if="visibleTabs.length"
        v-resource="collectResource"
        type="primary"
        @click="doCollect"
        >立即采集</a-button
      >
    </div>

    <a-tabs :active-key="activeTab" size="small" @change="onTabChange">
      <a-tab-pane v-if="canSeeTab('kafka')" key="kafka" tab="Table Topic" />
      <a-tab-pane v-if="canSeeTab('schema')" key="schema" tab="Schema Topic 消费" />
      <a-tab-pane v-if="canSeeTab('binlog')" key="binlog" tab="Binlog 消费" />
    </a-tabs>

    <a-empty v-if="!visibleTabs.length" description="当前角色无可见标签页" />

    <div v-if="visibleTabs.length" class="filters">
      <HourRangeFilters
        v-model:from-date="filter.fromDate"
        v-model:from-hour="filter.fromHour"
        v-model:to-date="filter.toDate"
        v-model:to-hour="filter.toHour"
        :tz-label="app.timezone"
      />
      <div class="f">
        <span>实例 *</span>
        <a-select
          v-model:value="filter.inst"
          style="width: 140px"
          show-search
          :filter-option="filterSelectOption"
          :options="instanceOptions"
          @change="
            () => {
              filter.schema = app.schemasOf(filter.inst)[0] ?? ''
              filter.table = undefined
            }
          "
        />
      </div>
      <div v-if="activeTab !== 'schema'" class="f">
        <span>库 *</span>
        <a-select
          v-model:value="filter.schema"
          style="width: 120px"
          show-search
          :filter-option="filterSelectOption"
          :options="schemaOptions"
          @change="filter.table = undefined"
        />
      </div>
      <div v-if="activeTab === 'kafka'" class="f">
        <span>表</span>
        <a-select
          v-model:value="filter.table"
          style="width: 120px"
          allow-clear
          placeholder="全部表"
          show-search
          :filter-option="filterSelectOption"
          :options="tableOptions"
        />
      </div>
      <div v-else-if="activeTab === 'binlog'" class="f">
        <span>角色</span>
        <a-select
          v-model:value="filter.role"
          style="width: 150px"
          allow-clear
          placeholder="全部角色"
          :options="roleOptions"
        />
      </div>
      <a-button v-resource="'button.offset.query'" type="primary" @click="load">查询</a-button>
    </div>

    <a-table
      v-if="visibleTabs.length && activeTab === 'kafka'"
      :columns="kafkaColumns"
      :data-source="kafkaRows"
      :loading="loading"
      :row-key="(r: OffsetRow) => `${r.topic}:${r.partition_id}:${r.group_id}:${r.collect_ts}`"
      size="small"
      :pagination="tablePagination()"
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.dataIndex === 'topic'"><span class="mono">{{ record.topic }}</span></template>
        <template v-else-if="column.dataIndex === 'group_id'"><span class="mono">{{ record.group_id }}</span></template>
        <template v-else-if="column.key === 'offset'">{{ record.committed_offset ?? '—' }} / {{ record.high_watermark ?? '—' }}</template>
        <template v-else-if="column.key === 'lag'">
          <span :class="(record.lag ?? 0) > 0 ? 'st-warn' : 'st-ok'">{{ record.lag ?? '—' }}</span>
        </template>
        <template v-else-if="column.dataIndex === 'collect_ts'">{{ formatUtc(record.collect_ts) }}</template>
      </template>
      <template #emptyText><span class="st-muted">请选择实例和库后点击查询</span></template>
    </a-table>

    <a-table
      v-else-if="visibleTabs.length && activeTab === 'schema'"
      :columns="schemaOffsetColumns"
      :data-source="schemaOffsetRows"
      :loading="loading"
      :row-key="(r: OffsetRow) => `${r.topic}:${r.partition_id}:${r.group_id}:${r.collect_ts}`"
      size="small"
      :pagination="tablePagination()"
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.dataIndex === 'src_instance'"><span class="mono">{{ record.src_instance }}</span></template>
        <template v-else-if="column.dataIndex === 'topic'"><span class="mono">{{ record.topic }}</span></template>
        <template v-else-if="column.dataIndex === 'group_id'"><span class="mono">{{ record.group_id }}</span></template>
        <template v-else-if="column.key === 'offset'">{{ record.committed_offset ?? '—' }} / {{ record.high_watermark ?? '—' }}</template>
        <template v-else-if="column.key === 'lag'">
          <span :class="(record.lag ?? 0) > 0 ? 'st-warn' : 'st-ok'">{{ record.lag ?? '—' }}</span>
        </template>
        <template v-else-if="column.dataIndex === 'collect_ts'">{{ formatUtc(record.collect_ts) }}</template>
      </template>
      <template #emptyText><span class="st-muted">请选择实例后点击查询（topic=cdc.{instance}）</span></template>
    </a-table>

    <a-table
      v-else-if="visibleTabs.length"
      :columns="binlogColumns"
      :data-source="binlogRows"
      :loading="loading"
      :row-key="(r: BinlogOffsetRow) => `${r.connector_name}:${r.collect_ts}`"
      size="small"
      :pagination="tablePagination()"
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.dataIndex === 'connector_name'"><span class="mono">{{ record.connector_name }}</span></template>
        <template v-else-if="column.dataIndex === 'connector_role'">{{ roleLabel(record.connector_role) }}</template>
        <template v-else-if="column.key === 'consumed'"><span class="mono">{{ record.binlog_file ?? '—' }}:{{ record.binlog_pos ?? '—' }}</span></template>
        <template v-else-if="column.key === 'master'"><span class="mono">{{ record.master_file ?? '—' }}:{{ record.master_pos ?? '—' }}</span></template>
        <template v-else-if="column.key === 'behind'">{{ formatBytes(record.behind_bytes) }}</template>
        <template v-else-if="column.key === 'ts_sec'">{{ formatEpoch(record.ts_sec) }}</template>
        <template v-else-if="column.key === 'status'">
          <span :class="record.snapshot_in_progress ? 'st-warn' : 'st-ok'">
            {{
              record.connector_role === 'source_init'
                ? record.snapshot_in_progress
                  ? '初始化中'
                  : '已完成'
                : record.snapshot_in_progress
                  ? '快照中'
                  : record.caught_up
                    ? '已追上'
                    : '追赶中'
            }}
          </span>
        </template>
        <template v-else-if="column.dataIndex === 'collect_ts'">{{ formatUtc(record.collect_ts) }}</template>
      </template>
      <template #emptyText><span class="st-muted">请选择实例和库后点击查询</span></template>
    </a-table>
  </div>
</template>
