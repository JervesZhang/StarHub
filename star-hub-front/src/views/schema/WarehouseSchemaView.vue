<script setup lang="ts">
import { computed, onMounted, reactive, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { getJobs, getWarehouseJobs, getWarehouseLatest } from '@/api/index'
import type { Job, WarehouseColumn, WarehouseJobColumn, WarehouseJobTable, WarehouseLatestItem } from '@/api/types'
import { useAppStore } from '@/stores/app'
import { useOptionsCacheStore } from '@/stores/optionsCache'
import { filterSelectOption, toSelectOptions } from '@/utils/select'
import { colComment, colNullable, colType } from '@/utils/columns'
import { handleApiError, withCatalogLoad } from '@/utils/error'
import { tablePagination } from '@/utils/pagination'
import { useResourceTabs } from '@/composables/useResourceTabs'
import JobTypeTag from '@/components/JobTypeTag.vue'

const route = useRoute()
const router = useRouter()
const app = useAppStore()
const cache = useOptionsCacheStore()

type Layer = 'binlog' | 'cdc_ods' | 'other'

const filter = reactive({
  inst: '',
  schema: '',
  table: undefined as string | undefined,
  mode: undefined as string | undefined,
  ingest_type: undefined as string | undefined,
  job_id: undefined as string | undefined,
})
const layer = ref<Layer>('binlog')
const { visibleTabs, canSeeTab } = useResourceTabs(layer, [
  { key: 'binlog', resource: 'tab.schema.warehouse.ods' },
  { key: 'cdc_ods', resource: 'tab.schema.warehouse.dwd' },
  { key: 'other', resource: 'tab.schema.warehouse.other' },
])
const rows = ref<WarehouseLatestItem[]>([])
const otherRows = ref<WarehouseJobTable[]>([])
const jobs = ref<Job[]>([])
const loading = ref(false)
const queried = ref(false)
let loadGen = 0

const schemaOptions = computed(() => {
  const cached = cache.warehouseSchemaOptions(filter.inst)
  return cached.length ? cached : toSelectOptions(app.schemasOf(filter.inst))
})
const tableOptions = computed(() => {
  const tableLayer = layer.value === 'cdc_ods' ? 'dwd' : undefined
  const cached = cache.warehouseTableOptions(filter.inst, filter.schema, tableLayer)
  if (cached.length) return cached
  if (layer.value === 'cdc_ods') return []
  return toSelectOptions(app.tablesOf(filter.inst, filter.schema))
})
const jobOptions = computed(() =>
  jobs.value
    .filter((j) => j.ingest_type !== 'cdc')
    .filter((j) => !filter.ingest_type || j.ingest_type === filter.ingest_type)
    .map((j) => ({ value: j.job_id, label: j.job_name })),
)

function modeledOf(row: WarehouseLatestItem) {
  return row.modeled ?? row.exists
}

function warehouseName(row: WarehouseLatestItem | WarehouseJobTable) {
  const catalog = 'catalog' in row ? row.catalog : undefined
  const schema = 'schema' in row && row.schema ? row.schema : 'warehouse_db' in row ? row.warehouse_db : undefined
  const table = 'warehouse_table' in row && row.warehouse_table ? row.warehouse_table : 'table' in row ? row.table : undefined
  return [catalog, schema, table].filter(Boolean).join('.') || '—'
}

async function load() {
  if (layer.value !== 'other' && (!filter.inst || !filter.schema)) {
    rows.value = []
    queried.value = false
    return
  }
  const gen = ++loadGen
  loading.value = true
  queried.value = true
  try {
    if (layer.value === 'other') {
      const next = await getWarehouseJobs({
        ingest_type: filter.ingest_type,
        job_id: filter.job_id,
      })
      if (gen !== loadGen) return
      otherRows.value = next
    } else {
      const res = await getWarehouseLatest({
        layer: layer.value === 'cdc_ods' ? 'dwd' : 'ods',
        instance: filter.inst,
        schema: filter.schema,
        mode: layer.value === 'cdc_ods' ? filter.mode : undefined,
        include_columns: false,
      })
      if (gen !== loadGen) return
      rows.value = (res.items ?? []).filter((it) => !filter.table || it.src_table === filter.table)
    }
  } catch (e) {
    if (gen !== loadGen) return
    rows.value = []
    otherRows.value = []
    handleApiError(e, '加载仓内结构失败')
  } finally {
    if (gen === loadGen) loading.value = false
  }
}

function onInstChange() {
  loadGen += 1
  loading.value = false
  filter.schema = ''
  filter.table = undefined
  rows.value = []
  queried.value = false
  if (!filter.inst) return
  cache.loadWarehouseSchemas(filter.inst).catch(() => undefined)
}

function onSchemaChange() {
  loadGen += 1
  loading.value = false
  filter.table = undefined
  rows.value = []
  queried.value = false
}

function switchLayer(next: Layer) {
  layer.value = next
  filter.mode = undefined
  filter.table = undefined
  rows.value = []
  otherRows.value = []
  queried.value = false
}

function resetFilter() {
  filter.table = undefined
  filter.mode = undefined
  filter.ingest_type = undefined
  filter.job_id = undefined
  rows.value = []
  otherRows.value = []
  queried.value = false
}

function ensureTableOptions() {
  if (!filter.inst || !filter.schema) return
  cache.loadWarehouseTables(filter.inst, filter.schema, { layer: layer.value === 'cdc_ods' ? 'dwd' : undefined }).catch(() => undefined)
}

async function applyRouteQuery() {
  const q = route.query
  if (q.tab === 'other' || q.tab === 'cdc_ods' || q.tab === 'binlog') layer.value = q.tab
  if (q.layer === 'dwd') layer.value = 'cdc_ods'
  if (q.layer === 'ods') layer.value = 'binlog'
  const inst = String(q.instance || q.inst || '')
  const schema = String(q.schema || '')
  if (inst) filter.inst = inst
  if (schema) filter.schema = schema
  if (q.table) filter.table = String(q.table)
  if (q.job_id) {
    filter.job_id = String(q.job_id)
    layer.value = 'other'
  }
  if (filter.inst) {
    try {
      await cache.loadWarehouseSchemas(filter.inst)
    } catch (e) {
      handleApiError(e, '加载仓内库失败')
    }
  }
}

onMounted(async () => {
  await withCatalogLoad(() => app.loadInstances())
  jobs.value = await getJobs().catch(() => [])
  await applyRouteQuery()
})

watch(
  () => [route.query.instance, route.query.schema, route.query.table, route.query.layer, route.query.tab, route.query.job_id].join('\0'),
  async (next, prev) => {
    if (prev == null || next === prev) return
    await applyRouteQuery()
  },
)

watch(
  () => filter.ingest_type,
  () => {
    if (filter.job_id && !jobOptions.value.some((o) => o.value === filter.job_id)) filter.job_id = undefined
  },
)

const drawerOpen = ref(false)
const drawerLoading = ref(false)
const drawerCols = ref<WarehouseColumn[]>([])
const drawerJobCols = ref<WarehouseJobColumn[]>([])
const drawerTitle = ref('')
const drawerExists = ref(true)
const drawerCompare = ref(false)
let detailGen = 0

async function openCols(table: string, mode?: string, titleDb?: string) {
  drawerOpen.value = true
  drawerLoading.value = true
  drawerCompare.value = false
  drawerCols.value = []
  drawerJobCols.value = []
  const gen = ++detailGen
  try {
    const res = await getWarehouseLatest({
      layer: layer.value === 'cdc_ods' ? 'dwd' : 'ods',
      instance: filter.inst,
      schema: filter.schema,
      table,
      mode,
      include_columns: true,
    })
    if (gen !== detailGen) return
    const item = res.items?.[0]
    drawerExists.value = modeledOf(item ?? ({ exists: false } as WarehouseLatestItem))
    drawerCols.value = item?.columns ?? []
    drawerTitle.value = warehouseName(item ?? ({ warehouse_db: titleDb || '', warehouse_table: table } as WarehouseLatestItem))
  } catch (e) {
    if (gen !== detailGen) return
    handleApiError(e, '加载列详情失败')
  } finally {
    if (gen === detailGen) drawerLoading.value = false
  }
}

async function openJobCols(row: WarehouseJobTable) {
  if (!row.job_id) return
  drawerOpen.value = true
  drawerLoading.value = true
  drawerCompare.value = true
  drawerCols.value = []
  drawerJobCols.value = []
  drawerExists.value = true
  drawerTitle.value = warehouseName(row)
  const gen = ++detailGen
  try {
    const next = await getWarehouseJobs({ job_id: row.job_id, include_columns: true })
    if (gen !== detailGen) return
    const item = next[0]
    drawerJobCols.value = item?.columns ?? []
    drawerTitle.value = warehouseName(item ?? row)
  } catch (e) {
    if (gen !== detailGen) return
    handleApiError(e, '加载列详情失败')
  } finally {
    if (gen === detailGen) drawerLoading.value = false
  }
}

function goDiff(table: string, mode?: string) {
  drawerOpen.value = false
  router.push({
    path: '/schema/diff',
    query: { instance: filter.inst, schema: filter.schema, table, mode, layer: layer.value === 'cdc_ods' ? 'dwd' : 'ods' },
  })
}

function goHistory(table: string) {
  drawerOpen.value = false
  router.push({
    path: '/schema/history',
    query: { instance: filter.inst, schema: filter.schema, table, tab: 'wh', layer: layer.value === 'cdc_ods' ? 'dwd' : 'ods' },
  })
}

</script>

<template>
  <div>
    <div class="crumb">数据集成 / Schema / 仓内结构</div>
    <div class="page-h">
      <h1>仓内结构</h1>
      <div style="flex: 1" />
    </div>
    <a-tabs :active-key="layer" size="small" @change="(k: string | number) => switchLayer(String(k) as Layer)">
      <a-tab-pane v-if="canSeeTab('binlog')" key="binlog" tab="CDC（Binlog）" />
      <a-tab-pane v-if="canSeeTab('cdc_ods')" key="cdc_ods" tab="CDC（ODS）" />
      <a-tab-pane v-if="canSeeTab('other')" key="other" tab="其它（ODS）" />
    </a-tabs>

    <a-empty v-if="!visibleTabs.length" description="当前角色无可见标签页" />

    <div v-if="visibleTabs.length && layer !== 'other'" class="filters">
      <div class="f">
        <span>实例 *</span>
        <a-select
          v-model:value="filter.inst"
          style="width: 160px"
          show-search
          :filter-option="filterSelectOption"
          :options="app.instances.map((i) => ({ value: i.name, label: i.name }))"
          @change="onInstChange"
        />
      </div>
      <div class="f">
        <span>库 *</span>
        <a-select
          v-model:value="filter.schema"
          style="width: 160px"
          show-search
          :filter-option="filterSelectOption"
          :options="schemaOptions"
          @change="onSchemaChange"
        />
      </div>
      <div class="f">
        <span>表</span>
        <a-select
          v-model:value="filter.table"
          style="width: 180px"
          allow-clear
          placeholder="全部表"
          show-search
          :filter-option="filterSelectOption"
          :options="tableOptions"
          @dropdown-visible-change="(open: boolean) => open && ensureTableOptions()"
        />
      </div>
      <div v-if="layer === 'cdc_ods'" class="f">
        <span>table_mode</span>
        <a-select
          v-model:value="filter.mode"
          style="width: 120px"
          allow-clear
          placeholder="全部"
          :options="['cur', 'chain', 'hi', 'di', 'hf', 'df'].map((m) => ({ value: m, label: m }))"
        />
      </div>
      <a-button @click="resetFilter">重置</a-button>
      <a-button v-resource="'button.schema.warehouse.query'" type="primary" @click="load">查询</a-button>
    </div>

    <div v-else-if="visibleTabs.length" class="filters">
      <div class="f">
        <span>类型</span>
        <a-select v-model:value="filter.ingest_type" allow-clear placeholder="全部" style="width: 120px">
          <a-select-option value="jdbc">JDBC</a-select-option>
          <a-select-option value="s3">S3</a-select-option>
          <a-select-option value="api">API</a-select-option>
        </a-select>
      </div>
      <div class="f">
        <span>任务</span>
        <a-select
          v-model:value="filter.job_id"
          allow-clear
          show-search
          :filter-option="filterSelectOption"
          :options="jobOptions"
          style="width: 200px"
        />
      </div>
      <a-button @click="resetFilter">重置</a-button>
      <a-button type="primary" @click="load">查询</a-button>
    </div>

    <template v-if="visibleTabs.length && layer !== 'other' && queried && filter.inst && filter.schema">
      <a-table
        v-if="layer === 'binlog'"
        :data-source="rows"
        :loading="loading"
        row-key="warehouse_table"
        size="small"
        :scroll="{ x: 'max-content' }"
        :pagination="tablePagination()"
        :columns="[
          { title: '源表', key: 'src' },
          { title: '仓内表', key: 'wh' },
          { title: '建模', key: 'modeled' },
          { title: 'ODS 登记', key: 'reg' },
          { title: '操作', key: 'ops' },
        ]"
      >
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'src'"><span class="mono cell-nowrap">{{ record.src_table }}</span></template>
          <template v-else-if="column.key === 'wh'"><span class="mono cell-nowrap">{{ warehouseName(record as WarehouseLatestItem) }}</span></template>
          <template v-else-if="column.key === 'modeled'">
            <a-tag v-if="modeledOf(record as WarehouseLatestItem)" color="success">已建模</a-tag>
            <a-tag v-else>未建模</a-tag>
          </template>
          <template v-else-if="column.key === 'reg'">{{ modeledOf(record as WarehouseLatestItem) ? 1 : 0 }}</template>
          <template v-else-if="column.key === 'ops'">
            <a-space class="ops-nowrap">
              <a v-resource="'button.schema.warehouse.detail'" @click="openCols(record.src_table)">列详情</a>
              <a v-if="modeledOf(record as WarehouseLatestItem)" v-resource="'button.schema.warehouse.diff'" @click="goDiff(record.src_table)">对照源表</a>
              <a v-else class="link-disabled" title="ODS（Binlog）尚未建模">对照源表</a>
              <a v-if="modeledOf(record as WarehouseLatestItem)" v-resource="'button.schema.warehouse.history'" @click="goHistory(record.src_table)">演进历史</a>
              <a v-else class="link-disabled" title="ODS（Binlog）尚未建模">演进历史</a>
            </a-space>
          </template>
        </template>
        <template #emptyText><span class="st-muted">无仓内表。</span></template>
      </a-table>

      <a-table
        v-else
        :data-source="rows"
        :loading="loading"
        :row-key="(r: WarehouseLatestItem) => `${r.src_table}.${r.table_mode}`"
        size="small"
        :scroll="{ x: 'max-content' }"
        :pagination="tablePagination()"
        :columns="[
          { title: '源表', key: 'src' },
          { title: '模式', key: 'mode' },
          { title: '仓内表', key: 'wh' },
          { title: '建模', key: 'modeled' },
          { title: '启用', key: 'on' },
          { title: '操作', key: 'ops' },
        ]"
      >
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'src'">
            <div class="mono cell-nowrap">{{ record.src_table }}</div>
          </template>
          <template v-else-if="column.key === 'mode'"><span class="mono cell-nowrap">{{ record.table_mode }}</span></template>
          <template v-else-if="column.key === 'wh'"><span class="mono cell-nowrap">{{ warehouseName(record as WarehouseLatestItem) }}</span></template>
          <template v-else-if="column.key === 'modeled'">
            <a-tag v-if="modeledOf(record as WarehouseLatestItem)" color="success">已建模</a-tag>
            <a-tag v-else>未建模</a-tag>
          </template>
          <template v-else-if="column.key === 'on'">
            <a-tag v-if="record.enabled" color="success">启用</a-tag>
            <a-tag v-else>停用</a-tag>
          </template>
          <template v-else-if="column.key === 'ops'">
            <a-space class="ops-nowrap">
              <a v-resource="'button.schema.warehouse.detail'" @click="openCols(record.src_table, record.table_mode, record.warehouse_db)">列详情</a>
              <a v-if="modeledOf(record as WarehouseLatestItem)" v-resource="'button.schema.warehouse.diff'" @click="goDiff(record.src_table, record.table_mode)">对照源表</a>
              <a v-else class="link-disabled" title="ODS（数仓）尚未建模">对照源表</a>
              <a v-if="modeledOf(record as WarehouseLatestItem)" v-resource="'button.schema.warehouse.history'" @click="goHistory(record.src_table)">演进历史</a>
              <a v-else class="link-disabled" title="ODS（数仓）尚未建模">演进历史</a>
              <a v-resource="'button.schema.warehouse.open_dwd'" @click="router.push(`/jobs/${encodeURIComponent(`${record.src_instance}.${record.src_schema}`)}?tab=dwd`)">打开配置</a>
            </a-space>
          </template>
        </template>
        <template #emptyText><span class="st-muted">无 ODS（数仓）配置。</span></template>
      </a-table>
    </template>
    <p v-else-if="layer !== 'other'" class="st-muted">请选择实例和库后点击查询。</p>

    <a-table
      v-if="visibleTabs.length && layer === 'other' && queried"
      :data-source="otherRows"
      :loading="loading"
      :row-key="(r: WarehouseJobTable) => r.job_id || r.table || ''"
      size="small"
      :pagination="tablePagination()"
      :columns="[
        { title: '任务', key: 'job' },
        { title: '类型', key: 'type', width: 80 },
        { title: '仓内表', key: 'wh' },
        { title: '建模', key: 'modeled', width: 90 },
        { title: '主键', key: 'pk' },
        { title: '分区保留', dataIndex: 'partition_live_number', width: 90 },
        { title: '操作', key: 'ops', width: 80 },
      ]"
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.key === 'job'">{{ record.job_name || record.job_id }}</template>
        <template v-else-if="column.key === 'type'"><JobTypeTag :type="record.ingest_type" /></template>
        <template v-else-if="column.key === 'wh'"><span class="mono">{{ warehouseName(record as WarehouseJobTable) }}</span></template>
        <template v-else-if="column.key === 'modeled'">
          <span v-if="record.create_lake === false">—</span>
          <a-tag v-else-if="record.modeled" color="success">已建模</a-tag>
          <a-tag v-else>未建模</a-tag>
        </template>
        <template v-else-if="column.key === 'pk'">{{ Array.isArray(record.pk_columns) ? record.pk_columns.join(',') : (record.pk_columns || '—') }}</template>
        <template v-else-if="column.key === 'ops'"><a @click="openJobCols(record as WarehouseJobTable)">列详情</a></template>
      </template>
    </a-table>

    <ResizableDrawer v-model:open="drawerOpen" :title="`列详情 · ${drawerTitle}`" :width="760" destroy-on-close>
      <a-spin :spinning="drawerLoading">
        <template v-if="drawerCompare">
          <a-table
            :data-source="drawerJobCols"
            row-key="name"
            size="small"
            :pagination="tablePagination()"
            :columns="[
              { title: '字段名', key: 'name', width: 160 },
              { title: '注册类型', key: 'reg', width: 140 },
              { title: '仓内类型', key: 'wh', width: 140 },
              { title: '可空', key: 'null', width: 80 },
              { title: '注释', key: 'comment' },
            ]"
          >
            <template #bodyCell="{ column, record }">
              <template v-if="column.key === 'name'"><span class="mono">{{ record.name }}</span></template>
              <template v-else-if="column.key === 'reg'"><span class="mono">{{ record.registered_type || '—' }}</span></template>
              <template v-else-if="column.key === 'wh'"><span class="mono">{{ record.warehouse_type || '—' }}</span></template>
              <template v-else-if="column.key === 'null'">{{ record.nullable == null ? '—' : record.nullable ? '是' : '否' }}</template>
              <template v-else-if="column.key === 'comment'">{{ record.comment || '—' }}</template>
            </template>
          </a-table>
        </template>
        <template v-else-if="!drawerExists">
          <a-empty description="仓内表尚未建模。" />
        </template>
        <template v-else>
          <a-table
            :data-source="drawerCols"
            row-key="name"
            size="small"
            :pagination="tablePagination()"
            :columns="[
              { title: '列', key: 'name', width: 180 },
              { title: '物理类型', key: 'type', width: 180 },
              { title: '可空', key: 'null', width: 80 },
              { title: 'key', key: 'key', width: 70 },
              { title: '注释', key: 'comment' },
            ]"
          >
            <template #bodyCell="{ column, record }">
              <template v-if="column.key === 'name'"><span class="mono">{{ record.name }}</span></template>
              <template v-else-if="column.key === 'type'">
                <a-tooltip :title="`原始 column_type: ${record.type}`">
                  <span class="mono">{{ colType(record) }}</span>
                </a-tooltip>
              </template>
              <template v-else-if="column.key === 'null'">{{ colNullable(record) }}</template>
              <template v-else-if="column.key === 'key'"><span class="mono">{{ record.column_key }}</span></template>
              <template v-else-if="column.key === 'comment'">{{ colComment(record) }}</template>
            </template>
          </a-table>
        </template>
      </a-spin>
    </ResizableDrawer>
  </div>
</template>

<style scoped>
.cell-nowrap,
.ops-nowrap {
  white-space: nowrap;
}
</style>
