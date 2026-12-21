<script setup lang="ts">
import { ref, reactive, computed, onMounted, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { getWarehouseLatest } from '@/api/index'
import type { WarehouseColumn, WarehouseLatestItem } from '@/api/types'
import { useAppStore } from '@/stores/app'
import { useOptionsCacheStore } from '@/stores/optionsCache'
import { filterSelectOption, toSelectOptions } from '@/utils/select'
import { colType, colNullable, colComment } from '@/utils/columns'
import { handleApiError, withCatalogLoad } from '@/utils/error'
import { tablePagination } from '@/utils/pagination'
import { useResourceTabs } from '@/composables/useResourceTabs'

const route = useRoute()
const router = useRouter()
const app = useAppStore()
const cache = useOptionsCacheStore()

type Layer = 'ods' | 'dwd'

const filter = reactive({ inst: '', schema: '', table: undefined as string | undefined, mode: undefined as string | undefined })
const layer = ref<Layer>('ods')
const { visibleTabs, canSeeTab } = useResourceTabs(layer, [
  { key: 'ods', resource: 'tab.schema.warehouse.ods' },
  { key: 'dwd', resource: 'tab.schema.warehouse.dwd' },
])
const rows = ref<WarehouseLatestItem[]>([])
const loading = ref(false)
let loadGen = 0

const schemaOptions = computed(() => {
  const cached = cache.warehouseSchemaOptions(filter.inst)
  return cached.length ? cached : toSelectOptions(app.schemasOf(filter.inst))
})
const tableOptions = computed(() => {
  const tableLayer = layer.value === 'dwd' ? 'dwd' : undefined
  const cached = cache.warehouseTableOptions(filter.inst, filter.schema, tableLayer)
  if (cached.length) return cached
  if (layer.value === 'dwd') return []
  return toSelectOptions(app.tablesOf(filter.inst, filter.schema))
})

async function load() {
  if (!filter.inst || !filter.schema) {
    rows.value = []
    return
  }
  const gen = ++loadGen
  const inst = filter.inst
  const schema = filter.schema
  loading.value = true
  try {
    const res = await getWarehouseLatest({
      layer: layer.value,
      instance: inst,
      schema,
      mode: layer.value === 'dwd' ? filter.mode : undefined,
      include_columns: false,
    })
    if (gen !== loadGen) return
    rows.value = (res.items ?? []).filter((it) => !filter.table || it.src_table === filter.table)
  } catch (e) {
    if (gen !== loadGen) return
    rows.value = []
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
  if (!filter.inst) return
  cache.loadWarehouseSchemas(filter.inst).catch(() => undefined)
}

function onSchemaChange() {
  loadGen += 1
  loading.value = false
  filter.table = undefined
  rows.value = []
  if (filter.inst && filter.schema) load()
}

function switchLayer(next: Layer) {
  const crossDwd = (layer.value === 'dwd') !== (next === 'dwd')
  layer.value = next
  filter.mode = undefined
  if (crossDwd) filter.table = undefined
  if (filter.inst && filter.schema) load()
}

function ensureTableOptions() {
  if (!filter.inst || !filter.schema) return
  cache.loadWarehouseTables(filter.inst, filter.schema, { layer: layer.value === 'dwd' ? 'dwd' : undefined }).catch(() => undefined)
}

async function applyRouteQuery() {
  const q = route.query
  const inst = String(q.instance || q.inst || '')
  const schema = String(q.schema || '')
  const table = q.table ? String(q.table) : undefined
  if (q.layer === 'ods' || q.layer === 'dwd') layer.value = q.layer as Layer
  if (inst) filter.inst = inst
  else if (!filter.inst) filter.inst = app.instances[0]?.name ?? ''
  filter.table = table
  let schemas = filter.inst ? cache.warehouseSchemasOf(filter.inst) : []
  if (filter.inst) {
    try {
      schemas = await cache.loadWarehouseSchemas(filter.inst)
    } catch (e) {
      handleApiError(e, '加载仓内库失败')
    }
  }
  if (schema) filter.schema = schema
  else if (!filter.schema && filter.inst) {
    filter.schema = schemas[0]?.schema_name ?? app.schemasOf(filter.inst)[0] ?? ''
  }
  if (filter.inst && filter.schema) await load()
}

onMounted(async () => {
  await withCatalogLoad(() => app.loadInstances())
  await applyRouteQuery()
})

watch(
  () => [route.query.instance, route.query.schema, route.query.table, route.query.layer].join('\0'),
  async (next, prev) => {
    if (prev == null || next === prev) return
    await applyRouteQuery()
  },
)

// ── 列详情抽屉 ──────────────────────────────────────────────────────────────
const drawerOpen = ref(false)
const drawerLoading = ref(false)
const drawerCols = ref<WarehouseColumn[]>([])
const drawerTitle = ref('')
const drawerExists = ref(true)
let detailGen = 0

async function openCols(table: string, mode?: string, titleDb?: string) {
  drawerOpen.value = true
  drawerLoading.value = true
  drawerCols.value = []
  const gen = ++detailGen
  try {
    const res = await getWarehouseLatest({
      layer: layer.value,
      instance: filter.inst,
      schema: filter.schema,
      table,
      mode,
      include_columns: true,
    })
    if (gen !== detailGen) return
    const item = res.items?.[0]
    drawerExists.value = item?.exists ?? false
    drawerCols.value = item?.columns ?? []
    const db = titleDb || item?.warehouse_db || app.warehouseDb
    const phys = item?.warehouse_table || ''
    drawerTitle.value = `${db}.${phys}`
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
    query: { instance: filter.inst, schema: filter.schema, table, mode, layer: layer.value },
  })
}

function goHistory(table: string) {
  drawerOpen.value = false
  router.push({
    path: '/schema/history',
    query: { instance: filter.inst, schema: filter.schema, table, tab: 'wh', layer: layer.value },
  })
}
</script>

<template>
  <div>
    <div class="crumb">数据集成 / CDC / 仓内结构</div>
    <div class="page-h">
      <h1>仓内结构</h1>
      <div style="flex: 1" />
    </div>
    <a-tabs :active-key="layer" size="small" @change="(k: string | number) => switchLayer(String(k) as Layer)">
      <a-tab-pane v-if="canSeeTab('ods')" key="ods" tab="ODS（Binlog）" />
      <a-tab-pane v-if="canSeeTab('dwd')" key="dwd" tab="ODS（数仓）" />
    </a-tabs>

    <a-empty v-if="!visibleTabs.length" description="当前角色无可见标签页" />

    <div v-if="visibleTabs.length" class="filters">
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
      <div v-if="layer === 'dwd'" class="f">
        <span>table_mode</span>
        <a-select
          v-model:value="filter.mode"
          style="width: 120px"
          allow-clear
          placeholder="全部"
          :options="['cur', 'chain', 'hi', 'di', 'hf', 'df'].map((m) => ({ value: m, label: m }))"
        />
      </div>
      <a-button v-resource="'button.schema.warehouse.query'" type="primary" @click="load">查询</a-button>
    </div>

    <template v-if="visibleTabs.length && filter.inst && filter.schema">
      <!-- ODS（Binlog） -->
      <a-table
        v-if="layer !== 'dwd'"
        :data-source="rows"
        :loading="loading"
        row-key="warehouse_table"
        size="small"
        :scroll="{ x: 'max-content' }"
        :pagination="tablePagination()"
        :columns="[
          { title: '源表', key: 'src' },
          { title: '仓内表', key: 'wh' },
          { title: '存在', key: 'exists' },
          { title: '操作', key: 'ops' },
        ]"
      >
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'src'"><span class="mono cell-nowrap">{{ record.src_table }}</span></template>
          <template v-else-if="column.key === 'wh'">
            <span class="mono cell-nowrap">{{ record.warehouse_db }}.{{ record.warehouse_table }}</span>
          </template>
          <template v-else-if="column.key === 'exists'">
            <a-tag v-if="record.exists" color="success">存在</a-tag>
            <a-tag v-else>未建表</a-tag>
          </template>
          <template v-else-if="column.key === 'ops'">
            <a-space class="ops-nowrap">
              <a
                v-if="record.exists"
                v-resource="'button.schema.warehouse.detail'"
                @click="openCols(record.src_table)"
                >列详情</a
              >
              <a v-else v-resource="'button.schema.warehouse.detail'" class="link-disabled" title="仓内表尚未创建">列详情</a>
              <a v-if="record.exists" v-resource="'button.schema.warehouse.diff'" @click="goDiff(record.src_table)">对照源表</a>
              <a v-else v-resource="'button.schema.warehouse.diff'" class="link-disabled" title="仓内表尚未创建">对照源表</a>
              <a v-resource="'button.schema.warehouse.history'" @click="goHistory(record.src_table)">演进历史</a>
            </a-space>
          </template>
        </template>
        <template #emptyText><span class="st-muted">无仓内表。</span></template>
      </a-table>

      <!-- DWD -->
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
          { title: '存在', key: 'exists' },
          { title: '启用', key: 'on' },
          { title: '操作', key: 'ops' },
        ]"
      >
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'src'"><span class="mono cell-nowrap">{{ record.src_table }}</span></template>
          <template v-else-if="column.key === 'mode'"><span class="mono cell-nowrap">{{ record.table_mode }}</span></template>
          <template v-else-if="column.key === 'wh'">
            <span class="mono cell-nowrap">{{ record.warehouse_db }}.{{ record.warehouse_table }}</span>
          </template>
          <template v-else-if="column.key === 'exists'">
            <a-tag v-if="record.exists" color="success">存在</a-tag>
            <a-tag v-else>未建表</a-tag>
          </template>
          <template v-else-if="column.key === 'on'">
            <a-tag v-if="record.enabled" color="success">启用</a-tag>
            <a-tag v-else>停用</a-tag>
          </template>
          <template v-else-if="column.key === 'ops'">
            <a-space class="ops-nowrap">
              <a
                v-if="record.exists"
                v-resource="'button.schema.warehouse.detail'"
                @click="openCols(record.src_table, record.table_mode, record.warehouse_db)"
                >列详情</a
              >
              <a v-else v-resource="'button.schema.warehouse.detail'" class="link-disabled" title="仓内表尚未创建">列详情</a>
              <a
                v-if="record.exists"
                v-resource="'button.schema.warehouse.diff'"
                @click="goDiff(record.src_table, record.table_mode)"
                >对照源表</a
              >
              <a v-else v-resource="'button.schema.warehouse.diff'" class="link-disabled" title="ODS（数仓）尚未创建">对照源表</a>
              <a v-resource="'button.schema.warehouse.history'" @click="goHistory(record.src_table)">演进历史</a>
              <a v-resource="'button.schema.warehouse.open_dwd'" @click="router.push({ path: '/dwd', query: { inst: record.src_instance, schema: record.src_schema, table: record.src_table, mode: record.table_mode } })">打开配置</a>
            </a-space>
          </template>
        </template>
        <template #emptyText><span class="st-muted">无 ODS（数仓）配置。</span></template>
      </a-table>
    </template>
    <p v-else class="st-muted">请先选择实例和库。</p>

    <ResizableDrawer v-model:open="drawerOpen" :title="`列详情 · ${drawerTitle}`" :width="760" destroy-on-close>
      <a-spin :spinning="drawerLoading">
        <template v-if="!drawerExists">
          <a-empty description="仓内表尚未创建（exists=false），不要整页 404。" />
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
