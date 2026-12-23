<script setup lang="ts">
import { ref, reactive, computed, onMounted, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { getMysqlLatest } from '@/api/index'
import type { MysqlLatestItem } from '@/api/types'
import { useAppStore } from '@/stores/app'
import { useOptionsCacheStore } from '@/stores/optionsCache'
import { formatUtc } from '@/utils/time'
import { filterSelectOption, toSelectOptions } from '@/utils/select'
import { colType, colNullable, colKey, colComment } from '@/utils/columns'
import { handleApiError, withCatalogLoad } from '@/utils/error'
import { tablePagination } from '@/utils/pagination'

const route = useRoute()
const router = useRouter()
const app = useAppStore()
const cache = useOptionsCacheStore()

const filter = reactive({ inst: '', schema: '', table: undefined as string | undefined, q: '' })
const rows = ref<MysqlLatestItem[]>([])
const loading = ref(false)
let loadGen = 0

const schemaOptions = computed(() => {
  const cached = cache.databaseOptions(filter.inst)
  return cached.length ? cached : toSelectOptions(app.schemasOf(filter.inst))
})
const tableOptions = computed(() => {
  const cached = cache.tableOptions(filter.inst, filter.schema)
  return cached.length ? cached : toSelectOptions(app.tablesOf(filter.inst, filter.schema))
})

const filteredRows = computed(() => {
  const q = filter.q.trim().toLowerCase()
  let list = rows.value
  if (filter.table) list = list.filter((t) => t.table_name === filter.table)
  if (q) {
    list = list.filter(
      (t) => t.table_name.toLowerCase().includes(q) || (t.table_comment || '').toLowerCase().includes(q),
    )
  }
  return list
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
    const res = await getMysqlLatest({ instance: inst, schema, include_columns: false, source: true })
    if (gen !== loadGen) return
    rows.value = res.items ?? []
  } catch (e) {
    if (gen !== loadGen) return
    rows.value = []
    handleApiError(e, '加载源表结构失败')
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
  cache.loadDatabases(filter.inst).catch(() => undefined)
}

function onSchemaChange() {
  loadGen += 1
  loading.value = false
  filter.table = undefined
  rows.value = []
  if (filter.inst && filter.schema) {
    cache.loadTables(filter.inst, filter.schema).catch(() => undefined)
  }
}

async function applyRouteQuery() {
  const q = route.query
  const inst = String(q.instance || q.inst || '')
  const schema = String(q.schema || '')
  const table = q.table ? String(q.table) : undefined
  if (inst) filter.inst = inst
  else if (!filter.inst) filter.inst = app.instances[0]?.name ?? ''
  if (schema) filter.schema = schema
  else if (!filter.schema && filter.inst) filter.schema = app.schemasOf(filter.inst)[0] ?? ''
  filter.table = table
  if (filter.inst) cache.loadDatabases(filter.inst).catch(() => undefined)
  if (filter.inst && filter.schema) {
    cache.loadTables(filter.inst, filter.schema).catch(() => undefined)
    await load()
    if (table) openCols(table)
  }
}

onMounted(async () => {
  await withCatalogLoad(() => app.loadCatalog())
  await applyRouteQuery()
})

watch(
  () => [route.query.instance, route.query.schema, route.query.table].join('\0'),
  async (next, prev) => {
    if (prev == null || next === prev) return
    await applyRouteQuery()
  },
)

// ── 列详情抽屉 ──────────────────────────────────────────────────────────────
const drawerOpen = ref(false)
const drawerLoading = ref(false)
const drawerItem = ref<MysqlLatestItem | null>(null)
let detailGen = 0

async function openCols(table: string) {
  drawerOpen.value = true
  drawerLoading.value = true
  drawerItem.value = null
  const gen = ++detailGen
  try {
    const res = await getMysqlLatest({
      instance: filter.inst,
      schema: filter.schema,
      table,
      include_columns: true,
      source: true,
    })
    if (gen !== detailGen) return
    drawerItem.value = res.items?.[0] ?? null
  } catch (e) {
    if (gen !== detailGen) return
    handleApiError(e, '加载列详情失败')
  } finally {
    if (gen === detailGen) drawerLoading.value = false
  }
}

function goHistory(table?: string) {
  drawerOpen.value = false
  router.push({
    path: '/schema/history',
    query: { instance: filter.inst, schema: filter.schema, table, tab: 'src' },
  })
}
</script>

<template>
  <div>
    <div class="crumb">数据集成 / Schema / CDC 源表结构</div>
    <div class="page-h">
      <h1>CDC 源表结构</h1>
      <div style="flex: 1" />
    </div>
    <div class="filters">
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
        />
      </div>
      <div class="f">
        <span>关键词</span>
        <a-input v-model:value="filter.q" placeholder="表名 / 注释" style="width: 180px" allow-clear />
      </div>
      <a-button v-resource="'button.schema.mysql.query'" type="primary" @click="load">查询</a-button>
    </div>


    <template v-if="filter.inst && filter.schema">
      <a-table
        :data-source="filteredRows"
        :loading="loading"
        row-key="table_name"
        size="small"
        :pagination="tablePagination()"
        :columns="[
          { title: '表', key: 'table', width: 220 },
          { title: '表描述', key: 'comment' },
          { title: '接入', key: 'on', width: 110 },
          { title: 'Schema 快照', key: 'snap', width: 120 },
          { title: '主键', key: 'pk', width: 140 },
          { title: '最近 DDL', key: 'ddl', width: 180 },
          { title: '操作', key: 'ops', width: 240 },
        ]"
      >
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'table'">
            <div class="t1 mono">{{ record.table_name }}</div>
            <div class="t2">{{ record.instance_name }}.{{ record.database_name }}</div>
          </template>
          <template v-else-if="column.key === 'comment'">
            <span class="t2">{{ record.table_comment || '—' }}</span>
          </template>
          <template v-else-if="column.key === 'on'">
            <a-tag v-if="record.onboarded" color="success">已接入</a-tag>
            <a-tag v-else>未接入</a-tag>
            <a-tag v-if="record.source_exists === false" color="warning" style="margin-top: 2px">源库已不存在</a-tag>
          </template>
          <template v-else-if="column.key === 'snap'">
            <span v-if="record.has_schema" class="st-ok">有快照</span>
            <span v-else class="st-muted">暂无 Schema 快照</span>
          </template>
          <template v-else-if="column.key === 'pk'">
            <span class="mono">{{ record.primary_keys?.length ? record.primary_keys.join(',') : '—' }}</span>
          </template>
          <template v-else-if="column.key === 'ddl'">
            <span class="mono">{{ record.ddl_type || '—' }}</span>
            <div class="t2">{{ formatUtc(record.event_ts) }}</div>
          </template>
          <template v-else-if="column.key === 'ops'">
            <a-space>
              <a v-resource="'button.schema.mysql.detail'" @click="openCols(record.table_name)">列详情</a>
              <a v-resource="'button.schema.mysql.history'" @click="goHistory(record.table_name)">变更历史</a>
              <a
                v-if="record.onboarded"
                v-resource="'button.schema.warehouse.diff'"
                @click="router.push({ path: '/schema/diff', query: { instance: filter.inst, schema: filter.schema, table: record.table_name, layer: 'ods' } })"
                >对照仓内</a
              >
              <a v-else class="link-disabled" title="未接入，无仓内表">对照仓内</a>
            </a-space>
          </template>
        </template>
        <template #emptyText><span class="st-muted">无匹配源表。</span></template>
      </a-table>
    </template>
    <p v-else class="st-muted">请选择实例和库后点击查询。</p>

    <ResizableDrawer
      v-model:open="drawerOpen"
      :title="`列详情 · ${filter.inst}.${filter.schema}.${drawerItem?.table_name ?? ''}`"
      :width="720"
      destroy-on-close
    >
      <a-spin :spinning="drawerLoading">
        <template v-if="drawerItem">
          <p class="hint" style="margin-top: 0">
            charset={{ drawerItem.charset || '—' }} · 注释「{{ drawerItem.table_comment || '—' }}」 · PK={{
              drawerItem.primary_keys?.join(',') || '—'
            }}
            <template v-if="drawerItem.has_schema">
              · event_id={{ drawerItem.event_id ?? '—' }} · updated_at={{ formatUtc(drawerItem.updated_at) }}
            </template>
            <template v-else> · 来源：源库 MySQL（尚未采集 Schema 快照）</template>
          </p>
          <a-table
            v-if="drawerItem.columns?.length"
            :data-source="drawerItem.columns"
            row-key="name"
            size="small"
            :pagination="tablePagination()"
            :columns="[
              { title: '列', key: 'name', width: 180 },
              { title: '类型', key: 'type', width: 160 },
              { title: '可空', key: 'null', width: 80 },
              { title: 'key', key: 'key', width: 70 },
              { title: '注释', key: 'comment' },
            ]"
          >
            <template #bodyCell="{ column, record }">
              <template v-if="column.key === 'name'"><span class="mono">{{ record.name }}</span></template>
              <template v-else-if="column.key === 'type'"><span class="mono">{{ colType(record) }}</span></template>
              <template v-else-if="column.key === 'null'">{{ colNullable(record) }}</template>
              <template v-else-if="column.key === 'key'"><span class="mono">{{ colKey(record) }}</span></template>
              <template v-else-if="column.key === 'comment'">{{ colComment(record) }}</template>
            </template>
          </a-table>
          <a-empty v-else description="源库无列，且尚未采集 Schema 快照" />
          <div style="margin-top: 16px">
            <a-space>
              <a-button v-resource="'button.schema.mysql.history'" @click="goHistory(drawerItem.table_name)">查看历史</a-button>
            </a-space>
          </div>
        </template>
      </a-spin>
    </ResizableDrawer>
  </div>
</template>
