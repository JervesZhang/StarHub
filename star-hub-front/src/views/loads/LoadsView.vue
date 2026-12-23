<script setup lang="ts">
import { ref, reactive, computed, onMounted } from 'vue'
import { useRoute } from 'vue-router'
import { message } from 'ant-design-vue'
import { getLoadRecords, deleteLoadRecord } from '@/api/index'
import type { LoadRecord } from '@/api/types'
import HourRangeFilters from '@/components/HourRangeFilters.vue'
import { useAppStore } from '@/stores/app'
import { defaultHourRange, formatUtc, hourKeysFromRange, hourRangeError, parseHourKey } from '@/utils/time'
import { loadStatusCls, loadLayerLabel, LOAD_LAYERS as LAYERS } from '@/utils/status'
import { confirmText, handleApiError, withCatalogLoad } from '@/utils/error'
import { filterSelectOption, toSelectOptions } from '@/utils/select'
import { TABLE_PAGE_SIZE, tablePagination } from '@/utils/pagination'

const route = useRoute()
const app = useAppStore()
const filter = reactive({
  ...defaultHourRange('Asia/Shanghai'),
  inst: undefined as string | undefined,
  schema: undefined as string | undefined,
  table: undefined as string | undefined,
  layer: '' as string,
  status: '' as string,
})
const rows = ref<LoadRecord[]>([])
const total = ref(0)
const loading = ref(false)
const page = ref(1)
const pageSize = ref(TABLE_PAGE_SIZE)
let loadGen = 0

const schemas = computed(() => app.schemasOf(filter.inst))
const tables = computed(() => app.tablesOf(filter.inst, filter.schema))
const schemaOptions = computed(() => toSelectOptions(schemas.value))
const tableOptions = computed(() => toSelectOptions(tables.value))
const instanceOptions = computed(() => app.instances.map((i) => ({ value: i.name, label: i.name })))
const hourKeys = computed(() => hourKeysFromRange(filter))

async function load() {
  const err = hourRangeError(filter)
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
    handleApiError(e, '查询加载记录失败')
  } finally {
    if (gen === loadGen) loading.value = false
  }
}

async function fetchPage(gen: number) {
  const res = await getLoadRecords({
    instance: filter.inst || undefined,
    schema: filter.schema || undefined,
    table: filter.table || undefined,
    layer: filter.layer || undefined,
    status: filter.status || undefined,
    from_hour: hourKeys.value.from_hour,
    to_hour: hourKeys.value.to_hour,
    limit: pageSize.value,
    offset: (page.value - 1) * pageSize.value,
  })
  if (gen !== loadGen) return
  const maxPage = Math.max(1, Math.ceil((res.total || 0) / pageSize.value) || 1)
  if (page.value > maxPage) {
    page.value = maxPage
    return fetchPage(gen)
  }
  rows.value = res.items
  total.value = res.total
}

function reset() {
  Object.assign(filter, defaultHourRange(app.timezone), {
    inst: undefined,
    schema: undefined,
    table: undefined,
    layer: '',
    status: '',
  })
  page.value = 1
  load()
}

async function confirmDelete(row: LoadRecord) {
  const target = `${row.src_instance}.${row.src_schema}.${row.src_table}.${row.layer}.${row.biz_hour_key}`
  const ok = await confirmText(
    '删除加载记录',
    `将删除幂等键 ${target}，强制 Dataphin 重跑该层；不删仓内数据。` +
      (row.layer === 'ods' ? ' 同时解开该小时分区就绪（Signal③），落地锁存保留。' : ''),
    '删除',
    target,
  )
  if (!ok) return
  try {
    await deleteLoadRecord(row.src_instance, row.src_schema, row.src_table, row.layer, row.biz_hour_key)
    message.success('已删除加载记录')
    load()
  } catch (e) {
    handleApiError(e, '删除失败')
  }
}

onMounted(async () => {
  try {
    await app.loadHealth()
  } catch {
    /* ignore */
  }
  await withCatalogLoad(() => app.loadCatalog())
  Object.assign(filter, defaultHourRange(app.timezone), {
    inst: filter.inst,
    schema: filter.schema,
    table: filter.table,
    layer: filter.layer,
    status: filter.status,
  })
  if (route.query.inst) filter.inst = String(route.query.inst)
  if (route.query.schema) filter.schema = String(route.query.schema)
  if (route.query.table) filter.table = String(route.query.table)
  const hour = parseHourKey(String(route.query.hour || ''))
  if (hour) Object.assign(filter, hour)
  load()
})

const columns = [
  { title: '表', key: 'table', width: 180 },
  { title: '层', dataIndex: 'layer', width: 168 },
  { title: '小时', dataIndex: 'biz_hour_key', width: 110 },
  { title: '状态', dataIndex: 'status', width: 80 },
  { title: '清理', dataIndex: 'clear_mode', width: 80 },
  { title: '行数', dataIndex: 'rows_hint', width: 80 },
  { title: '说明', dataIndex: 'message' },
  { title: '写入', dataIndex: 'loaded_at', width: 180 },
  { title: '操作', key: 'ops', width: 70 },
]
</script>

<template>
  <div>
    <div class="crumb">数据集成 / CDC / 加载记录</div>
    <div class="page-h"><h1>加载记录</h1></div>
    <div class="filters">
      <HourRangeFilters
        v-model:from-date="filter.fromDate"
        v-model:from-hour="filter.fromHour"
        v-model:to-date="filter.toDate"
        v-model:to-hour="filter.toHour"
        :tz-label="app.timezone"
      />
      <div class="f">
        <span>实例</span>
        <a-select
          v-model:value="filter.inst"
          style="width: 140px"
          allow-clear
          placeholder="全部实例"
          show-search
          :filter-option="filterSelectOption"
          :options="instanceOptions"
          @change="filter.schema = undefined; filter.table = undefined"
        />
      </div>
      <div class="f">
        <span>库</span>
        <a-select
          v-model:value="filter.schema"
          style="width: 120px"
          allow-clear
          placeholder="全部库"
          show-search
          :filter-option="filterSelectOption"
          :options="schemaOptions"
          @change="filter.table = undefined"
        />
      </div>
      <div class="f">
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
      <div class="f">
        <span>layer</span>
        <a-select v-model:value="filter.layer" style="width: 180px">
          <a-select-option value="">全部层</a-select-option>
          <a-select-option v-for="l in LAYERS.filter(Boolean)" :key="l" :value="l">{{ loadLayerLabel(l) }}</a-select-option>
        </a-select>
      </div>
      <div class="f">
        <span>status</span>
        <a-select v-model:value="filter.status" style="width: 110px">
          <a-select-option value="">全部</a-select-option>
          <a-select-option value="ok">ok</a-select-option>
          <a-select-option value="failed">failed</a-select-option>
          <a-select-option value="skipped">skipped</a-select-option>
        </a-select>
      </div>
      <a-button @click="reset">重置</a-button>
      <a-button v-resource="'button.load.query'" type="primary" @click="page = 1; load()">查询</a-button>
    </div>

    <a-table
      :columns="columns"
      :data-source="rows"
      :loading="loading"
      :row-key="(r: LoadRecord, i?: number) => `${r.src_instance}.${r.src_schema}.${r.src_table}.${r.layer}.${r.biz_hour_key}.${i ?? 0}`"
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
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.key === 'table'">
          <div class="t1">{{ record.src_table }}</div>
          <div class="t2">{{ record.src_instance }}.{{ record.src_schema }}</div>
        </template>
        <template v-else-if="column.dataIndex === 'layer'"><span class="mono" style="white-space: nowrap">{{ loadLayerLabel(record.layer) }}</span></template>
        <template v-else-if="column.dataIndex === 'biz_hour_key'"><span class="mono">{{ record.biz_hour_key }}</span></template>
        <template v-else-if="column.dataIndex === 'status'">
          <span :class="loadStatusCls(record.status)">{{ record.status }}</span>
        </template>
        <template v-else-if="column.dataIndex === 'clear_mode'">{{ record.clear_mode || '—' }}</template>
        <template v-else-if="column.dataIndex === 'rows_hint'">{{ record.rows_hint == null ? '—' : record.rows_hint }}</template>
        <template v-else-if="column.dataIndex === 'message'"><span class="t2">{{ record.message || '—' }}</span></template>
        <template v-else-if="column.dataIndex === 'loaded_at'">{{ formatUtc(record.loaded_at) }}</template>
        <template v-else-if="column.key === 'ops'">
          <a v-resource="'button.status.load_delete'" style="color: #b91c1c" @click="confirmDelete(record as LoadRecord)">删除</a>
        </template>
      </template>
      <template #emptyText><span class="st-muted">无加载记录</span></template>
    </a-table>
  </div>
</template>
