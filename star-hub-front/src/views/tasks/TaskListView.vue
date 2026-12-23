<script setup lang="ts">
import { ref, reactive, computed, watch, onMounted, h } from 'vue'
import { useRouter, useRoute } from 'vue-router'
import { message, Modal } from 'ant-design-vue'
import {
  getTasks,
  createTask,
  disableTask,
  enableTask,
  triggerSnapshot,
  getInventory,
} from '@/api/index'
import type { DwdTableMode, MysqlLatestItem, SourceConnectorMode, Task } from '@/api/types'
import { useAppStore } from '@/stores/app'
import { useOptionsCacheStore } from '@/stores/optionsCache'
import { formatUtc } from '@/utils/time'
import { filterSelectOption } from '@/utils/select'
import { runCls } from '@/utils/status'
import { confirmText, handleApiError } from '@/utils/error'
import { tablePagination } from '@/utils/pagination'
import {
  applyOdsMode,
  applyPrimaryKeys,
  defaultBizDb,
  DWD_MODE_HINTS,
  fillMissingPks,
  needsPartitionLive,
  needsTrackColumns,
  newOdsRowCfg,
  ODS_ONBOARD_MODE_OPTIONS,
  parseIdentList,
  pkColumnsOf,
  type OdsOnboardMode,
  type OdsRowCfg,
} from '@/utils/odsOnboard'
import { QuestionCircleOutlined } from '@ant-design/icons-vue'

const router = useRouter()
const route = useRoute()
const app = useAppStore()
const cache = useOptionsCacheStore()

const tasks = ref<Task[]>([])
const loading = ref(false)
const showMore = ref(false)
const filter = reactive({ q: '', inst: undefined as string | undefined, run: undefined as string | undefined, unready: false })

async function load() {
  loading.value = true
  try {
    await app.loadCatalog().catch((e) => handleApiError(e, '加载目录失败'))
    tasks.value = await getTasks(filter, app.timezone)
  } catch (e) {
    handleApiError(e, '加载接入失败')
  } finally {
    loading.value = false
  }
}
onMounted(async () => {
  try {
    await app.loadHealth()
  } catch {
    /* keep default timezone */
  }
  if (route.query.inst) filter.inst = String(route.query.inst)
  await load()
  if (route.query.create) openCreate()
  if (route.query.enable) openEnableQuery(String(route.query.enable))
})

// 从详情页「启用」跳转：query.enable=instance.schema，直接进入启用（新建接入）流程。
function openEnableQuery(value: string) {
  const dot = value.indexOf('.')
  if (dot <= 0) return
  openCreate(value.slice(0, dot), value.slice(dot + 1))
}

watch(
  () => route.query.inst,
  (v) => {
    filter.inst = v ? String(v) : undefined
    load()
  },
)
watch(
  () => route.query.create,
  (v) => {
    if (v) openCreate()
    else createOpen.value = false
  },
)

watch(
  () => route.query.enable,
  (v) => {
    if (v) openEnableQuery(String(v))
  },
)

function resetFilter() {
  filter.q = ''
  filter.inst = undefined
  filter.run = undefined
  filter.unready = false
  load()
}

const columns = [
  { title: '实例', dataIndex: 'instance', width: 110 },
  { title: '库', dataIndex: 'schema', width: 130 },
  { title: '服务ID', dataIndex: 'sid', width: 90 },
  { title: '类型', key: 'type', width: 90 },
  { title: '运行状态', dataIndex: 'run', width: 100 },
  { title: '创建时间', dataIndex: 'created', width: 180 },
  { title: '更新时间', dataIndex: 'updated', width: 180 },
  { title: '创建人', dataIndex: 'createdBy', width: 80 },
  { title: '更新人', dataIndex: 'updatedBy', width: 80 },
  { title: '操作', key: 'ops', width: 120, fixed: 'right' as const },
]

const createOpen = ref(false)
const creating = ref(false)
// 启用模式：库已停用，走新建接入流程重建 Connector（实例与库名锁定，须重新选表）。
const enableMode = ref(false)
const createForm = reactive({ inst: '', schema: '', hand: '', sourceMode: 'schema' as SourceConnectorMode })
const selectedTables = ref<string[]>([])
const sourceTables = ref<MysqlLatestItem[]>([])
const sourceLoading = ref(false)
const dbLoading = ref(false)
const sourceError = ref('')
const dbError = ref('')
const tableQ = ref('')
const odsCfg = reactive<Record<string, OdsRowCfg>>({})
const warehouseDbOptions = computed(() => app.warehouseDbs.map((d) => ({ value: d, label: d })))

function bizDbDefault() {
  return defaultBizDb(app.warehouseDbs, app.warehouseDb)
}

function resetOdsCfg() {
  for (const k of Object.keys(odsCfg)) delete odsCfg[k]
}

function patchOdsPk(name: string, pk: string) {
  if (pk && odsCfg[name] && !odsCfg[name].pk) odsCfg[name].pk = pk
}

async function hydrateSourcePks(names?: string[]) {
  const inst = createForm.inst
  const schema = createForm.schema
  const targets = names ?? sourceTables.value.map((t) => t.table_name)
  const found = await fillMissingPks(inst, schema, targets, (n) => pkColumnsOf(n, sourceTables.value))
  if (!Object.keys(found).length) return
  if (createForm.inst !== inst || createForm.schema !== schema) return
  applyPrimaryKeys(sourceTables.value, found)
  for (const [n, cols] of Object.entries(found)) patchOdsPk(n, cols.join(','))
}

function ensureOdsCfg(name: string, mode: OdsOnboardMode = 'di') {
  if (!odsCfg[name]) {
    odsCfg[name] = newOdsRowCfg(bizDbDefault(), mode, pkColumnsOf(name, sourceTables.value).join(','))
  } else if (!odsCfg[name].pk) {
    odsCfg[name].pk = pkColumnsOf(name, sourceTables.value).join(',')
  }
  if (!odsCfg[name].pk) void hydrateSourcePks([name])
  return odsCfg[name]
}

function onOdsModeChange(name: string, mode: string) {
  applyOdsMode(ensureOdsCfg(name), (mode || '') as OdsOnboardMode)
}

function toggleCreateTable(name: string, checked: boolean) {
  if (checked) {
    if (!selectedTables.value.includes(name)) selectedTables.value.push(name)
    ensureOdsCfg(name, 'di')
  } else {
    const i = selectedTables.value.indexOf(name)
    if (i >= 0) selectedTables.value.splice(i, 1)
  }
}

function peekCreateOds(name: string): OdsRowCfg {
  return odsCfg[name] || newOdsRowCfg(bizDbDefault(), 'di', pkColumnsOf(name, sourceTables.value).join(','))
}

function bindCreateOds(name: string): OdsRowCfg {
  if (selectedTables.value.includes(name)) return ensureOdsCfg(name, 'di')
  return peekCreateOds(name)
}

const dbOptions = computed(() =>
  cache
    .databasesOf(createForm.inst)
    .filter((d) => !d.onboarded)
    .map((d) => ({ value: d.schema_name, label: d.schema_name })),
)
const selectedDb = computed(() =>
  cache.databasesOf(createForm.inst).find((d) => d.schema_name === createForm.schema),
)
const schemaOnboarded = computed(() => {
  const sch = createForm.schema.trim()
  if (!sch) return false
  if (selectedDb.value?.onboarded) return true
  const row = app.inventory.find((i) => i.instance === createForm.inst)
  return !!row?.schemas.some((s) => s.schema_name === sch)
})

const filteredSource = computed(() => {
  const q = tableQ.value.trim().toLowerCase()
  return sourceTables.value.filter((t) => {
    if (t.onboarded) return false
    if (!q) return true
    return t.table_name.toLowerCase().includes(q) || (t.table_comment || '').toLowerCase().includes(q)
  })
})

const selectedCreateRows = computed(() => selectedTables.value.map((name) => ({ name })))

function sourceCommentOf(name: string) {
  return sourceTables.value.find((t) => t.table_name === name)?.table_comment || '—'
}

let dbGen = 0
let tableGen = 0

async function loadSourceDbs() {
  const gen = ++dbGen
  tableGen += 1
  dbError.value = ''
  createForm.schema = ''
  sourceTables.value = []
  selectedTables.value = []
  resetOdsCfg()
  if (!createForm.inst) return
  dbLoading.value = true
  try {
    await cache.loadDatabases(createForm.inst)
    if (gen !== dbGen) return
  } catch (e) {
    if (gen !== dbGen) return
    dbError.value = e instanceof Error ? e.message : '源库 SHOW DATABASES 失败'
  } finally {
    if (gen === dbGen) dbLoading.value = false
  }
}

async function loadSourceTables() {
  const gen = ++tableGen
  sourceError.value = ''
  selectedTables.value = []
  resetOdsCfg()
  if (!createForm.inst || !/^[A-Za-z0-9_]+$/.test(createForm.schema)) {
    sourceTables.value = []
    return
  }
  sourceTables.value = cache.tablesOf(createForm.inst, createForm.schema, { source: true })
  sourceLoading.value = true
  try {
    const pack = await cache.loadTables(createForm.inst, createForm.schema, { source: true })
    if (gen !== tableGen) return
    sourceTables.value = pack.items
    void hydrateSourcePks()
  } catch (e) {
    if (gen !== tableGen) return
    if (!sourceTables.value.length) {
      sourceError.value = e instanceof Error ? e.message : '源库表清单不可用，可改手工录入'
    }
  } finally {
    if (gen === tableGen) sourceLoading.value = false
  }
}

watch(
  () => createForm.schema,
  () => {
    if (createOpen.value && !enableMode.value) loadSourceTables()
  },
)

async function openCreate(inst?: string, schema?: string) {
  enableMode.value = !!inst && !!schema
  createForm.inst = inst || app.instances[0]?.name || ''
  createForm.schema = schema || ''
  createForm.hand = ''
  const existing = inst && schema
    ? app.inventory.find((i) => i.instance === inst)?.schemas.find((s) => s.schema_name === schema)
    : undefined
  createForm.sourceMode = existing?.source_connector_mode ?? 'schema'
  selectedTables.value = []
  sourceTables.value = []
  sourceError.value = ''
  dbError.value = ''
  tableQ.value = ''
  resetOdsCfg()
  createOpen.value = true
  await app.loadWarehouseDatabases().catch(() => undefined)
  if (!createForm.inst) return
  // 启用：库名已锁定且为已接入库，直接拉源库表清单；新建：先拉库清单再选库。
  if (enableMode.value) await loadSourceTables()
  else loadSourceDbs()
}

function applyHandCreate() {
  const sch = createForm.schema.trim()
  if (!sch) {
    message.warning('请先选择库名')
    return
  }
  const hand = [...new Set(createForm.hand.split(/[,\s]+/).filter(Boolean))]
  if (!hand.length) {
    message.warning('请先填写手工表名')
    return
  }
  const candidates = sourceTables.value.filter((t) => !t.onboarded)
  const added: string[] = []
  const missing: string[] = []
  if (!candidates.length) {
    hand.forEach((n) => {
      if (!selectedTables.value.includes(n)) {
        selectedTables.value.push(n)
        ensureOdsCfg(n, 'di')
        added.push(n)
      }
    })
  } else {
    const names = new Set(candidates.map((t) => t.table_name))
    hand.forEach((n) => {
      if (names.has(n)) {
        if (!selectedTables.value.includes(n)) {
          selectedTables.value.push(n)
          ensureOdsCfg(n, 'di')
          added.push(n)
        }
      } else {
        missing.push(n)
      }
    })
  }
  createForm.hand = ''
  const seg = [`${added.length} 表新增`]
  if (missing.length) seg.push(`应用失败：${missing.map((m) => m + '表不存在').join('、')}`)
  Modal.info({
    title: '应用手工表名',
    content: h(
      'div',
      null,
      seg.map((s) =>
        h('p', { class: s.startsWith('应用失败') ? 'st-warn' : undefined, style: 'margin:4px 0' }, s),
      ),
    ),
    okText: '知道了',
  })
}

async function submitCreate() {
  if (!createForm.inst) {
    message.error('请选择实例')
    return
  }
  const sch = createForm.schema.trim()
  if (!/^[A-Za-z0-9_]+$/.test(sch)) {
    message.error('schema_name 仅字母数字下划线')
    return
  }
  if (schemaOnboarded.value && !enableMode.value) {
    message.error('该库已接入（含已停用），不能同名再建')
    return
  }
  const hand = createForm.hand.split(/[,\s]+/).filter(Boolean)
  const bad = hand.filter((t) => !/^[A-Za-z0-9_]+$/.test(t))
  if (bad.length) {
    message.error(`非法表名：${bad.join(', ')}`)
    return
  }
  const tables = [...new Set([...selectedTables.value, ...hand])]
  if (!tables.length) {
    message.error('至少选择 1 张表')
    return
  }
  const odsItems = tables
    .map((n) => {
      const cfg = odsCfg[n] || (selectedTables.value.includes(n) ? ensureOdsCfg(n, 'di') : newOdsRowCfg(bizDbDefault(), 'di'))
      if (!cfg.mode) return null
      return {
        table: n,
        mode: cfg.mode as DwdTableMode,
        business_db: cfg.business_db || bizDbDefault(),
        pk_columns: parseIdentList(cfg.pk).length ? parseIdentList(cfg.pk) : pkColumnsOf(n, sourceTables.value),
        track_columns: needsTrackColumns(cfg.mode) ? parseIdentList(cfg.track) : [],
        live: cfg.live,
      }
    })
    .filter((x): x is NonNullable<typeof x> => !!x)
  const skippedPk = odsItems.filter((it) => !it.pk_columns.length).map((it) => it.table)
  const odsReady = odsItems.filter((it) => it.pk_columns.length)
  creating.value = true
  try {
    const odsTables = odsReady.map((it) => ({
      src_table: it.table,
      table_mode: it.mode,
      business_db: it.business_db,
      pk_columns: it.pk_columns,
      track_columns: needsTrackColumns(it.mode) ? it.track_columns || [] : [],
      partition_live_number: it.live || undefined,
      enabled: true,
    }))
    const res = enableMode.value
      ? await enableTask(createForm.inst, sch, tables, odsTables, createForm.sourceMode)
      : await createTask(createForm.inst, {
          schema_name: sch,
          source_connector_mode: createForm.sourceMode,
          tables,
          ods_tables: odsTables,
        })
    const sink = res.schema_sink_reused ? 'schema_sink 已复用' : '已创建 schema_sink'
    let odsMsg = res.ods_created ? `；已创建 ${res.ods_created} 条 ODS（数仓）` : ''
    if (skippedPk.length) {
      odsMsg += `；未建 ODS（无主键）：${skippedPk.join('、')}`
    }
    const sourceMode = createForm.sourceMode === 'instance' ? '实例共享 Source' : '库级独立 Source'
    message.success(`${enableMode.value ? '已启用' : '已创建'} ${sourceMode} + Sink（${sink}）${odsMsg}`)
    createOpen.value = false
    await load()
    router.push({
      path: `/tasks/${createForm.inst}.${sch}`,
    })
  } catch (e) {
    handleApiError(e, enableMode.value ? '启用库失败' : '新建接入失败')
  } finally {
    creating.value = false
  }
}

async function confirmDisable(inst: string, schema: string) {
  const ok = await confirmText(
    `停用库 ${inst}.${schema}`,
    '将删除该库全部接入表、库级 Init/Sink；库级 Source 会删除位点，实例共享 Source 则刷新聚合清单并保留位点，最后一个共享库停用时也只删除 Connector、仍保留实例级位点。并下线库级 Dataphin 任务；目录 enabled=0 保留。',
    '停用',
    `${inst}.${schema}`,
  )
  if (!ok) return
  try {
    await disableTask(inst, schema)
    message.success(`已停用 ${inst}.${schema}`)
    load()
  } catch (e) {
    handleApiError(e, '无法停用库')
  }
}

// 启用等价于重新接入：直接打开新建接入流程（预填实例与库，须重新选表）。
function startEnable(inst: string, schema: string) {
  return openCreate(inst, schema)
}

async function confirmSnapshot(inst: string, schema: string) {
  let tables: string[] = []
  try {
    const inv = await getInventory({ instance: inst })
    const sch = inv[0]?.schemas.find((s) => s.schema_name === schema)
    tables = (sch?.tables ?? []).filter((t) => t.enabled).map((t) => t.table_name)
  } catch (e) {
    handleApiError(e, '加载接入表失败')
    return
  }
  if (!tables.length) {
    message.warning('没有已接入表可初始化')
    return
  }
  Modal.confirm({
    title: '触发全量初始化',
    content: `将加入接入队列：${tables.join(', ')}。接入队列在增量 connector 已有落盘位点后，删除旧 init connector 与其位点并重建（冷启动快照，全表重刷）；本轮由初始化监测线程判定成功/失败。`,
    okText: '加入队列',
    async onOk() {
      try {
        await triggerSnapshot(inst, schema, tables)
        message.success(`已触发全量初始化 ${inst}.${schema}`)
      } catch (e) {
        handleApiError(e, '触发初始化失败')
        throw e
      }
    },
  })
}
</script>

<template>
  <div>
    <div class="crumb">数据集成 / CDC / 接入任务</div>
    <div class="page-h">
      <h1>接入任务</h1>
      <div style="flex: 1" />
      <a-button v-resource="'button.onboard.create'" type="primary" @click="openCreate()">新建接入</a-button>
    </div>

    <div class="filters">
      <div class="f">
        <span>接入</span>
        <a-input v-model:value="filter.q" placeholder="搜索库名或实例" style="width: 180px" allow-clear />
      </div>
      <div class="f">
        <span>实例</span>
        <a-select
          v-model:value="filter.inst"
          style="width: 150px"
          allow-clear
          placeholder="全部实例"
          show-search
          :filter-option="filterSelectOption"
          :options="app.instances.map((i) => ({ value: i.name, label: i.name }))"
        />
      </div>
      <div class="f">
        <span>运行状态</span>
        <a-select v-model:value="filter.run" style="width: 130px" allow-clear placeholder="全部状态">
          <a-select-option value="运行中">运行中</a-select-option>
          <a-select-option value="失败">失败</a-select-option>
          <a-select-option value="已暂停">已暂停</a-select-option>
          <a-select-option value="已停止">已停止</a-select-option>
          <a-select-option value="部分运行">部分运行</a-select-option>
          <a-select-option value="状态不一致">状态不一致</a-select-option>
          <a-select-option value="已停用">已停用</a-select-option>
        </a-select>
      </div>
      <a-button @click="resetFilter">重置</a-button>
      <a-button v-resource="'button.task.query'" type="primary" @click="load">查询</a-button>
    </div>

    <div style="margin-bottom: 8px; font-size: 12px; color: var(--muted)">
      <a style="color: var(--brand)" @click="showMore = !showMore">更多筛选</a>
    </div>
    <div v-if="showMore" style="margin-bottom: 8px">
      <a-checkbox v-model:checked="filter.unready">仅看上一小时未落地</a-checkbox>
    </div>

    <a-table
      :columns="columns"
      :data-source="tasks"
      :loading="loading"
      :row-key="(r: Task) => `${r.instance}.${r.schema}`"
      :scroll="{ x: 1200 }"
      :pagination="tablePagination()"
      size="small"
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.dataIndex === 'instance'">
          <span class="c-brand">{{ record.instance }}</span>
        </template>
        <template v-else-if="column.dataIndex === 'schema'">
          <div class="t1">{{ record.schema }}</div>
          <div class="t2">表 {{ record.n }}</div>
        </template>
        <template v-else-if="column.dataIndex === 'sid'">
          <span class="mono">{{ record.sid }}</span>
        </template>
        <template v-else-if="column.key === 'type'">
          <div>MySQL CDC</div>
          <a-tag :color="record.sourceMode === 'instance' ? 'blue' : 'default'">
            {{ record.sourceMode === 'instance' ? '实例共享' : '库级独立' }}
          </a-tag>
        </template>
        <template v-else-if="column.dataIndex === 'run'">
          <span :class="runCls(record.run)">{{ record.run }}</span>
        </template>
        <template v-else-if="column.dataIndex === 'created'">{{ formatUtc(record.created) }}</template>
        <template v-else-if="column.dataIndex === 'updated'">{{ formatUtc(record.updated) }}</template>
        <template v-else-if="column.key === 'ops'">
          <a-space>
            <a v-resource="'button.task.detail'" @click="router.push(`/tasks/${record.instance}.${record.schema}`)">详情</a>
            <a v-if="!record.enabled" v-resource="'button.onboard.enable'" @click="startEnable(record.instance, record.schema)">启用</a>
            <a-dropdown v-else>
              <a>更多</a>
              <template #overlay>
                <a-menu>
                  <a-menu-item v-resource="'button.task.detail'" @click="router.push(`/tasks/${record.instance}.${record.schema}`)">详情</a-menu-item>
                  <a-menu-item v-resource="'button.onboard.snapshot'" @click="confirmSnapshot(record.instance, record.schema)">触发初始化</a-menu-item>
                  <a-menu-item v-resource="'button.onboard.disable'" danger @click="confirmDisable(record.instance, record.schema)">停用库</a-menu-item>
                </a-menu>
              </template>
            </a-dropdown>
          </a-space>
        </template>
      </template>
      <template #emptyText>
        <span class="st-muted">无匹配接入。</span>
        <a v-resource="'button.onboard.create'" @click="openCreate()">新建接入</a>
      </template>
    </a-table>

    <AppOverlay v-model:open="createOpen" :title="enableMode ? '启用接入' : '新建接入'">
      <div style="display: flex; flex-direction: column; gap: 16px">
        <a-alert
          v-if="enableMode"
          type="warning"
          show-icon
          message="启用等价于重新接入"
          :description="`库 ${createForm.inst}.${createForm.schema} 已停用。请重新选表并确认 Source 模式：库级模式重建独立 Source，实例模式加入共享 Source；两者都会重建本库 Sink 并触发全量初始化。`"
        />
        <a-card title="基础信息" size="small">
          <div class="filters">
            <div class="f">
              <span>实例</span>
              <a-select
                v-model:value="createForm.inst"
                style="width: 260px"
                show-search
                :disabled="enableMode"
                :filter-option="filterSelectOption"
                :options="app.instances.map((i) => ({ value: i.name, label: `${i.name} · ${i.db_user}@${i.db_host}:${i.db_port}` }))"
                @change="loadSourceDbs"
              />
            </div>
            <div class="f">
              <span>库名 schema_name</span>
              <a-input
                v-if="enableMode"
                :value="createForm.schema"
                disabled
                style="width: 220px"
              />
              <a-select
                v-else-if="!dbError"
                v-model:value="createForm.schema"
                show-search
                allow-clear
                :options="dbOptions"
                :filter-option="filterSelectOption"
                option-filter-prop="value"
                placeholder="请选择库名"
                style="width: 220px"
                :loading="dbLoading"
              />
              <a-auto-complete
                v-else
                v-model:value="createForm.schema"
                :options="dbOptions"
                :filter-option="filterSelectOption"
                placeholder="请选择或输入库名"
                style="width: 220px"
              />
            </div>
            <div class="f">
              <span>增量 Source 模式</span>
              <a-radio-group v-model:value="createForm.sourceMode" button-style="solid">
                <a-radio-button value="schema">库级独立</a-radio-button>
                <a-radio-button value="instance">实例共享</a-radio-button>
              </a-radio-group>
            </div>
          </div>
          <a-alert
            type="info"
            show-icon
            style="margin-top: 8px"
            :message="createForm.sourceMode === 'instance' ? '实例共享 Source' : '库级独立 Source'"
            :description="createForm.sourceMode === 'instance'
              ? '与同实例中选择实例模式的库共用一个 binlog reader，降低重复 IO；共享吞吐与反压故障域，适合表量和流量可控的库。'
              : '本库独立消费 binlog，隔离吞吐与反压；适合表多、高流量或需要独立运维的库。'"
          />
          <a-alert v-if="dbError && !enableMode" type="warning" :message="dbError" show-icon style="margin-top: 8px" />
          <p v-if="schemaOnboarded && !enableMode" class="st-warn" style="margin-top: 8px">
            该库已存在接入（含已停用），不能同名再建。提交仍 409。
          </p>
        </a-card>

        <a-card size="small">
          <template #title>
            选表
            <a-tag style="margin-left: 8px">已选 {{ selectedTables.length }} 张</a-tag>
          </template>
          <a-input v-model:value="tableQ" placeholder="表名或描述" style="width: 220px; margin-bottom: 8px" allow-clear />
          <a-spin :spinning="sourceLoading">
            <a-alert v-if="sourceError" type="warning" :message="sourceError" show-icon style="margin-bottom: 8px" />
            <a-table
              :data-source="filteredSource"
              row-key="table_name"
              size="small"
              :pagination="tablePagination()"
              :scroll="{ y: 320 }"
              :columns="[
                { title: '', key: 'chk', width: 40 },
                { title: '表名', dataIndex: 'table_name', width: 220 },
                { title: '表描述', dataIndex: 'table_comment' },
              ]"
            >
              <template #bodyCell="{ column, record }">
                <template v-if="column.key === 'chk'">
                  <a-checkbox
                    :checked="selectedTables.includes(record.table_name)"
                    @change="(e: { target: { checked: boolean } }) => toggleCreateTable(record.table_name, e.target.checked)"
                  />
                </template>
                <template v-else-if="column.dataIndex === 'table_name'">
                  <span class="mono">{{ record.table_name }}</span>
                </template>
                <template v-else>
                  <span class="t2">{{ record.table_comment || '—' }}</span>
                </template>
              </template>
              <template #emptyText>
                <span v-if="createForm.schema" class="st-muted">{{
                  sourceError
                    ? '源库表清单不可用，可改手工录入'
                    : '该库无未接入表（或源库为空）。可手工录入。'
                }}</span>
              </template>
            </a-table>
          </a-spin>
          <div class="f" style="margin-top: 8px">
            <span>手工表名（可选）</span>
            <a-textarea v-model:value="createForm.hand" placeholder="逗号或换行分隔" :rows="3" />
            <div style="margin-top: 8px">
              <a-button @click="applyHandCreate">应用</a-button>
            </div>
          </div>
        </a-card>

        <a-card size="small">
          <template #title>
            已选配置
            <a-tag style="margin-left: 8px">{{ selectedTables.length }} 张</a-tag>
          </template>
          <a-table
            :data-source="selectedCreateRows"
            row-key="name"
            size="small"
            :pagination="tablePagination()"
            :scroll="{ x: 980 }"
            :columns="[
              { title: '表', dataIndex: 'name', width: 160 },
              { title: '表描述', key: 'comment', width: 140 },
              { title: '模式', key: 'odsMode', width: 110 },
              { title: 'business_db', key: 'odsDb', width: 150 },
              { title: 'partition_live_number', key: 'odsLive', width: 160 },
              { title: 'pk_columns', key: 'odsPk', width: 140 },
              { title: 'track_columns', key: 'odsTr', width: 150 },
              { title: '', key: 'ops', width: 64 },
            ]"
          >
            <template #headerCell="{ column }">
              <template v-if="column.key === 'odsMode'">
                模式
                <a-tooltip placement="topLeft" :overlay-style="{ maxWidth: 'none' }" :overlay-inner-style="{ whiteSpace: 'nowrap' }">
                  <template #title>
                    <div v-for="line in DWD_MODE_HINTS" :key="line">{{ line }}</div>
                  </template>
                  <QuestionCircleOutlined style="color: var(--muted); cursor: help; margin-left: 4px" />
                </a-tooltip>
              </template>
              <template v-else>{{ column.title }}</template>
            </template>
            <template #bodyCell="{ column, record }">
              <template v-if="column.dataIndex === 'name'">
                <span class="mono">{{ record.name }}</span>
              </template>
              <template v-else-if="column.key === 'comment'">
                <span class="t2">{{ sourceCommentOf(record.name) }}</span>
              </template>
              <template v-else-if="column.key === 'odsMode'">
                <a-select
                  :value="bindCreateOds(record.name).mode"
                  style="width: 88px"
                  :options="[...ODS_ONBOARD_MODE_OPTIONS]"
                  @change="(m) => onOdsModeChange(record.name, String(m ?? ''))"
                />
              </template>
              <template v-else-if="column.key === 'odsDb'">
                <a-select
                  v-model:value="bindCreateOds(record.name).business_db"
                  style="width: 136px"
                  show-search
                  :filter-option="filterSelectOption"
                  :options="warehouseDbOptions"
                  :disabled="!bindCreateOds(record.name).mode"
                />
              </template>
              <template v-else-if="column.key === 'odsLive'">
                <a-input-number
                  v-model:value="bindCreateOds(record.name).live"
                  :min="1"
                  style="width: 140px"
                  placeholder="hi/hf=720 di/df=90"
                  :disabled="!needsPartitionLive(bindCreateOds(record.name).mode)"
                />
              </template>
              <template v-else-if="column.key === 'odsPk'">
                <a-input
                  v-model:value="bindCreateOds(record.name).pk"
                  placeholder="源表主键"
                  style="width: 120px"
                  :disabled="!bindCreateOds(record.name).mode"
                />
              </template>
              <template v-else-if="column.key === 'odsTr'">
                <a-input
                  v-model:value="bindCreateOds(record.name).track"
                  placeholder="chain 可选"
                  style="width: 130px"
                  :disabled="!needsTrackColumns(bindCreateOds(record.name).mode)"
                />
              </template>
              <template v-else-if="column.key === 'ops'">
                <a @click="toggleCreateTable(record.name, false)">移除</a>
              </template>
            </template>
            <template #emptyText><span class="st-muted">请勾选至少 1 张表</span></template>
          </a-table>
        </a-card>
      </div>
      <template #footer>
        <div style="display: flex; justify-content: flex-end; align-items: center; width: 100%">
          <a-space>
            <a-button @click="createOpen = false">取消</a-button>
            <a-button v-resource="'button.onboard.create'" type="primary" :loading="creating" @click="submitCreate">
              {{ enableMode ? '确认启用' : '提交接入' }}
            </a-button>
          </a-space>
        </div>
      </template>
    </AppOverlay>
  </div>
</template>
