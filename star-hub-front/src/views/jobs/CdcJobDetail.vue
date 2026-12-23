<script setup lang="ts">
import { ref, reactive, computed, watch, onMounted, onUnmounted, h } from 'vue'
import { useRouter, useRoute } from 'vue-router'
import { message, Modal } from 'ant-design-vue'
import {
  getInventoryPreferHour,
  getLoadSummary,
  getAudit,
  getMysqlLatest,
  getDwdTables,
  createDwdTables,
  updateDwdTable,
  disableTask,
  triggerSnapshot,
  patchTaskTables,
  deleteDwdTable,
  getOnboardTasks,
  cancelOnboardTask,
  getJob,
  getDags,
  getClassifyTasks,
  getSchemaReadiness,
  updateJobSchedule,
} from '@/api/index'
import type {
  Connector,
  DwdTable,
  DwdTableMode,
  InventorySchema,
  LoadSummary,
  MysqlLatestItem,
  OnboardTask,
  ReadinessItem,
  AuditRow,
  Job,
  HubDag,
  ClassifyTask,
} from '@/api/types'
import IngestVolumeCard from '@/components/IngestVolumeCard.vue'
import { useAppStore } from '@/stores/app'
import { formatUtc, previousHourKey } from '@/utils/time'
import { connectorRun, DWD_MODES, dwdWarehouseTable, isReadinessExempt, landCls, landingCell, landingLabel, partitionCell, replaceConnector, runCls, schemaRun, connectorRunState } from '@/utils/status'
import { confirmText, handleApiError } from '@/utils/error'
import { jobRunKinds } from '@/utils/jobs'
import { TABLE_PAGE_SIZE, tablePagination } from '@/utils/pagination'
import ConnectorActions from '@/components/ConnectorActions.vue'
import JobTypeTag from '@/components/JobTypeTag.vue'
import DoneStatusTag from '@/components/DoneStatusTag.vue'
import StatusTag from '@/components/StatusTag.vue'
import {
  applyOdsMode,
  applyPrimaryKeys,
  defaultBizDb,
  DWD_MODE_HINTS,
  fillMissingPks,
  needsPartitionLive,
  needsTrackColumns,
  newOdsRowCfg,
  DWD_MODE_OPTIONS,
  ODS_ONBOARD_MODE_OPTIONS,
  parseIdentList,
  pkColumnsOf,
  type OdsOnboardMode,
  type OdsRowCfg,
} from '@/utils/odsOnboard'
import { QuestionCircleOutlined } from '@ant-design/icons-vue'
import { filterSelectOption } from '@/utils/select'
import { useResourceTabs } from '@/composables/useResourceTabs'
import { dwdAnalysisSql, openSqlQueryAnalysis, sourceOdsAnalysisSql } from '@/utils/queryAnalysis'

const props = defineProps<{ instSchema: string }>()
const router = useRouter()
const route = useRoute()
const app = useAppStore()

function parseInstSchema(key: string) {
  const i = key.indexOf('.')
  if (i <= 0 || i === key.length - 1) return { inst: key, schema: '' }
  return { inst: key.slice(0, i), schema: key.slice(i + 1) }
}

const parsed = computed(() => parseInstSchema(props.instSchema))
const inst = computed(() => parsed.value.inst)
const sch = computed(() => parsed.value.schema)

const loading = ref(false)
const loadFailed = ref(false)
const loadedKey = ref('')
const activeTab = ref('overview')
const { visibleTabs, canSeeTab } = useResourceTabs(activeTab, [
  { key: 'overview', resource: 'tab.task.overview' },
  { key: 'conn', resource: 'tab.task.connector' },
  { key: 'tables', resource: 'tab.task.tables' },
  { key: 'queue', resource: 'tab.task.queue' },
  { key: 'ready', resource: 'tab.task.readiness' },
  { key: 'schedule', resource: 'tab.task.schedule' },
  { key: 'dwd', resource: 'tab.task.dwd' },
  { key: 'schema', resource: 'tab.task.schema' },
  { key: 'classify', resource: 'tab.task.classify' },
  { key: 'log', resource: 'tab.task.log' },
])
const schemaRow = ref<InventorySchema | null>(null)
const conns = ref<Connector[]>([])
const sinkFail = ref(false)
const readyItems = ref<ReadinessItem[]>([])
const mysqlTables = ref<MysqlLatestItem[]>([])
const dwdRows = ref<DwdTable[]>([])
const auditRows = ref<AuditRow[]>([])
const onboardTasks = ref<OnboardTask[]>([])
const queuedTables = ref<string[]>([])
const loadSummary = ref<LoadSummary | null>(null)
const schemaDoneLabel = ref('未就绪')
const mysqlLoaded = ref(false)
const mysqlFromSource = ref(false)
const dwdLoaded = ref(false)
const auditLoaded = ref(false)
const tablesTabLoading = ref(false)
const dwdCreateOpen = ref(false)
const dwdCreating = ref(false)
const dwdEditOpen = ref(false)
const dwdEditRow = ref<DwdTable | null>(null)
const dwdEditPk = ref('')
const dwdEditTrack = ref('')
const dwdEditDb = ref('')
const dwdEditLive = ref<number | undefined>()
const dwdEditEnabled = ref(true)
const dwdCreateChecked = ref<string[]>([])
const jobMeta = ref<Job | null>(null)
const scheduleDags = ref<HubDag[]>([])
const scheduleRunAt = ref('05')
const scheduleRetries = reactive<Record<string, { retries: number; retry_delay_sec: number }>>({})
const classifyRows = ref<ClassifyTask[]>([])
const manageOpen = ref(false)
const manageChecked = ref<string[]>([])
const manageHand = ref('')
const manageSaving = ref(false)
const odsCfg = reactive<Record<string, OdsRowCfg>>({})
const warehouseDbOptions = computed(() => app.warehouseDbs.map((d) => ({ value: d, label: d })))

function bizDbDefault() {
  return defaultBizDb(app.warehouseDbs, app.warehouseDb)
}

function resetOdsCfg() {
  for (const k of Object.keys(odsCfg)) delete odsCfg[k]
}

function isLockedTable(name: string) {
  return enabledTables.value.some((t) => t.table_name === name) || queuedSet.value.has(name)
}

function patchOdsPk(name: string, pk: string) {
  if (pk && odsCfg[name] && !odsCfg[name].pk) odsCfg[name].pk = pk
}

async function hydrateSourcePks(names?: string[]) {
  const instance = inst.value
  const schema = sch.value
  const targets = names ?? mysqlTables.value.map((t) => t.table_name)
  const found = await fillMissingPks(instance, schema, targets, (n) => pkColumnsOf(n, mysqlTables.value))
  if (!Object.keys(found).length) return
  if (inst.value !== instance || sch.value !== schema) return
  applyPrimaryKeys(mysqlTables.value, found)
  for (const [n, cols] of Object.entries(found)) patchOdsPk(n, cols.join(','))
}

function ensureOdsCfg(name: string, mode: OdsOnboardMode = 'di') {
  if (!odsCfg[name]) {
    odsCfg[name] = newOdsRowCfg(bizDbDefault(), mode, pkColumnsOf(name, mysqlTables.value).join(','))
  } else if (!odsCfg[name].pk) {
    odsCfg[name].pk = pkColumnsOf(name, mysqlTables.value).join(',')
  }
  if (!odsCfg[name].pk) void hydrateSourcePks([name])
  return odsCfg[name]
}

function isOdsEditable(name: string, onboarded: boolean) {
  if (queuedSet.value.has(name) && !onboarded) return false
  if (onboarded) return true
  return manageChecked.value.includes(name)
}

function peekOdsCfg(name: string, onboarded: boolean): OdsRowCfg {
  if (odsCfg[name]) return odsCfg[name]
  return newOdsRowCfg(
    bizDbDefault(),
    onboarded || queuedSet.value.has(name) ? '' : 'di',
    pkColumnsOf(name, mysqlTables.value).join(','),
  )
}

function bindOdsCfg(name: string, onboarded: boolean): OdsRowCfg {
  if (isOdsEditable(name, onboarded)) {
    return ensureOdsCfg(name, onboarded || queuedSet.value.has(name) ? '' : 'di')
  }
  return peekOdsCfg(name, onboarded)
}

function onOdsModeChange(name: string, mode: string) {
  applyOdsMode(ensureOdsCfg(name), (mode || '') as OdsOnboardMode)
}

function toggleManageTable(name: string, checked: boolean) {
  if (isLockedTable(name)) return
  if (checked) {
    if (!manageChecked.value.includes(name)) manageChecked.value.push(name)
    ensureOdsCfg(name, 'di')
  } else {
    const i = manageChecked.value.indexOf(name)
    if (i >= 0) manageChecked.value.splice(i, 1)
  }
}

function odsPlanOf(name: string) {
  const cfg = odsCfg[name]
  if (!cfg?.mode) return null
  return {
    table: name,
    mode: cfg.mode as DwdTableMode,
    business_db: cfg.business_db || bizDbDefault(),
    pk_columns: parseIdentList(cfg.pk).length ? parseIdentList(cfg.pk) : pkColumnsOf(name, mysqlTables.value),
    track_columns: needsTrackColumns(cfg.mode) ? parseIdentList(cfg.track) : [],
    live: cfg.live,
  }
}
const selectedTables = ref<string[]>([])
/** 表 / ODS Tab 本地搜索：输入框与已应用关键词分离；切任务重置，切 Tab / 轮询保留。 */
const tablesSearchInput = ref('')
const tablesSearch = ref('')
const dwdSearchInput = ref('')
const dwdSearch = ref('')
let tablesSearchTimer: ReturnType<typeof setTimeout> | null = null
let dwdSearchTimer: ReturnType<typeof setTimeout> | null = null
let loadGen = 0
let pollTimer: ReturnType<typeof setInterval> | null = null
let pollBusy = false

function normSearch(raw: string): string {
  return String(raw || '').trim().toLowerCase()
}

function fieldHit(q: string, ...values: Array<string | null | undefined>): boolean {
  if (!q) return true
  return values.some((v) => String(v ?? '').toLowerCase().includes(q))
}

const enabled = computed(() => schemaRow.value?.enabled ?? false)
const enabledTables = computed(() => mysqlTables.value.filter((t) => t.onboarded))
const queuedSet = computed(() => new Set(queuedTables.value))
const queueActive = computed(() =>
  onboardTasks.value.some((t) => t.status === 'pending' || t.status === 'running'),
)
const addRunning = computed(() =>
  onboardTasks.value.some((t) => t.kind === 'add_tables' && t.status === 'running'),
)
const holdActive = computed(() => !!schemaRow.value?.snapshot_in_progress)
const shouldPoll = computed(() => queueActive.value || holdActive.value)
const blockedInitSet = computed(() => {
  // 已在队列（pending）或本轮初始化（running）的表都不可重复触发初始化。
  const s = new Set(queuedTables.value)
  for (const t of onboardTasks.value) {
    if (t.status !== 'running') continue
    for (const n of t.tables ?? []) s.add(n)
  }
  return s
})
function isInitBlocked(name: string) {
  return blockedInitSet.value.has(name)
}
const snapshotSelectableAll = computed(() =>
  enabledTables.value.filter((t) => !blockedInitSet.value.has(t.table_name)),
)
const hour = computed(() => previousHourKey(app.timezone))

const runLabel = computed(() => (schemaRow.value ? schemaRun(schemaRow.value) : '未知'))

function connectorRows(schema: InventorySchema | null, schemaSink: Connector[]): Connector[] {
  const rows = [...(schema?.connectors ?? [])]
  const effective = schema?.effective_source
  if (effective && !rows.some((c) => c.name === effective.name)) rows.unshift(effective)
  return [...rows, ...schemaSink]
}

const landing = computed(() => landingLabel(readyItems.value, enabledTables.value.length))
const odsOverview = computed(() => {
  if (jobMeta.value?.create_lake === false) return '不入湖'
  const ods = loadSummary.value?.layers.ods
  const dwd = loadSummary.value?.layers.dwd
  if (!ods && !dwd) return '未开始'
  const ok = (ods?.ok ?? 0) + (ods?.skipped ?? 0) + (dwd?.ok ?? 0) + (dwd?.skipped ?? 0)
  const enabled = (ods?.enabled ?? 0) + (dwd?.enabled ?? 0)
  return enabled ? `${ok} / ${enabled}` : '未开始'
})
const volumeTableOptions = computed(() =>
  (schemaRow.value?.tables ?? [])
    .filter((t) => t.enabled)
    .map((t) => ({ value: t.table_name, label: t.table_name })),
)

function stubMysql(tableName: string, onboarded: boolean): MysqlLatestItem {
  return {
    instance_name: inst.value,
    database_name: sch.value,
    table_name: tableName,
    event_id: null,
    event_ts: null,
    updated_at: null,
    ddl_type: null,
    table_comment: null,
    primary_keys: [],
    charset: null,
    columns: [],
    has_schema: false,
    onboarded,
  }
}

function mergeMysql(items: MysqlLatestItem[], schema: InventorySchema | null): MysqlLatestItem[] {
  if (!schema) return items
  const map = new Map(items.map((i) => [i.table_name, { ...i }]))
  for (const t of schema.tables) {
    const existing = map.get(t.table_name)
    if (!existing) {
      map.set(t.table_name, stubMysql(t.table_name, t.enabled))
    } else {
      existing.onboarded = t.enabled
    }
  }
  return [...map.values()]
}

async function loadMysql(fromSource: boolean) {
  if (mysqlLoaded.value && (!fromSource || mysqlFromSource.value)) return
  const gen = loadGen
  try {
    const mysqlR = await getMysqlLatest({
      instance: inst.value,
      schema: sch.value,
      source: fromSource,
      include_columns: false,
    })
    if (gen !== loadGen) return
    if (!fromSource && mysqlFromSource.value) return
    mysqlTables.value = mergeMysql(mysqlR.items ?? [], schemaRow.value)
    mysqlLoaded.value = true
    mysqlFromSource.value = fromSource || mysqlFromSource.value
  } catch (e) {
    if (gen !== loadGen) return
    handleApiError(e, fromSource ? '加载源库表失败' : '加载源表快照失败')
  }
}

async function loadDwd() {
  if (dwdLoaded.value) return
  const gen = loadGen
  try {
    const rows = await getDwdTables(inst.value, sch.value)
    if (gen !== loadGen) return
    dwdRows.value = rows
    dwdLoaded.value = true
  } catch (e) {
    if (gen !== loadGen) return
    handleApiError(e, '加载 ODS（数仓）失败')
  }
}

async function loadAudit() {
  if (auditLoaded.value) return
  const gen = loadGen
  try {
    const audit = await getAudit({ target: `${inst.value}.${sch.value}`, limit: 50 })
    if (gen !== loadGen) return
    auditRows.value = audit.items
    auditLoaded.value = true
  } catch {
    if (gen !== loadGen) return
    auditRows.value = []
  }
}

async function loadOnboardTasks(silent = false) {
  const gen = loadGen
  try {
    const data = await getOnboardTasks(inst.value, sch.value, { limit: 50 })
    if (gen !== loadGen) return
    onboardTasks.value = data.items ?? []
    queuedTables.value = data.queued_tables ?? []
  } catch (e) {
    if (gen !== loadGen) return
    if (!silent) handleApiError(e, '加载接入队列失败')
  }
}

function stopPoll() {
  if (pollTimer) {
    clearInterval(pollTimer)
    pollTimer = null
  }
}

async function refreshInventoryQuiet() {
  const gen = loadGen
  try {
    const [invR, summaryR] = await Promise.all([
      getInventoryPreferHour({
        instance: inst.value,
        schema: sch.value,
        biz_hour_key: hour.value,
        include_config: false,
      }),
      getLoadSummary({
        biz_hour_key: hour.value,
        instance: inst.value,
        schema: sch.value,
      }).catch(() => loadSummary.value),
    ])
    if (gen !== loadGen) return
    const row = invR[0]
    schemaRow.value = row?.schemas.find((s) => s.schema_name === sch.value) ?? schemaRow.value
    sinkFail.value = (row?.schema_sink ?? []).some((c) => connectorRunState(c) === 'FAILED')
    conns.value = connectorRows(schemaRow.value, row?.schema_sink ?? [])
    readyItems.value = (schemaRow.value?.tables ?? [])
      .filter((t) => t.enabled)
      .map((t) => t.readiness)
      .filter((r): r is ReadinessItem => !!r)
    mysqlTables.value = mergeMysql(mysqlTables.value, schemaRow.value)
    if (summaryR) loadSummary.value = summaryR
  } catch {
    /* 轮询静默 */
  }
}

function startPoll() {
  if (pollTimer !== null) return
  pollTimer = setInterval(async () => {
    if (!inst.value || !sch.value || !schemaRow.value || loading.value || pollBusy) return
    pollBusy = true
    try {
      const before = onboardTasks.value.map((t) => `${t.id}:${t.status}`).join(',')
      await loadOnboardTasks(true)
      const after = onboardTasks.value.map((t) => `${t.id}:${t.status}`).join(',')
      const running = onboardTasks.value.some((t) => t.status === 'running')
      if (before !== after || running || holdActive.value) {
        await refreshInventoryQuiet()
      }
      if (!shouldPoll.value) stopPoll()
    } finally {
      pollBusy = false
    }
  }, 10000)
}

async function loadTabData(tab: string) {
  if (tab === 'tables') {
    tablesTabLoading.value = !(mysqlLoaded.value && dwdLoaded.value)
    try {
      await Promise.all([loadMysql(false), loadDwd()])
    } finally {
      tablesTabLoading.value = false
    }
  }
  if (tab === 'schema') await loadMysql(false)
  if (tab === 'dwd') await loadDwd()
  if (tab === 'log') await loadAudit()
  if (tab === 'schedule') await loadSchedule()
  if (tab === 'classify') await loadClassify()
}

async function loadSchedule() {
  try {
    jobMeta.value = await getJob(props.instSchema)
    scheduleRunAt.value = jobMeta.value.schedule?.run_at || '05'
    const kinds = jobMeta.value.schedule?.retries_by_kind || {}
    for (const k of Object.keys(scheduleRetries)) delete scheduleRetries[k]
    for (const kind of jobRunKinds(jobMeta.value)) {
      const cfg = kinds[kind]
      scheduleRetries[kind] = cfg
        ? { retries: cfg.retries, retry_delay_sec: cfg.retry_delay_sec }
        : { retries: 3, retry_delay_sec: 60 }
    }
  } catch {
    jobMeta.value = null
  }
  try {
    scheduleDags.value = await getDags(props.instSchema)
  } catch (e) {
    scheduleDags.value = []
    handleApiError(e, '加载调度 DAG 失败')
  }
}

async function saveSchedule() {
  try {
    await updateJobSchedule(props.instSchema, {
      run_at: scheduleRunAt.value,
      retries_by_kind: scheduleRetries,
    })
    message.success('已更新调度')
    await loadSchedule()
  } catch (e) {
    handleApiError(e, '更新调度失败')
  }
}

function retryOf(kind: string) {
  if (!scheduleRetries[kind]) scheduleRetries[kind] = { retries: 2, retry_delay_sec: 60 }
  return scheduleRetries[kind]
}

async function loadClassify() {
  try {
    classifyRows.value = await getClassifyTasks({ job_id: props.instSchema })
  } catch (e) {
    classifyRows.value = []
    handleApiError(e, '加载分级分类失败')
  }
}

async function load() {
  if (!inst.value || !sch.value) {
    schemaRow.value = null
    loadedKey.value = ''
    return
  }
  const key = props.instSchema
  const switched = loadedKey.value !== key
  if (switched) {
    schemaRow.value = null
    loadFailed.value = false
    resetDetailSearches()
  }
  const gen = ++loadGen
  loading.value = true
  mysqlLoaded.value = false
  mysqlFromSource.value = false
  dwdLoaded.value = false
  auditLoaded.value = false
  if (activeTab.value === 'tables') tablesTabLoading.value = true
  dwdRows.value = []
  auditRows.value = []
  onboardTasks.value = []
  queuedTables.value = []
  manageOpen.value = false
  manageChecked.value = []
  selectedTables.value = []
  try {
    try {
      await app.loadHealth()
    } catch {
      /* keep default timezone */
    }
    if (gen !== loadGen) return
    const [invR, summaryR, schemaReadyR, jobR] = await Promise.all([
      getInventoryPreferHour({
        instance: inst.value,
        schema: sch.value,
        biz_hour_key: hour.value,
        include_config: false,
      }),
      getLoadSummary({
        biz_hour_key: hour.value,
        instance: inst.value,
        schema: sch.value,
      }).catch((e) => {
        handleApiError(e, '加载落地总览失败')
        return null
      }),
      getSchemaReadiness({ biz_hour_key: hour.value, instance: inst.value }).catch(() => null),
      getJob(props.instSchema).catch(() => null),
    ])
    if (gen !== loadGen) return
    const row = invR[0]
    schemaRow.value = row?.schemas.find((s) => s.schema_name === sch.value) ?? null
    sinkFail.value = (row?.schema_sink ?? []).some((c) => connectorRunState(c) === 'FAILED')
    conns.value = connectorRows(schemaRow.value, row?.schema_sink ?? [])
    readyItems.value = (schemaRow.value?.tables ?? [])
      .filter((t) => t.enabled)
      .map((t) => t.readiness)
      .filter((r): r is ReadinessItem => !!r)
    mysqlTables.value = (schemaRow.value?.tables ?? []).map((t) => stubMysql(t.table_name, t.enabled))
    loadSummary.value = summaryR
    jobMeta.value = jobR
    const schemaItem = schemaReadyR?.items?.find((r) => r.src_instance === inst.value)
    schemaDoneLabel.value = schemaItem?.done_status
      ? String(schemaItem.done_status)
      : schemaItem?.is_ready
        ? 'valid'
        : 'waiting'
    loadedKey.value = key
    loadFailed.value = false
    await Promise.all([loadTabData(activeTab.value), loadOnboardTasks()])
    if (shouldPoll.value) startPoll()
    else stopPoll()
  } catch (e) {
    if (gen !== loadGen) return
    handleApiError(e, '加载接入详情失败')
    if (switched || !schemaRow.value) loadFailed.value = true
  } finally {
    if (gen === loadGen) loading.value = false
  }
}
watch(() => props.instSchema, load)
watch(activeTab, (tab) => {
  if (schemaRow.value) loadTabData(tab)
})
watch(
  () => route.query.tab,
  (t) => {
    if (typeof t === 'string' && t) activeTab.value = t
  },
  { immediate: true },
)
onMounted(load)
onUnmounted(() => {
  stopPoll()
  if (tablesSearchTimer) clearTimeout(tablesSearchTimer)
  if (dwdSearchTimer) clearTimeout(dwdSearchTimer)
})

const pendingAdd = computed(() =>
  manageChecked.value.filter(
    (n) => !enabledTables.value.some((t) => t.table_name === n) && !queuedSet.value.has(n),
  ),
)
const manageTableQ = ref('')
const filteredMysql = computed(() => {
  const q = manageTableQ.value.trim().toLowerCase()
  if (!q) return mysqlTables.value
  return mysqlTables.value.filter(
    (t) => t.table_name.toLowerCase().includes(q) || (t.table_comment || '').toLowerCase().includes(q),
  )
})
const pendingAddRows = computed(() => pendingAdd.value.map((name) => ({ name })))

function mysqlCommentOf(name: string) {
  return mysqlTables.value.find((t) => t.table_name === name)?.table_comment || '—'
}

async function openManage() {
  manageChecked.value = [
    ...enabledTables.value.map((t) => t.table_name),
    ...queuedTables.value,
  ]
  manageHand.value = ''
  manageTableQ.value = ''
  resetOdsCfg()
  manageOpen.value = true
  await Promise.all([
    app.loadWarehouseDatabases().catch(() => undefined),
    loadMysql(true),
    loadDwd(),
  ])
  for (const t of mysqlTables.value) {
    if (isLockedTable(t.table_name)) ensureOdsCfg(t.table_name, '')
  }
  void hydrateSourcePks()
}

function applyHandManage() {
  const hand = [...new Set(manageHand.value.split(/[,\s]+/).filter(Boolean))]
  if (!hand.length) {
    message.warning('请先填写手工表名')
    return
  }
  const added: string[] = []
  const onboarded: string[] = []
  const missing: string[] = []
  hand.forEach((n) => {
    const r = mysqlTables.value.find((t) => t.table_name === n)
    if (!r) {
      missing.push(n)
      return
    }
    if (r.onboarded) {
      onboarded.push(n)
      return
    }
    if (queuedSet.value.has(n)) {
      onboarded.push(n)
      return
    }
    if (!manageChecked.value.includes(n)) {
      manageChecked.value.push(n)
      ensureOdsCfg(n, 'di')
      added.push(n)
    }
  })
  manageHand.value = ''
  const seg: string[] = []
  if (added.length) seg.push(`${added.length} 表新增`)
  if (onboarded.length) seg.push(`${onboarded.length} 表已接入或排队中`)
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

async function submitManage() {
  const add = pendingAdd.value
  const odsNames = [...new Set([...add, ...enabledTables.value.map((t) => t.table_name)])]
  const odsAll = odsNames.map((n) => odsPlanOf(n)).filter((x): x is NonNullable<typeof x> => !!x)
  if (!add.length && !odsAll.length) {
    message.warning('待添加 0 张，且未选择要创建的 ODS（数仓）')
    return
  }
  const skippedPk = odsAll.filter((it) => !it.pk_columns.length)
  const odsReady = odsAll.filter((it) => it.pk_columns.length)
  const taken = new Set(dwdRows.value.map((r) => `${r.src_table}.${r.table_mode}`))
  const dup = odsReady.find((it) => taken.has(`${it.table}.${it.mode}`))
  if (dup) {
    message.error(`${dup.table}.${dup.mode} 已存在`)
    return
  }
  manageSaving.value = true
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
    const data = await patchTaskTables(inst.value, sch.value, add, [], odsTables)
    if (add.length) {
      if (data.queued) {
        message.success(`已加入接入队列：${add.join(', ')}。将与同库排队加表合并执行`)
      } else {
        message.success(`表已接入：${add.join(', ')}`)
      }
    }
    if (data.ods_created) {
      message.success(`已创建 ${data.ods_created} 条 ODS（数仓）`)
      dwdLoaded.value = false
    }
    if (skippedPk.length) {
      message.warning(`未建 ODS（无主键）：${skippedPk.map((it) => it.table).join(', ')}`)
    }
    manageOpen.value = false
    load()
  } catch (e) {
    handleApiError(e, '管理接入表失败')
  } finally {
    manageSaving.value = false
  }
}

async function confirmDisable() {
  const ok = await confirmText(
    `停用库 ${props.instSchema}`,
    '将删除该库全部接入表、库级 Init/Sink；库级 Source 会删除位点，实例共享 Source 则刷新聚合清单并保留位点，最后一个共享库停用时也只删除 Connector、仍保留实例级位点。并暂停库级 Airflow 任务；目录 enabled=0 保留。',
    '停用',
    props.instSchema,
  )
  if (!ok) return
  try {
    await disableTask(inst.value, sch.value)
    message.success(`已停用 ${props.instSchema}`)
    router.push('/jobs')
  } catch (e) {
    handleApiError(e, '无法停用库')
  }
}

// 启用等价于重新接入：跳转到接入列表并打开新建接入流程（预填实例与库，须重新选表）。
function startEnable() {
  router.push({ path: '/jobs', query: { enable: props.instSchema } })
}

function snapshotTables(tables?: string | string[]) {
  if (typeof tables === 'string') return [tables]
  if (Array.isArray(tables)) return [...tables]
  // 页头「触发初始化」无勾选时：全量可触发表（不受当前页 / 搜索限制）
  return snapshotSelectableAll.value.map((t) => t.table_name)
}

function toggleSelectTable(name: string, checked: boolean) {
  if (checked) {
    if (!selectedTables.value.includes(name)) selectedTables.value = [...selectedTables.value, name]
    return
  }
  selectedTables.value = selectedTables.value.filter((n) => n !== name)
}

function toggleSelectAllTables(checked: boolean) {
  // 表头全选仅当前搜索结果页：勾选并集写入，取消只去掉本页
  const pageNames = snapshotSelectable.value.map((t) => t.table_name)
  if (checked) {
    selectedTables.value = [...new Set([...selectedTables.value, ...pageNames])]
    return
  }
  const drop = new Set(pageNames)
  selectedTables.value = selectedTables.value.filter((n) => !drop.has(n))
}

function confirmSnapshot(tables?: string | string[]) {
  const names = snapshotTables(tables).filter((n) => !isInitBlocked(n))
  if (Array.isArray(tables) && !names.length) {
    message.warning('所选表均在快照执行中或接入队列中，不能重复触发')
    return
  }
  if (!names.length) {
    message.warning('没有可触发初始化的已接入表')
    return
  }
  Modal.confirm({
    title: '触发全量初始化',
    content: `将加入接入队列：${names.join(', ')}。接入队列在增量 connector 已有落盘位点后，删除旧 init connector 与其位点并重建，冷启动快照（全表重刷）。已在快照或队列中的表不可重复触发。`,
    okText: '加入队列',
    async onOk() {
      try {
        const data = await triggerSnapshot(inst.value, sch.value, names)
        if (data.queued) {
          message.success(`已加入接入队列：${names.join(', ')}`)
        } else {
          message.success('已触发全量初始化')
        }
        selectedTables.value = []
        load()
      } catch (e) {
        handleApiError(e, '触发初始化失败')
        throw e
      }
    },
  })
}

async function confirmRemove(tableName: string) {
  const remaining = enabledTables.value.filter((t) => t.table_name !== tableName)
  if (!remaining.length) {
    message.error('table.include.list 不能为空')
    return
  }
  if (addRunning.value) {
    message.warning('加表任务执行中，请待接入队列完成后再移出')
    return
  }
  Modal.confirm({
    title: `移出表 ${tableName}`,
    content: '将从 include.list 去掉并 enabled=0，不删 Topic/S3。若该表仍在排队中会一并取消。PUT config 会重启 Source task。',
    okText: '移出',
    okType: 'danger',
    async onOk() {
      try {
        await patchTaskTables(inst.value, sch.value, [], [tableName])
        message.success(`已移出 ${tableName}`)
        load()
      } catch (e) {
        handleApiError(e, '无法移出表')
        throw e
      }
    },
  })
}

async function confirmCancelTask(record: OnboardTask) {
  if (record.status !== 'pending') {
    message.warning('仅排队中的任务可取消')
    return
  }
  Modal.confirm({
    title: `取消接入任务 #${record.id}`,
    content: `将取消排队中的${kindLabel(record.kind)}：${(record.tables || []).join(', ') || '—'}`,
    okText: '取消任务',
    okType: 'danger',
    async onOk() {
      try {
        await cancelOnboardTask(inst.value, sch.value, record.id)
        message.success(`已取消任务 #${record.id}`)
        await loadOnboardTasks()
        if (!shouldPoll.value) stopPoll()
      } catch (e) {
        handleApiError(e, '无法取消任务')
        throw e
      }
    },
  })
}

async function analyzeSourceTable(table: string) {
  const sql = sourceOdsAnalysisSql(app.warehouseDb, inst.value, sch.value, table, app.timezone)
  try {
    await openSqlQueryAnalysis(sql)
    message.success('已复制上一小时查询 SQL，可直接在查询分析页粘贴')
  } catch (e) {
    handleApiError(e, '复制查询 SQL 失败')
  }
}

async function analyzeDwd(row: DwdTable) {
  const sql = dwdAnalysisSql(
    row.business_db,
    row.src_instance,
    row.src_schema,
    row.src_table,
    row.table_mode,
    app.timezone,
  )
  try {
    await openSqlQueryAnalysis(sql)
    message.success('已复制上一周期查询 SQL，可直接在查询分析页粘贴')
  } catch (e) {
    handleApiError(e, '复制查询 SQL 失败')
  }
}

function openDwdEdit(row: DwdTable) {
  dwdEditRow.value = row
  dwdEditPk.value = (row.pk_columns || []).join(',')
  dwdEditTrack.value = (row.track_columns || []).join(',')
  dwdEditDb.value = row.business_db
  dwdEditLive.value = row.partition_live_number ?? undefined
  dwdEditEnabled.value = row.enabled
  dwdEditOpen.value = true
}

async function submitDwdEdit() {
  const row = dwdEditRow.value
  if (!row) return
  try {
    await updateDwdTable(row.src_instance, row.src_schema, row.src_table, row.table_mode, {
      pk_columns: dwdEditPk.value.split(/[,\s]+/).filter(Boolean),
      track_columns: dwdEditTrack.value.split(/[,\s]+/).filter(Boolean),
      business_db: dwdEditDb.value,
      partition_live_number: dwdEditLive.value ?? null,
      enabled: dwdEditEnabled.value,
    })
    message.success('已更新 ODS（数仓）')
    dwdEditOpen.value = false
    await loadDwd()
  } catch (e) {
    handleApiError(e, '更新 ODS（数仓）失败')
  }
}

const dwdCreateCandidates = computed(() =>
  enabledTables.value.filter((t) => {
    const modes = new Set(dwdRows.value.filter((r) => r.src_table === t.table_name).map((r) => r.table_mode))
    return DWD_MODES.some((m) => !modes.has(m))
  }),
)

function firstFreeMode(table: string) {
  const modes = new Set(dwdRows.value.filter((r) => r.src_table === table).map((r) => r.table_mode))
  return DWD_MODES.find((m) => !modes.has(m)) || 'di'
}

async function submitDwdCreate() {
  const tables = dwdCreateChecked.value
    .map((name) => {
      const cfg = bindOdsCfg(name, true)
      const mode = cfg.mode || firstFreeMode(name)
      if (!mode) return null
      return {
        src_table: name,
        table_mode: mode as DwdTableMode,
        business_db: cfg.business_db || bizDbDefault(),
        pk_columns: cfg.pk.split(/[,\s]+/).filter(Boolean),
        track_columns: cfg.track.split(/[,\s]+/).filter(Boolean),
        partition_live_number: cfg.live ?? null,
      }
    })
    .filter((x): x is NonNullable<typeof x> => !!x)
  if (!tables.length) {
    message.warning('请选择要创建的 ODS（数仓）')
    return
  }
  dwdCreating.value = true
  try {
    const res = await createDwdTables(inst.value, sch.value, tables)
    message.success(`已创建 ${res.created} 条 ODS（数仓）`)
    dwdCreateOpen.value = false
    dwdCreateChecked.value = []
    await loadDwd()
  } catch (e) {
    handleApiError(e, '创建 ODS（数仓）失败')
  } finally {
    dwdCreating.value = false
  }
}

async function confirmDelDwd(row: DwdTable) {
  const ok = await confirmText(
    '删除 ODS（数仓）',
    `将删除 ${row.src_instance}.${row.src_schema}.${row.src_table}.${row.table_mode}，并下线对应数仓加载 DAG。`,
    '删除',
    `${row.src_table}.${row.table_mode}`,
  )
  if (!ok) return
  try {
    await deleteDwdTable(row.src_instance, row.src_schema, row.src_table, row.table_mode)
    message.success('已删除 ODS（数仓）')
    load()
  } catch (e) {
    handleApiError(e, '删除 ODS（数仓）失败')
  }
}

function runOf(record: unknown) {
  return connectorRun(record as Connector)
}

function onConnectorChanged(updated: Connector) {
  conns.value = replaceConnector(conns.value, updated)
  if (!schemaRow.value) return
  schemaRow.value = {
    ...schemaRow.value,
    connectors: replaceConnector(schemaRow.value.connectors, updated),
  }
}

function onConnectorDeleted(name: string) {
  conns.value = conns.value.filter((c) => c.name !== name)
  if (!schemaRow.value) return
  schemaRow.value = {
    ...schemaRow.value,
    connectors: schemaRow.value.connectors.filter((c) => c.name !== name),
  }
}

function kindLabel(kind: string) {
  if (kind === 'create_schema') return '新建库'
  if (kind === 'add_tables') return '加表'
  if (kind === 'trigger_snapshot') return '初始化'
  return kind
}

function statusLabel(status: string): [string, string] {
  if (status === 'pending') return ['排队中', 'processing']
  if (status === 'running') return ['执行中', 'warning']
  if (status === 'succeeded') return ['成功', 'success']
  if (status === 'failed') return ['失败', 'error']
  if (status === 'cancelled') return ['已取消', 'default']
  return [status, 'default']
}

function taskNote(record: OnboardTask) {
  const parts: string[] = []
  const raw = record.result
  if (raw && typeof raw === 'object' && 'merged_task_ids' in raw) {
    const ids = (raw as { merged_task_ids?: unknown }).merged_task_ids
    if (Array.isArray(ids) && ids.length > 1) parts.push(`合并执行 ${ids.join(',')}`)
  }
  if (record.status === 'running' && (record.kind === 'trigger_snapshot' || record.kind === 'create_schema' || record.kind === 'add_tables')) {
    parts.push('已占闸，等待解闸后标记成功')
  }
  if (record.error_message) parts.push(record.error_message)
  return parts.join(' · ') || '—'
}

const connCols = [
  { title: 'Connector', key: 'name', width: 280 },
  { title: '类型', dataIndex: 'role', width: 100 },
  { title: '运行状态', key: 'run', width: 100 },
  { title: '数据落地', key: 'land', width: 100 },
  { title: '操作', key: 'ops', width: 140 },
]
const readyCols = [
  { title: '表', key: 'k', width: 220 },
  { title: '⓪', key: 'c0', width: 60 },
  { title: '①', key: 'c1', width: 60 },
  { title: '② quiet', key: 'c2', width: 80 },
  { title: '落地就绪', key: 'land', width: 110 },
  { title: 'ODS（binlog）', key: 'part', width: 110 },
  { title: '操作', key: 'ops', width: 70 },
]
const dwdCols = computed(() => {
  const cols = [
    { title: '源表', dataIndex: 'src_table', width: 120 },
    { title: '模式', dataIndex: 'table_mode', width: 80 },
    { title: '目标库', dataIndex: 'business_db', width: 120 },
    { title: '主键', key: 'pk', width: 120 },
    { title: '跟踪列', key: 'track' },
    { title: '分区保留', dataIndex: 'partition_live_number', width: 90 },
    { title: '启用', key: 'on', width: 70 },
    { title: '最近 evolve', key: 'evolved', width: 180 },
    { title: '更新', key: 'ts', width: 180 },
    { title: '对应数仓表名 DAG', key: 'dag', width: 180 },
  ]
  cols.push({ title: '操作', key: 'ops', width: 150 })
  return cols
})

type TableTabRow = {
  row_key: string
  table_name: string
  table_comment: string | null
  dwd: DwdTable | null
  dwdTableName: string | null
  rowSpan: number
}

function dwdModeRank(mode: string) {
  const i = (DWD_MODES as readonly string[]).indexOf(mode)
  return i < 0 ? DWD_MODES.length : i
}

function tableSpanCell(record: TableTabRow) {
  return { rowSpan: record.rowSpan }
}

const tablePage = ref(1)
const tablePageSize = ref(TABLE_PAGE_SIZE)
const dwdPage = ref(1)
const dwdPageSize = ref(TABLE_PAGE_SIZE)

function resetDetailSearches() {
  if (tablesSearchTimer) clearTimeout(tablesSearchTimer)
  if (dwdSearchTimer) clearTimeout(dwdSearchTimer)
  tablesSearchTimer = null
  dwdSearchTimer = null
  tablesSearchInput.value = ''
  tablesSearch.value = ''
  dwdSearchInput.value = ''
  dwdSearch.value = ''
  tablePage.value = 1
  tablePageSize.value = TABLE_PAGE_SIZE
  dwdPage.value = 1
  dwdPageSize.value = TABLE_PAGE_SIZE
}

function applyTablesSearch(raw: string) {
  if (tablesSearchTimer) {
    clearTimeout(tablesSearchTimer)
    tablesSearchTimer = null
  }
  tablesSearchInput.value = raw
  const next = String(raw || '').trim()
  if (tablesSearch.value === next) return
  tablesSearch.value = next
  tablePage.value = 1
  selectedTables.value = []
}

function onTablesSearchInput(raw: string) {
  tablesSearchInput.value = raw
  if (tablesSearchTimer) clearTimeout(tablesSearchTimer)
  // 清除 / 空串立即恢复全量，不等 300ms
  if (!String(raw || '').trim()) {
    applyTablesSearch(raw)
    return
  }
  tablesSearchTimer = setTimeout(() => applyTablesSearch(raw), 300)
}

function applyDwdSearch(raw: string) {
  if (dwdSearchTimer) {
    clearTimeout(dwdSearchTimer)
    dwdSearchTimer = null
  }
  dwdSearchInput.value = raw
  const next = String(raw || '').trim()
  if (dwdSearch.value === next) return
  dwdSearch.value = next
  dwdPage.value = 1
}

function onDwdSearchInput(raw: string) {
  dwdSearchInput.value = raw
  if (dwdSearchTimer) clearTimeout(dwdSearchTimer)
  if (!String(raw || '').trim()) {
    applyDwdSearch(raw)
    return
  }
  dwdSearchTimer = setTimeout(() => applyDwdSearch(raw), 300)
}

const tableTabGroupsAll = computed((): TableTabRow[][] => {
  const groups = new Map<string, DwdTable[]>()
  for (const d of dwdRows.value) {
    const list = groups.get(d.src_table)
    if (list) list.push(d)
    else groups.set(d.src_table, [d])
  }
  const out: TableTabRow[][] = []
  for (const t of enabledTables.value) {
    const dwds = [...(groups.get(t.table_name) ?? [])].sort(
      (a, b) => dwdModeRank(a.table_mode) - dwdModeRank(b.table_mode),
    )
    if (!dwds.length) {
      out.push([
        {
          row_key: t.table_name,
          table_name: t.table_name,
          table_comment: t.table_comment,
          dwd: null,
          dwdTableName: null,
          rowSpan: 1,
        },
      ])
      continue
    }
    out.push(
      dwds.map((d, i) => ({
        row_key: `${t.table_name}.${d.table_mode}`,
        table_name: t.table_name,
        table_comment: t.table_comment,
        dwd: d,
        dwdTableName: dwdWarehouseTable(d.src_schema, d.src_table, d.src_instance, d.table_mode),
        rowSpan: i === 0 ? dwds.length : 0,
      })),
    )
  }
  return out
})

const tableTabGroups = computed((): TableTabRow[][] => {
  const q = normSearch(tablesSearch.value)
  if (!q) return tableTabGroupsAll.value
  return tableTabGroupsAll.value.filter((group) => {
    const head = group[0]
    if (!head) return false
    return fieldHit(
      q,
      head.table_name,
      head.table_comment,
      ...group.map((r) => r.dwdTableName),
    )
  })
})

const tableTabRows = computed((): TableTabRow[] => {
  const start = (tablePage.value - 1) * tablePageSize.value
  return tableTabGroups.value.slice(start, start + tablePageSize.value).flat()
})

/** 表头全选：仅当前搜索结果的当前页可选源表。 */
const snapshotSelectable = computed(() => {
  const names = new Set<string>()
  for (const row of tableTabRows.value) {
    if (row.rowSpan > 0 && !blockedInitSet.value.has(row.table_name)) names.add(row.table_name)
  }
  return [...names].map((table_name) => ({ table_name }))
})

const filteredDwdRows = computed(() => {
  const q = normSearch(dwdSearch.value)
  if (!q) return dwdRows.value
  const bySrc = new Set(
    dwdRows.value.filter((r) => fieldHit(q, r.src_table)).map((r) => r.src_table),
  )
  return dwdRows.value.filter((r) => {
    if (bySrc.has(r.src_table)) return true
    return fieldHit(
      q,
      dwdWarehouseTable(r.src_schema, r.src_table, r.src_instance, r.table_mode),
    )
  })
})

const dwdTabRows = computed(() => {
  const start = (dwdPage.value - 1) * dwdPageSize.value
  return filteredDwdRows.value.slice(start, start + dwdPageSize.value)
})

watch(
  () => [tableTabGroups.value.length, tablePageSize.value] as const,
  ([total, ps]) => {
    const maxPage = Math.max(1, Math.ceil(total / ps) || 1)
    if (tablePage.value > maxPage) tablePage.value = maxPage
  },
)

watch(
  () => [filteredDwdRows.value.length, dwdPageSize.value] as const,
  ([total, ps]) => {
    const maxPage = Math.max(1, Math.ceil(total / ps) || 1)
    if (dwdPage.value > maxPage) dwdPage.value = maxPage
  },
)

function onTablePageChange(p: number, ps: number) {
  tablePage.value = p
  tablePageSize.value = ps
}

function onDwdPageChange(p: number, ps: number) {
  dwdPage.value = p
  dwdPageSize.value = ps
}

const tableSelectAllChecked = computed(
  () =>
    snapshotSelectable.value.length > 0 &&
    snapshotSelectable.value.every((t) => selectedTables.value.includes(t.table_name)),
)
const tableSelectAllIndeterminate = computed(
  () =>
    !tableSelectAllChecked.value &&
    snapshotSelectable.value.some((t) => selectedTables.value.includes(t.table_name)),
)

const tableCols = computed(() => {
  const span = { customCell: tableSpanCell }
  const cols: { title: string; key?: string; dataIndex?: string; width?: number; customCell?: typeof tableSpanCell }[] =
    []
  if (enabled.value) cols.push({ title: '', key: 'chk', width: 40, ...span })
  cols.push(
    { title: '表', dataIndex: 'table_name', width: 140, ...span },
    { title: '表描述', dataIndex: 'table_comment', width: 140, ...span },
    { title: 'ODS（数仓）', key: 'dwd', width: 280 },
    { title: '接入', key: 'status', width: 80, ...span },
    { title: '操作', key: 'ops', width: 250, ...span },
  )
  return cols
})
</script>

<template>
  <div v-if="loading && !schemaRow" style="padding: 40px; text-align: center"><a-spin /></div>

  <div v-else-if="loadFailed && !schemaRow">
    <div class="crumb">数据集成 / 接入 / 接入任务 / {{ instSchema }}</div>
    <a-result status="error" title="加载接入详情失败" sub-title="请检查网络或后端服务后重试">
      <template #extra>
        <a-button v-resource="'button.task.query'" type="primary" @click="load">重试</a-button>
        <a-button @click="router.push('/jobs')">返回列表</a-button>
      </template>
    </a-result>
  </div>

  <div v-else-if="!schemaRow">
    <div class="crumb">数据集成 / 接入 / 接入任务 / 不存在</div>
    <a-result status="404" title="接入不存在" sub-title="该接入任务不存在或已被删除">
      <template #extra>
        <a-button type="primary" @click="router.push('/jobs')">返回列表</a-button>
      </template>
    </a-result>
  </div>

  <div v-else>
    <div class="crumb">数据集成 / 接入 / 接入任务 / {{ instSchema }}</div>
    <div class="page-h" style="flex-wrap: wrap">
      <a-button @click="router.push('/jobs')">返回</a-button>
      <h1>{{ instSchema }}</h1>
      <JobTypeTag type="cdc" />
      <div style="flex: 1" />
      <template v-if="enabled">
        <a-button v-resource="'button.onboard.tables'" type="primary" @click="openManage">管理接入表</a-button>
        <a-button v-resource="'button.onboard.disable'" danger @click="confirmDisable">停用</a-button>
      </template>
      <template v-else>
        <a-button v-resource="'button.onboard.enable'" type="primary" @click="startEnable">启用</a-button>
        <a-tag color="warning">已停用 · 启用需重新选表接入</a-tag>
      </template>
    </div>
    <div
      v-if="schemaRow.snapshot_in_progress"
      class="alert"
      style="margin-bottom: 12px"
    >
      全量初始化进行中（init connector 快照）：仅本轮表清单内未落地表暂不新锁存；同库未进清单的表可照常锁存，不整库强制关闭闸门。
      本轮表 {{ [...blockedInitSet].join(', ') || '—' }}
      。正在快照或接入队列中的表不可重复触发初始化；其它已接入表可勾选入队，本轮结束后串行执行。加表仍可入队。移出在初始化中会 409。
    </div>

    <a-empty v-if="!visibleTabs.length" description="当前角色无可见标签页" />
    <a-tabs v-else v-model:active-key="activeTab" size="small">
      <a-tab-pane v-if="canSeeTab('overview')" key="overview" tab="概览">
        <div class="stat-row stat-row-6">
          <div class="stat-card">
            <div class="stat-v" :class="runCls(runLabel)">{{ runLabel }}</div>
            <div class="stat-l">库级运行 Connector</div>
          </div>
          <div class="stat-card">
            <div class="stat-v" :class="sinkFail ? 'st-warn' : 'st-ok'">
              {{ sinkFail ? 'Schema Sink 失败' : 'Schema Sink 正常' }}
            </div>
            <div class="stat-l">Schema Sink 运行</div>
          </div>
          <div class="stat-card">
            <div class="stat-v">{{ enabledTables.length }}</div>
            <div class="stat-l">enabled 表</div>
          </div>
          <div class="stat-card">
            <div class="stat-v" :class="landCls(landing)">{{ landing }}</div>
            <div class="stat-l">上一小时业务 done</div>
          </div>
          <div class="stat-card">
            <DoneStatusTag :status="schemaDoneLabel" />
            <div class="stat-l">上一小时 Schema done</div>
          </div>
          <div class="stat-card">
            <div class="stat-v">{{ odsOverview }}</div>
            <div class="stat-l">上一小时 ODS 成功</div>
          </div>
        </div>
        <IngestVolumeCard
          v-if="activeTab === 'overview'"
          :key="instSchema"
          :locked-instance="inst"
          :locked-schema="sch"
          :show-instance="false"
          :show-schema="false"
          :table-options="volumeTableOptions"
          style="margin-bottom: 12px"
        />
      </a-tab-pane>

      <a-tab-pane v-if="canSeeTab('conn')" key="conn" tab="Connector">
        <a-table :columns="connCols" :data-source="conns" row-key="name" size="small" :pagination="tablePagination()">
          <template #bodyCell="{ column, record }">
            <template v-if="column.key === 'name'">
              <div class="t1 mono">{{ record.name }}</div>
              <div class="t2">
                {{
                  record.role === 'schema_sink'
                    ? '全局复用'
                    : record.role === 'source_instance'
                      ? `${record.instance_name} · 实例级共享`
                      : `${record.instance_name}.${record.schema_name}`
                }}
              </div>
            </template>
            <template v-else-if="column.key === 'run'">
              <span :class="runOf(record)[1]">{{ runOf(record)[0] }}</span>
            </template>
            <template v-else-if="column.key === 'land'">
              <span :class="landCls(record.role === 'schema_sink' ? '—' : landing)">{{
                record.role === 'schema_sink' ? '—' : landing
              }}</span>
            </template>
            <template v-else-if="column.key === 'ops'">
              <ConnectorActions
                v-if="enabled && record.role !== 'source_instance'"
                :connector="record as Connector"
                mode="menu"
                show-detail
                @changed="onConnectorChanged"
                @deleted="onConnectorDeleted"
              />
              <a v-else v-resource="'button.connector.detail'" class="t2" @click="router.push(`/connectors/${encodeURIComponent(record.name)}`)">详情</a>
            </template>
          </template>
        </a-table>
      </a-tab-pane>

      <a-tab-pane v-if="canSeeTab('tables')" key="tables" tab="表">
        <div class="filters" style="align-items: center; margin-bottom: 12px">
          <a-input-search
            :value="tablesSearchInput"
            allow-clear
            placeholder="搜索源表名、表描述或 ODS 表名"
            style="width: 320px; max-width: 100%"
            @update:value="onTablesSearchInput"
            @search="applyTablesSearch"
            @press-enter="(e: KeyboardEvent) => applyTablesSearch((e.target as HTMLInputElement).value)"
          />
          <span class="hint" style="margin-left: 8px"
            >匹配 {{ tableTabGroups.length }} / 共 {{ tableTabGroupsAll.length }} 张源表</span
          >
        </div>
        <div v-if="enabled" style="margin-bottom: 8px">
          <a-button
            v-resource="'button.onboard.snapshot'"
            size="small"
            type="primary"
            :disabled="!selectedTables.some((n) => !isInitBlocked(n))"
            @click="confirmSnapshot(selectedTables)"
            >对所选表触发初始化{{ selectedTables.length ? ` (${selectedTables.length})` : '' }}</a-button
          >
        </div>
        <a-table
          :data-source="tableTabRows"
          :row-key="(r: TableTabRow) => r.row_key"
          size="small"
          :pagination="false"
          :loading="tablesTabLoading"
          :columns="tableCols"
        >
          <template #headerCell="{ column }">
            <template v-if="column.key === 'chk'">
              <a-checkbox
                :checked="tableSelectAllChecked"
                :indeterminate="tableSelectAllIndeterminate"
                :disabled="!snapshotSelectable.length"
                @change="(e: { target: { checked: boolean } }) => toggleSelectAllTables(e.target.checked)"
              />
            </template>
            <template v-else>{{ column.title }}</template>
          </template>
          <template #bodyCell="{ column, record }">
            <template v-if="column.key === 'chk'">
              <a-checkbox
                :checked="selectedTables.includes(record.table_name)"
                :disabled="isInitBlocked(record.table_name)"
                :title="
                  isInitBlocked(record.table_name) ? '该表正在快照或已在接入队列中，不能重复触发' : undefined
                "
                @change="(e: { target: { checked: boolean } }) => toggleSelectTable(record.table_name, e.target.checked)"
              />
            </template>
            <template v-else-if="column.dataIndex === 'table_comment'">
              <span class="t2">{{ record.table_comment || '—' }}</span>
            </template>
            <template v-else-if="column.key === 'dwd'">
              <template v-if="record.dwd">
                <a
                  class="mono"
                  :title="record.dwdTableName"
                  @click="
                    router.push({
                      path: `/jobs/${instSchema}`,
                      query: { tab: 'dwd', table: record.table_name, mode: record.dwd.table_mode },
                    })
                  "
                  >{{ record.dwdTableName }}</a
                >
                <div class="t2">
                  {{ record.dwd.business_db }} · {{ record.dwd.table_mode
                  }}<template v-if="!record.dwd.enabled"> · 停用</template>
                </div>
              </template>
              <span v-else class="t2">—</span>
            </template>
            <template v-else-if="column.key === 'status'"><a-tag color="success">已接入</a-tag></template>
            <template v-else-if="column.key === 'ops'">
              <a-space>
                <a
                  v-resource="'button.readiness.detail'"
                  @click="
                    router.push({
                      path: '/readiness',
                      query: { inst: inst, schema: sch, table: record.table_name },
                    })
                  "
                  >落地详情</a
                >
                <a v-resource="'button.task.tables.analysis'" @click="analyzeSourceTable(record.table_name)">去分析</a>
                <template v-if="enabled">
                  <a v-if="!isInitBlocked(record.table_name)" v-resource="'button.onboard.snapshot'" @click="confirmSnapshot(record.table_name)">触发初始化</a>
                  <a
                    v-if="!isInitBlocked(record.table_name) && !addRunning"
                    v-resource="'button.onboard.tables'"
                    style="color: #b91c1c"
                    @click="confirmRemove(record.table_name)"
                    >移出</a
                  >
                </template>
              </a-space>
            </template>
          </template>
          <template #emptyText>
            <span v-if="tablesTabLoading" class="st-muted">加载中…</span>
            <span v-else-if="!tableTabGroupsAll.length" class="st-muted">无已接入表</span>
            <span v-else class="st-muted">未找到匹配的表，请调整或清空搜索条件</span>
          </template>
        </a-table>
        <div class="table-pager">
          <a-pagination
            v-bind="
              tablePagination({
                current: tablePage,
                pageSize: tablePageSize,
                total: tableTabGroups.length,
                showTotal: (total: number) => `共 ${total} 张源表`,
                onChange: onTablePageChange,
                onShowSizeChange: onTablePageChange,
              })
            "
          />
        </div>
      </a-tab-pane>

      <a-tab-pane v-if="canSeeTab('queue')" key="queue" tab="接入队列">
        <a-table
          :data-source="onboardTasks"
          row-key="id"
          size="small"
          :pagination="tablePagination()"
          :columns="[
            { title: '入队', dataIndex: 'created_at', width: 180 },
            { title: '类型', key: 'kind', width: 100 },
            { title: '状态', key: 'status', width: 90 },
            { title: '表', key: 'tables' },
            { title: '操作人', dataIndex: 'operator_display_name', width: 100 },
            { title: '结束', dataIndex: 'finished_at', width: 180 },
            { title: '说明', key: 'note' },
            { title: '操作', key: 'ops', width: 80 },
          ]"
        >
          <template #bodyCell="{ column, record }">
            <template v-if="column.dataIndex === 'created_at'">{{ formatUtc(record.created_at) }}</template>
            <template v-else-if="column.dataIndex === 'finished_at'">{{ formatUtc(record.finished_at) }}</template>
            <template v-else-if="column.key === 'kind'">
              {{ kindLabel(record.kind) }}
              <a-tag v-if="record.virtual_task" style="margin-left: 4px">虚拟</a-tag>
            </template>
            <template v-else-if="column.key === 'status'">
              <a-tag :color="statusLabel(record.status)[1]">{{ statusLabel(record.status)[0] }}</a-tag>
            </template>
            <template v-else-if="column.key === 'tables'">
              <span class="mono">{{ (record.tables || []).join(', ') || '—' }}</span>
            </template>
            <template v-else-if="column.key === 'note'">
              <span class="t2">{{ taskNote(record as OnboardTask) }}</span>
            </template>
            <template v-else-if="column.key === 'ops'">
              <a v-if="record.status === 'pending'" v-resource="'button.onboard.cancel'" style="color: #b91c1c" @click="confirmCancelTask(record as OnboardTask)">取消</a>
            </template>
          </template>
          <template #emptyText>
            <span class="st-muted">暂无接入队列记录。</span>
          </template>
        </a-table>
      </a-tab-pane>

      <a-tab-pane v-if="canSeeTab('ready')" key="ready" tab="落地">
        <a-table :columns="readyCols" :data-source="readyItems" row-key="src_table" size="small" :pagination="tablePagination()">
          <template #bodyCell="{ column, record }">
            <template v-if="column.key === 'k'">
              <div class="t1">{{ record.src_instance }}.{{ record.src_schema }}.{{ record.src_table }}</div>
              <div class="t2">hr={{ record.biz_hour_key }}</div>
              <div v-if="isReadinessExempt(record as ReadinessItem)" class="t2">接入前无责任小时 · 免加载</div>
            </template>
            <template v-else-if="isReadinessExempt(record as ReadinessItem) && ['c0', 'c1', 'c2'].includes(String(column.key))">
              <span class="st-muted">不适用</span>
            </template>
            <template v-else-if="column.key === 'c0'">
              <span :class="record.connector_healthy ? 'st-ok' : 'st-warn'">{{
                record.connector_healthy ? '通过' : '未过'
              }}</span>
            </template>
            <template v-else-if="column.key === 'c1'">
              <span
                :class="
                  record.consumer_progressed && record.group_stable && record.watermark_passed ? 'st-ok' : 'st-warn'
                "
                >{{
                  record.consumer_progressed && record.group_stable && record.watermark_passed ? '通过' : '未过'
                }}</span
              >
            </template>
            <template v-else-if="column.key === 'c2'">
              <span :class="record.quiet_window_passed ? 'st-ok' : 'st-warn'">{{
                record.quiet_window_passed ? '通过' : '未过'
              }}</span>
            </template>
            <template v-else-if="column.key === 'land'">
              <DoneStatusTag :status="(record as ReadinessItem).done_status || ((record as ReadinessItem).landing_ready ? 'valid' : 'waiting')" />
            </template>
            <template v-else-if="column.key === 'part'">
              <span :class="landCls(partitionCell(record as ReadinessItem))">{{ partitionCell(record as ReadinessItem) }}</span>
            </template>
            <template v-else-if="column.key === 'ops'">
              <a
                @click="
                  router.push({
                    path: '/readiness',
                    query: { inst: record.src_instance, schema: record.src_schema, table: record.src_table },
                  })
                "
                >详情</a
              >
            </template>
          </template>
        </a-table>
        <p class="hint" style="margin-top: 8px">
          <a v-resource="'menu.runs'" @click="router.push({ path: '/runs', query: { inst, schema: sch } })">查看该库调度运行</a>
        </p>
      </a-tab-pane>

      <a-tab-pane v-if="canSeeTab('dwd')" key="dwd" tab="ODS（数仓）">
        <div class="filters" style="align-items: center; margin-bottom: 12px">
          <a-input-search
            :value="dwdSearchInput"
            allow-clear
            placeholder="搜索源表名或 ODS 表名"
            style="width: 320px; max-width: 100%"
            @update:value="onDwdSearchInput"
            @search="applyDwdSearch"
            @press-enter="(e: KeyboardEvent) => applyDwdSearch((e.target as HTMLInputElement).value)"
          />
          <span class="hint" style="margin-left: 8px"
            >匹配 {{ filteredDwdRows.length }} / 共 {{ dwdRows.length }} 条配置</span
          >
        </div>
        <div style="margin-bottom: 10px; line-height: 32px">
          <a-button
            v-resource="'button.dwd.create'"
            type="primary"
            size="small"
            style="margin-right: 12px"
            @click="dwdCreateOpen = true"
            >新建 ODS（数仓）</a-button
          >
        </div>
        <a-table
          :data-source="dwdTabRows"
          :row-key="(r: DwdTable) => `${r.src_table}.${r.table_mode}`"
          size="small"
          :pagination="false"
          :columns="dwdCols"
        >
          <template #bodyCell="{ column, record }">
            <template v-if="column.key === 'pk'"><span class="mono">{{ record.pk_columns.join(',') }}</span></template>
            <template v-else-if="column.key === 'track'">
              <span class="t2">{{ record.track_columns.join(',') || '—' }}</span>
            </template>
            <template v-else-if="column.dataIndex === 'table_mode'">
              <span class="mono">{{ record.table_mode }}</span>
            </template>
            <template v-else-if="column.dataIndex === 'partition_live_number'">{{
              record.partition_live_number ?? '—'
            }}</template>
            <template v-else-if="column.key === 'on'">
              <a-tag v-if="record.enabled" color="success">启用</a-tag>
              <a-tag v-else>停用</a-tag>
            </template>
            <template v-else-if="column.key === 'evolved'">
              <span v-if="record.last_evolved_at">{{ formatUtc(record.last_evolved_at) }}</span>
              <span v-else class="t2">从未</span>
            </template>
            <template v-else-if="column.key === 'ts'">
              {{ formatUtc(record.updated_at) }}
              <div class="t2">{{ record.updated_by_display_name || record.updated_by || '—' }}</div>
            </template>
            <template v-else-if="column.key === 'dag'">
              <span class="mono">{{ dwdWarehouseTable(record.src_schema, record.src_table, record.src_instance, record.table_mode) }}</span>
            </template>
            <template v-else-if="column.key === 'ops'">
              <a-space>
                <a v-resource="'button.task.dwd.analysis'" @click="analyzeDwd(record as DwdTable)">去分析</a>
                <a
                  v-resource="'button.dwd.update'"
                  @click="openDwdEdit(record as DwdTable)"
                  >编辑</a
                >
                <a v-resource="'button.dwd.delete'" style="color: #b91c1c" @click="confirmDelDwd(record as DwdTable)">删除</a>
              </a-space>
            </template>
          </template>
          <template #emptyText>
            <template v-if="!dwdRows.length">
              <span class="st-muted">无 ODS（数仓）配置。</span>
              <a v-resource="'button.dwd.create'" @click="dwdCreateOpen = true">新建 ODS（数仓）</a>
            </template>
            <span v-else class="st-muted">未找到匹配的表，请调整或清空搜索条件</span>
          </template>
        </a-table>
        <div class="table-pager">
          <a-pagination
            v-bind="
              tablePagination({
                current: dwdPage,
                pageSize: dwdPageSize,
                total: filteredDwdRows.length,
                showTotal: (total: number) => `共 ${total} 条配置`,
                onChange: onDwdPageChange,
                onShowSizeChange: onDwdPageChange,
              })
            "
          />
        </div>
      </a-tab-pane>

      <a-tab-pane v-if="canSeeTab('schedule')" key="schedule" tab="调度">
        <p class="hint">频率创建后不可改。运行时间与各类型失败重跑可修改。查看运行与补数请打开 Airflow。</p>
        <p>入湖 {{ jobMeta?.create_lake === false ? '否' : '是' }} · S3 源 {{ jobMeta?.s3_source || '—' }} · 频率 hourly · partition_key 只读</p>
        <div class="f" style="margin-bottom: 8px"><span>运行时间</span><a-input v-model:value="scheduleRunAt" style="width: 120px" /></div>
        <a-table
          :data-source="Object.entries(scheduleRetries).map(([kind, cfg]) => ({ kind, ...cfg }))"
          row-key="kind"
          size="small"
          :pagination="false"
          :columns="[{ title: 'DAG类型', dataIndex: 'kind' }, { title: 'retries', key: 'r' }, { title: 'retry_delay_sec', key: 'd' }]"
        >
          <template #bodyCell="{ column, record }">
            <template v-if="column.key === 'r'"><a-input-number v-model:value="retryOf(record.kind).retries" :min="0" /></template>
            <template v-else-if="column.key === 'd'"><a-input-number v-model:value="retryOf(record.kind).retry_delay_sec" :min="0" /></template>
          </template>
        </a-table>
        <a-button type="primary" style="margin: 8px 0" @click="saveSchedule">保存调度</a-button>
        <a-table
          :data-source="scheduleDags"
          row-key="dag_id"
          size="small"
          :pagination="tablePagination()"
          :columns="[{ title: 'DAG', key: 'name' }, { title: '类型', dataIndex: 'run_kind' }, { title: '状态', key: 'st' }, { title: '操作', key: 'ops' }]"
        >
          <template #bodyCell="{ column, record }">
            <template v-if="column.key === 'name'">
              <div class="t1">{{ record.dag_id }}</div>
              <div class="t2">{{ record.subtitle || record.ods_table || inst }}</div>
            </template>
            <template v-else-if="column.key === 'st'">{{ record.paused ? '已暂停' : '运行' }}</template>
            <template v-else-if="column.key === 'ops'">
              <a v-if="record.ops_url" :href="record.ops_url" target="_blank" rel="noreferrer">打开 Airflow</a>
              <span v-else>—</span>
            </template>
          </template>
          <template #emptyText>无已登记 DAG</template>
        </a-table>
      </a-tab-pane>

      <a-tab-pane v-if="canSeeTab('schema')" key="schema" tab="Schema">
        <a-space>
          <a-button v-resource="'button.schema.mysql.query'" @click="router.push({ path: '/schema/mysql', query: { instance: inst, schema: sch } })"
            >源表清单</a-button
          >
          <a-button v-resource="'button.schema.history.query'" @click="router.push({ path: '/schema/history', query: { instance: inst, schema: sch } })"
            >变更历史</a-button
          >
        </a-space>
      </a-tab-pane>

      <a-tab-pane v-if="canSeeTab('classify')" key="classify" tab="分级分类">
        <a-table
          :data-source="classifyRows"
          row-key="task_id"
          size="small"
          :pagination="tablePagination()"
          :columns="[{ title: '对象', dataIndex: 'table_name' }, { title: '表分级', dataIndex: 'table_level' }, { title: '字段进度', key: 'pg' }, { title: '操作', key: 'ops' }]"
        >
          <template #bodyCell="{ column, record }">
            <template v-if="column.key === 'pg'">{{ record.labeled_columns ?? 0 }} / {{ record.total_columns ?? 0 }}</template>
            <template v-else-if="column.key === 'ops'">
              <a @click="router.push(`/classify/${encodeURIComponent(record.task_id)}`)">去标注</a>
            </template>
          </template>
        </a-table>
        <a-button v-if="!classifyRows.length" type="primary" @click="router.push('/classify')">去标注</a-button>
      </a-tab-pane>

      <a-tab-pane v-if="canSeeTab('log')" key="log" tab="日志">
        <a-table
          class="audit-log-table"
          :data-source="auditRows"
          row-key="id"
          size="small"
          table-layout="fixed"
          :pagination="tablePagination()"
          :columns="[
            { title: '时间', dataIndex: 'created_at', width: 150 },
            { title: '操作人', dataIndex: 'operator_display_name', width: 88, ellipsis: true },
            { title: 'action', dataIndex: 'action', width: 180, ellipsis: true },
            { title: 'target', dataIndex: 'target', width: 320, ellipsis: true },
            { title: 'detail', key: 'detail' },
          ]"
        >
          <template #bodyCell="{ column, record }">
            <template v-if="column.dataIndex === 'created_at'">
              <span class="audit-nowrap">{{ formatUtc(record.created_at) }}</span>
            </template>
            <template v-else-if="column.dataIndex === 'target'">
              <span class="mono audit-nowrap" :title="record.target">{{ record.target }}</span>
            </template>
            <template v-else-if="column.key === 'detail'">
              <span
                class="t2 audit-detail"
                :title="typeof record.detail === 'string' ? record.detail : JSON.stringify(record.detail)"
              >{{ typeof record.detail === 'string' ? record.detail : JSON.stringify(record.detail) }}</span>
            </template>
          </template>
        </a-table>
      </a-tab-pane>
    </a-tabs>

    <AppOverlay v-model:open="dwdCreateOpen" :title="`新建 ODS（数仓） · ${instSchema}`">
      <p class="hint">一次可创建多表。已配置模式不可再选。加载走 Airflow。</p>
      <a-table
        :data-source="dwdCreateCandidates"
        row-key="table_name"
        size="small"
        :pagination="tablePagination()"
        :columns="[{ title: '', key: 'chk', width: 40 }, { title: '表', dataIndex: 'table_name' }, { title: '表描述', dataIndex: 'table_comment' }]"
      >
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'chk'">
            <a-checkbox
              :checked="dwdCreateChecked.includes(record.table_name)"
              @change="(e: { target: { checked: boolean } }) => {
                if (e.target.checked) {
                  if (!dwdCreateChecked.includes(record.table_name)) dwdCreateChecked.push(record.table_name)
                  const cfg = bindOdsCfg(record.table_name, true)
                  if (!cfg.mode) cfg.mode = firstFreeMode(record.table_name)
                } else {
                  dwdCreateChecked = dwdCreateChecked.filter((n) => n !== record.table_name)
                }
              }"
            />
          </template>
        </template>
      </a-table>
      <a-table
        :data-source="dwdCreateChecked.map((name) => ({ name }))"
        row-key="name"
        size="small"
        :pagination="false"
        :columns="[{ title: '表', dataIndex: 'name' }, { title: '模式', key: 'mode' }, { title: 'business_db', key: 'db' }, { title: 'pk_columns', key: 'pk' }, { title: 'track_columns', key: 'tr' }, { title: 'partition_live_number', key: 'live' }]"
      >
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'mode'">
            <a-select :value="bindOdsCfg(record.name, true).mode" style="width: 88px" :options="[...DWD_MODE_OPTIONS]" @change="(m) => onOdsModeChange(record.name, String(m ?? ''))" />
          </template>
          <template v-else-if="column.key === 'db'">
            <a-select v-model:value="bindOdsCfg(record.name, true).business_db" style="width: 136px" :options="warehouseDbOptions" />
          </template>
          <template v-else-if="column.key === 'pk'"><a-input v-model:value="bindOdsCfg(record.name, true).pk" /></template>
          <template v-else-if="column.key === 'tr'"><a-input v-model:value="bindOdsCfg(record.name, true).track" :disabled="!needsTrackColumns(bindOdsCfg(record.name, true).mode)" /></template>
          <template v-else-if="column.key === 'live'"><a-input-number v-model:value="bindOdsCfg(record.name, true).live" :disabled="!needsPartitionLive(bindOdsCfg(record.name, true).mode)" /></template>
        </template>
      </a-table>
      <template #footer>
        <a-space style="justify-content: flex-end; width: 100%">
          <a-button @click="dwdCreateOpen = false">取消</a-button>
          <a-button type="primary" :loading="dwdCreating" @click="submitDwdCreate">创建</a-button>
        </a-space>
      </template>
    </AppOverlay>
    <ResizableDrawer v-model:open="dwdEditOpen" title="编辑 ODS（数仓）" :width="480">
      <template v-if="dwdEditRow">
        <div class="f" style="margin-bottom: 12px"><span>源表</span><a-input :value="dwdEditRow.src_table" disabled /></div>
        <div class="f" style="margin-bottom: 12px"><span>模式</span><a-input :value="dwdEditRow.table_mode" disabled /></div>
        <div class="f" style="margin-bottom: 12px"><span>business_db</span><a-select v-model:value="dwdEditDb" :options="warehouseDbOptions" style="width: 100%" /></div>
        <div class="f" style="margin-bottom: 12px"><span>pk_columns</span><a-input v-model:value="dwdEditPk" /></div>
        <div class="f" style="margin-bottom: 12px"><span>track_columns</span><a-input v-model:value="dwdEditTrack" /></div>
        <div class="f" style="margin-bottom: 12px"><span>partition_live_number</span><a-input-number v-model:value="dwdEditLive" :min="1" /></div>
        <div class="f" style="margin-bottom: 12px"><span>启用</span><a-switch v-model:checked="dwdEditEnabled" /></div>
        <a-button type="primary" @click="submitDwdEdit">保存</a-button>
      </template>
    </ResizableDrawer>

    <AppOverlay v-model:open="manageOpen" :title="`管理接入表 · ${instSchema}`">
      <a-input v-model:value="manageTableQ" placeholder="表名或描述" style="width: 220px; margin-bottom: 8px" allow-clear />
      <a-table
        :data-source="filteredMysql"
        row-key="table_name"
        size="small"
        :pagination="tablePagination()"
        :scroll="{ y: 280 }"
        :columns="[
          { title: '', key: 'chk', width: 40 },
          { title: '表名', dataIndex: 'table_name', width: 220 },
          { title: '表描述', dataIndex: 'table_comment' },
        ]"
      >
        <template #bodyCell="{ column, record }">
          <template v-if="column.key === 'chk'">
            <a-checkbox
              :checked="manageChecked.includes(record.table_name)"
              :disabled="!!record.onboarded || queuedSet.has(record.table_name)"
              @change="(e: { target: { checked: boolean } }) => toggleManageTable(record.table_name, e.target.checked)"
            />
          </template>
          <template v-else-if="column.dataIndex === 'table_name'">
            <span class="mono">{{ record.table_name }}</span>
            <a-tag v-if="record.onboarded" color="success" style="margin-left: 4px">已接入</a-tag>
            <a-tag v-else-if="queuedSet.has(record.table_name)" color="processing" style="margin-left: 4px">排队中</a-tag>
          </template>
          <template v-else>
            <span class="t2">{{ record.table_comment || '—' }}</span>
          </template>
        </template>
      </a-table>
      <div class="f" style="margin-top: 12px">
        <span>手工表名（可选）</span>
        <a-textarea v-model:value="manageHand" placeholder="逗号或换行分隔" :rows="3" />
        <div style="margin-top: 8px">
          <a-button @click="applyHandManage">应用</a-button>
        </div>
      </div>
      <a-card size="small" style="margin-top: 12px">
        <template #title>
          已选配置
          <a-tag style="margin-left: 8px">待添加 {{ pendingAdd.length }} 张</a-tag>
        </template>
        <a-table
          :data-source="pendingAddRows"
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
              <span class="t2">{{ mysqlCommentOf(record.name) }}</span>
            </template>
            <template v-else-if="column.key === 'odsMode'">
              <a-select
                :value="bindOdsCfg(record.name, false).mode"
                style="width: 88px"
                :options="[...ODS_ONBOARD_MODE_OPTIONS]"
                :disabled="!isOdsEditable(record.name, false)"
                @change="(m) => onOdsModeChange(record.name, String(m ?? ''))"
              />
            </template>
            <template v-else-if="column.key === 'odsDb'">
              <a-select
                v-model:value="bindOdsCfg(record.name, false).business_db"
                style="width: 136px"
                show-search
                :filter-option="filterSelectOption"
                :options="warehouseDbOptions"
                :disabled="!isOdsEditable(record.name, false) || !bindOdsCfg(record.name, false).mode"
              />
            </template>
            <template v-else-if="column.key === 'odsLive'">
              <a-input-number
                v-model:value="bindOdsCfg(record.name, false).live"
                :min="1"
                style="width: 140px"
                placeholder="hi/hf=720 di/df=90"
                :disabled="!isOdsEditable(record.name, false) || !needsPartitionLive(bindOdsCfg(record.name, false).mode)"
              />
            </template>
            <template v-else-if="column.key === 'odsPk'">
              <a-input
                v-model:value="bindOdsCfg(record.name, false).pk"
                placeholder="源表主键"
                style="width: 120px"
                :disabled="!isOdsEditable(record.name, false) || !bindOdsCfg(record.name, false).mode"
              />
            </template>
            <template v-else-if="column.key === 'odsTr'">
              <a-input
                v-model:value="bindOdsCfg(record.name, false).track"
                placeholder="chain 可选"
                style="width: 130px"
                :disabled="!isOdsEditable(record.name, false) || !needsTrackColumns(bindOdsCfg(record.name, false).mode)"
              />
            </template>
            <template v-else-if="column.key === 'ops'">
              <a @click="toggleManageTable(record.name, false)">移除</a>
            </template>
          </template>
          <template #emptyText><span class="st-muted">请勾选待接入表</span></template>
        </a-table>
        <p class="hint" style="margin-top: 8px">
          新表模式默认 di。接入变更与 ODS 计划随同一请求提交；需要审批时只生成一张完整审批单，审批通过后由后端一次执行。pk_columns 默认源表主键；数仓尚无 schema 快照时回源库。track_columns 仅 chain 可填。
        </p>
      </a-card>
      <template #footer>
        <a-space style="justify-content: flex-end; width: 100%">
          <a-button @click="manageOpen = false">取消</a-button>
          <a-button v-resource="'button.onboard.tables'" type="primary" :loading="manageSaving" @click="submitManage">加入队列</a-button>
        </a-space>
      </template>
    </AppOverlay>
  </div>
</template>

<style scoped>
.table-pager {
  display: flex;
  justify-content: flex-end;
  margin: 16px 0;
}

.audit-nowrap {
  display: block;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.audit-detail {
  display: -webkit-box;
  overflow: hidden;
  overflow-wrap: anywhere;
  -webkit-box-orient: vertical;
  -webkit-line-clamp: 2;
}

:deep(.audit-log-table th),
:deep(.audit-log-table td) {
  overflow: hidden;
}
</style>

