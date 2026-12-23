<script setup lang="ts">
import { computed, reactive, ref, watch } from 'vue'
import { useRouter } from 'vue-router'
import { message } from 'ant-design-vue'
import AppOverlay from '@/components/AppOverlay.vue'
import ColumnMappingTable from '@/components/ColumnMappingTable.vue'
import PathPreview from '@/components/PathPreview.vue'
import {
  createJob,
  describeJdbcSource,
  enableJob,
  getJdbcSourceTables,
  getJdbcSources,
  getMysqlDatabases,
  getS3Sources,
  getWarehouseCatalog,
  getWarehouseSchemaList,
  parseParquetSchema,
  parseS3Path,
  validateJdbcSource,
} from '@/api/index'
import type {
  IngestType,
  JobExtractColumn,
  JobRegisteredColumn,
  LoadMode,
  MysqlLatestItem,
  S3Source,
  ScheduleFrequency,
  SourceConnectorMode,
} from '@/api/types'
import { useAppStore } from '@/stores/app'
import { useOptionsCacheStore } from '@/stores/optionsCache'
import { handleApiError } from '@/utils/error'
import { tablePagination } from '@/utils/pagination'
import { filterSelectOption } from '@/utils/select'
import {
  applyOdsMode,
  DWD_MODE_HINTS,
  needsPartitionLive,
  needsTrackColumns,
  newOdsRowCfg,
  ODS_ONBOARD_MODE_OPTIONS,
  parseIdentList,
  pkColumnsOf,
  type OdsRowCfg,
} from '@/utils/odsOnboard'
import {
  apiOdsTable,
  cdcBinlogTable,
  defaultPartitionLive,
  detectFrequencyFromPath,
  injectWindowSql,
  jdbcOdsTable,
  jdbcPathPreview,
  jobRunKinds,
  OUT_NAME_RE,
  partitionKeyFmt,
  stripPartitionFromPath,
  windowBounds,
} from '@/utils/jobs'

const props = defineProps<{
  open: boolean
  enableJobId?: string
  enableInst?: string
  enableSchema?: string
}>()
const emit = defineEmits<{
  'update:open': [boolean]
  created: [jobId: string]
}>()

const router = useRouter()
const app = useAppStore()
const cache = useOptionsCacheStore()

const ingestType = ref<IngestType>('cdc')
const creating = ref(false)
const classifyDeferred = ref(false)
const createLake = ref(true)
const s3Sources = ref<S3Source[]>([])
const jdbcSources = ref<{ name: string; instance: string; user: string; host?: string }[]>([])
const catalog = ref('')
const binlogSchema = ref('')
const warehouseSchemas = ref<string[]>([])

const cdc = reactive({
  inst: '',
  schema: '',
  sourceMode: 'schema' as SourceConnectorMode,
  s3: '',
  hand: '',
  runAt: '05',
})
const selectedTables = ref<string[]>([])
const sourceTables = ref<MysqlLatestItem[]>([])
const tableQ = ref('')
const sourceLoading = ref(false)
const sourceError = ref('')
const odsCfg = reactive<Record<string, OdsRowCfg>>({})
const dbOptions = ref<{ value: string; label: string }[]>([])

const s3Form = reactive({
  source: '',
  path: '',
  parsed: false,
  sourceType: '',
  loadMode: '' as string,
  frequency: 'daily' as ScheduleFrequency,
  runAt: '01:00',
  schemaName: '',
  table: '',
  pk: '',
  live: 90,
  dims: {} as Record<string, string>,
})
const s3Schema = ref<JobRegisteredColumn[]>([])

const jdbcStep = ref(1)
const jdbc = reactive({
  mode: 'form' as 'form' | 'sql',
  source: '',
  schema: '',
  table: '',
  where: '',
  sql: '',
  loadMode: 'incr' as LoadMode,
  incrCol: '',
  validated: false,
  parsed: false,
  s3: '',
  frequency: 'hourly' as ScheduleFrequency,
  runAt: '05',
  schemaName: '',
  pk: '',
  live: 720,
})
const jdbcCols = ref<JobExtractColumn[]>([])
const jdbcTables = ref<string[]>([])

const apiForm = reactive({
  source: '',
  path: '',
  parsed: false,
  sourceType: '',
  collectMethod: '',
  sourceName: '',
  module: '',
  table: '',
  loadMode: '' as string,
  frequency: 'daily' as ScheduleFrequency,
  runAt: '01:00',
  schemaName: '',
  pk: '',
  live: 90,
})
const apiSchema = ref<JobRegisteredColumn[]>([])

const enableMode = computed(() => !!props.enableJobId || (!!props.enableInst && !!props.enableSchema))
const localS3 = computed(() => s3Sources.value.filter((s) => s.scope !== 'cross_region'))
const crossS3 = computed(() => s3Sources.value.filter((s) => s.scope === 'cross_region'))
const s3Options = computed(() =>
  (createLake.value ? localS3.value : crossS3.value).map((s) => ({
    value: s.name,
    label: `${s.name} · ${s.region} · ${s.bucket}`,
  })),
)
const defaultLanding = computed(
  () => localS3.value.find((s) => s.is_default_landing)?.name || localS3.value[0]?.name || '',
)
const retries = reactive<Record<string, { retries: number; retry_delay_sec: number }>>({})

function resetRetries(type: IngestType) {
  for (const k of Object.keys(retries)) delete retries[k]
  for (const kind of jobRunKinds({ ingest_type: type, create_lake: createLake.value })) {
    retries[kind] = { retries: 2, retry_delay_sec: 60 }
  }
}

async function loadMeta() {
  try {
    const [s3, jdbcList, cat, schemas] = await Promise.allSettled([
      getS3Sources(),
      getJdbcSources(),
      getWarehouseCatalog(),
      getWarehouseSchemaList(),
    ])
    if (s3.status === 'fulfilled') s3Sources.value = s3.value
    if (jdbcList.status === 'fulfilled') jdbcSources.value = jdbcList.value
    if (cat.status === 'fulfilled') {
      catalog.value = cat.value.catalog || ''
      binlogSchema.value = cat.value.binlog_schema || cat.value.schema || ''
    }
    if (schemas.status === 'fulfilled') warehouseSchemas.value = schemas.value
  } catch (e) {
    handleApiError(e, '加载接入选项失败')
  }
  if (!app.instances.length) await app.loadInstances().catch(() => undefined)
}

watch(
  () => props.open,
  async (open) => {
    if (!open) return
    ingestType.value = 'cdc'
    createLake.value = true
    classifyDeferred.value = false
    jdbcStep.value = 1
    await loadMeta()
    resetRetries('cdc')
    cdc.inst = props.enableInst || app.instances[0]?.name || ''
    cdc.schema = props.enableSchema || ''
    cdc.s3 = defaultLanding.value
    s3Form.source = defaultLanding.value
    jdbc.s3 = defaultLanding.value
    apiForm.source = defaultLanding.value
    s3Form.schemaName = warehouseSchemas.value[0] || ''
    jdbc.schemaName = warehouseSchemas.value[0] || ''
    apiForm.schemaName = warehouseSchemas.value[0] || ''
    if (cdc.inst) await loadCdcDbs()
  },
)

watch(ingestType, (t) => {
  resetRetries(t)
})
watch(createLake, () => {
  resetRetries(ingestType.value)
  const next = defaultLanding.value
  if (ingestType.value === 'cdc') cdc.s3 = next
  if (ingestType.value === 's3') s3Form.source = next
  if (ingestType.value === 'jdbc') jdbc.s3 = next
  if (ingestType.value === 'api') apiForm.source = next
})

async function loadCdcDbs() {
  cdc.schema = enableMode.value ? cdc.schema : ''
  selectedTables.value = []
  sourceTables.value = []
  if (!cdc.inst) return
  try {
    const res = await getMysqlDatabases(cdc.inst)
    dbOptions.value = (res.items ?? [])
      .filter((d) => enableMode.value || !d.onboarded)
      .map((d) => ({ value: d.schema_name, label: d.schema_name }))
    if (!enableMode.value && !dbOptions.value.length) message.warning('该实例下库均已接入')
  } catch {
    dbOptions.value = []
  }
}

async function loadCdcTables() {
  selectedTables.value = []
  sourceError.value = ''
  if (!cdc.inst || !cdc.schema) {
    sourceTables.value = []
    return
  }
  sourceLoading.value = true
  try {
    const pack = await cache.loadTables(cdc.inst, cdc.schema, { source: true })
    sourceTables.value = pack.items.filter((t) => !t.onboarded)
  } catch (e) {
    sourceTables.value = []
    sourceError.value = e instanceof Error ? e.message : '源库表清单不可用'
  } finally {
    sourceLoading.value = false
  }
}

function sourceCommentOf(name: string) {
  return sourceTables.value.find((t) => t.table_name === name)?.table_comment || '—'
}

function bindCreateOds(name: string): OdsRowCfg {
  if (!odsCfg[name]) {
    odsCfg[name] = newOdsRowCfg(warehouseSchemas.value[0] || '', 'di', pkColumnsOf(name, sourceTables.value).join(','))
  }
  return odsCfg[name]
}

function applyHandCreate() {
  if (!cdc.schema) {
    message.warning('请先选择库名')
    return
  }
  const hand = [...new Set(cdc.hand.split(/[,\s]+/).filter(Boolean))]
  if (!hand.length) {
    message.warning('请先填写手工表名')
    return
  }
  const bad = hand.filter((t) => !/^[A-Za-z0-9_]+$/.test(t))
  if (bad.length) {
    message.error(`非法表名：${bad.join(', ')}`)
    return
  }
  const candidates = sourceTables.value
  const added: string[] = []
  const missing: string[] = []
  if (!candidates.length) {
    for (const n of hand) {
      if (!selectedTables.value.includes(n)) {
        selectedTables.value.push(n)
        bindCreateOds(n)
        added.push(n)
      }
    }
  } else {
    const names = new Set(candidates.map((t) => t.table_name))
    for (const n of hand) {
      if (names.has(n)) {
        if (!selectedTables.value.includes(n)) {
          selectedTables.value.push(n)
          bindCreateOds(n)
          added.push(n)
        }
      } else {
        missing.push(n)
      }
    }
  }
  cdc.hand = ''
  if (missing.length) message.warning(`已加入 ${added.length} 张；应用失败：${missing.map((m) => `${m} 表不存在`).join('、')}`)
  else message.success(`已加入 ${added.length} 张`)
}

watch(() => cdc.schema, () => {
  if (props.open && ingestType.value === 'cdc') void loadCdcTables()
})
watch(
  () => [jdbc.source, jdbc.schema, jdbc.table, jdbc.mode] as const,
  () => {
    if (props.open && ingestType.value === 'jdbc' && jdbc.mode === 'form' && jdbc.source && jdbc.schema && jdbc.table) {
      void describeJdbcForm()
    }
  },
)

const filteredSource = computed(() => {
  const q = tableQ.value.trim().toLowerCase()
  return sourceTables.value.filter((t) => !q || t.table_name.toLowerCase().includes(q) || (t.table_comment || '').toLowerCase().includes(q))
})

function toggleTable(name: string, checked: boolean) {
  if (checked) {
    if (!selectedTables.value.includes(name)) selectedTables.value.push(name)
    if (!odsCfg[name]) odsCfg[name] = newOdsRowCfg(warehouseSchemas.value[0] || '', 'di', pkColumnsOf(name, sourceTables.value).join(','))
  } else {
    selectedTables.value = selectedTables.value.filter((n) => n !== name)
  }
}

async function parseS3() {
  if (!s3Form.source || !s3Form.path) {
    message.warning('请选择 S3 源并填写接入路径')
    return
  }
  try {
    const res = await parseS3Path(s3Form.source, s3Form.path)
    s3Form.parsed = true
    s3Form.sourceType = String(res.source_type || res.ingest_type || '')
    s3Form.loadMode = String(res.load_mode || '')
    s3Form.frequency = (res.suggested_frequency as ScheduleFrequency) || detectFrequencyFromPath(s3Form.path) || s3Form.frequency
    s3Form.live = defaultPartitionLive(s3Form.frequency)
    s3Form.dims = {
      instance: String(res.instance || ''),
      schema: String(res.schema || ''),
      topic: String(res.topic || ''),
      table: String(res.table || ''),
      collect_method: String(res.collect_method || ''),
      source_name: String(res.source_name || ''),
      module: String(res.module || ''),
      source_type: String(res.source_type || ''),
    }
    s3Form.table = odsNameForS3()
    try {
      const schema = await parseParquetSchema(s3Form.source, stripPartitionFromPath(s3Form.path))
      s3Schema.value = schema.columns ?? []
    } catch (e) {
      handleApiError(e, '解析 Schema 失败')
    }
  } catch (e) {
    s3Form.parsed = false
    handleApiError(e, '解析路径失败')
  }
}

function odsNameForS3(): string {
  const freq = s3Form.frequency
  if (s3Form.sourceType === 'cdc') {
    const topic = s3Form.dims.topic || ''
    const table = topic.split('.').pop() || s3Form.dims.table || ''
    return `ods_cdc_${s3Form.dims.schema}__${table}_${s3Form.dims.instance}_hi`
  }
  if (s3Form.sourceType === 'jdbc') {
    return jdbcOdsTable(s3Form.dims.schema || '', s3Form.dims.table || '', s3Form.dims.instance || '', s3Form.loadMode, freq)
  }
  return apiOdsTable(s3Form.sourceType, s3Form.dims.source_name || '', s3Form.dims.table || '', s3Form.dims.module || '', s3Form.loadMode, freq)
}

watch(() => s3Form.frequency, () => {
  if (s3Form.parsed) s3Form.table = odsNameForS3()
})

async function parseApiPath() {
  if (!apiForm.source || !apiForm.path) {
    message.warning('请选择 S3 源并填写接入路径')
    return
  }
  try {
    const res = await parseS3Path(apiForm.source, apiForm.path)
    apiForm.parsed = true
    apiForm.sourceType = String(res.source_type || '')
    apiForm.collectMethod = String(res.collect_method || '')
    apiForm.sourceName = String(res.source_name || '')
    apiForm.module = String(res.module || '')
    apiForm.table = String(res.table || '')
    apiForm.loadMode = String(res.load_mode || '')
    apiForm.frequency = (res.suggested_frequency as ScheduleFrequency) || detectFrequencyFromPath(apiForm.path) || apiForm.frequency
    apiForm.live = defaultPartitionLive(apiForm.frequency)
  } catch (e) {
    apiForm.parsed = false
    handleApiError(e, '解析路径失败')
  }
}

async function parseApiSchema() {
  try {
    const schema = await parseParquetSchema(apiForm.source, stripPartitionFromPath(apiForm.path))
    apiSchema.value = schema.columns ?? []
  } catch (e) {
    handleApiError(e, '解析 Schema 失败')
  }
}

const apiOdsName = computed(() =>
  apiForm.parsed
    ? apiOdsTable(apiForm.sourceType, apiForm.sourceName, apiForm.table, apiForm.module, apiForm.loadMode, apiForm.frequency)
    : '',
)

async function loadJdbcTables() {
  jdbc.table = ''
  jdbcTables.value = []
  if (!jdbc.source || !jdbc.schema) return
  try {
    jdbcTables.value = await getJdbcSourceTables(jdbc.source, jdbc.schema)
  } catch (e) {
    handleApiError(e, '加载 JDBC 表失败')
  }
}

function mapJdbcCols(cols: JobExtractColumn[] | undefined): JobExtractColumn[] {
  return (cols ?? []).map((c) => {
    const srcName = c.src_name || (c as { name?: string }).name || ''
    const srcType = c.src_type || (c as { type?: string }).type || ''
    return {
      ...c,
      src_name: srcName,
      src_type: srcType,
      selected: c.selected !== false,
      out_name: c.out_name || srcName,
      out_type: c.out_type || srcType,
    }
  })
}

async function describeJdbcForm() {
  try {
    const res = await describeJdbcSource(jdbc.source, { schema: jdbc.schema, table: jdbc.table, where: jdbc.where || undefined })
    jdbcCols.value = mapJdbcCols(res.columns)
    jdbc.pk = (res.primary_keys || []).join(',')
    const timeCol = jdbcCols.value.find((c) => /time|date/i.test(c.src_type))
    jdbc.incrCol = timeCol?.src_name || ''
    jdbc.parsed = true
  } catch (e) {
    handleApiError(e, '读取源表字段失败')
  }
}

const jdbcPreviewSql = computed(() => {
  if (jdbc.mode === 'sql') return jdbc.sql
  const cols = jdbcCols.value.filter((c) => c.selected !== false).map((c) => c.src_name).join(', ')
  let sql = `SELECT ${cols || '*'} FROM ${jdbc.schema}.${jdbc.table}`
  const wh: string[] = []
  if (jdbc.where.trim()) wh.push(`(${jdbc.where.trim()})`)
  if (jdbc.loadMode === 'incr' && jdbc.incrCol) {
    wh.push(`${jdbc.incrCol} >= '{{ window_start }}' AND ${jdbc.incrCol} < '{{ window_end }}'`)
  }
  if (wh.length) sql += ` WHERE ${wh.join(' AND ')}`
  return sql
})

const jdbcInjectedSql = computed(() => {
  const w = windowBounds(jdbc.frequency, app.timezone || 'UTC')
  return injectWindowSql(jdbcPreviewSql.value, w.start, w.end)
})

function assertJdbcIncrSql() {
  if (jdbc.loadMode !== 'incr') return true
  if (!jdbc.incrCol.trim()) {
    message.error('incr 须填写增量字段')
    return false
  }
  if (!jdbc.sql.includes(jdbc.incrCol) || !jdbc.sql.includes('{{ window_start }}') || !jdbc.sql.includes('{{ window_end }}')) {
    message.error('incr 的 SQL 须包含增量字段与窗口宏')
    return false
  }
  return true
}

async function validateJdbc() {
  try {
    if (jdbc.mode === 'form') {
      if (jdbc.where.trim()) await validateJdbcSource(jdbc.source, { schema: jdbc.schema, table: jdbc.table, where: jdbc.where })
      await describeJdbcForm()
    } else {
      if (!assertJdbcIncrSql()) return
      await validateJdbcSource(jdbc.source, { sql: jdbc.sql })
    }
    jdbc.validated = true
    message.success('语法校验通过')
  } catch (e) {
    jdbc.validated = false
    handleApiError(e, '语法校验失败')
  }
}

async function parseJdbcSqlSchema() {
  try {
    if (!jdbc.validated) {
      message.error('请先完成语法校验')
      return
    }
    if (!assertJdbcIncrSql()) return
    const w = windowBounds('hourly', app.timezone || 'UTC')
    const res = await describeJdbcSource(jdbc.source, { sql: injectWindowSql(jdbc.sql, w.start, w.end) })
    jdbcCols.value = mapJdbcCols(res.columns)
    jdbc.parsed = true
    message.success('已解析输出 Schema')
  } catch (e) {
    jdbc.parsed = false
    handleApiError(e, '解析输出 Schema 失败')
  }
}

function nextJdbc() {
  if (jdbcStep.value === 1) {
    if (jdbc.mode === 'form') {
      if (!jdbc.parsed) {
        message.error('请先选择 schema 与 table 并读取采集字段')
        return
      }
      if (jdbc.where.trim() && !jdbc.validated) {
        message.error('请先完成 WHERE 语法校验')
        return
      }
    } else if (!jdbc.validated || !jdbc.parsed) {
      message.error('请先完成语法校验并解析输出 Schema')
      return
    }
    if (jdbc.loadMode === 'incr' && !jdbc.incrCol.trim()) {
      message.error('incr 须选择或填写增量字段')
      return
    }
    jdbcStep.value = 2
    return
  }
  if (jdbcStep.value === 2) {
    const selected = jdbcCols.value.filter((c) => c.selected !== false)
    if (!selected.length) {
      message.error('至少保留 1 列')
      return
    }
    const names = selected.map((c) => c.out_name)
    if (names.some((n) => !OUT_NAME_RE.test(n))) {
      message.error('输出字段名须匹配 ^[a-z][a-z0-9_]*$')
      return
    }
    if (new Set(names).size !== names.length) {
      message.error('输出字段名不可重复')
      return
    }
    jdbc.live = defaultPartitionLive(jdbc.frequency)
    jdbcStep.value = 3
  }
}

const jdbcOdsName = computed(() => {
  const src = jdbcSources.value.find((s) => s.name === jdbc.source)
  return jdbcOdsTable(jdbc.schema, jdbc.table || 'query', src?.instance || jdbc.source, jdbc.loadMode, jdbc.frequency)
})

async function submit() {
  creating.value = true
  try {
    let body: Record<string, unknown> = {
      ingest_type: ingestType.value,
      create_lake: createLake.value,
      classify_deferred: classifyDeferred.value,
      schedule: {
        frequency: ingestType.value === 'cdc' ? 'hourly' : ingestType.value === 'jdbc' ? jdbc.frequency : ingestType.value === 's3' ? s3Form.frequency : apiForm.frequency,
        run_at: ingestType.value === 'cdc' ? cdc.runAt : ingestType.value === 'jdbc' ? jdbc.runAt : ingestType.value === 's3' ? s3Form.runAt : apiForm.runAt,
        retries_by_kind: retries,
      },
    }
    if (ingestType.value === 'cdc') {
      if (!cdc.inst || !cdc.schema || !cdc.s3) {
        message.error('请完整填写 CDC 基础信息并选择 S3 源')
        return
      }
      const tables = [...new Set(selectedTables.value)]
      if (!tables.length) {
        message.error('至少选择 1 张表')
        return
      }
      body = {
        ...body,
        instance: cdc.inst,
        schema_name: cdc.schema,
        source_connector_mode: cdc.sourceMode,
        s3_source: cdc.s3,
        tables,
        dwd_tables: createLake.value
          ? tables
              .map((n) => {
                const cfg = odsCfg[n]
                if (!cfg?.mode) return null
                return {
                  src_table: n,
                  table_mode: cfg.mode,
                  business_db: cfg.business_db,
                  pk_columns: parseIdentList(cfg.pk),
                  track_columns: needsTrackColumns(cfg.mode) ? parseIdentList(cfg.track) : [],
                  partition_live_number: cfg.live,
                }
              })
              .filter((x): x is NonNullable<typeof x> => !!x)
          : undefined,
      }
      if (enableMode.value && props.enableJobId) {
        await enableJob(props.enableJobId, {
          tables,
          source_connector_mode: cdc.sourceMode,
          ods_targets: body.dwd_tables,
        })
        message.success('已提交启用')
        emit('update:open', false)
        emit('created', props.enableJobId)
        return
      }
    } else if (ingestType.value === 's3') {
      if (!s3Form.parsed) {
        message.error('请先解析接入路径')
        return
      }
      body = {
        ...body,
        s3_source: s3Form.source,
        landing: { path: stripPartitionFromPath(s3Form.path), load_mode: s3Form.loadMode || undefined },
        registered_schema: s3Schema.value,
        ods_target: createLake.value
          ? { catalog: catalog.value, schema: s3Form.schemaName, table: s3Form.table, pk_columns: s3Form.pk, partition_live_number: s3Form.live }
          : undefined,
      }
    } else if (ingestType.value === 'jdbc') {
      body = {
        ...body,
        source_ref: jdbc.source,
        s3_source: jdbc.s3,
        extract: {
          mode: jdbc.mode,
          schema: jdbc.schema,
          source_table: jdbc.table,
          columns: jdbcCols.value,
          where: jdbc.where,
          sql: jdbcPreviewSql.value,
          load_mode: jdbc.loadMode,
          incremental_column: jdbc.loadMode === 'incr' ? jdbc.incrCol : undefined,
        },
        registered_schema: jdbcCols.value
          .filter((c) => c.selected !== false)
          .map((c) => ({ name: c.out_name, type: c.out_type })),
        ods_target: createLake.value
          ? { catalog: catalog.value, schema: jdbc.schemaName, table: jdbcOdsName.value, pk_columns: jdbc.pk, partition_live_number: jdbc.live }
          : undefined,
      }
    } else {
      if (!apiForm.parsed) {
        message.error('请先解析接入路径')
        return
      }
      if (!apiSchema.value.filter((c) => c.name.trim()).length) {
        message.error('API 必须登记至少 1 列 Schema')
        return
      }
      body = {
        ...body,
        s3_source: apiForm.source,
        source_type: apiForm.sourceType,
        producer: {
          source_type: apiForm.sourceType,
          collect_method: apiForm.collectMethod,
          source_name: apiForm.sourceName,
          module: apiForm.module,
          table: apiForm.table,
          load_mode: apiForm.loadMode,
        },
        landing: { path: stripPartitionFromPath(apiForm.path), load_mode: apiForm.loadMode },
        registered_schema: apiSchema.value.filter((c) => c.name.trim()),
        ods_target: createLake.value
          ? { catalog: catalog.value, schema: apiForm.schemaName, table: apiOdsName.value, pk_columns: apiForm.pk, partition_live_number: apiForm.live }
          : undefined,
      }
    }
    const job = await createJob(body)
    message.success(classifyDeferred.value ? '已提交，可稍后在标注任务列表处理' : '已提交，进入分级分类')
    emit('update:open', false)
    emit('created', job.job_id)
    if (!classifyDeferred.value && job.job_id) {
      router.push(`/classify/${encodeURIComponent(job.job_id)}`)
    }
  } catch (e) {
    handleApiError(e, '提交接入失败')
  } finally {
    creating.value = false
  }
}

function close() {
  emit('update:open', false)
}
</script>

<template>
  <AppOverlay :open="open" :title="enableMode ? '启用接入' : '新建接入'" @update:open="(v) => emit('update:open', v)">
    <div style="display: flex; flex-direction: column; gap: 16px">
      <a-radio-group v-if="!enableMode" v-model:value="ingestType" button-style="solid">
        <a-radio-button value="cdc">CDC</a-radio-button>
        <a-radio-button value="s3">S3</a-radio-button>
        <a-radio-button value="jdbc">JDBC</a-radio-button>
        <a-radio-button value="api">API</a-radio-button>
      </a-radio-group>

      <template v-if="ingestType === 'cdc'">
        <a-alert
          v-if="enableMode"
          type="warning"
          show-icon
          message="启用等价于重新接入"
          :description="`库 ${cdc.inst}.${cdc.schema} 已停用。请重新选表并确认 Source 模式：库级模式重建独立 Source，实例模式加入共享 Source；两者都会重建本库 Sink 并触发全量初始化。`"
        />
        <a-card title="基础信息" size="small">
          <div class="form-grid">
            <div class="f"><span>实例</span>
              <a-select v-model:value="cdc.inst" :disabled="enableMode" show-search :filter-option="filterSelectOption" :options="app.instances.map((i) => ({ value: i.name, label: i.name }))" @change="loadCdcDbs" />
            </div>
            <div class="f"><span>库名 schema_name</span>
              <a-select v-model:value="cdc.schema" :disabled="enableMode" show-search :options="dbOptions" :filter-option="filterSelectOption" />
            </div>
            <div class="f"><span>任务名</span><a-input :value="cdc.inst && cdc.schema ? `${cdc.inst}.${cdc.schema}` : ''" disabled /></div>
            <div class="f"><span>增量 Source 模式</span>
              <a-radio-group v-model:value="cdc.sourceMode" button-style="solid">
                <a-radio-button value="schema">库级独立</a-radio-button>
                <a-radio-button value="instance">实例共享</a-radio-button>
              </a-radio-group>
            </div>
            <div class="f"><span>S3 源</span><a-select v-model:value="cdc.s3" :options="s3Options" /></div>
            <div class="f"><span>不入湖</span><a-checkbox :checked="!createLake" @change="(e: { target: { checked: boolean } }) => (createLake = !e.target.checked)">不入湖</a-checkbox></div>
          </div>
          <a-alert
            type="info"
            show-icon
            style="margin-top: 8px"
            :message="cdc.sourceMode === 'instance' ? '实例共享 Source' : '库级独立 Source'"
            :description="cdc.sourceMode === 'instance'
              ? '与同实例中选择实例模式的库共用一个 binlog reader，降低重复 IO；共享吞吐与反压故障域，适合表量和流量可控的库。'
              : '本库独立消费 binlog，隔离吞吐与反压；适合表多、高流量或需要独立运维的库。'"
          />
          <p v-if="!s3Sources.length" class="st-warn">暂无 S3 源，请先到数据源页新建。</p>
        </a-card>
        <a-card size="small">
          <template #title>
            选表
            <a-tag style="margin-left: 8px">已选 {{ selectedTables.length }} 张</a-tag>
          </template>
          <a-input v-model:value="tableQ" placeholder="表名或描述" allow-clear style="width: 220px; margin-bottom: 8px" />
          <a-spin :spinning="sourceLoading">
            <a-alert v-if="sourceError" type="warning" :message="sourceError" show-icon style="margin-bottom: 8px" />
            <a-table :data-source="filteredSource" row-key="table_name" size="small" :pagination="tablePagination()" :scroll="{ y: 320 }" :columns="[{ title: '', key: 'chk', width: 40 }, { title: '表名', dataIndex: 'table_name' }, { title: '表描述', dataIndex: 'table_comment' }]">
              <template #bodyCell="{ column, record }">
                <a-checkbox v-if="column.key === 'chk'" :checked="selectedTables.includes(record.table_name)" @change="(e: { target: { checked: boolean } }) => toggleTable(record.table_name, e.target.checked)" />
              </template>
              <template #emptyText>
                <span v-if="cdc.schema" class="st-muted">{{
                  sourceError ? '源库表清单不可用，可改手工录入' : '该库无未接入表（或源库为空）。可手工录入。'
                }}</span>
              </template>
            </a-table>
          </a-spin>
          <div class="f" style="margin-top: 8px">
            <span>手工表名（可选）</span>
            <a-textarea v-model:value="cdc.hand" placeholder="逗号或换行分隔" :rows="3" />
            <div style="margin-top: 8px">
              <a-button @click="applyHandCreate">应用</a-button>
            </div>
          </div>
        </a-card>
        <a-card v-if="createLake" size="small">
          <template #title>
            已选配置
            <a-tag style="margin-left: 8px">{{ selectedTables.length }} 张</a-tag>
          </template>
          <p>catalog {{ catalog || '—' }} · ODS（binlog）schema {{ binlogSchema || '—' }}</p>
          <a-table
            :data-source="selectedTables.map((name) => ({ name }))"
            row-key="name"
            size="small"
            :pagination="tablePagination()"
            :scroll="{ x: 1180 }"
            :columns="[
              { title: '表', dataIndex: 'name', width: 140 },
              { title: '表描述', key: 'comment', width: 120 },
              { title: 'ODS（binlog）', key: 'binlog', width: 220 },
              { title: '模式', key: 'mode', width: 110 },
              { title: 'business_db', key: 'db', width: 150 },
              { title: 'partition_live_number', key: 'live', width: 160 },
              { title: 'pk_columns', key: 'pk', width: 140 },
              { title: 'track_columns', key: 'tr', width: 150 },
              { title: '', key: 'ops', width: 64 },
            ]"
          >
            <template #bodyCell="{ column, record }">
              <template v-if="column.dataIndex === 'name'"><span class="mono">{{ record.name }}</span></template>
              <template v-else-if="column.key === 'comment'"><span class="t2">{{ sourceCommentOf(record.name) }}</span></template>
              <template v-else-if="column.key === 'binlog'"><span class="mono">{{ cdcBinlogTable(cdc.schema, record.name, cdc.inst) }}</span></template>
              <template v-else-if="column.key === 'mode'">
                <a-select :value="bindCreateOds(record.name).mode" :options="[...ODS_ONBOARD_MODE_OPTIONS]" style="width: 88px" @change="(m) => applyOdsMode(bindCreateOds(record.name), (m || '') as never)" />
              </template>
              <template v-else-if="column.key === 'db'">
                <a-select v-model:value="bindCreateOds(record.name).business_db" :disabled="!bindCreateOds(record.name).mode" :options="warehouseSchemas.map((s) => ({ value: s, label: s }))" />
              </template>
              <template v-else-if="column.key === 'live'">
                <a-input-number v-model:value="bindCreateOds(record.name).live" :min="1" :disabled="!needsPartitionLive(bindCreateOds(record.name).mode)" />
              </template>
              <template v-else-if="column.key === 'pk'">
                <a-input v-model:value="bindCreateOds(record.name).pk" :disabled="!bindCreateOds(record.name).mode" />
              </template>
              <template v-else-if="column.key === 'tr'">
                <a-input v-model:value="bindCreateOds(record.name).track" :disabled="!needsTrackColumns(bindCreateOds(record.name).mode)" />
              </template>
              <template v-else-if="column.key === 'ops'">
                <a @click="toggleTable(record.name, false)">移除</a>
              </template>
            </template>
            <template #emptyText><span class="st-muted">请勾选至少 1 张表</span></template>
          </a-table>
          <p class="hint">{{ DWD_MODE_HINTS[3] }}</p>
        </a-card>
        <a-card title="调度与重跑" size="small">
          <div class="form-grid">
            <div class="f"><span>频率</span><a-input value="hourly" disabled /></div>
            <div class="f"><span>运行时间</span><a-input v-model:value="cdc.runAt" placeholder="每小时第 M 分钟" /></div>
          </div>
          <div v-for="(cfg, kind) in retries" :key="kind" class="form-grid" style="margin-top: 8px">
            <div class="f"><span>{{ kind }} 重跑次数</span><a-input-number v-model:value="cfg.retries" :min="0" :max="10" /></div>
            <div class="f"><span>间隔（秒）</span><a-input-number v-model:value="cfg.retry_delay_sec" :min="1" /></div>
          </div>
        </a-card>
      </template>

      <template v-else-if="ingestType === 's3'">
        <a-card title="数据源配置" size="small">
          <div class="form-grid">
            <div class="f"><span>S3 源</span><a-select v-model:value="s3Form.source" :options="s3Options" /></div>
            <div class="f span2"><span>接入路径</span><a-input v-model:value="s3Form.path" /></div>
            <div class="f"><span /><a-button @click="parseS3">解析路径</a-button></div>
          </div>
        </a-card>
        <a-card title="数据集配置" size="small">
          <p v-if="!s3Form.parsed" class="st-muted">请先解析接入路径</p>
          <div v-else class="form-grid">
            <div class="f"><span>源类型</span><a-input :value="s3Form.sourceType" disabled /></div>
            <div v-if="s3Form.sourceType === 'cdc'" class="f"><span>instance</span><a-input :value="s3Form.dims.instance" disabled /></div>
            <div v-if="s3Form.sourceType === 'cdc'" class="f"><span>schema</span><a-input :value="s3Form.dims.schema" disabled /></div>
            <div v-if="s3Form.sourceType === 'cdc'" class="f"><span>topic</span><a-input :value="s3Form.dims.topic" disabled /></div>
            <div v-if="s3Form.sourceType === 'jdbc'" class="f"><span>instance</span><a-input :value="s3Form.dims.instance" disabled /></div>
            <div v-if="s3Form.sourceType === 'jdbc'" class="f"><span>schema</span><a-input :value="s3Form.dims.schema" disabled /></div>
            <div v-if="s3Form.sourceType === 'jdbc'" class="f"><span>table</span><a-input :value="s3Form.dims.table" disabled /></div>
            <div v-if="s3Form.sourceType === 'api' || s3Form.sourceType === 'crawler'" class="f"><span>source_type</span><a-input :value="s3Form.dims.source_type || s3Form.sourceType" disabled /></div>
            <div v-if="s3Form.sourceType === 'api' || s3Form.sourceType === 'crawler'" class="f"><span>collect_method</span><a-input :value="s3Form.dims.collect_method" disabled /></div>
            <div v-if="s3Form.sourceType === 'api' || s3Form.sourceType === 'crawler'" class="f"><span>source_name</span><a-input :value="s3Form.dims.source_name" disabled /></div>
            <div v-if="s3Form.sourceType === 'api' || s3Form.sourceType === 'crawler'" class="f"><span>module</span><a-input :value="s3Form.dims.module" disabled /></div>
            <div v-if="s3Form.sourceType === 'api' || s3Form.sourceType === 'crawler'" class="f"><span>table</span><a-input :value="s3Form.dims.table" disabled /></div>
            <div v-if="s3Form.sourceType !== 'cdc'" class="f"><span>接入方式</span><a-input :value="s3Form.loadMode || '—'" disabled /></div>
            <div class="f"><span>时区</span><a-input :value="app.timezone" disabled /></div>
            <div class="f"><span>文件格式</span><a-input value="Parquet" disabled /></div>
          </div>
        </a-card>
        <a-card title="自动填充" size="small">
          <p v-if="!s3Form.parsed" class="st-muted">请先解析接入路径</p>
          <div v-else class="form-grid">
            <div class="f"><span>调度频率</span><a-input :value="s3Form.frequency" disabled /></div>
            <div class="f"><span>partition_key</span><a-input :value="partitionKeyFmt(s3Form.frequency)" disabled /></div>
            <div class="f"><span>ODS table</span><a-input :value="s3Form.table" disabled /></div>
          </div>
          <a-table v-if="s3Form.parsed" :data-source="s3Schema" row-key="name" size="small" :pagination="false" :columns="[{ title: '字段名', dataIndex: 'name' }, { title: '类型', dataIndex: 'type' }]" />
        </a-card>
        <a-card title="调度配置" size="small">
          <div class="form-grid">
            <div class="f"><span>任务名</span><a-input :value="s3Form.table" disabled /></div>
            <div class="f"><span>不入湖</span><a-checkbox :checked="!createLake" @change="(e: { target: { checked: boolean } }) => (createLake = !e.target.checked)">不入湖</a-checkbox></div>
            <div class="f"><span>调度频率</span>
              <a-select v-model:value="s3Form.frequency" :options="['hourly','daily','weekly','monthly'].map((v) => ({ value: v, label: v }))" />
            </div>
            <div class="f"><span>运行时间</span><a-input v-model:value="s3Form.runAt" /></div>
            <div class="f"><span>partition_key</span><a-input :value="partitionKeyFmt(s3Form.frequency)" disabled /></div>
          </div>
          <div v-for="(cfg, kind) in retries" :key="kind" class="form-grid" style="margin-top: 8px">
            <div class="f"><span>{{ kind }} 重跑次数</span><a-input-number v-model:value="cfg.retries" :min="0" :max="10" /></div>
            <div class="f"><span>间隔（秒）</span><a-input-number v-model:value="cfg.retry_delay_sec" :min="1" /></div>
          </div>
        </a-card>
        <a-card v-if="createLake" title="ODS 目标" size="small">
          <div class="form-grid">
            <div class="f"><span>catalog</span><a-input :value="catalog" disabled /></div>
            <div class="f"><span>schema</span><a-select v-model:value="s3Form.schemaName" :options="warehouseSchemas.map((s) => ({ value: s, label: s }))" /></div>
            <div class="f"><span>table</span><a-input :value="s3Form.table" disabled /></div>
            <div class="f"><span>pk_columns</span><a-input v-model:value="s3Form.pk" /></div>
            <div class="f"><span>partition_live_number</span><a-input-number v-model:value="s3Form.live" :min="1" /></div>
          </div>
        </a-card>
        <a-card title="完成约定" size="small">
          <p>done 文件名只读 done.json。责任分区窗口结束后等待 done；空分区须有 done 且 file_count=0。</p>
        </a-card>
      </template>

      <template v-else-if="ingestType === 'jdbc'">
        <a-steps :current="jdbcStep - 1" size="small" :items="[{ title: '采集' }, { title: '输出字段映射' }, { title: '完成配置' }]" />
        <a-card v-if="jdbcStep === 1" title="采集" size="small">
          <div class="form-grid">
            <div class="f"><span>接入模式</span>
              <a-radio-group v-model:value="jdbc.mode" button-style="solid" @change="jdbc.validated = false; jdbc.parsed = false">
                <a-radio-button value="form">表单</a-radio-button>
                <a-radio-button value="sql">SQL</a-radio-button>
              </a-radio-group>
            </div>
            <div class="f"><span>JDBC 源</span><a-select v-model:value="jdbc.source" :options="jdbcSources.map((s) => ({ value: s.name, label: `${s.name} · ${s.instance} · ${s.user}@${s.host || ''}` }))" /></div>
            <div class="f"><span>schema</span><a-input v-model:value="jdbc.schema" @change="loadJdbcTables" /></div>
            <div v-if="jdbc.mode === 'form'" class="f"><span>table</span><a-select v-model:value="jdbc.table" :options="jdbcTables.map((t) => ({ value: t, label: t }))" /></div>
            <div class="f"><span>接入方式</span>
              <a-select v-model:value="jdbc.loadMode" :options="[{ value: 'incr', label: 'incr' }, { value: 'full', label: 'full' }]" />
            </div>
            <div v-if="jdbc.loadMode === 'incr' && jdbc.mode === 'form'" class="f"><span>增量字段</span>
              <a-select v-model:value="jdbc.incrCol" :options="jdbcCols.filter((c) => /time|date/i.test(c.src_type)).map((c) => ({ value: c.src_name, label: c.src_name }))" />
            </div>
            <div v-if="jdbc.loadMode === 'incr' && jdbc.mode === 'sql'" class="f"><span>增量字段</span><a-input v-model:value="jdbc.incrCol" placeholder="SQL 须包含该字段与窗口宏" /></div>
            <div v-if="jdbc.mode === 'form'" class="f span2"><span>WHERE</span><a-input v-model:value="jdbc.where" placeholder="不含 WHERE 关键字" /></div>
            <div v-else class="f span2"><span>SQL</span><a-textarea v-model:value="jdbc.sql" :rows="4" /></div>
            <div class="f span2"><span>抽取 SQL</span><PathPreview :path="jdbcPreviewSql" /></div>
          </div>
          <a-space style="margin-top: 8px">
            <a-button @click="validateJdbc">语法校验</a-button>
            <a-button v-if="jdbc.mode === 'sql'" @click="parseJdbcSqlSchema">解析输出 Schema</a-button>
          </a-space>
          <a-table
            v-if="jdbc.mode === 'form' && jdbcCols.length"
            style="margin-top: 8px"
            :data-source="jdbcCols"
            row-key="src_name"
            size="small"
            :pagination="false"
            :columns="[{ title: '', key: 'chk', width: 40 }, { title: '采集字段', dataIndex: 'src_name' }, { title: '类型', dataIndex: 'src_type' }]"
          >
            <template #bodyCell="{ column, record }">
              <a-checkbox v-if="column.key === 'chk'" :checked="record.selected !== false" @change="(e: { target: { checked: boolean } }) => (record.selected = e.target.checked)" />
            </template>
          </a-table>
        </a-card>
        <a-card v-else-if="jdbcStep === 2" title="输出字段映射" size="small">
          <ColumnMappingTable :rows="jdbcCols" :form-mode="jdbc.mode === 'form'" @update:rows="(rows) => (jdbcCols = rows)" />
        </a-card>
        <template v-else>
          <a-card title="数据源配置" size="small">
            <div class="form-grid">
              <div class="f"><span>S3 源</span><a-select v-model:value="jdbc.s3" :options="s3Options" /></div>
              <div class="f span2"><span>接入路径</span><PathPreview :path="jdbcPathPreview('', jdbcSources.find((s) => s.name === jdbc.source)?.instance || jdbc.source, jdbc.schema, jdbc.table || 'query', jdbc.loadMode)" /></div>
              <div class="f"><span>接入方式</span><a-input :value="jdbc.loadMode" disabled /></div>
              <div class="f span2"><span>抽取 SQL</span><PathPreview :path="jdbcPreviewSql" /></div>
              <div v-if="jdbc.loadMode === 'incr'" class="f"><span>增量字段</span><a-input :value="jdbc.incrCol" disabled /></div>
              <div v-if="jdbc.loadMode === 'incr'" class="f span2"><span>注入预览</span><PathPreview :path="jdbcInjectedSql" /></div>
            </div>
          </a-card>
          <a-card title="调度配置" size="small">
            <div class="form-grid">
              <div class="f"><span>任务名</span><a-input :value="jdbcOdsName" disabled /></div>
              <div class="f"><span>不入湖</span><a-checkbox :checked="!createLake" @change="(e: { target: { checked: boolean } }) => (createLake = !e.target.checked)">不入湖</a-checkbox></div>
              <div class="f"><span>调度频率</span><a-select v-model:value="jdbc.frequency" :options="['hourly','daily','weekly','monthly'].map((v) => ({ value: v, label: v }))" /></div>
              <div class="f"><span>运行时间</span><a-input v-model:value="jdbc.runAt" /></div>
            <div class="f"><span>partition_key</span><a-input :value="partitionKeyFmt(jdbc.frequency)" disabled /></div>
            </div>
            <div v-for="(cfg, kind) in retries" :key="kind" class="form-grid" style="margin-top: 8px">
              <div class="f"><span>{{ kind }} 重跑次数</span><a-input-number v-model:value="cfg.retries" :min="0" :max="10" /></div>
              <div class="f"><span>间隔（秒）</span><a-input-number v-model:value="cfg.retry_delay_sec" :min="1" /></div>
            </div>
          </a-card>
          <a-card v-if="createLake" title="ODS 目标" size="small">
            <div class="form-grid">
              <div class="f"><span>catalog</span><a-input :value="catalog" disabled /></div>
              <div class="f"><span>schema</span><a-select v-model:value="jdbc.schemaName" :options="warehouseSchemas.map((s) => ({ value: s, label: s }))" /></div>
              <div class="f"><span>table</span><a-input :value="jdbcOdsName" disabled /></div>
              <div class="f"><span>pk_columns</span><a-input v-model:value="jdbc.pk" /></div>
              <div class="f"><span>partition_live_number</span><a-input-number v-model:value="jdbc.live" :min="1" /></div>
            </div>
          </a-card>
        </template>
      </template>

      <template v-else>
        <a-card title="数据源配置" size="small">
          <div class="form-grid">
            <div class="f"><span>S3 源</span><a-select v-model:value="apiForm.source" :options="s3Options" /></div>
            <div class="f span2"><span>接入路径</span><a-input v-model:value="apiForm.path" /></div>
            <div class="f"><span /><a-button @click="parseApiPath">解析路径</a-button></div>
          </div>
        </a-card>
        <a-card title="数据集配置" size="small">
          <p v-if="!apiForm.parsed" class="st-muted">请先解析接入路径</p>
          <div v-else class="form-grid">
            <div class="f"><span>source_type</span><a-input :value="apiForm.sourceType" disabled /></div>
            <div class="f"><span>collect_method</span><a-input :value="apiForm.collectMethod" disabled /></div>
            <div class="f"><span>source_name</span><a-input :value="apiForm.sourceName" disabled /></div>
            <div class="f"><span>module</span><a-input :value="apiForm.module" disabled /></div>
            <div class="f"><span>table</span><a-input :value="apiForm.table" disabled /></div>
            <div class="f"><span>接入方式</span><a-input :value="apiForm.loadMode" disabled /></div>
            <div class="f"><span>文件格式</span><a-input value="Parquet" disabled /></div>
            <div class="f span2"><span>路径预览</span><PathPreview :path="apiForm.path" /></div>
          </div>
        </a-card>
        <a-card title="调度配置" size="small">
          <div class="form-grid">
            <div class="f"><span>任务名</span><a-input :value="apiOdsName" disabled /></div>
            <div class="f"><span>不入湖</span><a-checkbox :checked="!createLake" @change="(e: { target: { checked: boolean } }) => (createLake = !e.target.checked)">不入湖</a-checkbox></div>
            <div class="f"><span>调度频率</span><a-select v-model:value="apiForm.frequency" :options="['hourly','daily','weekly','monthly'].map((v) => ({ value: v, label: v }))" /></div>
            <div class="f"><span>运行时间</span><a-input v-model:value="apiForm.runAt" /></div>
            <div class="f"><span>partition_key</span><a-input :value="partitionKeyFmt(apiForm.frequency)" disabled /></div>
          </div>
          <div v-for="(cfg, kind) in retries" :key="kind" class="form-grid" style="margin-top: 8px">
            <div class="f"><span>{{ kind }} 重跑次数</span><a-input-number v-model:value="cfg.retries" :min="0" :max="10" /></div>
            <div class="f"><span>间隔（秒）</span><a-input-number v-model:value="cfg.retry_delay_sec" :min="1" /></div>
          </div>
        </a-card>
        <a-card title="Schema" size="small">
          <a-button @click="parseApiSchema">解析 Schema</a-button>
          <a-table :data-source="apiSchema" :row-key="(_r, i) => String(i)" size="small" :pagination="false" :columns="[{ title: '字段名', key: 'name' }, { title: '类型', key: 'type' }, { title: '可空', dataIndex: 'nullable' }, { title: '注释', key: 'comment' }]">
            <template #bodyCell="{ column, record }">
              <a-input v-if="column.key === 'name'" v-model:value="record.name" />
              <a-input v-else-if="column.key === 'type'" v-model:value="record.type" />
              <a-input v-else-if="column.key === 'comment'" v-model:value="record.comment" />
            </template>
          </a-table>
          <p class="hint">解析失败可手工登记。至少 1 列。</p>
          <a-button style="margin-top: 8px" @click="apiSchema.push({ name: '', type: 'string', nullable: true, comment: '' })">手工登记列</a-button>
        </a-card>
        <a-card v-if="createLake" title="ODS 目标" size="small">
          <div class="form-grid">
            <div class="f"><span>catalog</span><a-input :value="catalog" disabled /></div>
            <div class="f"><span>schema</span><a-select v-model:value="apiForm.schemaName" :options="warehouseSchemas.map((s) => ({ value: s, label: s }))" /></div>
            <div class="f"><span>table</span><a-input :value="apiOdsName" disabled /></div>
            <div class="f"><span>pk_columns</span><a-input v-model:value="apiForm.pk" /></div>
            <div class="f"><span>partition_live_number</span><a-input-number v-model:value="apiForm.live" :min="1" /></div>
          </div>
        </a-card>
        <a-card title="完成约定" size="small">
          <p>done 文件名只读 done.json。责任分区窗口结束后等待 done；空分区须有 done 且 file_count=0。</p>
        </a-card>
      </template>

      <a-checkbox v-model:checked="classifyDeferred">延后标注</a-checkbox>
    </div>
    <template #footer>
      <div style="display: flex; justify-content: flex-end; width: 100%">
        <a-space>
          <a-button @click="close">取消</a-button>
          <a-button v-if="ingestType === 'jdbc' && jdbcStep > 1" @click="jdbcStep -= 1">上一步</a-button>
          <a-button v-if="ingestType === 'jdbc' && jdbcStep < 3" type="primary" @click="nextJdbc">下一步</a-button>
          <a-button v-else type="primary" :loading="creating" @click="submit">提交</a-button>
        </a-space>
      </div>
    </template>
  </AppOverlay>
</template>

<style scoped>
.form-grid {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 12px 16px;
}
.span2 {
  grid-column: span 3;
}
</style>
