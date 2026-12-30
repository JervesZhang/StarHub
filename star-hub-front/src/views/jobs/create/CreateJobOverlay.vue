<script setup lang="ts">
import { computed, reactive, ref, watch } from 'vue'
import { message } from 'ant-design-vue'
import AppOverlay from '@/components/AppOverlay.vue'
import ColumnMappingTable from '@/components/ColumnMappingTable.vue'
import PathPreview from '@/components/PathPreview.vue'
import ScheduleRunAtPicker from '@/components/ScheduleRunAtPicker.vue'
import MonthDayPicker from '@/components/MonthDayPicker.vue'
import {
  createJob,
  describeJdbcSource,
  enableJob,
  getJdbcSourceTables,
  getJdbcSources,
  getMysqlDatabases,
  getS3Sources,
  getWarehouseCatalog,
  validateJdbcSource,
} from '@/api/index'
import type {
  IngestType,
  JobExtractColumn,
  JdbcSource,
  LoadMode,
  MysqlLatestItem,
  ScheduleFrequency,
  MonthDayMode,
  SourceConnectorMode,
} from '@/api/types'
import { useAppStore } from '@/stores/app'
import { useOptionsCacheStore } from '@/stores/optionsCache'
import { handleApiError } from '@/utils/error'
import { monthlySchedule } from '@/utils/schedule'
import { tablePagination } from '@/utils/pagination'
import { filterSelectOption } from '@/utils/select'
import {
  applyOdsMode,
  DWD_MODE_HINTS,
  needsPartitionLive,
  needsTrackColumns,
  newOdsRowCfg,
  skipInitTables,
  ODS_ONBOARD_MODE_OPTIONS,
  parseIdentList,
  pkColumnsOf,
  type OdsRowCfg,
} from '@/utils/odsOnboard'
import {
  cdcBinlogTable,
  defaultPartitionLive,
  defaultRunAt,
  injectWindowSql,
  jdbcOdsTable,
  jobRunKinds,
  OUT_NAME_RE,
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

const app = useAppStore()
const cache = useOptionsCacheStore()

const ingestType = ref<IngestType>('cdc')
const creating = ref(false)
const s3Ready = ref(false)
const jdbcSources = ref<JdbcSource[]>([])
const catalog = ref('')
const binlogSchema = ref('')
const odsSchema = ref('')

const cdc = reactive({
  inst: '',
  schema: '',
  sourceMode: 'schema' as SourceConnectorMode,
  hand: '',
  runAt: '05',
})
const selectedTables = ref<string[]>([])
const sourceTables = ref<MysqlLatestItem[]>([])
const tableQ = ref('')
const sourceLoading = ref(false)
const sourceError = ref('')
const odsCfg = reactive<Record<string, OdsRowCfg>>(Object.create(null))
const dbOptions = ref<{ value: string; label: string }[]>([])

const jdbcStep = ref(1)
const jdbc = reactive({
  mode: 'form' as 'form' | 'sql',
  region: '',
  schema: '',
  table: '',
  where: '',
  sql: '',
  loadMode: 'incr' as LoadMode,
  incrCol: '',
  validated: false,
  parsed: false,
  frequency: 'hourly' as ScheduleFrequency,
  runAt: '05',
  weekday: '1',
  monthDay: 1,
  monthDayMode: 'day' as MonthDayMode,
  clock: '01:00',
  pk: '',
  live: 720,
})
const jdbcCols = ref<JobExtractColumn[]>([])
const jdbcTables = ref<string[]>([])

const enableMode = computed(() => !!props.enableJobId || (!!props.enableInst && !!props.enableSchema))
const currentRegion = computed(() => app.region || app.currentRegion)
const remoteJdbcSources = computed(() =>
  jdbcSources.value.filter((s) => s.region && s.region !== currentRegion.value),
)
const retries = reactive<Record<string, { retries: number; retry_delay_sec: number }>>({})

function resetRetries(type: IngestType) {
  for (const k of Object.keys(retries)) delete retries[k]
  for (const kind of jobRunKinds({ ingest_type: type })) {
    retries[kind] = { retries: 2, retry_delay_sec: 60 }
  }
}

async function loadMeta() {
  try {
    const [s3, jdbcList, cat] = await Promise.allSettled([
      getS3Sources(),
      getJdbcSources(),
      getWarehouseCatalog(),
    ])
    s3Ready.value = s3.status === 'fulfilled' && s3.value.length > 0
    if (jdbcList.status === 'fulfilled') jdbcSources.value = jdbcList.value
    if (cat.status === 'fulfilled') {
      catalog.value = cat.value.catalog || ''
      binlogSchema.value = cat.value.cdc_binlog_schema || cat.value.binlog_schema || ''
      odsSchema.value = cat.value.ods_schema || cat.value.schema || ''
    }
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
    jdbcStep.value = 1
    await loadMeta()
    resetRetries('cdc')
    cdc.inst = props.enableInst || app.instances[0]?.name || ''
    cdc.schema = props.enableSchema || ''
    jdbc.region = ''
    jdbc.schema = ''
    jdbc.table = ''
    if (cdc.inst) await loadCdcDbs()
    if (enableMode.value) await loadCdcTables()
  },
)

watch(ingestType, (t) => {
  resetRetries(t)
})

watch(
  () => jdbc.frequency,
  (freq) => {
    jdbc.runAt = defaultRunAt(freq)
    jdbc.weekday = '1'
    jdbc.monthDay = 1
    jdbc.monthDayMode = 'day'
    jdbc.clock = freq === 'hourly' ? '00:05' : '01:00'
    jdbc.live = defaultPartitionLive(freq)
  },
)

function syncJdbcRunAt() {
  if (jdbc.frequency === 'hourly') return
  if (jdbc.frequency === 'weekly') jdbc.runAt = `${jdbc.weekday} ${jdbc.clock}`
  else if (jdbc.frequency === 'monthly') jdbc.runAt = monthlySchedule(jdbc.monthDay, jdbc.clock, jdbc.monthDayMode).run_at
  else jdbc.runAt = jdbc.clock
}

function resetTableSelection() {
  selectedTables.value = []
  for (const name of Object.keys(odsCfg)) delete odsCfg[name]
}

async function loadCdcDbs() {
  cdc.schema = enableMode.value ? cdc.schema : ''
  resetTableSelection()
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
  resetTableSelection()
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
    odsCfg[name] = newOdsRowCfg(odsSchema.value, 'di', pkColumnsOf(name, sourceTables.value).join(','))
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
  if (props.open && !enableMode.value && ingestType.value === 'cdc') void loadCdcTables()
})
watch(
  () => [jdbc.region, jdbc.schema, jdbc.table, jdbc.mode] as const,
  () => {
    if (props.open && ingestType.value === 'jdbc' && jdbc.mode === 'form' && jdbc.region && jdbc.schema && jdbc.table) {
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
    bindCreateOds(name)
  } else {
    selectedTables.value = selectedTables.value.filter((n) => n !== name)
    if (odsCfg[name]) odsCfg[name].fullInit = true
  }
}

async function onJdbcRegionChange() {
  jdbc.table = ''
  jdbcTables.value = []
  jdbc.parsed = false
  jdbc.validated = false
  const src = remoteJdbcSources.value.find((s) => s.region === jdbc.region)
  jdbc.schema = src?.database || ''
  if (!jdbc.region) return
  try {
    jdbcTables.value = await getJdbcSourceTables(jdbc.region, jdbc.schema)
  } catch (e) {
    handleApiError(e, '加载公共数仓表失败')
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
    const res = await describeJdbcSource(jdbc.region, { schema: jdbc.schema, table: jdbc.table, where: jdbc.where || undefined })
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
      if (jdbc.where.trim()) await validateJdbcSource(jdbc.region, { schema: jdbc.schema, table: jdbc.table, where: jdbc.where })
      await describeJdbcForm()
    } else {
      if (!assertJdbcIncrSql()) return
      await validateJdbcSource(jdbc.region, { sql: jdbc.sql })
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
    const res = await describeJdbcSource(jdbc.region, { sql: injectWindowSql(jdbc.sql, w.start, w.end) })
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
    if (!jdbc.region || !jdbc.schema) {
      message.error('请选择源数据中心')
      return
    }
    if (jdbc.mode === 'form') {
      if (!jdbc.parsed) {
        message.error('请先选择 table 并读取采集字段')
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

const jdbcOdsName = computed(() => jdbcOdsTable(jdbc.schema, jdbc.table || 'query', jdbc.region, jdbc.loadMode, jdbc.frequency))

async function submit() {
  if (!s3Ready.value) {
    message.error('本区 S3 未配置，请联系管理员 / 数据治理配置')
    return
  }
  creating.value = true
  try {
    if (ingestType.value === 'jdbc') syncJdbcRunAt()
    let body: Record<string, unknown> = {
      ingest_type: ingestType.value,
      schedule: {
        frequency: ingestType.value === 'cdc' ? 'hourly' : jdbc.frequency,
        run_at: ingestType.value === 'cdc' ? cdc.runAt : jdbc.runAt,
        ...(ingestType.value !== 'cdc' && jdbc.frequency === 'monthly' ? { month_day_mode: jdbc.monthDayMode } : {}),
        retries_by_kind: retries,
      },
    }
    if (ingestType.value === 'cdc') {
      if (!cdc.inst || !cdc.schema) {
        message.error('请完整填写 CDC 基础信息')
        return
      }
      const tables = [...new Set(selectedTables.value)]
      if (!tables.length) {
        message.error('至少选择 1 张表')
        return
      }
      const skipInit = skipInitTables(tables, odsCfg)
      const dwdTables = tables
        .map((n) => {
          const cfg = odsCfg[n]
          if (!cfg?.mode) return null
          return {
            src_table: n,
            table_mode: cfg.mode,
            business_db: odsSchema.value,
            pk_columns: parseIdentList(cfg.pk),
            track_columns: needsTrackColumns(cfg.mode) ? parseIdentList(cfg.track) : [],
            partition_live_number: cfg.live,
          }
        })
        .filter((x): x is NonNullable<typeof x> => !!x)
      body = {
        ...body,
        instance: cdc.inst,
        schema_name: cdc.schema,
        source_connector_mode: cdc.sourceMode,
        tables,
        skip_init_tables: skipInit,
        dwd_tables: dwdTables,
      }
      if (enableMode.value && props.enableJobId) {
        await enableJob(props.enableJobId, {
          tables,
          skip_init_tables: skipInit,
          source_connector_mode: cdc.sourceMode,
          ods_targets: dwdTables,
        })
        message.success('已提交启用')
        emit('update:open', false)
        emit('created', props.enableJobId)
        return
      }
    } else if (ingestType.value === 'jdbc') {
      body = {
        ...body,
        source_ref: jdbc.region,
        source_region: jdbc.region,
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
        ods_target: {
          catalog: catalog.value,
          schema: odsSchema.value,
          table: jdbcOdsName.value,
          pk_columns: jdbc.pk,
          partition_live_number: jdbc.live,
        },
      }
    }
    const job = await createJob(body)
    message.success('已提交，进入接入审批')
    emit('update:open', false)
    emit('created', job.job_id)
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
        <a-radio-button value="cdc">CDC同步</a-radio-button>
        <a-radio-button value="jdbc">湖仓同步</a-radio-button>
      </a-radio-group>
      <p v-if="!s3Ready" class="st-warn">本区 S3 未配置，请联系管理员 / 数据治理配置。</p>

      <template v-if="ingestType === 'cdc'">
        <a-alert
          v-if="enableMode"
          type="warning"
          show-icon
          message="启用等价于重新接入"
          :description="`库 ${cdc.inst}.${cdc.schema} 已停用。请重新选表并确认 Source 模式：库级模式重建独立 Source，实例模式加入共享 Source；两者都会重建本库 Sink，仅对选择「是」的表执行全量初始化。`"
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
        </a-card>
        <a-card size="small">
          <template #title>
            选表
            <a-tag style="margin-left: 8px">已选 {{ selectedTables.length }} 张</a-tag>
          </template>
          <a-input v-model:value="tableQ" placeholder="表名或描述" allow-clear style="width: 220px; margin-bottom: 8px" />
          <p class="hint">全量初始化默认「是」。选「否」只同步增量变更，不补历史数据。</p>
          <a-spin :spinning="sourceLoading">
            <a-alert v-if="sourceError" type="warning" :message="sourceError" show-icon style="margin-bottom: 8px" />
            <a-table :data-source="filteredSource" row-key="table_name" size="small" :pagination="tablePagination()" :scroll="{ y: 320 }" :columns="[{ title: '', key: 'chk', width: 40 }, { title: '表名', dataIndex: 'table_name' }, { title: '表描述', dataIndex: 'table_comment' }, { title: '全量初始化', key: 'fullInit', width: 120 }]">
              <template #bodyCell="{ column, record }">
                <a-checkbox v-if="column.key === 'chk'" :checked="selectedTables.includes(record.table_name)" @change="(e: { target: { checked: boolean } }) => toggleTable(record.table_name, e.target.checked)" />
                <template v-else-if="column.key === 'fullInit'">
                  <a-switch v-if="selectedTables.includes(record.table_name)" v-model:checked="bindCreateOds(record.table_name).fullInit" checked-children="是" un-checked-children="否" />
                  <span v-else class="st-muted">—</span>
                </template>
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
        <a-card size="small">
          <template #title>
            已选配置
            <a-tag style="margin-left: 8px">{{ selectedTables.length }} 张</a-tag>
          </template>
          <p>catalog {{ catalog || '—' }} · ODS（binlog）schema {{ binlogSchema || '—' }} · ODS schema {{ odsSchema || '—' }}</p>
          <a-table
            :data-source="selectedTables.map((name) => ({ name }))"
            row-key="name"
            size="small"
            :pagination="tablePagination()"
            :scroll="{ x: 1220 }"
            :columns="[
              { title: '表', dataIndex: 'name', width: 140 },
              { title: '表描述', key: 'comment', width: 120 },
              { title: '全量初始化', key: 'fullInit', width: 110 },
              { title: 'ODS（binlog）', key: 'binlog', width: 220 },
              { title: '模式', key: 'mode', width: 110 },
              { title: 'partition_live_number', key: 'live', width: 160 },
              { title: 'pk_columns', key: 'pk', width: 140 },
              { title: 'track_columns', key: 'tr', width: 150 },
              { title: '', key: 'ops', width: 64 },
            ]"
          >
            <template #bodyCell="{ column, record }">
              <template v-if="column.dataIndex === 'name'"><span class="mono">{{ record.name }}</span></template>
              <template v-else-if="column.key === 'comment'"><span class="t2">{{ sourceCommentOf(record.name) }}</span></template>
              <a-switch v-else-if="column.key === 'fullInit'" v-model:checked="bindCreateOds(record.name).fullInit" checked-children="是" un-checked-children="否" />
              <template v-else-if="column.key === 'binlog'"><span class="mono">{{ cdcBinlogTable(cdc.schema, record.name, cdc.inst) }}</span></template>
              <template v-else-if="column.key === 'mode'">
                <a-select :value="bindCreateOds(record.name).mode" :options="[...ODS_ONBOARD_MODE_OPTIONS]" style="width: 88px" @change="(m) => applyOdsMode(bindCreateOds(record.name), (m || '') as never)" />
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
            <div class="f"><span>调度频率</span><a-input value="hourly" disabled /></div>
            <div class="f"><span>运行时间</span><ScheduleRunAtPicker v-model="cdc.runAt" hourly /></div>
          </div>
          <div v-for="(cfg, kind) in retries" :key="kind" class="form-grid" style="margin-top: 8px">
            <div class="f"><span>{{ kind }} 重跑次数</span><a-input-number v-model:value="cfg.retries" :min="0" :max="10" /></div>
            <div class="f"><span>间隔（秒）</span><a-input-number v-model:value="cfg.retry_delay_sec" :min="1" /></div>
          </div>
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
            <div class="f"><span>源数据中心</span>
              <a-select
                v-model:value="jdbc.region"
                :options="remoteJdbcSources.map((s) => ({ value: s.region, label: s.region }))"
                @change="onJdbcRegionChange"
              />
            </div>
            <div class="f"><span>schema</span><a-input :value="jdbc.schema" disabled /></div>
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
          <p v-if="!remoteJdbcSources.length" class="st-warn">暂无其它数据中心公共数仓，请联系管理员 / 数据治理配置。</p>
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
              <div class="f"><span>源 region</span><a-input :value="jdbc.region" disabled /></div>
              <div class="f"><span>schema</span><a-input :value="jdbc.schema" disabled /></div>
              <div class="f"><span>表</span><a-input :value="jdbc.table || 'query'" disabled /></div>
              <div class="f"><span>接入方式</span><a-input :value="jdbc.loadMode" disabled /></div>
              <div class="f span2"><span>抽取 SQL</span><PathPreview :path="jdbcPreviewSql" /></div>
              <div v-if="jdbc.loadMode === 'incr'" class="f"><span>增量字段</span><a-input :value="jdbc.incrCol" disabled /></div>
              <div v-if="jdbc.loadMode === 'incr'" class="f span2"><span>分区抽取样例</span><PathPreview :path="jdbcInjectedSql" /></div>
            </div>
          </a-card>
          <a-card title="调度配置" size="small">
            <div class="form-grid">
              <div class="f"><span>调度频率</span><a-select v-model:value="jdbc.frequency" :options="['hourly','daily','weekly','monthly'].map((v) => ({ value: v, label: v }))" /></div>
              <div v-if="jdbc.frequency === 'weekly'" class="f"><span>星期</span>
                <a-select v-model:value="jdbc.weekday" :options="[{value:'1',label:'周一'},{value:'2',label:'周二'},{value:'3',label:'周三'},{value:'4',label:'周四'},{value:'5',label:'周五'},{value:'6',label:'周六'},{value:'7',label:'周日'}]" @change="syncJdbcRunAt" />
              </div>
              <div v-else-if="jdbc.frequency === 'monthly'" class="f"><span>日期</span>
                <MonthDayPicker v-model="jdbc.monthDay" v-model:mode="jdbc.monthDayMode" />
              </div>
              <div v-if="jdbc.frequency === 'hourly'" class="f"><span>运行时间</span><ScheduleRunAtPicker v-model="jdbc.runAt" hourly /></div>
              <div v-else class="f"><span>运行时间</span><ScheduleRunAtPicker v-model="jdbc.clock" @change="syncJdbcRunAt" /></div>
            </div>
            <div v-for="(cfg, kind) in retries" :key="kind" class="form-grid" style="margin-top: 8px">
              <div class="f"><span>{{ kind }} 重跑次数</span><a-input-number v-model:value="cfg.retries" :min="0" :max="10" /></div>
              <div class="f"><span>间隔（秒）</span><a-input-number v-model:value="cfg.retry_delay_sec" :min="1" /></div>
            </div>
          </a-card>
          <a-card title="ODS 目标" size="small">
            <div class="form-grid">
              <div class="f"><span>catalog</span><a-input :value="catalog" disabled /></div>
              <div class="f"><span>schema</span><a-input :value="odsSchema" disabled /></div>
              <div class="f"><span>table</span><a-input :value="jdbcOdsName" disabled /></div>
              <div class="f"><span>pk_columns</span><a-input v-model:value="jdbc.pk" /></div>
              <div class="f"><span>partition_live_number</span><a-input-number v-model:value="jdbc.live" :min="1" /></div>
            </div>
          </a-card>
        </template>
      </template>
    </div>
    <template #footer>
      <div style="display: flex; justify-content: flex-end; width: 100%">
        <a-space>
          <a-button @click="close">取消</a-button>
          <a-button v-if="ingestType === 'jdbc' && jdbcStep > 1" @click="jdbcStep -= 1">上一步</a-button>
          <a-button v-if="ingestType === 'jdbc' && jdbcStep < 3" type="primary" @click="nextJdbc">下一步</a-button>
          <a-button v-else type="primary" :loading="creating" :disabled="!s3Ready" @click="submit">提交</a-button>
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
