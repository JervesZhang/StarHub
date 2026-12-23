import type {
  IngestType,
  Job,
  LoadMode,
  RunKind,
  ScheduleFrequency,
} from '@/api/types'
import { datePartsInTz } from '@/utils/time'

export const INGEST_TYPE_LABEL: Record<IngestType, string> = {
  cdc: 'CDC',
  s3: 'S3',
  jdbc: 'JDBC',
  api: 'API',
}

export const RUN_KIND_LABEL: Record<RunKind, string> = {
  done_ready: 'done_ready',
  schema_load: 'schema_load',
  binlog_load: 'binlog_load',
  ods_load: 'ods_load',
}

export const FREQUENCY_LABEL: Record<ScheduleFrequency, string> = {
  hourly: 'hourly',
  daily: 'daily',
  weekly: 'weekly',
  monthly: 'monthly',
}

export const CLASSIFY_LEVELS = ['L1', 'L2', 'L3', 'L4', 'L5'] as const

export const CLASSIFY_LEVEL_HINT: Record<string, string> = {
  L1: '公开',
  L2: '内部',
  L3: '敏感',
  L4: '重要',
  L5: '核心',
}

export const OUT_NAME_RE = /^[a-z][a-z0-9_]*$/

export const DONE_ALERT_GRACE_MINUTES = 30

export function sanitizeIdent(value: string): string {
  return value.replace(/[^A-Za-z0-9_]/g, '_')
}

export function odsMod(loadMode: LoadMode | string | undefined, frequency: ScheduleFrequency | string): string {
  const incr = loadMode !== 'full'
  if (frequency === 'hourly') return incr ? 'hi' : 'hf'
  if (frequency === 'weekly') return incr ? 'wi' : 'wf'
  if (frequency === 'monthly') return incr ? 'mi' : 'mf'
  return incr ? 'di' : 'df'
}

export function jdbcOdsTable(
  srcSchema: string,
  srcTable: string,
  srcInstance: string,
  loadMode: LoadMode | string | undefined,
  frequency: ScheduleFrequency | string,
): string {
  return `ods_jdbc_${sanitizeIdent(srcSchema)}__${sanitizeIdent(srcTable)}_${sanitizeIdent(srcInstance)}_${odsMod(loadMode, frequency)}`
}

export function apiOdsTable(
  sourceType: string,
  sourceName: string,
  table: string,
  moduleName: string,
  loadMode: LoadMode | string | undefined,
  frequency: ScheduleFrequency | string,
): string {
  const prefix = sourceType === 'crawler' ? 'ods_crawler' : 'ods_api'
  return `${prefix}_${sanitizeIdent(sourceName)}__${sanitizeIdent(table)}_${sanitizeIdent(moduleName)}_${odsMod(loadMode, frequency)}`
}

export function cdcS3OdsTable(
  srcSchema: string,
  srcTable: string,
  srcInstance: string,
): string {
  return `ods_cdc_${sanitizeIdent(srcSchema)}__${sanitizeIdent(srcTable)}_${sanitizeIdent(srcInstance)}_hi`
}

export function cdcBinlogTable(schema: string, table: string, instance: string): string {
  return `ods_${sanitizeIdent(schema)}__${sanitizeIdent(table)}_${sanitizeIdent(instance)}_hi`
}

export function defaultPartitionLive(frequency: ScheduleFrequency | string): number {
  return frequency === 'hourly' ? 720 : 90
}

export function partitionKeyFmt(frequency: ScheduleFrequency | string): string {
  if (frequency === 'hourly') return 'yyyyMMddHH'
  if (frequency === 'monthly') return 'yyyyMM'
  return 'yyyyMMdd'
}

export function defaultRunAt(frequency: ScheduleFrequency | string): string {
  if (frequency === 'hourly') return '05'
  if (frequency === 'weekly') return '1 01:00'
  if (frequency === 'monthly') return '1 01:00'
  return '01:00'
}

export function jobObjectText(job: Job): string {
  if (job.ingest_type === 'cdc') {
    const inst = job.instance || job.source_ref || ''
    const schema = job.schema_name || ''
    return inst && schema ? `${inst}.${schema}` : job.job_name
  }
  if (job.ingest_type === 'jdbc') {
    const inst = job.source_ref || job.instance || ''
    const schema = job.schema_name || job.extract?.schema || ''
    const table = job.table || job.extract?.source_table || ''
    return [inst, schema, table].filter(Boolean).join('.')
  }
  if (job.ingest_type === 'api') {
    const p = job.producer
    return [p?.source_type || job.source_type, p?.source_name, p?.module, p?.table || job.table]
      .filter(Boolean)
      .join('.')
  }
  return job.landing?.path || job.table || job.job_name
}

export function jobRunKinds(job: Pick<Job, 'ingest_type' | 'create_lake'>): RunKind[] {
  const lake = job.create_lake !== false
  if (job.ingest_type === 'cdc') {
    return lake ? ['schema_load', 'binlog_load', 'ods_load'] : ['done_ready']
  }
  if (job.ingest_type === 'jdbc') {
    return lake ? ['ods_load'] : ['done_ready']
  }
  return lake ? ['ods_load'] : ['done_ready']
}

export function mondayYmd(ymd: string): string {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(ymd)) return ymd
  const [y, m, d] = ymd.split('-').map(Number)
  const dt = new Date(Date.UTC(y || 0, (m || 1) - 1, d || 1))
  const day = dt.getUTCDay()
  const delta = day === 0 ? -6 : 1 - day
  dt.setUTCDate(dt.getUTCDate() + delta)
  const pad = (n: number) => String(n).padStart(2, '0')
  return `${dt.getUTCFullYear()}-${pad(dt.getUTCMonth() + 1)}-${pad(dt.getUTCDate())}`
}

export function partitionKeyOf(
  frequency: ScheduleFrequency | string,
  tz: string,
  date = new Date(),
): string {
  const p = datePartsInTz(tz, date)
  if (frequency === 'hourly') return `${p.year}${p.month}${p.day}${p.hour}`
  if (frequency === 'monthly') return `${p.year}${p.month}`
  const ymd = `${p.year}-${p.month}-${p.day}`
  if (frequency === 'weekly') return mondayYmd(ymd).replace(/-/g, '')
  return `${p.year}${p.month}${p.day}`
}

export function previousPartitionKey(frequency: ScheduleFrequency | string, tz: string): string {
  const now = new Date()
  if (frequency === 'hourly') return partitionKeyOf('hourly', tz, new Date(now.getTime() - 3600_000))
  if (frequency === 'monthly') {
    const p = datePartsInTz(tz, now)
    const y = Number(p.year)
    const m = Number(p.month)
    const prev = m === 1 ? { y: y - 1, m: 12 } : { y, m: m - 1 }
    return `${prev.y}${String(prev.m).padStart(2, '0')}`
  }
  const days = frequency === 'weekly' ? 7 : 1
  return partitionKeyOf(frequency, tz, new Date(now.getTime() - days * 86_400_000))
}

export function windowBounds(
  frequency: ScheduleFrequency | string,
  tz: string,
  date = new Date(),
): { start: string; end: string; partition_key: string } {
  const key = partitionKeyOf(frequency, tz, date)
  const p = datePartsInTz(tz, date)
  if (frequency === 'hourly') {
    const start = `${p.year}-${p.month}-${p.day} ${p.hour}:00:00`
    const next = datePartsInTz(tz, new Date(date.getTime() + 3600_000))
    const end = `${next.year}-${next.month}-${next.day} ${next.hour}:00:00`
    return { start, end, partition_key: key }
  }
  if (frequency === 'monthly') {
    const start = `${p.year}-${p.month}-01 00:00:00`
    const y = Number(p.year)
    const m = Number(p.month)
    const ny = m === 12 ? y + 1 : y
    const nm = m === 12 ? 1 : m + 1
    return {
      start,
      end: `${ny}-${String(nm).padStart(2, '0')}-01 00:00:00`,
      partition_key: key,
    }
  }
  const ymd = frequency === 'weekly' ? mondayYmd(`${p.year}-${p.month}-${p.day}`) : `${p.year}-${p.month}-${p.day}`
  const start = `${ymd} 00:00:00`
  const [yy, mm, dd] = ymd.split('-').map(Number)
  const next = new Date(Date.UTC(yy || 0, (mm || 1) - 1, (dd || 1) + (frequency === 'weekly' ? 7 : 1)))
  const pad = (n: number) => String(n).padStart(2, '0')
  const end = `${next.getUTCFullYear()}-${pad(next.getUTCMonth() + 1)}-${pad(next.getUTCDate())} 00:00:00`
  return { start, end, partition_key: key }
}

export function injectWindowSql(sql: string, start: string, end: string): string {
  return sql.replaceAll('{{ window_start }}', start).replaceAll('{{ window_end }}', end)
}

export function jdbcPathPreview(
  workspace: string,
  instance: string,
  schema: string,
  table: string,
  loadMode: LoadMode | string,
): string {
  const root = workspace ? `${workspace}/` : ''
  return `${root}data_integration/jdbc/${instance}/${schema}/${table}/${loadMode || 'incr'}/`
}

export function detectFrequencyFromPath(path: string): ScheduleFrequency | null {
  const parts = path.replace(/\/+$/, '').split('/').filter(Boolean)
  const last = parts[parts.length - 1] || ''
  if (/^hr=\d{10}$/.test(last) || /^\d{10}$/.test(last)) return 'hourly'
  if (/^\d{8}$/.test(last)) return 'daily'
  if (/^\d{6}$/.test(last)) return 'monthly'
  return null
}

export function stripPartitionFromPath(path: string): string {
  const trimmed = path.replace(/\/+$/, '')
  const parts = trimmed.split('/')
  const last = parts[parts.length - 1] || ''
  if (/^hr=\d{10}$/.test(last) || /^\d{10}$/.test(last) || /^\d{8}$/.test(last) || /^\d{6}$/.test(last)) {
    parts.pop()
  }
  return `${parts.join('/')}/`
}

export function isSecretPlaceholder(value: unknown): boolean {
  return value === '***' || value === '******'
}

export function omitSecrets<T extends Record<string, unknown>>(body: T, keys: string[]): T {
  const next = { ...body }
  for (const key of keys) {
    const v = next[key]
    if (v == null || v === '' || isSecretPlaceholder(v)) {
      delete next[key]
    }
  }
  return next
}
