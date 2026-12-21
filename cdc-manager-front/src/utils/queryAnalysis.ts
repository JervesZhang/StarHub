import type { DwdTableMode } from '@/api/types'
import { copyText } from '@/utils/clipboard'
import { dwdWarehouseTable, stgOdsTable } from '@/utils/status'
import { addDaysYmd, datePartsInTz } from '@/utils/time'

const QUERY_PATH = '/query'
const SAMPLE_LIMIT = 10

function identifier(value: string): string {
  if (/^[A-Za-z_][A-Za-z0-9_]*$/.test(value)) return value
  return `\`${value.replace(/`/g, '``')}\``
}

function qualifiedTable(database: string, table: string): string {
  return `${identifier(database)}.${identifier(table)}`
}

function sqlString(value: string): string {
  return `'${value.replace(/'/g, "''")}'`
}

function previousHourStart(tz: string, now: Date): string {
  const p = datePartsInTz(tz, new Date(now.getTime() - 3_600_000))
  return `${p.year}-${p.month}-${p.day} ${p.hour}:00:00`
}

function previousDay(tz: string, now: Date): string {
  const p = datePartsInTz(tz, now)
  return addDaysYmd(`${p.year}-${p.month}-${p.day}`, -1)
}

function selectSample(database: string, table: string, where?: string): string {
  return `select * from ${qualifiedTable(database, table)}${where ? ` where ${where}` : ''} limit ${SAMPLE_LIMIT};`
}

/** 接入详情「表」页：查询原始 ODS（Binlog）的上一小时分区。 */
export function sourceOdsAnalysisSql(
  database: string,
  instance: string,
  schema: string,
  table: string,
  tz: string,
  now = new Date(),
): string {
  const warehouseTable = stgOdsTable('ods', schema, table, instance)
  return selectSample(database, warehouseTable, `__oss_part_ts = ${sqlString(previousHourStart(tz, now))}`)
}

/** ODS（数仓）：小时模式查上一小时、日模式查上一天；非分区模式直接取样。 */
export function dwdAnalysisSql(
  database: string,
  instance: string,
  schema: string,
  table: string,
  mode: DwdTableMode,
  tz: string,
  now = new Date(),
): string {
  const warehouseTable = dwdWarehouseTable(schema, table, instance, mode)
  if (mode === 'hi' || mode === 'hf') {
    return selectSample(database, warehouseTable, `dh = ${sqlString(previousHourStart(tz, now))}`)
  }
  if (mode === 'di' || mode === 'df') {
    return selectSample(database, warehouseTable, `ds = ${sqlString(previousDay(tz, now))}`)
  }
  return selectSample(database, warehouseTable)
}

/** 配置项只填写域名（含协议）；未配置或配置非法时使用当前域名的 /query。 */
export function sqlQueryAnalysisUrl(
  configuredDomain = import.meta.env.VITE_SQL_QUERY_DOMAIN,
  currentOrigin = window.location.origin,
): string {
  const fallback = new URL(QUERY_PATH, currentOrigin).toString()
  const domain = configuredDomain?.trim()
  if (!domain) return fallback
  try {
    return new URL(QUERY_PATH, domain).toString()
  } catch {
    return fallback
  }
}

/** 在用户点击事件中先发起复制再开新页，避免异步等待导致浏览器拦截弹窗。 */
export async function openSqlQueryAnalysis(sql: string): Promise<void> {
  const copying = copyText(sql)
  window.open(sqlQueryAnalysisUrl(), '_blank', 'noopener,noreferrer')
  await copying
}