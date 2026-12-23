import type { MysqlColumn, WarehouseColumn } from '@/api/types'

type ColLike = MysqlColumn | WarehouseColumn | Record<string, unknown>

function asText(...vals: unknown[]): string {
  for (const v of vals) {
    if (v == null || v === '') continue
    if (typeof v === 'string' || typeof v === 'number' || typeof v === 'boolean') return String(v)
  }
  return ''
}

export function colName(c: ColLike): string {
  const rec = c as Record<string, unknown>
  return asText(rec.name, rec.column_name)
}

function numOf(v: unknown): number | null {
  if (typeof v === 'number' && Number.isFinite(v)) return v
  if (typeof v === 'string' && v.trim() !== '') {
    const n = Number(v)
    if (Number.isFinite(n)) return n
  }
  return null
}

export function colType(c: ColLike): string {
  const rec = c as Record<string, unknown>
  // Debezium 源列：typeName 仅为基类型，length/scale 为独立字段，需拼接展示。
  const base = asText(rec.typeName, rec.typeExpression)
  if (base) {
    const length = numOf(rec.length)
    const scale = numOf(rec.scale)
    if (length != null && scale != null) return `${base}(${length},${scale})`
    if (length != null) return `${base}(${length})`
    return base
  }
  // 仓内列：优先归一化类型（去掉整型显示宽度），原始值在 type / column_type。
  const normalized = asText(rec.type_normalized)
  if (normalized) return normalized
  return asText(rec.type, rec.column_type, rec.data_type)
}

export function colComment(c: ColLike): string {
  const rec = c as Record<string, unknown>
  return asText(rec.comment, rec.column_comment)
}

export function colNullable(c: ColLike): string {
  const rec = c as Record<string, unknown>
  if (typeof rec.optional === 'boolean') return rec.optional ? 'YES' : 'NO'
  const v = rec.nullable ?? rec.is_nullable
  if (typeof v === 'boolean') return v ? 'YES' : 'NO'
  if (v == null || v === '') return '—'
  const s = asText(v).toUpperCase()
  if (!s) return '—'
  if (s === 'YES' || s === '1' || s === 'TRUE') return 'YES'
  if (s === 'NO' || s === '0' || s === 'FALSE') return 'NO'
  return s
}

export function colKey(c: ColLike): string {
  const rec = c as Record<string, unknown>
  return asText(rec.key, rec.column_key)
}

/** ODS（Binlog）物理表固定技术列；target_columns 仅含业务列，对照页需本地补全。 */
export const ODS_BINLOG_TECH_COLUMNS = [
  '__cdc_seq',
  '__oss_part_ts',
  '__cdc_op',
  '__cdc_ts',
  '__ingest_ts',
] as const

const DWD_PARTITION_TECH: Record<string, readonly string[]> = {
  hi: ['dh'],
  hf: ['dh'],
  di: ['ds'],
  df: ['ds'],
}

const DWD_COMMON_TECH = ['__cdc_op', '__cdc_ts', '__cdc_seq', '__etl_ts'] as const
const DWD_CUR_TECH = [...DWD_COMMON_TECH, '__is_deleted'] as const
const DWD_CHAIN_TECH = [
  'eff_start_ts',
  ...DWD_COMMON_TECH,
  'eff_end_ts',
  'is_current',
  '__row_hash',
] as const

/** ODS（数仓）各 mode 固定技术列；与 DWD 建表 DDL 一致。 */
export function dwdTechColumns(mode: string): readonly string[] {
  const m = mode.trim().toLowerCase()
  if (m === 'chain') return DWD_CHAIN_TECH
  const part = DWD_PARTITION_TECH[m] ?? []
  return [...part, ...DWD_CUR_TECH]
}

const DWD_NAMED_TECH = new Set([
  'dh',
  'ds',
  'eff_start_ts',
  'eff_end_ts',
  'is_current',
  '__is_deleted',
  '__row_hash',
  '__ingest_ts',
])

export function isTechCol(name: string): boolean {
  const low = name.toLowerCase()
  return (
    low.startsWith('__cdc_') ||
    low.startsWith('__oss_') ||
    low.startsWith('__etl_') ||
    DWD_NAMED_TECH.has(low)
  )
}

export function pkLabel(keys: unknown): string {
  if (Array.isArray(keys) && keys.length) return keys.join(',')
  if (typeof keys === 'string' && keys) return keys
  return '—'
}

export function fmtCol(c: ColLike | undefined): string {
  if (!c) return '（无）'
  const t = colType(c)
  const n = colNullable(c)
  const comment = colComment(c)
  let s = t || '—'
  if (n === 'NO') s += ' NOT NULL'
  else if (n === 'YES') s += ' NULL'
  if (comment) s += ` 注释「${comment}」`
  return s
}
