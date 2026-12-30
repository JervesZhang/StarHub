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

// 与 templates/databricks/overseas_cdc/schema_evolve.py 中的建表定义一致。
const CDC_SYSTEM_COLUMNS = [
  '__landing_hour',
  '__landing_revision',
  '__source_epoch',
  '__source_file_number',
  '__source_pos',
  '__source_row',
  '__cdc_op',
  '__cdc_ts_ms',
  '__payload_hash',
  '__input_file',
] as const

export const ODS_BINLOG_TECH_COLUMNS = [...CDC_SYSTEM_COLUMNS, '__present_columns'] as const
const WAREHOUSE_COLUMNS = [...CDC_SYSTEM_COLUMNS, '__is_deleted'] as const

// starhub_runtime/sql.py 在基础列之外按写入模式扩展目标表。
export function warehouseTechColumns(mode: string): readonly string[] {
  switch (mode) {
    case 'chain':
      return [...WAREHOUSE_COLUMNS, '__row_hash', '__valid_from', '__valid_to']
    case 'hi':
    case 'hf':
    case 'di':
    case 'df':
      return [...WAREHOUSE_COLUMNS, '__partition_key']
    default:
      return WAREHOUSE_COLUMNS
  }
}
