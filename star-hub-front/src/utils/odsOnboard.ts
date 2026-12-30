import { getMysqlLatest } from '@/api/index'
import type { DwdTableMode } from '@/api/types'
import { defaultLiveNumber, DWD_MODES } from '@/utils/status'

export const DWD_MODE_HINTS = [
  'cur：当前态（SCD1），无分区，按 PK UPSERT 最新行；不要填分区保留。',
  'chain：拉链（SCD2），无分区，同 PK 多版本；建议填 track_columns；不要填分区保留。',
  'hi：小时分区增量（稀疏，仅本小时变更 PK），默认 partition_live_number=720。',
  'di：日分区增量（稀疏），默认 90；仅日终小时（bizhour=23）加载。',
  'hf：小时分区全量快照（密集，截至该小时全部 PK），默认 720。',
  'df：日分区全量快照（密集），默认 90；仅日终小时加载。',
] as const

export type OdsOnboardMode = '' | DwdTableMode

export interface OdsRowCfg {
  fullInit: boolean
  mode: OdsOnboardMode
  business_db: string
  live?: number
  pk: string
  track: string
}

export const ODS_ONBOARD_MODE_OPTIONS = [
  { value: '' as const, label: '无' },
  ...DWD_MODES.map((m) => ({ value: m, label: m })),
]

export const DWD_MODE_OPTIONS = DWD_MODES.map((m) => ({ value: m, label: m }))

export function defaultBizDb(dbs: string[], fallback: string): string {
  return dbs[0] || fallback
}

export function newOdsRowCfg(business_db: string, mode: OdsOnboardMode = 'di', pk = ''): OdsRowCfg {
  return {
    fullInit: true,
    mode,
    business_db,
    live: defaultLiveNumber(mode) ?? undefined,
    pk,
    track: '',
  }
}

export function skipInitTables(tables: string[], configs: Record<string, OdsRowCfg>): string[] {
  return tables.filter((name) => configs[name]?.fullInit === false)
}

export function applyOdsMode(cfg: OdsRowCfg, mode: OdsOnboardMode) {
  cfg.mode = mode
  cfg.live = defaultLiveNumber(mode) ?? undefined
}

export function needsPartitionLive(mode: string): boolean {
  return mode === 'hi' || mode === 'hf' || mode === 'di' || mode === 'df'
}

export function needsTrackColumns(mode: string): boolean {
  return mode === 'chain'
}

export function parseIdentList(raw: string): string[] {
  return raw.split(/[,\s]+/).filter(Boolean)
}

export function pkColumnsOf(
  table: string,
  items: Array<{ table_name: string; primary_keys?: string[] | null }>,
): string[] {
  const row = items.find((t) => t.table_name === table)
  return (row?.primary_keys || []).filter(Boolean)
}

export function applyPrimaryKeys(
  items: Array<{ table_name: string; primary_keys?: string[] | null }>,
  pks: Record<string, string[]>,
) {
  for (const it of items) {
    const got = pks[it.table_name]
    if (got?.length && !(it.primary_keys || []).length) it.primary_keys = got
  }
}

const pkInflight = new Map<string, Promise<string[]>>()

export async function fetchSourcePkColumns(
  instance: string,
  schema: string,
  table: string,
): Promise<string[]> {
  const key = `${instance}\0${schema}\0${table}`
  const pending = pkInflight.get(key)
  if (pending != null) return pending
  const req = getMysqlLatest({
    instance,
    schema,
    table,
    source: true,
    include_columns: false,
  })
    .then((res) => (res.items?.[0]?.primary_keys ?? []).filter(Boolean))
    .finally(() => {
      pkInflight.delete(key)
    })
  pkInflight.set(key, req)
  return req
}

/** 列表无 PK（数仓尚无 schema 快照）时按表回源。 */
export async function fillMissingPks(
  instance: string,
  schema: string,
  tables: string[],
  current: (name: string) => string[],
): Promise<Record<string, string[]>> {
  const out: Record<string, string[]> = {}
  const need = tables.filter((n) => !current(n).length)
  if (!instance || !schema || !need.length) return out
  await Promise.all(
    need.map(async (n) => {
      try {
        const pks = await fetchSourcePkColumns(instance, schema, n)
        if (pks.length) out[n] = pks
      } catch {
        /* 源库失败时留空，提交前仍校验 */
      }
    }),
  )
  return out
}
