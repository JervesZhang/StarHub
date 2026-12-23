import type { Connector, InventoryInstance, InventorySchema, ReadinessItem } from '@/api/types'

export type ConnectorRunState = string
export type ConnectorAction = 'stop' | 'pause' | 'resume' | 'restart' | 'delete'

export const CONNECTOR_STATE_LABEL: Record<string, string> = {
  RUNNING: '运行中',
  PAUSED: '已暂停',
  STOPPED: '已停止',
  FAILED: '失败',
  UNASSIGNED: '未分配',
  RESTARTING: '重启中',
}

export const CONNECTOR_ACTION_LABEL: Record<ConnectorAction, string> = {
  stop: '停止',
  pause: '暂停',
  resume: '恢复',
  restart: '重启',
  delete: '删除',
}

/** 与 cdc-manager/app/services/connector_ops.py 保持一致；优先用 status.allowed_actions。 */
const CONNECTOR_ACTIONS_BY_STATE: Record<string, ConnectorAction[]> = {
  RUNNING: ['pause', 'stop', 'restart', 'delete'],
  PAUSED: ['resume', 'stop', 'restart', 'delete'],
  STOPPED: ['resume', 'delete'],
  FAILED: ['restart', 'stop', 'delete'],
}

const CONNECTOR_ACTION_ORDER: ConnectorAction[] = ['pause', 'resume', 'stop', 'restart', 'delete']

/** 全量初始化 connector 的轮次由后端自管（要么成功、要么失败），不开放续跑类动作。 */
const SOURCE_INIT_HIDDEN_ACTIONS = new Set<ConnectorAction>(['pause', 'resume', 'restart'])

function tasksHaveFailed(tasks: unknown): boolean {
  if (!Array.isArray(tasks)) return false
  return tasks.some(
    (t) => t && typeof t === 'object' && String((t as { state?: string }).state || '').toUpperCase() === 'FAILED',
  )
}

export function connectorRunState(c: Connector): ConnectorRunState {
  const fromApi = (c.status?.operational_state || '').toUpperCase()
  if (fromApi) return fromApi
  const state = (c.status?.connector_state || '').toUpperCase()
  if (state === 'PAUSED' || state === 'STOPPED' || state === 'FAILED') return state
  if (tasksHaveFailed(c.status?.tasks)) return 'FAILED'
  if (state === 'RUNNING') return 'RUNNING'
  if (!state) return c.status?.healthy === false ? 'FAILED' : ''
  return state
}

export function connectorActions(
  state: string,
  role?: string,
  fromApi?: string[] | null,
): ConnectorAction[] {
  const raw = fromApi?.length
    ? CONNECTOR_ACTION_ORDER.filter((a) => fromApi.includes(a))
    : CONNECTOR_ACTION_ORDER.filter((a) => (CONNECTOR_ACTIONS_BY_STATE[state] ?? ['restart', 'delete']).includes(a))
  if (role === 'schema_sink') return raw.filter((a) => a !== 'delete')
  if (role === 'source_init') return raw.filter((a) => !SOURCE_INIT_HIDDEN_ACTIONS.has(a))
  return raw
}

export function connectorRun(c: Connector): [string, string] {
  const state = connectorRunState(c)
  const label = CONNECTOR_STATE_LABEL[state] || state || '未知'
  return [label, runCls(label)]
}

export function mergeConnector(prev: Connector, next: Connector): Connector {
  return {
    ...prev,
    ...next,
    config: next.config && Object.keys(next.config).length ? next.config : prev.config,
    status: next.status ?? prev.status,
  }
}

export function replaceConnector(list: Connector[], next: Connector): Connector[] {
  return list.map((c) => (c.name === next.name ? mergeConnector(c, next) : c))
}

/** 常驻 Connector：增量 source / sink。schema_sink 全局复用；source_init 仅全量轮次，停止为常态。 */
function residentConnectors(conns: Connector[]): Connector[] {
  return conns.filter((c) => c.role !== 'schema_sink' && c.role !== 'source_init')
}

function effectiveSchemaConnectors(sch: InventorySchema): Connector[] {
  const conns = [...sch.connectors]
  if (sch.effective_source && !conns.some((c) => c.name === sch.effective_source?.name)) {
    conns.unshift(sch.effective_source)
  }
  return conns
}

export function schemaRun(sch: InventorySchema): string {
  if (!sch.enabled) return '已停用'
  const conns = residentConnectors(effectiveSchemaConnectors(sch))
  if (!conns.length) return '未知'
  const states = conns.map(connectorRunState)
  if (states.includes('FAILED')) return '失败'
  const uniq = [...new Set(states.filter(Boolean))]
  if (uniq.length <= 1) {
    const first = uniq[0] || ''
    return CONNECTOR_STATE_LABEL[first] || first || '未知'
  }
  if (uniq.includes('RUNNING')) return '部分运行'
  return '状态不一致'
}

/** 后端用该 notes 标记接入前无责任小时；不能仅凭就绪布尔值推断免加载。 */
export function exemptFirstHourKey(r: Pick<ReadinessItem, 'biz_hour_key' | 'notes'>): string | null {
  const first = /(?:^|;\s*)before_first_hour_key=(\d{10})(?=\s*(?:;|$))/.exec(r.notes || '')?.[1]
  return first && /^\d{10}$/.test(r.biz_hour_key) && r.biz_hour_key < first ? first : null
}

export function isReadinessExempt(r: Pick<ReadinessItem, 'biz_hour_key' | 'notes'>): boolean {
  return exemptFirstHourKey(r) !== null
}

export function summarizeReadiness(items: ReadinessItem[]) {
  const responsible = items.filter((r) => !isReadinessExempt(r))
  return {
    total: items.length,
    responsible: responsible.length,
    exempt: items.length - responsible.length,
    landed: responsible.filter((r) => r.landing_ready).length,
    ready: responsible.filter((r) => r.is_ready).length,
  }
}

export function filterReadiness(items: ReadinessItem[], landing?: string): ReadinessItem[] {
  if (landing === 'exempt') return items.filter(isReadinessExempt)
  if (landing === '1' || landing === '0') {
    return items.filter((r) => !isReadinessExempt(r) && r.landing_ready === (landing === '1'))
  }
  return items
}

export function landingLabel(items: ReadinessItem[], enabledCount: number): string {
  if (!enabledCount) return '无数据'
  if (!items.length) return '未就绪'
  const summary = summarizeReadiness(items)
  const responsibleCount = Math.max(0, enabledCount - summary.exempt)
  if (!responsibleCount) return '无责任'
  if (summary.landed === 0) return '未就绪'
  if (summary.landed < responsibleCount) return '部分落地'
  return '已落地'
}

export function landingCell(
  r: Pick<ReadinessItem, 'landing_ready' | 'snapshot_in_progress' | 'biz_hour_key' | 'notes'>,
): string {
  if (isReadinessExempt(r)) return '无责任'
  if (r.landing_ready) return '已落地'
  if (r.snapshot_in_progress) return '快照挡闸'
  return '未就绪'
}

export function partitionCell(r: Pick<ReadinessItem, 'landing_ready' | 'is_ready' | 'biz_hour_key' | 'notes'>): string {
  if (isReadinessExempt(r)) return '免加载'
  if (r.is_ready) return '已就绪'
  return r.landing_ready ? '待 ODS' : '—'
}

export function schemaLanding(sch: InventorySchema | null | undefined): string {
  if (!sch) return '无数据'
  const enabled = sch.tables.filter((t) => t.enabled)
  const items = enabled.map((t) => t.readiness).filter((r): r is NonNullable<typeof r> => !!r)
  return landingLabel(items, enabled.length)
}

export function connectorLanding(c: Connector, inventory: InventoryInstance[]): string {
  if (c.role === 'schema_sink') return '—'
  const inst = inventory.find((row) => row.instance === c.instance_name)
  const sch = inst?.schemas.find((s) => s.schema_name === c.schema_name)
  return schemaLanding(sch)
}

export function landCls(v: string) {
  if (v === '已落地' || v === '已就绪') return 'st-ok'
  if (v === '部分落地' || v === '待 ODS') return 'st-info'
  if (v === '未就绪' || v === '失败' || v === '快照挡闸') return 'st-warn'
  return 'st-muted'
}

export const JOB_RUN_LABEL: Record<string, string> = {
  pending_classify: '待标注',
  pending_approval: '待审批',
  running: '运行中',
  partial: '部分运行',
  mismatch: '状态不一致',
  failed: '失败',
  paused: '已暂停',
  stopped: '已停止',
  disabled: '已停用',
  registered: '已登记',
}

export function jobRunLabel(value?: string | null): string {
  if (!value) return '未知'
  return JOB_RUN_LABEL[value] || value
}

export function runCls(run: string) {
  const label = JOB_RUN_LABEL[run] || run
  if (label === '运行中' || label === 'RUNNING' || label === '已登记') return 'st-ok'
  if (label === '失败' || label === 'FAILED' || label === '已暂停' || label === 'PAUSED' || label === '状态不一致') return 'st-warn'
  if (label === '已停止' || label === 'STOPPED' || label === '已停用' || label === '未知') return 'st-muted'
  if (label === '部分运行' || label === '待标注' || label === '待审批') return 'st-info'
  return 'st-info'
}

export function loadStatusCls(s: string) {
  if (s === 'ok') return 'st-ok'
  if (s === 'failed') return 'st-warn'
  return 'st-muted'
}

export const REF_KIND_LABEL: Record<string, string> = {
  dwd: 'ODS（数仓）',
  schema: '接入库',
  table: '接入表',
}

export const DWD_TABLE_PREFIX = 'ods_cdc'

export function dwdWarehouseTable(schema: string, table: string, instance: string, mode: string) {
  return `${DWD_TABLE_PREFIX}_${schema}__${table}_${instance}_${mode}`
}

export function stgOdsTable(layer: string, schema: string, table: string, instance: string) {
  return `${layer}_${schema}__${table}_${instance}_hi`
}

export const DWD_MODES = ['cur', 'chain', 'hi', 'di', 'hf', 'df'] as const

export function defaultLiveNumber(mode: string): number | null {
  if (mode === 'hi' || mode === 'hf') return 720
  if (mode === 'di' || mode === 'df') return 90
  return null
}

export const LOAD_LAYERS = [
  '',
  'stg',
  'ods',
  'dwd_cur',
  'dwd_chain',
  'dwd_hi',
  'dwd_di',
  'dwd_hf',
  'dwd_df',
] as const

/** 加载记录层展示名：ods -> ods（Binlog），dwd_* -> ods_*（数仓），stg 仅存量 */
export function loadLayerLabel(layer: string): string {
  if (layer === 'stg') return 'stg（存量）'
  if (layer === 'ods') return 'ods（Binlog）'
  if (layer.startsWith('dwd_')) return `ods_${layer.slice(4)}（数仓）`
  return layer
}
