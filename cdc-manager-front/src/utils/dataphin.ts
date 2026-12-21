import type {
  DataphinConsole,
  DataphinReadinessOpsSyncResp,
  DataphinTask,
  DataphinTaskParam,
} from '@/api/types'

export const DATAPHIN_KIND_OPTIONS = [
  { value: '', label: '全部类型' },
  { value: 'schema_ingestion', label: 'schema_ingestion' },
  { value: 'schema_evolve', label: 'schema_evolve' },
  { value: 'stg_load', label: 'stg_load（存量）' },
  { value: 'ods_load', label: 'ods_load' },
  { value: 'dwd_load', label: 'dwd_load' },
  { value: 'dwd_readiness', label: 'dwd_readiness' },
] as const

export const DATAPHIN_OPS_OPTIONS = [
  { value: '', label: '全部' },
  { value: 'published', label: '已发布' },
  { value: 'paused', label: '已暂停' },
  { value: 'unpublished', label: '未发布' },
] as const

export function dataphinOpsStatus(s?: string | null): [string, string] {
  if (s === 'published') return ['已发布', 'st-ok']
  if (s === 'paused') return ['已暂停', 'st-warn']
  if (s === 'unpublished') return ['未发布', 'st-muted']
  return [s || '—', 'st-muted']
}

export const DATAPHIN_STATUS_OPTIONS = [
  { value: '', label: '全部状态' },
  { value: 'pending', label: '排队中' },
  { value: 'running', label: '创建中' },
  { value: 'succeeded', label: '已完成' },
  { value: 'failed', label: '失败' },
  { value: 'cancelled', label: '已取消' },
] as const

/** 队列状态 → [文案, a-tag 状态色]。 */
export function dataphinStatusTag(s?: string | null): [string, string] {
  if (s === 'pending') return ['排队中', 'processing']
  if (s === 'running') return ['创建中', 'warning']
  if (s === 'succeeded') return ['已完成', 'success']
  if (s === 'failed') return ['失败', 'error']
  if (s === 'cancelled') return ['已取消', 'default']
  return [s || '—', 'default']
}

export function canRetryTask(task?: DataphinTask | null): boolean {
  if (!task) return false
  return task.status === 'failed' || task.status === 'cancelled'
}

export function readinessLabel(task?: DataphinTask | null): [string, string] {
  if (!task) return ['—', 'st-muted']
  if (task.status === 'pending') return ['排队中', 'st-info']
  if (task.status === 'running') return ['创建中', 'st-warn']
  if (task.status === 'failed') return ['失败', 'st-warn']
  if (task.status === 'cancelled') return ['已取消', 'st-muted']
  if (task.status === 'succeeded' && !task.ops_status) return ['已完成', 'st-ok']
  return dataphinOpsStatus(task.ops_status)
}

/** 生产节点仍在：运维态已发布/暂停，或有 NodeId 但尚未同步运维状态（与后端一致）。 */
export function isPublishedInProd(task?: DataphinTask | null): boolean {
  if (!task) return false
  if (task.ops_status === 'published' || task.ops_status === 'paused') return true
  return !task.ops_status && !!task.node_id
}

export function canOfflineReadiness(task?: DataphinTask | null): boolean {
  if (!task || task.status === 'pending' || task.status === 'running') return false
  return isPublishedInProd(task)
}

/** 先采用操作接口返回的任务，列表刷新失败时也能保留排队状态并启动轮询。 */
export function upsertDataphinTask(rows: DataphinTask[], task: DataphinTask): DataphinTask[] {
  const index = rows.findIndex((row) => row.id === task.id)
  if (index < 0) return [task, ...rows]
  return rows.map((row, i) => i === index ? task : row)
}

export function canPublishReadiness(task?: DataphinTask | null): boolean {
  if (!task) return false
  // 排队中/创建中由后台创建-提交-发布，此时没有待发布记录。
  if (task.status === 'pending' || task.status === 'running') return false
  // 已在生产的节点允许入队重新提交发布，运维态未同步但有 NodeId 的存量行也一致处理。
  return isPublishedInProd(task) || !!task.file_id || task.ops_status === 'unpublished'
}

export function dataphinObject(t: DataphinTask): string {
  if (t.task_kind === 'schema_ingestion') return t.src_instance
  if (t.task_kind === 'dwd_readiness') {
    const table = t.src_table || '—'
    const mode = t.table_mode || '—'
    return `${t.src_instance}.${t.src_schema || '—'} · ${table}.${mode}`
  }
  return `${t.src_instance}.${t.src_schema || '—'}`
}

export function paramKey(p: DataphinTaskParam): string {
  return p.Key || p.key || ''
}

export function paramValue(p: DataphinTaskParam): string {
  return p.Value ?? p.value ?? ''
}

export function paramDesc(p: DataphinTaskParam): string {
  return p.Description || p.description || ''
}

const BIZDATE_VALUE = '$[yyyyMMdd-1/24]'
const BIZHOUR_VALUE = '$[HH-1/24]'
const TPL_DWD_READINESS = 'cdc_dwd_readiness_template'
const SCHEDULE_READINESS = 'Mysql-CDC-DWD 就绪检测调度'
const SCHEDULE_READINESS_DAY = 'Mysql-CDC-DWD 就绪检测调度(天)'
const DWD_DAY_MODES = new Set(['di', 'df'])

export interface DataphinCreateSpec {
  task_name: string
  directory: string
  template_name: string
  schedule_template: string
  params: DataphinTaskParam[]
  upstreams: string[]
  create_url: string | null
}

export function createSpecOf(
  task: DataphinTask,
  console?: DataphinConsole | null,
): DataphinCreateSpec {
  return {
    task_name: task.task_name,
    directory: task.directory,
    template_name: task.template_name,
    schedule_template: task.schedule_template,
    params: task.params || [],
    upstreams: task.upstreams || [],
    create_url: buildCreateUrl(console) || task.create_url || null,
  }
}

export function alreadyCreated(task?: DataphinTask | null): boolean {
  if (!task) return false
  return !!task.file_id || !!task.node_id
}

/** 有目录/文件 FileId 进 codeManage 节点；否则进 /dev 首页（裸 codeManage 会 404）。 */
export function buildCreateUrl(
  console: DataphinConsole | null | undefined,
  fileId?: string | number | null,
): string | null {
  const base = (console?.base || '').replace(/\/$/, '')
  if (!base) return null
  const q = new URLSearchParams({
    env: console?.env || 'PROD',
    projectId: String(console?.project_id ?? ''),
    tenantId: String(console?.tenant_id ?? ''),
  })
  const fid = fileId == null || fileId === '' ? '' : String(fileId)
  if (fid && fid !== '0') {
    return `${base}/dev/codeManage/${encodeURIComponent(fid)}?${q.toString()}`
  }
  return `${base}/dev?${q.toString()}`
}

export function expectedReadinessSpec(
  instance: string,
  schema: string,
  table: string,
  mode: string,
  console?: DataphinConsole | null,
): DataphinCreateSpec {
  const root = (console?.readiness_dir || '/readiness').replace(/\/$/, '')
  const spec = {
    task_name: `ods_cdc_${schema}__${table}_${instance}_${mode}`,
    directory: `${root}/${schema}`,
    template_name: TPL_DWD_READINESS,
    schedule_template: DWD_DAY_MODES.has(mode) ? SCHEDULE_READINESS_DAY : SCHEDULE_READINESS,
    params: [
      { Key: 'src_instance', Value: instance, Description: 'Mysql数据库实例名' },
      { Key: 'src_schema', Value: schema, Description: 'Mysql数据库名' },
      { Key: 'src_table', Value: table, Description: 'Mysql源表名' },
      { Key: 'table_mode', Value: mode, Description: 'DWD 表形态' },
      { Key: 'bizdate', Value: BIZDATE_VALUE, Description: '业务日期(天)' },
      { Key: 'bizhour', Value: BIZHOUR_VALUE, Description: '业务小时' },
    ],
    upstreams: [] as string[],
  }
  return { ...spec, create_url: buildCreateUrl(console) }
}

export function formatCreateSnippet(spec: DataphinCreateSpec): string {
  const lines = [
    `任务名: ${spec.task_name}`,
    `目录: ${spec.directory}`,
    `计算模板: ${spec.template_name}`,
    `调度模板: ${spec.schedule_template}`,
    `上游: ${(spec.upstreams || []).join(', ') || '无'}`,
    '参数:',
  ]
  for (const p of spec.params || []) {
    lines.push(`  ${paramKey(p)} = ${paramValue(p)}`)
  }
  return lines.join('\n')
}

export function readinessOf(
  tasks: DataphinTask[],
  inst: string,
  schema: string,
  table: string,
  mode: string,
): DataphinTask | undefined {
  const clean = (value: string | null | undefined) => (value ?? '').trim()
  return tasks.find(
    (t) =>
      t.task_kind === 'dwd_readiness' &&
      clean(t.src_instance) === clean(inst) &&
      clean(t.src_schema) === clean(schema) &&
      clean(t.src_table) === clean(table) &&
      clean(t.table_mode).toLowerCase() === clean(mode).toLowerCase(),
  )
}

export function readinessOpsSyncMessage(out: DataphinReadinessOpsSyncResp): string {
  const status = `已同步 ${out.count} 条当前页就绪状态：已发布 ${out.published}，已暂停 ${out.paused}，未发布 ${out.unpublished}`
  const imported = out.imported ?? 0
  const updated = out.updated ?? 0
  const missing = out.missing ?? 0
  if (!imported && !updated && !missing) return status
  return `已从 Dataphin 导入 ${imported} 条、更新 ${updated} 条、未找到 ${missing} 条。${status}`
}
