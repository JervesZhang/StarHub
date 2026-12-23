import http from '@/api/http'
import type {
  AlertResp,
  ApprovalRequest,
  ApprovalResp,
  AlertRow,
  AuditResp,
  Connector,
  DataphinTask,
  DataphinTaskListResp,
  DataphinCreateUrlResp,
  DataphinSyncResp,
  DataphinReadinessOpsSyncResp,
  DwdStats,
  DwdTable,
  DwdTableCreateBody,
  DwdTableUpdateBody,
  SourceConnectorMode,
  HealthResult,
  Instance,
  InstanceDetail,
  InventoryInstance,
  IngestVolume,
  LoadRecordResp,
  LoadSummary,
  LoginResult,
  MeResult,
  ErpCurrentUser,
  MysqlDatabasesResp,
  MysqlHistoryResp,
  MysqlLatestResp,
  OffsetRow,
  BinlogOffsetRow,
  OnboardTask,
  OnboardTaskResp,
  ReadinessResp,
  SchemaReadinessResp,
  SchemaCreateBody,
  SchemaCreateResult,
  SchemaRow,
  Task,
  Template,
  UserRole,
  PermissionResource,
  RolePermissions,
  RoleRow,
  UserRow,
  WarehouseDatabasesResp,
  WarehouseHistoryResp,
  WarehouseLatestResp,
  WarehouseLayer,
  WarehouseSchemasResp,
  WarehouseTablesResp,
  Job,
  JobListResp,
  JdbcInstance,
  JdbcSource,
  S3Source,
  WarehouseCatalog,
  WarehouseSchemaListResp,
  ParsePathResult,
  ParquetSchemaResult,
  JdbcDescribeResult,
  DoneObservationResp,
  DagRunListResp,
  DagRunDetail,
  HubDag,
  HubDagListResp,
  ClassifyTask,
  ClassifyTaskListResp,
  SqlEngineConfig,
  ConsoleSummary,
  WarehouseJobTable,
  JobOdsTarget,
  JobSchedule,
} from '@/api/types'
import type {
  AlertQuery,
  ApprovalQuery,
  AuditQuery,
  ClassifyQuery,
  ConnectorQuery,
  DoneQuery,
  JobQuery,
  RunQuery,
  TaskQuery,
} from '@/api/query-types'
import { connectorRunState, schemaLanding, schemaRun } from '@/utils/status'
import { previousHourKey } from '@/utils/time'

export type {
  AlertQuery,
  ApprovalQuery,
  AuditQuery,
  ClassifyQuery,
  ConnectorQuery,
  DoneQuery,
  JobQuery,
  ReadinessQuery,
  RunQuery,
  TaskQuery,
} from '@/api/query-types'

export * from '@/api/types'
export { ApiError, apiErrorMessage } from '@/api/http'

function seg(s: string) {
  return encodeURIComponent(s)
}

function withOperatorDisplay<T extends { operator: string; operator_display_name?: string }>(row: T): T {
  return { ...row, operator_display_name: row.operator_display_name || row.operator || '—' }
}

// ── Auth ──────────────────────────────────────────────────────────────────────

export async function login(params: { username: string; password: string }): Promise<LoginResult> {
  const { data } = await http.post<LoginResult>('/api/v1/auth/login', params)
  return data
}

export async function fetchErpCurrentUser(): Promise<ErpCurrentUser> {
  const { data } = await http.post<ErpCurrentUser>('/api/v1/auth/erp/current-user')
  return data
}

export async function fetchMe(): Promise<MeResult> {
  const { data } = await http.get<MeResult>('/api/v1/auth/me')
  return data
}

export async function logout(): Promise<void> {
  await http.post('/api/v1/auth/logout').catch(() => undefined)
}

// ── Health ────────────────────────────────────────────────────────────────────

export async function getHealth(): Promise<HealthResult> {
  const { data } = await http.get<HealthResult>('/health')
  return data
}

// ── Instances ─────────────────────────────────────────────────────────────────

export async function getInstances(): Promise<Instance[]> {
  const { data } = await http.get<Instance[]>('/api/v1/instances')
  return data
}

export async function getInstance(name: string): Promise<InstanceDetail> {
  const { data } = await http.get<InstanceDetail>(`/api/v1/instances/${seg(name)}`)
  return data
}

export async function createInstance(body: {
  name: string
  db_host: string
  db_port: number
  db_user: string
  db_password: string
}): Promise<Instance> {
  const { data } = await http.post<Instance>('/api/v1/instances', body)
  return data
}

export async function updateInstance(
  name: string,
  body: { db_host?: string; db_port?: number; db_user?: string; db_password?: string },
): Promise<Instance> {
  const { data } = await http.put<Instance>(`/api/v1/instances/${seg(name)}`, body)
  return data
}

export async function deleteInstance(name: string): Promise<void> {
  await http.delete(`/api/v1/instances/${seg(name)}`)
}

export async function getSchemas(instance: string): Promise<SchemaRow[]> {
  const { data } = await http.get<SchemaRow[]>(`/api/v1/instances/${seg(instance)}/schemas`)
  return data
}

export async function createTask(inst: string, body: SchemaCreateBody): Promise<SchemaCreateResult> {
  const { data } = await http.post<SchemaCreateResult>(`/api/v1/instances/${seg(inst)}/schemas`, body)
  return data
}

export async function patchTaskTables(
  inst: string,
  schema: string,
  add: string[],
  remove: string[],
  odsTables: DwdTableCreateBody[] = [],
): Promise<{
  tables?: string[]
  source?: string
  queued?: boolean
  onboard_task?: OnboardTask
  queued_tables?: string[]
  ods_created?: number
  ods_tables?: DwdTable[]
}> {
  const { data } = await http.patch(`/api/v1/instances/${seg(inst)}/schemas/${seg(schema)}/tables`, {
    add,
    remove,
    ods_tables: odsTables,
  }, {
    timeout: 120000,
  })
  return data
}

export async function getOnboardTasks(
  inst: string,
  schema: string,
  params?: { status?: string; limit?: number; offset?: number },
): Promise<OnboardTaskResp> {
  const { data } = await http.get<OnboardTaskResp>(
    `/api/v1/instances/${seg(inst)}/schemas/${seg(schema)}/onboard-tasks`,
    { params },
  )
  return { ...data, items: (data.items ?? []).map(withOperatorDisplay) }
}

export async function cancelOnboardTask(
  inst: string,
  schema: string,
  taskId: number,
): Promise<OnboardTask> {
  const { data } = await http.post<OnboardTask>(
    `/api/v1/instances/${seg(inst)}/schemas/${seg(schema)}/onboard-tasks/${taskId}/cancel`,
  )
  return withOperatorDisplay(data)
}

export async function disableTask(inst: string, schema: string): Promise<void> {
  await http.delete(`/api/v1/instances/${seg(inst)}/schemas/${seg(schema)}`)
}

export async function enableTask(
  inst: string,
  schema: string,
  tables: string[],
  odsTables: DwdTableCreateBody[] = [],
  sourceConnectorMode: SourceConnectorMode = 'schema',
): Promise<SchemaCreateResult> {
  const { data } = await http.post<SchemaCreateResult>(
    `/api/v1/instances/${seg(inst)}/schemas/${seg(schema)}/enable`,
    { tables, ods_tables: odsTables, source_connector_mode: sourceConnectorMode },
  )
  return data
}

export async function triggerSnapshot(
  inst: string,
  schema: string,
  tables: string[],
): Promise<{
  queued?: boolean
  onboard_task?: OnboardTask
  queued_tables?: string[]
  tables?: string[]
  error?: string
}> {
  const { data } = await http.post(`/api/v1/instances/${seg(inst)}/schemas/${seg(schema)}/snapshot`, {
    tables,
  })
  return data
}

// ── DWD ───────────────────────────────────────────────────────────────────────

export async function getDwdTables(inst: string, schema: string, table?: string): Promise<DwdTable[]> {
  const { data } = await http.get<DwdTable[]>(`/api/v1/instances/${seg(inst)}/schemas/${seg(schema)}/dwd-tables`, {
    params: { table: table || undefined },
  })
  return data
}

export async function createDwdTable(inst: string, schema: string, body: DwdTableCreateBody): Promise<DwdTable> {
  const { data } = await http.post<DwdTable>(`/api/v1/instances/${seg(inst)}/schemas/${seg(schema)}/dwd-tables`, body)
  return data
}

export async function createDwdTables(
  inst: string,
  schema: string,
  tables: DwdTableCreateBody[],
): Promise<{ created: number; items: DwdTable[] }> {
  const { data } = await http.post<{ created: number; items: DwdTable[] }>(
    `/api/v1/instances/${seg(inst)}/schemas/${seg(schema)}/dwd-tables/batch`,
    { tables },
  )
  return data
}

export async function updateDwdTable(
  inst: string,
  schema: string,
  table: string,
  mode: string,
  body: DwdTableUpdateBody,
): Promise<DwdTable> {
  const { data } = await http.put<DwdTable>(
    `/api/v1/instances/${seg(inst)}/schemas/${seg(schema)}/dwd-tables/${seg(table)}/${seg(mode)}`,
    body,
  )
  return data
}

export async function deleteDwdTable(inst: string, schema: string, table: string, mode: string): Promise<void> {
  await http.delete(`/api/v1/instances/${seg(inst)}/schemas/${seg(schema)}/dwd-tables/${seg(table)}/${seg(mode)}`)
}

// ── Dataphin ──────────────────────────────────────────────────────────────────

export async function getDataphinTasks(params?: {
  instance?: string
  schema?: string
  status?: string
  ops_status?: string
  kind?: string
  limit?: number
  offset?: number
}): Promise<DataphinTaskListResp> {
  const { data } = await http.get<DataphinTaskListResp>('/api/v1/dataphin/tasks', {
    params: {
      instance: params?.instance || undefined,
      schema: params?.schema || undefined,
      status: params?.status || undefined,
      ops_status: params?.ops_status || undefined,
      kind: params?.kind || undefined,
      limit: params?.limit ?? 50,
      offset: params?.offset ?? 0,
    },
  })
  return {
    enabled: !!data.enabled,
    create_enabled: !!data.create_enabled,
    missing_templates: data.missing_templates ?? [],
    count: data.count ?? data.items?.length ?? 0,
    limit: data.limit ?? params?.limit ?? 50,
    offset: data.offset ?? params?.offset ?? 0,
    items: (data.items ?? []).map(withOperatorDisplay),
    console: data.console ?? null,
  }
}

/** 库级任务；后端在 instance+schema 时附带该实例 schema_ingestion。 */
export async function getDataphinTasksForSchema(
  instance: string,
  schema: string,
  extra?: { status?: string; kind?: string; limit?: number },
): Promise<DataphinTaskListResp> {
  return getDataphinTasks({
    instance,
    schema,
    status: extra?.status,
    kind: extra?.kind,
    limit: extra?.limit ?? 200,
    offset: 0,
  })
}

export async function getDataphinCreateUrl(directory: string): Promise<DataphinCreateUrlResp> {
  const { data } = await http.get<DataphinCreateUrlResp>('/api/v1/dataphin/create-url', {
    params: { directory },
  })
  return {
    directory: data.directory,
    directory_file_id: data.directory_file_id ?? null,
    create_url: data.create_url ?? null,
  }
}

export async function syncDataphinTaskOps(taskId: number): Promise<DataphinTask> {
  const { data } = await http.post<DataphinTask>(`/api/v1/dataphin/tasks/${taskId}/sync-ops`)
  return withOperatorDisplay(data)
}

/** 已发布/暂停节点入队重新提交发布（返回 pending）；未发布节点补发待发布记录。 */
export async function publishDataphinTask(taskId: number): Promise<DataphinTask> {
  const { data } = await http.post<DataphinTask>(`/api/v1/dataphin/tasks/${taskId}/publish`)
  return withOperatorDisplay(data)
}

export async function offlineDataphinTask(taskId: number): Promise<DataphinTask> {
  const { data } = await http.post<DataphinTask>(`/api/v1/dataphin/tasks/${taskId}/offline`)
  return withOperatorDisplay(data)
}

export async function offlineDataphinReadiness(body: {
  instance: string
  schema_name: string
  table: string
  mode: string
}): Promise<DataphinTask | { ok: boolean; offline?: boolean }> {
  const { data } = await http.post<DataphinTask | { ok: boolean; offline?: boolean }>(
    '/api/v1/dataphin/readiness/offline',
    body,
  )
  return 'operator' in data ? withOperatorDisplay(data) : data
}

export async function publishDataphinReadiness(body: {
  instance: string
  schema_name: string
  table: string
  mode: string
}): Promise<DataphinTask> {
  const { data } = await http.post<DataphinTask>('/api/v1/dataphin/readiness/publish', body)
  return withOperatorDisplay(data)
}

export async function syncDataphinReadinessOps(body: {
  instance: string
  schema_name: string
  tables?: { table: string; mode: string }[]
}): Promise<DataphinReadinessOpsSyncResp> {
  const { data } = await http.post<DataphinReadinessOpsSyncResp>(
    '/api/v1/dataphin/readiness/sync-ops',
    body,
    { timeout: 300000 },
  )
  return data
}

export async function syncDataphinPipelineOps(body: {
  instance: string
  schema_name: string
}): Promise<{
  instance: string
  schema: string
  count: number
  published: number
  paused: number
  unpublished: number
}> {
  const { data } = await http.post<{
    instance: string
    schema: string
    count: number
    published: number
    paused: number
    unpublished: number
  }>('/api/v1/dataphin/tasks/sync-ops', body)
  return data
}

export async function syncDataphinTasks(body?: {
  instance?: string
  schema_name?: string
  dry_run?: boolean
  include_readiness?: boolean
  enqueue_missing?: boolean
}): Promise<DataphinSyncResp> {
  const { data } = await http.post<DataphinSyncResp>(
    '/api/v1/dataphin/tasks/sync',
    {
      instance: body?.instance || undefined,
      schema_name: body?.schema_name || undefined,
      dry_run: !!body?.dry_run,
      include_readiness: body?.include_readiness ?? true,
      enqueue_missing: !!body?.enqueue_missing,
    },
    { timeout: 300000 },
  )
  return data
}

/** failed / cancelled 任务复位 pending，等待后台按计算模板创建-提交-发布。 */
export async function retryDataphinTask(taskId: number): Promise<DataphinTask> {
  const { data } = await http.post<DataphinTask>(`/api/v1/dataphin/tasks/${taskId}/retry`)
  return withOperatorDisplay(data)
}

/** 入队创建或重新发布 DWD 就绪任务（复用 FileId，不删节点）。 */
export async function createDataphinReadiness(body: {
  instance: string
  schema_name: string
  table: string
  mode: string
}): Promise<DataphinTask> {
  const { data } = await http.post<DataphinTask>('/api/v1/dataphin/readiness/create', body)
  return withOperatorDisplay(data)
}

// ── Connectors ────────────────────────────────────────────────────────────────

export async function getConnectors(query?: ConnectorQuery): Promise<Connector[]> {
  const { data } = await http.get<Connector[]>('/api/v1/connectors', {
    params: {
      instance: query?.inst || undefined,
      schema: query?.schema || undefined,
      role: query?.role && query.role !== 'all' ? query.role : undefined,
    },
  })
  let rows = data
  if (query?.q) {
    const q = query.q.toLowerCase()
    rows = rows.filter((c) =>
      `${c.name}${c.instance_name}${c.schema_name || ''}`.toLowerCase().includes(q),
    )
  }
  return rows
}

export async function getConnector(name: string): Promise<Connector> {
  const { data } = await http.get<Connector>(`/api/v1/connectors/${encodeURIComponent(name)}`)
  return data
}

export async function connectorAction(
  name: string,
  action: 'stop' | 'pause' | 'resume' | 'restart',
): Promise<Connector> {
  const { data } = await http.post<Connector>(`/api/v1/connectors/${encodeURIComponent(name)}/${action}`, null, {
    timeout: action === 'stop' ? 180000 : 60000,
  })
  return data
}

export async function updateConnectorConfig(name: string, config: Record<string, unknown>): Promise<Connector> {
  const { data } = await http.put<Connector>(`/api/v1/connectors/${encodeURIComponent(name)}/config`, { config })
  return data
}

export async function deleteConnector(name: string): Promise<void> {
  await http.delete(`/api/v1/connectors/${encodeURIComponent(name)}`)
}

export async function refreshConnectors(): Promise<{ refreshed: number }> {
  const { data } = await http.post<{ refreshed: number }>('/api/v1/status/connectors/refresh')
  return data
}

// ── Status ────────────────────────────────────────────────────────────────────

export async function getInventory(params?: {
  instance?: string
  schema?: string
  biz_hour_key?: string
  include_config?: boolean
}): Promise<InventoryInstance[]> {
  const { data } = await http.get<InventoryInstance[]>('/api/v1/status/inventory', { params })
  return data
}

export async function getInventoryPreferHour(params?: {
  instance?: string
  schema?: string
  biz_hour_key?: string
  include_config?: boolean
}): Promise<InventoryInstance[]> {
  if (!params?.biz_hour_key) return getInventory(params)
  try {
    return await getInventory(params)
  } catch {
    const { biz_hour_key: _hour, ...rest } = params
    return getInventory(rest)
  }
}

export async function getReadiness(params: {
  biz_hour_key?: string
  from_hour?: string
  to_hour?: string
  instance?: string
  schema?: string
  table?: string
  landing_ready?: boolean
  is_ready?: boolean
}): Promise<ReadinessResp> {
  const { data } = await http.get<ReadinessResp>('/api/v1/status/readiness', { params })
  return data
}

export async function getSchemaReadiness(params: {
  biz_hour_key?: string
  from_hour?: string
  to_hour?: string
  instance?: string
  is_ready?: boolean
}): Promise<SchemaReadinessResp> {
  const { data } = await http.get<SchemaReadinessResp>('/api/v1/status/schema-readiness', {
    params,
  })
  return data
}

export async function evaluateReadiness(params?: {
  biz_hour_key?: string
  instance?: string
  schema?: string
  table?: string
}): Promise<unknown> {
  const { data } = await http.post('/api/v1/status/readiness/evaluate', null, { params })
  return data
}

export async function getOffsets(params: {
  instance: string
  schema?: string
  table?: string
  kind?: 'schema_sink'
  from?: string
  to?: string
  limit?: number
}): Promise<OffsetRow[]> {
  const { data } = await http.get<OffsetRow[]>('/api/v1/status/offsets', { params })
  return data
}

export async function collectOffsets(): Promise<{ collected: number }> {
  const { data } = await http.post<{ collected: number }>('/api/v1/status/offsets/collect')
  return data
}

export async function getBinlogOffsets(params: {
  instance: string
  schema: string
  role?: string
  from?: string
  to?: string
  limit?: number
}): Promise<BinlogOffsetRow[]> {
  const { data } = await http.get<BinlogOffsetRow[]>('/api/v1/status/binlog-offsets', {
    params: {
      instance: params.instance,
      schema: params.schema,
      role: params.role || undefined,
      from: params.from,
      to: params.to,
      limit: params.limit,
    },
  })
  return data
}

export async function collectBinlogOffsets(): Promise<{ collected: number }> {
  const { data } = await http.post<{ collected: number }>('/api/v1/status/binlog-offsets/collect')
  return data
}

export async function getLoadRecords(params: {
  instance?: string
  schema?: string
  table?: string
  layer?: string
  biz_hour_key?: string
  from_hour?: string
  to_hour?: string
  status?: string
  limit?: number
  offset?: number
}): Promise<LoadRecordResp> {
  const { data } = await http.get<LoadRecordResp>('/api/v1/status/load-records', { params })
  return data
}

export async function getLoadSummary(params?: {
  biz_hour_key?: string
  instance?: string
  schema?: string
}): Promise<LoadSummary> {
  const { data } = await http.get<LoadSummary>('/api/v1/status/load-summary', { params })
  return data
}

export async function getIngestVolume(params: {
  from_hour: string
  to_hour: string
  instance?: string
  schema?: string
  table?: string
}): Promise<IngestVolume> {
  const { data } = await http.get<IngestVolume>('/api/v1/status/ingest-volume', {
    params: {
      from_hour: params.from_hour,
      to_hour: params.to_hour,
      instance: params.instance || undefined,
      schema: params.instance && params.schema ? params.schema : undefined,
      table: params.instance && params.schema && params.table ? params.table : undefined,
    },
  })
  return data
}

export async function getDwdStats(params?: {
  instance?: string
  schema?: string
}): Promise<DwdStats> {
  const { data } = await http.get<DwdStats>('/api/v1/status/dwd-stats', { params })
  return data
}

export async function deleteLoadRecord(
  inst: string,
  schema: string,
  table: string,
  layer: string,
  bizHourKey: string,
): Promise<{ deleted: string }> {
  const { data } = await http.delete<{ deleted: string }>(
    `/api/v1/status/load-records/${seg(inst)}/${seg(schema)}/${seg(table)}/${seg(layer)}/${seg(bizHourKey)}`,
  )
  return data
}

// ── Schema ────────────────────────────────────────────────────────────────────

export async function getMysqlDatabases(instance: string): Promise<MysqlDatabasesResp> {
  const { data } = await http.get<MysqlDatabasesResp>('/api/v1/schema/mysql/databases', {
    params: { instance },
  })
  return data
}

export async function getWarehouseDatabases(): Promise<WarehouseDatabasesResp> {
  const { data } = await http.get<WarehouseDatabasesResp>('/api/v1/schema/warehouse/databases')
  return data
}

export async function getWarehouseSchemas(params: {
  instance: string
}): Promise<WarehouseSchemasResp> {
  const { data } = await http.get<WarehouseSchemasResp>('/api/v1/schema/warehouse/schemas', {
    params: { instance: params.instance },
  })
  return data
}

export async function getWarehouseTables(params: {
  instance: string
  schema: string
  layer?: WarehouseLayer
}): Promise<WarehouseTablesResp> {
  const { data } = await http.get<WarehouseTablesResp>('/api/v1/schema/warehouse/tables', {
    params: {
      instance: params.instance,
      schema: params.schema,
      layer: params.layer,
    },
  })
  return data
}

export async function getMysqlLatest(params: {
  instance: string
  schema?: string
  table?: string
  source?: boolean
  include_columns?: boolean
  onboarded_only?: boolean
}): Promise<MysqlLatestResp> {
  const { data } = await http.get<MysqlLatestResp>('/api/v1/schema/mysql/latest', {
    params: {
      instance: params.instance,
      schema: params.schema,
      table: params.table,
      source: params.source,
      include_columns: params.include_columns,
      onboarded_only: params.onboarded_only,
    },
  })
  return data
}

export async function getMysqlHistory(params: {
  instance: string
  schema?: string
  table?: string
  ddl_type?: string
  evolved?: boolean
  from?: string
  to?: string
  limit?: number
  offset?: number
}): Promise<MysqlHistoryResp> {
  const { data } = await http.get<MysqlHistoryResp>('/api/v1/schema/mysql/history', { params })
  return data
}

export async function getWarehouseLatest(params: {
  layer: WarehouseLayer
  instance: string
  schema: string
  table?: string
  mode?: string
  include_columns?: boolean
}): Promise<WarehouseLatestResp> {
  const { data } = await http.get<WarehouseLatestResp>(`/api/v1/schema/warehouse/${seg(params.layer)}/latest`, {
    params: {
      instance: params.instance,
      schema: params.schema,
      table: params.table,
      mode: params.mode,
      include_columns: params.include_columns,
    },
  })
  return data
}

export async function getWarehouseHistory(params: {
  layer: WarehouseLayer
  instance: string
  schema: string
  table?: string
  evolved_only?: boolean
  from?: string
  to?: string
  limit?: number
  offset?: number
}): Promise<WarehouseHistoryResp> {
  const { data } = await http.get<WarehouseHistoryResp>(`/api/v1/schema/warehouse/${seg(params.layer)}/history`, {
    params: {
      instance: params.instance,
      schema: params.schema,
      table: params.table,
      evolved_only: params.evolved_only,
      from: params.from,
      to: params.to,
      limit: params.limit,
      offset: params.offset,
    },
  })
  return data
}

// ── Templates ─────────────────────────────────────────────────────────────────

export async function getTemplates(): Promise<Template[]> {
  const { data } = await http.get<Template[]>('/api/v1/templates')
  return data
}

export async function getTemplate(name: string): Promise<Template> {
  const { data } = await http.get<Template>(`/api/v1/templates/${seg(name)}`)
  return data
}

export async function createTemplate(body: {
  name: string
  role: string
  name_pattern?: string
  config: Record<string, unknown>
  remark?: string
}): Promise<Template> {
  const { data } = await http.post<Template>('/api/v1/templates', body)
  return data
}

export async function updateTemplate(
  name: string,
  body: {
    role?: string
    name_pattern?: string
    config?: Record<string, unknown>
    remark?: string
  },
): Promise<Template> {
  const { data } = await http.put<Template>(`/api/v1/templates/${seg(name)}`, body)
  return data
}

export async function deleteTemplate(name: string): Promise<void> {
  await http.delete(`/api/v1/templates/${seg(name)}`)
}

// ── Alerts ────────────────────────────────────────────────────────────────────

export async function getAlerts(query?: AlertQuery): Promise<AlertResp> {
  const { data } = await http.get<AlertResp>('/api/v1/alerts', {
    params: {
      keyword: query?.keyword || undefined,
      level: query?.level || undefined,
      delivery_status: query?.delivery_status || undefined,
      start_at: query?.start_at || undefined,
      end_at: query?.end_at || undefined,
      limit: query?.limit ?? 20,
      offset: query?.offset ?? 0,
    },
  })
  return data
}

export async function getAlert(id: number): Promise<AlertRow> {
  const { data } = await http.get<AlertRow>(`/api/v1/alerts/${id}`)
  return data
}

// ── Audit ─────────────────────────────────────────────────────────────────────

export async function getAudit(query?: AuditQuery): Promise<AuditResp> {
  const { data } = await http.get<AuditResp>('/api/v1/audit', {
    params: {
      action: query?.action || undefined,
      target: query?.target || undefined,
      operator: query?.operator || undefined,
      from: query?.from || undefined,
      to: query?.to || undefined,
      limit: query?.limit ?? 100,
      offset: query?.offset ?? 0,
    },
  })
  return { ...data, items: (data.items ?? []).map(withOperatorDisplay) }
}


export async function getMyPermissions(): Promise<RolePermissions> {
  const { data } = await http.get<RolePermissions>('/api/v1/permissions/me')
  return data
}

export async function getRolePermissions(role: string = 'user'): Promise<RolePermissions> {
  const { data } = await http.get<RolePermissions>('/api/v1/permissions/resources', { params: { role } })
  return data
}

export async function updateRolePermissions(
  role: string,
  permissions: Pick<PermissionResource, 'resource_key' | 'visible' | 'requires_approval'>[],
): Promise<RolePermissions> {
  const { data } = await http.put<RolePermissions>(`/api/v1/permissions/roles/${role}`, { permissions })
  return data
}

// ── RBAC / Approvals ─────────────────────────────────────────────────────────

export async function getApprovals(query?: ApprovalQuery): Promise<ApprovalResp> {
  const { data } = await http.get<ApprovalResp>('/api/v1/approvals', {
    params: {
      status: query?.status || undefined,
      requester: query?.requester || undefined,
      limit: query?.limit ?? 50,
      offset: query?.offset ?? 0,
    },
  })
  return data
}

export async function getApproval(id: number): Promise<ApprovalRequest> {
  const { data } = await http.get<ApprovalRequest>(`/api/v1/approvals/${id}`)
  return data
}

export async function approveRequest(id: number, comment = ''): Promise<ApprovalRequest> {
  const { data } = await http.post<ApprovalRequest>(`/api/v1/approvals/${id}/approve`, { comment }, {
    // Composite onboarding may create connectors, enqueue snapshots and persist ODS plans.
    // Keep the initiating request open; the backend heartbeat independently renews the execution lease.
    timeout: 960000,
  })
  return data
}

export async function rejectRequest(id: number, comment = ''): Promise<ApprovalRequest> {
  const { data } = await http.post<ApprovalRequest>(`/api/v1/approvals/${id}/reject`, { comment })
  return data
}

export async function getRoles(): Promise<RoleRow[]> {
  const { data } = await http.get<RoleRow[]>('/api/v1/roles')
  return data
}

export async function createRole(body: { role_key: string; name: string; description: string }): Promise<RoleRow> {
  const { data } = await http.post<RoleRow>('/api/v1/roles', body)
  return data
}

export async function updateRole(
  roleKey: string,
  body: { name: string; description: string },
): Promise<RoleRow> {
  const { data } = await http.put<RoleRow>(`/api/v1/roles/${seg(roleKey)}`, body)
  return data
}

export async function deleteRole(roleKey: string): Promise<{ ok: boolean; role_key: string }> {
  const { data } = await http.delete<{ ok: boolean; role_key: string }>(`/api/v1/roles/${seg(roleKey)}`)
  return data
}

export async function getUsers(): Promise<UserRow[]> {
  const { data } = await http.get<UserRow[]>('/api/v1/users')
  return data
}

export async function updateUserRole(username: string, role: UserRole): Promise<UserRow> {
  const { data } = await http.patch<UserRow>(`/api/v1/users/${seg(username)}/role`, { role })
  return data
}

// ── Assembled tasks ───────────────────────────────────────────────────────────

export async function getTasks(query?: TaskQuery, tz = 'Asia/Shanghai'): Promise<Task[]> {
  const hour = query?.biz_hour_key || previousHourKey(tz)
  const inv = await getInventoryPreferHour({
    instance: query?.inst || undefined,
    biz_hour_key: hour,
  })
  const tasks: Task[] = []
  for (const inst of inv) {
    const sinkFail = inst.schema_sink.some((c) => connectorRunState(c) === 'FAILED')
    for (const sch of inst.schemas) {
      tasks.push({
        instance: inst.instance,
        schema: sch.schema_name,
        sid: sch.source_server_id ?? sch.server_id,
        n: sch.tables.filter((t) => t.enabled).length,
        enabled: sch.enabled,
        run: schemaRun(sch),
        landing: schemaLanding(sch),
        created: sch.created_at,
        updated: sch.updated_at,
        createdBy: sch.created_by_display_name || sch.created_by || '—',
        updatedBy: sch.updated_by_display_name || sch.updated_by || '—',
        connectorsHealthy: sch.connectors_healthy,
        healthNotes: sch.health_notes,
        schemaSinkFail: sinkFail,
        sourceMode: sch.source_connector_mode,
        sourceConnectorName: sch.source_connector_name,
      })
    }
  }
  let rows = tasks
  if (query?.q) {
    const q = query.q.toLowerCase()
    rows = rows.filter((t) => `${t.schema} ${t.instance}`.toLowerCase().includes(q))
  }
  if (query?.run) rows = rows.filter((t) => t.run === query.run)
  if (query?.unready) rows = rows.filter((t) => t.enabled && t.landing !== '已落地')
  return rows
}

function asItems<T>(data: T[] | { items?: T[] } | null | undefined): T[] {
  if (Array.isArray(data)) return data
  return data?.items ?? []
}

// ── Jobs ──────────────────────────────────────────────────────────────────────

export async function getJobs(query?: JobQuery): Promise<Job[]> {
  const { data } = await http.get<Job[] | JobListResp>('/api/v1/jobs', {
    params: {
      q: query?.q || undefined,
      ingest_type: query?.ingest_type || undefined,
      source_ref: query?.source_ref || undefined,
      run_status: query?.run_status || undefined,
      missing_done: query?.missing_done || undefined,
      limit: query?.limit,
      offset: query?.offset,
    },
  })
  return asItems(data)
}

export async function getJob(jobId: string): Promise<Job> {
  const { data } = await http.get<Job>(`/api/v1/jobs/${seg(jobId)}`)
  return data
}

export async function createJob(body: Record<string, unknown>): Promise<Job> {
  const { data } = await http.post<Job>('/api/v1/jobs', body, { timeout: 120000 })
  return data
}

export async function updateJob(jobId: string, body: Record<string, unknown>): Promise<Job> {
  const { data } = await http.put<Job>(`/api/v1/jobs/${seg(jobId)}`, body)
  return data
}

export async function disableJob(jobId: string): Promise<void> {
  await http.post(`/api/v1/jobs/${seg(jobId)}/disable`)
}

export async function enableJob(
  jobId: string,
  body?: { tables?: string[]; source_connector_mode?: string; ods_targets?: unknown },
): Promise<Job> {
  const { data } = await http.post<Job>(`/api/v1/jobs/${seg(jobId)}/enable`, body ?? {})
  return data
}

export async function patchJobTables(
  jobId: string,
  body: { add?: string[]; remove?: string[]; ods_tables?: unknown[] },
): Promise<unknown> {
  const { data } = await http.patch(`/api/v1/jobs/${seg(jobId)}/tables`, body, { timeout: 120000 })
  return data
}

export async function snapshotJob(jobId: string, tables: string[]): Promise<unknown> {
  const { data } = await http.post(`/api/v1/jobs/${seg(jobId)}/snapshot`, { tables })
  return data
}

export async function getJobOnboardTasks(
  jobId: string,
  params?: { status?: string; limit?: number; offset?: number },
): Promise<OnboardTaskResp> {
  const { data } = await http.get<OnboardTaskResp>(`/api/v1/jobs/${seg(jobId)}/onboard-tasks`, { params })
  return { ...data, items: (data.items ?? []).map(withOperatorDisplay) }
}

export async function cancelJobOnboardTask(jobId: string, taskId: number): Promise<OnboardTask> {
  const { data } = await http.post<OnboardTask>(`/api/v1/jobs/${seg(jobId)}/onboard-tasks/${taskId}/cancel`)
  return withOperatorDisplay(data)
}

export async function extractJob(jobId: string, partitionKey: string): Promise<unknown> {
  const { data } = await http.post(`/api/v1/jobs/${seg(jobId)}/extract`, { partition_key: partitionKey })
  return data
}

export async function updateJobOdsTarget(jobId: string, body: Partial<JobOdsTarget>): Promise<Job> {
  const { data } = await http.put<Job>(`/api/v1/jobs/${seg(jobId)}/ods-target`, body)
  return data
}

export async function updateJobSchedule(
  jobId: string,
  body: { run_at?: string; retries_by_kind?: JobSchedule['retries_by_kind'] },
): Promise<Job> {
  const { data } = await http.put<Job>(`/api/v1/jobs/${seg(jobId)}/schedule`, body)
  return data
}

export async function getJobSchema(jobId: string): Promise<{ columns?: Job['registered_schema']; items?: Job['registered_schema'] }> {
  const { data } = await http.get(`/api/v1/jobs/${seg(jobId)}/schema`)
  return data
}

export async function getJobSchemaHistory(jobId: string): Promise<unknown> {
  const { data } = await http.get(`/api/v1/jobs/${seg(jobId)}/schema/history`)
  return data
}

// ── JDBC / S3 sources ─────────────────────────────────────────────────────────

export async function getJdbcInstances(): Promise<JdbcInstance[]> {
  const { data } = await http.get<JdbcInstance[] | { items?: JdbcInstance[] }>('/api/v1/jdbc-instances')
  return asItems(data)
}

export async function createJdbcInstance(body: {
  name: string
  engine: string
  host: string
  port: number
}): Promise<JdbcInstance> {
  const { data } = await http.post<JdbcInstance>('/api/v1/jdbc-instances', body)
  return data
}

export async function updateJdbcInstance(
  name: string,
  body: { engine?: string; host?: string; port?: number },
): Promise<JdbcInstance> {
  const { data } = await http.put<JdbcInstance>(`/api/v1/jdbc-instances/${seg(name)}`, body)
  return data
}

export async function deleteJdbcInstance(name: string): Promise<void> {
  await http.delete(`/api/v1/jdbc-instances/${seg(name)}`)
}

export async function getJdbcSources(): Promise<JdbcSource[]> {
  const { data } = await http.get<JdbcSource[] | { items?: JdbcSource[] }>('/api/v1/jdbc-sources')
  return asItems(data)
}

export async function createJdbcSource(body: {
  name: string
  instance: string
  database: string
  user: string
  password: string
}): Promise<JdbcSource> {
  const { data } = await http.post<JdbcSource>('/api/v1/jdbc-sources', body)
  return data
}

export async function updateJdbcSource(
  name: string,
  body: { instance?: string; database?: string; user?: string; password?: string },
): Promise<JdbcSource> {
  const { data } = await http.put<JdbcSource>(`/api/v1/jdbc-sources/${seg(name)}`, body)
  return data
}

export async function deleteJdbcSource(name: string): Promise<void> {
  await http.delete(`/api/v1/jdbc-sources/${seg(name)}`)
}

export async function probeJdbcSource(name: string): Promise<unknown> {
  const { data } = await http.post(`/api/v1/jdbc-sources/${seg(name)}/probe`)
  return data
}

export async function describeJdbcSource(
  name: string,
  body: Record<string, unknown>,
): Promise<JdbcDescribeResult> {
  const { data } = await http.post<JdbcDescribeResult>(`/api/v1/jdbc-sources/${seg(name)}/describe`, body, {
    timeout: 120000,
  })
  return data
}

export async function validateJdbcSource(name: string, body: Record<string, unknown>): Promise<unknown> {
  const { data } = await http.post(`/api/v1/jdbc-sources/${seg(name)}/validate`, body, { timeout: 120000 })
  return data
}

export async function getJdbcSourceTables(name: string, schema?: string): Promise<string[]> {
  const { data } = await http.get<string[] | { items?: { table_name?: string; name?: string }[] | string[] }>(
    `/api/v1/jdbc-sources/${seg(name)}/tables`,
    { params: { schema: schema || undefined } },
  )
  if (Array.isArray(data)) return data.map((x) => (typeof x === 'string' ? x : String(x)))
  const items = data.items ?? []
  return items.map((x) => (typeof x === 'string' ? x : x.table_name || x.name || '')).filter(Boolean)
}

export async function getS3Sources(): Promise<S3Source[]> {
  const { data } = await http.get<S3Source[] | { items?: S3Source[] }>('/api/v1/s3-sources')
  return asItems(data)
}

export async function createS3Source(body: Record<string, unknown>): Promise<S3Source> {
  const { data } = await http.post<S3Source>('/api/v1/s3-sources', body)
  return data
}

export async function updateS3Source(name: string, body: Record<string, unknown>): Promise<S3Source> {
  const { data } = await http.put<S3Source>(`/api/v1/s3-sources/${seg(name)}`, body)
  return data
}

export async function deleteS3Source(name: string): Promise<void> {
  await http.delete(`/api/v1/s3-sources/${seg(name)}`)
}

export async function probeS3Source(name: string): Promise<unknown> {
  const { data } = await http.post(`/api/v1/s3-sources/${seg(name)}/probe`)
  return data
}

export async function parseS3Path(name: string, path: string): Promise<ParsePathResult> {
  const { data } = await http.post<ParsePathResult>(`/api/v1/s3-sources/${seg(name)}/parse-path`, { path })
  return data
}

export async function parseParquetSchema(name: string, path: string): Promise<ParquetSchemaResult> {
  const { data } = await http.post<ParquetSchemaResult>(
    `/api/v1/s3-sources/${seg(name)}/parquet-schema`,
    { path },
    { timeout: 120000 },
  )
  return data
}

// ── Warehouse catalog / jobs schema ───────────────────────────────────────────

export async function getWarehouseCatalog(): Promise<WarehouseCatalog> {
  const { data } = await http.get<WarehouseCatalog>('/api/v1/schema/warehouse/catalog')
  return data
}

export async function getWarehouseSchemaList(): Promise<string[]> {
  const { data } = await http.get<WarehouseSchemaListResp | string[]>('/api/v1/schema/warehouse/schemas')
  if (Array.isArray(data)) return data
  if (Array.isArray(data.schemas)) return data.schemas
  const items = data.items ?? []
  return items.map((x) => (typeof x === 'string' ? x : x.schema_name || x.name || '')).filter(Boolean)
}

export async function getWarehouseJobs(params?: {
  ingest_type?: string
  job_id?: string
  include_columns?: boolean
}): Promise<WarehouseJobTable[]> {
  const { data } = await http.get<WarehouseJobTable[] | { items?: WarehouseJobTable[] }>(
    '/api/v1/schema/warehouse/jobs',
    { params },
  )
  return asItems(data)
}

// ── Done / runs / console ─────────────────────────────────────────────────────

export async function getDoneObservations(query?: DoneQuery): Promise<DoneObservationResp> {
  const { data } = await http.get<DoneObservationResp | DoneObservationResp['items']>('/api/v1/status/done', {
    params: query,
    timeout: 120000,
  })
  if (Array.isArray(data)) return { items: data, count: data.length }
  return { ...data, items: data.items ?? [] }
}

export async function refreshDoneObservations(query?: DoneQuery): Promise<unknown> {
  const { data } = await http.post('/api/v1/status/done/refresh', null, { params: query, timeout: 120000 })
  return data
}

export async function evaluateSchemaReadiness(params?: {
  biz_hour_key?: string
  instance?: string
}): Promise<unknown> {
  const { data } = await http.post('/api/v1/status/schema-readiness/evaluate', null, { params })
  return data
}

export async function getConsoleSummary(): Promise<ConsoleSummary> {
  const { data } = await http.get<ConsoleSummary>('/api/v1/status/console-summary')
  return data
}

export async function getDags(jobId?: string): Promise<HubDag[]> {
  const { data } = await http.get<HubDag[] | HubDagListResp>('/api/v1/dags', {
    params: { job_id: jobId || undefined },
  })
  return asItems(data)
}

export async function getRuns(query?: RunQuery): Promise<DagRunListResp> {
  const { data } = await http.get<DagRunListResp | DagRunListResp['items']>('/api/v1/runs', { params: query })
  if (Array.isArray(data)) return { items: data, count: data.length }
  return { ...data, items: data.items ?? [] }
}

export async function getRunDetail(dagId: string, runId: string): Promise<DagRunDetail> {
  const { data } = await http.get<DagRunDetail>(`/api/v1/runs/${seg(dagId)}/${seg(runId)}`)
  return data
}

// ── Classify / SQL engine ─────────────────────────────────────────────────────

export async function getClassifyTasks(query?: ClassifyQuery): Promise<ClassifyTask[]> {
  const { data } = await http.get<ClassifyTask[] | ClassifyTaskListResp>('/api/v1/classify/tasks', { params: query })
  return asItems(data)
}

export async function getClassifyTask(taskId: string): Promise<ClassifyTask> {
  const { data } = await http.get<ClassifyTask>(`/api/v1/classify/tasks/${seg(taskId)}`)
  return data
}

export async function saveClassifyTask(taskId: string, body: Record<string, unknown>): Promise<ClassifyTask> {
  const { data } = await http.put<ClassifyTask>(`/api/v1/classify/tasks/${seg(taskId)}`, body)
  return data
}

export async function submitClassifyTask(taskId: string, body?: Record<string, unknown>): Promise<ClassifyTask> {
  const { data } = await http.post<ClassifyTask>(`/api/v1/classify/tasks/${seg(taskId)}/submit`, body ?? {})
  return data
}

export async function getSqlEngine(): Promise<SqlEngineConfig> {
  const { data } = await http.get<SqlEngineConfig>('/api/v1/sql-engine')
  return data
}

export async function saveSqlEngine(body: {
  engine_type?: string
  workspace_url: string
  warehouse_id: string
  token?: string
}): Promise<SqlEngineConfig> {
  const { data } = await http.put<SqlEngineConfig>('/api/v1/sql-engine', body)
  return data
}

export async function probeSqlEngine(): Promise<unknown> {
  const { data } = await http.post('/api/v1/sql-engine/probe')
  return data
}
