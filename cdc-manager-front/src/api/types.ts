export type UserRole = string
export type ResourceType = 'module' | 'menu' | 'tab' | 'button' | 'action'

export interface PermissionResource {
  resource_key: string
  name: string
  resource_type: ResourceType
  parent_key: string | null
  group_key: string | null
  action_key: string | null
  inherit_parent_visibility: boolean
  sort_order: number
  description: string
  http_method: string | null
  path_pattern: string | null
  default_visible: boolean
  default_requires_approval: boolean
  approval_configurable: boolean
  visibility_configurable: boolean
  visible: boolean
  requires_approval: boolean
  configured_visible: boolean | null
  configured_requires_approval: boolean | null
}

export interface RoleRow {
  id: number
  role_key: string
  name: string
  description: string
  builtin: boolean
  user_count: number
  created_at: string | null
  updated_at: string | null
}

export interface RolePermissions {
  role: string
  resources: PermissionResource[]
}

export type ConnectorRole = 'source' | 'source_instance' | 'sink' | 'schema_sink' | 'source_init'
export type SourceConnectorMode = 'schema' | 'instance'
export type DwdTableMode = 'cur' | 'chain' | 'hi' | 'di' | 'hf' | 'df'
export type LoadLayer = 'stg' | 'ods' | 'dwd_cur' | 'dwd_chain' | 'dwd_hi' | 'dwd_di' | 'dwd_hf' | 'dwd_df'
export type LoadStatus = 'ok' | 'failed' | 'skipped'
/** stg 仅存量仓内表；新链路默认 ods */
export type WarehouseLayer = 'stg' | 'ods' | 'dwd'

export interface LoginResult {
  token: string
  user: { username: string; display_name: string; role: UserRole }
}

export interface ErpCurrentUser {
  username: string
  display_name: string
  email: string
  member_code: string
  role: UserRole
}

export interface MeResult {
  username: string
  display_name: string
  email?: string
  member_code?: string
  role: UserRole
}

export interface UserRow {
  username: string
  display_name: string
  email: string
  member_code: string
  role: UserRole
  enabled: boolean
  created_at: string | null
  updated_at: string | null
}

export type ApprovalStatus = 'pending' | 'executing' | 'approved' | 'rejected' | 'failed'

export interface ApprovalRequest {
  id: number
  status: ApprovalStatus
  operation: string
  resource_key?: string | null
  target: string
  requester: string
  requester_display: string
  reviewer: string | null
  reviewer_display_name?: string
  review_comment: string | null
  request_method: string
  request_path: string
  query_string: string
  request_body: unknown
  result: unknown
  error_message: string | null
  requested_at: string | null
  reviewed_at: string | null
  executed_at: string | null
}

export interface ApprovalResp {
  items: ApprovalRequest[]
  count: number
  total: number
  pending: number
}

export interface HealthResult {
  status: string
  timezone: string
  starrocks_db?: string
}

export interface Instance {
  name: string
  topic_prefix: string
  db_host: string
  db_port: number
  db_user: string
  created_by: string
  created_by_display_name?: string
  updated_by: string
  updated_by_display_name?: string
  created_at: string | null
  updated_at: string | null
  instance_source_server_id: number | null
}

export interface SchemaRow {
  instance_name: string
  schema_name: string
  server_id: number
  init_server_id: number
  enabled: boolean
  source_connector_mode: SourceConnectorMode
  created_by: string
  created_by_display_name?: string
  updated_by: string
  updated_by_display_name?: string
  created_at: string | null
  updated_at: string | null
}

export interface TableRow {
  instance_name: string
  schema_name: string
  table_name: string
  enabled: boolean
  created_at: string | null
  updated_at: string | null
}

export interface InstanceDetail extends Instance {
  schemas: SchemaRow[]
  tables: TableRow[]
}

export interface ConnectorStatus {
  connector_name: string
  connector_state: string
  healthy: boolean
  tasks: unknown
  worker_id: string | null
  error_trace: string | null
  http_error: string | null
  checked_at: string | null
  operational_state?: string
  allowed_actions?: string[]
}

export interface Connector {
  name: string
  role: ConnectorRole
  instance_name: string
  schema_name: string | null
  desired_state: string
  config: Record<string, unknown>
  created_at: string | null
  updated_at: string | null
  status?: ConnectorStatus
}

export interface ReadinessItem {
  src_instance: string
  src_schema: string
  src_table: string
  biz_hour_key: string
  partition_timezone: string
  partition_dt: string | null
  partition_hr: number | null
  connector_healthy: boolean
  consumer_progressed: boolean
  group_stable: boolean
  watermark_passed: boolean
  last_oss_modified_ts: string | null
  oss_object_count: number | null
  quiet_window_passed: boolean
  quiet_window_sec: number | null
  landing_ready: boolean
  landing_ready_at: string | null
  last_stg_ingest_ts: string | null
  last_ods_ingest_ts: string | null
  stg_row_count: number | null
  ods_row_count: number | null
  ods_consumed: boolean
  is_ready: boolean
  ready_at: string | null
  check_ts: string | null
  check_count: number | null
  notes: string | null
  snapshot_in_progress?: boolean
}

export interface SnapshotResp {
  ok?: boolean
  queued?: boolean
  onboard_task?: OnboardTask
  queued_tables?: string[]
  tables?: string[]
  error?: string
}

/** 库级初始化轮次（init connector 快照进行中）。 */
export interface InitRound {
  instance_name: string
  schema_name: string
  started_at: string | null
  tables: string[]
}

export interface ReadinessResp {
  biz_hour_key: string
  from_hour?: string
  to_hour?: string
  partition_timezone: string
  count: number
  missing_tables: string[]
  all_landing_ready: boolean
  all_partition_ready: boolean
  snapshot_in_progress?: boolean
  init_rounds?: InitRound[]
  items: ReadinessItem[]
}

/** 实例级 Schema Change 小时就绪（schema_ingestion 闸门）。 */
export interface SchemaReadinessItem {
  src_instance: string
  biz_hour_key: string
  partition_timezone: string
  partition_dt: string | null
  partition_hr: number | null
  connector_healthy: boolean
  consumer_progressed: boolean
  group_stable: boolean
  watermark_passed: boolean
  quiet_window_passed: boolean
  quiet_window_sec: number | null
  is_ready: boolean
  ready_at: string | null
  check_ts: string | null
  check_count: number | null
  notes: string | null
  snapshot_in_progress?: boolean
}

export interface SchemaReadinessResp {
  partition_timezone: string
  biz_hour_keys: string[]
  count: number
  items: SchemaReadinessItem[]
}

export interface InventoryTable {
  table_name: string
  enabled: boolean
  readiness: ReadinessItem | null
}

export interface InventorySchema {
  schema_name: string
  enabled: boolean
  server_id: number
  source_server_id: number | null
  init_server_id: number
  created_by: string
  created_by_display_name?: string
  updated_by: string
  updated_by_display_name?: string
  created_at: string | null
  updated_at: string | null
  connectors_healthy: boolean
  health_notes: string | null
  snapshot_in_progress?: boolean
  source_connector_mode: SourceConnectorMode
  source_connector_name: string
  source_shared: boolean
  effective_source: Connector | null
  connectors: Connector[]
  tables: InventoryTable[]
}

export interface InventoryInstance {
  instance: string
  topic_prefix: string
  instance_source: Connector | null
  schema_sink: Connector[]
  schemas: InventorySchema[]
}

export interface OffsetRow {
  src_instance: string
  src_schema: string
  src_table: string
  topic: string
  partition_id: number
  group_id: string
  group_state: string | null
  committed_offset: number | null
  high_watermark: number | null
  low_watermark: number | null
  lag: number | null
  collect_ts: string | null
}

export interface BinlogOffsetRow {
  connector_name: string
  instance_name: string
  schema_name: string
  connector_role: string
  binlog_file: string | null
  binlog_pos: number | null
  ts_sec: number | null
  snapshot_in_progress: number
  master_file: string | null
  master_pos: number | null
  master_binlog_file_bytes: number | null
  master_binlog_expire_sec: number | null
  behind_bytes: number | null
  caught_up: number
  collect_ts: string | null
}

export interface LoadRecord {
  src_instance: string
  src_schema: string
  src_table: string
  layer: string
  biz_hour_key: string
  partition_timezone: string
  status: string
  clear_mode: string | null
  rows_hint: number | null
  message: string | null
  loaded_at: string | null
}

export interface LoadRecordResp {
  count: number
  total: number
  limit: number
  offset: number
  from_hour?: string | null
  to_hour?: string | null
  items: LoadRecord[]
}

export interface LoadLayerBucket {
  ok: number
  failed: number
  skipped: number
  total: number
  enabled: number
}

export interface LoadSummarySchema {
  instance: string
  schema: string
  enabled_tables: number
  stg_ok: number
  stg_failed?: number
  stg_skipped?: number
  stg_total?: number
  ods_ok: number
  ods_failed?: number
  ods_skipped?: number
  ods_total?: number
  dwd_ok?: number
  dwd_failed?: number
  dwd_skipped?: number
  dwd_total?: number
  dwd_enabled?: number
}

export interface LoadSummary {
  biz_hour_key: string
  partition_timezone: string
  enabled_tables: number
  layers: {
    stg: LoadLayerBucket
    ods: LoadLayerBucket
    dwd: LoadLayerBucket
  }
  by_schema: LoadSummarySchema[]
}

export interface IngestVolumePoint {
  bucket: string
  rows: number
}

export interface IngestVolume {
  from_hour: string
  to_hour: string
  grain: 'hour' | 'day'
  unit: 'rows'
  layer: string
  partition_timezone: string
  total_rows: number
  points: IngestVolumePoint[]
}

export interface DwdStatsItem {
  instance: string
  schema: string
  enabled: number
  disabled: number
  total: number
}

export interface DwdStats {
  count: number
  enabled: number
  disabled: number
  items: DwdStatsItem[]
}

export interface MysqlDatabaseItem {
  schema_name: string
  onboarded: boolean
}

export interface MysqlDatabasesResp {
  instance: string
  count: number
  items: MysqlDatabaseItem[]
}

export interface WarehouseDatabaseItem {
  database: string
  is_default: boolean
}

export interface WarehouseDatabasesResp {
  default_db: string
  count: number
  items: WarehouseDatabaseItem[]
}

export interface WarehouseSchemaItem {
  schema_name: string
  enabled: boolean
  onboarded: boolean
}

export interface WarehouseSchemasResp {
  instance: string
  count: number
  items: WarehouseSchemaItem[]
}

export interface WarehouseTableOptionItem {
  table_name: string
  enabled: boolean
  onboarded: boolean
  table_modes?: string[]
}

export interface WarehouseTablesResp {
  instance: string
  schema: string
  layer?: string | null
  count: number
  items: WarehouseTableOptionItem[]
}

export interface DwdTable {
  src_instance: string
  src_schema: string
  src_table: string
  table_mode: DwdTableMode
  business_db: string
  pk_columns: string[]
  track_columns: string[]
  partition_live_number: number | null
  enabled: boolean
  created_by: string
  created_by_display_name?: string
  updated_by: string
  updated_by_display_name?: string
  created_at: string | null
  updated_at: string | null
  last_evolved_at: string | null
}

export interface Template {
  name: string
  role: ConnectorRole
  name_pattern: string
  config: Record<string, unknown>
  remark: string
  system: boolean
  created_by: string
  created_by_display_name?: string
  updated_by: string
  updated_by_display_name?: string
  created_at: string | null
  updated_at: string | null
}

export interface AuditRow {
  id: number
  action: string
  target: string
  operator: string
  operator_display_name?: string
  detail: unknown
  created_at: string | null
}

export interface AuditResp {
  count: number
  limit: number
  offset: number
  items: AuditRow[]
}

export type AlertLevel = 'info' | 'warning' | 'critical'
export type AlertDeliveryStatus = 'pending' | 'sent' | 'skipped' | 'failed'

export interface AlertRow {
  id: number
  source: string
  level: AlertLevel
  title: string
  message: string
  extra_json: Record<string, unknown> | null
  delivery_status: AlertDeliveryStatus
  delivery_error: string | null
  created_at: string
  delivered_at: string | null
}

export interface AlertResp {
  count: number
  total: number
  limit: number
  offset: number
  items: AlertRow[]
}

export interface MysqlColumn {
  name?: string
  column_name?: string
  type?: string
  column_type?: string
  data_type?: string
  typeName?: string
  typeExpression?: string
  length?: number | null
  scale?: number | null
  nullable?: boolean
  is_nullable?: string | boolean
  optional?: boolean
  comment?: string
  column_comment?: string
  key?: string
  column_key?: string
  extra?: string
  [k: string]: unknown
}

export interface MysqlLatestItem {
  instance_name: string
  database_name: string
  table_name: string
  event_id: number | null
  event_ts: string | null
  updated_at: string | null
  ddl_type: string | null
  table_comment: string | null
  primary_keys: string[]
  charset: string | null
  columns: MysqlColumn[]
  has_schema: boolean
  onboarded?: boolean
  source_exists?: boolean
}

export interface MysqlLatestResp {
  instance: string
  schema: string | null
  table: string | null
  count: number
  onboarded_count: number
  items: MysqlLatestItem[]
}

export interface MysqlHistoryItem {
  event_id: number
  event_ts: string | null
  ingested_at: string | null
  instance_name: string
  database_name: string
  table_name: string
  ddl_type: string | null
  ddl_sql: string | null
  table_comment: string | null
  primary_keys: string[]
  charset: string | null
  columns: MysqlColumn[]
  source_file: string | null
  source_pos: number | null
  schema_evolved: boolean
  schema_evolved_at: string | null
  schema_evolve_note: unknown
  comment_synced: boolean
  comment_synced_at: string | null
  comment_sync_note: unknown
}

export interface MysqlHistoryResp {
  instance: string
  schema: string | null
  table: string | null
  count: number
  limit: number
  offset: number
  items: MysqlHistoryItem[]
}

export interface WarehouseColumn {
  name: string
  type: string
  type_normalized?: string
  data_type: string
  nullable: boolean
  default: unknown
  ordinal: number | null
  comment: string
  column_key: string
  extra: string
  [k: string]: unknown
}

export interface StructField {
  name: string
  type: string
  type_normalized?: string
}

export interface WarehouseLatestItem {
  layer: WarehouseLayer
  src_instance: string
  src_schema: string
  src_table: string | null
  warehouse_db: string
  warehouse_table: string
  exists: boolean
  columns: WarehouseColumn[]
  table_mode?: string
  enabled?: boolean
  struct_fields?: StructField[]
  registry?: {
    column_name: string
    sr_type: string
    ordinal: number | null
    column_comment: string
    updated_at: string | null
  }[]
}

export interface WarehouseLatestResp {
  layer: WarehouseLayer
  instance: string
  schema: string
  table: string | null
  count: number
  items: WarehouseLatestItem[]
}

export interface WarehouseHistoryItem {
  layer: WarehouseLayer
  src_instance: string
  src_schema: string
  src_table: string
  warehouse_db: string
  warehouse_table: string
  event_id: number
  event_ts: string | null
  schema_evolved: boolean
  schema_evolved_at: string | null
  ddl_type: string | null
  ddl_sql: string | null
  table_comment: string | null
  columns: MysqlColumn[]
  evolve_note: unknown
  applied_to_stg: boolean
  applied_to_ods: boolean
  table_mode?: string
  applied_to_dwd?: boolean
  last_evolved_at?: string | null
}

export interface WarehouseHistoryResp {
  layer: WarehouseLayer
  instance: string
  schema: string
  table: string | null
  count: number
  limit: number
  offset: number
  items: WarehouseHistoryItem[]
}

export interface Task {
  instance: string
  schema: string
  sid: number
  n: number
  enabled: boolean
  run: string
  landing: string
  created: string | null
  updated: string | null
  createdBy: string
  updatedBy: string
  connectorsHealthy: boolean
  healthNotes: string | null
  schemaSinkFail: boolean
  sourceMode: SourceConnectorMode
  sourceConnectorName: string
}

export interface OnboardTask {
  id: number
  instance_name: string
  schema_name: string
  kind: 'create_schema' | 'add_tables' | 'trigger_snapshot'
  status: 'pending' | 'running' | 'succeeded' | 'failed' | 'cancelled'
  tables: string[]
  virtual_task: boolean
  operator: string
  operator_display_name?: string
  error_message: string | null
  result: unknown
  created_at: string | null
  started_at: string | null
  finished_at: string | null
}

export interface OnboardTaskResp {
  count: number
  limit: number
  offset: number
  queued_tables: string[]
  items: OnboardTask[]
}

export interface SchemaCreateBody {
  schema_name: string
  source_connector_mode: SourceConnectorMode
  tables: string[]
  ods_tables?: DwdTableCreateBody[]
}

export interface SchemaCreateResult {
  instance: string
  schema: string
  server_id?: number
  init_server_id?: number
  source_connector_mode?: SourceConnectorMode
  source_connector_name?: string
  tables?: string[]
  connectors?: string[]
  schema_sink_reused?: boolean
  ods_created?: number
  ods_tables?: DwdTable[]
}

export type DataphinTaskKind =
  | 'schema_ingestion'
  | 'schema_evolve'
  | 'stg_load'
  | 'ods_load'
  | 'dwd_load'
  | 'dwd_readiness'

export type DataphinTaskStatus = 'pending' | 'running' | 'succeeded' | 'failed' | 'cancelled'
export type DataphinOpsStatus = 'published' | 'paused' | 'unpublished'

export interface DataphinTaskParam {
  Key?: string
  Value?: string
  Description?: string
  key?: string
  value?: string
  description?: string
}

export interface DataphinTask {
  id: number
  task_name: string
  task_kind: DataphinTaskKind | string
  src_instance: string
  src_schema: string | null
  src_table: string | null
  table_mode: string | null
  directory: string
  template_name: string
  schedule_template: string
  params: DataphinTaskParam[]
  upstreams: string[]
  status: DataphinTaskStatus | string
  ops_status?: DataphinOpsStatus | string | null
  ops_synced_at?: string | null
  file_id: number | string | null
  node_id: string | null
  submit_id: string | number | null
  ops_url: string | null
  instance_url?: string | null
  create_url?: string | null
  error_message: string | null
  operator: string
  operator_display_name?: string
  created_at: string | null
  updated_at: string | null
  finished_at: string | null
}

export interface DataphinConsole {
  base: string | null
  project_id: number | null
  tenant_id: number | null
  env: string
  ingestion_dir: string
  readiness_dir: string
}

export interface DataphinTaskListResp {
  enabled: boolean
  create_enabled?: boolean
  missing_templates?: string[]
  count: number
  limit: number
  offset: number
  items: DataphinTask[]
  console?: DataphinConsole | null
}

export interface DataphinCreateUrlResp {
  directory: string
  directory_file_id: string | null
  create_url: string | null
}

export interface DataphinSyncItem {
  task_name: string
  task_kind: string
  src_instance: string
  src_schema: string | null
  action: string
  file_id?: number | string | null
  node_id?: string | null
  error?: string | null
}

export interface DataphinSyncResp {
  dry_run: boolean
  enqueue_missing?: boolean
  expected: number
  imported: number
  updated: number
  skipped: number
  missing: number
  enqueued?: number
  skipped_running?: number
  skipped_cancelled?: number
  already_queued?: number
  items: DataphinSyncItem[]
}

export interface DataphinReadinessOpsSyncResp {
  instance: string
  schema: string
  count: number
  published: number
  paused: number
  unpublished: number
  imported?: number
  updated?: number
  skipped?: number
  missing?: number
}

export interface DwdTableCreateBody {
  src_table: string
  table_mode: DwdTableMode
  business_db: string
  pk_columns: string[]
  track_columns: string[]
  partition_live_number?: number | null
  enabled?: boolean
}

export interface DwdTableUpdateBody {
  business_db?: string
  pk_columns?: string[]
  track_columns?: string[]
  partition_live_number?: number | null
  enabled?: boolean
}
