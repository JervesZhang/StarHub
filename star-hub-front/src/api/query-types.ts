export interface TaskQuery {
  q?: string
  inst?: string
  run?: string
  unready?: boolean
  biz_hour_key?: string
}

export interface JobQuery {
  q?: string
  ingest_type?: string
  source_ref?: string
  run_status?: string
  missing_done?: boolean
  limit?: number
  offset?: number
}

export interface RunQuery {
  from?: string
  to?: string
  ingest_type?: string
  job_id?: string
  dag_id?: string
  state?: string
  run_kind?: string
  limit?: number
  offset?: number
}

export interface DoneQuery {
  from_partition?: string
  to_partition?: string
  kind?: 'data' | 'schema'
  job_id?: string
  instance?: string
  schema?: string
  table?: string
  status?: string
  ingest_type?: string
}

export interface ClassifyQuery {
  job_id?: string
  ingest_type?: string
  status?: string
  limit?: number
  offset?: number
}

export interface ConnectorQuery {
  q?: string
  inst?: string
  schema?: string
  role?: string
}

export interface AuditQuery {
  action?: string
  target?: string
  operator?: string
  from?: string
  to?: string
  limit?: number
  offset?: number
}

export interface ReadinessQuery {
  biz_hour_key?: string
  from_hour?: string
  to_hour?: string
  inst?: string
  schema?: string
  table?: string
  land?: string
}

export interface AlertQuery {
  keyword?: string
  level?: 'info' | 'warning' | 'critical'
  delivery_status?: 'pending' | 'sent' | 'skipped' | 'failed'
  start_at?: string
  end_at?: string
  limit?: number
  offset?: number
}

export interface ApprovalQuery {
  status?: 'pending' | 'executing' | 'approved' | 'rejected' | 'failed'
  requester?: string
  limit?: number
  offset?: number
}
