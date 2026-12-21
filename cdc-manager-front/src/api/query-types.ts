export interface TaskQuery {
  q?: string
  inst?: string
  run?: string
  unready?: boolean
  biz_hour_key?: string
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
