import type { Job, ReleaseTask } from '../api/types.ts'

export const releaseLabels: Record<string, string> = {
  pending_publish: '待发布', publishing: '发布中', published: '配置已发布',
  waiting_airflow: '等待 Airflow 解析', enabling: '启用中', enabled: '已启用',
  disabling: '停用中', disabled: '已停用', failed: '发布失败',
  pending: '排队中', running: '执行中', retry_wait: '等待重试',
  succeeded: '执行成功', success: '执行成功', skipped: '已跳过', cancelled: '已取消',
  retired: '已下线', pending_pause: '等待暂停', paused: '已暂停',
  active: '已启用', partially_active: '部分启用', disable_pending: '停用排队中',
  parse_failed: '解析失败', sync_failed: '状态同步失败', uploaded: '配置已上传', parse_confirming: '等待解析确认',
}

export function releaseLabel(value?: string | null): string {
  return value ? releaseLabels[value] || value : '未知'
}


export function releaseErrorText(job?: Pick<Job, 'last_release_error'> | null): string {
  return [job?.last_release_error?.code, job?.last_release_error?.message].filter(Boolean).join(' · ')
}

export function releaseBusy(job?: Pick<Job, 'release_status'> | null): boolean {
  return ['pending_publish', 'publishing', 'waiting_airflow', 'enabling', 'disabling', 'disable_pending'].includes(job?.release_status || '')
}

export function shouldPollRelease(job: Job, tasks: ReleaseTask[]): boolean {
  return releaseBusy(job) || tasks.some(t => ['pending', 'running', 'retry_wait'].includes(t.status))
}

export function actualJobLabel(job: Pick<Job, 'actual_enabled' | 'airflow_ready' | 'last_synced_at'>): string {
  if (!job.last_synced_at || job.actual_enabled == null) return '尚未确认'
  if (job.actual_enabled) return job.airflow_ready ? '已启用' : '等待解析确认'
  return '未启用'
}

export function observedRunStatus(job: Job): string | undefined {
  if (['pending_approval', 'rejected'].includes(job.lifecycle || '')) return job.lifecycle
  return job.run_status || undefined
}
