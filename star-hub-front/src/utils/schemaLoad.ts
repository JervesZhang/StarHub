import type { DagRun } from '@/api/types'

const labels: Record<string, string> = {
  success: '成功',
  failed: '失败',
  running: '运行中',
  queued: '排队中',
}

export function schemaLoadStatus(runs: DagRun[], hour: string): string {
  const latest = runs
    .filter(run => run.run_kind === 'schema_load' && (run.schema_hour || run.partition_key || run.hour) === hour)
    .sort((a, b) => (Date.parse(b.started_at || '') || 0) - (Date.parse(a.started_at || '') || 0))[0]
  return latest ? labels[latest.state] ?? latest.state : '暂无记录'
}
