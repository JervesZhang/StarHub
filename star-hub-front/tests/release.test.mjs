import assert from 'node:assert/strict'
import { test } from 'node:test'
import { actualJobLabel, observedRunStatus, releaseBusy, releaseErrorText, releaseLabel, shouldPollRelease } from '../src/utils/release.ts'

test('发布受理和解析就绪不代表任务实际启用', () => {
  assert.equal(releaseLabel('published'), '配置已发布')
  assert.equal(actualJobLabel({ enabled: true, airflow_ready: true }), '尚未确认')
  assert.equal(actualJobLabel({ actual_enabled: false, airflow_ready: true, last_synced_at: '2026-12-29' }), '未启用')
  assert.equal(actualJobLabel({ actual_enabled: true, airflow_ready: true, last_synced_at: '2026-12-29' }), '已启用')
  assert.equal(observedRunStatus({ enabled: true, lifecycle: 'enabled' }), undefined)
  assert.equal(observedRunStatus({ enabled: true, lifecycle: 'pending_approval' }), 'pending_approval')
})

test('仅发布进行中和活动队列继续轮询，终态停止', () => {
  assert.equal(releaseBusy({ release_status: 'waiting_airflow' }), true)
  assert.equal(shouldPollRelease({ release_status: 'failed' }, [{ status: 'retry_wait' }]), true)
  for (const status of ['success', 'failed', 'cancelled']) {
    assert.equal(shouldPollRelease({ release_status: 'enabled' }, [{ status }]), false)
  }
  assert.equal(releaseLabel('future_status'), 'future_status')
})

test('后端 Job 错误摘要在发布状态中可见', () => {
  const response = { job_id: 'job1', release_status: 'sync_failed', last_release_error: { code: 'DagScheduleMismatch', message: 'resume blocked' } }
  assert.equal(releaseErrorText(response), 'DagScheduleMismatch · resume blocked')
  assert.equal(releaseErrorText({ last_release_error: { message: 'publication failed' } }), 'publication failed')
  assert.equal(releaseErrorText({ last_release_error: { code: 'S3Error' } }), 'S3Error')
  assert.equal(releaseErrorText({ last_release_error: null }), '')
})
