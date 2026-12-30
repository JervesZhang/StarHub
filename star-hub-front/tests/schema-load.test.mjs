import assert from 'node:assert/strict'
import { test } from 'node:test'
import { schemaLoadStatus } from '../src/utils/schemaLoad.ts'

test('Schema 加载只展示指定小时的 Schema 运行，优先使用 schema_hour', () => {
  const runs = [
    { run_kind: 'binlog_load', hour: '2026123010', state: 'success' },
    { run_kind: 'schema_load', schema_hour: '2026123009', partition_key: '2026123010', state: 'failed' },
  ]
  assert.equal(schemaLoadStatus(runs, '2026123010'), '暂无记录')
  assert.equal(schemaLoadStatus(runs, '2026123009'), '失败')
})

test('同一小时重跑后显示最近一次启动的状态', () => {
  const runs = [
    { run_kind: 'schema_load', partition_key: '2026123010', started_at: '2026-12-30T11:00:00Z', state: 'failed' },
    { run_kind: 'schema_load', hour: '2026123010', started_at: '2026-12-30T11:10:00Z', state: 'success' },
  ]
  assert.equal(schemaLoadStatus(runs, '2026123010'), '成功')
})
