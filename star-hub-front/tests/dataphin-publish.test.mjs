import assert from 'node:assert/strict'
import { test } from 'node:test'
import { canOfflineReadiness, canPublishReadiness, isPublishedInProd, upsertDataphinTask } from '../src/utils/dataphin.ts'

function task(overrides = {}) {
  return { status: 'succeeded', ops_status: 'published', file_id: 731, node_id: 'n_old', ...overrides }
}

test('published and paused nodes allow republishing, including missing FileId', () => {
  for (const ops_status of ['published', 'paused']) {
    for (const file_id of [731, null]) {
      assert.equal(canPublishReadiness(task({ ops_status, file_id })), true)
      assert.equal(isPublishedInProd(task({ ops_status, file_id })), true)
    }
  }
})

test('unsynced production nodes use the same republish branch as the backend', () => {
  assert.equal(canPublishReadiness(task({ ops_status: null, file_id: null })), true)
  assert.equal(isPublishedInProd(task({ ops_status: null })), true)
  assert.equal(isPublishedInProd(task({ ops_status: 'unpublished' })), false)
})

test('pending and running rows prohibit duplicate publish or republish', () => {
  for (const status of ['pending', 'running']) {
    for (const ops_status of ['published', 'paused', 'unpublished', null]) {
      assert.equal(canPublishReadiness(task({ status, ops_status })), false)
    }
  }
})

test('unpublished nodes retain manual publishing and tasks without a node remain disabled', () => {
  assert.equal(canPublishReadiness(task({ ops_status: 'unpublished' })), true)
  assert.equal(canPublishReadiness(task({ ops_status: null, node_id: null })), true)
  assert.equal(canPublishReadiness(task({ ops_status: null, node_id: null, file_id: null })), false)
  assert.equal(canPublishReadiness(null), false)
  assert.equal(canPublishReadiness(undefined), false)
})

test('failed republish keeps the old production node eligible for another submission', () => {
  assert.equal(canPublishReadiness(task({ status: 'failed', ops_status: null })), true)
  assert.equal(isPublishedInProd(task({ status: 'failed', ops_status: null })), true)
})

test('queued republish cannot be manually offlined even when the old node remains live', () => {
  for (const status of ['pending', 'running']) {
    for (const ops_status of ['published', 'paused', null]) {
      assert.equal(canOfflineReadiness(task({ status, ops_status })), false)
    }
  }
})

test('settled production nodes remain eligible for offline, including failed republish', () => {
  for (const status of ['succeeded', 'failed', 'cancelled']) {
    for (const ops_status of ['published', 'paused', null]) {
      assert.equal(canOfflineReadiness(task({ status, ops_status })), true)
    }
  }
  assert.equal(canOfflineReadiness(task({ ops_status: 'unpublished' })), false)
  assert.equal(canOfflineReadiness(null), false)
})

test('operation response immediately replaces an existing row without mutating the input', () => {
  const old = task({ id: 7 })
  const other = task({ id: 8 })
  const rows = [other, old]
  const updated = task({ id: 7, status: 'pending', ops_status: null })
  const next = upsertDataphinTask(rows, updated)
  assert.deepEqual(next, [other, updated])
  assert.equal(rows[1], old)
  assert.equal(next.some(row => row.status === 'pending'), true)
  assert.equal(canOfflineReadiness(next[1]), false)
  assert.equal(canPublishReadiness(next[1]), false)
})

test('operation response inserts a missing row only once', () => {
  const updated = task({ id: 7, status: 'pending' })
  const next = upsertDataphinTask([], updated)
  assert.deepEqual(upsertDataphinTask(next, updated), [updated])
})
