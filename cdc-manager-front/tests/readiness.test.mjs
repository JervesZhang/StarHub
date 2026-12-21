import assert from 'node:assert/strict'
import { test } from 'node:test'
import {
  exemptFirstHourKey,
  filterReadiness,
  isReadinessExempt,
  landCls,
  landingCell,
  landingLabel,
  partitionCell,
  summarizeReadiness,
} from '../src/utils/status.ts'

function row(overrides = {}) {
  return {
    biz_hour_key: '2026120709',
    notes: null,
    landing_ready: true,
    is_ready: true,
    snapshot_in_progress: false,
    ...overrides,
  }
}

const exempt = row({ notes: 'before_first_hour_key=2026120710' })

test('only an exact before-first marker for an earlier hour grants exemption', () => {
  assert.equal(exemptFirstHourKey(exempt), '2026120710')
  assert.equal(isReadinessExempt(row({ notes: 'lag; before_first_hour_key=2026120710; other' })), true)
  for (const notes of [null, '', 'no_load_record', 'before_first_hour_key=2026120709',
    'before_first_hour_key=2026120708', 'before_first_hour_key=20261207100',
    'before_first_hour_key=invalid', 'description_before_first_hour_key=2026120710']) {
    assert.equal(isReadinessExempt(row({ notes })), false, String(notes))
  }
  assert.equal(isReadinessExempt(row({ biz_hour_key: 'invalid', notes: exempt.notes })), false)
})

test('exempt hours are neutral and never displayed as actually loaded or ready', () => {
  assert.equal(landingCell(exempt), '无责任')
  assert.equal(partitionCell(exempt), '免加载')
  assert.equal(landCls(landingCell(exempt)), 'st-muted')
  assert.equal(landCls(partitionCell(exempt)), 'st-muted')
})

test('responsible hours retain successful, waiting, and blocked displays', () => {
  assert.equal(landingCell(row()), '已落地')
  assert.equal(partitionCell(row()), '已就绪')
  assert.equal(partitionCell(row({ is_ready: false })), '待 ODS')
  assert.equal(landingCell(row({ landing_ready: false })), '未就绪')
  assert.equal(partitionCell(row({ landing_ready: false, is_ready: false })), '—')
  assert.equal(landingCell(row({ landing_ready: false, snapshot_in_progress: true })), '快照挡闸')
})

test('statistics exclude exemption from both numerators and denominators', () => {
  assert.deepEqual(summarizeReadiness([exempt, row(), row({ is_ready: false }),
    row({ landing_ready: false, is_ready: false })]),
  { total: 4, responsible: 3, exempt: 1, landed: 2, ready: 1 })
  assert.deepEqual(summarizeReadiness([exempt]),
    { total: 1, responsible: 0, exempt: 1, landed: 0, ready: 0 })
  assert.deepEqual(summarizeReadiness([]),
    { total: 0, responsible: 0, exempt: 0, landed: 0, ready: 0 })
})

test('filters distinguish exemption from landed and unlanded responsible hours', () => {
  const landed = row()
  const unlanded = row({ landing_ready: false, is_ready: false })
  const items = [exempt, landed, unlanded]
  assert.deepEqual(filterReadiness(items), items)
  assert.deepEqual(filterReadiness(items, 'exempt'), [exempt])
  assert.deepEqual(filterReadiness(items, '1'), [landed])
  assert.deepEqual(filterReadiness(items, '0'), [unlanded])
})

test('aggregate labels exclude exempt hours without hiding missing responsible rows', () => {
  assert.equal(landingLabel([exempt], 1), '无责任')
  assert.equal(landingLabel([exempt, row()], 2), '已落地')
  assert.equal(landingLabel([exempt, row()], 3), '部分落地')
  assert.equal(landingLabel([exempt], 2), '未就绪')
  assert.equal(landingLabel([], 1), '未就绪')
  assert.equal(landingLabel([], 0), '无数据')
})
