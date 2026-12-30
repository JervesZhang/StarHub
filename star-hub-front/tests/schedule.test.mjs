import assert from 'node:assert/strict'
import { test } from 'node:test'
import { monthlySchedule } from '../src/utils/schedule.ts'

test('月调度按日期和倒数第 N 天都保留模式及时间', () => {
  assert.deepEqual(monthlySchedule(27, '01:00', 'day'), { frequency: 'monthly', run_at: '27 01:00', month_day_mode: 'day' })
  assert.deepEqual(monthlySchedule(1, '02:30', 'from_end'), { frequency: 'monthly', run_at: '1 02:30', month_day_mode: 'from_end' })
})

test('月调度拒绝 28–31 日、非法倒数天数和运行时间', () => {
  for (const day of [0, 28, 29, 30, 31, 1.5]) {
    for (const mode of ['day', 'from_end']) assert.throws(() => monthlySchedule(day, '01:00', mode), /1–27/)
  }
  assert.throws(() => monthlySchedule(1, '25:00', 'from_end'), /HH:mm/)
})
