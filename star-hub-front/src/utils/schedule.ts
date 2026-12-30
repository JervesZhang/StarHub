import type { MonthDayMode } from '../api/types.ts'

export function monthlySchedule(day: number, clock: string, mode: MonthDayMode) {
  if (!Number.isInteger(day) || day < 1 || day > 27) throw new Error('月调度日期或倒数天数必须为 1–27')
  if (!/^(?:[01]\d|2[0-3]):[0-5]\d$/.test(clock)) throw new Error('运行时间必须为 HH:mm')
  if (mode !== 'day' && mode !== 'from_end') throw new Error('月调度日期模式无效')
  return { frequency: 'monthly' as const, run_at: `${day} ${clock}`, month_day_mode: mode }
}
