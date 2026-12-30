export function datePartsInTz(tz: string, date = new Date()) {
  const dtf = new Intl.DateTimeFormat('en-US', {
    timeZone: tz,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hourCycle: 'h23',
  })
  const map: Record<string, string> = {}
  for (const p of dtf.formatToParts(date)) {
    if (p.type !== 'literal') map[p.type] = p.value
  }
  return {
    year: map.year || '1970',
    month: map.month || '01',
    day: map.day || '01',
    hour: map.hour || '00',
    minute: map.minute || '00',
    second: map.second || '00',
  }
}

export function todayYmd(tz: string): string {
  const p = datePartsInTz(tz)
  return `${p.year}-${p.month}-${p.day}`
}

export function previousHourParts(tz: string) {
  return datePartsInTz(tz, new Date(Date.now() - 3600_000))
}

export function nextHourParts(tz: string) {
  return datePartsInTz(tz, new Date(Date.now() + 3600_000))
}

export function previousHourKey(tz: string): string {
  const p = previousHourParts(tz)
  return `${p.year}${p.month}${p.day}${p.hour}`
}

/** 上一小时分区就绪告警：小时结束后满该分钟才触发。预期 15–20 分落地，未到点不告警。 */
export const LANDING_ALERT_GRACE_MINUTES = 30

export function previousHourLandingAlertDue(tz: string, now = new Date()): boolean {
  return Number(datePartsInTz(tz, now).minute) >= LANDING_ALERT_GRACE_MINUTES
}

export function previousHourHH(tz: string): string {
  return previousHourParts(tz).hour
}

export function bizHourKey(dateYmd: string, hourHH: string): string {
  return `${dateYmd.replace(/-/g, '')}${hourHH}`
}

export function parseHourKey(key: string): HourRangeFilter | null {
  if (!/^\d{10}$/.test(key)) return null
  const ymd = `${key.slice(0, 4)}-${key.slice(4, 6)}-${key.slice(6, 8)}`
  const hour = key.slice(8, 10)
  return { fromDate: ymd, fromHour: hour, toDate: ymd, toHour: hour }
}

export function hourRangeLabel(hourHH: string, tz: string): string {
  const h = Number.parseInt(hourHH, 10)
  if (!Number.isFinite(h) || h < 0) return hourHH ? `${hourHH} ${tz}` : tz
  const pad = (n: number) => String(n).padStart(2, '0')
  return `${pad(h)}:00–${pad((h + 1) % 24)}:00 ${tz}`
}

export interface HourRangeFilter {
  fromDate: string
  fromHour: string
  toDate: string
  toHour: string
}

export function defaultHourRange(tz: string): HourRangeFilter {
  const p = previousHourParts(tz)
  const ymd = `${p.year}-${p.month}-${p.day}`
  return { fromDate: ymd, fromHour: p.hour, toDate: ymd, toHour: p.hour }
}

/** 消费延迟：开始=上一小时，结束=下一小时（可跨日）。 */
export function previousToNextHourRange(tz: string): HourRangeFilter {
  const prev = previousHourParts(tz)
  const next = nextHourParts(tz)
  return {
    fromDate: `${prev.year}-${prev.month}-${prev.day}`,
    fromHour: prev.hour,
    toDate: `${next.year}-${next.month}-${next.day}`,
    toHour: next.hour,
  }
}

/** 变更历史默认区间：分区时区当天 00:00–23:00。 */
export function defaultTzDayRange(tz: string): HourRangeFilter {
  const ymd = todayYmd(tz)
  return { fromDate: ymd, fromHour: '00', toDate: ymd, toHour: '23' }
}

/** 审计默认区间：分区时区前一天 00:00:00 → 当前时刻（分区时区墙钟字符串）。 */
export function defaultAuditRange(tz: string): { from: string; to: string } {
  const prev = datePartsInTz(tz, new Date(Date.now() - 86_400_000))
  const now = datePartsInTz(tz)
  return {
    from: `${prev.year}-${prev.month}-${prev.day} 00:00:00`,
    to: `${now.year}-${now.month}-${now.day} ${now.hour}:${now.minute}:${now.second}`,
  }
}

const HOUR_KEY_RE = /^\d{10}$/
const YMD_RE = /^\d{4}-\d{2}-\d{2}$/
export const MAX_HOUR_SPAN = 168
/** 接入数据量曲线最长可选自然日（含起止当天）。 */
export const MAX_VOLUME_DAY_SPAN = 31
export const MAX_DAILY_SPAN_DAYS = 31
export const MAX_WEEKLY_SPAN_WEEKS = 12
export const MAX_MONTHLY_SPAN_MONTHS = 12

export function addDaysYmd(ymd: string, days: number): string {
  if (!YMD_RE.test(ymd)) return ymd
  const [y, m, d] = ymd.split('-').map(Number)
  const dt = new Date(Date.UTC(y || 0, (m || 1) - 1, (d || 1) + days))
  const pad = (n: number) => String(n).padStart(2, '0')
  return `${dt.getUTCFullYear()}-${pad(dt.getUTCMonth() + 1)}-${pad(dt.getUTCDate())}`
}

/** 最近一周：结束=上一整点所在日，开始=前 6 个自然日 00:00。 */
export function defaultWeekHourRange(tz: string): HourRangeFilter {
  const prev = previousHourParts(tz)
  const toDate = `${prev.year}-${prev.month}-${prev.day}`
  return { fromDate: addDaysYmd(toDate, -6), fromHour: '00', toDate, toHour: prev.hour }
}

export function ymdDayCount(fromDate: string, toDate: string): number {
  if (!YMD_RE.test(fromDate) || !YMD_RE.test(toDate)) return 0
  const [fy, fm, fd] = fromDate.split('-').map(Number)
  const [ty, tm, td] = toDate.split('-').map(Number)
  const fromMs = Date.UTC(fy || 0, (fm || 1) - 1, fd || 1)
  const toMs = Date.UTC(ty || 0, (tm || 1) - 1, td || 1)
  return Math.floor((toMs - fromMs) / 86_400_000) + 1
}

export function dayRangeError(fromDate: string, toDate: string): string | null {
  if (!fromDate || !toDate) return '请选择完整的开始和结束日期'
  if (!YMD_RE.test(fromDate) || !YMD_RE.test(toDate)) return '日期格式无效'
  if (fromDate > toDate) return '开始日期必须早于或等于结束日期'
  if (ymdDayCount(fromDate, toDate) > MAX_VOLUME_DAY_SPAN) {
    return `时间范围不能超过 ${MAX_VOLUME_DAY_SPAN} 天`
  }
  return null
}

/** 接入数据量：起 00:00，止当天 23:00；结束日若为今天则截到上一整点。 */
export function volumeHourKeys(fromDate: string, toDate: string, tz: string) {
  const from_hour = bizHourKey(fromDate, '00')
  let to_hour = bizHourKey(toDate, '23')
  const prev = previousHourKey(tz)
  if (to_hour > prev) to_hour = prev
  if (from_hour > to_hour) to_hour = from_hour
  return { from_hour, to_hour }
}

export function hourKeysFromRange(range: HourRangeFilter) {
  return {
    from_hour: bizHourKey(range.fromDate, range.fromHour),
    to_hour: bizHourKey(range.toDate, range.toHour),
  }
}

function hourKeyUtcMs(key: string) {
  return Date.UTC(
    Number(key.slice(0, 4)),
    Number(key.slice(4, 6)) - 1,
    Number(key.slice(6, 8)),
    Number(key.slice(8, 10)),
  )
}

export function hourRangeError(range: HourRangeFilter): string | null {
  if (!range.fromDate || !range.fromHour || !range.toDate || !range.toHour) {
    return '请选择完整的开始和结束时间'
  }
  if (!YMD_RE.test(range.fromDate) || !YMD_RE.test(range.toDate)) {
    return '日期格式无效'
  }
  const { from_hour, to_hour } = hourKeysFromRange(range)
  if (!HOUR_KEY_RE.test(from_hour) || !HOUR_KEY_RE.test(to_hour)) {
    return '时间范围无效'
  }
  if (from_hour > to_hour) return '开始时间必须早于或等于结束时间'
  const spanH = (hourKeyUtcMs(to_hour) - hourKeyUtcMs(from_hour)) / 3600_000 + 1
  if (spanH > MAX_HOUR_SPAN) return `时间范围不能超过 ${MAX_HOUR_SPAN} 小时`
  return null
}

function monthSpan(fromDate: string, toDate: string): number {
  const [fy, fm] = fromDate.split('-').map(Number)
  const [ty, tm] = toDate.split('-').map(Number)
  return ((ty || 0) - (fy || 0)) * 12 + ((tm || 1) - (fm || 1)) + 1
}

/** 加载记录：小时 168h、日 31 天、周 12 周、月 12 个月。 */
export function loadRangeError(range: HourRangeFilter, frequency?: string): string | null {
  if (!range.fromDate || !range.toDate) return null
  if (!YMD_RE.test(range.fromDate) || !YMD_RE.test(range.toDate)) return '日期格式无效'
  if (range.fromDate > range.toDate) return '开始日期必须早于或等于结束日期'
  const freq = frequency || 'hourly'
  if (freq === 'daily') {
    if (ymdDayCount(range.fromDate, range.toDate) > MAX_DAILY_SPAN_DAYS) {
      return `时间范围不能超过 ${MAX_DAILY_SPAN_DAYS} 天`
    }
    return null
  }
  if (freq === 'weekly') {
    const maxDays = MAX_WEEKLY_SPAN_WEEKS * 7
    if (ymdDayCount(range.fromDate, range.toDate) > maxDays) {
      return `时间范围不能超过 ${MAX_WEEKLY_SPAN_WEEKS} 周`
    }
    return null
  }
  if (freq === 'monthly') {
    if (monthSpan(range.fromDate, range.toDate) > MAX_MONTHLY_SPAN_MONTHS) {
      return `时间范围不能超过 ${MAX_MONTHLY_SPAN_MONTHS} 个月`
    }
    return null
  }
  if (!range.fromHour || !range.toHour) return '请选择完整的开始和结束时间'
  return hourRangeError(range)
}

/** 墙钟区间校验：同属一个分区时区，可直接比较字符串。 */
export function wallClockRangeError(from?: string | null, to?: string | null): string | null {
  if (from && to && from > to) return '开始时间必须早于或等于结束时间'
  return null
}

export function hourRangeDisplay(range: HourRangeFilter, tz: string): string {
  if (range.fromDate === range.toDate && range.fromHour === range.toHour) {
    return `${range.fromDate} ${hourRangeLabel(range.fromHour, tz)}`
  }
  return `${range.fromDate} ${range.fromHour}:00 → ${range.toDate} ${range.toHour}:00 ${tz}`
}

function zonedLocalToUtcMs(
  ymd: string,
  hourHH: string,
  tz: string,
  minute = 0,
  second = 0,
  ms = 0,
): number {
  if (!YMD_RE.test(ymd) || !/^\d{2}$/.test(hourHH)) {
    throw new Error('时间范围无效')
  }
  const [y, m, d] = ymd.split('-').map(Number)
  const h = Number.parseInt(hourHH, 10)
  const desired = Date.UTC(y || 0, (m || 1) - 1, d || 1, h || 0, minute, second, ms)
  let utc = desired
  for (let i = 0; i < 3; i++) {
    const p = datePartsInTz(tz, new Date(utc))
    const shown = Date.UTC(
      Number(p.year),
      Number(p.month) - 1,
      Number(p.day),
      Number(p.hour),
      Number(p.minute),
      Number(p.second),
    )
    utc += desired - shown
  }
  return utc
}

export function zonedHourStartIso(ymd: string, hourHH: string, tz: string): string {
  return new Date(zonedLocalToUtcMs(ymd, hourHH, tz, 0, 0, 0)).toISOString()
}

export function zonedHourEndIso(ymd: string, hourHH: string, tz: string): string {
  return new Date(zonedLocalToUtcMs(ymd, hourHH, tz, 59, 59, 999)).toISOString()
}

export function zonedRangeIso(range: HourRangeFilter, tz: string) {
  return {
    from: zonedHourStartIso(range.fromDate, range.fromHour, tz),
    to: zonedHourEndIso(range.toDate, range.toHour, tz),
  }
}

const WALL_CLOCK_RE = /^(\d{4}-\d{2}-\d{2})[ T](\d{2}):(\d{2})(?::(\d{2}))?$/

/** 分区时区墙钟时间（`YYYY-MM-DD HH:mm[:ss]`）→ 绝对时间 ISO（UTC 带 Z）。 */
export function wallClockToIso(
  value: string | undefined | null,
  tz: string,
): string | undefined {
  if (!value) return undefined
  const m = WALL_CLOCK_RE.exec(value.trim())
  if (!m) return undefined
  const ms = zonedLocalToUtcMs(
    m[1]!,
    m[2]!,
    tz,
    Number(m[3] || 0),
    Number(m[4] || 0),
    0,
  )
  return new Date(ms).toISOString()
}

export function ymdInTz(iso: string | null | undefined, tz: string): string {
  if (!iso) return ''
  const d = new Date(iso)
  if (Number.isNaN(d.getTime())) return iso.slice(0, 10)
  const p = datePartsInTz(tz, d)
  return `${p.year}-${p.month}-${p.day}`
}

/** 展示时区：由 /health 的 timezone（PARTITION_TIMEZONE）设置。未加载前不猜测业务时区。 */
let displayTimezone = ''

export function setDisplayTimezone(tz: string): void {
  if (tz) displayTimezone = tz
}

export function getDisplayTimezone(): string {
  return displayTimezone
}

function partsInDisplayTz(date: Date) {
  const tz = displayTimezone || 'UTC'
  try {
    return datePartsInTz(tz, date)
  } catch {
    return datePartsInTz('UTC', date)
  }
}

/** 无法解析为时间时回退：原样去 T / 毫秒 / 时区偏移。 */
function stripTimeText(value: string): string {
  return value
    .replace('T', ' ')
    .replace(/\.\d+/, '')
    .replace(/Z$/, '')
    .replace(/[+-]\d{2}:?\d{2}$/, '')
}

/** 按分区时区展示绝对时间：`YYYY-MM-DD HH:mm:ss`；空值返回「—」。 */
export function formatUtc(value: string | null | undefined): string {
  if (!value) return '—'
  const d = new Date(value)
  if (Number.isNaN(d.getTime())) return stripTimeText(value)
  const p = partsInDisplayTz(d)
  return `${p.year}-${p.month}-${p.day} ${p.hour}:${p.minute}:${p.second}`
}

/** 列表副文用紧凑分区时区时间：`MM-DD HH:mm`；空值返回「—」。 */
export function formatUtcShort(value: string | null | undefined): string {
  if (!value) return '—'
  const d = new Date(value)
  if (Number.isNaN(d.getTime())) {
    const text = stripTimeText(value)
    return text.length >= 16 ? text.slice(5, 16) : text
  }
  const p = partsInDisplayTz(d)
  return `${p.month}-${p.day} ${p.hour}:${p.minute}`
}

export const HOURS_24 = Array.from({ length: 24 }, (_, i) => String(i).padStart(2, '0'))
