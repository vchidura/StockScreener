/**
 * Nov 23 (user): Pattern Watch beside the live price. During a session the daily, weekly and monthly patterns are
 * measured on completed bars (the last close); each row also carries the price at the window cutoff, the bar the
 * pattern was measured on and, when the hold is on, its status against that price. These helpers only format what
 * the publication carries; nothing is computed from other reads.
 */
import type { PatternWatchResponse, PatternWatchRow, PatternWatchState } from '../services/api'

export const LONG_FRAMES = new Set(['1d', '1wk', '1mo'])

/** Dec 5 2026 (user): head and shoulders, inverse head and shoulders, triple top and triple bottom were removed from the
    detector (on 2018-2025 daily bars none beat random entries with the same target and stop, and on the portal they
    took a third of the rows). Publications made before that still carry them, so every reader drops them here. */
export const RETIRED_PATTERN_TYPES: ReadonlySet<string> = new Set([
  'HEAD_AND_SHOULDERS', 'INVERSE_HEAD_AND_SHOULDERS', 'TRIPLE_TOP', 'TRIPLE_BOTTOM',
])

export const isShownPattern = (pattern: { type: string }) => !RETIRED_PATTERN_TYPES.has(pattern.type)

/** Pattern Watch reads the running session's latest window (not a saved close) when today is the selected date. */
export const readsRunningSession = (realtimeOnly: boolean, runningSession: string | null | undefined, sessionDate: string) => (
  realtimeOnly && !!runningSession && sessionDate === runningSession
)

const money = (value: number | null | undefined) => (
  value === null || value === undefined || !Number.isFinite(value) ? '—' : `$${value.toFixed(2)}`
)

const shortDate = (session: string) => {
  const [year, month, day] = session.split('-').map(Number)
  if (!year || !month || !day) return session
  return new Intl.DateTimeFormat('en-US', { month: 'short', day: 'numeric', timeZone: 'UTC' })
    .format(new Date(Date.UTC(year, month - 1, day)))
}

const easternTime = (iso: string) => `${new Intl.DateTimeFormat('en-US', {
  timeZone: 'America/New_York', hour: 'numeric', minute: '2-digit',
}).format(new Date(iso))} ET`

/** "as of Nov 20 close" for a daily / weekly / monthly row measured on an earlier session than its price. */
export function analyzedAsOf(row: PatternWatchRow): string | null {
  if (!row.analyzed_session || !LONG_FRAMES.has(row.interval) || row.analysis === 'FORMING_BAR') return null
  const priceSession = row.last_price_time ? easternSession(row.last_price_time) : null
  if (priceSession && priceSession <= row.analyzed_session) return null
  return `as of ${shortDate(row.analyzed_session)} close`
}

function easternSession(iso: string): string {
  const parts = Object.fromEntries(new Intl.DateTimeFormat('en-CA', {
    timeZone: 'America/New_York', year: 'numeric', month: '2-digit', day: '2-digit',
  }).formatToParts(new Date(Date.parse(iso) - 1)).map(part => [part.type, part.value]))
  return `${parts.year}-${parts.month}-${parts.day}`
}

/** The price cell: the analyzed close with its date, then the price at the window cutoff when it is newer. */
export function priceCell(row: PatternWatchRow): { analyzed: string; now: string | null; title: string } {
  const longFrame = LONG_FRAMES.has(row.interval)
  const newer = row.last_price !== null && row.last_price !== undefined && !!row.last_price_time
    && (!row.analyzed_through || Date.parse(row.last_price_time) > Date.parse(row.analyzed_through))
  const analyzedLabel = row.analysis === 'FORMING_BAR'
    ? `With today's bar ${money(row.last_close)}`
    : row.analyzed_session && longFrame
      ? `${newer && row.interval === '1d' ? 'Prior close' : 'Close'} ${money(row.last_close)} (${shortDate(row.analyzed_session)})`
      : row.analyzed_through && !longFrame
        ? `Analyzed ${money(row.last_close)} (${easternTime(row.analyzed_through)})`
        : money(row.last_close)
  const now = newer ? `Now ${money(row.last_price)}` : null
  const title = now && row.last_price_time ? `${analyzedLabel} · ${now} (${easternTime(row.last_price_time)})` : analyzedLabel
  return { analyzed: analyzedLabel, now, title }
}

/** Where the live price stands against the pattern's lines projected to the bar that holds it. */
export function liveDistance(row: PatternWatchRow): string | null {
  const live = row.live
  if (!live || live.status === 'UNAVAILABLE' || row.last_price === null || row.last_price === undefined) return null
  if (live.position === 'ABOVE' && live.upper !== null) return `Now above ${live.upper_role ?? 'upper line'} ${money(live.upper)}`
  if (live.position === 'BELOW' && live.lower !== null) return `Now below ${live.lower_role ?? 'lower line'} ${money(live.lower)}`
  if (live.boundary === null || live.boundary_distance_pct === null) return null
  const pct = Math.abs(live.boundary_distance_pct).toFixed(2)
  return `Now ${pct}% to ${live.boundary_role ?? 'boundary'} ${money(live.boundary)}`
}

export const WATCH_LABELS: Record<PatternWatchState['status'], string> = {
  FORMING: 'Forming', BREAKOUT_UP: 'Broke out', BREAKDOWN: 'Broke down', INVALIDATED: 'Invalidated', EXPIRED: 'Expired',
}

const EXPIRED_REASONS: Record<string, string> = {
  HOLD_ENDED: 'hold period ended without a break', APEX_PASSED: 'lines met without a break',
  BEYOND_PATTERN_LENGTH: 'no break within the pattern\'s own length', LINES_CROSSED: 'lines met without a break',
  BARS_UNCOUNTABLE: 'no longer measurable',
}

/** The status badge and its detail line (first crossing, invalidation, last detection). */
export function watchView(row: PatternWatchRow): { status: PatternWatchState['status']; label: string; detail: string } | null {
  const watch = row.watch
  if (!watch) return null
  const parts: string[] = []
  if (watch.cross) {
    parts.push(`${watch.cross.side === 'UP' ? 'above' : 'below'} ${money(watch.cross.level)}: ${money(watch.cross.price)} at ${easternTime(watch.cross.at)}`)
  }
  if (watch.status === 'INVALIDATED' && watch.invalidated) {
    parts.push(`${watch.cross ? 'then ' : ''}${money(watch.invalidated.price)} at ${easternTime(watch.invalidated.at)} beyond the invalidation level ${money(watch.invalidated.level)}`)
  }
  if (watch.status === 'EXPIRED' && watch.expired_reason) parts.push(EXPIRED_REASONS[watch.expired_reason] ?? watch.expired_reason)
  if (!watch.detected) parts.push(`not detected since ${shortDate(watch.last_detected_session)}`)
  else if (watch.first_seen_session) parts.push(`first seen ${shortDate(watch.first_seen_session)}`)
  return { status: watch.status, label: WATCH_LABELS[watch.status] ?? watch.status, detail: parts.join(' · ') }
}

/** The rows a view shows: the completed-bar rows (or, when chosen, the forming-bar rows), then the held rows. */
export function patternRows(data: PatternWatchResponse | undefined, useFormingBar: boolean): PatternWatchRow[] {
  if (!data) return []
  const detected = useFormingBar && data.forming_bar_view ? data.forming_bar_view.results : data.results
  const rows = useFormingBar ? detected : [...detected, ...(data.held_results ?? [])]
  return rows.filter(row => isShownPattern(row.pattern))
}

export const matchesWatchFilter = (row: PatternWatchRow, filter: string) => (
  filter === 'all'
  || (filter === 'detected' && row.watch?.detected !== false)
  || (filter === 'held' && row.watch?.detected === false)
  || row.watch?.status === filter
)
