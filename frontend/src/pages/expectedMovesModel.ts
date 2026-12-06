import type { ExpectedMoveBand, ExpectedMovePeriod, ExpectedMovesRead } from '../services/api'

/** Dec 5 (user): pure helpers of the Market Conditions expected-moves chart (SPY / QQQ). */

export const PERIOD_LABELS: Record<ExpectedMovePeriod, string> = { daily: 'Daily', weekly: 'Weekly', monthly: 'Monthly' }

/** A band drawn across slots of the chart: slots 0..n-1 are the visible sessions, slot n is "next" (the session after
    the last stored close). `from` / `to` are slot indexes. */
export type BandSegment = { period: ExpectedMovePeriod; band: ExpectedMoveBand; from: number; to: number; current: boolean }

/** The bands with a level whose period overlaps the visible sessions or is the next one. A band that has not started
    by the last stored session (the next session, next week or month) sits in the "next" slot; one still running
    (this week or month) reaches into it. */
export function bandSegments(read: ExpectedMovesRead | undefined, sessions: string[], periods: ExpectedMovePeriod[]): BandSegment[] {
  if (!read || !sessions.length) return []
  const first = sessions[0], last = sessions[sessions.length - 1], next = sessions.length
  const segments: BandSegment[] = []
  for (const period of periods) {
    for (const band of read.bands[period] ?? []) {
      if (band.upper == null || band.lower == null || band.end < first) continue
      if (band.start > last) {
        segments.push({ period, band, from: next, to: next, current: true })
        continue
      }
      const from = Math.max(0, sessions.findIndex(session => session >= band.start))
      const running = band.end > last
      let to = next
      if (!running) for (to = sessions.length - 1; to > from && sessions[to] > band.end; to -= 1) { /* last session inside */ }
      segments.push({ period, band, from, to, current: running })
    }
  }
  return segments
}

/** The band in force for the next session, the current (or next) week and month: the newest of each period. */
export function currentBands(read: ExpectedMovesRead | undefined): Array<{ period: ExpectedMovePeriod; band: ExpectedMoveBand }> {
  if (!read) return []
  return (['daily', 'weekly', 'monthly'] as ExpectedMovePeriod[]).flatMap(period => {
    const rows = read.bands[period] ?? []
    const band = rows[rows.length - 1]
    return band ? [{ period, band }] : []
  })
}

/** How often completed periods ended inside their band, and how often price reached an edge on the way. */
export function bandRecord(bands: ExpectedMoveBand[]) {
  const done = bands.filter(band => band.outcome?.complete && band.upper != null)
  return {
    periods: done.length,
    inside: done.filter(band => band.outcome?.closed === 'INSIDE').length,
    touched: done.filter(band => band.outcome?.touched_upper || band.outcome?.touched_lower).length,
  }
}

export const formatMove = (band: ExpectedMoveBand) =>
  band.move == null ? '—' : `± ${band.move.toFixed(2)}${band.move_fraction == null ? '' : ` (${(band.move_fraction * 100).toFixed(1)}%)`}`

export const BAND_REASONS: Record<string, string> = {
  NO_EXPIRY_IN_PERIOD: 'no expiry inside the period was captured',
  STRADDLE_UNQUOTED: 'no strike near the close was quoted on both sides',
}
