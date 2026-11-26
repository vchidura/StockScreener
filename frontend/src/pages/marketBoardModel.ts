import type { ChartDataPoint, MarketBoardInstrument } from '../services/api'

/** Pure helpers of the Market Conditions board: formatting, scales and the series the charts draw. */

export const isNumber = (value: number | null | undefined): value is number => value != null && Number.isFinite(value)

export const formatPercent = (value: number | null | undefined, digits = 2) =>
  isNumber(value) ? `${value > 0 ? '+' : ''}${(value * 100).toFixed(digits)}%` : '—'

/** A difference between two returns, in percentage points. */
export const formatPoints = (value: number | null | undefined, digits = 2) =>
  isNumber(value) ? `${value > 0 ? '+' : ''}${(value * 100).toFixed(digits)} pp` : '—'

export const formatShare = (value: number | null | undefined, digits = 0) =>
  isNumber(value) ? `${(value * 100).toFixed(digits)}%` : '—'

export const formatPrice = (value: number | null | undefined) =>
  isNumber(value) ? value.toLocaleString('en-US', { style: 'currency', currency: 'USD' }) : '—'

const compact = new Intl.NumberFormat('en-US', { notation: 'compact', maximumFractionDigits: 1 })
export const formatCompact = (value: number | null | undefined) =>
  isNumber(value) ? `${value > 0 ? '+' : ''}${compact.format(value)}` : '—'

/** Signed dollars, compact: +$1.2M. */
export const formatDollars = (value: number | null | undefined) =>
  isNumber(value) ? `${value < 0 ? '-' : value > 0 ? '+' : ''}$${compact.format(Math.abs(value))}` : '—'

export const polarity = (value: number | null | undefined) =>
  !isNumber(value) || value === 0 ? '' : value > 0 ? 'mb-up' : 'mb-down'

const shortDay = new Intl.DateTimeFormat('en-US', { timeZone: 'UTC', month: 'short', day: 'numeric' })
const longDay = new Intl.DateTimeFormat('en-US', { timeZone: 'UTC', weekday: 'short', month: 'short', day: 'numeric', year: 'numeric' })
export const formatSession = (session: string, long = false) =>
  (long ? longDay : shortDay).format(new Date(`${session}T00:00:00Z`))

const clock = new Intl.DateTimeFormat('en-US', { timeZone: 'America/New_York', hour: 'numeric', minute: '2-digit' })
export const formatClock = (seconds: number) => clock.format(new Date(seconds * 1000))

// Nov 26 (user, Market Board status strip): what the tracked tickers are and where the market's day stands.

const plural = (count: number, one: string, many: string) => `${count} ${count === 1 ? one : many}`

/** "132 stocks · 11 sector ETFs · 4 index and other ETFs" for the instruments that have a ticker. */
export function tickerBreakdown(instruments: ReadonlyArray<Pick<MarketBoardInstrument, 'kind' | 'ticker'>>): { total: number; text: string } {
  let stocks = 0, sectors = 0, other = 0
  for (const item of instruments) {
    if (!item.ticker) continue                     // synthetic sector rows have no ticker
    if (item.kind === 'STOCK') stocks += 1
    else if (item.kind === 'SECTOR_ETF') sectors += 1
    else other += 1                                // benchmarks (SPY, QQQ, IWM) and other ETFs (SMH)
  }
  const parts = [
    stocks ? plural(stocks, 'stock', 'stocks') : null,
    sectors ? plural(sectors, 'sector ETF', 'sector ETFs') : null,
    other ? plural(other, 'index or other ETF', 'index and other ETFs') : null,
  ].filter(Boolean)
  return { total: stocks + sectors + other, text: parts.join(' · ') }
}

export type MarketHoursWindow = { is_trading_session: boolean; session_open: string | null; session_close: string | null }

const closeClock = new Intl.DateTimeFormat('en-US', { timeZone: 'America/New_York', hour: '2-digit', minute: '2-digit', hourCycle: 'h23' })

/** Where today's session stands on the exchange calendar (`/equity/notification-window`), e.g. "Open · closes 4:00 PM
 * ET", "Closed at 1:00 PM ET (early close)"; null when the calendar is not loaded. `format` writes a time ("4:00 PM ET"). */
export function marketHoursText(window: MarketHoursWindow | null | undefined, now: number, format: (iso: string) => string): string | null {
  if (!window) return null
  if (!window.is_trading_session) return 'No trading session today'
  const open = window.session_open ? Date.parse(window.session_open) : NaN
  const close = window.session_close ? Date.parse(window.session_close) : NaN
  if (!Number.isFinite(open) || !Number.isFinite(close)) return null
  const early = closeClock.format(new Date(close)) !== '16:00'
  const closeText = format(window.session_close!)
  if (now < open) return `Opens ${format(window.session_open!)}${early ? ` · early close ${closeText}` : ''}`
  if (now < close) return `Open · closes ${closeText}${early ? ' (early close)' : ''}`
  return `Closed at ${closeText}${early ? ' (early close)' : ''}`
}
const newYorkDate = new Intl.DateTimeFormat('en-CA', { timeZone: 'America/New_York' })
export const sessionOf = (seconds: number) => newYorkDate.format(new Date(seconds * 1000))

export const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec']
export const WEEKDAYS = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri']

export const STATE_LABELS: Record<string, string> = {
  LEADING_STRENGTHENING: 'Leading · strengthening',
  LEADING_WEAKENING: 'Leading · weakening',
  LAGGING_IMPROVING: 'Lagging · improving',
  LAGGING_DETERIORATING: 'Lagging · deteriorating',
}

export function niceTicks(low: number, high: number, count = 4): number[] {
  if (!(high > low)) return [low]
  const raw = (high - low) / count
  const magnitude = 10 ** Math.floor(Math.log10(raw))
  const step = [1, 2, 2.5, 5, 10].map(multiple => multiple * magnitude).find(value => value >= raw) ?? raw
  const ticks: number[] = []
  for (let value = Math.ceil(low / step) * step; value <= high + step * 1e-9; value += step) {
    ticks.push(Math.abs(value) < step * 1e-9 ? 0 : value)
  }
  return ticks
}

/** The value at `fraction` (0-1) of the sorted absolute values: the colour scale's end, so one outlier does not flatten the rest. */
export function scaleEnd(values: number[], fraction = 0.98): number {
  const sorted = values.map(Math.abs).filter(Number.isFinite).sort((left, right) => left - right)
  if (!sorted.length) return 0
  return sorted[Math.min(sorted.length - 1, Math.floor(fraction * sorted.length))]
}

/** Each close as a change from the first close of the window; null before a series starts. */
export function indexed(series: Array<number | null> | undefined, sessions: number): Array<number | null> {
  const window = (series ?? []).slice(-(sessions + 1))
  const base = window.find(isNumber)
  return window.map(value => (isNumber(value) && base ? value / base - 1 : null))
}

export const spread = (left: Array<number | null>, right: Array<number | null>) =>
  left.map((value, index) => (isNumber(value) && isNumber(right[index]) ? value - (right[index] as number) : null))

export interface TideSeries {
  times: number[]
  session: string | null
  /** Per ticker: change from the baseline at each time; null where that ticker has no bar. */
  changes: Record<string, Array<number | null>>
  /** Cumulative volume of the up bars minus the down bars of `volumeTicker`. */
  volume: Array<number | null>
  baseline: 'PRIOR_CLOSE' | 'OPEN'
}

/**
 * One session's 5-minute bars of several tickers on one time axis. The baseline is the prior close when the bars
 * are the board's own session (so the last point equals the day change the tables show), otherwise the open.
 */
export function buildTide(
  bars: Record<string, ChartDataPoint[] | undefined>, instruments: Record<string, MarketBoardInstrument | undefined>,
  volumeTicker: string,
): TideSeries {
  const latest = Object.values(bars).flatMap(points => points ?? []).reduce((time, bar) => Math.max(time, bar.time), 0)
  const session = latest ? sessionOf(latest) : null
  const daily: Record<string, ChartDataPoint[]> = {}
  for (const [ticker, points] of Object.entries(bars)) {
    daily[ticker] = (points ?? []).filter(bar => sessionOf(bar.time) === session)
  }
  const times = [...new Set(Object.values(daily).flatMap(points => points.map(bar => bar.time)))].sort((left, right) => left - right)
  const prior = (ticker: string) => {
    const item = instruments[ticker]
    return item && item.session === session && isNumber(item.close) && isNumber(item.return1) ? item.close / (1 + item.return1) : null
  }
  const usePrior = Object.keys(daily).every(ticker => !daily[ticker].length || prior(ticker) != null)
  const changes: Record<string, Array<number | null>> = {}
  for (const [ticker, points] of Object.entries(daily)) {
    const base = usePrior ? prior(ticker) : points[0]?.open
    const byTime = new Map(points.map(bar => [bar.time, bar.close]))
    changes[ticker] = times.map(time => (base && byTime.has(time) ? (byTime.get(time) as number) / base - 1 : null))
  }
  const volumeBars = new Map((daily[volumeTicker] ?? []).map(bar => [bar.time, bar]))
  let total = 0
  const volume = times.map(time => {
    const bar = volumeBars.get(time)
    if (!bar) return null
    total += bar.close > bar.open ? bar.volume : bar.close < bar.open ? -bar.volume : 0
    return total
  })
  return { times, session, changes, volume, baseline: usePrior ? 'PRIOR_CLOSE' : 'OPEN' }
}
