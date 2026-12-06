import type { ChartDataPoint, MarketBoardInstrument, MarketBoardRegimeMarket, MarketBoardResponse } from '../services/api'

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

// Dec 2 (user): the market regime rows. Words first, so a reader never depends on the colour.
export function regimeTrendText(trend: MarketBoardRegimeMarket['trend'], average = 200): { side: string; detail: string } {
  if (!trend) return { side: 'Not enough history', detail: `needs ${average} stored daily sessions` }
  const run = `${trend.complete ? '' : 'at least '}${trend.sessions} session${trend.sessions === 1 ? '' : 's'}`
  return {
    side: `${trend.above ? '▲ Above' : '▼ Below'} by ${Math.abs(trend.distance * 100).toFixed(1)}%`,
    detail: `${trend.above ? 'above' : 'below'} its ${average}-day average for ${run}`,
  }
}

export function regimeDayText(day: MarketBoardRegimeMarket['day'], minimum = 120): { state: string; detail: string } {
  if (!day) return { state: '—', detail: 'no move for this session' }
  const move = `${day.move > 0 ? '+' : ''}${(day.move * 100).toFixed(2)}%`
  if (day.state == null || day.usual_move == null) {
    return { state: move, detail: `usual move needs ${minimum} stored sessions (${day.sessions} so far)` }
  }
  const times = day.usual_move > 0 ? Math.abs(day.move) / day.usual_move : null
  return {
    state: day.state === 'VOLATILE' ? 'Volatile' : 'Calm',
    detail: `${move} against a usual ${(day.usual_move * 100).toFixed(2)}%${times == null ? '' : ` (${times.toFixed(1)}×)`}`,
  }
}

/**
 * Per session, for the regime ribbon: which side of its long average the close was on, and whether the session was
 * calm or volatile by the board's rule (its move against the median size of the moves before it, up to `window` of
 * them and at least `minimum`). From the closes the board carries (about a year), so the early sessions have no state
 * and the later ones use fewer prior moves than the backend; `latest` (the backend's own state) replaces the last one.
 */
export function regimeHistory(closes: Array<number | null>, averages: Array<number | null>, latest: 'CALM' | 'VOLATILE' | null = null,
  minimum = 120, window = 252) {
  const moves = closes.map((close, at) => (at > 0 && isNumber(close) && isNumber(closes[at - 1]) && (closes[at - 1] as number) > 0 ? close / (closes[at - 1] as number) - 1 : null))
  const trend = closes.map((close, at) => {
    const average = averages[at]
    return isNumber(close) && isNumber(average) ? (close > average ? 'UP' : 'DOWN') : null
  })
  const session = moves.map((move, at) => {
    if (!isNumber(move)) return null
    const sizes = moves.slice(Math.max(1, at - window), at).filter(isNumber).map(Math.abs).sort((a, b) => a - b)
    if (sizes.length < minimum) return null
    const middle = sizes.length / 2
    const usual = sizes.length % 2 ? sizes[Math.floor(middle)] : (sizes[middle - 1] + sizes[middle]) / 2
    return Math.abs(move) > usual ? 'VOLATILE' : 'CALM'
  })
  if (latest && session.length) session[session.length - 1] = latest
  return { trend: trend as Array<'UP' | 'DOWN' | null>, session: session as Array<'CALM' | 'VOLATILE' | null> }
}

/** Dec 5 (user): the annualised standard deviation of the last `window` daily returns at each session (the board's
    `volatility20` rule: sample deviation, x252), null until a full window exists. */
export function rollingVolatility(closes: Array<number | null>, window = 20) {
  const moves = closes.map((close, at) => (at > 0 && isNumber(close) && isNumber(closes[at - 1]) && (closes[at - 1] as number) > 0 ? close / (closes[at - 1] as number) - 1 : null))
  return moves.map((_, at) => {
    if (at < window) return null
    const values = moves.slice(at - window + 1, at + 1)
    if (!values.every(isNumber)) return null
    const numbers = values as number[]
    const mean = numbers.reduce((sum, value) => sum + value, 0) / window
    return Math.sqrt(numbers.reduce((sum, value) => sum + (value - mean) ** 2, 0) / (window - 1) * 252)
  })
}

/** Share of the known values strictly below the latest one, with their count; null without two known values. */
export function rankLatest(values: Array<number | null>) {
  const known = values.filter(isNumber)
  const now = [...values].reverse().find(isNumber)
  if (now == null || known.length < 2) return null
  return { value: now, below: known.filter(value => value < now).length / known.length, count: known.length }
}

export interface RegimeScore {
  ticker: string
  close: number | null
  /** Close against each average, as a fraction (+0.02 = 2% above). */
  distance: Record<'20' | '50' | '200', number | null>
  /** 50-day against 200-day: side, the session it crossed (null if the stored averages do not reach it), sessions since. */
  cross: { above: boolean; since: string | null; sessions: number } | null
  /** Change of the 200-day average over the last 20 sessions. */
  slope200: number | null
  returns: { week: number | null; month: number | null; quarter: number | null; ytd: number | null }
  /** Close against the highest close of the stored year (<= 0). */
  drawdown: number | null
  volatility: { now: number | null; below: number | null; count: number; band: 'LOW' | 'NORMAL' | 'HIGH' | null }
  /** Sessions in the last 20 with a move larger than the usual move (the board's calm / volatile rule). */
  volatileSessions: { count: number; of: number }
  /** Per session over the stored closes, for the ribbon. */
  history: { trend: Array<'UP' | 'DOWN' | null>; cross: Array<'ABOVE' | 'BELOW' | null>; volatility: Array<'LOW' | 'NORMAL' | 'HIGH' | null> }
}

/**
 * Dec 5 (user: calm / volatile is one attribute of a regime, not a class): one index's regime attributes - trend
 * against its averages, the 50/200 cross, the 200-day's slope, momentum, drawdown and volatility - from the board's
 * stored closes (`closes`, aligned with the tail of `calendar`) and the calendar-aligned averages.
 */
export function regimeScore(ticker: string, closes: Array<number | null>, calendar: string[], averages: Record<'20' | '50' | '200', Array<number | null> | undefined>,
  dayState: 'CALM' | 'VOLATILE' | null = null, minimum = 120): RegimeScore {
  const size = closes.length
  const labels = calendar.slice(-size)
  const tail = (values: Array<number | null> | undefined) => {
    const known = values ?? []
    return known.length >= size ? known.slice(-size) : [...new Array<null>(size - known.length).fill(null), ...known]
  }
  const a20 = tail(averages['20']), a50 = tail(averages['50']), a200 = tail(averages['200'])
  const last = size - 1
  const close = size ? closes[last] : null
  const away = (average: number | null) => (isNumber(close) && isNumber(average) && average > 0 ? close / average - 1 : null)
  const crossHistory = a50.map((value, at) => (isNumber(value) && isNumber(a200[at]) ? (value > (a200[at] as number) ? 'ABOVE' : 'BELOW') : null))
  let cross: RegimeScore['cross'] = null
  const side = crossHistory[last]
  if (side) {
    let at = last
    while (at > 0 && crossHistory[at - 1] === side) at -= 1
    const known = at > 0 && crossHistory[at - 1] != null
    cross = { above: side === 'ABOVE', since: known ? labels[at] ?? null : null, sessions: last - at + (known ? 0 : 1) }
  }
  const change = (sessions: number) => (size > sessions && isNumber(close) && isNumber(closes[last - sessions]) ? close / (closes[last - sessions] as number) - 1 : null)
  const year = labels[last]?.slice(0, 4)
  const lastOfPrior = labels.reduce<number>((found, label, at) => (label.slice(0, 4) < (year ?? '') ? at : found), -1)
  const ytd = lastOfPrior >= 0 && isNumber(close) && isNumber(closes[lastOfPrior]) ? close / (closes[lastOfPrior] as number) - 1 : null
  const knownCloses = closes.filter(isNumber)
  const high = knownCloses.length ? Math.max(...knownCloses) : null
  const volSeries = rollingVolatility(closes)
  const rank = rankLatest(volSeries)
  const sortedVol = volSeries.filter(isNumber).sort((a, b) => a - b)
  const third = (share: number) => sortedVol[Math.min(sortedVol.length - 1, Math.floor(sortedVol.length * share))]
  const band = (value: number | null): 'LOW' | 'NORMAL' | 'HIGH' | null => (!isNumber(value) || sortedVol.length < 3 ? null
    : value < third(1 / 3) ? 'LOW' : value >= third(2 / 3) ? 'HIGH' : 'NORMAL')
  const days = regimeHistory(closes, a200, dayState, minimum).session.slice(-20).filter((state): state is 'CALM' | 'VOLATILE' => state != null)
  return {
    ticker, close,
    distance: { 20: away(a20[last]), 50: away(a50[last]), 200: away(a200[last]) },
    cross,
    slope200: size > 20 && isNumber(a200[last]) && isNumber(a200[last - 20]) ? (a200[last] as number) / (a200[last - 20] as number) - 1 : null,
    returns: { week: change(5), month: change(21), quarter: change(63), ytd },
    drawdown: isNumber(close) && isNumber(high) && high > 0 ? close / high - 1 : null,
    volatility: { now: rank?.value ?? null, below: rank?.below ?? null, count: rank?.count ?? 0, band: band(rank?.value ?? null) },
    volatileSessions: { count: days.filter(state => state === 'VOLATILE').length, of: days.length },
    history: {
      trend: closes.map((value, at) => (isNumber(value) && isNumber(a200[at]) ? (value > (a200[at] as number) ? 'UP' : 'DOWN') : null)),
      cross: crossHistory as Array<'ABOVE' | 'BELOW' | null>,
      volatility: volSeries.map(band),
    },
  }
}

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

/** The sector rows of a board, shared by Market Conditions (its summary) and Sector Performance. Sector ETFs are the
    sector rows; the average of tracked stocks stands in only when no sector ETF is tracked. SPY and QQQ are the
    yardsticks; other broad ETFs (IWM) are reference rows beside the sectors. */
export function boardSectors(board: Pick<MarketBoardResponse, 'instruments' | 'benchmarks'> | undefined) {
  const instruments = board?.instruments ?? []
  const benchmarks = board?.benchmarks ?? []
  const etfSectors = instruments.filter(item => item.kind === 'SECTOR_ETF')
  const stockSectors = instruments.filter(item => item.kind === 'SECTOR')
  const sectorView: 'etfs' | 'stocks' = !etfSectors.length && stockSectors.length ? 'stocks' : 'etfs'
  const sectors = sectorView === 'etfs' ? etfSectors : stockSectors
  const broad = instruments.filter(item => item.kind === 'BENCHMARK' && !benchmarks.includes(item.key))
  return { etfSectors, stockSectors, sectorView, sectors, broad, choices: [...broad, ...sectors] }
}

/** The yardstick row and the strongest and weakest sector over 20 sessions against it. */
export function boardRead(board: Pick<MarketBoardResponse, 'instruments'>, benchmark: string, sectors: MarketBoardInstrument[]) {
  const market = board.instruments.find(item => item.key === benchmark)
  const ranked = sectors.filter(item => isNumber(item.relative?.[benchmark]?.['20']))
    .sort((left, right) => (right.relative?.[benchmark]?.['20'] as number) - (left.relative?.[benchmark]?.['20'] as number))
  return { market, strongest: ranked[0], weakest: ranked.length > 1 ? ranked[ranked.length - 1] : undefined }
}

/** Dec 5 (user, Sector Performance 1W): the last `sessions` sessions of intraday bars for each ticker on one time axis,
    each as its change from its own close before the window (its last bar of the session before; the first bar's open when
    the bars do not reach that far), with the cumulative up-minus-down volume of `volumeTicker` across the window. */
export function buildWindow(
  bars: Record<string, ChartDataPoint[] | undefined>, volumeTicker: string, sessions: number,
): TideSeries & { sessions: string[] } {
  const all = [...new Set(Object.values(bars).flatMap(points => (points ?? []).map(bar => sessionOf(bar.time))))].sort()
  const window = all.slice(-sessions)
  const first = window[0]
  const inWindow = new Set(window)
  const changes: Record<string, Array<number | null>> = {}
  const kept: Record<string, ChartDataPoint[]> = {}
  let baseline: 'PRIOR_CLOSE' | 'OPEN' = 'PRIOR_CLOSE'
  for (const [ticker, points] of Object.entries(bars)) {
    const sorted = [...(points ?? [])].sort((left, right) => left.time - right.time)
    kept[ticker] = sorted.filter(bar => inWindow.has(sessionOf(bar.time)))
    const before = sorted.filter(bar => first != null && sessionOf(bar.time) < first)
    if (kept[ticker].length && !before.length) baseline = 'OPEN'
  }
  const times = [...new Set(Object.values(kept).flatMap(points => points.map(bar => bar.time)))].sort((left, right) => left - right)
  for (const [ticker, points] of Object.entries(kept)) {
    const sorted = [...(bars[ticker] ?? [])].sort((left, right) => left.time - right.time)
    const earlier = sorted.filter(bar => first != null && sessionOf(bar.time) < first)
    const prior = earlier.length ? earlier[earlier.length - 1].close : undefined
    const base = baseline === 'PRIOR_CLOSE' ? prior : points[0]?.open
    const byTime = new Map(points.map(bar => [bar.time, bar.close]))
    changes[ticker] = times.map(time => (base && byTime.has(time) ? (byTime.get(time) as number) / base - 1 : null))
  }
  const volumeBars = new Map((kept[volumeTicker] ?? []).map(bar => [bar.time, bar]))
  let total = 0
  const volume = times.map(time => {
    const bar = volumeBars.get(time)
    if (!bar) return null
    total += bar.close > bar.open ? bar.volume : bar.close < bar.open ? -bar.volume : 0
    return total
  })
  return { times, session: window.length ? window[window.length - 1] : null, sessions: window, changes, volume, baseline }
}
