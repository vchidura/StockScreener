import { useMemo, type ReactNode } from 'react'
import { keepPreviousData, useQuery } from '@tanstack/react-query'
import { Link, useSearchParams } from 'react-router-dom'
import { AlertTriangle, BookOpen, Database, History, Radio, Table2 } from 'lucide-react'
import {
  getStrategyBoard, type BearishBounceResult, type FibonacciResult, type FVGResult, type GapResult, type MAResult,
  type MomentumPullbackResult, type StrategyBoard, type StrategyBoardContext, type StrategyBoardPage, type StrategyBoardScanner,
} from '../services/api'
import { usePublishPageContext } from '../layout/pageContext'
import { useSessionDate } from '../layout/sessionDate'
import { formatPercent, formatPrice, formatSession, isNumber, polarity, sessionOf } from './marketBoardModel'
import { Section, Segmented } from './MarketConditionsPage'
import { LaneStrip } from './StockResearchPage'
import { useTypedFilter } from './typedFilter'
import './OptionsFlowPage.css'
import './OptionsOverviewPage.css'
import './MarketConditionsPage.css'
import './StockResearchPage.css'
import './AllTickersBoard.css'
import './strategyBoards.css'

/* Strategy pages (Nov 26, user). One frame for the five pages: a strip under the header, one row of controls, the
   strategy's table with a small graphic of where price is, what followed its setups, and the rules as computed.
   Rows come from /api/strategies/board (the API holds the release in memory); nothing here needs a release pin. */

type Interval = '1d' | '1h'
type Column<Row> = { key: string; label: string; title?: string; left?: boolean; value: (row: Row) => number | string | null; cell: (row: Row) => ReactNode }
type Frame<Scanners> = { board: StrategyBoard<Scanners>; interval: Interval; q: string; params: URLSearchParams; set: (changes: Record<string, string>) => void; context: (ticker: string) => StrategyBoardContext | undefined }

const dash = <span className="mb-faint">—</span>
const sectorName = (sector: string | null | undefined) => (sector ?? 'No sector').replace(/^IT - /, '')
/** A number already in percent units (2.5 means 2.5%). */
const pct = (value: number | null | undefined, digits = 2, sign = true) =>
  isNumber(value) ? `${sign && value > 0 ? '+' : ''}${value.toFixed(digits)}%`.replace('-', '−') : '—'
const signedPct = (value: number | null | undefined, digits = 2) => (isNumber(value) ? <span className={polarity(value)}>{pct(value, digits)}</span> : dash)
const fraction = (value: number | null | undefined, digits = 1) => (isNumber(value) ? <span className={polarity(value)}>{formatPercent(value, digits)}</span> : dash)
const price = (value: number | null | undefined) => (isNumber(value) ? formatPrice(value) : '—')
const plural = (count: number, word: string) => `${count} ${word}${count === 1 ? '' : 's'}`
const side = (long: boolean, text: string) => <span className={`st-side ${long ? 'st-side--long' : 'st-side--short'}`}>{text}</span>
const clamp = (value: number, low: number, high: number) => Math.min(high, Math.max(low, value))
/** P1-2 (Nov 28): the API's answer when the cohort has no 1h strategy release at all (realtime/strategy_board.py
    StrategyBoardReader.read; services/api.ts storedReadError keeps its status). Nov 27: every hourly read got it all
    session, as no live job publishes 1h releases. Any other failure (timeout, 5xx, another 503) does not mean "none". */
const hourlyReleaseMissing = (error: unknown) => (error as { status?: number } | null)?.status === 503
  && /^No retained 1h strategy release\b/.test((error as Error | null)?.message ?? '')

function TickerCell({ ticker, context }: { ticker: string; context?: StrategyBoardContext }) {
  return (
    <span className="at-ticker"><Link to={`/ticker/${ticker}`} title={`Open ${ticker} chart and trade plan`}>{ticker}</Link>
      {context?.sector && <small>{sectorName(context.sector)}</small>}
      <Link className="at-research" to={`/stocks/research?ticker=${ticker}`} title={`Research ${ticker}`} aria-label={`Research ${ticker}`}>research →</Link></span>
  )
}

/** The columns every strategy table ends with: the stock's own trend, strength against SPY, and the strategy's recent sessions. */
function contextColumns<Row extends { ticker: string }>(frame: Frame<unknown>, factOf: string | ((row: Row) => string), label: string): Column<Row>[] {
  const of = (row: Row) => frame.context(row.ticker)
  const fact = (row: Row) => (typeof factOf === 'string' ? factOf : factOf(row))
  const columns: Column<Row>[] = [
    { key: 'trend', label: 'Stock trend', left: true, title: 'The stock’s own trend state from Stocks Research (20, 50 and 200-day averages)', value: row => of(row)?.trend ?? null,
      cell: row => { const item = of(row); return item?.trend_label ? <span className={polarity(item.trend)}>{item.trend_label}</span> : dash } },
    { key: 'spy', label: 'vs SPY 20d', title: 'Return over 20 sessions minus SPY’s', value: row => of(row)?.relative_spy ?? null, cell: row => fraction(of(row)?.relative_spy) },
  ]
  if (frame.interval === '1d' && frame.board.sessions.length) columns.push({
    key: 'history', label: `${frame.board.sessions.length} sessions`, title: `${label} on each of the last ${frame.board.sessions.length} sessions: above the line long, below short; faint is context only`,
    value: row => of(row)?.run?.[fact(row)] ?? null,
    cell: row => { const item = of(row); const cells = item?.lanes?.[fact(row)]; const run = item?.run?.[fact(row)] ?? 0
      return cells?.length ? <span className="st-history"><LaneStrip cells={cells} width={60} height={14} label={`${row.ticker} ${label} over ${cells.length} sessions`} />
        <small>{run ? (run >= cells.length ? `${run}+` : run) : ''}</small></span> : dash },
  })
  return columns
}

function Table<Row extends { ticker: string }>({ frame, columns, rows, defaultSort, defaultDescending = true, rowKey, empty }: {
  frame: Frame<unknown>; columns: Column<Row>[]; rows: Row[]; defaultSort: string; defaultDescending?: boolean; rowKey: (row: Row, index: number) => string; empty: string
}) {
  const sortKey = frame.params.get('sort') ?? defaultSort
  const sorter = columns.find(column => column.key === sortKey) ?? columns.find(column => column.key === defaultSort) ?? columns[0]
  const direction = frame.params.get('dir')
  const descending = direction ? direction === 'desc' : sorter.key === defaultSort ? defaultDescending : sorter.key !== 'ticker'
  const sorted = [...rows].sort((first, second) => {
    const a = sorter.value(first)
    const b = sorter.value(second)
    if (a == null || b == null) return a == null ? (b == null ? 0 : 1) : -1
    const compared = typeof a === 'string' ? a.localeCompare(String(b)) : a - (b as number)
    return descending ? -compared : compared
  })
  if (!rows.length) return <p className="ov-empty">{empty}</p>
  return (
    <div className="flow-table-wrap at-wrap"><table className="flow-table mb-table sr-table at-table st-table">
      <thead><tr>{columns.map(column => (
        <th key={column.key} scope="col" title={column.title} className={column.left ? 'at-left' : ''} aria-sort={sorter.key === column.key ? (descending ? 'descending' : 'ascending') : undefined}>
          <button type="button" className={`flow-sort${sorter.key === column.key ? ' is-active' : ''}`}
            onClick={() => frame.set(sorter.key === column.key ? { dir: descending ? 'asc' : 'desc' } : { sort: column.key, dir: '' })}>
            {column.label}{sorter.key === column.key ? (descending ? ' ↓' : ' ↑') : ''}</button>
        </th>
      ))}</tr></thead>
      <tbody>{sorted.map((row, index) => <tr key={rowKey(row, index)}>{columns.map(column => <td key={column.key} className={column.left ? 'at-left' : ''}>{column.cell(row)}</td>)}</tr>)}</tbody>
    </table></div>
  )
}

const HORIZONS = ['5', '10', '20']

/** What followed each active setup across the tracked universe (daily history only). */
function Outcomes({ board, labels }: { board: StrategyBoard<unknown>; labels: Record<string, string> }) {
  const keys = Object.keys(labels).filter(key => HORIZONS.some(horizon => (board.outcomes[key]?.[horizon]?.n ?? 0) > 0))
  if (board.interval !== '1d') return null
  return (
    <Section icon={<History size={17} />} title="What followed these setups"
      detail="Every time a setup began on any tracked ticker in the stored history: the move in the setup’s direction 5, 10 and 20 sessions later. “Beyond usual drift” subtracts what the same stocks did over any such stretch. A measure of the past, not a forecast.">
      {keys.length ? (
        <div className="flow-table-wrap"><table className="flow-table mb-table sr-table st-table st-outcomes">
          <thead><tr><th scope="col" className="at-left">Setup</th>{HORIZONS.map(horizon => <th key={horizon} scope="col" colSpan={4}>{horizon} sessions later</th>)}</tr>
            <tr><th />{HORIZONS.map(horizon => ['Setups', 'Moved its way', 'Median', 'Beyond usual drift'].map(name => <th key={horizon + name} scope="col">{name}</th>))}</tr></thead>
          <tbody>{keys.map(key => (
            <tr key={key}><td className="at-left">{labels[key]}</td>
              {HORIZONS.map(horizon => { const stats = board.outcomes[key]?.[horizon]
                return [<td key={`${horizon}n`}>{stats?.n ?? 0}</td>, <td key={`${horizon}h`}>{isNumber(stats?.hit) ? formatPercent(stats.hit, 0) : '—'}</td>,
                  <td key={`${horizon}m`}>{fraction(stats?.median)}</td>, <td key={`${horizon}e`}>{fraction(stats?.excess)}</td>] })}
            </tr>
          ))}</tbody>
        </table></div>
      ) : <p className="ov-empty">{board.facts?.available ? 'No setup in the stored history has enough later sessions to measure yet.' : 'The strategy history is not recorded yet, so there is nothing to measure. It starts once the daily job records sessions.'}</p>}
    </Section>
  )
}

function Rules({ title, children }: { title: string; children: ReactNode }) {
  return (
    <details className="st-rules">
      <summary><BookOpen size={15} aria-hidden="true" />How {title} is computed</summary>
      <div>{children}</div>
    </details>
  )
}

type PageSpec<Scanners> = {
  page: StrategyBoardPage; title: string; eyebrow: string; detail: string; scanners: Record<string, string>
  brief: (board: StrategyBoard<Scanners>, params: URLSearchParams) => ReactNode
  controls: (frame: Frame<Scanners>) => ReactNode
  body: (frame: Frame<Scanners>) => ReactNode
  rules: (interval: Interval) => ReactNode
}

function StrategyPage<Scanners extends Record<string, StrategyBoardScanner<{ ticker: string }>>>({ spec }: { spec: PageSpec<Scanners> }) {
  const [params, setParams] = useSearchParams()
  const interval: Interval = params.get('interval') === '1h' ? '1h' : '1d'
  const { pinned } = useSessionDate()
  const [q, setQ] = useTypedFilter(`strategy:${spec.page}`, params.get('q') ?? '')
  const set = (changes: Record<string, string>) => setParams(current => {
    const next = new URLSearchParams(current)
    for (const [key, value] of Object.entries(changes)) { if (value) next.set(key, value); else next.delete(key) }
    return next
  }, { replace: true })
  const query = useQuery({
    queryKey: ['strategy-board', spec.page, interval], queryFn: () => getStrategyBoard<Scanners>(spec.page, interval),
    placeholderData: keepPreviousData, refetchInterval: 60_000, retry: false,
  })
  /* P1-2 (Nov 28): the Hourly button follows the data. While the API has no 1h release for the cohort (Nov 27: no live
     job publishes one) it is disabled with a note; once a release exists the same read succeeds and the button turns on
     by itself. The check shares the hourly board's cache entry, so choosing Hourly then needs no second read. */
  const hourly = useQuery({
    queryKey: ['strategy-board', spec.page, '1h'], queryFn: () => getStrategyBoard<Scanners>(spec.page, '1h'),
    enabled: interval === '1d', staleTime: 300_000, refetchInterval: interval === '1d' ? 300_000 : false, retry: false,
  })
  const hourlyUnpublished = interval === '1d' && hourlyReleaseMissing(hourly.error)
  const board = query.data && query.data.interval === interval ? query.data : undefined
  const sectors = useMemo(() => [...new Set(Object.values(board?.context ?? {}).map(item => item.sector).filter((name): name is string => !!name))].sort(), [board])
  usePublishPageContext({
    eyebrow: spec.eyebrow, title: spec.title, detail: spec.detail,
    status: [{ label: interval === '1h' ? 'Hourly through' : 'Through', value: board?.session ?? 'Unavailable' }],
    // no `session`: the header then shows a fixed date. These pages have no past-date view, so a picker would mislead.
  })
  const frame: Frame<Scanners> | null = board ? { board, interval, q, params, set, context: ticker => board.context[ticker] } : null
  const coverage = board ? Object.entries(spec.scanners).map(([key, label]) => ({ label, ...board.coverage[key] })) : []
  const skipped = [...new Map(coverage.flatMap(item => item.not_evaluated ?? []).map(member => [member.ticker, member])).values()]
  const reason = (member: typeof skipped[number]) => member.reason === 'CORPORATE_ACTION_REVIEW' ? 'corporate action under review'
    : member.status === 'INSUFFICIENT_HISTORY' ? `short history (${member.available_bars ?? '?'} of ${member.required_bars ?? '?'} bars)` : (member.status ?? 'unavailable').toLowerCase().replace(/_/g, ' ')

  return (
    <div className="options-flow-page ov-page mb-page sr-page at-page st-page">
      <section className="ov-brief sr-brief" aria-label={`${spec.title} summary`}>
        <Radio size={15} aria-hidden="true" />
        <div className="ov-brief__text">
          {board ? <>
            <p>{spec.brief(board, params)}</p>
            <p className="ov-brief__facts">
              {interval === '1h' ? 'Hourly' : 'Daily'} evaluation of {board.session ? formatSession(board.session, true) : '—'} · {board.members} tracked tickers
              {coverage.map(item => ` · ${item.label}: ${item.evaluated ?? '—'} evaluated`).join('')}
              {skipped.length > 0 && ` · not evaluated: ${skipped.slice(0, 6).map(member => `${member.ticker} (${reason(member)})`).join(', ')}${skipped.length > 6 ? ` and ${skipped.length - 6} more` : ''}`}
              {board.status && board.status !== 'READY' ? ` · publication ${board.status.toLowerCase()}` : ''}
              {hourlyUnpublished ? ' · no hourly evaluation is published yet' : ''}
              {pinned && board.session && pinned !== board.session ? ` · showing the latest evaluation, not ${formatSession(pinned)}: past sessions are on Stocks Research` : ''}
            </p>
          </> : <p>{query.isError ? (query.error as Error).message : `Loading the ${interval === '1h' ? 'hourly' : 'daily'} ${spec.title} evaluation…`}</p>}
        </div>
      </section>

      <section className="ov-command" aria-label={`${spec.title} controls`}>
        <Segmented label="Bars" value={interval} onChange={value => set({ interval: value === '1h' ? '1h' : '', sort: '', dir: '' })}
          options={[{ value: '1d', label: 'Daily' }, hourlyUnpublished
            ? { value: '1h', label: 'Hourly', disabled: true, title: 'No hourly evaluation is published yet. This turns on by itself once one is.' }
            : { value: '1h', label: 'Hourly', title: 'The hourly evaluation, when one is published. It carries no stored history.' }]} />
        {frame && spec.controls(frame)}
        <label className="ov-control ov-control--select"><span>Sector</span>
          <select aria-label="Sector" value={params.get('sector') ?? ''} onChange={event => set({ sector: event.target.value })}><option value="">All sectors</option>{sectors.map(name => <option key={name} value={name}>{sectorName(name)}</option>)}</select></label>
        <label className="ov-control ov-control--select sr-pick"><span>Ticker</span>
          <input aria-label="Filter by ticker" placeholder="Filter" value={q} spellCheck={false} autoComplete="off" onChange={event => setQ(event.target.value.trim().toUpperCase())} /></label>
      </section>

      {!frame && query.isError && (
        <div className="ov-empty st-error" role="alert"><AlertTriangle size={16} aria-hidden="true" />
          {interval === '1h' ? 'No hourly evaluation is available. ' : ''}{(query.error as Error).message}
          {interval === '1h' && <button type="button" className="flow-sort" onClick={() => set({ interval: '' })}>Show the daily evaluation</button>}</div>
      )}
      {!frame && query.isPending && <p className="ov-empty" role="status"><Database size={15} aria-hidden="true" /> Reading the stored evaluation…</p>}
      {frame && spec.body(frame)}
      {frame && <Outcomes board={frame.board} labels={spec.scanners} />}
      <Rules title={spec.title}>{spec.rules(interval)}</Rules>
    </div>
  )
}

/** Rows that pass the page-wide ticker and sector filters. */
function passes<Row extends { ticker: string }>(frame: Frame<unknown>, rows: Row[]) {
  const q = frame.q
  const sector = frame.params.get('sector') ?? ''
  return rows.filter(row => (!q || row.ticker.includes(q)) && (!sector || frame.context(row.ticker)?.sector === sector))
}

// ------------------------------------------------------------------------------------------------ Gap & Imbalance

type GapScanners = { gaps: StrategyBoardScanner<GapResult>; fvg: StrategyBoardScanner<FVGResult> }
type ZoneGroup = 'new' | 'at' | 'inside' | 'far'
/* Nov 27 (user, AMD): a zone formed on the latest bar is held out of the standing lists only on the day it forms.
   From the next day it is a standing zone like any other (the Nov 23-25 fair value gap is resistance on Nov 27),
   although the page still shows the last close's evaluation until the next one is published. So "today" is the
   market's calendar date, not the evaluation's. (`__marketToday` lets a test fix the date.) */
const marketToday = () => (globalThis as { __marketToday?: string }).__marketToday ?? sessionOf(Date.now() / 1000)
type Zone = {
  ticker: string; id: string; kind: 'Opening gap' | 'Fair value gap'; long: boolean; group: ZoneGroup; low: number; high: number; close: number
  state: string; open: boolean; distance: number | null; position: number | null; formed: string; age: number | null; atr: number | null
  cls: string | null; clsTitle?: string; fill: number | null; lifecycle: string | null
  /* Nov 27 (user, AMD Nov 25): a gap whose own bar traded back into the previous bar's range left no untraded space.
     It is an event of the day it formed, not a zone: no band, no side, and it is listed only under New today. */
  event: boolean; opened: number | null; fresh: boolean
}
const GAP_CLASS: Record<string, string> = { BREAKAWAY: 'Breakaway', CONTINUATION: 'Continuation', EXHAUSTION_WATCH: 'Exhaustion watch', COMMON: 'Common', UNCLASSIFIED: 'Unclassified' }
const LIFECYCLE: Record<string, string> = { OPEN: 'none of it', PARTIALLY_FILLED: 'part', FILLED: 'all of it', SAME_SESSION_FADE: 'all, same session', FAILED: 'all, and closed beyond' }

function gapZone(row: GapResult, index: number): Zone {
  const kind = row.gap_type
  const up = row.gap_direction ? row.gap_direction === 'UP' : kind.includes('Gap Up')
  const fresh = kind.startsWith('New Gap') || kind.startsWith('Same-Session')
  const inside = kind.includes('In Gap')
  const retraced = row.gap_lifecycle === 'FILLED' || row.gap_lifecycle === 'FAILED'
  const crossed = kind.includes('(Filled') || (inside && retraced)
  const edge = up ? row.gap_high : row.gap_low
  const width = row.gap_high - row.gap_low
  const event = fresh && row.range_gap_survived === false
  // where the close sits against a zone formed on the latest bar (the scanner places only older ones)
  const within = row.last_close > row.gap_low && row.last_close < row.gap_high
  const beside = up ? row.last_close >= row.gap_high && (row.last_close - row.gap_high) / row.gap_high <= 0.02 : row.last_close <= row.gap_low && (row.gap_low - row.last_close) / row.gap_low <= 0.02
  return {
    event, fresh, opened: row.opening_gap_pct ?? null,
    ticker: row.ticker, id: `g${index}`, kind: 'Opening gap', long: up, group: fresh ? (within ? 'inside' : beside ? 'at' : 'far') : inside ? 'inside' : 'at', low: row.gap_low, high: row.gap_high, close: row.last_close,
    state: event ? (retraced || kind.startsWith('Same-Session') ? 'Fully retraced the same day' : 'Traded back into the prior range') : kind.startsWith('Same-Session') ? 'Faded the same session' : fresh ? 'New on the latest bar' : inside ? (retraced ? 'Inside, retraced before' : 'Price inside the zone') : crossed ? 'Closed through before, retest'
      // Nov 27 (user, CRWD): a release written before the scanner recorded entries has no `zone_entered`; that is
      // "not known", never "Untested".
      : (row as GapResult & { zone_entered?: boolean | null }).zone_entered ? 'Entered, not closed through'
        : (row as GapResult & { zone_entered?: boolean | null }).zone_entered === false ? 'Untested' : 'Not closed through',
    open: !crossed && !kind.startsWith('Same-Session'),
    distance: event || inside || within || !edge ? null : (row.last_close - edge) / edge * 100,
    position: (inside || (fresh && within)) && width > 0 ? clamp((row.last_close - row.gap_low) / width * 100, 0, 100) : null,
    formed: row.gap_date, age: row.gap_age_sessions ?? null, atr: row.gap_atr_ratio ?? null,
    cls: GAP_CLASS[row.gap_classification ?? 'UNCLASSIFIED'] ?? null,
    clsTitle: [row.classification_confidence ? `${row.classification_confidence.toLowerCase()} evidence` : '', ...(row.classification_reason_codes ?? []).map(code => code.toLowerCase().replace(/_/g, ' '))].filter(Boolean).join(' · '),
    fill: row.fill_pct ?? null, lifecycle: row.gap_lifecycle ?? null,
  }
}

const depthOf = (row: FVGResult) => (row as FVGResult & { fill_depth_pct?: number }).fill_depth_pct

function fvgZone(row: FVGResult, index: number, session: string | null): Zone {
  const long = row.fvg_type.startsWith('Bull')
  const inside = row.proximity === 'Inside'
  const edge = long ? row.fvg_high : row.fvg_low
  const width = row.fvg_high - row.fvg_low
  return {
    ticker: row.ticker, id: `f${index}`, kind: 'Fair value gap', long, fresh: row.gap_date === session, group: inside ? 'inside' : row.proximity === 'Near' ? 'at' : 'far',
    low: row.fvg_low, high: row.fvg_high, close: row.last_close,
    state: row.status === 'Unmitigated' ? (row.gap_date === session ? 'New on the latest bar' : 'Untested')
      : row.status === 'Partially Mitigated' ? `Entered${isNumber(depthOf(row)) ? ` ${depthOf(row)!.toFixed(0)}% deep` : ''}, not closed through` : 'Filled: closed through',
    open: row.status !== 'Mitigated', distance: inside || !edge ? null : (row.last_close - edge) / edge * 100,
    position: inside && width > 0 ? clamp((row.last_close - row.fvg_low) / width * 100, 0, 100) : null,
    formed: row.gap_date, age: null, atr: row.atr_ratio ?? null, cls: row.trend_aligned ? 'With the trend' : 'Against the trend', fill: null, lifecycle: null, event: false, opened: null,
  }
}

/** The zone and the last close on one small price scale: the band is the zone, the mark is price. */
function ZoneStrip({ zone }: { zone: Zone }) {
  if (zone.event) return <span className="st-where"><span>Opened {isNumber(zone.opened) ? `${zone.opened.toFixed(1)}% ` : ''}{zone.long ? 'higher' : 'lower'}</span><small>{isNumber(zone.fill) ? `${zone.fill.toFixed(0)}% retraced to the prior close` : 'traded back the same day'}</small></span>
  const width = 132
  const span = Math.max(zone.high - zone.low, zone.close * 0.002)
  const low = Math.min(zone.low, zone.close) - span * 0.35
  const high = Math.max(zone.high, zone.close) + span * 0.35
  const x = (value: number) => (value - low) / (high - low) * width
  const where = zone.position != null ? `${zone.position.toFixed(0)}% of the way up the zone` : zone.distance != null ? `${pct(Math.abs(zone.distance), 1, false)} ${zone.close >= zone.high ? 'above' : zone.close <= zone.low ? 'below' : 'from'} the zone` : 'formed today'
  return (
    <span className="st-where">
      <svg className="st-zone" width={width} height={16} role="img" aria-label={`${zone.ticker} ${price(zone.low)} to ${price(zone.high)}, close ${price(zone.close)}: ${where}`}>
        <line x1={0} x2={width} y1={8} y2={8} />
        <rect className={`${zone.long ? 'st-zone--long' : 'st-zone--short'}${zone.open ? '' : ' st-zone--spent'}`} x={x(zone.low)} width={Math.max(2, x(zone.high) - x(zone.low))} y={3} height={10} rx={2} />
        <circle cx={clamp(x(zone.close), 3, width - 3)} cy={8} r={3.5} />
      </svg>
      <small>{where}</small>
    </span>
  )
}

// Nov 27 (user): short button words; `long` is what the table heading says
const zoneGroups = (today: boolean): Array<{ value: ZoneGroup | 'near'; label: string; long: string; title: string }> => [
  { value: 'near', label: 'All', long: 'All in play', title: today ? 'Standing zones with price at or inside them. Zones formed today are under New today until the next session.' : 'Zones with price at or inside them, including those formed on the last session' },
  { value: 'new', label: 'New', long: today ? 'New today' : 'New last session', title: 'Zones formed on the latest bar, and gaps that opened and traded back the same day' },
  { value: 'at', label: 'At a zone', long: 'At a zone', title: 'Price within 2% of a zone’s edge' },
  { value: 'inside', label: 'Inside a zone', long: 'Inside a zone', title: 'The last close is between the zone’s edges' },
]

/* Nov 27 (user): too many small fair value gaps. A dollar floor cannot work across a $12 and a $600 stock, so the
   floor is the zone's height in ATR(14) at formation. The scanners drop everything under 0.75 ATR, opening gaps and
   fair value gaps alike; this control raises the floor to 1 or 1.5 ATR. */
const SIZE_DEFAULT = '0.75'
const minSize = (params: URLSearchParams) => Number(params.get('size') ?? SIZE_DEFAULT) || 0
const bigEnough = (zone: Zone, floor: number) => zone.event || !isNumber(zone.atr) || zone.atr >= floor

const GAP_SPEC: PageSpec<GapScanners> = {
  page: 'gaps', title: 'Gap & Imbalance', eyebrow: 'Strategies · price zones',
  detail: 'Opening gaps and three-bar fair value gaps, read as zones: where price is against each one, which side it sits on, and whether it has been tested.',
  scanners: { gaps: 'Opening gaps', fvg: 'Fair value gaps' },
  brief: (board, params) => {
    const floor = minSize(params)
    const zones = [...board.scanners.gaps.results.map(gapZone), ...board.scanners.fvg.results.map((row, index) => fvgZone(row, index, board.session))].filter(zone => bigEnough(zone, floor))
    // on the day it forms, a zone is not counted or listed with the standing zones (it is under New today)
    const today = marketToday() === board.session
    const formed = zones.filter(zone => zone.fresh && zone.open && !zone.event).length
    const live = zones.filter(zone => zone.group !== 'far' && !(zone.fresh && today) && zone.open && !zone.event)
    const events = zones.filter(zone => zone.event).length
    const tickers = (rows: Zone[]) => new Set(rows.map(zone => zone.ticker)).size
    return <><strong>{plural(tickers(live), 'ticker')}</strong> {tickers(live) === 1 ? 'has' : 'have'} an open zone in play:{' '}
      {live.filter(zone => zone.group === 'at' && zone.long).length} with price on support, {live.filter(zone => zone.group === 'at' && !zone.long).length} under resistance and{' '}
      {live.filter(zone => zone.group === 'inside').length} with price inside a zone.{formed + events > 0 && <> {today ? <>Under New today: {plural(formed, 'zone')} formed on the latest bar; they join the standing zones from the next session</> : <>{plural(formed, 'zone')} formed on the last session and {formed === 1 ? 'is' : 'are'} counted here when price is at or inside {formed === 1 ? 'it' : 'them'}</>}{events > 0 && <>. {events} more opened with a gap that traded back the same day and left no zone</>}.</>}</>
  },
  controls: frame => {
    const { params, set } = frame
    return <>
      <Segmented label="Where price is" value={(params.get('group') ?? 'near') as ZoneGroup | 'near'} onChange={value => set({ group: value === 'near' ? '' : value })} options={zoneGroups(marketToday() === frame.board.session)} />
      <Segmented label="Zone" value={params.get('kind') ?? 'all'} onChange={value => set({ kind: value === 'all' ? '' : value })}
        options={[{ value: 'all', label: 'Both' }, { value: 'gap', label: 'Gaps', title: 'Opening gaps' }, { value: 'fvg', label: 'FVG', title: 'Fair value gaps' }]} />
      <Segmented label="Side" value={params.get('side') ?? 'both'} onChange={value => set({ side: value === 'both' ? '' : value })}
        options={[{ value: 'both', label: 'Both' }, { value: 'support', label: 'Support', title: 'Gap-up and bullish zones: demand below' }, { value: 'resistance', label: 'Resistance', title: 'Gap-down and bearish zones: supply above' }]} />
      <Segmented label="Min size" value={params.get('size') ?? SIZE_DEFAULT} onChange={value => set({ size: value === SIZE_DEFAULT ? '' : value })}
        options={[{ value: '0.75', label: '0.75', title: 'Every zone the scanners return: height at least 0.75 of the 14-bar average true range when it formed' }, { value: '1', label: '1', title: 'Zone height at least one full average true range' }, { value: '1.5', label: '1.5 ATR', title: 'At least one and a half average true ranges' }]} />
      <label className="ov-control st-check" title="Also list zones already crossed or filled, and fair value gaps 2% to 10% from price. Fair value gaps further than 10% are not listed."><span>Spent and far</span>
        <input type="checkbox" aria-label="Show spent and far zones" checked={params.get('all') === '1'} onChange={event => set({ all: event.target.checked ? '1' : '' })} /></label>
    </>
  },
  body: frame => {
    const { board, params } = frame
    const group = params.get('group') ?? 'near'
    const kind = params.get('kind') ?? 'all'
    const wanted = params.get('side') ?? 'both'
    const every = params.get('all') === '1'
    const today = marketToday() === board.session
    const floor = minSize(params)
    const zones = passes(frame, [...board.scanners.gaps.results.map(gapZone), ...board.scanners.fvg.results.map((row, index) => fvgZone(row, index, board.session))])
      .filter(zone => bigEnough(zone, floor) && (kind === 'all' || (kind === 'gap') === (zone.kind === 'Opening gap')) && (zone.event
        // an event has no side and is not a zone: only New today lists it
        ? group === 'new' && wanted === 'both'
        : (wanted === 'both' || (wanted === 'support') === zone.long)
          && (group === 'new' ? zone.fresh
            : !(zone.fresh && today) && (every || (zone.open && zone.group !== 'far')) && (group === 'near' || zone.group === group))))
    const columns: Column<Zone>[] = [
      { key: 'ticker', label: 'Ticker', left: true, value: zone => zone.ticker, cell: zone => <TickerCell ticker={zone.ticker} context={frame.context(zone.ticker)} /> },
      { key: 'zone', label: 'Zone', left: true, title: 'Support: a gap up or bullish imbalance, demand below. Resistance: a gap down or bearish imbalance, supply above.', value: zone => `${zone.event ? 'c' : zone.long ? 'a' : 'b'}${zone.kind}`,
        cell: zone => (zone.event ? <span className="st-pair"><span>No zone left</span><small>Opening gap {zone.long ? 'up' : 'down'}</small></span>
          : <span className="st-pair">{side(zone.long, zone.long ? 'Support' : 'Resistance')}<small>{zone.kind}</small></span>) },
      { key: 'where', label: 'Where price is', left: true, title: 'The band is the zone, the dot is the last close. Sorted by distance from the zone.', value: zone => (zone.distance == null ? 0 : Math.abs(zone.distance)), cell: zone => <ZoneStrip zone={zone} /> },
      { key: 'state', label: 'State', left: true, title: 'Untested: no later bar has traded into the zone. Entered: a wick has, without a close beyond the far edge. Closed through or filled: a bar closed beyond it, so the zone is weaker.', value: zone => zone.state, cell: zone => <span className={zone.open ? '' : 'mb-faint'}>{zone.state}</span> },
      { key: 'close', label: 'Close', value: zone => zone.close, cell: zone => price(zone.close) },
      { key: 'range', label: 'Zone range', title: 'Written in the direction of the gap: low to high for a gap up or bullish zone (support), high to low for a gap down or bearish zone (resistance)',
        value: zone => (zone.event ? null : zone.low), cell: zone => (zone.event ? dash : zone.long ? `${price(zone.low)} – ${price(zone.high)}` : `${price(zone.high)} – ${price(zone.low)}`) },
      { key: 'width', label: 'Zone width', title: 'The zone’s top minus its bottom, in dollars, and as a percent of the bottom. Sorts by the dollar value.', value: zone => (zone.event ? null : zone.high - zone.low),
        cell: zone => zone.event ? dash : <span className="st-pair">{price(zone.high - zone.low)}<small>{zone.low > 0 ? pct((zone.high - zone.low) / zone.low * 100, 2, false) : ''}</small></span> },
      { key: 'size', label: 'Size', title: 'Zone height in units of the 14-bar average true range when it formed', value: zone => (zone.event ? null : zone.atr), cell: zone => (!zone.event && isNumber(zone.atr) ? `${zone.atr.toFixed(1)} ATR` : dash) },
      { key: 'formed', label: 'Formed', value: zone => zone.formed, cell: zone => <span title={zone.formed}>{formatSession(zone.formed.slice(0, 10))}{zone.age != null && zone.age > 0 && <small className="mb-faint"> · {zone.age} {zone.age === 1 ? 'session' : 'sessions'} ago</small>}</span> },
      { key: 'class', label: 'Character', left: true, title: 'Opening gaps: breakaway, continuation, exhaustion watch or common, from the 20 bars before the gap. Fair value gaps: with or against the 50/200-day trend.', value: zone => zone.cls,
        cell: zone => (zone.cls ? <span title={zone.clsTitle}>{zone.cls}</span> : dash) },
      { key: 'fill', label: 'Back to prior close', title: 'Opening gaps only: how much of the way from the gap’s open back to the previous close price has travelled. This is separate from the zone being crossed.', value: zone => zone.fill,
        cell: zone => (isNumber(zone.fill) ? <span title={zone.lifecycle ? `Retraced ${LIFECYCLE[zone.lifecycle] ?? zone.lifecycle.toLowerCase()}` : undefined}>{zone.fill.toFixed(0)}%</span> : dash) },
      // each row's own strategy: an opening gap reads the gap history, a fair value gap its own
      ...contextColumns<Zone>(frame, zone => (zone.kind === 'Opening gap' ? 'gaps' : 'fvg'), 'This kind of zone'),
    ]
    const label = zoneGroups(today).find(item => item.value === group)?.long ?? 'All in play'
    return (
      <Section icon={<Table2 size={17} />} title={`${plural(zones.length, 'zone')} on ${plural(new Set(zones.map(zone => zone.ticker)).size, 'ticker')} · ${label}`}
        detail="One row per zone, nearest to price first. A zone counts as closed through only when a bar closes beyond its far edge by at least 0.1 ATR; a wick into it, or a close a few cents past the edge, does not. “Back to prior close” separately measures an opening gap’s retrace to the previous close.">
        <Table frame={frame} columns={columns} rows={zones} defaultSort="where" defaultDescending={false} rowKey={zone => `${zone.ticker}:${zone.id}`}
          empty={every ? 'No zone passes these filters.' : 'No open zone near price passes these filters. “Spent and far” lists the rest.'} />
      </Section>
    )
  },
  rules: interval => <>
    <p><strong>Opening gap.</strong> The {interval === '1h' ? 'first bar of a session' : 'session'} opens at least 1% beyond the previous bar’s high (gap up) or low (gap down), and the zone left between them is at least 0.75 of an average true range (14 bars). </p>
    <p><strong>Zone range.</strong> If the gap bar never trades back to the previous bar’s range, the zone is the untraded space: from the previous high to the gap bar’s low (gap up), or from the gap bar’s high to the previous low (gap down). If the gap bar does trade back into the previous range on its own day, there is no untraded space and no zone. That gap is listed under New today only, on the day it forms, as an event: how far it opened beyond the previous close and how much of that it retraced.</p>
    <p><strong>When a gap is listed.</strong> It formed on the last bar; or the last close is inside its zone; or the close is within 2% of the zone’s near edge on the far side from the gap (above a gap-up zone, below a gap-down zone). A zone is crossed only when a bar closes beyond its far edge (below a gap-up zone’s bottom, above a gap-down zone’s top); a wick through it that closes back does not cross it.</p>
    <p><strong>Character.</strong> From the 20 bars before the gap. Continuation: the gap is in the direction of a move of 3% or more. Exhaustion watch: the same, with price already 2 ATR from its 20-bar mean and climactic volume, at least 2× the 20-bar average. Breakaway: the open clears the 20-bar range against or without a prior trend (on 1.5× volume it has moderate evidence, otherwise limited). Common: everything else.</p>
    <p><strong>Fair value gap.</strong> Three bars where the third bar’s low is above the first bar’s high (bullish) or its high is below the first bar’s low (bearish), at least 0.75 ATR tall, in the last 50 bars. Those more than 10% from the last close are not listed. Entered: a later bar’s wick has gone into it, shown with how deep. Filled: a later bar has closed through its far edge; a wick alone, however deep, does not fill it. Near: within 2% of an edge.</p>
    <p>Zones are descriptions of where price left space, not predictions that it will hold.</p>
  </>,
}

// ------------------------------------------------------------------------------------------------ MA crossover

type MaRow = MAResult & { cross_count_60?: number | null; spread_change_5?: number | null; price_vs_sma200_pct?: number | null }
type MaScanners = { ma: StrategyBoardScanner<MaRow> }
const maBull = (row: MaRow) => row.signal.includes('Bullish') || row.signal === 'Above MA'
const maFresh = (row: MaRow) => row.signal.includes('Crossover') || row.signal.includes('Recent')
const higherAgrees = (row: MaRow) => (row.weekly_signal ? /Above|Bullish/.test(row.weekly_signal) === maBull(row) : null)

const MA_SPEC: PageSpec<MaScanners> = {
  page: 'ma-crossover', title: 'MA Crossover', eyebrow: 'Strategies · 9 and 21-bar averages',
  detail: 'Where the 9-bar average has just crossed the 21-bar average, and how good each cross looks: follow-through, the higher timeframe, the 200-day and how often the pair has been crossing.',
  scanners: { ma: 'MA crossover 9/21' },
  brief: board => {
    const rows = board.scanners.ma.results
    const fresh = rows.filter(maFresh)
    return <><strong>{fresh.length} fresh {fresh.length === 1 ? 'cross' : 'crosses'}</strong> in the last 5 bars: {fresh.filter(maBull).length} bullish, {fresh.filter(row => !maBull(row)).length} bearish
      {fresh.length > 0 && <>, {fresh.filter(row => higherAgrees(row) === true).length} with the {board.interval === '1h' ? 'daily' : 'weekly'} pair on the same side</>}.
      Across all {rows.length} evaluated, the 9 is above the 21 on {rows.filter(maBull).length}.</>
  },
  controls: ({ params, set }) => <>
    <Segmented label="Show" value={params.get('show') ?? 'fresh'} onChange={value => set({ show: value === 'fresh' ? '' : value })}
      options={[{ value: 'fresh', label: 'Fresh crosses', title: 'Crossed on the last bar or in the 5 before it' }, { value: 'all', label: 'Every ticker', title: 'Including pairs that crossed long ago' }]} />
    <Segmented label="Side" value={params.get('side') ?? 'both'} onChange={value => set({ side: value === 'both' ? '' : value })}
      options={[{ value: 'both', label: 'Both' }, { value: 'bull', label: '9 above 21' }, { value: 'bear', label: '9 below 21' }]} />
    <label className="ov-control st-check" title="Only crosses with the higher-timeframe pair on the same side"><span>Higher timeframe agrees</span>
      <input type="checkbox" aria-label="Higher timeframe agrees" checked={params.get('agree') === '1'} onChange={event => set({ agree: event.target.checked ? '1' : '' })} /></label>
  </>,
  body: frame => {
    const { board, params, interval } = frame
    const fresh = (params.get('show') ?? 'fresh') === 'fresh'
    const wanted = params.get('side') ?? 'both'
    const higher = interval === '1h' ? 'Daily' : 'Weekly'
    const rows = passes(frame, board.scanners.ma.results).filter(row => (!fresh || maFresh(row)) && (wanted === 'both' || (wanted === 'bull') === maBull(row)) && (params.get('agree') !== '1' || higherAgrees(row) === true))
    const state = (row: MaRow) => row.markers.find(marker => /Golden Cross|Death Cross|50 SMA/.test(marker)) ?? null
    const columns: Column<MaRow>[] = [
      { key: 'ticker', label: 'Ticker', left: true, value: row => row.ticker, cell: row => <TickerCell ticker={row.ticker} context={frame.context(row.ticker)} /> },
      { key: 'cross', label: 'Cross', left: true, title: 'Which way the 9 crossed the 21, and how many bars ago', value: row => row.days_since_cross,
        cell: row => <span className="st-pair">{side(maBull(row), maBull(row) ? '9 above 21' : '9 below 21')}<small>{row.days_since_cross == null ? 'no cross in the stored bars' : row.days_since_cross === 0 ? 'crossed on the last bar' : `${plural(row.days_since_cross, 'bar')} ago`}</small></span> },
      { key: 'since', label: 'Since the cross', title: 'Price change from the close of the cross bar. Positive is with a bullish cross, negative is with a bearish one.', value: row => row.price_change_since_cross_pct, cell: row => signedPct(row.price_change_since_cross_pct) },
      { key: 'spread', label: 'Spread', title: 'The 9 minus the 21, as a percent of the 21, and whether the gap has opened or closed over 5 bars', value: row => row.ma_spread_pct,
        cell: row => <span className="st-pair">{signedPct(row.ma_spread_pct)}{isNumber(row.spread_change_5) && <small>{Math.abs(row.spread_change_5) < 0.05 ? 'steady' : (row.spread_change_5 > 0) === (row.ma_spread_pct > 0) ? 'widening' : 'narrowing'}</small>}</span> },
      { key: 'higher', label: higher, left: true, title: `The same 9/21 pair on ${higher.toLowerCase()} closes (the current ${interval === '1h' ? 'day' : 'week'} is partial)`, value: row => (higherAgrees(row) == null ? null : higherAgrees(row) ? 1 : 0),
        cell: row => { const agrees = higherAgrees(row); return agrees == null ? dash : <span className="st-pair"><span className={agrees ? 'mb-up' : 'mb-down'}>{agrees ? 'Agrees' : 'Against'}</span><small>{row.weekly_signal?.replace(/^[WD]-/, '').toLowerCase()}</small></span> } },
      { key: 'long', label: '50 / 200', left: true, title: 'The 50-bar average against the 200-bar average; a golden or death cross is one within the last 20 bars', value: row => state(row), cell: row => state(row)?.replace(' SMA', '').replace(' SMA', '') ?? dash },
      { key: 'p200', label: 'Price vs 200', title: 'The last close against the 200-bar average', value: row => row.price_vs_sma200_pct ?? null, cell: row => signedPct(row.price_vs_sma200_pct, 1) },
      { key: 'chop', label: 'Crosses in 60', title: 'How many times the pair crossed in the last 60 bars. Four or more means the averages are tangled and a cross carries little.', value: row => row.cross_count_60 ?? null,
        cell: row => (isNumber(row.cross_count_60) ? <span className={row.cross_count_60 >= 4 ? 'st-warn' : ''}>{row.cross_count_60}{row.cross_count_60 >= 4 ? ' · choppy' : ''}</span> : dash) },
      { key: 'close', label: 'Close', value: row => row.last_close, cell: row => price(row.last_close) },
      { key: 'short', label: 'SMA 9', value: row => row.short_ma, cell: row => price(row.short_ma) },
      { key: 'longma', label: 'SMA 21', value: row => row.long_ma, cell: row => price(row.long_ma) },
      ...contextColumns<MaRow>(frame, 'ma', 'MA crossover'),
    ]
    return (
      <Section icon={<Table2 size={17} />} title={`${plural(rows.length, 'ticker')} · ${fresh ? 'fresh crosses' : 'every evaluated ticker'}`}
        detail="Newest cross first. A cross is worth more when price has followed through, the spread is widening, the higher timeframe agrees and the pair has not been crossing back and forth.">
        <Table frame={frame} columns={columns} rows={rows} defaultSort="cross" defaultDescending={false} rowKey={row => row.ticker} empty={fresh ? 'No 9/21 cross in the last 5 bars passes these filters.' : 'No ticker passes these filters.'} />
      </Section>
    )
  },
  rules: interval => <>
    <p><strong>The pair.</strong> Simple averages of the last 9 and 21 closes. A cross is the bar where the 9 moves from one side of the 21 to the other. Fresh means that bar is the last one or one of the 5 before it; every other ticker is simply “9 above 21” or “9 below 21”.</p>
    <p><strong>{interval === '1h' ? 'Daily' : 'Weekly'} agreement.</strong> The same pair on {interval === '1h' ? 'daily closes resampled from the hourly bars' : 'weekly closes (Friday weeks, the current week partial)'}.</p>
    <p><strong>50 / 200.</strong> The 50-bar average against the 200-bar average. “Price vs 200” is the close against the 200-bar average. These are two different tests; the page used to label the first as the second.</p>
    <p><strong>Crosses in 60.</strong> The number of crosses in the last 60 bars. The scanner does not filter on it; it is shown so a cross inside a flat, tangled pair can be told from one out of a trend.</p>
  </>,
}

// ------------------------------------------------------------------------------------------------ Pullback / bounce

type SetupRow = (MomentumPullbackResult | BearishBounceResult) & {
  quality_score?: number; quality_grade?: string; score_parts?: Record<string, number>; turned?: boolean; side_of_ema21?: 'above' | 'below'; plus_di?: number; minus_di?: number
}
const SCORE_PARTS: Array<[string, string, number]> = [['stochastic', 'Stochastic depth', 30], ['ema21', 'Closeness to the 21 EMA', 25], ['stack', 'EMA order', 20], ['volume', 'Quiet volume', 15], ['adx', 'ADX near 35', 10]]
const GRADES = ['A+', 'A', 'B+', 'B', 'C']
/* The page grades on the scanner's quality score. `score` and `grade` are the older weighting, which the ticker
   page and the Options setup binding still read; a release from before Nov 26 has only those. */
const gradeOf = (row: SetupRow) => row.quality_grade ?? row.grade
const scoreOf = (row: SetupRow) => row.quality_score ?? row.score

/** The score as five parts on one 0-100 track; each part's share is what it earned of its weight. */
function ScoreBar({ row }: { row: SetupRow }) {
  const width = 110
  let offset = 0
  const parts = row.score_parts
  return (
    <span className="st-score">
      <b className={`st-grade st-grade--${gradeOf(row).startsWith('A') ? 'a' : gradeOf(row).startsWith('B') ? 'b' : 'c'}`}>{gradeOf(row)}</b>
      <svg width={width} height={12} role="img" aria-label={`Score ${scoreOf(row).toFixed(0)} of 100${parts ? `: ${SCORE_PARTS.map(([key, name, weight]) => `${name} ${(parts[key] ?? 0).toFixed(0)} of ${weight}`).join(', ')}` : ''}`}>
        <rect className="st-score__track" x={0} y={2} width={width} height={8} rx={2} />
        {parts ? SCORE_PARTS.map(([key, name, weight], index) => {
          const earned = clamp(parts[key] ?? 0, 0, weight)
          const x = offset
          offset += earned / 100 * width
          return earned > 0.5 && <rect key={key} className={`st-score__part st-score__part--${index % 2}`} x={x + 0.5} y={2} width={Math.max(1, earned / 100 * width - 1)} height={8}><title>{`${name}: ${earned.toFixed(0)} of ${weight}`}</title></rect>
        }) : <rect className="st-score__part st-score__part--0" x={0} y={2} width={clamp(scoreOf(row), 0, 100) / 100 * width} height={8} />}
      </svg>
      <small>{scoreOf(row).toFixed(0)}</small>
    </span>
  )
}

function setupSpec(page: 'momentum-pullback' | 'bearish-bounce'): PageSpec<Record<string, StrategyBoardScanner<SetupRow>>> {
  const long = page === 'momentum-pullback'
  const key = long ? 'momentum' : 'bearish'
  const name = long ? 'Momentum Pullback' : 'Bearish Bounce'
  const baseline = (row: SetupRow) => ('above_sma200' in row ? row.above_sma200 : (row as BearishBounceResult).below_sma200)
  return {
    page, title: name, eyebrow: long ? 'Strategies · long setups' : 'Strategies · short setups',
    detail: long ? 'Stocks in an uptrend that have pulled back toward their 21-bar average: why each one qualified, how it scores and whether it has started to turn up.'
      : 'Stocks in a downtrend that have bounced toward their 21-bar average: why each one qualified, how it scores and whether it has started to turn down.',
    scanners: { [key]: name },
    brief: board => {
      const rows = board.scanners[key].results
      const turned = rows.filter(row => row.turned).length
      return <><strong>{plural(rows.length, 'ticker')}</strong> {rows.length === 1 ? 'is' : 'are'} in a {long ? 'pullback within an uptrend' : 'bounce within a downtrend'}
        {rows.length > 0 && <>: {rows.filter(row => gradeOf(row).startsWith('A')).length} graded A or better, {rows.filter(row => gradeOf(row).startsWith('B')).length} B, {rows.filter(row => gradeOf(row) === 'C').length} C; {turned} {turned === 1 ? 'has' : 'have'} turned {long ? 'up' : 'down'} on the last bar</>}.</>
    },
    controls: ({ params, set }) => <>
      <Segmented label="Grade" value={params.get('grade') ?? 'all'} onChange={value => set({ grade: value === 'all' ? '' : value })}
        options={[{ value: 'all', label: 'All' }, { value: 'b', label: 'B and better' }, { value: 'a', label: 'A and better' }]} />
      <label className="ov-control st-check" title={long ? 'Stochastic %K above %D and a close above the prior bar’s high' : 'Stochastic %K below %D and a close below the prior bar’s low'}><span>Turned {long ? 'up' : 'down'}</span>
        <input type="checkbox" aria-label={`Only setups that have turned ${long ? 'up' : 'down'}`} checked={params.get('turned') === '1'} onChange={event => set({ turned: event.target.checked ? '1' : '' })} /></label>
    </>,
    body: frame => {
      const { board, params, interval } = frame
      const grade = params.get('grade') ?? 'all'
      const rows = passes(frame, board.scanners[key].results).filter(row => (grade === 'all' || (grade === 'a' ? gradeOf(row).startsWith('A') : gradeOf(row) !== 'C')) && (params.get('turned') !== '1' || row.turned))
      const mark = (ok: boolean | null | undefined, text: string) => <i className={ok ? 'st-gate st-gate--met' : 'st-gate'} title={`${text}: ${ok ? 'met' : 'not met'}`}>{ok ? '✓' : '·'} {text}</i>
      const columns: Column<SetupRow>[] = [
        { key: 'ticker', label: 'Ticker', left: true, value: row => row.ticker, cell: row => <TickerCell ticker={row.ticker} context={frame.context(row.ticker)} /> },
        { key: 'score', label: 'Grade and score', left: true, title: 'Score out of 100 in five parts: stochastic depth 30, closeness to the 21 EMA 25, EMA order 20, quiet volume 15, ADX near 35 10. Hover a part for its share. A+ 90, A 80, B+ 70, B 60.', value: row => scoreOf(row), cell: row => <ScoreBar row={row} /> },
        { key: 'turned', label: 'Turn', left: true, title: long ? 'Turned up: stochastic %K above %D and a close above the prior bar’s high' : 'Turned down: stochastic %K below %D and a close below the prior bar’s low', value: row => (row.turned == null ? null : row.turned ? 1 : 0),
          cell: row => (row.turned == null ? dash : row.turned ? side(long, long ? 'Turned up' : 'Turned down') : <span className="mb-faint">Not yet</span>) },
        { key: 'gates', label: 'Trend anchor', left: true, title: `EMA pairs in ${long ? 'rising' : 'falling'} order out of 4 (8, 21, 34, 55, 89), the ${interval === '1h' ? 'daily' : 'weekly'} 8/21/34 stack, and price ${long ? 'above' : 'below'} the 200-bar average. Two pairs plus either of the other two qualify.`, value: row => row.stack_count,
          cell: row => <span className="st-gates">{mark(row.stack_count >= 2, `${row.stack_count}/4 EMAs`)}{mark(row.weekly_stack, interval === '1h' ? 'daily' : 'weekly')}{mark(baseline(row), long ? '>200' : '<200')}</span> },
        { key: 'stoch', label: 'Stoch %K', title: long ? 'Slow stochastic (14,3,3); below 40 is the pullback' : 'Slow stochastic (14,3,3); above 60 is the bounce', value: row => row.stoch_k, cell: row => row.stoch_k.toFixed(0) },
        { key: 'rsi', label: 'RSI', title: `The scanner’s 14-bar RSI: Wilder’s when the setup RSI switch is on, otherwise a simple average. Gate: ${long ? '30 to 60' : '40 to 70'}.`, value: row => row.rsi, cell: row => row.rsi.toFixed(0) },
        { key: 'adx', label: 'ADX', title: 'Trend strength (14); 15 to 55 qualifies. +DI and −DI show which side is pressing.', value: row => row.adx,
          cell: row => <span className="st-pair">{row.adx.toFixed(0)}{isNumber(row.plus_di) && isNumber(row.minus_di) && <small>+{row.plus_di.toFixed(0)} / −{row.minus_di.toFixed(0)}</small>}</span> },
        { key: 'ema', label: 'From 21 EMA', title: 'Distance of the close from the 21-bar EMA, and which side it is on. Within 2 ATR qualifies.', value: row => row.dist_to_ema21_pct,
          cell: row => <span className="st-pair">{pct(row.dist_to_ema21_pct, 1, false)}{row.side_of_ema21 && <small>{row.side_of_ema21}</small>}</span> },
        { key: 'volume', label: 'Volume', title: 'The last bar’s volume against its 20-bar average. A counter-trend move on light volume scores best.', value: row => row.rel_volume, cell: row => `${row.rel_volume.toFixed(2)}×` },
        { key: 'close', label: 'Close', value: row => row.last_close, cell: row => price(row.last_close) },
        ...contextColumns<SetupRow>(frame, key, name),
      ]
      return (
        <Section icon={<Table2 size={17} />} title={`${plural(rows.length, 'setup')} · ${name}`}
          detail={`Highest score first. Every row has passed the trend anchor and the ${long ? 'pullback' : 'bounce'} zone; the score ranks them and “Turn” says whether price has started back ${long ? 'up' : 'down'}.`}>
          <Table frame={frame} columns={columns} rows={rows} defaultSort="score" rowKey={row => row.ticker} empty={`No ${name.toLowerCase()} setup passes these filters.`} />
        </Section>
      )
    },
    rules: interval => <>
      <p><strong>1. Trend anchor.</strong> At least 2 of the 4 neighbouring EMA pairs (8, 21, 34, 55, 89) are in {long ? 'rising' : 'falling'} order, and either the {interval === '1h' ? 'daily' : 'weekly'} 8/21/34 EMAs are stacked the same way or price is {long ? 'above' : 'below'} the 200-bar average.</p>
      <p><strong>2. {long ? 'Pullback' : 'Bounce'} zone.</strong> Slow stochastic %K {long ? 'below 40' : 'above 60'}, ADX between 15 and 55, the close within 2 ATR of the 21-bar EMA, and RSI between {long ? '30 and 60' : '40 and 70'}.</p>
      <p><strong>3. Score.</strong> Stochastic depth 30 (full at %K {long ? '20 or lower' : '80 or higher'}), closeness to the 21 EMA 25 (full at the average, none at 3% away), EMA order 20, quiet volume 15 (full at 0.7× the 20-bar average or less, none at 1.5×), ADX 10 (full at 35). A+ from 90, A from 80, B+ from 70, B from 60, C below.</p>
      <p><strong>Two scores.</strong> This page shows the quality score above. The ticker page’s setup summary still uses the older weighting, where depth needs %K at {long ? '0' : '100'} for full marks and heavy volume raises the score, so the same stock can carry a lower grade there.</p>
      <p><strong>Turn.</strong> Not a gate: %K {long ? 'above' : 'below'} %D and a close {long ? 'above the prior bar’s high' : 'below the prior bar’s low'}.</p>
    </>,
  }
}

// ------------------------------------------------------------------------------------------------ Fibonacci

type FibRow = FibonacciResult & {
  signal_level?: string; signal_level_price?: number; signal_distance_pct?: number; near_band_pct?: number | null; progress_current_pct?: number
  active_leg?: { confirmation?: { price?: number }; start?: { price?: number } }
}
type FibScanners = { fibonacci: StrategyBoardScanner<FibRow> }
const FIB_LEVELS = [23.6, 38.2, 50, 61.8, 78.6]
const fibUp = (row: FibRow) => row.trend_direction === 'uptrend_retracement'
const fibGroup = (row: FibRow) => (row.signal.startsWith('Near') ? 'near' : row.signal.startsWith('Below') || row.signal.startsWith('Above') ? 'failing' : 'between')
const fibLevel = (row: FibRow) => ({ name: row.signal_level ?? row.nearest_level, price: row.signal_level_price ?? null, distance: row.signal_distance_pct ?? row.distance_pct })

/** The swing as a track from its end (0%) back to its start (100%), the five levels as ticks and price as the mark. */
function FibBar({ row }: { row: FibRow }) {
  const width = 150
  const retraced = clamp(row.retracement_pct, 0, 112)
  const x = (value: number) => 4 + value / 112 * (width - 8)
  const near = fibGroup(row) === 'near'
  const level = fibLevel(row)
  return (
    <span className="st-where">
      <svg className="st-fib" width={width} height={18} role="img" aria-label={`${row.ticker} has retraced ${row.retracement_pct.toFixed(0)}% of the swing from ${price(row.swing_low)} to ${price(row.swing_high)}; nearest level ${level.name}`}>
        <line x1={x(0)} x2={x(100)} y1={9} y2={9} />
        {FIB_LEVELS.map(value => <line key={value} className={`st-fib__tick${near && level.name.startsWith(String(value)) ? ' st-fib__tick--near' : ''}`} x1={x(value)} x2={x(value)} y1={4} y2={14} />)}
        <line className="st-fib__end" x1={x(0)} x2={x(0)} y1={2} y2={16} /><line className="st-fib__end" x1={x(100)} x2={x(100)} y1={2} y2={16} />
        <circle className={fibUp(row) ? 'st-fib--long' : 'st-fib--short'} cx={x(retraced)} cy={9} r={4} />
      </svg>
      <small>{row.retracement_pct.toFixed(0)}% retraced</small>
    </span>
  )
}

const FIB_SPEC: PageSpec<FibScanners> = {
  page: 'fibonacci', title: 'Fibonacci', eyebrow: 'Strategies · retracement levels',
  detail: 'Where each stock sits inside its last structural swing: at a retracement level, between levels, or past the last one with the swing failing.',
  scanners: { fibonacci: 'Fibonacci' },
  brief: board => {
    const rows = board.scanners.fibonacci.results
    const near = rows.filter(row => fibGroup(row) === 'near')
    return <><strong>{plural(near.length, 'ticker')}</strong> {near.length === 1 ? 'is' : 'are'} at a retracement level: {near.filter(fibUp).length} pulling back to support in an up-swing, {near.filter(row => !fibUp(row)).length} bouncing to resistance in a down-swing.{' '}
      {rows.filter(row => fibGroup(row) === 'failing').length} have retraced past 78.6%; {rows.filter(row => fibGroup(row) === 'between').length} are between levels.</>
  },
  controls: ({ params, set }) => <>
    <Segmented label="Show" value={params.get('show') ?? 'near'} onChange={value => set({ show: value === 'near' ? '' : value })}
      options={[{ value: 'near', label: 'At a level' }, { value: 'failing', label: 'Swing failing', title: 'Retraced past the 78.6% level' }, { value: 'between', label: 'Between levels' }, { value: 'all', label: 'All' }]} />
    <Segmented label="Swing" value={params.get('side') ?? 'both'} onChange={value => set({ side: value === 'both' ? '' : value })}
      options={[{ value: 'both', label: 'Both' }, { value: 'up', label: 'Up-swing', title: 'A rise being retraced: the levels are support' }, { value: 'down', label: 'Down-swing', title: 'A fall being retraced: the levels are resistance' }]} />
  </>,
  body: frame => {
    const { board, params } = frame
    const show = params.get('show') ?? 'near'
    const wanted = params.get('side') ?? 'both'
    const rows = passes(frame, board.scanners.fibonacci.results).filter(row => (show === 'all' || fibGroup(row) === show) && (wanted === 'both' || (wanted === 'up') === fibUp(row)))
    const next = (targets: FibRow['support_targets']) => (targets?.[0] ? <span className="st-pair">{price(targets[0].price)}<small>{isNumber(targets[0].pct) ? `${targets[0].pct.toFixed(1)}% away` : ''}</small></span> : dash)
    const columns: Column<FibRow>[] = [
      { key: 'ticker', label: 'Ticker', left: true, value: row => row.ticker, cell: row => <TickerCell ticker={row.ticker} context={frame.context(row.ticker)} /> },
      { key: 'swing', label: 'Swing', left: true, title: 'Up-swing: a confirmed rise now being retraced, its levels are support. Down-swing: a confirmed fall, its levels are resistance.', value: row => (fibUp(row) ? 1 : 0),
        cell: row => <span className="st-pair">{side(fibUp(row), fibUp(row) ? 'Up-swing' : 'Down-swing')}<small>{fibGroup(row) === 'failing' ? 'failing' : fibUp(row) ? 'levels are support' : 'levels are resistance'}</small></span> },
      { key: 'where', label: 'Where price is', left: true, title: 'Left end: the end of the swing (0% retraced). Right end: its start (100%). Ticks: 23.6, 38.2, 50, 61.8 and 78.6%. The dot is the last close.', value: row => row.retracement_pct, cell: row => <FibBar row={row} /> },
      { key: 'level', label: 'Nearest level', left: true, title: 'The retracement level closest to the close and how far away it is. “At” means inside the near band.', value: row => Math.abs(fibLevel(row).distance),
        cell: row => { const level = fibLevel(row); return <span className="st-pair"><span className={fibGroup(row) === 'near' ? 'at-hot' : ''}>{fibGroup(row) === 'near' ? 'At ' : ''}{level.name}</span><small>{level.price != null ? `${price(level.price)} · ` : ''}{pct(level.distance, 1)}</small></span> } },
      { key: 'size', label: 'Swing size', title: 'The swing from low to high as a percent of the low, with its dates', value: row => row.swing_size_pct,
        cell: row => <span className="st-pair" title={`Low ${row.swing_low_date}, high ${row.swing_high_date}`}>{row.swing_size_pct.toFixed(1)}%<small>{price(row.swing_low)} → {price(row.swing_high)}</small></span> },
      { key: 'support', label: 'Next support', title: 'The nearest retracement price below the close', value: row => row.support_targets?.[0]?.pct ?? null, cell: row => next(row.support_targets) },
      { key: 'resistance', label: 'Next resistance', title: 'The nearest retracement price above the close', value: row => row.resistance_targets?.[0]?.pct ?? null, cell: row => next(row.resistance_targets) },
      { key: 'leg', label: 'Developing move', left: true, title: 'The move since the swing ended is not confirmed yet. It confirms at the first price and fails (the swing is fully retraced) at the second.', value: row => row.active_leg?.confirmation?.price ?? null,
        cell: row => (row.active_leg?.confirmation?.price != null ? <span className="st-pair">confirms {price(row.active_leg.confirmation.price)}<small>fails {price(row.active_leg.start?.price)}</small></span> : dash) },
      { key: 'close', label: 'Close', value: row => row.last_close, cell: row => price(row.last_close) },
      ...contextColumns<FibRow>(frame, 'fibonacci', 'Fibonacci'),
    ]
    return (
      <Section icon={<Table2 size={17} />} title={`${plural(rows.length, 'ticker')} · ${show === 'near' ? 'at a level' : show === 'failing' ? 'swing failing' : show === 'between' ? 'between levels' : 'all'}`}
        detail="Closest to a level first. The bar reads from the end of the swing on the left to its start on the right, so a dot further right has given back more of the move.">
        <Table frame={frame} columns={columns} rows={rows} defaultSort="level" defaultDescending={false} rowKey={row => row.ticker} empty="No ticker passes these filters." />
      </Section>
    )
  },
  rules: interval => <>
    <p><strong>Swings.</strong> A zigzag marks a high or low once price reverses from it by {interval === '1h' ? 'a threshold scaled to the stock’s typical hourly range' : '5%'}. Smaller swings inside a continuing move are merged, and one completed swing from the last 126 to 252 bars is used.</p>
    <p><strong>Levels.</strong> 23.6%, 38.2%, 50%, 61.8% and 78.6% of that swing, measured back from where it ended. In an up-swing they are support; in a down-swing, resistance.</p>
    <p><strong>At a level.</strong> The close is within 1.5% of the level’s price and within 3% of the swing’s height of it. Changed Nov 26: the 1.5% test alone covered most of a small swing, so nearly every close was “near” a level.</p>
    <p><strong>Swing failing.</strong> The close is beyond the 78.6% level. Past 100% the swing is fully retraced.</p>
    <p><strong>Developing move.</strong> Price since the swing ended. It is provisional until it reverses by the zigzag threshold.</p>
  </>,
}

const PULLBACK_SPEC = setupSpec('momentum-pullback')
const BOUNCE_SPEC = setupSpec('bearish-bounce')

export const GapImbalancePage = () => <StrategyPage spec={GAP_SPEC} />
export const MaCrossoverPage = () => <StrategyPage spec={MA_SPEC} />
export const MomentumPullbackPage = () => <StrategyPage spec={PULLBACK_SPEC} />
export const BearishBouncePage = () => <StrategyPage spec={BOUNCE_SPEC} />
export const FibonacciPage = () => <StrategyPage spec={FIB_SPEC} />
export { GRADES }
