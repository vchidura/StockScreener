import { useEffect, useMemo, useState, type PointerEvent } from 'react'
import { keepPreviousData, useQuery } from '@tanstack/react-query'
import { Link, useSearchParams } from 'react-router-dom'
import { Activity, AlertTriangle, CalendarRange, Compass, Database, Gauge, Info, Layers, LineChart, ListOrdered, Radio, Ruler, Scale, Target } from 'lucide-react'
import {
  getLatestQuote, getSecurityIdentity, getStockResearch, getStockResearchBoard,
  type StockResearchBoardRow, type StockResearchCell, type StockResearchResponse, type StockResearchStats, type StockResearchStrategy,
} from '../services/api'
import { usePublishPageContext } from '../layout/pageContext'
import { formatPercent, formatPoints, formatPrice, formatSession, formatShare, indexed, isNumber, niceTicks, polarity, scaleEnd, spread } from './marketBoardModel'
import { Diverging, SeasonProfile, Section, Segmented, Swatch, TimeChart, useElementWidth } from './MarketConditionsPage'
import './OptionsFlowPage.css'
import './OptionsOverviewPage.css'
import './MarketConditionsPage.css'
import './StockResearchPage.css'

const RANGES = [{ value: '63', label: '3M' }, { value: '126', label: '6M' }, { value: '249', label: '1Y' }] as const
const COLORS: Record<string, string> = { SPY: 'var(--mb-spy)', QQQ: 'var(--mb-qqq)' }
const colorOf = (key: string, focus: string) => (key === focus ? 'var(--mb-focus)' : COLORS[key] ?? 'var(--sr-sector)')
const STRATEGY_LINKS: Record<string, string> = { gaps: '/gaps', fvg: '/gaps', ma: '/ma-crossover', momentum: '/momentum-pullback', bearish: '/bearish-bounce', fibonacci: '/fibonacci' }
const TREND_WORDS: Record<string, string> = { '2': 'Uptrend', '1': 'Uptrend, pulling back', '0': 'No trend', '-1': 'Downtrend, bouncing', '-2': 'Downtrend' }
const side = (direction: number) => (direction > 0 ? '▲ Long' : direction < 0 ? '▼ Short' : '— None')
const sideClass = (direction: number) => (direction > 0 ? 'mb-up' : direction < 0 ? 'mb-down' : 'mb-faint')
const plural = (count: number, word: string) => `${count} ${word}${count === 1 ? '' : 's'}`
const sectorName = (sector: string | null | undefined) => (sector ?? 'No sector').replace(/^IT - /, '')
const lower = (value: string | null | undefined) => (value ?? 'unknown').toLowerCase()

/** The stock in focus as a box to type in: suggestions narrow as you type, and a ticker is taken when it is picked
 * from the list, when it is the only one the text can mean, or on Enter (the first ticker that starts with the text). */
function StockPicker({ rows, value, onPick }: { rows: StockResearchBoardRow[]; value: string; onPick: (ticker: string) => void }) {
  const [text, setText] = useState(value)
  useEffect(() => setText(value), [value])
  const known = (symbol: string) => rows.some(row => row.ticker === symbol)
  const take = (symbol: string) => { if (known(symbol) && symbol !== value) onPick(symbol) }
  return (
    <label className="ov-control ov-control--select sr-pick"><span>Stock · type to search</span>
      <input list="sr-tickers" value={text} spellCheck={false} autoComplete="off" autoCapitalize="characters" maxLength={10}
        aria-label="Stock in focus: type a ticker" placeholder="Ticker"
        onFocus={event => event.target.select()} onBlur={() => setText(value)}
        onChange={event => {
          const symbol = event.target.value.trim().toUpperCase()
          setText(symbol)
          // Editing back (backspace, delete, cut) never switches the stock: "MSF" -> "MS" must not open MS (Nov 26
          // review). A pick from the list or a paste switches; typing switches once the prefix names one ticker.
          const kind = (event.nativeEvent as InputEvent).inputType
          if (kind?.startsWith('delete')) return
          const picked = kind !== 'insertText'
          if (known(symbol) && (picked || rows.filter(row => row.ticker.startsWith(symbol)).length === 1)) take(symbol)
        }}
        onKeyDown={event => {
          if (event.key !== 'Enter') return
          const match = known(text) ? text : rows.find(row => row.ticker.startsWith(text))?.ticker
          if (match) { take(match); setText(match); event.currentTarget.blur() }
        }} />
      <datalist id="sr-tickers">{rows.map(row => <option key={row.ticker} value={row.ticker}>{row.kind === 'ETF' ? 'ETF' : sectorName(row.sector)}</option>)}</datalist>
    </label>
  )
}

/** A strategy's sessions as marks from a centre line: above it = long, below it = short; solid = an active setup,
 * faint = context only. Position carries the side, so the strip reads without colour. */
export function LaneStrip({ cells, width = 120, height = 16, label }: { cells: StockResearchCell[]; width?: number; height?: number; label: string }) {
  const step = width / Math.max(1, cells.length)
  const half = height / 2
  return (
    <svg className="sr-strip" width={width} height={height} role="img" aria-label={label}>
      <line x1={0} x2={width} y1={half} y2={half} />
      {cells.map(([direction, strength], index) => direction !== 0 && strength > 0 && (
        <rect key={index} className={`${direction > 0 ? 'sr-cell--long' : 'sr-cell--short'}${strength < 2 ? ' sr-cell--context' : ''}`}
          x={index * step + (step > 4 ? 0.5 : 0)} width={Math.max(1, step - (step > 4 ? 1 : 0))} y={direction > 0 ? 1 : half + 1} height={half - 2} />
      ))}
    </svg>
  )
}

/** Price with its 20, 50 and 200-day averages, and beneath it the trend and each strategy as a lane on the same sessions. */
function Timeline({ data, sessions }: { data: StockResearchResponse; sessions: number }) {
  const [ref, width] = useElementWidth<HTMLDivElement>()
  const [hover, setHover] = useState<number | null>(null)
  const start = Math.max(0, data.sessions.length - sessions - 1)
  const labels = data.sessions.slice(start)
  const count = labels.length
  const left = 132
  const right = 70
  const plot = Math.max(10, width - left - right)
  const x = (index: number) => left + (count > 1 ? index / (count - 1) : 0.5) * plot
  const lines = [
    { key: 'close', name: data.ticker, className: 'sr-price', values: data.close.slice(start) },
    { key: 'sma20', name: '20d', className: 'sr-average sr-average--20', values: data.series.sma20.slice(start) },
    { key: 'sma50', name: '50d', className: 'sr-average sr-average--50', values: data.series.sma50.slice(start) },
    { key: 'sma200', name: '200d', className: 'sr-average sr-average--200', values: data.series.sma200.slice(start) },
  ]
  const values = lines.flatMap(line => line.values).filter(isNumber)
  let low = Math.min(...values)
  let high = Math.max(...values)
  const pad = (high - low) * 0.06 || 1
  low -= pad
  high += pad
  const priceTop = 14
  const priceHeight = 290
  const y = (value: number) => priceTop + (high - value) / (high - low) * priceHeight
  const laneHeight = 18
  const lanes = [
    { key: 'trend', label: 'Trend', cells: data.trend.slice(start).map(state => (state == null ? [0, 0] : [Math.sign(state), Math.abs(state)]) as StockResearchCell),
      states: data.trend.slice(start).map(state => (state == null ? 'Not enough history' : TREND_WORDS[String(state)])), evaluated: data.trend.slice(start).map(state => state != null) },
    ...data.lanes.map(lane => ({ key: lane.key, label: lane.label, cells: lane.cells.slice(start), states: lane.states.slice(start), evaluated: lane.evaluated.slice(start) })),
  ]
  const lanesTop = priceTop + priceHeight + 16
  const height = lanesTop + lanes.length * (laneHeight + 4) + 20
  const step = plot / Math.max(1, count - 1)
  const tickStep = Math.max(1, Math.ceil(count / Math.max(2, Math.floor(plot / 84))))
  const ends = lines.flatMap(line => {
    const index = line.values.reduce<number>((last, value, at) => (isNumber(value) ? at : last), -1)
    return index < 0 ? [] : [{ line, value: line.values[index] as number, y: y(line.values[index] as number) }]
  }).sort((first, second) => first.y - second.y)
  ends.forEach((end, index) => { if (index && end.y - ends[index - 1].y < 12) end.y = ends[index - 1].y + 12 })
  const move = (event: PointerEvent<SVGRectElement>) => {
    const box = event.currentTarget.getBoundingClientRect()
    setHover(Math.max(0, Math.min(count - 1, Math.round((event.clientX - box.left) / box.width * (count - 1)))))
  }
  return (
    <div className="ov-chart mb-chart sr-timeline" ref={ref}>
      {width > 0 && count > 1 && <svg width={width} height={height} role="img"
        aria-label={`${data.ticker} daily close with its 20, 50 and 200-day averages, and the trend and six strategies as lanes beneath it`}>
        {niceTicks(low, high, 4).map(value => (
          <g key={value} className="ov-axis"><line x1={left} x2={left + plot} y1={y(value)} y2={y(value)} />
            <text x={left - 6} y={y(value) + 3} textAnchor="end">{formatPrice(value)}</text></g>
        ))}
        {lines.slice().reverse().map(line => {
          let path = ''
          let drawing = false
          line.values.forEach((value, index) => {
            if (!isNumber(value)) { drawing = false; return }
            path += `${drawing ? 'L' : 'M'}${x(index).toFixed(1)},${y(value).toFixed(1)}`
            drawing = true
          })
          return <path key={line.key} className={`mb-line ${line.className}`} d={path} />
        })}
        {ends.map(end => <text key={end.line.key} className={`mb-end-label${end.line.key === 'close' ? '' : ' sr-end--average'}`} x={left + plot + 8} y={end.y + 3}>{end.line.name} <tspan>{formatPrice(end.value)}</tspan></text>)}
        {lanes.map((lane, row) => {
          const top = lanesTop + row * (laneHeight + 4)
          const half = laneHeight / 2
          return (
            <g key={lane.key}>
              <text className={`sr-lane-label${row === 0 ? ' sr-lane-label--trend' : ''}`} x={left - 8} y={top + half + 3} textAnchor="end">{lane.label}</text>
              <line className="sr-lane-axis" x1={left} x2={left + plot} y1={top + half} y2={top + half} />
              {lane.cells.map(([direction, strength], index) => direction !== 0 && strength > 0 && (
                <rect key={index} className={`${direction > 0 ? 'sr-cell--long' : 'sr-cell--short'}${strength < 2 ? ' sr-cell--context' : ''}`}
                  x={x(index) - step / 2 + (step > 4 ? 0.5 : 0)} width={Math.max(1, step - (step > 4 ? 1 : 0))} y={direction > 0 ? top + 1 : top + half + 1} height={half - 2} />
              ))}
            </g>
          )
        })}
        {labels.map((label, index) => index % tickStep === 0 && (
          <text key={label} className="ov-axis-label" x={x(index)} y={height - 4} textAnchor={index === 0 ? 'start' : 'middle'}>{formatSession(label)}</text>
        ))}
        {hover != null && <line className="mb-crosshair" x1={x(hover)} x2={x(hover)} y1={priceTop} y2={height - 18} />}
        {hover != null && isNumber(lines[0].values[hover]) && <circle className="mb-hover-dot" cx={x(hover)} cy={y(lines[0].values[hover] as number)} r={4} style={{ fill: 'var(--mb-focus)' }} />}
        <rect className="ov-hit" x={left} y={0} width={plot} height={height - 16} onPointerMove={move} onPointerLeave={() => setHover(null)} />
      </svg>}
      {hover != null && (
        <div className="ov-tooltip mb-tooltip sr-tooltip" style={{ left: Math.max(0, Math.min(width - 292, x(hover) + 14)), top: 8 }}>
          <strong>{formatSession(labels[hover], true)}<small>{formatPrice(lines[0].values[hover])}</small></strong>
          {lanes.map(lane => (
            <span key={lane.key} className={lane.cells[hover][1] === 0 ? 'mb-faint' : ''}>{lane.label}
              <b className={lane.cells[hover][1] === 2 ? sideClass(lane.cells[hover][0]) : ''}>{lane.cells[hover][1] > 0 ? `${lane.cells[hover][0] > 0 ? '▲ ' : lane.cells[hover][0] < 0 ? '▼ ' : ''}${lane.states[hover]}` : lane.evaluated[hover] ? '—' : 'not evaluated'}</b></span>
          ))}
        </div>
      )}
    </div>
  )
}

const DETAILS: Record<string, Array<[string, string, (value: number) => string]>> = {
  gaps: [['gap_classification', 'Type', String], ['fill_pct', 'Filled', value => `${value.toFixed(0)}%`], ['gap_age_sessions', 'Age', value => `${value} sessions`], ['formation_relative_volume', 'Volume when formed', value => `${value.toFixed(1)}×`]],
  fvg: [['fvg_low', 'Zone low', formatPrice], ['fvg_high', 'Zone high', formatPrice], ['atr_ratio', 'Size', value => `${value.toFixed(1)} ATR`], ['trend_aligned', 'With the 50/200 trend', value => (value ? 'Yes' : 'No')]],
  ma: [['ma_spread_pct', '9 over 21', value => `${value >= 0 ? '+' : ''}${value.toFixed(1)}%`], ['days_since_cross', 'Since cross', value => `${value} sessions`], ['price_change_since_cross_pct', 'Move since cross', value => `${value >= 0 ? '+' : ''}${value.toFixed(1)}%`], ['weekly_signal', 'Weekly', String]],
  momentum: [['stoch_k', 'Stochastic %K', value => value.toFixed(0)], ['rsi', 'RSI', value => value.toFixed(0)], ['adx', 'ADX', value => value.toFixed(0)], ['dist_to_ema21_pct', 'From 21-day EMA', value => `${value.toFixed(1)}%`]],
  bearish: [['stoch_k', 'Stochastic %K', value => value.toFixed(0)], ['rsi', 'RSI', value => value.toFixed(0)], ['adx', 'ADX', value => value.toFixed(0)], ['dist_to_ema21_pct', 'From 21-day EMA', value => `${value.toFixed(1)}%`]],
  fibonacci: [['retracement_pct', 'Retraced', value => `${value.toFixed(0)}%`], ['nearest_level', 'Nearest level', String], ['nearest_level_price', 'At', formatPrice], ['swing_size_pct', 'Swing size', value => `${value.toFixed(0)}%`]],
}

function StrategyCard({ card, cells, ticker }: { card: StockResearchStrategy; cells: StockResearchCell[]; ticker: string }) {
  const fields = card.strength > 0 || card.key === 'ma' || card.key === 'fibonacci' ? DETAILS[card.key] ?? [] : []
  return (
    <article className={`sr-card${card.strength === 2 ? ' is-active' : ''}`}>
      <header>
        <Link to={STRATEGY_LINKS[card.key] ?? '/strategies/overview'} title="Open the strategy page">{card.label}</Link>
        <b className={card.strength === 2 ? sideClass(card.direction) : 'mb-faint'}>{!card.evaluated ? 'No reading' : card.strength === 2 ? side(card.direction) : card.strength === 1 ? 'Context only' : 'Not active'}</b>
      </header>
      <p>{card.state}</p>
      <small>{!card.evaluated ? 'The scanner has no result for the last session (too little history, or not recorded yet)'
        : `${card.strength === 2 ? 'Active' : 'Unchanged'} for ${plural(card.run, 'session')}${card.previous && card.run < cells.length ? ` · before: ${card.previous}` : ''}`} · active on {card.active_20} of the last 20</small>
      <LaneStrip cells={cells.slice(-40)} width={236} height={18} label={`${ticker} ${card.label}, last 40 sessions`} />
      {card.detail && fields.length > 0 && <dl>
        {fields.map(([field, label, format]) => {
          const value = card.detail?.[field]
          return value == null ? null : <div key={field}><dt>{label}</dt><dd>{typeof value === 'number' || typeof value === 'boolean' ? format(value as number) : String(value).toLowerCase().replace(/_/g, ' ')}</dd></div>
        })}
      </dl>}
    </article>
  )
}

const FEW = 10
function OutcomeCells({ stats }: { stats: StockResearchStats | undefined }) {
  if (!stats || stats.n === 0) return <><td className="mb-faint">0</td><td className="mb-faint">—</td><td className="mb-faint">—</td><td className="mb-faint">—</td></>
  const thin = stats.n < FEW
  return (
    <>
      <td className={thin ? 'sr-thin' : ''} title={thin ? `Fewer than ${FEW} cases: too few to read` : undefined}>{stats.n}{thin ? '*' : ''}</td>
      <td className={thin ? 'sr-thin' : ''}>{formatShare(stats.hit)}</td>
      <td className={thin ? 'sr-thin' : polarity(stats.median)}>{formatPercent(stats.median, 1)}</td>
      <td className={thin ? 'sr-thin' : polarity(stats.excess)}>{formatPoints(stats.excess, 1)}</td>
    </>
  )
}

type BoardSort = 'ticker' | 'trend' | 'net' | 'volatility' | 'relative' | 'active' | 'rank'

export default function StockResearchPage() {
  const [params, setParams] = useSearchParams()
  const setParam = (name: string, value: string) => setParams(current => {
    const next = new URLSearchParams(current)
    next.set(name, value)
    return next
  }, { replace: true })
  const [horizon, setHorizon] = useState('10')
  const [scope, setScope] = useState<'stocks' | 'sector' | 'etfs'>('stocks')
  const [sort, setSort] = useState<BoardSort>('net')
  const [descending, setDescending] = useState(true)

  const boardQuery = useQuery({ queryKey: ['stock-research-board'], queryFn: getStockResearchBoard, staleTime: 300_000, placeholderData: keepPreviousData })
  const board = boardQuery.data
  const rows = useMemo(() => board?.rows ?? [], [board])
  const requested = (params.get('ticker') ?? '').toUpperCase()
  const ticker = rows.some(row => row.ticker === requested) ? requested : rows.find(row => row.kind === 'STOCK')?.ticker ?? rows[0]?.ticker ?? ''
  const query = useQuery({ queryKey: ['stock-research', ticker], queryFn: () => getStockResearch(ticker), enabled: Boolean(ticker), staleTime: 300_000, placeholderData: keepPreviousData })
  const data = query.data
  // The price beside the picker: the portal's latest stored quote (today's price during a session); the last completed
  // close of the research read stands in when no quote can be read.
  const quote = useQuery({ queryKey: ['stock-research-quote', ticker], queryFn: () => getLatestQuote(ticker), enabled: Boolean(ticker), staleTime: 60_000, refetchInterval: 60_000, retry: false })
  // Nov 26 (user): the company name above the price; the price time moves to the tooltip.
  const identity = useQuery({ queryKey: ['security-identity', ticker], queryFn: () => getSecurityIdentity(ticker), enabled: Boolean(ticker), staleTime: 60 * 60_000, retry: false })
  const companyName = identity.data?.ticker?.toUpperCase() === ticker ? identity.data.security?.company_name ?? null : null
  const range = RANGES.find(item => item.value === params.get('range'))?.value ?? '126'

  usePublishPageContext({
    eyebrow: 'Stocks · research',
    title: 'Stocks Research',
    detail: 'One stock at a time: its trend, direction, volatility and strength against SPY, QQQ and its sector ETF, with each strategy across sessions and what followed.',
    status: [{ label: 'Through', value: board?.session ?? 'Unavailable' }, { label: 'Basis', value: 'Completed daily sessions' }],
  })

  if (boardQuery.isLoading) return <div className="options-flow-page"><div className="flow-state"><Database size={20} /><div><strong>Loading Stocks Research</strong><span>Reading the stored daily bars and strategy states.</span></div></div></div>
  if (!board || !ticker) return <div className="options-flow-page"><div className="flow-state flow-state--warning" role="alert"><AlertTriangle size={20} /><div><strong>Stocks Research unavailable</strong>
    <span>{boardQuery.error instanceof Error ? boardQuery.error.message : 'The research board could not be read.'}</span>
    <button type="button" className="ov-link" onClick={() => void boardQuery.refetch()}>Try again</button></div></div></div>

  const own = rows.find(row => row.ticker === ticker) as StockResearchBoardRow
  const benchmarks = data?.reads.relative.benchmarks ?? []
  const benchmarkNames = benchmarks.map(item => item.benchmark)
  const benchmark = benchmarkNames.includes(params.get('bench') ?? '') ? params.get('bench') as string : benchmarkNames[0] ?? 'SPY'
  const against = benchmarks.find(item => item.benchmark === benchmark)
  const sessions = Number(range)
  const rangeLabel = RANGES.find(item => item.value === range)?.label ?? ''
  const boardBench = own.kind === 'ETF' && benchmark === own.ticker ? 'SPY' : benchmark
  const relativeOf = (row: StockResearchBoardRow) => row.relative[boardBench] ?? (boardBench === data?.reads.relative.sector_etf && row.sector_etf ? row.relative[row.sector_etf] : null) ?? null
  const shown = rows.filter(row => scope === 'etfs' ? row.kind === 'ETF' : row.kind === 'STOCK' && (scope === 'stocks' || row.sector === own.sector))
  const sortValue = (row: StockResearchBoardRow): number | string | null => sort === 'ticker' ? row.ticker : sort === 'trend' ? (row.trend == null ? null : row.trend * 1000 + row.trend_sessions * Math.sign(row.trend || 1))
    : sort === 'net' ? row.net : sort === 'volatility' ? row.hv_percentile : sort === 'relative' ? relativeOf(row) : sort === 'rank' ? row.rank_60 : row.active_long - row.active_short
  const sorted = [...shown].sort((first, second) => {
    const a = sortValue(first)
    const b = sortValue(second)
    if (a == null || b == null) return a == null ? (b == null ? 0 : 1) : -1
    const order = typeof a === 'string' ? a.localeCompare(b as string) : (a as number) - (b as number)
    return descending ? -order : order
  })
  const header = (key: BoardSort, label: string, title?: string) => (
    <th scope="col" title={title} aria-sort={sort === key ? (descending ? 'descending' : 'ascending') : undefined}>
      <button type="button" className={`flow-sort${sort === key ? ' is-active' : ''}`} onClick={() => { if (sort === key) setDescending(!descending); else { setSort(key); setDescending(key !== 'ticker') } }}>
        {label}{sort === key ? (descending ? ' ↓' : ' ↑') : ''}</button>
    </th>
  )
  const relativeEnd = scaleEnd(shown.map(relativeOf).filter(isNumber), 1)

  return (
    <div className="options-flow-page ov-page mb-page sr-page">
      {/* Nov 26 (user): the summary is the page's banner, directly under the page header and above the controls (the
          form the header-dedupe work gave Market Conditions and Options Research): the read in the first line, the
          data facts in the second. */}
      <section className="ov-brief sr-brief" aria-label="Research summary">
        <Radio size={15} aria-hidden="true" />
        <div className="ov-brief__text">
          {data ? <>
            <p>
              <strong>{data.ticker}</strong> ({own.kind === 'ETF' ? 'ETF' : sectorName(own.sector)}){' '}
              {data.reads.trend.state == null ? 'has too little stored history for a trend read'
                : <>is in {data.reads.trend.state === 0 ? 'no clear trend' : `${data.reads.trend.state > 0 ? 'an' : 'a'} ${data.reads.trend.label.toLowerCase()}`} ({plural(data.reads.trend.sessions, 'session')}, ADX {data.reads.trend.adx?.toFixed(0) ?? '—'})</>}.{' '}
              <strong>{data.reads.direction.label}</strong>: {data.reads.direction.long} of {data.reads.direction.evidence.length} readings point long, {data.reads.direction.short} short.{' '}
              {data.reads.volatility.state && <>Volatility is {lower(data.reads.volatility.state)}{data.reads.volatility.direction ? ` and ${data.reads.volatility.direction}` : ''} ({formatShare(data.reads.volatility.hv20)} annualised).{' '}</>}
              {against && <>Over 20 sessions it is <strong className={polarity(against.relative['20'])}>{formatPoints(against.relative['20'], 1)}</strong> against {against.benchmark}. </>}
              <span>Observation, not a trade signal.</span>
            </p>
            <small className="ov-brief__facts">
              {data.sessions.length} completed daily sessions through {formatSession(data.session, true)}
              {data.facts.available ? ` · strategy states since ${formatSession(data.facts.first ?? data.session)}${data.facts.current ? '' : `, through ${formatSession(data.facts.latest ?? '')} only`}${data.facts.reconstructed ? ' (earlier sessions re-evaluated from stored bars)' : ''}`
                : ' · no strategy history recorded yet'}
              {data.reads.relative.sector_etf ? ` · sector ETF ${data.reads.relative.sector_etf}` : ''}{query.isFetching ? ' · updating…' : ''}
            </small>
          </> : <p>{query.isError ? `${ticker} could not be read.` : `Reading ${ticker}…`}</p>}
        </div>
      </section>

      <section className="ov-command" aria-label="Stocks Research controls">
        <StockPicker rows={rows} value={ticker} onPick={symbol => setParam('ticker', symbol)} />
        {(() => {
          const live = quote.data?.ticker === ticker && isNumber(quote.data.price) ? quote.data : null
          const price = live ? live.price : own.close
          const change = live ? (isNumber(live.change_percent) ? live.change_percent / 100 : null) : own.change
          const amount = live ? live.change : isNumber(own.close) && isNumber(own.change) ? own.close - own.close / (1 + own.change) : null
          const when = live ? `${live.source === 'daily' ? 'close' : 'as of'} ${new Date(live.as_of).toLocaleString('en-US', { timeZone: 'America/New_York', month: 'short', day: 'numeric', ...(live.source === 'daily' ? {} : { hour: 'numeric', minute: '2-digit' }) })}${live.source === 'daily' ? '' : ' ET'}`
            : own.live ? `today so far, ${formatSession(own.session)}` : `last close ${formatSession(own.session)}`
          return (
            <div className="ov-control sr-quote" aria-label={`${companyName ?? ticker} price, ${when}`} title={`${companyName ? `${companyName} (${ticker})` : ticker} · price ${when}`}>
              <span className="sr-name">{companyName ?? ticker}</span>
              <div><strong>{formatPrice(price)}</strong>
                <b className={polarity(change)}>{isNumber(amount) ? `${amount >= 0 ? '+' : '−'}${formatPrice(Math.abs(amount))}` : ''} ({formatPercent(change)})</b></div>
            </div>
          )
        })()}
        {benchmarkNames.length > 0 && <Segmented label="Measure against" value={benchmark} onChange={value => setParam('bench', value)}
          options={benchmarkNames.map(name => ({ value: name, label: name === data?.reads.relative.sector_etf ? `${name} · sector` : name }))} />}
        <Segmented label="Range" value={range} onChange={value => setParam('range', value)} options={RANGES.map(item => ({ ...item }))} />
      </section>

      {query.isError && <div className="flow-state flow-state--warning" role="alert"><AlertTriangle size={20} /><div><strong>{ticker} could not be read</strong><span>{query.error instanceof Error ? query.error.message : 'The research read failed.'}</span></div></div>}

      {data && <>
        <section className="flow-summary ov-summary sr-summary" aria-label="Research tiles">
          <div><span>Trend</span><strong className={polarity(data.reads.trend.state)}>{data.reads.trend.label}</strong>
            <small>{data.reads.trend.state == null ? 'Needs a 200-day average: about 220 stored daily sessions' : <>{plural(data.reads.trend.sessions, 'session')} · ADX {data.reads.trend.adx?.toFixed(0) ?? '—'}{data.reads.trend.strength ? ` (${data.reads.trend.strength})` : ''} · 50-day slope {formatPercent(data.reads.trend.slope50, 1)}</>}</small></div>
          <div><span>Direction</span><strong className={polarity(data.reads.direction.net)}>{data.reads.direction.label}</strong>
            <small>{data.reads.direction.long} long · {data.reads.direction.short} short · {data.reads.direction.neutral} neutral readings</small></div>
          <div><span>Volatility</span><strong>{formatShare(data.reads.volatility.hv20)} <i className="sr-unit">a year</i></strong>
            <small>{data.reads.volatility.state ?? 'Unranked'}{data.reads.volatility.direction ? `, ${data.reads.volatility.direction}` : ''} · higher than {formatShare(data.reads.volatility.hv_percentile)} of its stored sessions · typical day ±{formatShare(data.reads.volatility.expected_move_1d, 1)}</small></div>
          <div><span>Strength vs {against?.benchmark ?? '—'}</span><strong className={polarity(against?.relative['20'])}>{formatPoints(against?.relative['20'], 1)}</strong>
            <small>20 sessions{against?.ratio_trend ? ` · ratio ${against.ratio_trend === 'RISING' ? 'rising' : 'falling'}` : ''}{against?.ratio_high_60 ? ' · at a 60-session high' : against?.ratio_low_60 ? ' · at a 60-session low' : ''}</small></div>
          <div><span>Strategies active</span><strong><i className="mb-up">▲ {own.active_long}</i> <i className="mb-down">▼ {own.active_short}</i></strong>
            <small>{!data.facts.available ? 'No strategy history recorded yet' : own.new_today.length ? `New this session: ${own.new_today.join(', ')}` : 'Nothing new this session'}</small></div>
          <div><span>52-week range</span><strong>{formatShare(data.reads.trend.range_position)}</strong>
            <small>{formatPrice(data.reads.trend.low_52w)} to {formatPrice(data.reads.trend.high_52w)} · last {formatPrice(data.close[data.close.length - 1])}</small></div>
        </section>

        <div className="mb-grid sr-grid--wide">
          <Section icon={<LineChart size={17} />} title={`${ticker} · price, trend and strategies by session`}
            detail={`Daily closes · ${rangeLabel} · marks above a lane’s line are long, below are short; solid = active setup, faint = context only`}>
            <Timeline data={data} sessions={sessions} />
            <div className="ov-chart-foot"><span>Trend lane: up when price is above a rising 50-day average that is above the 200-day (solid while also above the 20-day), down for the mirror; empty where the stored history is too short for a 200-day average.
              {!data.facts.available && ' Strategy lanes are empty until the strategy history is recorded.'}</span></div>
          </Section>

          <Section icon={<Scale size={17} />} title="Direction evidence" detail={`${data.reads.direction.evidence.length} independent-looking readings, each long, short or neutral. Several share inputs, so count them as agreement, not proof.`}>
            <div className="sr-evidence">
              {[...new Set(data.reads.direction.evidence.map(item => item.group))].map(group => (
                <div key={group}><h3>{group}</h3>
                  {data.reads.direction.evidence.filter(item => item.group === group).map(item => (
                    <p key={item.name}><span>{item.name}</span><em>{item.value}</em><b className={sideClass(item.lean)}>{item.lean > 0 ? '▲ Long' : item.lean < 0 ? '▼ Short' : '—'}</b></p>
                  ))}
                </div>
              ))}
              <footer><span>Net</span><b className={polarity(data.reads.direction.net)}>{data.reads.direction.net > 0 ? '+' : ''}{data.reads.direction.net} · {data.reads.direction.label}</b></footer>
            </div>
          </Section>
        </div>

        <div className="mb-grid">
          <Section icon={<Compass size={17} />} title={`Relative strength · ${ticker} against ${benchmarkNames.join(', ')}`} detail={`Change since ${formatSession(data.sessions[Math.max(0, data.sessions.length - sessions - 1)])} · ${rangeLabel} · lower panel: ${ticker} minus ${benchmark}`}>
            <TimeChart labels={data.sessions.slice(-(sessions + 1))} tick={label => formatSession(label)} describe={label => formatSession(label, true)}
              ariaLabel={`${ticker} against ${benchmarkNames.join(', ')} over ${rangeLabel}`}
              panels={[
                { key: 'indexed', title: `Change over ${rangeLabel}`, height: 170, format: value => formatPercent(value, 1), zero: true,
                  lines: [{ key: ticker, name: ticker, color: colorOf(ticker, ticker), values: indexed(data.close, sessions) },
                    ...benchmarks.map(item => ({ key: item.benchmark, name: item.benchmark, color: colorOf(item.benchmark, ticker), values: indexed(item.closes, sessions) }))] },
                { key: 'spread', title: `${ticker} minus ${benchmark} (pp)`, height: 84, format: value => formatPoints(value, 1).replace(' pp', ''),
                  bars: { name: `${ticker} − ${benchmark}`, values: against ? spread(indexed(data.close, sessions), indexed(against.closes, sessions)) : [] } },
              ]} />
            <div className="flow-table-wrap"><table className="flow-table mb-table sr-table">
              <thead><tr><th scope="col">Against</th><th scope="col">5 sessions</th><th scope="col">20</th><th scope="col">60</th><th scope="col">120</th><th scope="col">Beta</th><th scope="col">Correlation</th><th scope="col">Ratio</th></tr></thead>
              <tbody>{benchmarks.map(item => (
                <tr key={item.benchmark} className={item.benchmark === benchmark ? 'is-spot' : ''}>
                  <td><Swatch color={colorOf(item.benchmark, ticker)} /> <b>{item.benchmark}</b>{item.benchmark === data.reads.relative.sector_etf ? <small className="db-inline"> sector</small> : null}</td>
                  {['5', '20', '60', '120'].map(key => <td key={key} className={polarity(item.relative[key])}>{formatPoints(item.relative[key], 1)}</td>)}
                  <td>{item.beta?.toFixed(2) ?? '—'}</td><td>{item.correlation?.toFixed(2) ?? '—'}</td>
                  <td>{item.ratio_trend == null ? '—' : item.ratio_trend === 'RISING' ? 'Rising' : 'Falling'}{item.ratio_high_60 ? ' · 60-session high' : item.ratio_low_60 ? ' · 60-session low' : ''}</td>
                </tr>
              ))}</tbody>
            </table></div>
            <div className="ov-chart-foot"><span>Points are the difference in return over the same sessions. Ratio rising = its 20-session average of {ticker} ÷ benchmark is above the 50-session one.
              {isNumber(data.reads.relative.rank_60) && <> Over 60 sessions {ticker} outperformed {formatShare(data.reads.relative.rank_60)} of the tracked stocks.</>}</span></div>
          </Section>

          <Section icon={<Gauge size={17} />} title={`Volatility · ${ticker}`} detail={`Annualised from daily returns · ${rangeLabel} · lower panel: average daily range as a share of price`}>
            <TimeChart labels={data.sessions.slice(-(sessions + 1))} tick={label => formatSession(label)} describe={label => formatSession(label, true)}
              ariaLabel={`${ticker} 20 and 60-session volatility and average daily range over ${rangeLabel}`}
              panels={[
                { key: 'hv', title: 'Volatility, annualised', height: 170, format: value => formatShare(value), lines: [
                  { key: 'hv20', name: '20 sessions', color: 'var(--mb-focus)', values: data.series.hv20.slice(-(sessions + 1)) },
                  { key: 'hv60', name: '60 sessions', color: 'var(--tm-muted)', values: data.series.hv60.slice(-(sessions + 1)) }] },
                { key: 'atr', title: 'Average daily range (ATR 14 ÷ price)', height: 84, format: value => formatShare(value, 1), lines: [
                  { key: 'atr', name: 'ATR', color: 'var(--mb-focus)', values: data.series.atr_pct.slice(-(sessions + 1)) }] },
              ]} />
            <div className="mb-stats sr-stats">
              <div><span>State</span><b>{data.reads.volatility.state ?? '—'}</b></div>
              <div title="Share of the stored sessions (up to a year) with lower 20-session volatility"><span>Rank in the year</span><b>{formatShare(data.reads.volatility.hv_percentile)}</b></div>
              <div title="Share of the last year’s sessions with narrower 20-session Bollinger bands"><span>Band width rank</span><b>{formatShare(data.reads.volatility.bb_width_percentile)}</b></div>
              <div><span>Typical day</span><b>±{formatShare(data.reads.volatility.expected_move_1d, 1)}</b></div>
              <div title="One standard deviation over five sessions at the 20-session volatility"><span>Typical week</span><b>±{formatShare(data.reads.volatility.expected_move_5d, 1)}</b></div>
              <div><span>Beta to SPY</span><b>{benchmarks.find(item => item.benchmark === 'SPY')?.beta?.toFixed(2) ?? '—'}</b></div>
            </div>
            <div className="ov-chart-foot"><span>Compressed = band width in the lowest fifth of the year, which often comes before a larger move in either direction; expanded = the highest fifth.</span></div>
          </Section>
        </div>

        <Section icon={<Layers size={17} />} title={`Strategies on ${ticker} today`} detail="Each strategy in its own terms, how long it has been in this state, and its last 40 sessions. Context-only states are shown but never counted as a setup.">
          <div className="sr-cards">{data.strategies.map(card => <StrategyCard key={card.key} card={card} ticker={ticker} cells={data.lanes.find(lane => lane.key === card.key)?.cells ?? []} />)}</div>
        </Section>

        <div className="mb-grid">
          <Section icon={<Target size={17} />} title="What followed each setup" detail={`Return ${horizon} sessions after a setup first became active, in the setup’s direction · last ${data.sessions.length} sessions`}
            aside={<div className="ov-section__tools"><Segmented label="Sessions after" value={horizon} onChange={setHorizon} options={data.horizons.map(value => ({ value: String(value), label: String(value) }))} /></div>}>
            {!data.facts.available ? <p className="ov-empty">No strategy history is recorded for {ticker} yet, so there is nothing to measure. It fills as each session is recorded.</p> :
            <div className="flow-table-wrap"><table className="flow-table mb-table sr-table sr-outcomes">
              <thead>
                <tr><th scope="col" rowSpan={2}>Strategy</th><th scope="colgroup" colSpan={4}>{ticker}</th><th scope="colgroup" colSpan={4}>All tracked stocks</th></tr>
                <tr><th scope="col">Cases</th><th scope="col">Gained</th><th scope="col">Median</th><th scope="col" title="Average return minus what the stock did over any same-length stretch">Vs usual</th>
                  <th scope="col">Cases</th><th scope="col">Gained</th><th scope="col">Median</th><th scope="col">Vs usual</th></tr>
              </thead>
              <tbody>{data.outcomes.map(row => (
                <tr key={row.key}><td><b>{row.label}</b><small className="db-inline"> {row.long_entries} long · {row.short_entries} short</small></td>
                  <OutcomeCells stats={row.stock[horizon]} /><OutcomeCells stats={row.all[horizon]} /></tr>
              ))}</tbody>
            </table></div>}
            <div className="ov-chart-foot"><span>A short setup “gained” when the price fell. “Vs usual” compares with the stock’s average move over any {horizon} sessions, so a rising market does not flatter long setups. * fewer than {FEW} cases.
              Hindsight over the stored sessions{data.facts.reconstructed ? ', some re-evaluated from stored bars after the fact' : ''}; no costs; not a forecast.</span></div>
          </Section>

          <Section icon={<Ruler size={17} />} title={`Levels around ${formatPrice(data.close[data.close.length - 1])}`} detail="Averages, open gaps, open fair value gaps, Fibonacci levels and the 52-week range on one ladder, by distance from the last close">
            <div className="flow-table-wrap"><table className="flow-table mb-table sr-table sr-levels">
              <thead><tr><th scope="col">Level</th><th scope="col">Price</th><th scope="col">Distance</th></tr></thead>
              <tbody>{(() => {
                const last = data.close[data.close.length - 1] as number
                const near = data.levels.filter(level => Math.abs(level.distance ?? 0) <= 0.2)
                const end = scaleEnd(near.map(level => level.distance).filter(isNumber), 1)
                const above = near.filter(level => (level.distance ?? 0) > 0)
                const at = near.filter(level => level.distance === 0)
                const below = near.filter(level => (level.distance ?? 0) < 0)
                const line = (level: typeof near[number]) => (
                  <tr key={level.label + level.price}><td><i className={`sr-kind sr-kind--${level.kind}`} aria-hidden="true" />{level.label}</td>
                    <td>{level.top ? `${formatPrice(level.price)} – ${formatPrice(level.top)}` : formatPrice(level.price)}</td>
                    <td>{level.distance === 0 ? <b>inside</b> : <Diverging value={level.distance} end={end} />}</td></tr>
                )
                return <>{above.map(line)}<tr className="sr-last"><td><b>{ticker} last close</b>{at.length ? ` · inside ${at.length} zone${at.length > 1 ? 's' : ''}` : ''}</td><td><b>{formatPrice(last)}</b></td><td>{above.length} above · {below.length} below</td></tr>{at.map(line)}{below.map(line)}</>
              })()}</tbody>
            </table></div>
            <div className="ov-chart-foot"><span>Levels within 20% of the last close. Levels above act as resistance, below as support; a cluster of different kinds at one price matters more than any single one.</span></div>
          </Section>
        </div>

        <div className="mb-grid">
          <Section icon={<Activity size={17} />} title={`Momentum · ${ticker}`} detail={`RSI 14 and the directional index (ADX with +DI and −DI) · ${rangeLabel}`}>
            <TimeChart labels={data.sessions.slice(-(sessions + 1))} tick={label => formatSession(label)} describe={label => formatSession(label, true)}
              ariaLabel={`${ticker} RSI and directional index over ${rangeLabel}`}
              panels={[
                { key: 'rsi', title: 'RSI 14 (above 70 stretched up, below 30 stretched down)', height: 110, format: value => value.toFixed(0), lines: [
                  { key: 'rsi', name: 'RSI', color: 'var(--mb-focus)', values: data.series.rsi.slice(-(sessions + 1)) }] },
                { key: 'dmi', title: 'Trend strength (ADX) and direction (+DI, −DI)', height: 130, format: value => value.toFixed(0), lines: [
                  { key: 'adx', name: 'ADX', color: 'var(--tm-muted)', values: data.series.adx.slice(-(sessions + 1)) },
                  { key: 'plus', name: '+DI', color: 'var(--tm-pos)', values: data.series.plus_di.slice(-(sessions + 1)) },
                  { key: 'minus', name: '−DI', color: 'var(--tm-neg)', values: data.series.minus_di.slice(-(sessions + 1)) }] },
              ]} />
            <div className="ov-chart-foot"><span>ADX measures how strong a trend is, not its direction: below 20 there is no trend to speak of. +DI above −DI means buyers are in control.</span></div>
          </Section>

          <Section icon={<CalendarRange size={17} />} title={`Seasonality · ${ticker}`} detail={`Average return by calendar month, each year as a dot${data.seasonality?.first_month ? ` · since ${data.seasonality.first_month}` : ''}`}>
            {data.seasonality ? <SeasonProfile ticker={ticker} season={data.seasonality} /> : <p className="ov-empty">No monthly bars are stored for {ticker}.</p>}
            <div className="ov-chart-foot"><span>Bars are the average; dots are single years; the count above is up-years of all years. The current month is marked and left out of its own average.</span></div>
          </Section>
        </div>
      </>}

      <Section icon={<ListOrdered size={17} />} title="Research board" detail={`Every tracked ${scope === 'etfs' ? 'ETF' : 'stock'} on the same reads · strips are the last ${board.sessions.length} sessions · select a row to research it${board.unavailable.length ? ` · no stored daily bars: ${board.unavailable.join(', ')}` : ''}`}
        aside={<div className="ov-section__tools"><Segmented label="Show" value={scope} onChange={setScope} options={[{ value: 'stocks', label: 'All stocks' }, { value: 'sector', label: own.kind === 'ETF' ? 'Sector' : sectorName(own.sector), disabled: own.kind === 'ETF' }, { value: 'etfs', label: 'ETFs' }]} /></div>}>
        <div className="flow-table-wrap"><table className="flow-table mb-table sr-table sr-board">
          <thead><tr>
            {header('ticker', 'Stock')}<th scope="col">Last</th>{header('trend', 'Trend')}{header('net', 'Direction', 'Long readings minus short readings')}
            {header('volatility', 'Volatility', '20-session volatility and its rank within the stock’s own year')}{header('relative', `20 vs ${boardBench}`)}{header('rank', '60-session rank', 'Share of tracked stocks it outperformed over 60 sessions')}
            {board.strategies.map(item => <th key={item.key} scope="col" className="sr-board__lane">{item.label.replace(' 9/21', '')}</th>)}
            {header('active', 'Active')}
          </tr></thead>
          <tbody>{sorted.map(row => (
            <tr key={row.ticker} className={row.ticker === ticker ? 'is-spot' : ''} onClick={() => { setParam('ticker', row.ticker); window.scrollTo({ top: 0, behavior: 'smooth' }) }}>
              <td><button type="button" className="mb-rowlink" onClick={event => { event.stopPropagation(); setParam('ticker', row.ticker); window.scrollTo({ top: 0, behavior: 'smooth' }) }}>{row.ticker}</button>
                <small className="db-inline">{row.kind === 'ETF' ? 'ETF' : sectorName(row.sector)}</small></td>
              <td>{formatPrice(row.close)} <i className={`sr-change ${polarity(row.change)}`}>{formatPercent(row.change, 1)}</i></td>
              <td className={polarity(row.trend)}>{row.trend_label}<small className="db-inline">{row.trend_sessions}d</small></td>
              <td><b className={polarity(row.net)}>{row.net > 0 ? '+' : ''}{row.net}</b> <small className="db-inline">{row.direction}</small></td>
              <td>{formatShare(row.hv20)}<small className="db-inline">{row.volatility_state == null || row.volatility_state === 'Normal' ? `rank ${formatShare(row.hv_percentile)}` : row.volatility_state}</small></td>
              <td><Diverging value={relativeOf(row)} end={relativeEnd} points /></td>
              <td>{row.kind === 'ETF' ? <span className="mb-faint">—</span> : formatShare(row.rank_60)}</td>
              {board.strategies.map(item => <td key={item.key} className="sr-board__lane"><LaneStrip cells={row.lanes[item.key] ?? []} width={56} height={14} label={`${row.ticker} ${item.label}, last ${board.sessions.length} sessions`} /></td>)}
              <td><i className="mb-up">▲{row.active_long}</i> <i className="mb-down">▼{row.active_short}</i>{row.new_today.length > 0 && <small className="db-inline" title={`New today: ${row.new_today.join(', ')}`}>{row.new_today.length} new</small>}</td>
            </tr>
          ))}</tbody>
        </table></div>
      </Section>

      <section className="flow-notes ov-notes" aria-label="How to read this page">
        <Info size={16} />
        <div><strong>How to read this page</strong>
          <p>Everything here is of completed daily sessions: the session in progress is not included. Trend, direction, volatility and relative strength are computed from stored daily bars. Strategy states are each session’s stored scanner result, reduced to long, short or none; a state counts as a setup only when it is active, not when it is background context. “What followed” is hindsight over the stored window, without costs, and small case counts are marked. Nothing here is a trade instruction.</p></div>
      </section>
    </div>
  )
}
