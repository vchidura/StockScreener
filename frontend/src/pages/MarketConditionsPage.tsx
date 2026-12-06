import { useEffect, useMemo, useRef, useState, type PointerEvent, type ReactNode } from 'react'
import { keepPreviousData, useQueries, useQuery } from '@tanstack/react-query'
import { Link, Navigate, useSearchParams } from 'react-router-dom'
import { AlertTriangle, BarChart3, Database, Gauge, Info, Radio, Target, Waves } from 'lucide-react'
import {
  getChartData, getIndexVolatility, getMarketBoard, getOptionsTide,
  type IndexVolatilityRead, type MarketBoardInstrument, type MarketBoardResponse, type MarketBoardSeasonality,
} from '../services/api'
import { usePublishPageContext } from '../layout/pageContext'
import {
  MONTHS, buildTide, formatClock, formatCompact, formatDollars, formatPercent, formatPoints,
  formatSession, formatShare, isNumber, niceTicks, polarity, regimeScore,
} from './marketBoardModel'
import './OptionsFlowPage.css'
import './OptionsOverviewPage.css'
import './MarketConditionsPage.css'
import { INDEX_BAND_NAMES, INDEX_BAND_NOTE, IndexBandCells, useIndexBand } from './IndexBand'
import { EXPECTED_MOVE_NAMES, ExpectedMovesChart, ExpectedMovesLegend, ExpectedMovesTable, useExpectedMoves } from './ExpectedMoves'
import type { ExpectedMovePeriod } from '../services/api'

export const RANGES = [{ value: '21', label: '1M' }, { value: '63', label: '3M' }, { value: '126', label: '6M' }, { value: '251', label: '1Y' }] as const
const SERIES_COLORS: Record<string, string> = { SPY: 'var(--mb-spy)', QQQ: 'var(--mb-qqq)' }
export const FOCUS_COLOR = 'var(--mb-focus)'
export const colorOf = (key: string) => SERIES_COLORS[key] ?? FOCUS_COLOR
export const nameOf = (item: MarketBoardInstrument) => item.ticker ?? item.label

export function useElementWidth<T extends HTMLElement>() {
  const ref = useRef<T | null>(null)
  const [width, setWidth] = useState(0)
  useEffect(() => {
    const element = ref.current
    if (!element) return
    setWidth(element.clientWidth)
    const observer = new ResizeObserver(entries => setWidth(Math.floor(entries[0].contentRect.width)))
    observer.observe(element)
    return () => observer.disconnect()
  }, [])
  return [ref, width] as const
}

export function Segmented<T extends string>({ label, value, options, onChange }: {
  label: string; value: T; options: ReadonlyArray<{ value: T; label: string; title?: string; disabled?: boolean }>; onChange: (value: T) => void
}) {
  return (
    <div className="ov-control">
      <span>{label}</span>
      <div className="flow-segmented ov-segmented" role="group" aria-label={label}>
        {options.map(option => (
          <button key={option.value} type="button" className={option.value === value ? 'active' : ''} aria-pressed={option.value === value}
            disabled={option.disabled} title={option.title} onClick={() => onChange(option.value)}>{option.label}</button>
        ))}
      </div>
    </div>
  )
}

export function Section({ icon, title, detail, aside, children }: { icon: ReactNode; title: string; detail: string; aside?: ReactNode; children: ReactNode }) {
  return (
    <section className="flow-section ov-section mb-section">
      <header className="flow-section__header"><div>{icon}<div><h2>{title}</h2><p>{detail}</p></div></div>{aside}</header>
      {children}
    </section>
  )
}

export const Swatch = ({ color, line = true }: { color: string; line?: boolean }) =>
  <i className={line ? 'mb-swatch mb-swatch--line' : 'mb-swatch'} style={{ background: color }} aria-hidden="true" />

/** The widest bar a TimeChart draws (px), so a few early-session bars do not fill the plot. */
export const MAX_BAR_WIDTH = 24

type Line = { key: string; name: string; color: string; values: Array<number | null>; dashed?: boolean; dash?: string }
type Panel = {
  key: string; title: string; height: number; format: (value: number) => string; zero?: boolean
  lines?: Line[]; bars?: { name: string; values: Array<number | null> }
}

/** Stacked panels on one time axis: lines with a label at their last point, or bars from zero. One hover for all. */
export function TimeChart({ labels, panels, tick, describe, ariaLabel }: {
  labels: string[]; panels: Panel[]; tick: (label: string) => string; describe: (label: string) => string; ariaLabel: string
}) {
  const [ref, width] = useElementWidth<HTMLDivElement>()
  const [hover, setHover] = useState<number | null>(null)
  const count = labels.length
  const left = 48
  const right = 92
  const plot = Math.max(10, width - left - right)
  // Nov 27 (live): with bars on the first and last point the bars were centred on the plot's edges, so the first one
  // covered the axis labels (or left the card) and, with a few early-session points, each bar was a sixth of the plot
  // wide. A chart with bars lays every point at the centre of its own slot; bars stay inside the plot and are capped.
  const banded = panels.some(panel => panel.bars)
  const slot = plot / Math.max(1, count)
  const x = (index: number) => banded ? left + (index + 0.5) * slot : left + (count > 1 ? index / (count - 1) : 0.5) * plot
  let cursor = 0
  const laid = panels.map(panel => {
    const values = [...(panel.lines ?? []).flatMap(line => line.values), ...(panel.bars?.values ?? [])].filter(isNumber)
    let low = values.length ? Math.min(...values) : 0
    let high = values.length ? Math.max(...values) : 1
    if (panel.zero || panel.bars) { low = Math.min(low, 0); high = Math.max(high, 0) }
    if (high === low) { high += Math.abs(high) * 0.1 || 1; low -= Math.abs(low) * 0.1 || 1 }
    const pad = (high - low) * 0.08
    low -= pad
    high += pad
    const top = cursor + 20
    cursor = top + panel.height + 6
    const y = (value: number) => top + (high - value) / (high - low) * panel.height
    const ends = (panel.lines ?? []).flatMap(line => {
      const index = line.values.reduce<number>((last, value, at) => (isNumber(value) ? at : last), -1)
      return index < 0 ? [] : [{ line, index, value: line.values[index] as number, y: y(line.values[index] as number) }]
    }).sort((first, second) => first.y - second.y)
    ends.forEach((end, index) => { if (index && end.y - ends[index - 1].y < 12) end.y = ends[index - 1].y + 12 })
    return { panel, top, y, ticks: niceTicks(low, high, 3), ends, hasData: values.length > 0 }
  })
  const height = cursor + 18
  const step = Math.max(1, Math.ceil(count / Math.max(2, Math.floor(plot / 84))))
  const move = (event: PointerEvent<SVGRectElement>) => {
    const box = event.currentTarget.getBoundingClientRect()
    const share = (event.clientX - box.left) / box.width
    setHover(Math.max(0, Math.min(count - 1, banded ? Math.floor(share * count) : Math.round(share * (count - 1)))))
  }
  const barWidth = Math.max(1, Math.min(MAX_BAR_WIDTH, slot - (slot > 5 ? 2 : 0)))
  return (
    <div className="ov-chart mb-chart" ref={ref}>
      {width > 0 && count > 0 && <svg width={width} height={height} role="img" aria-label={ariaLabel}>
        {laid.map(({ panel, top, y, ticks, ends, hasData }) => (
          <g key={panel.key}>
            <text className="mb-panel-title" x={left} y={top - 7}>{panel.title}</text>
            {ticks.map(value => (
              <g key={value} className={value === 0 ? 'ov-axis ov-axis--zero' : 'ov-axis'}>
                <line x1={left} x2={left + plot} y1={y(value)} y2={y(value)} />
                <text x={left - 6} y={y(value) + 3} textAnchor="end">{panel.format(value)}</text>
              </g>
            ))}
            {!hasData && <text className="ov-axis-label" x={left + plot / 2} y={top + panel.height / 2} textAnchor="middle">No data for this view</text>}
            {panel.bars?.values.map((value, index) => isNumber(value) && value !== 0 && (
              <rect key={index} className={value > 0 ? 'mb-bar mb-bar--up' : 'mb-bar mb-bar--down'} x={x(index) - barWidth / 2} width={barWidth}
                y={Math.min(y(0), y(value))} height={Math.max(1, Math.abs(y(value) - y(0)))} />
            ))}
            {(panel.lines ?? []).map(line => {
              let path = ''
              let drawing = false
              line.values.forEach((value, index) => {
                if (!isNumber(value)) { drawing = false; return }
                path += `${drawing ? 'L' : 'M'}${x(index).toFixed(1)},${y(value).toFixed(1)}`
                drawing = true
              })
              return <path key={line.key} className={line.dashed ? 'mb-line mb-line--reference' : 'mb-line'} d={path} style={{ stroke: line.color, ...(line.dash ? { strokeDasharray: line.dash } : {}) }} />
            })}
            {ends.map(end => (
              <g key={end.line.key}>
                <circle className="mb-end" cx={x(end.index)} cy={y(end.value)} r={3} style={{ fill: end.line.color }} />
                <text className="mb-end-label" x={left + plot + 8} y={end.y + 3}>{end.line.name} <tspan>{panel.format(end.value)}</tspan></text>
              </g>
            ))}
            {hover != null && (panel.lines ?? []).map(line => isNumber(line.values[hover]) && (
              <circle key={line.key} className="mb-hover-dot" cx={x(hover)} cy={y(line.values[hover] as number)} r={4} style={{ fill: line.color }} />
            ))}
          </g>
        ))}
        {labels.map((label, index) => index % step === 0 && index + step / 2 < count + step && (
          <text key={label} className="ov-axis-label" x={x(index)} y={height - 4} textAnchor={index === 0 && !banded ? 'start' : 'middle'}>{tick(label)}</text>
        ))}
        {hover != null && <line className="mb-crosshair" x1={x(hover)} x2={x(hover)} y1={12} y2={height - 18} />}
        <rect className="ov-hit" x={left} y={0} width={plot} height={height - 16} onPointerMove={move} onPointerLeave={() => setHover(null)} />
      </svg>}
      {hover != null && (
        <div className="ov-tooltip mb-tooltip" style={{ left: Math.max(0, Math.min(width - 224, x(hover) + 14)), top: 8 }}>
          <strong>{describe(labels[hover])}</strong>
          {panels.flatMap(panel => [
            ...(panel.lines ?? []).map(line => (
              <span key={panel.key + line.key}><Swatch color={line.color} />{line.name}<b>{isNumber(line.values[hover]) ? panel.format(line.values[hover] as number) : '—'}</b></span>
            )),
            ...(panel.bars ? [<span key={panel.key} className="ov-tooltip__net">{panel.bars.name}<b>{isNumber(panel.bars.values[hover]) ? panel.format(panel.bars.values[hover] as number) : '—'}</b></span>] : []),
          ])}
        </div>
      )}
    </div>
  )
}

/** A value as a bar from a centre zero line, with the number beside it. */
export function Diverging({ value, end, points = false }: { value: number | null | undefined; end: number; points?: boolean }) {
  const share = isNumber(value) && end > 0 ? Math.min(1, Math.abs(value) / end) * 50 : 0
  return (
    <span className="mb-diverging">
      <span className="mb-diverging__track" aria-hidden="true">
        <i className={isNumber(value) && value < 0 ? 'mb-diverging__bar mb-diverging__bar--down' : 'mb-diverging__bar'}
          style={isNumber(value) && value < 0 ? { right: '50%', width: `${share}%` } : { left: '50%', width: `${share}%` }} />
      </span>
      <b className={polarity(value)}>{points ? formatPoints(value) : formatPercent(value)}</b>
    </span>
  )
}


export function SeasonProfile({ ticker, season }: { ticker: string; season: MarketBoardSeasonality }) {
  const [ref, width] = useElementWidth<HTMLDivElement>()
  const [hover, setHover] = useState<number | null>(null)
  const values = season.months.flatMap(month => [month.average, ...month.years.map(year => year[1])]).filter(isNumber)
  if (isNumber(season.current.value)) values.push(season.current.value)
  const end = Math.max(0.01, ...values.map(Math.abs)) * 1.12
  const height = 250
  const box = { left: 46, right: 8, top: 22, bottom: 24 }
  const plotWidth = Math.max(10, width - box.left - box.right)
  const plotHeight = height - box.top - box.bottom
  const band = plotWidth / 12
  const y = (value: number) => box.top + (end - value) / (2 * end) * plotHeight
  const shown = hover == null ? null : season.months[hover]
  return (
    <div className="ov-chart mb-chart" ref={ref}>
      {width > 0 && <svg width={width} height={height} role="img" aria-label={`${ticker} average return by calendar month, with each year as a dot`}>
        {niceTicks(-end, end, 4).map(value => (
          <g key={value} className={value === 0 ? 'ov-axis ov-axis--zero' : 'ov-axis'}>
            <line x1={box.left} x2={box.left + plotWidth} y1={y(value)} y2={y(value)} />
            <text x={box.left - 6} y={y(value) + 3} textAnchor="end">{formatPercent(value, 0)}</text>
          </g>
        ))}
        {season.months.map((month, index) => {
          const centre = box.left + band * (index + 0.5)
          const isCurrent = month.month === season.current.month
          return (
            <g key={month.month} className={hover === index ? 'is-hover' : ''}>
              {isCurrent && <rect className="mb-current-band" x={centre - band / 2 + 1} y={box.top - 14} width={band - 2} height={plotHeight + 14} />}
              {isNumber(month.average) && <rect className={month.average >= 0 ? 'mb-bar mb-bar--up' : 'mb-bar mb-bar--down'} rx={2}
                x={centre - Math.min(13, band * 0.3)} width={Math.min(26, band * 0.6)} y={Math.min(y(0), y(month.average))} height={Math.max(1, Math.abs(y(month.average) - y(0)))} />}
              {month.years.map(([year, value]) => <circle key={year} className="mb-year-dot" cx={centre} cy={y(value)} r={2.5} />)}
              {isCurrent && isNumber(season.current.value) && <path className="mb-current-mark" d={`M${centre - 6},${y(season.current.value)}h12`} />}
              <text className="ov-axis-label" x={centre} y={box.top - 5} textAnchor="middle">{month.observations ? `${Math.round((month.positive_fraction ?? 0) * month.observations)}/${month.observations}` : ''}</text>
              <text className={isCurrent ? 'ov-axis-label mb-current-label' : 'ov-axis-label'} x={centre} y={height - 8} textAnchor="middle">{MONTHS[index]}</text>
              <rect className="ov-hit" x={centre - band / 2} y={0} width={band} height={height} onPointerEnter={() => setHover(index)} onPointerLeave={() => setHover(null)} />
            </g>
          )
        })}
      </svg>}
      {shown && (
        <div className="ov-tooltip mb-tooltip" style={{ left: Math.max(0, Math.min(width - 224, box.left + band * (hover as number + 1) + 6)), top: 8 }}>
          <strong>{ticker} · {MONTHS[shown.month - 1]}<small>{shown.observations} years</small></strong>
          <span>Average<b>{formatPercent(shown.average)}</b></span>
          <span>Median<b>{formatPercent(shown.median)}</b></span>
          <span>Up years<b>{shown.observations ? `${Math.round((shown.positive_fraction ?? 0) * shown.observations)} of ${shown.observations}` : '—'}</b></span>
          <span>Best / worst<b>{formatPercent(shown.best, 1)} / {formatPercent(shown.worst, 1)}</b></span>
          {shown.years.map(([year, value]) => <span key={year} className="mb-faint">{year}<b>{formatPercent(value)}</b></span>)}
          {shown.month === season.current.month && <span className="ov-tooltip__net">{season.current.year} so far<b>{formatPercent(season.current.value)}</b></span>}
        </div>
      )}
    </div>
  )
}

/** Dec 2 (user): the regime the rest of the page sits inside. Dec 5 (user, third look: the chart already shows the
    averages, and a table of attributes took too much room): one compact card per broad index with only what the chart
    does not show at a glance - its side of the long average and for how long, the 50/200 cross, the distance from its
    52-week high, where its volatility sits in the year, today's move against its usual move, implied volatility, and
    its 20 sessions against SPY. Selecting a card charts that index. Every state is a word with its number. */
function MarketRegime({ board, sessions, rangeLabel, shown, onShow, volatility }: {
  board: MarketBoardResponse; sessions: number; rangeLabel: string; shown: string; onShow: (ticker: string) => void
  volatility: Record<string, IndexVolatilityRead | undefined>
}) {
  const regime = board.regime
  if (!regime?.markets.length) return null
  const average = board.definitions.regime_average ?? 200
  const minimum = board.definitions.usual_move_minimum ?? 120
  const market = regime.markets.find(item => item.ticker === shown) ?? regime.markets[0]
  const byKey = new Map(board.instruments.map(item => [item.key, item]))
  const labels = board.calendar.slice(-(sessions + 1))
  const closes = (byKey.get(market.ticker)?.series ?? []).slice(-(sessions + 1))
  const averages = market.average_series.slice(-(sessions + 1))
  // Dec 5 (user): the 20- and 50-day averages as on Stocks Research (20 solid, 50 dashed, 200 dotted).
  const shortAverages = ([[20, market.average20_series], [50, market.average50_series]] as const)
    .filter(([, values]) => values?.some(isNumber))
    .map(([days, values]) => ({ key: `average${days}`, name: `${days}-day`, color: 'var(--tm-muted)', values: (values ?? []).slice(-(sessions + 1)), dash: days === 50 ? '6 3' : undefined }))
  const shares = new Map((board.breadth?.history ?? []).map(row => [row.session, row.above_average200 ?? null]))
  const breadthValues = labels.map(label => shares.get(label) ?? null)
  const live = Boolean(board.bar_date && board.bar_date < board.session)
  const panels = [
    { key: 'price', title: `${market.ticker} close and its ${shortAverages.length ? `${shortAverages.map(line => line.name.replace('-day', '')).join(', ')} and ` : ''}${average}-day averages`, height: 170, format: (value: number) => value.toFixed(0),
      lines: [
        { key: 'close', name: market.ticker, color: colorOf(market.ticker), values: closes },
        ...shortAverages,
        { key: 'average', name: `${average}-day`, color: 'var(--tm-ink)', values: averages, dashed: true, dash: '2 3' },
      ] },
    ...(breadthValues.some(isNumber) ? [{
      key: 'breadth', title: `Tracked stocks above their own ${average}-day average`, height: 84, format: (value: number) => formatShare(value),
      lines: [{ key: 'share', name: 'Share', color: FOCUS_COLOR, values: breadthValues }],
    }] : []),
  ]
  return (
    <Section icon={<Gauge size={17} />} title="Market regime"
      detail={`Each broad index against its ${average}-day average, its distance from the high, and how volatile it is · select one to chart it`}>
      <div className="mb-regime-cards" role="group" aria-label="Market regime by index">
        {regime.markets.map(item => {
          const score = regimeScore(item.ticker, byKey.get(item.ticker)?.series ?? [], board.calendar,
            { 20: item.average20_series, 50: item.average50_series, 200: item.average_series }, item.day?.state ?? null, minimum)
          const iv = volatility[item.ticker]?.current
          const vsSpy = item.ticker === 'SPY' ? null : byKey.get(item.ticker)?.relative?.SPY?.['20'] ?? null
          const day = item.day
          const times = day?.usual_move ? Math.abs(day.move) / day.usual_move : null
          const facts: Array<{ key: string; text: string; tone?: string; title: string }> = [
            ...(score.cross ? [{ key: 'cross', text: `50-day ${score.cross.above ? 'above' : 'below'} 200-day${score.cross.since ? ` since ${formatSession(score.cross.since)}` : ''}`,
              tone: score.cross.above ? 'mb-up' : 'mb-down', title: score.cross.since ? `Crossed on ${formatSession(score.cross.since, true)}` : `For all ${score.cross.sessions} sessions the stored averages cover` }] : []),
            ...(isNumber(score.drawdown) ? [{ key: 'high', text: score.drawdown > -0.005 ? 'At its 52-week high' : `${formatShare(-score.drawdown, 1)} off its high`,
              tone: score.drawdown > -0.005 ? 'mb-up' : undefined, title: 'Close against the highest close of the stored year' }] : []),
            ...(score.volatility.band && isNumber(score.volatility.below) ? [{ key: 'vol', text: `Volatility ${score.volatility.band.toLowerCase()} · HV ${formatShare(score.volatility.now, 0)}`,
              tone: score.volatility.band === 'HIGH' ? 'mb-warn' : undefined, title: `20-day historic volatility, higher than ${formatShare(score.volatility.below)} of the last ${score.volatility.count} sessions` }] : []),
            ...(day?.state ? [{ key: 'day', text: `${live ? 'Today' : 'Session'} ${formatPercent(day.move)}${isNumber(times) ? ` · ${times.toFixed(1)}× usual` : ''}`,
              tone: day.state === 'VOLATILE' ? 'mb-warn' : undefined, title: `${day.state === 'VOLATILE' ? 'Volatile' : 'Calm'} session: its move against the median size of its moves before it (${formatShare(day.usual_move, 2)}); ${score.volatileSessions.count} of the last ${score.volatileSessions.of} sessions were volatile` }] : []),
            ...(iv ? [{ key: 'iv', text: `IV ${formatShare(iv.iv, 1)} · rank ${formatShare(volatility[item.ticker]?.lookback.iv_rank)}`, title: '30-day at-the-money implied volatility and its rank over 252 sessions' }] : []),
            ...(isNumber(vsSpy) ? [{ key: 'spy', text: `${formatPoints(vsSpy, 1)} vs SPY`, tone: polarity(vsSpy), title: `${item.ticker}'s 20-session return minus SPY's` }] : []),
          ]
          return (
            <button key={item.ticker} type="button" className={`mb-regime-card${item.ticker === market.ticker ? ' is-selected' : ''}`} aria-pressed={item.ticker === market.ticker} onClick={() => onShow(item.ticker)}>
              <span className="mb-regime-card__name"><strong>{item.ticker}</strong>{item.label}</span>
              {item.trend
                ? <span className={`mb-regime-card__trend ${item.trend.above ? 'mb-up' : 'mb-down'}`}>{item.trend.above ? '▲' : '▼'} {formatShare(Math.abs(item.trend.distance), 1)} {item.trend.above ? 'above' : 'below'} the {average}-day
                    <small>{item.trend.complete ? '' : 'at least '}{item.trend.sessions} session{item.trend.sessions === 1 ? '' : 's'}</small></span>
                : <span className="mb-regime-card__trend mb-faint">{average}-day needs {average} sessions</span>}
              <span className="mb-regime-card__facts">{facts.map(fact => <i key={fact.key} className={fact.tone} title={fact.title}>{fact.text}</i>)}</span>
            </button>
          )
        })}
      </div>
      {averages.some(isNumber)
        ? <TimeChart labels={labels} tick={label => formatSession(label)} describe={label => formatSession(label, true)}
            ariaLabel={`${market.ticker} close against its 20-, 50- and ${average}-day averages over ${rangeLabel}, and the share of tracked stocks above their own ${average}-day average`}
            panels={panels} />
        : <p className="ov-empty">The {average}-day average needs {average} stored daily sessions ({board.daily_sessions} stored).</p>}
      <div className="ov-chart-foot"><span>Hover a fact for its definition. A regime is context for every other read on this page, not a signal.</span></div>
    </Section>
  )
}


export default function MarketConditionsPage() {
  const [params, setParams] = useSearchParams()
  const setParam = (name: string, value: string) => setParams(current => {
    const next = new URLSearchParams(current)
    next.set(name, value)
    return next
  }, { replace: true })
  const [movePeriods, setMovePeriods] = useState<ExpectedMovePeriod[]>(['daily', 'weekly', 'monthly'])

  const query = useQuery({ queryKey: ['market-board'], queryFn: getMarketBoard, staleTime: 60_000, placeholderData: keepPreviousData })
  const board = query.data
  const instruments = useMemo(() => board?.instruments ?? [], [board])
  const byKey = useMemo(() => new Map(instruments.map(item => [item.key, item])), [instruments])
  const benchmarks = board?.benchmarks ?? []
  // Dec 5 (user): one Index control (SPY / QQQ / IWM, the regime's broad indexes) drives the summary, the volatility tiles,
  // the regime chart, expected moves and the default tides. `bench` is read for addresses made before it existed. Sector
  // rankings need a yardstick with relative returns (SPY / QQQ), so IWM ranks sectors against the first one.
  const indexNames = board?.regime?.markets.length ? board.regime.markets.map(item => item.ticker) : benchmarks
  const index = [params.get('index'), params.get('bench')].find(name => name && indexNames.includes(name)) ?? indexNames[0] ?? 'SPY'
  const tideIndexName = (pick: string | null) => (pick && indexNames.includes(pick) ? pick : index)
  // Dec 5 (user, second look): each chart has its own SPY / QQQ / IWM picker, so a change needs no trip to the top. A chart
  // starts on the Index (which drives the banner and the volatility tiles) and keeps its own pick until the Index changes.
  const [regimeTicker, setRegimeTicker] = useState<string | null>(null)
  const [moveTicker, setMoveTicker] = useState<string | null>(null)
  const [tidePick, setTidePick] = useState<string | null>(null)
  const [optionPick, setOptionPick] = useState<string | null>(null)
  const moveNames = EXPECTED_MOVE_NAMES.filter(name => indexNames.includes(name))
  const moveIndex = moveTicker ?? (moveNames.includes(index as typeof moveNames[number]) ? index : moveNames[0] ?? 'SPY')
  const expectedMoves = useExpectedMoves(moveIndex)
  const range = RANGES.find(item => item.value === params.get('range'))?.value ?? '63'
  // Dec 5 (user): sectors, rotation, seasonality, breadth history and the stocks table moved to Sector Performance. Both
  // tides show the indexes only (user: no sector or stock tickers on this page).
  const tideTicker = tideIndexName(tidePick)
  // Dec 5 (user): implied and historic volatility of the index, with IV rank and percentile over 252 sessions. A failed
  // read leaves the four tiles saying so; nothing else on the page depends on it.
  const volatility = useQuery({ queryKey: ['index-volatility', index], queryFn: () => getIndexVolatility(index),
    enabled: Boolean(board), staleTime: 300_000, retry: false, placeholderData: keepPreviousData })
  // Dec 5 (user): the regime scorecard's implied-volatility row, one read per broad index (the tiles share the cache).
  const regimeVolatility = useQueries({ queries: indexNames.map(name => ({ queryKey: ['index-volatility', name], queryFn: () => getIndexVolatility(name),
    enabled: Boolean(board), staleTime: 300_000, retry: false })) })

  const tideTickers = [...new Set([tideTicker, ...benchmarks])]
  const intraday = useQueries({
    queries: tideTickers.map(ticker => ({
      queryKey: ['market-board-intraday', ticker], queryFn: () => getChartData(ticker, '1d', '5m'),
      // 5-minute bars change once per window, so each open page asks for them once per window, not once a minute.
      enabled: Boolean(board), staleTime: 300_000, retry: 1,
    })),
  })
  const tide = useMemo(() => buildTide(
    Object.fromEntries(tideTickers.map((ticker, index) => [ticker, intraday[index]?.data])),
    Object.fromEntries(tideTickers.map(ticker => [ticker, byKey.get(ticker)])), tideTicker,
    // eslint-disable-next-line react-hooks/exhaustive-deps
  // Dec 5: one key for the bars' update times - a spread array changed size when the board's benchmarks arrived.
  ), [tideTickers.join(','), byKey, intraday.map(result => result.dataUpdatedAt).join(',')])

  const optionUnderlyer = tideIndexName(optionPick)
  const setIndex = (value: string) => {
    setRegimeTicker(null)
    setMoveTicker(null)
    setTidePick(null)
    setOptionPick(null)
    setParams(current => {
      const next = new URLSearchParams(current)
      next.set('index', value)
      next.delete('bench')
      next.delete('tide')   // an address from when the market tide had its own ticker
      return next
    }, { replace: true })
  }
  const optionsTide = useQuery({
    queryKey: ['options-tide', optionUnderlyer], queryFn: () => getOptionsTide(optionUnderlyer),
    enabled: Boolean(board), staleTime: 60_000, retry: false, placeholderData: keepPreviousData,
  })
  // Nov 30 (user): SPY / QQQ only - the intraday band and the same-day call and put under the Options tide.
  const indexBand = useIndexBand(optionsTide.data?.underlyer ?? optionUnderlyer)

  usePublishPageContext({
    eyebrow: 'Market · conditions',
    title: 'Market Conditions',
    detail: 'The backdrop for the session: SPY, QQQ and IWM against their long averages, the options-implied ranges, and today’s equity and options tide. Sectors and stocks are on Sector Performance.',
    status: [{ label: 'Session', value: board?.session ?? 'Unavailable' }],
  })

  // Dec 5: links made before the split (the Market Board's sector cells, saved addresses) carried a sector focus.
  if (params.has('focus')) return <Navigate to={`/sector-performance?${params}`} replace />
  if (query.isLoading) return <div className="options-flow-page"><div className="flow-state"><Database size={20} /><div><strong>Loading market conditions</strong><span>Reading the stored daily bars of the tracked tickers.</span></div></div></div>
  if (!board) return <div className="options-flow-page"><div className="flow-state flow-state--warning" role="alert"><AlertTriangle size={20} /><div><strong>Market Conditions unavailable</strong>
    <span>{query.error instanceof Error ? query.error.message : 'The stored market board could not be read.'}</span>
    <button type="button" className="ov-link" onClick={() => void query.refetch()}>Try again</button></div></div></div>

  const sessions = Number(range)
  const rangeLabel = RANGES.find(item => item.value === range)?.label ?? ''
  const indexRow = byKey.get(index)
  const regimeMarket = board.regime?.markets.find(item => item.ticker === index) ?? board.regime?.markets[0]
  const breadth = board.breadth
  const tideLoading = intraday.some(result => result.isLoading)
  const missing = Object.keys(board.unavailable)
  const volData = volatility.data
  const sectorLink = (focus?: string) => `/sector-performance?${new URLSearchParams({ ...(focus ? { focus } : {}), range })}`

  return (
    <div className="options-flow-page ov-page mb-page">
      {/* Nov 26 (user): the summary is the page's banner; the data facts below it came from the old data-stamp strip,
          which was removed because its "Session ... prices as of" line repeated the page header. */}
      <section className={`ov-brief${board.stale ? ' is-stale' : ''}`} aria-label="Market summary">
        <Radio size={15} aria-hidden="true" />
        <div className="ov-brief__text">
          <p>
            {board.stale && <span className="ov-brief__stale">Not current (expected {formatSession(board.expected_session)}). </span>}
            {indexRow && <><strong>{index} {formatPercent(indexRow.return1)}</strong> on {formatSession(board.session)}, {formatPercent(indexRow.returns?.['20'])} over 20 sessions. </>}
            {regimeMarket?.trend && <>{regimeMarket.ticker} is {regimeMarket.trend.above ? 'above' : 'below'} its {board.definitions.regime_average ?? 200}-day average by {formatShare(Math.abs(regimeMarket.trend.distance), 1)}{regimeMarket.day?.state ? `, a ${regimeMarket.day.state === 'VOLATILE' ? 'volatile' : 'calm'} session for it` : ''}. </>}
            {breadth && breadth.sma50.evaluated > 0 && <>{breadth.advancing} of {breadth.stocks} tracked stocks are up; {formatShare(breadth.sma50.above / breadth.sma50.evaluated)} sit above their 50-day average. </>}
            <span>Observation, not a trade signal.</span>
          </p>
          <small className="ov-brief__facts">
            {instruments.filter(item => item.ticker).length} tracked tickers · {board.daily_sessions} stored daily sessions{board.bar_date ? ` through ${formatSession(board.bar_date)}, plus today's live price` : ''}
            {missing.length > 0 && ` · no daily history: ${missing.join(', ')}`}
          </small>
        </div>
      </section>

      <section className="ov-command" aria-label="Market Conditions controls">
        <Segmented label="Index" value={index} onChange={setIndex} options={indexNames.map(name => ({ value: name, label: name }))} />
        <Segmented label="Chart range" value={range} onChange={value => setParam('range', value)}
          options={RANGES.map(item => ({ ...item, disabled: board.calendar.length <= Number(item.value), title: board.calendar.length <= Number(item.value) ? 'Not enough stored daily sessions' : 'How far back the regime and expected-moves charts reach' }))} />
        <Link className="ov-link mb-sector-link" to={sectorLink()}>Sectors and stocks → Sector Performance</Link>
      </section>

      {query.isError && <div className="flow-state flow-state--warning" role="status"><AlertTriangle size={20} /><div><strong>Latest read failed</strong><span>Showing the last board that loaded ({formatSession(board.session)}).</span></div></div>}

      <section className="flow-summary ov-summary" aria-label="Market summary tiles">
        {/* Dec 5 (user): the yardstick's implied and historic volatility with IV rank and percentile (Barchart-style strip);
            the trend mix, volatility state and setup tiles of the tracked stocks moved to Sector Performance. */}
        <div><span>{index} implied volatility</span>
          <strong>{volData?.current ? formatShare(volData.current.iv, 2) : '—'}</strong>
          <small>{volData?.current ? `30-day at the money · ${volData.current.source === 'LIVE' ? 'latest capture' : `close ${formatSession(volData.current.session)}`}` : volatility.isError ? 'Implied volatility unavailable' : 'Reading the stored chains…'}</small></div>
        <div><span>{index} historic volatility</span>
          <strong>{formatShare(indexRow?.volatility20, 2)}</strong>
          <small>{board.definitions.volatility_window}-day, annualised{volData?.current && isNumber(indexRow?.volatility20) ? ` · IV ${volData.current.iv >= (indexRow?.volatility20 as number) ? 'above' : 'below'} it by ${(Math.abs(volData.current.iv - (indexRow?.volatility20 as number)) * 100).toFixed(1)} pts` : ''}</small></div>
        <div><span>IV rank</span>
          <strong>{formatShare(volData?.lookback.iv_rank, 2)}</strong>
          <small>{volData?.lookback.low != null ? `${formatShare(volData.lookback.low, 1)} to ${formatShare(volData.lookback.high, 1)} over ${volData.lookback.with_value} sessions${volData.lookback.missing ? ` (${volData.lookback.missing} without a value)` : ''}` : '—'}</small></div>
        <div><span>IV percentile</span>
          <strong>{formatShare(volData?.lookback.iv_percentile)}</strong>
          <small>{volData?.lookback.with_value ? `of ${volData.lookback.with_value} sessions had lower IV` : '—'}</small></div>
        <div><span>Breadth · tracked stocks</span><strong>{breadth ? `${breadth.advancing} up / ${breadth.declining} down` : '—'}</strong>
          <small>{breadth ? `${breadth.near_high} within ${formatShare(breadth.near_extreme_fraction)} of a 52-week high, ${breadth.near_low} of a low` : 'No tracked stocks'}</small></div>
        <div><span>Above moving average</span><strong>{breadth?.sma50.evaluated ? formatShare(breadth.sma50.above / breadth.sma50.evaluated) : '—'}</strong>
          <small>50-day · 20-day {breadth?.sma20.evaluated ? formatShare(breadth.sma20.above / breadth.sma20.evaluated) : '—'} · 200-day {breadth?.sma200.evaluated ? formatShare(breadth.sma200.above / breadth.sma200.evaluated) : '—'}</small></div>
      </section>

      <MarketRegime board={board} sessions={sessions} rangeLabel={rangeLabel} shown={regimeTicker ?? index} onShow={setRegimeTicker}
        volatility={Object.fromEntries(indexNames.map((name, at) => [name, regimeVolatility[at]?.data]))} />

      <div className="mb-grid">
        <Section icon={<Waves size={17} />} title={`Market tide · ${tideTicker}${tide.session ? ` · ${formatSession(tide.session)}` : ''}`}
          detail={`5-minute bars · change from ${tide.baseline === 'PRIOR_CLOSE' ? 'the prior close' : 'the session open'}`}
          aside={indexNames.length > 1 ? <Segmented label="Index" value={tideTicker} onChange={setTidePick} options={indexNames.map(name => ({ value: name, label: name }))} /> : undefined}>
          {tide.times.length ? <TimeChart labels={tide.times.map(String)} tick={label => formatClock(Number(label))} describe={label => `${formatClock(Number(label))} ET`}
            ariaLabel={`Intraday change of ${tideTickers.join(', ')} with ${tideTicker} cumulative up-minus-down volume`}
            panels={[
              { key: 'price', title: 'Change today', height: 170, format: value => formatPercent(value), zero: true,
                lines: tideTickers.map(ticker => ({ key: ticker, name: ticker, color: colorOf(ticker), values: tide.changes[ticker] ?? [] })) },
              { key: 'volume', title: `${tideTicker} volume tide (shares, up bars minus down bars, cumulative)`, height: 84, format: formatCompact,
                bars: { name: 'Volume tide', values: tide.volume } },
            ]} />
            : <p className="ov-empty">{tideLoading ? 'Reading the session’s 5-minute bars…' : `No 5-minute bars are stored for ${tideTicker} yet.`}</p>}
          <div className="ov-chart-foot"><span>The volume tide adds a bar’s volume when it closes above its open and subtracts it when it closes below: a price-based proxy, not signed trades or options premium.</span></div>
        </Section>

        <Section icon={<BarChart3 size={17} />} title={`Options tide · ${optionsTide.data?.underlyer ?? optionUnderlyer}${optionsTide.data?.session_date ? ` · ${formatSession(optionsTide.data.session_date)}` : ''}`}
          detail="Premium traded at the ask minus at the bid, calls and puts, running total · stored large prints on streamed contracts"
          aside={indexNames.length > 1 ? <Segmented label="Index" value={optionUnderlyer} onChange={setOptionPick} options={indexNames.map(name => ({ value: name, label: name }))} /> : undefined}>
          {optionsTide.data?.available ? <TimeChart labels={optionsTide.data.buckets.map(bucket => String(bucket.time))} tick={label => formatClock(Number(label))}
            describe={label => `${formatClock(Number(label))} ET`} ariaLabel={`${optionsTide.data.underlyer} running net call and put premium, and net option volume`}
            panels={[
              { key: 'premium', title: 'Net premium, running total', height: 170, format: formatDollars, zero: true, lines: [
                { key: 'calls', name: 'Calls', color: 'var(--flow-call)', values: optionsTide.data.buckets.map(bucket => bucket.cumulative_call_net_premium) },
                { key: 'puts', name: 'Puts', color: 'var(--flow-put)', values: optionsTide.data.buckets.map(bucket => bucket.cumulative_put_net_premium) }] },
              { key: 'volume', title: 'Net volume (contracts: calls at ask minus bid, less the same for puts)', height: 84, format: formatCompact,
                bars: { name: 'Net volume', values: optionsTide.data.buckets.map(bucket => bucket.cumulative_net_volume) } },
            ]} />
            : <p className="ov-empty">{optionsTide.isLoading ? 'Reading the stored option prints…'
              : optionsTide.isError ? `Options tide unavailable: ${optionsTide.error instanceof Error ? optionsTide.error.message : 'the read failed'}`
                : `No stored option prints with a bid or ask side for ${optionUnderlyer} in this session yet.`}</p>}
          {INDEX_BAND_NAMES.includes(optionsTide.data?.underlyer ?? optionUnderlyer) && <>
            <dl className="mc-index-band"><IndexBandCells band={indexBand.data} /></dl>
            <div className="ov-chart-foot"><span>{INDEX_BAND_NOTE}</span></div>
          </>}
          <div className="ov-chart-foot"><span>
            Calls rising faster, or puts falling, reads as more bullish positioning; the reverse as more bearish. Lines moving together say little.
            {optionsTide.data?.totals && <> In the net: {formatShare(optionsTide.data.totals.premium_in_net_fraction)} of stored premium ({optionsTide.data.totals.prints_in_net.toLocaleString('en-US')} of {optionsTide.data.totals.prints.toLocaleString('en-US')} prints); inside-spread and multi-leg prints are left out. Smaller than a whole-market figure.</>}
          </span></div>
        </Section>
      </div>

      <Section icon={<Target size={17} />} title={`Expected moves · ${moveIndex}`}
        detail={`Daily candles over ${expectedMoves.data?.bars.length && expectedMoves.data.bars.length < sessions ? `the ${expectedMoves.data.bars.length} sessions of stored raw bars (since ${formatSession(expectedMoves.data.bars[0].session)})` : rangeLabel} with the range options priced at the close before each session, week and month: that close ± the at-the-money straddle of the expiry ending the period`}
        aside={<div className="mb-em-controls">
          {moveNames.length > 1 && <Segmented label="Index" value={moveIndex} onChange={setMoveTicker} options={moveNames.map(name => ({ value: name, label: name }))} />}
          <div className="ov-control"><span>Ranges</span>
            <div className="flow-segmented ov-segmented" role="group" aria-label="Ranges">
              {(['daily', 'weekly', 'monthly'] as ExpectedMovePeriod[]).map(period => {
                const on = movePeriods.includes(period)
                return <button key={period} type="button" className={on ? 'active' : ''} aria-pressed={on}
                  onClick={() => setMovePeriods(current => on ? current.filter(item => item !== period) : [...current, period].sort((a, b) => ['daily', 'weekly', 'monthly'].indexOf(a) - ['daily', 'weekly', 'monthly'].indexOf(b)))}>
                  {period === 'daily' ? 'Daily' : period === 'weekly' ? 'Weekly' : 'Monthly'}</button>
              })}
            </div>
          </div>
        </div>}>
        {expectedMoves.isLoading && <p className="ov-empty">Reading the stored chain captures…</p>}
        {expectedMoves.error && <p className="ov-empty">Expected moves are unavailable: {(expectedMoves.error as Error).message}</p>}
        {expectedMoves.data && (expectedMoves.data.bars.length
          ? <>
              <ExpectedMovesLegend periods={movePeriods} />
              <ExpectedMovesChart read={expectedMoves.data} sessions={sessions} periods={movePeriods} />
              <ExpectedMovesTable read={expectedMoves.data} />
              <p className="mb-em-note">{expectedMoves.data.note} Ranges start with the chain capture (Nov 9 2026); a quarterly range would need a longer capture and is not shown.</p>
            </>
          : <p className="ov-empty">No stored daily bars for {moveIndex}{expectedMoves.data.reason ? ` (${expectedMoves.data.reason})` : ''}.</p>)}
      </Section>

      <section className="flow-section ov-notes" role="note" aria-label="How to read this page">
        <header className="flow-section__header"><div><Info size={17} /><div><h2>How to read this page</h2><p>Definitions, coverage and limits</p></div></div></header>
        <ul>
          <li><strong>Research observation, not a trade signal.</strong> Nothing on this page places, suggests or ranks an order.</li>
          <li><strong>Coverage is the tracked universe</strong> ({instruments.filter(item => item.ticker).length} tickers), not the whole market. Breadth counts its {breadth?.stocks ?? 0} stocks only.</li>
          <li><strong>Index</strong> at the top picks SPY, QQQ or IWM for the summary and the volatility tiles, and is where each chart starts; each chart has its own picker, kept until the top Index changes. <strong>Chart range</strong> sets how far back the regime and expected-move charts reach; expected moves uses unadjusted bars, the prices option strikes are quoted in, and those are stored from Jun 8 2026 only, so a longer range shows what is stored.</li>
          <li><strong>Market tide</strong> charts the picked index with SPY and QQQ from the stored 5-minute bars; the <strong>Options tide</strong> is the picked index’s stored option prints.</li>
          <li><strong>Prices</strong> are split-adjusted closes without dividends; today’s value is the latest published 5-minute window while the session runs.</li>
          <li><strong>Implied volatility</strong> is {index}’s 30-day at-the-money IV. From Nov 9 2026 it is the provider’s IV in the stored close chain (the latest capture while the session runs); before that it is reconstructed from each option’s daily close (its last trade), labelled as such, and close to the provider’s on the days both exist (SPY within about half a vol point). <strong>IV rank</strong> places today between the lowest and highest IV of the last 252 sessions; <strong>IV percentile</strong> is the share of those sessions with lower IV. Sessions where the reconstruction had no 30-day bracket are left out and counted. <strong>Historic volatility</strong> is the annualised standard deviation of the last {board.definitions.volatility_window} daily returns. They describe how options are priced, not a direction.</li>
          <li><strong>Options tide</strong> sums premium traded at or above the ask minus at or below the bid, for calls and for puts, from the stored prints: those that passed the stream’s size or premium filter, on the streamed contracts of the options underlyings. It is not a whole-market total and will read smaller than vendor figures.</li>
          <li><strong>Market regime</strong> gives each tracked broad index one card: which side of its {board.definitions.regime_average ?? 200}-day average it is on and for how many sessions (“at least” means the stored bars do not reach the day it crossed); the 50-day against the 200-day and the session it crossed; its distance from the stored year’s highest close; its 20-day historic volatility as low, normal or high by thirds of the stored year; the session’s move against its usual move (the median size of the moves before it, up to {board.definitions.usual_move_sessions ?? 252} and at least {board.definitions.usual_move_minimum ?? 120}: larger is a volatile session); its 30-day implied volatility and rank; and its 20 sessions against SPY. It describes the backdrop; in the lab’s tests no trade rule became reliable by filtering on it.</li>
          <li><strong>Sectors</strong> (ranking, rotation, participation, seasonality, breadth history) are on <Link to={sectorLink()}>Sector Performance</Link>; one sector’s stocks are on <Link to="/sector-intelligence">Sector Intelligence</Link>.</li>
          <li><strong>Not on this page:</strong> a sentiment gauge; its inputs (volatility index, credit, whole-market breadth) are not stored.</li>
        </ul>
      </section>
    </div>
  )
}
