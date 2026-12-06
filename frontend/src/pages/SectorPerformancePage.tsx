import { useMemo, useState, type CSSProperties } from 'react'
import { keepPreviousData, useQueries, useQuery } from '@tanstack/react-query'
import { Link, useSearchParams } from 'react-router-dom'
import { Activity, AlertTriangle, CalendarRange, Compass, Database, GitMerge, Info, Layers, LineChart, ListOrdered, Radio } from 'lucide-react'
import { getChartData, getMarketBoard, getStockResearchBoard, type MarketBoardInstrument, type MarketBoardSeasonality } from '../services/api'
import { usePublishPageContext } from '../layout/pageContext'
import {
  MONTHS, STATE_LABELS, WEEKDAYS, boardRead, boardSectors, buildTide, buildWindow, formatClock, formatCompact, formatPercent, formatPoints, formatPrice, formatSession, formatShare,
  indexed, isNumber, niceTicks, polarity, scaleEnd, sessionOf, spread,
} from './marketBoardModel'
import { Diverging, RANGES, SeasonProfile, Section, Segmented, TimeChart, colorOf, nameOf, useElementWidth, FOCUS_COLOR } from './MarketConditionsPage'
import { DISPERSION_WINDOW, MIN_STATS_MEMBERS, STATISTICS_WINDOW, comovementHistory, pickSector, sectorAddressOf, sectorChoices, sectorParticipation, type SectorParticipation } from './sectorInsideModel'
import InstrumentQuote from './InstrumentQuote'
import './OptionsFlowPage.css'
import './OptionsOverviewPage.css'
import './MarketConditionsPage.css'

/** Dec 5 (user): 1D and 1W draw the focus chart from intraday bars (5-minute today; 30-minute over the last five
    sessions); 1M to 1Y stay on daily closes. The Range only drives that chart on this page. */
const PAGE_RANGES = [{ value: '1d', label: '1D' }, { value: '1w', label: '1W' }, ...RANGES] as const
const WINDOW_SESSIONS = 5

/** Dec 5 (user): Market Conditions kept the market-wide reads (regime, expected moves, equity and options tide); the
    sector and stock reads moved here - each sector and tracked stock against SPY or QQQ over 1M to 1Y, sector rotation,
    the sector board, seasonality, breadth history and participation by sector. Same board, same `focus` / `bench` / `range`
    addresses, so a link from Market Conditions or the Market Board lands on the same view. */

const ordinal = (rank: number) => `${rank}${rank % 100 >= 11 && rank % 100 <= 13 ? 'th' : ['th', 'st', 'nd', 'rd'][rank % 10] ?? 'th'} of the sectors`
const latestOf = (values: Array<number | null>) => [...values].reverse().find(isNumber) ?? null
/** Where the latest value sits among the stored ones: "higher than N% of the last M sessions". */
function rankOf(values: Array<number | null>) {
  const known = values.filter(isNumber)
  const now = latestOf(values)
  if (now == null || known.length < 2) return '—'
  const below = known.filter(value => value < now).length
  if (below === 0) return `the lowest of ${known.length} sessions`
  if (below === known.length - 1 && !known.slice(0, -1).some(value => value === now)) return `the highest of ${known.length} sessions`
  return `higher than ${formatShare(below / known.length)} of ${known.length} sessions`
}

export function Range52({ item }: { item: MarketBoardInstrument }) {
  const position = item.range252?.position
  if (!isNumber(position)) return <span className="mb-faint">—</span>
  return (
    <span className="mb-range" title={`52-week range ${formatPrice(item.range252?.low)} to ${formatPrice(item.range252?.high)}`}>
      <span className="mb-range__track"><i style={{ left: `${position * 100}%` }} /></span>
      <small>{formatShare(position)}</small>
    </span>
  )
}

export function RotationMap({ items, benchmark, focusKey, onFocus }: {
  items: MarketBoardInstrument[]; benchmark: string; focusKey: string; onFocus: (key: string) => void
}) {
  const [ref, width] = useElementWidth<HTMLDivElement>()
  const [hover, setHover] = useState<string | null>(null)
  const points = items.flatMap(item => {
    const rotation = item.rotation?.[benchmark]
    const last = rotation?.trail[rotation.trail.length - 1]
    return rotation && last ? [{ item, rotation, x: last.strength, y: last.change }] : []
  })
  const focus = points.find(point => point.item.key === focusKey)
  // The scale follows the latest points; an older trail step outside it is clipped at the plot edge.
  const all = points.map(point => [point.x, point.y])
  const endX = Math.max(0.005, ...all.map(pair => Math.abs(pair[0]))) * 1.18
  const endY = Math.max(0.005, ...all.map(pair => Math.abs(pair[1]))) * 1.18
  const height = Math.max(260, Math.min(400, Math.round(width * 0.66)))
  const box = { left: 50, right: 16, top: 12, bottom: 34 }
  const plotWidth = Math.max(10, width - box.left - box.right)
  const plotHeight = height - box.top - box.bottom
  const x = (value: number) => box.left + (value + endX) / (2 * endX) * plotWidth
  const y = (value: number) => box.top + (endY - value) / (2 * endY) * plotHeight
  const shown = points.find(point => point.item.key === hover)
  const corner = (text: string, right: boolean, top: boolean) => (
    <text className="mb-quadrant" x={right ? box.left + plotWidth - 6 : box.left + 6} y={top ? box.top + 13 : box.top + plotHeight - 6} textAnchor={right ? 'end' : 'start'}>{text}</text>
  )
  if (!points.length) return <div ref={ref}><p className="ov-empty">Rotation needs 45 stored daily sessions for these rows and for {benchmark}; none have them yet.</p></div>
  return (
    <div className="ov-chart mb-chart" ref={ref}>
      {width > 0 && <svg width={width} height={height} role="img"
        aria-label={`Rotation map against ${benchmark}: strength over 20 sessions across, its change over 5 sessions up`}>
        <rect className="mb-quadrant-fill mb-quadrant-fill--lead" x={x(0)} y={box.top} width={box.left + plotWidth - x(0)} height={y(0) - box.top} />
        <rect className="mb-quadrant-fill mb-quadrant-fill--lag" x={box.left} y={y(0)} width={x(0) - box.left} height={box.top + plotHeight - y(0)} />
        {niceTicks(-endX, endX, 4).map(value => (
          <g key={`x${value}`} className={value === 0 ? 'ov-axis ov-axis--zero' : 'ov-axis'}>
            <line x1={x(value)} x2={x(value)} y1={box.top} y2={box.top + plotHeight} />
            <text x={x(value)} y={box.top + plotHeight + 13} textAnchor="middle">{formatPoints(value, 1)}</text>
          </g>
        ))}
        {niceTicks(-endY, endY, 4).map(value => (
          <g key={`y${value}`} className={value === 0 ? 'ov-axis ov-axis--zero' : 'ov-axis'}>
            <line x1={box.left} x2={box.left + plotWidth} y1={y(value)} y2={y(value)} />
            <text x={box.left - 6} y={y(value) + 3} textAnchor="end">{formatPoints(value, 1).replace(' pp', '')}</text>
          </g>
        ))}
        {corner(STATE_LABELS.LEADING_STRENGTHENING, true, true)}
        {corner(STATE_LABELS.LAGGING_IMPROVING, false, true)}
        {corner(STATE_LABELS.LEADING_WEAKENING, true, false)}
        {corner(STATE_LABELS.LAGGING_DETERIORATING, false, false)}
        <text className="ov-axis-label" x={box.left + plotWidth / 2} y={height - 4} textAnchor="middle">20-session return minus {benchmark} (pp) →</text>
        <clipPath id="mb-rotation-plot"><rect x={box.left} y={box.top} width={plotWidth} height={plotHeight} /></clipPath>
        {focus && focus.rotation.trail.length > 1 && <g clipPath="url(#mb-rotation-plot)">
          <polyline className="mb-trail" points={focus.rotation.trail.map(step => `${x(step.strength).toFixed(1)},${y(step.change).toFixed(1)}`).join(' ')} />
          {focus.rotation.trail.slice(0, -1).map(step => <circle key={step.session} className="mb-trail-dot" cx={x(step.strength)} cy={y(step.change)} r={2.5} />)}
        </g>}
        {points.map(point => {
          const isFocus = point.item.key === focusKey
          const flip = x(point.x) > box.left + plotWidth - 70
          return (
            <g key={point.item.key} className={`mb-point${isFocus ? ' is-focus' : ''}${hover === point.item.key ? ' is-hover' : ''}`} role="button" tabIndex={0}
              aria-label={`${nameOf(point.item)}: ${STATE_LABELS[point.rotation.state]}, strength ${formatPoints(point.x)}, change ${formatPoints(point.y)}. Select to focus.`}
              onPointerEnter={() => setHover(point.item.key)} onPointerLeave={() => setHover(null)} onFocus={() => setHover(point.item.key)} onBlur={() => setHover(null)}
              onClick={() => onFocus(point.item.key)} onKeyDown={event => { if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); onFocus(point.item.key) } }}>
              <circle className="mb-point__hit" cx={x(point.x)} cy={y(point.y)} r={12} />
              <circle className="mb-point__dot" cx={x(point.x)} cy={y(point.y)} r={isFocus ? 6 : 4.5} />
              <text x={x(point.x) + (flip ? -9 : 9)} y={y(point.y) + 3} textAnchor={flip ? 'end' : 'start'}>{point.item.ticker ?? point.item.label.replace(/^IT - /, '')}</text>
            </g>
          )
        })}
      </svg>}
      {shown && (
        <div className="ov-tooltip mb-tooltip" style={{ left: Math.max(0, Math.min(width - 224, x(shown.x) + 14)), top: Math.max(0, y(shown.y) - 70) }}>
          <strong>{nameOf(shown.item)}<small>{shown.item.ticker ? shown.item.label : `${shown.item.members?.length ?? 0} stocks`}</small></strong>
          <span>{STATE_LABELS[shown.rotation.state]}</span>
          <span>20 sessions vs {benchmark}<b>{formatPoints(shown.x)}</b></span>
          <span>Change over 5 sessions<b>{formatPoints(shown.y)}</b></span>
        </div>
      )}
    </div>
  )
}

function SeasonHeatmap({ rows, seasonality, metric, focusTicker, onFocus }: {
  rows: MarketBoardInstrument[]; seasonality: Record<string, MarketBoardSeasonality>; metric: 'average' | 'positive_fraction'
  focusTicker: string | null; onFocus: (key: string) => void
}) {
  const listed = rows.filter(item => item.ticker && seasonality[item.ticker]?.observations)
  const cells = listed.flatMap(item => seasonality[item.ticker as string].months.map(month => month[metric])).filter(isNumber)
  const end = metric === 'average' ? scaleEnd(cells) : 0.5
  const current = listed.length ? seasonality[listed[0].ticker as string].current.month : 0
  if (!listed.length) return <p className="ov-empty">No stored monthly history for these rows.</p>
  return (
    <div className="ov-heatmap mb-heatmap">
      <table>
        <thead><tr><th className="ov-heatmap__corner">Ticker</th>
          {MONTHS.map((name, index) => <th key={name} className={index + 1 === current ? 'is-current' : ''}>{name}{index + 1 === current && <small>now</small>}</th>)}
        </tr></thead>
        <tbody>{listed.map(item => {
          const season = seasonality[item.ticker as string]
          return (
            <tr key={item.key} className={item.ticker === focusTicker ? 'is-spot' : ''}>
              <th scope="row"><button type="button" className="mb-rowlink" onClick={() => onFocus(item.key)} title={`${item.label} · focus the page on ${item.ticker}`}>{item.ticker}</button></th>
              {season.months.map(month => {
                const value = month[metric]
                if (!isNumber(value)) return <td key={month.month} className="ov-cell ov-cell--empty">—</td>
                const signed = metric === 'average' ? value : value - 0.5
                const strength = end > 0 ? Math.min(1, Math.abs(signed) / end) : 0
                const style: CSSProperties = { background: `color-mix(in srgb, var(${signed >= 0 ? '--tm-pos' : '--tm-neg'}) ${Math.round(8 + 52 * strength)}%, var(--tm-surface))` }
                return (
                  <td key={month.month} className={`ov-cell${month.month === current ? ' is-current' : ''}`} style={style}
                    title={`${item.ticker} ${MONTHS[month.month - 1]}: average ${formatPercent(month.average)}, median ${formatPercent(month.median)}, up ${Math.round((month.positive_fraction ?? 0) * month.observations)} of ${month.observations} years, best ${formatPercent(month.best)}, worst ${formatPercent(month.worst)}`}>
                    {metric === 'average' ? formatPercent(value, 1) : formatShare(value)}
                  </td>
                )
              })}
            </tr>
          )
        })}</tbody>
      </table>
    </div>
  )
}

type ParticipationSort = 'name' | 'stocks' | 'up' | 'above50' | 'above200' | 'highs' | 'edge' | 'cohesion'
type SectorSort = 'name' | 'return1' | 'r5' | 'r20' | 'r60' | 'range' | 'rotation'
/** Rotation states from strongest to weakest, so a descending sort puts leaders that are pulling ahead first. */
const ROTATION_RANK: Record<string, number> = { LEADING_STRENGTHENING: 4, LEADING_WEAKENING: 3, LAGGING_IMPROVING: 2, LAGGING_DETERIORATING: 1 }

export default function SectorPerformancePage() {
  const [params, setParams] = useSearchParams()
  const setParam = (name: string, value: string) => setParams(current => {
    const next = new URLSearchParams(current)
    next.set(name, value)
    return next
  }, { replace: true })
  const [heatMetric, setHeatMetric] = useState<'average' | 'positive_fraction'>('average')
  const [heatRows, setHeatRows] = useState<'market' | 'stocks'>('market')
  // Dec 5 (user): the stocks table moved out (each sector's stocks are on Sector Intelligence, every stock against SPY on
  // All Tickers' Strength view); this page compares sectors, including how broad each sector's move is.
  const [participationSort, setParticipationSort] = useState<ParticipationSort>('above50')
  const [participationDescending, setParticipationDescending] = useState(true)
  // Dec 5 (user): the sector board sorts by any column; it opens on 20 sessions vs the benchmark, as before.
  const [sectorSort, setSectorSort] = useState<SectorSort>('r20')
  const [sectorDescending, setSectorDescending] = useState(true)

  const query = useQuery({ queryKey: ['market-board'], queryFn: getMarketBoard, staleTime: 60_000, placeholderData: keepPreviousData })
  // Nov 26 (user): trend mix, volatility and strategy setups for the tiles, from the Stocks Research board (built once per
  // session and kept in the API's memory; the same query All Tickers and Stocks Research use). A failed read leaves the
  // three tiles saying so; nothing else on the page depends on it. Dec 5: moved here from Market Conditions.
  const researchQuery = useQuery({ queryKey: ['stock-research-board'], queryFn: getStockResearchBoard, staleTime: 300_000, retry: false, placeholderData: keepPreviousData })
  const research = researchQuery.data
  const researchStocks = useMemo(() => (research?.rows ?? []).filter(row => row.kind === 'STOCK'), [research])
  const board = query.data
  const instruments = board?.instruments ?? []
  const byKey = new Map(instruments.map(item => [item.key, item]))
  const benchmarks = board?.benchmarks ?? []
  // Dec 5 (user): one yardstick. Measuring against QQQ instead subtracts the same return from every sector, so the ranking
  // did not change; QQQ stays a line on the focus chart. An old address's `bench` is ignored.
  const benchmark = benchmarks.includes('SPY') ? 'SPY' : benchmarks[0] ?? 'SPY'
  const range: string = PAGE_RANGES.find(item => item.value === params.get('range'))?.value ?? '63'
  const intraday = range === '1d' || range === '1w'
  const { etfSectors, sectorView, sectors, broad, choices } = boardSectors(board)
  const requested = byKey.get(params.get('focus') ?? '')
  // Dec 6 (user): with no focus asked for, the same sector Sector Intelligence opens on (the strongest against SPY over
  // 20 sessions among sectors with tracked stocks), so the two pages agree.
  const opening = pickSector(sectorChoices(board), null, benchmark)
  const openingKey = opening ? (opening.etf ?? opening.groups[0])?.key : undefined
  const focus = (requested && !benchmarks.includes(requested.key) ? requested : undefined)
    ?? sectors.find(item => item.key === openingKey && item.series) ?? sectors.find(item => item.series) ?? choices[0] ?? instruments[0]
  const setFocus = (key: string) => { if (!benchmarks.includes(key)) setParam('focus', key) }
  const shortName = (item: MarketBoardInstrument) => item.ticker ?? item.label.replace(/^IT - /, '')
  // The intraday chart needs a listed ticker: the focus itself, or a sector's proxy ETF.
  const chartTicker = focus?.ticker ?? (focus?.proxy && byKey.get(focus.proxy)?.ticker ? focus.proxy : null)
  const intradayTickers = chartTicker ? [...new Set([chartTicker, ...benchmarks])] : []
  const intradayBars = useQueries({
    queries: intradayTickers.map(ticker => range === '1d'
      // The same query as Market Conditions' market tide, so the two pages share the cached bars.
      ? { queryKey: ['market-board-intraday', ticker], queryFn: () => getChartData(ticker, '1d', '5m'),
          enabled: Boolean(board) && intraday, staleTime: 300_000, retry: 1 }
      : { queryKey: ['sector-window', ticker], queryFn: () => getChartData(ticker, '1mo', '30m'),
          enabled: Boolean(board) && intraday, staleTime: 300_000, retry: 1 }),
  })
  // Dec 5 (user): how the sector ETFs move together - the between-sector counterpart of Sector Intelligence's panel.
  const sectorComovement = useMemo(() => {
    const read = comovementHistory(etfSectors.map(item => item.series))
    // Start the chart where the first value is, not at the start of the stored year.
    const first = Math.max(0, Math.min(...[read.correlation, read.spread].map(values => { const at = values.findIndex(isNumber); return at < 0 ? values.length : at })))
    return { correlation: read.correlation.slice(first), spread: read.spread.slice(first) }
  }, [etfSectors])
  const seasonTicker = focus?.ticker && board?.seasonality[focus.ticker] ? focus.ticker
    : focus?.proxy && board?.seasonality[focus.proxy] ? focus.proxy : benchmarks.find(name => board?.seasonality[name]) ?? null

  usePublishPageContext({
    eyebrow: 'Market · relative strength',
    title: 'Sector Performance',
    detail: 'Each sector against SPY, with QQQ alongside: the trend from 1D to 1Y, sector rotation, how broad each sector’s move is, breadth, and seasonality by month and weekday.',
    status: [{ label: 'Session', value: board?.session ?? 'Unavailable' }],
  })

  if (query.isLoading) return <div className="options-flow-page"><div className="flow-state"><Database size={20} /><div><strong>Loading sector performance</strong><span>Reading the stored daily and monthly bars of the tracked tickers.</span></div></div></div>
  if (!board) return <div className="options-flow-page"><div className="flow-state flow-state--warning" role="alert"><AlertTriangle size={20} /><div><strong>Sector Performance unavailable</strong>
    <span>{query.error instanceof Error ? query.error.message : 'The stored market board could not be read.'}</span>
    <button type="button" className="ov-link" onClick={() => void query.refetch()}>Try again</button></div></div></div>
  if (!focus) return <div className="options-flow-page"><div className="flow-state" role="status"><Database size={20} /><div><strong>Awaiting the first market snapshot</strong><span>No tracked ticker has been published yet.</span></div></div></div>

  const sessions = intraday ? 63 : Number(range)
  const rangeLabel = PAGE_RANGES.find(item => item.value === range)?.label ?? ''
  const labels = board.calendar.slice(-(sessions + 1))
  const other = benchmarks.filter(name => name !== focus.key)
  const lines = [focus, ...other.map(name => byKey.get(name)).filter((item): item is MarketBoardInstrument => Boolean(item))]
    .map(item => ({ key: item.key, name: nameOf(item).replace(/^IT - /, ''), color: colorOf(item.key), values: indexed(item.series, sessions) }))
  const against = focus.key === benchmark ? benchmarks.find(name => name !== benchmark) ?? benchmark : benchmark
  const spreadValues = spread(lines[0].values, indexed(byKey.get(against)?.series, sessions))
  const barsByTicker = Object.fromEntries(intradayTickers.map((ticker, at) => [ticker, intradayBars[at]?.data]))
  const intradaySeries = !intraday || !chartTicker ? null : range === '1d'
    ? { ...buildTide(barsByTicker, Object.fromEntries(intradayTickers.map(ticker => [ticker, byKey.get(ticker)])), chartTicker), sessions: [] as string[] }
    : buildWindow(barsByTicker, chartTicker, WINDOW_SESSIONS)
  const windowSessions = intradaySeries ? (range === '1d' ? (intradaySeries.session ? [intradaySeries.session] : []) : intradaySeries.sessions) : []
  const intradayLoading = intradayBars.some(result => result.isLoading)
  const shownAs = chartTicker && chartTicker !== focus.ticker ? ` (by ${chartTicker})` : ''
  const intradayLines = intradaySeries && chartTicker ? intradayTickers.map(ticker => ({
    key: ticker, name: ticker === chartTicker ? `${nameOf(focus).replace(/^IT - /, '')}${shownAs}` : ticker,
    color: colorOf(ticker === chartTicker ? focus.key : ticker), values: intradaySeries.changes[ticker] ?? [] })) : []
  const firstOfSession = new Set(intradaySeries ? intradaySeries.times.filter((time, at) => at === 0 || sessionOf(intradaySeries.times[at - 1]) !== sessionOf(time)) : [])
  const read = boardRead(board, benchmark, sectors)
  const breadth = board.breadth
  const share = (count: { above: number; evaluated: number }) => (count.evaluated ? count.above / count.evaluated : null)
  const participation = sectorParticipation(sectorChoices(board), range)
  const participationValue = (row: SectorParticipation): number | string | null => {
    switch (participationSort) {
      case 'name': return row.choice.etf?.ticker ?? row.choice.name
      case 'stocks': return row.stocks
      case 'up': return row.breadth.moved ? row.breadth.advancing / row.breadth.moved : null
      case 'above50': return share(row.breadth.sma50)
      case 'above200': return share(row.breadth.sma200)
      case 'highs': return row.stocks ? (row.breadth.nearHigh.length - row.breadth.nearLow.length) / row.stocks : null
      case 'edge': return row.averageEdge
      case 'cohesion': return row.cohesion
    }
  }
  const sortedParticipation = [...participation].sort((left, right) => {
    const first = participationValue(left)
    const second = participationValue(right)
    if (first == null || second == null) return first == null && second == null ? left.choice.key.localeCompare(right.choice.key) : first == null ? 1 : -1
    const order = typeof first === 'string' ? first.localeCompare(second as string) : first - (second as number)
    return (participationDescending ? -order : order) || left.choice.key.localeCompare(right.choice.key)
  })
  const participationHeader = (key: ParticipationSort, label: string, title?: string) => (
    <th scope="col" aria-sort={participationSort === key ? (participationDescending ? 'descending' : 'ascending') : undefined} title={title}>
      <button type="button" className={`flow-sort${participationSort === key ? ' is-active' : ''}`}
        onClick={() => { if (participationSort === key) setParticipationDescending(!participationDescending); else { setParticipationSort(key); setParticipationDescending(key !== 'name') } }}>
        {label}{participationSort === key ? (participationDescending ? ' ↓' : ' ↑') : ''}</button>
    </th>
  )
  const edgeEnd = scaleEnd(participation.map(row => row.averageEdge).filter(isNumber), 1)
  const sectorValue = (item: MarketBoardInstrument): number | string | null => sectorSort === 'name' ? shortName(item)
    : sectorSort === 'return1' ? item.return1 ?? null
      : sectorSort === 'r5' || sectorSort === 'r20' || sectorSort === 'r60' ? item.relative?.[benchmark]?.[sectorSort.slice(1)] ?? null
        : sectorSort === 'range' ? (sectorView === 'etfs' ? item.range252?.position ?? null : item.members?.length ? (item.advancing ?? 0) / item.members.length : null)
          : ROTATION_RANK[item.rotation?.[benchmark]?.state ?? ''] ?? null
  const sortedSectors = [...choices].sort((left, right) => {
    const first = sectorValue(left)
    const second = sectorValue(right)
    // A row without the value goes last in either direction.
    if (first == null || second == null) return first == null && second == null ? left.key.localeCompare(right.key) : first == null ? 1 : -1
    const order = typeof first === 'string' ? first.localeCompare(second as string) : first - (second as number)
    return (sectorDescending ? -order : order) || (right.relative?.[benchmark]?.['20'] ?? -Infinity) - (left.relative?.[benchmark]?.['20'] ?? -Infinity) || left.key.localeCompare(right.key)
  })
  const sectorLabels: Record<SectorSort, string> = { name: 'name', return1: 'today’s move', r5: `5 sessions vs ${benchmark}`, r20: `20 sessions vs ${benchmark}`,
    r60: `60 sessions vs ${benchmark}`, range: sectorView === 'etfs' ? 'position in the 52-week range' : 'share of stocks up', rotation: 'rotation state' }
  const sectorHeader = (key: SectorSort, label: string, title?: string) => (
    <th scope="col" aria-sort={sectorSort === key ? (sectorDescending ? 'descending' : 'ascending') : undefined} title={title}>
      <button type="button" className={`flow-sort${sectorSort === key ? ' is-active' : ''}`} onClick={() => { if (sectorSort === key) setSectorDescending(!sectorDescending); else { setSectorSort(key); setSectorDescending(key !== 'name') } }}>
        {label}{sectorSort === key ? (sectorDescending ? ' ↓' : ' ↑') : ''}</button>
    </th>
  )
  const dayEnd = scaleEnd(choices.map(item => item.return1).filter(isNumber), 1)
  const relativeEnd = (horizon: string) => scaleEnd(choices.map(item => item.relative?.[benchmark]?.[horizon]).filter(isNumber), 1)
  const heatSource = heatRows === 'market' ? instruments.filter(item => item.kind === 'BENCHMARK' || item.kind === 'SECTOR_ETF') : instruments.filter(item => item.kind === 'STOCK')
  const season = seasonTicker ? board.seasonality[seasonTicker] : undefined
  const weekdays = seasonTicker ? board.weekdays[seasonTicker] : undefined
  const weekdayEnd = scaleEnd((weekdays ?? []).map(row => row.average).filter(isNumber), 1)
  const focusName = nameOf(focus).replace(/^IT - /, '')
  const sectorEtfs = etfSectors.filter(item => item.key !== benchmark)
  const ranked20 = sectorEtfs.filter(item => isNumber(item.relative?.[benchmark]?.['20']))
    .sort((left, right) => (right.relative?.[benchmark]?.['20'] as number) - (left.relative?.[benchmark]?.['20'] as number))
  const sectorsAhead = { ahead: ranked20.filter(item => (item.relative?.[benchmark]?.['20'] as number) > 0).length, known: ranked20.length }
  const sectorsAbove = { above: sectorEtfs.filter(item => item.above_sma?.['50'] === true).length, known: sectorEtfs.filter(item => item.above_sma?.['50'] != null).length }
  const focusAt = ranked20.findIndex(item => item.key === focus.key)
  const focusRank = focusAt >= 0 ? focusAt + 1 : null
  const conditionsLink = `/market-conditions?${new URLSearchParams({ range })}`
  // Dec 5 (user): one way in to Sector Intelligence, for the focused sector (a stock: its sector), same bench and range;
  // choosing a sector on the board, the rotation map or the focus row moves it.
  const insideSector = sectorAddressOf(focus, instruments)
  const insideName = insideSector ? byKey.get(insideSector)?.ticker ?? insideSector.replace(/^SECTOR:(IT - )?/, '') : null

  return (
    <div className="options-flow-page ov-page mb-page">
      <section className={`ov-brief${board.stale ? ' is-stale' : ''}`} aria-label="Sector summary">
        <Radio size={15} aria-hidden="true" />
        <div className="ov-brief__text">
          <p>
            {board.stale && <span className="ov-brief__stale">Not current (expected {formatSession(board.expected_session)}). </span>}
            {read.strongest && <>Strongest against {benchmark} over 20 sessions: <strong>{nameOf(read.strongest)}</strong> ({formatPoints(read.strongest.relative?.[benchmark]?.['20'], 1)}){read.weakest && <>; weakest: <strong>{nameOf(read.weakest)}</strong> ({formatPoints(read.weakest.relative?.[benchmark]?.['20'], 1)})</>}. </>}
            {breadth && breadth.stocks > 0 && <>{breadth.advancing} of {breadth.stocks} tracked stocks are up today. </>}
            <span>Observation, not a trade signal.</span>
          </p>
          <small className="ov-brief__facts">
            {instruments.filter(item => item.ticker).length} tracked tickers · {board.daily_sessions} stored daily sessions{board.bar_date ? ` through ${formatSession(board.bar_date)}, plus today's live price` : ''} · seasonality from stored monthly bars{season?.first_month ? ` since ${season.first_month}` : ''}
            {board.unclassified.length > 0 && ` · not in a sector (other ETFs, or stocks with no sector mapping): ${board.unclassified.join(', ')}`}
          </small>
        </div>
      </section>

      <section className="ov-command" aria-label="Sector Performance controls">
        <div className="ov-control mb-focus">
          <span>Sector focus</span>
          <div className="flow-segmented ov-segmented" role="group" aria-label="Sector focus">
            {sectors.map(item => (
              <button key={item.key} type="button" className={item.key === focus.key ? 'active' : ''} aria-pressed={item.key === focus.key}
                title={item.ticker ? item.label : `${item.label}: average of ${item.members?.length ?? 0} tracked stocks`} onClick={() => setFocus(item.key)}>{shortName(item)}</button>
            ))}
            {!sectors.some(item => item.key === focus.key) && (
              <button type="button" className="active mb-focus__stock" aria-pressed="true" title={`${focus.label} · select to return to the sectors`}
                onClick={() => setFocus((sectors.find(item => item.key === focus.sector_key || item.key === focus.proxy) ?? sectors[0] ?? focus).key)}>{shortName(focus)} ×</button>
            )}
          </div>
        </div>
        {/* Dec 6 (user): the focus's price and change (its sector ETF or the stock), as Stocks Research shows its stock. */}
        {(() => {
          // A sector without its own ticker shows its proxy ETF's price, named by the ETF.
          const quoted = focus.ticker ? focus : focus.proxy ? byKey.get(focus.proxy) : undefined
          return quoted?.ticker ? <InstrumentQuote item={quoted} name={quoted.kind === 'STOCK' ? quoted.ticker : quoted.label.replace(/^IT - /, '')} session={board.session} /> : null
        })()}
        <Segmented label="Range" value={range} onChange={value => setParam('range', value)}
          options={PAGE_RANGES.map(item => {
            const short = item.value !== '1d' && item.value !== '1w' && board.calendar.length <= Number(item.value)
            return { ...item, disabled: short, title: short ? 'Not enough stored daily sessions' : item.value === '1d' ? 'Today, 5-minute bars' : item.value === '1w' ? 'Last five sessions, 30-minute bars' : undefined }
          })} />
        {insideSector && <Link className="ov-link mb-sector-link" to={`/sector-intelligence?${new URLSearchParams({ sector: insideSector, range })}`}
          title="Sector Intelligence: the stocks inside this sector">Inside {insideName} → Sector Intelligence</Link>}
      </section>

      {query.isError && <div className="flow-state flow-state--warning" role="status"><AlertTriangle size={20} /><div><strong>Latest read failed</strong><span>Showing the last board that loaded ({formatSession(board.session)}).</span></div></div>}

      <section className="flow-summary ov-summary mb-summary--five" aria-label="Sector summary tiles">
        {/* Each stock tile links to Market Universe with that filter on. */}
        <div><span>Trend mix · tracked stocks</span>
          <strong>{research ? <><Link className="mb-up mb-tile-link" to="/overview?chips=uptrend">▲ {researchStocks.filter(row => (row.trend ?? 0) > 0).length}</Link>{' '}
            <Link className="mb-down mb-tile-link" to="/overview?chips=downtrend">▼ {researchStocks.filter(row => (row.trend ?? 0) < 0).length}</Link></> : '—'}</strong>
          <small>{research ? `uptrend · downtrend · ${researchStocks.filter(row => row.trend === 0).length} with no trend` : 'Trend read unavailable'}</small></div>
        <div><span>Volatility · tracked stocks</span>
          <strong>{research ? <Link className="mb-tile-link" to="/overview?chips=compressed">{researchStocks.filter(row => row.volatility_state === 'Compressed').length} compressed</Link> : '—'}</strong>
          <small>{research ? <Link className="mb-tile-link" to="/overview?chips=expanded">{researchStocks.filter(row => row.volatility_state === 'Expanded').length} expanded</Link> : 'Volatility read unavailable'}</small></div>
        <div><span>Strategy setups</span>
          <strong>{research ? <Link className="mb-tile-link" to="/overview?chips=setup">{researchStocks.filter(row => row.active_long + row.active_short > 0).length} stocks</Link> : '—'}</strong>
          <small>{research ? <><Link className="mb-tile-link" to="/overview?chips=longsetup">{researchStocks.filter(row => row.active_long > 0).length} long</Link> · <Link className="mb-tile-link" to="/overview?chips=shortsetup">{researchStocks.filter(row => row.active_short > 0).length} short</Link> · <Link className="mb-tile-link" to="/overview?chips=newsetup">{researchStocks.filter(row => row.new_today.length > 0).length} new</Link>{research.facts.available ? '' : ' (no history recorded yet)'}</> : 'Strategy read unavailable'}</small></div>
        <div><span>{focusName} vs {against}</span><strong className={polarity(focus.relative?.[against]?.['20'])}>{formatPoints(focus.relative?.[against]?.['20'], 1)}</strong>
          <small>20 sessions · {STATE_LABELS[focus.rotation?.[against]?.state ?? ''] ?? 'rotation unavailable'}</small></div>
        {/* Dec 5 (user): how broad the market's sector move is - sector ETFs ahead of SPY, and above their own 50-day. */}
        <div title={`Tracked sector ETFs whose 20-session return beat ${benchmark}'s, and those closing above their own 50-day average`}><span>Sectors beating {benchmark} · 20 sessions</span>
          <strong>{sectorsAhead.known ? `${sectorsAhead.ahead} of ${sectorsAhead.known}` : '—'}</strong>
          <small>{sectorsAbove.known ? `${sectorsAbove.above} of ${sectorsAbove.known} above their 50-day` : '50-day unavailable'}{isNumber(focusRank) ? ` · ${focusName} ${ordinal(focusRank)}` : ''}</small></div>
      </section>

      <div className="mb-grid">
        <Section icon={<LineChart size={17} />} title={`${focusName} against ${other.join(' and ') || benchmark}`}
          detail={!intraday ? `Change since ${labels.length ? formatSession(labels[0]) : '—'} · ${rangeLabel} · daily closes, split-adjusted, dividends excluded`
            : range === '1d' ? `Today${windowSessions[0] ? ` (${formatSession(windowSessions[0])})` : ''} · 5-minute bars · change from ${intradaySeries?.baseline === 'OPEN' ? 'the open' : 'the prior close'}${shownAs}`
              : `Last ${windowSessions.length || WINDOW_SESSIONS} sessions${windowSessions.length ? ` (${formatSession(windowSessions[0])} to ${formatSession(windowSessions[windowSessions.length - 1])})` : ''} · 30-minute bars · change from ${intradaySeries?.baseline === 'OPEN' ? 'the first open' : `the close before ${windowSessions.length ? formatSession(windowSessions[0]) : 'the window'}`}${shownAs}`}>
          {intraday ? (intradaySeries && intradaySeries.times.length
            ? <TimeChart labels={intradaySeries.times.map(String)}
                tick={label => range === '1d' || !firstOfSession.has(Number(label)) ? formatClock(Number(label)) : formatSession(sessionOf(Number(label)))}
                describe={label => `${formatSession(sessionOf(Number(label)), true)} · ${formatClock(Number(label))} ET`}
                ariaLabel={`${focusName}, ${other.join(' and ')} change over ${rangeLabel}, ${focusName} minus ${against}, and ${chartTicker} volume tide`}
                panels={[
                  { key: 'change', title: range === '1d' ? 'Change today' : `Change over ${windowSessions.length} sessions`, height: 170, format: value => formatPercent(value, 2), zero: true, lines: intradayLines },
                  { key: 'spread', title: `${focusName} minus ${against} (pp)`, height: 84, format: value => formatPoints(value, 2).replace(' pp', ''),
                    bars: { name: `${focusName} − ${against}`, values: spread(intradaySeries.changes[chartTicker as string] ?? [], intradaySeries.changes[against] ?? []) } },
                  { key: 'volume', title: `${chartTicker} volume tide (shares, up bars minus down bars, cumulative)`, height: 72, format: formatCompact,
                    bars: { name: 'Volume tide', values: intradaySeries.volume } },
                ]} />
            : <p className="ov-empty">{!chartTicker ? `${focusName} has no listed ticker or sector ETF to chart intraday.`
              : intradayLoading ? 'Reading the intraday bars…' : `No ${range === '1d' ? '5-minute' : '30-minute'} bars are stored for ${chartTicker} yet.`}</p>)
          : <TimeChart labels={labels} tick={label => formatSession(label)} describe={label => formatSession(label, true)}
            ariaLabel={`${focusName}, ${other.join(' and ')} change over ${rangeLabel}, and ${focusName} minus ${against}`}
            panels={[
              { key: 'indexed', title: `Change over ${rangeLabel}`, height: 170, format: value => formatPercent(value, 1), zero: true, lines },
              { key: 'spread', title: `${focusName} minus ${against} (pp)`, height: 84, format: value => formatPoints(value, 1).replace(' pp', ''),
                bars: { name: `${focusName} − ${against}`, values: spreadValues } },
            ]} />}
          {intraday && <div className="ov-chart-foot"><span>The volume tide adds a bar’s volume when it closes above its open and subtracts it when it closes below: a price-based proxy, not signed trades.</span></div>}
          <div className="mb-stats">
            {(board.definitions.relative_horizons).map(horizon => (
              <div key={horizon}><span>{horizon === 1 ? 'Today' : `${horizon} sessions`} vs {against}</span><b className={polarity(focus.relative?.[against]?.[String(horizon)])}>{formatPoints(focus.relative?.[against]?.[String(horizon)])}</b></div>
            ))}
            <div title={`Slope of ${focusName}'s daily returns against ${against}'s over ${board.definitions.statistics_window} sessions`}><span>Beta to {against}</span><b>{focus.statistics?.[against]?.beta?.toFixed(2) ?? '—'}</b></div>
            <div><span>Correlation</span><b>{focus.statistics?.[against]?.correlation?.toFixed(2) ?? '—'}</b></div>
            <div title={`Annualised from ${board.definitions.volatility_window} daily returns`}><span>Volatility</span><b>{formatShare(focus.volatility20, 1)}</b></div>
          </div>
        </Section>

        <Section icon={<Compass size={17} />} title={`Rotation map · ${sectorView === 'etfs' ? 'sector ETFs' : 'sectors of tracked stocks'} vs ${benchmark}`}
          detail={`Across: ${board.definitions.rotation_window}-session return minus ${benchmark}. Up: its change over ${board.definitions.rotation_step} sessions. Trail: ${focusName}, last four steps.`}>
          <RotationMap items={[...choices, ...(choices.some(item => item.key === focus.key) ? [] : [focus])]} benchmark={benchmark} focusKey={focus.key} onFocus={setFocus} />
        </Section>
      </div>

      <Section icon={<Layers size={17} />} title="Sector board" detail={`${sectorView === 'etfs' ? 'Sector ETFs' : 'Equal-weight average of each sector’s tracked stocks'}${broad.length ? ` and ${broad.map(item => item.key).join(', ')}` : ''} · ranked by ${sectorLabels[sectorSort]}${sectorDescending ? '' : ' (lowest first)'} · select a header to sort, a row to focus`}>
          <div className="flow-table-wrap">
            <table className="flow-table mb-table">
              <thead><tr>{sectorHeader('name', 'Sector')}{sectorHeader('return1', 'Today', 'Today’s move, not relative')}{sectorHeader('r5', `5 vs ${benchmark}`)}{sectorHeader('r20', `20 vs ${benchmark}`)}{sectorHeader('r60', `60 vs ${benchmark}`)}
                {sectorHeader('range', sectorView === 'etfs' ? '52-week range' : 'Stocks up')}{sectorHeader('rotation', 'Rotation', 'Leading · strengthening first when sorted high to low')}</tr></thead>
              <tbody>{sortedSectors.map(item => (
                <tr key={item.key} className={item.key === focus.key ? 'is-selected' : ''}>
                  <td><button type="button" className="mb-rowlink" onClick={() => setFocus(item.key)} aria-pressed={item.key === focus.key}>
                    <strong>{item.ticker ?? item.label.replace(/^IT - /, '')}</strong><small>{item.ticker ? item.label : `${item.members?.length ?? 0} stocks${item.proxy ? ` · ETF ${item.proxy}` : ''}`}</small></button></td>
                  <td><Diverging value={item.return1} end={dayEnd} /></td>
                  <td className={polarity(item.relative?.[benchmark]?.['5'])}>{formatPoints(item.relative?.[benchmark]?.['5'], 1)}</td>
                  <td><Diverging value={item.relative?.[benchmark]?.['20']} end={relativeEnd('20')} points /></td>
                  <td className={polarity(item.relative?.[benchmark]?.['60'])}>{formatPoints(item.relative?.[benchmark]?.['60'], 1)}</td>
                  <td>{sectorView === 'etfs' ? <Range52 item={item} /> : item.members ? `${item.advancing ?? 0} / ${item.members.length}` : '—'}</td>
                  <td className="mb-state">{STATE_LABELS[item.rotation?.[benchmark]?.state ?? ''] ?? '—'}</td>
                </tr>
              ))}</tbody>
            </table>
          </div>
          {!choices.length && <p className="ov-empty">No sector rows in the tracked universe.</p>}
        </Section>

      <div className="mb-grid mb-grid--season">
        <Section icon={<CalendarRange size={17} />} title="Seasonality by month" detail={`${heatMetric === 'average' ? 'Average month return' : 'Share of years the month closed up'} · completed months only · select a ticker to focus`}
          aside={<div className="ov-section__tools">
            <Segmented label="Rows" value={heatRows} onChange={setHeatRows} options={[{ value: 'market', label: 'Market & sectors' }, { value: 'stocks', label: 'Stocks' }]} />
            <Segmented label="Cells" value={heatMetric} onChange={setHeatMetric} options={[{ value: 'average', label: 'Avg return' }, { value: 'positive_fraction', label: 'Up years' }]} />
          </div>}>
          <SeasonHeatmap rows={heatSource} seasonality={board.seasonality} metric={heatMetric} focusTicker={seasonTicker} onFocus={setFocus} />
        </Section>

        <Section icon={<Activity size={17} />} title={`${seasonTicker ?? focusName} by month and weekday`}
          detail={season ? `Bars: average month return · dots: each year · above: up years of total · line: ${season.current.year} ${MONTHS[season.current.month - 1]} so far` : 'No stored monthly history'}>
          {season && seasonTicker ? <SeasonProfile ticker={seasonTicker} season={season} /> : <p className="ov-empty">No stored monthly history for {focusName}.</p>}
          {weekdays && <div className="mb-weekdays" aria-label={`${seasonTicker} average return by weekday`}>
            {weekdays.map(row => <div key={row.weekday}><span>{WEEKDAYS[row.weekday]}</span><Diverging value={row.average} end={weekdayEnd} /><small>up {formatShare(row.positive_fraction)} of {row.observations}</small></div>)}
          </div>}
          <div className="ov-chart-foot"><span>Weekdays cover the {board.daily_sessions} stored daily sessions (about a year): a short sample, shown with its counts.</span></div>
        </Section>
      </div>

      <div className="mb-grid mb-grid--lower">
        <div className="mb-stack">
        <Section icon={<Activity size={17} />} title="Breadth of the tracked stocks" detail={`${breadth?.stocks ?? 0} stocks · the tracked cohort, not the whole market`}>
          {breadth?.history.length ? <TimeChart labels={breadth.history.map(row => row.session)} tick={label => formatSession(label)} describe={label => formatSession(label, true)}
            ariaLabel="Share of tracked stocks above their 50-day average, and the advance-decline line"
            panels={[
              { key: 'above', title: `Above own ${board.definitions.breadth_average}-day average`, height: 120, format: value => formatShare(value),
                lines: [{ key: 'above', name: 'Share', color: FOCUS_COLOR, values: breadth.history.map(row => row.above_average50) }] },
              { key: 'line', title: 'Advancers minus decliners, cumulative', height: 96, format: value => value.toFixed(0),
                lines: [{ key: 'line', name: 'A−D', color: 'var(--mb-spy)', values: breadth.history.map(row => row.advance_decline_line) }] },
            ]} /> : <p className="ov-empty">Breadth history needs {board.definitions.breadth_average} stored daily sessions.</p>}
        </Section>

        <Section icon={<GitMerge size={17} />} title="How the sectors move together"
          detail={`The ${etfSectors.length} sector ETFs: average correlation of every pair over ${STATISTICS_WINDOW} sessions, and the spread of their ${DISPERSION_WINDOW}-session returns`}>
          {sectorComovement.correlation.some(isNumber) ? <>
            <div className="mb-stats mb-stats--pair">
              <div><span>Correlation now</span><b>{latestOf(sectorComovement.correlation)?.toFixed(2) ?? '—'}</b>
                <small>{rankOf(sectorComovement.correlation)}</small></div>
              <div><span>Spread now</span><b>{formatShare(latestOf(sectorComovement.spread), 1)}</b>
                <small>{rankOf(sectorComovement.spread)}</small></div>
            </div>
            <TimeChart labels={board.calendar.slice(-sectorComovement.correlation.length)} tick={label => formatSession(label)} describe={label => formatSession(label, true)}
              ariaLabel="Average pairwise correlation of the sector ETFs and the spread of their returns"
              panels={[
                { key: 'correlation', title: `Average pairwise correlation (${STATISTICS_WINDOW} sessions)`, height: 96, format: value => value.toFixed(2),
                  lines: [{ key: 'correlation', name: 'Correlation', color: FOCUS_COLOR, values: sectorComovement.correlation }] },
                { key: 'spread', title: `Spread of ${DISPERSION_WINDOW}-session returns (std dev)`, height: 84, format: value => formatShare(value, 1),
                  lines: [{ key: 'spread', name: 'Spread', color: 'var(--mb-qqq)', values: sectorComovement.spread }] },
              ]} />
          </> : <p className="ov-empty">Needs {MIN_STATS_MEMBERS} tracked sector ETFs with {STATISTICS_WINDOW} sessions of closes ({etfSectors.length} tracked).</p>}
          <div className="ov-chart-foot"><span>High correlation: sectors trade as one and the market call dominates. A wide spread: picking the sector matters. Inside one sector, the same two reads are on Sector Intelligence.</span></div>
        </Section>
        </div>

        <Section icon={<ListOrdered size={17} />} title="Participation by sector"
          detail={`How broad each sector’s move is: its tracked stocks up today, above their 50 and 200-day averages, near 52-week highs and lows, their equal-weight ${rangeLabel} move minus the sector ETF’s, and how closely they move together`}>
          <div className="flow-table-wrap">
            <table className="flow-table mb-table mb-table--participation">
              <thead><tr>{participationHeader('name', 'Sector')}{participationHeader('stocks', 'Stocks', 'Tracked stocks in the sector: read small counts with care')}
                {participationHeader('up', 'Up today')}{participationHeader('above50', 'Above 50-day')}{participationHeader('above200', 'Above 200-day')}
                {participationHeader('highs', 'Highs / lows', 'Stocks within 2% of their 52-week high / low; sorts by highs minus lows')}
                {participationHeader('edge', `Avg − ETF · ${rangeLabel}`, `The stocks’ equal-weight ${rangeLabel} return minus the sector ETF’s: above zero the typical stock is doing better (a broad move); below, a few large holdings carry the ETF`)}
                {participationHeader('cohesion', 'Move together', `Average correlation of every pair of its stocks’ daily returns over ${STATISTICS_WINDOW} sessions; needs ${MIN_STATS_MEMBERS} stocks`)}</tr></thead>
              <tbody>{sortedParticipation.map(row => {
                const key = row.choice.etf?.key ?? row.choice.groups[0]?.key ?? row.choice.key
                const selected = sectorAddressOf(focus, instruments) === row.choice.key
                return (
                  <tr key={row.choice.key} className={selected ? 'is-selected' : ''}>
                    <td><button type="button" className="mb-rowlink" onClick={() => setFocus(key)} aria-pressed={selected}>
                      <strong>{row.choice.etf?.ticker ?? row.choice.name}</strong><small>{row.choice.etf ? row.choice.name : 'no tracked ETF'}</small></button></td>
                    <td>{row.stocks}</td>
                    <td>{row.breadth.advancing} / {row.breadth.moved}</td>
                    <td>{formatShare(share(row.breadth.sma50))}<small>{row.breadth.sma50.above} of {row.breadth.sma50.evaluated}</small></td>
                    <td>{formatShare(share(row.breadth.sma200))}</td>
                    <td><span className={row.breadth.nearHigh.length ? 'mb-up' : 'mb-faint'} title={row.breadth.nearHigh.join(', ')}>{row.breadth.nearHigh.length}</span>
                      {' / '}<span className={row.breadth.nearLow.length ? 'mb-down' : 'mb-faint'} title={row.breadth.nearLow.join(', ')}>{row.breadth.nearLow.length}</span></td>
                    <td>{isNumber(row.averageEdge) ? <Diverging value={row.averageEdge} end={edgeEnd} points /> : <span className="mb-faint">—</span>}</td>
                    <td>{isNumber(row.cohesion) ? row.cohesion.toFixed(2) : <span className="mb-faint" title={`Needs ${MIN_STATS_MEMBERS} stocks`}>—</span>}</td>
                  </tr>
                )
              })}</tbody>
            </table>
          </div>
          {!participation.length && <p className="ov-empty">No tracked stock has a sector yet.</p>}
          <div className="ov-chart-foot"><span>Counts the tracked stocks only, not every holding of the ETF. Select a row to focus the page on that sector; the stocks themselves are on Sector Intelligence.</span></div>
        </Section>
      </div>

      <section className="flow-section ov-notes" role="note" aria-label="How to read this page">
        <header className="flow-section__header"><div><Info size={17} /><div><h2>How to read this page</h2><p>Definitions, coverage and limits</p></div></div></header>
        <ul>
          <li><strong>Research observation, not a trade signal.</strong> Nothing on this page places, suggests or ranks an order.</li>
          <li><strong>Coverage is the tracked universe</strong> ({instruments.filter(item => item.ticker).length} tickers), not the whole market. Breadth counts its {breadth?.stocks ?? 0} stocks only. Sector ETFs shown are the ones tracked: {etfSectors.map(item => item.key).join(', ') || 'none'}.</li>
          <li><strong>Sector focus</strong> picks the sector the charts follow. Every number is measured against {benchmark}; {other.filter(name => name !== benchmark).join(' and ') || 'QQQ'} is drawn on the focus chart alongside it (measuring against it would shift every sector by the same amount and leave the ranking as it is). {broad.map(item => item.key).join(', ') || 'A broad ETF'} is a reference row in the sector board and rotation map; select it there to chart it instead.</li>
          <li><strong>“vs {benchmark}”</strong> is a return minus {benchmark}’s return over the same sessions, in percentage points (pp). +2 pp can mean both fell and this fell less.</li>
          <li><strong>Rotation</strong> places each row by its {board.definitions.rotation_window}-session strength against {benchmark} (across) and how that strength changed over {board.definitions.rotation_step} sessions (up). It is this page’s own two-number reading, not a licensed relative-rotation measure.</li>
          <li><strong>How the sectors move together</strong> uses the tracked sector ETFs’ daily closes; “higher than N% of M sessions” places today’s value among the stored sessions where it can be computed (about the last 190 of a year of closes).</li>
          <li><strong>Sectors are the tracked sector ETFs.</strong> A sector without a tracked ETF is not shown in the sector board; Participation by sector still lists it, from its stocks’ SIC sector.</li>
          <li><strong>Seasonality</strong> uses the stored monthly bars{season?.first_month ? ` (since ${season.first_month})` : ''}: about five observations per month. Read the up-years count with the average; five years do not make a pattern reliable.</li>
          <li><strong>Prices</strong> are split-adjusted closes without dividends; today’s value is the latest published 5-minute window while the session runs.</li>
          <li><strong>1D and 1W</strong> draw the focus chart from intraday bars: 5-minute bars today, measured from the prior close; 30-minute bars over the last five sessions, measured from the close before them. A sector without a tracked ETF is drawn by its proxy ETF, named in the chart. Range drives this chart and the participation table’s “Avg − ETF”; the tiles, rotation and seasonality keep their own windows.</li>
          <li><strong>The market-wide reads</strong> (market regime, expected moves, the equity and options tide) are on <Link to={conditionsLink}>Market Conditions</Link>.</li>
        </ul>
      </section>
    </div>
  )
}
