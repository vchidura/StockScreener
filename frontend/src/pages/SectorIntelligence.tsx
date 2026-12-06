import { useMemo, useState, type PointerEvent } from 'react'
import { keepPreviousData, useQuery } from '@tanstack/react-query'
import { Link, useSearchParams } from 'react-router-dom'
import { Activity, AlertTriangle, CalendarClock, Compass, Database, GitMerge, Info, Layers, LineChart, ListOrdered, Radio, Target } from 'lucide-react'
import {
  getMarketBoard, getOptionExposureNames, getSectorEarnings, getStockResearchBoard,
  type MarketBoardInstrument, type SectorEarningsRead, type StockResearchBoardRow,
} from '../services/api'
import { usePublishPageContext } from '../layout/pageContext'
import {
  formatPercent, formatPoints, formatSession, formatShare, indexed, isNumber, niceTicks, polarity, scaleEnd, spread,
} from './marketBoardModel'
import { Diverging, RANGES, Section, Segmented, TimeChart, colorOf, useElementWidth, FOCUS_COLOR } from './MarketConditionsPage'
import { Range52, RotationMap } from './SectorPerformancePage'
import InstrumentQuote from './InstrumentQuote'
import {
  MIN_STATS_MEMBERS, STATISTICS_WINDOW, DISPERSION_WINDOW, aboveAverageHistory, breadthNow, comovementHistory, contributions,
  equalWeight, pickSector, rangeReturn, rangeSessions, rotationAgainst, sectorChoices, sectorSetups, shortSectorName, statisticsAgainst,
} from './sectorInsideModel'
import './OptionsFlowPage.css'
import './OptionsOverviewPage.css'
import './MarketConditionsPage.css'
import './SectorIntelligence.css'

/** Dec 5 2026 (user): Sector Intelligence is the portal's one-sector deep dive. Sector Performance compares sectors with
    each other; this page looks inside one: the sector ETF against SPY / QQQ and against its own tracked stocks, each
    stock's performance, breadth inside the sector, how its stocks move together, each stock's rotation against the ETF,
    and the coming earnings. Everything but the earnings is computed from the market board's rows, so tickers added to
    the universe join their sector here with no change. Replaces the retained-era page (G77: its 1 week to 3 month
    views and Rotation were blank since Nov 5; the regime block lives on Market Conditions). */

const PAGE_RANGES = [{ value: '1d', label: '1D' }, { value: '1w', label: '1W' }, ...RANGES] as const
const EARNINGS_DAYS = 30
/** Stocks named at the end of their line on the stocks chart: the strongest and weakest few. */
const LABELLED = 3
const AVERAGE_COLOR = 'var(--si-average)'
const GROUP_DASHES = ['6 3', '2 3', '9 3 2 3']
/** Group names short enough for a chart's end label (the label column is 92 px wide). */
const GROUP_SHORT: Record<string, string> = { 'IT - Semiconductors & Hardware': 'Semis', 'IT - Software & Services': 'Software' }
const groupShort = (label: string) => GROUP_SHORT[label] ?? shortSectorName(label).split(/[ &,]/)[0].slice(0, 9)

type SortKey = 'ticker' | 'today' | 'range' | 'vsSector' | 'vsBench' | 'contribution' | 'beta' | 'correlation' | 'range52' | 'volume' | 'trend' | 'setups' | 'earnings'

interface MemberRow {
  item: MarketBoardInstrument
  ticker: string
  group: string | null
  ret: number | null
  vsSector: number | null
  vsBench: number | null
  contribution: number | null
  beta: number | null
  correlation: number | null
  research?: StockResearchBoardRow
  earnings: { date: string; days: number } | null
  earningsState: string | null
  options: boolean
}

const dayCount = (from: string, to: string) => Math.round((Date.parse(`${to}T00:00:00Z`) - Date.parse(`${from}T00:00:00Z`)) / 86_400_000)

/** Every stock of the sector as a faint line of its change over the range, the sector ETF bold and the stocks' average
    dashed; the strongest and weakest few are named. Hover finds the nearest line; a click selects that stock. */
function MembersChart({ labels, lines, reference, average, selected, onPick }: {
  labels: string[]
  lines: Array<{ key: string; values: Array<number | null>; tone: 'lead' | 'lag' | 'plain' }>
  reference: { name: string; values: Array<number | null> } | null
  average: Array<number | null> | null
  selected: string | null
  onPick: (key: string) => void
}) {
  const [ref, width] = useElementWidth<HTMLDivElement>()
  const [hover, setHover] = useState<{ index: number; key: string } | null>(null)
  const count = labels.length
  const left = 48, right = 92, top = 12, height = 280, bottom = 22
  const plot = Math.max(10, width - left - right)
  const plotHeight = height - top - bottom
  const all = [...lines.flatMap(line => line.values), ...(reference?.values ?? []), ...(average ?? [])].filter(isNumber)
  let low = all.length ? Math.min(0, ...all) : -0.01
  let high = all.length ? Math.max(0, ...all) : 0.01
  if (high === low) { high += 0.01; low -= 0.01 }
  const pad = (high - low) * 0.06
  low -= pad
  high += pad
  const x = (index: number) => left + (count > 1 ? index / (count - 1) : 0.5) * plot
  const y = (value: number) => top + (high - value) / (high - low) * plotHeight
  const path = (values: Array<number | null>) => {
    let text = '', drawing = false
    values.forEach((value, index) => {
      if (!isNumber(value)) { drawing = false; return }
      text += `${drawing ? 'L' : 'M'}${x(index).toFixed(1)},${y(value).toFixed(1)}`
      drawing = true
    })
    return text
  }
  const lastOf = (values: Array<number | null>) => {
    const index = values.reduce<number>((last, value, at) => (isNumber(value) ? at : last), -1)
    return index < 0 ? null : { index, value: values[index] as number }
  }
  const named = lines.filter(line => line.tone !== 'plain' || line.key === selected)
  const ends = [
    ...named.map(line => ({ key: line.key, label: line.key, end: lastOf(line.values), tone: line.tone as string })),
    ...(reference ? [{ key: '__reference', label: reference.name, end: lastOf(reference.values), tone: 'reference' }] : []),
  ].filter(entry => entry.end).map(entry => ({ ...entry, y: y(entry.end!.value) })).sort((first, second) => first.y - second.y)
  ends.forEach((entry, index) => { if (index && entry.y - ends[index - 1].y < 11) entry.y = ends[index - 1].y + 11 })
  const ticks = niceTicks(low, high, 4)
  const move = (event: PointerEvent<SVGRectElement>) => {
    const box = event.currentTarget.getBoundingClientRect()
    const index = Math.max(0, Math.min(count - 1, Math.round((event.clientX - box.left) / box.width * (count - 1))))
    const pointer = top + (event.clientY - box.top) / box.height * plotHeight
    let best: { key: string; distance: number } | null = null
    for (const line of lines) {
      const value = line.values[index]
      if (!isNumber(value)) continue
      const distance = Math.abs(y(value) - pointer)
      if (!best || distance < best.distance) best = { key: line.key, distance }
    }
    setHover(best ? { index, key: best.key } : null)
  }
  const hovered = hover ? lines.find(line => line.key === hover.key) : undefined
  const className = (line: { key: string; tone: string }) =>
    `si-member-line si-member-line--${line.tone}${line.key === selected ? ' is-selected' : ''}${hover?.key === line.key ? ' is-hover' : ''}`
  return (
    <div className="ov-chart mb-chart" ref={ref}>
      {width > 0 && count > 1 && <svg width={width} height={height} role="img" aria-label={`Each stock's change over the range against ${reference?.name ?? 'the sector'}`}>
        {ticks.map(value => (
          <g key={value} className="ov-axis">
            <line x1={left} x2={left + plot} y1={y(value)} y2={y(value)} />
            <text x={left - 6} y={y(value) + 3} textAnchor="end">{formatPercent(value, 0)}</text>
          </g>
        ))}
        <g className="ov-axis ov-axis--zero"><line x1={left} x2={left + plot} y1={y(0)} y2={y(0)} /></g>
        {lines.filter(line => line.tone === 'plain' && line.key !== selected).map(line => <path key={line.key} className={className(line)} d={path(line.values)} />)}
        {lines.filter(line => line.tone !== 'plain' || line.key === selected).map(line => <path key={line.key} className={className(line)} d={path(line.values)} />)}
        {average && <path className="mb-line mb-line--reference" d={path(average)} style={{ stroke: AVERAGE_COLOR }} />}
        {reference && <path className="mb-line" d={path(reference.values)} style={{ stroke: FOCUS_COLOR }} />}
        {ends.map(entry => (
          <text key={entry.key} className={`si-end-label si-end-label--${entry.tone}`} x={left + plot + 8} y={entry.y + 3}>
            {entry.label} <tspan>{formatPercent(entry.end!.value, 1)}</tspan>
          </text>
        ))}
        {[0, Math.floor((count - 1) / 2), count - 1].map(index => (
          <text key={index} className="ov-axis-label" x={x(index)} y={height - 5} textAnchor={index === 0 ? 'start' : index === count - 1 ? 'end' : 'middle'}>{formatSession(labels[index])}</text>
        ))}
        {hover && <line className="mb-crosshair" x1={x(hover.index)} x2={x(hover.index)} y1={top} y2={top + plotHeight} />}
        <rect className="ov-hit" x={left} y={top} width={plot} height={plotHeight} onPointerMove={move} onPointerLeave={() => setHover(null)}
          onClick={() => { if (hover) onPick(hover.key) }} />
      </svg>}
      {hover && hovered && (
        <div className="ov-tooltip mb-tooltip" style={{ left: Math.max(0, Math.min(width - 224, x(hover.index) + 14)), top: 8 }}>
          <strong>{hovered.key}<small>{formatSession(labels[hover.index], true)}</small></strong>
          <span>Change<b>{formatPercent(hovered.values[hover.index])}</b></span>
          {reference && <span>{reference.name}<b>{formatPercent(reference.values[hover.index])}</b></span>}
          {average && <span>Stocks' average<b>{formatPercent(average[hover.index])}</b></span>}
          <span className="ov-tooltip__net">Click to select {hovered.key}</span>
        </div>
      )}
    </div>
  )
}

/** 1D / 1W: each stock's move as a bar, strongest first, with the sector's own move on top. */
function MemberBars({ rows, reference, selected, onPick }: {
  rows: MemberRow[]; reference: { name: string; value: number | null }; selected: string | null; onPick: (key: string) => void
}) {
  const ranked = rows.filter(row => isNumber(row.ret)).sort((left, right) => (right.ret as number) - (left.ret as number))
  const end = scaleEnd([...ranked.map(row => row.ret as number), ...(isNumber(reference.value) ? [reference.value] : [])], 1)
  if (!ranked.length) return <p className="ov-empty">No stock in this sector has a move for this range yet.</p>
  return (
    <ol className="si-bars">
      {isNumber(reference.value) && <li className="si-bars__reference"><span>{reference.name}</span><Diverging value={reference.value} end={end} /></li>}
      {ranked.map(row => (
        <li key={row.ticker} className={row.ticker === selected ? 'is-selected' : ''}>
          <button type="button" className="mb-rowlink" onClick={() => onPick(row.ticker)}>{row.ticker}</button>
          <Diverging value={row.ret} end={end} />
        </li>
      ))}
    </ol>
  )
}

function EarningsList({ read, members }: { read: SectorEarningsRead; members: string[] }) {
  const coming = read.events.filter(event => !event.past)
  const past = read.events.filter(event => event.past)
  const byDate = coming.reduce<Record<string, string[]>>((days, event) => {
    (days[event.date] ??= []).push(event.ticker)
    return days
  }, {})
  const covered = members.filter(ticker => ['SCHEDULED', 'NONE_IN_WINDOW'].includes(read.members[ticker]?.state ?? '')).length
  const unknown = members.filter(ticker => !['SCHEDULED', 'NONE_IN_WINDOW'].includes(read.members[ticker]?.state ?? ''))
  return (
    <div className="si-earnings">
      {Object.keys(byDate).length ? (
        <ul>
          {Object.entries(byDate).map(([day, tickers]) => {
            const days = dayCount(read.window.today, day)
            return (
              <li key={day}>
                <span className="si-earnings__day">{formatSession(day, true)}<small>{days === 0 ? 'today' : `in ${days} day${days === 1 ? '' : 's'}`}</small></span>
                <span className="si-earnings__names">{tickers.map(ticker => <Link key={ticker} to={`/ticker/${ticker}`}>{ticker}</Link>)}</span>
              </li>
            )
          })}
        </ul>
      ) : <p className="ov-empty">No stored earnings date for these stocks before {formatSession(read.window.end, true)}.</p>}
      {past.length > 0 && <p className="si-earnings__note">Earnings in the last week: {past.map(event => `${event.ticker} (${formatSession(event.date)})`).join(', ')}.</p>}
      <p className="si-earnings__note">
        {covered} of {members.length} stocks have current coverage from {read.source}.
        {unknown.length > 0 && <> Unknown, not “no earnings”: {unknown.join(', ')}.</>}
        {read.truncated && ' The list was cut at its row limit.'}
      </p>
    </div>
  )
}

export default function SectorIntelligence() {
  const [params, setParams] = useSearchParams()
  const setParam = (name: string, value: string) => setParams(current => {
    const next = new URLSearchParams(current)
    next.set(name, value)
    return next
  }, { replace: true })
  const [sortKey, setSortKey] = useState<SortKey>('range')
  const [descending, setDescending] = useState(true)
  const [selected, setSelected] = useState<string | null>(null)

  const query = useQuery({ queryKey: ['market-board'], queryFn: getMarketBoard, staleTime: 60_000, placeholderData: keepPreviousData })
  // The same reads as Sector Performance, All Tickers and the ticker page, so they share the cached answers.
  const researchQuery = useQuery({ queryKey: ['stock-research-board'], queryFn: getStockResearchBoard, staleTime: 300_000, retry: false, placeholderData: keepPreviousData })
  const optionNames = useQuery({ queryKey: ['option-exposure-names'], queryFn: getOptionExposureNames, staleTime: 300_000, retry: false })
  const board = query.data
  const instruments = board?.instruments ?? []
  const byKey = new Map(instruments.map(item => [item.key, item]))
  const benchmarks = board?.benchmarks ?? []
  // Dec 5 (user): one yardstick, SPY (QQQ is drawn with it on Sector Performance's chart, linked from the sector card).
  const benchmark = benchmarks.includes('SPY') ? 'SPY' : benchmarks[0] ?? 'SPY'
  const range: string = PAGE_RANGES.find(item => item.value === params.get('range'))?.value ?? '63'
  const intraday = range === '1d' || range === '1w'
  const choices = useMemo(() => sectorChoices(board), [board])
  const choice = pickSector(choices, params.get('sector'), benchmark)
  const members = useMemo(() => choice?.members ?? [], [choice])
  const memberTickers = members.map(item => item.key)
  const earningsQuery = useQuery({
    queryKey: ['sector-earnings', memberTickers.join(','), EARNINGS_DAYS],
    queryFn: () => getSectorEarnings(memberTickers, EARNINGS_DAYS),
    enabled: memberTickers.length > 0, staleTime: 600_000, retry: false,
  })
  const etf = choice?.etf ?? null

  const memberSeries = useMemo(() => members.map(item => item.series), [members])
  const average = useMemo(() => equalWeight(memberSeries), [memberSeries])
  const breadthHistory = useMemo(() => ({
    20: aboveAverageHistory(memberSeries, 20).share,
    50: aboveAverageHistory(memberSeries, 50).share,
    200: aboveAverageHistory(memberSeries, 200).share,
  }), [memberSeries])
  const comovement = useMemo(() => comovementHistory(memberSeries), [memberSeries])

  usePublishPageContext({
    eyebrow: 'Market · inside one sector',
    title: 'Sector Intelligence',
    detail: 'One sector from the inside: its ETF against the market and against its own stocks, each stock’s performance, breadth, how the stocks move together, rotation inside the sector and coming earnings.',
    status: [{ label: 'Sector', value: choice ? (etf?.ticker ?? choice.name) : '—' }, { label: 'Session', value: board?.session ?? 'Unavailable' }],
  })

  if (query.isLoading) return <div className="options-flow-page"><div className="flow-state"><Database size={20} /><div><strong>Loading sector intelligence</strong><span>Reading the stored daily bars of the tracked stocks.</span></div></div></div>
  if (!board) return <div className="options-flow-page"><div className="flow-state flow-state--warning" role="alert"><AlertTriangle size={20} /><div><strong>Sector Intelligence unavailable</strong>
    <span>{query.error instanceof Error ? query.error.message : 'The stored market board could not be read.'}</span>
    <button type="button" className="ov-link" onClick={() => void query.refetch()}>Try again</button></div></div></div>
  if (!choice) return <div className="options-flow-page"><div className="flow-state" role="status"><Database size={20} /><div><strong>No sector to show</strong><span>The tracked universe has no sector ETF and no stock with a sector yet.</span></div></div></div>

  // The sector's own line: its ETF, else the board's equal-weight row of its stocks.
  const reference = etf ?? choice.groups[0]
  const referenceName = etf?.ticker ?? `${choice.name} avg`
  const sessions = board.calendar.slice(-(reference?.series?.length ?? board.calendar.length))
  const research = new Map((researchQuery.data?.rows ?? []).map(row => [row.ticker, row]))
  const optionSet = new Set(optionNames.data?.available ? optionNames.data.underlyers : [])
  const earnings = earningsQuery.data
  const nextEarnings = new Map<string, { date: string; days: number }>()
  for (const event of earnings?.events ?? []) {
    if (!event.past && !nextEarnings.has(event.ticker)) nextEarnings.set(event.ticker, { date: event.date, days: dayCount(earnings!.window.today, event.date) })
  }
  const firstEarnings = (() => {
    const soonest = [...nextEarnings.values()].sort((left, right) => left.days - right.days)[0]
    return soonest ? { ...soonest, tickers: [...nextEarnings].filter(([, value]) => value.date === soonest.date).map(([ticker]) => ticker).sort() } : null
  })()
  const benchRow = byKey.get(benchmark)
  const sectorReturn = rangeReturn(reference, range)
  const benchReturn = rangeReturn(benchRow, range)
  const returns = Object.fromEntries(members.map(item => [item.key, rangeReturn(item, range)]))
  const contribution = contributions(returns)
  const groupOf = new Map(choice.groups.flatMap(group => (group.members ?? []).map(ticker => [ticker, shortSectorName(group.label)] as const)))
  const rows: MemberRow[] = members.map(item => {
    const ret = returns[item.key]
    const statistics = statisticsAgainst(item.series, reference?.series)
    return {
      item, ticker: item.key, group: choice.groups.length > 1 ? groupOf.get(item.key) ?? null : null, ret,
      vsSector: isNumber(ret) && isNumber(sectorReturn) ? ret - sectorReturn : null,
      vsBench: isNumber(ret) && isNumber(benchReturn) ? ret - benchReturn : null,
      contribution: contribution.byTicker[item.key] ?? null,
      beta: statistics.beta, correlation: statistics.correlation,
      research: research.get(item.key),
      earnings: nextEarnings.get(item.key) ?? null,
      earningsState: earnings?.members[item.key]?.state ?? null,
      options: optionSet.has(item.key),
    }
  })
  const sortValue = (row: MemberRow): number | string | null => {
    switch (sortKey) {
      case 'ticker': return row.ticker
      case 'today': return row.item.return1 ?? null
      case 'range': return row.ret
      case 'vsSector': return row.vsSector
      case 'vsBench': return row.vsBench
      case 'contribution': return row.contribution
      case 'beta': return row.beta
      case 'correlation': return row.correlation
      case 'range52': return row.item.range252?.position ?? null
      case 'volume': return row.item.relative_volume ?? null
      case 'trend': return row.research?.trend ?? null
      case 'setups': return row.research ? row.research.active_long + row.research.active_short : null
      case 'earnings': return row.earnings ? -row.earnings.days : null
    }
  }
  const sorted = [...rows].sort((left, right) => {
    const first = sortValue(left)
    const second = sortValue(right)
    if (first == null || second == null) return first == null && second == null ? left.ticker.localeCompare(right.ticker) : first == null ? 1 : -1
    const order = typeof first === 'string' ? first.localeCompare(second as string) : first - (second as number)
    return (descending ? -order : order) || left.ticker.localeCompare(right.ticker)
  })
  const header = (key: SortKey, label: string, title?: string) => (
    <th scope="col" aria-sort={sortKey === key ? (descending ? 'descending' : 'ascending') : undefined} title={title}>
      <button type="button" className={`flow-sort${sortKey === key ? ' is-active' : ''}`}
        onClick={() => { if (sortKey === key) setDescending(!descending); else { setSortKey(key); setDescending(key !== 'ticker') } }}>
        {label}{sortKey === key ? (descending ? ' ↓' : ' ↑') : ''}</button>
    </th>
  )
  const pick = (ticker: string) => setSelected(current => (current === ticker ? null : ticker))

  const rangeLabel = PAGE_RANGES.find(item => item.value === range)?.label ?? ''
  const dailySessions = intraday ? 63 : rangeSessions(range)
  const labels = sessions.slice(-(dailySessions + 1))
  const sectorName = etf ? `${etf.ticker} · ${etf.label}` : choice.name
  const ranked = rows.filter(row => isNumber(row.ret)).sort((left, right) => (right.ret as number) - (left.ret as number))
  const named = Math.min(LABELLED, Math.floor(ranked.length / 2))
  const leaders = ranked.slice(0, named)
  const laggards = named ? ranked.slice(-named) : []
  const averageEdge = isNumber(contribution.average) ? contribution.average - ((etf ? sectorReturn : benchReturn) ?? NaN) : null
  const ahead = rows.filter(row => isNumber(row.vsSector) && (row.vsSector as number) > 0).length
  const breadth = breadthNow(members)
  const latest = (values: Array<number | null>) => [...values].reverse().find(isNumber) ?? null
  const cohesion = latest(comovement.correlation)
  const enough = members.length >= MIN_STATS_MEMBERS
  const back = `/sector-performance?${new URLSearchParams({ focus: choice.etf?.key ?? choice.groups[0]?.key ?? '', range })}`
  const share = (count: { above: number; evaluated: number }) => (count.evaluated ? formatShare(count.above / count.evaluated) : '—')

  // Sector chart: the ETF (or the sector's average row), the yardsticks, and the tracked stocks' equal-weight average.
  // Dec 5 (user: no chart twice): the sector against SPY and QQQ is Sector Performance's focus chart; here the ETF is
  // drawn against its own stocks, with the chosen benchmark as one reference line.
  const marketLine = byKey.get(benchmark)
  const groupLines = choice.groups.length > 1 ? choice.groups.map((group, index) => ({
    key: group.key, name: `${groupShort(group.label)} (${group.members?.length ?? 0})`, color: AVERAGE_COLOR,
    dash: GROUP_DASHES[index % GROUP_DASHES.length], values: indexed(group.series, dailySessions),
  })) : []
  const averageValues = indexed(average, dailySessions)
  const referenceValues = indexed(reference?.series, dailySessions)
  const sectorLines = [
    ...(reference ? [{ key: reference.key, name: referenceName, color: FOCUS_COLOR, values: referenceValues }] : []),
    ...(marketLine && marketLine.key !== reference?.key ? [{ key: benchmark, name: benchmark, color: colorOf(benchmark), values: indexed(marketLine.series, dailySessions) }] : []),
    ...(etf && choice.groups.length <= 1 ? [{ key: 'average', name: `Stocks avg (${members.length})`, color: AVERAGE_COLOR, values: averageValues, dashed: true }] : []),
    ...groupLines,
  ]
  const lowerPanel = etf ? spread(averageValues, referenceValues) : spread(referenceValues, indexed(benchRow?.series, dailySessions))

  // Stocks chart lines over the daily range; the strongest and weakest few are named.
  const leaderKeys = new Set(leaders.map(row => row.ticker))
  const laggardKeys = new Set(laggards.map(row => row.ticker))
  const memberLines = members.map(item => ({
    key: item.key, values: indexed(item.series, dailySessions),
    tone: leaderKeys.has(item.key) ? 'lead' as const : laggardKeys.has(item.key) ? 'lag' as const : 'plain' as const,
  }))
  const rotationItems = members.flatMap(item => {
    const rotation = rotationAgainst(item.series, reference?.series, sessions)
    return rotation ? [{ ...item, rotation: { [referenceName]: rotation } }] : []
  })
  const historyLabels = sessions.slice(-(Math.max(dailySessions, 21) + 1))
  const tail = (values: Array<number | null>) => values.slice(-historyLabels.length)
  const related = choice.related
  const setups = sectorSetups(researchQuery.data, memberTickers)

  return (
    <div className="options-flow-page ov-page mb-page si-page">
      <section className={`ov-brief${board.stale ? ' is-stale' : ''}`} aria-label="Sector summary">
        <Radio size={15} aria-hidden="true" />
        <div className="ov-brief__text">
          <p>
            {board.stale && <span className="ov-brief__stale">Not current (expected {formatSession(board.expected_session)}). </span>}
            <strong>{sectorName}</strong>: {members.length} tracked stock{members.length === 1 ? '' : 's'}.{' '}
            {isNumber(sectorReturn) && <>Over {rangeLabel} {referenceName} {formatPercent(sectorReturn, 1)} against {benchmark} {formatPercent(benchReturn, 1)}{etf && isNumber(contribution.average) ? <>; its tracked stocks averaged {formatPercent(contribution.average, 1)} and {ahead} of {ranked.length} beat {etf.ticker}</> : null}. </>}
            {leaders.length > 0 && <>Leading: {leaders.map(row => `${row.ticker} ${formatPercent(row.ret, 1)}`).join(', ')}. </>}
            {laggards.length > 0 && <>Lagging: {laggards.map(row => `${row.ticker} ${formatPercent(row.ret, 1)}`).join(', ')}. </>}
            <span>Observation, not a trade signal.</span>
          </p>
          <small className="ov-brief__facts">
            {board.daily_sessions} stored daily sessions{board.bar_date ? ` through ${formatSession(board.bar_date)}, plus today's live price` : ''}
            {choice.groups.length > 1 && ` · ${choice.groups.map(group => `${shortSectorName(group.label)} ${group.members?.length ?? 0}`).join(' · ')}`}
            {!etf && ' · no sector ETF is tracked for this sector: its line is the equal-weight average of its stocks'}
          </small>
        </div>
      </section>

      <section className="ov-command" aria-label="Sector Intelligence controls">
        <div className="ov-control mb-focus">
          <span>Sector</span>
          <div className="flow-segmented ov-segmented" role="group" aria-label="Sector">
            {choices.map(item => (
              <button key={item.key} type="button" className={item.key === choice.key ? 'active' : ''} aria-pressed={item.key === choice.key}
                disabled={!item.members.length} title={`${item.name}: ${item.members.length} tracked stock${item.members.length === 1 ? '' : 's'}`}
                onClick={() => { setSelected(null); setParam('sector', item.key) }}>{item.etf?.ticker ?? item.name}</button>
            ))}
          </div>
        </div>
        {/* Dec 6 (user): the sector ETF's price and change, as Stocks Research shows its stock. */}
        {etf?.ticker && <InstrumentQuote item={etf} name={choice.name} session={board.session} />}
        <Segmented label="Range" value={range} onChange={value => setParam('range', value)}
          options={PAGE_RANGES.map(item => {
            const short = item.value !== '1d' && item.value !== '1w' && board.calendar.length <= Number(item.value)
            return { ...item, disabled: short, title: short ? 'Not enough stored daily sessions' : undefined }
          })} />
        <Link className="ov-link mb-sector-link" to={back}>← Sector Performance</Link>
      </section>

      {query.isError && <div className="flow-state flow-state--warning" role="status"><AlertTriangle size={20} /><div><strong>Latest read failed</strong><span>Showing the last board that loaded ({formatSession(board.session)}).</span></div></div>}

      <section className="flow-summary ov-summary mb-summary--five" aria-label="Sector tiles">
        <div><span>Stocks’ average vs {etf ? referenceName : benchmark} · {rangeLabel}</span><strong className={polarity(averageEdge)}>{formatPoints(averageEdge, 1)}</strong>
          <small>{etf ? `${ahead} of ${ranked.length} stocks beat ${referenceName}` : `${ranked.filter(row => isNumber(row.vsBench) && (row.vsBench as number) > 0).length} of ${ranked.length} stocks beat ${benchmark}`}</small></div>
        <div><span>Stocks up today</span><strong>{breadth.advancing} / {breadth.moved}</strong>
          <small>{breadth.declining} down{breadth.nearHigh.length ? ` · ${breadth.nearHigh.length} near a 52-week high` : ''}{breadth.nearLow.length ? ` · ${breadth.nearLow.length} near a low` : ''}</small></div>
        <div><span>Above their 50-day average</span><strong>{share(breadth.sma50)}</strong>
          <small>{breadth.sma50.above} of {breadth.sma50.evaluated} · 200-day {share(breadth.sma200)}</small></div>
        <div><span>Move together</span><strong>{enough && isNumber(cohesion) ? cohesion.toFixed(2) : '—'}</strong>
          <small>{enough ? `average correlation of each pair, ${STATISTICS_WINDOW} sessions` : `needs ${MIN_STATS_MEMBERS} stocks (${members.length} tracked)`}</small></div>
        {/* Dec 5 (user): coming earnings - the event most likely to move a stock against its sector. */}
        <div title={`Stocks with a stored earnings date in the next ${EARNINGS_DAYS} days`}><span>Earnings · next {EARNINGS_DAYS} days</span>
          <strong>{earnings ? `${nextEarnings.size} of ${members.length}` : '—'}</strong>
          <small>{!earnings ? (earningsQuery.isError ? 'Earnings dates unavailable' : members.length ? 'Reading the stored dates…' : 'No tracked stock')
            : firstEarnings ? `next: ${firstEarnings.tickers.join(', ')} · ${formatSession(firstEarnings.date)}${firstEarnings.days === 0 ? ' (today)' : ` (in ${firstEarnings.days}d)`}` : 'none in the window'}</small></div>
      </section>

      <div className="mb-grid">
        <Section icon={<LineChart size={17} />} title={etf ? `${referenceName} against its stocks and ${benchmark}` : `${referenceName} against ${benchmark}`}
          detail={!intraday ? `Change since ${labels.length ? formatSession(labels[0]) : '—'} · ${rangeLabel} · daily closes${etf ? ' · dashed: the tracked stocks’ equal-weight average' : ''}`
            : `${range === '1d' ? 'Today' : 'Last 5 sessions'} · the sector’s move against its stocks’ average`}
          aside={<Link className="ov-link mb-sector-link" to={back}>{referenceName} against SPY and QQQ →</Link>}>
          {intraday
            ? <>
              <div className="mb-stats si-stats si-today" aria-label={`${referenceName} ${rangeLabel} move against its stocks`}>
                <div><span>{referenceName}</span><b className={polarity(sectorReturn)}>{formatPercent(sectorReturn)}</b></div>
                {etf && <div><span>Stocks’ average</span><b className={polarity(contribution.average)}>{formatPercent(contribution.average)}</b></div>}
                {etf && <div><span>Average minus {referenceName}</span><b className={polarity(averageEdge)}>{formatPoints(averageEdge)}</b></div>}
                <div><span>{benchmark}</span><b className={polarity(benchReturn)}>{formatPercent(benchReturn)}</b></div>
                <div><span>Stocks up</span><b>{ranked.filter(row => (row.ret as number) > 0).length} / {ranked.length}</b></div>
              </div>
              <p className="ov-empty">The intraday chart of {referenceName} against SPY and QQQ is on Sector Performance (link above); each stock’s {range === '1d' ? 'move today' : '5-session move'} is beside this card.</p>
            </>
            : <TimeChart labels={labels} tick={label => formatSession(label)} describe={label => formatSession(label, true)}
              ariaLabel={`${referenceName}, the tracked stocks' average and ${benchmark}, change over ${rangeLabel}`}
              panels={[
                { key: 'indexed', title: `Change over ${rangeLabel}`, height: 170, format: value => formatPercent(value, 1), zero: true, lines: sectorLines },
                { key: 'gap', title: etf ? `Stocks’ average minus ${etf.ticker} (pp)` : `${referenceName} minus ${benchmark} (pp)`, height: 84, format: value => formatPoints(value, 1).replace(' pp', ''),
                  bars: { name: etf ? `Average − ${etf.ticker}` : `${referenceName} − ${benchmark}`, values: lowerPanel } },
              ]} />}
          {!intraday && <div className="ov-chart-foot"><span>{etf
            ? `${etf.ticker} is cap-weighted and holds stocks the universe does not track; the stocks’ average weighs each tracked stock equally. Above zero in the lower panel, the typical stock is doing better than the ETF (a broad move); below, a few large holdings carry it.`
            : 'The sector line is the equal-weight average of its tracked stocks.'}{choice.groups.length > 1 ? ` Dashed lines: the equal-weight average of each group inside ${etf?.ticker ?? 'the sector'}.` : ''}</span></div>}
          {(related.length > 0 || choice.groups.length > 1) && <div className="mb-stats si-stats">
            {choice.groups.length > 1 && choice.groups.map(group => {
              const value = rangeReturn(group, range)
              return (
                <div key={group.key} title={`${group.label}: equal-weight average of ${group.members?.length ?? 0} tracked stocks`}>
                  <span>{shortSectorName(group.label)} · {group.members?.length ?? 0}</span>
                  <b className={polarity(value)}>{formatPercent(value, 1)}</b>
                  <small>{group.advancing ?? 0} up today</small>
                </div>
              )
            })}
            {related.map(item => {
              const value = rangeReturn(item, range)
              return (
                <div key={item.key} title={`${item.label}: a related industry ETF, not a sector row`}>
                  <span>{item.ticker} · related</span>
                  <b className={polarity(value)}>{formatPercent(value, 1)}</b>
                  <small>{isNumber(value) && isNumber(sectorReturn) ? `${formatPoints(value - sectorReturn, 1)} vs ${referenceName}` : '—'}</small>
                </div>
              )
            })}
          </div>}
        </Section>

        <Section icon={<Layers size={17} />} title={`Each stock · ${rangeLabel}`}
          detail={intraday ? `${range === '1d' ? 'Today’s move' : 'Move over 5 sessions'}, strongest first, against ${referenceName}`
            : `Change since ${labels.length ? formatSession(labels[0]) : '—'} · bold: ${referenceName}${etf ? ' · dashed: the stocks’ average' : ''}${named ? ` · named: the ${named} strongest and weakest` : ''} · click a line to select a stock`}>
          {intraday
            ? <MemberBars rows={rows} reference={{ name: referenceName, value: sectorReturn }} selected={selected} onPick={pick} />
            : members.length
              ? <MembersChart labels={labels} lines={memberLines} reference={reference ? { name: referenceName, values: referenceValues } : null}
                  average={etf ? averageValues : null} selected={selected} onPick={pick} />
              : <p className="ov-empty">No tracked stock in this sector yet.</p>}
          {selected && <div className="ov-chart-foot"><span>Selected: <Link to={`/ticker/${selected}`}>{selected}</Link> · <button type="button" className="ov-link" onClick={() => setSelected(null)}>clear</button></span></div>}
        </Section>
      </div>

      <Section icon={<ListOrdered size={17} />} title={`Stocks in ${etf?.ticker ?? choice.name}`}
        detail={`${rows.length} stocks · ${rangeLabel} return, and against ${referenceName} and ${benchmark} in percentage points · contribution: each stock’s share of the stocks’ equal-weight move · beta and correlation to ${referenceName} over ${STATISTICS_WINDOW} sessions`}>
        <div className="flow-table-wrap mb-stock-wrap">
          <table className="flow-table mb-table si-table">
            <thead><tr>
              {header('ticker', 'Stock')}{header('today', 'Today')}{header('range', rangeLabel)}{header('vsSector', `vs ${referenceName}`)}{header('vsBench', `vs ${benchmark}`)}
              {header('contribution', 'Contrib', `Return over ${rangeLabel} divided by the ${contribution.count} stocks: the column adds up to the stocks’ average (${formatPercent(contribution.average, 2)})`)}
              {header('beta', 'Beta', `Beta to ${referenceName}`)}{header('correlation', 'Corr', `Correlation with ${referenceName}`)}{header('range52', '52w', 'Position in the 52-week range')}
              {header('volume', 'Rel vol', 'Volume against its average')}{header('trend', 'Trend')}{header('setups', 'Setups', 'Active strategy setups, long and short')}
              {header('earnings', 'Earnings', `Next stored earnings date within ${EARNINGS_DAYS} days`)}<th scope="col">Options</th>
            </tr></thead>
            <tbody>{sorted.map(row => (
              <tr key={row.ticker} className={row.ticker === selected ? 'is-selected' : ''}>
                <td><span className="mb-stock"><Link to={`/ticker/${row.ticker}`}>{row.ticker}</Link>
                  <button type="button" className="ov-link" onClick={() => pick(row.ticker)} aria-pressed={row.ticker === selected} aria-label={`Select ${row.ticker} on the charts`}>select</button></span>
                  {row.group && <small>{row.group}</small>}</td>
                <td className={polarity(row.item.return1)}>{formatPercent(row.item.return1)}</td>
                <td className={polarity(row.ret)}>{formatPercent(row.ret, 1)}</td>
                <td className={polarity(row.vsSector)}>{formatPoints(row.vsSector, 1).replace(' pp', '')}</td>
                <td className={polarity(row.vsBench)}>{formatPoints(row.vsBench, 1).replace(' pp', '')}</td>
                <td className={polarity(row.contribution)}>{formatPoints(row.contribution, 2).replace(' pp', '')}</td>
                <td>{row.beta?.toFixed(2) ?? '—'}</td>
                <td>{row.correlation?.toFixed(2) ?? '—'}</td>
                <td><Range52 item={row.item} /></td>
                <td>{isNumber(row.item.relative_volume) ? `${row.item.relative_volume.toFixed(2)}×` : '—'}</td>
                <td className="mb-state">{row.research ? <span className={polarity(row.research.trend)}>{row.research.trend_label || '—'}</span> : '—'}
                  {row.research?.volatility_state && <small>{row.research.volatility_state.toLowerCase()}</small>}</td>
                <td className="mb-state">{row.research ? (row.research.active_long + row.research.active_short > 0
                  ? <>{row.research.active_long > 0 && <span className="mb-up">{row.research.active_long} long</span>}{row.research.active_long > 0 && row.research.active_short > 0 && ' · '}{row.research.active_short > 0 && <span className="mb-down">{row.research.active_short} short</span>}
                    {row.research.new_today.length > 0 && <small>new today</small>}</>
                  : 'none') : '—'}</td>
                <td className="mb-state">{row.earnings ? <>{formatSession(row.earnings.date)}<small>{row.earnings.days === 0 ? 'today' : `in ${row.earnings.days}d`}</small></>
                  : row.earningsState === 'NONE_IN_WINDOW' ? 'none' : row.earningsState ? 'n/a' : '—'}</td>
                <td>{row.options ? <Link className="si-badge" to={`/options/flow?underlyer=${row.ticker}`} title={`Options Flow for ${row.ticker}`}>Options</Link> : <span className="mb-faint">—</span>}</td>
              </tr>
            ))}</tbody>
          </table>
        </div>
        {!rows.length && <p className="ov-empty">No tracked stock in this sector yet. Stocks added to the universe appear here once the board republishes.</p>}
        {researchQuery.isError && <p className="ov-empty">Trend and setups unavailable: the Stocks Research read failed.</p>}
      </Section>

      <div className="mb-grid">
        <Section icon={<Activity size={17} />} title="Breadth inside the sector" detail={`${members.length} stocks · share above their own 20, 50 and 200-day averages`}>
          <div className="mb-stats si-stats">
            <div><span>Up today</span><b>{breadth.advancing} / {breadth.moved}</b></div>
            <div><span>Above 20-day</span><b>{share(breadth.sma20)}</b></div>
            <div><span>Above 50-day</span><b>{share(breadth.sma50)}</b></div>
            <div><span>Above 200-day</span><b>{share(breadth.sma200)}</b></div>
            <div title={breadth.nearHigh.join(', ')}><span>Near 52w high</span><b className={breadth.nearHigh.length ? 'mb-up' : ''}>{breadth.nearHigh.length}</b></div>
            <div title={breadth.nearLow.join(', ')}><span>Near 52w low</span><b className={breadth.nearLow.length ? 'mb-down' : ''}>{breadth.nearLow.length}</b></div>
          </div>
          {members.length > 0 && historyLabels.length > 1
            ? <TimeChart labels={historyLabels} tick={label => formatSession(label)} describe={label => formatSession(label, true)}
                ariaLabel={`Share of ${choice.name} stocks above their 20, 50 and 200-day averages`}
                panels={[{ key: 'above', title: 'Share above own average', height: 150, format: value => formatShare(value), lines: [
                  { key: '20', name: '20-day', color: 'var(--mb-spy)', values: tail(breadthHistory[20]) },
                  { key: '50', name: '50-day', color: FOCUS_COLOR, values: tail(breadthHistory[50]) },
                  { key: '200', name: '200-day', color: 'var(--mb-qqq)', values: tail(breadthHistory[200]) },
                ] }]} />
            : <p className="ov-empty">No tracked stock in this sector yet.</p>}
          <div className="ov-chart-foot"><span>{breadth.nearHigh.length > 0 && `Near a 52-week high (within 2%): ${breadth.nearHigh.join(', ')}. `}{breadth.nearLow.length > 0 && `Near a low: ${breadth.nearLow.join(', ')}. `}The 200-day line starts once the stocks have 200 stored closes.{intraday ? ' Drawn over 3M on 1D and 1W.' : ''}</span></div>
        </Section>

        <Section icon={<GitMerge size={17} />} title="How the stocks move together"
          detail={`Average correlation of every pair over ${STATISTICS_WINDOW} sessions, and the spread of their ${DISPERSION_WINDOW}-session returns`}>
          {enough
            ? <TimeChart labels={historyLabels} tick={label => formatSession(label)} describe={label => formatSession(label, true)}
                ariaLabel={`Average pairwise correlation and return spread of ${choice.name} stocks`}
                panels={[
                  { key: 'correlation', title: `Average pairwise correlation (${STATISTICS_WINDOW} sessions)`, height: 110, format: value => value.toFixed(2),
                    lines: [{ key: 'correlation', name: 'Correlation', color: FOCUS_COLOR, values: tail(comovement.correlation) }] },
                  { key: 'spread', title: `Spread of ${DISPERSION_WINDOW}-session returns (std dev)`, height: 96, format: value => formatShare(value, 1),
                    lines: [{ key: 'spread', name: 'Spread', color: 'var(--mb-qqq)', values: tail(comovement.spread) }] },
                ]} />
            : <p className="ov-empty">Needs at least {MIN_STATS_MEMBERS} tracked stocks; {choice.name} has {members.length}. It fills in as the universe grows.</p>}
          <div className="ov-chart-foot"><span>High correlation: the stocks trade as one, so the sector call matters more than the stock. A wide spread: stock choice matters. Counted over the stocks with a full {STATISTICS_WINDOW}-session window ({comovement.counted[comovement.counted.length - 1] ?? 0} now).</span></div>
        </Section>
      </div>

      <div className="mb-grid">
        <Section icon={<Compass size={17} />} title={`Rotation inside the sector · stocks vs ${referenceName}`}
          detail={`Across: 20-session return minus ${referenceName}. Up: its change over 5 sessions. Select a stock for its trail. The sector against the market is on Sector Performance.`}>
          {enough
            ? <RotationMap items={rotationItems} benchmark={referenceName} focusKey={selected ?? ''} onFocus={pick} />
            : <p className="ov-empty">Needs at least {MIN_STATS_MEMBERS} tracked stocks; {choice.name} has {members.length}.</p>}
        </Section>

        {/* Dec 5 (user): the earnings list is short beside the rotation map; the sector's active setups fill the column. */}
        <div className="mb-stack">
          <Section icon={<CalendarClock size={17} />} title={`Earnings · next ${EARNINGS_DAYS} days`}
            detail={`Stored earnings dates of the ${members.length} stocks${earnings ? ` · ${earnings.source}, as of ${formatSession(earnings.window.today)}` : ''}`}>
            {earnings ? <EarningsList read={earnings} members={memberTickers} />
              : earningsQuery.isError ? <p className="ov-empty">Earnings dates unavailable: {earningsQuery.error instanceof Error ? earningsQuery.error.message : 'the read failed'}.</p>
                : <p className="ov-empty">{members.length ? 'Reading the stored earnings dates…' : 'No tracked stock in this sector yet.'}</p>}
          </Section>

          <Section icon={<Target size={17} />} title="Setups in the sector"
            detail={researchQuery.data ? `Active strategy setups among the ${members.length} stocks, as of ${formatSession(researchQuery.data.session ?? board.session)} · ${setups.stocks} with a setup, ${setups.fresh} new this session` : 'Active strategy setups among the sector’s stocks'}>
            {researchQuery.data
              ? setups.setups.length
                ? <ul className="si-setups">{setups.setups.map(entry => (
                    <li key={entry.key}>
                      <span className="si-setups__name">{entry.label}<small>{entry.long.length + entry.short.length} stock{entry.long.length + entry.short.length === 1 ? '' : 's'}</small></span>
                      <span className="si-setups__names">
                        {entry.long.map(ticker => <Link key={`l${ticker}`} className="mb-up" to={`/stocks/research?ticker=${ticker}`} title={`${ticker}: long setup${entry.fresh.includes(ticker) ? ', new this session' : ''}`}>▲ {ticker}{entry.fresh.includes(ticker) && <small>new</small>}</Link>)}
                        {entry.short.map(ticker => <Link key={`s${ticker}`} className="mb-down" to={`/stocks/research?ticker=${ticker}`} title={`${ticker}: short setup${entry.fresh.includes(ticker) ? ', new this session' : ''}`}>▼ {ticker}{entry.fresh.includes(ticker) && <small>new</small>}</Link>)}
                      </span>
                    </li>
                  ))}</ul>
                : <p className="ov-empty">No active strategy setup among these stocks{researchQuery.data.facts.available ? '' : ' (no strategy history recorded yet)'}.</p>
              : <p className="ov-empty">{researchQuery.isError ? 'Setups unavailable: the Stocks Research read failed.' : 'Reading the strategy states…'}</p>}
            <div className="ov-chart-foot"><span>A setup is a strategy rule that is active on the last completed bar; ▲ long, ▼ short. Each name opens Stocks Research; every stock’s setups are in <Link to="/overview?view=strategies">All Tickers · Strategies</Link>.</span></div>
          </Section>
        </div>
      </div>

      <section className="flow-section ov-notes" role="note" aria-label="How to read this page">
        <header className="flow-section__header"><div><Info size={17} /><div><h2>How to read this page</h2><p>Definitions, coverage and limits</p></div></div></header>
        <ul>
          <li><strong>Research observation, not a trade signal.</strong> Nothing on this page places, suggests or ranks an order.</li>
          <li><strong>Inside one sector.</strong> Comparing sectors with each other (rotation map, sector board, seasonality) is on <Link to={back}>Sector Performance</Link>; the market regime and expected moves are on Market Conditions.</li>
          <li><strong>The stocks are the tracked universe</strong> in this sector ({members.length}), not every holding of {etf?.ticker ?? 'the sector'}. A stock added to the universe joins here after the board republishes. Stocks are placed by their SIC sector{choice.groups.length > 1 ? `; ${etf?.ticker ?? 'this sector'} holds ${choice.groups.length} of those groups` : ''}.</li>
          <li><strong>Contribution</strong> is each stock’s return divided by the number of stocks, so the column adds up to the stocks’ equal-weight average. It is not a share of {etf?.ticker ?? 'an ETF'}’s move: the ETF is cap-weighted and its holdings are not stored.</li>
          <li><strong>Move together</strong> is the average correlation of every pair of stocks’ daily returns over {STATISTICS_WINDOW} sessions; the spread is the standard deviation of their {DISPERSION_WINDOW}-session returns. Both, and the rotation map, need {MIN_STATS_MEMBERS} stocks or more; with few stocks, read them with care.</li>
          <li><strong>Setups</strong> are the strategy states of the Stocks Research board: a stock is listed under each strategy whose rule is active on its last completed bar. They describe, they do not recommend.</li>
          <li><strong>{benchmark}</strong> is the market yardstick on this page; QQQ is drawn with it on Sector Performance.</li>
          <li><strong>Earnings</strong> come from the stored {earnings?.source ?? 'provider'} calendar. “n/a” means the provider did not answer for that stock: unknown, not “no earnings”.</li>
          <li><strong>Prices</strong> are split-adjusted closes without dividends; today’s value follows the latest published window while the session runs. On 1D and 1W the sector card compares the sector’s move with its stocks’ average; the intraday chart against SPY and QQQ is on Sector Performance.</li>
        </ul>
      </section>
    </div>
  )
}
