import { useEffect, useMemo, useRef, useState, type CSSProperties, type PointerEvent, type ReactNode } from 'react'
import { keepPreviousData, useQueries, useQuery } from '@tanstack/react-query'
import { Link, useSearchParams } from 'react-router-dom'
import { Activity, AlertTriangle, BarChart3, CalendarRange, Compass, Database, Info, Layers, LineChart, ListOrdered, Radio, Waves } from 'lucide-react'
import {
  getChartData, getMarketBoard, getOptionsTide, getStockResearchBoard,
  type MarketBoardInstrument, type MarketBoardResponse, type MarketBoardSeasonality,
} from '../services/api'
import { usePublishPageContext } from '../layout/pageContext'
import {
  MONTHS, STATE_LABELS, WEEKDAYS, buildTide, formatClock, formatCompact, formatDollars, formatPercent, formatPoints, formatPrice,
  formatSession, formatShare, indexed, isNumber, niceTicks, polarity, scaleEnd, spread,
} from './marketBoardModel'
import './OptionsFlowPage.css'
import './OptionsOverviewPage.css'
import './MarketConditionsPage.css'
import { INDEX_BAND_NAMES, INDEX_BAND_NOTE, IndexBandCells, useIndexBand } from './IndexBand'

const RANGES = [{ value: '21', label: '1M' }, { value: '63', label: '3M' }, { value: '126', label: '6M' }, { value: '251', label: '1Y' }] as const
const SERIES_COLORS: Record<string, string> = { SPY: 'var(--mb-spy)', QQQ: 'var(--mb-qqq)' }
const FOCUS_COLOR = 'var(--mb-focus)'
const colorOf = (key: string) => SERIES_COLORS[key] ?? FOCUS_COLOR
const nameOf = (item: MarketBoardInstrument) => item.ticker ?? item.label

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

type Line = { key: string; name: string; color: string; values: Array<number | null> }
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
              return <path key={line.key} className="mb-line" d={path} style={{ stroke: line.color }} />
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

function Range52({ item }: { item: MarketBoardInstrument }) {
  const position = item.range252?.position
  if (!isNumber(position)) return <span className="mb-faint">—</span>
  return (
    <span className="mb-range" title={`52-week range ${formatPrice(item.range252?.low)} to ${formatPrice(item.range252?.high)}`}>
      <span className="mb-range__track"><i style={{ left: `${position * 100}%` }} /></span>
      <small>{formatShare(position)}</small>
    </span>
  )
}

function RotationMap({ items, benchmark, focusKey, onFocus }: {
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

type StockSort = 'ticker' | 'return1' | 'r5' | 'r20' | 'r60' | 'beta' | 'correlation' | 'volatility' | 'volume' | 'range'

function boardRead(board: MarketBoardResponse, benchmark: string, sectors: MarketBoardInstrument[]) {
  const byKey = new Map(board.instruments.map(item => [item.key, item]))
  const market = byKey.get(benchmark)
  const ranked = sectors.filter(item => isNumber(item.relative?.[benchmark]?.['20']))
    .sort((left, right) => (right.relative?.[benchmark]?.['20'] as number) - (left.relative?.[benchmark]?.['20'] as number))
  return { market, strongest: ranked[0], weakest: ranked.length > 1 ? ranked[ranked.length - 1] : undefined }
}

export default function MarketConditionsPage() {
  const [params, setParams] = useSearchParams()
  const setParam = (name: string, value: string) => setParams(current => {
    const next = new URLSearchParams(current)
    next.set(name, value)
    return next
  }, { replace: true })
  const [heatMetric, setHeatMetric] = useState<'average' | 'positive_fraction'>('average')
  const [heatRows, setHeatRows] = useState<'market' | 'stocks'>('market')
  const [stockSort, setStockSort] = useState<StockSort>('r20')
  const [descending, setDescending] = useState(true)
  const [stockScope, setStockScope] = useState<'all' | 'sector'>('all')

  const query = useQuery({ queryKey: ['market-board'], queryFn: getMarketBoard, staleTime: 60_000, refetchInterval: 60_000, placeholderData: keepPreviousData })
  // Nov 26 (user): trend mix, volatility and strategy setups for the tiles, from the Stocks Research board (built once per
  // session and kept in the API's memory; the same query All Tickers and Stocks Research use). A failed read leaves the
  // three tiles saying so; nothing else on the page depends on it.
  const researchQuery = useQuery({ queryKey: ['stock-research-board'], queryFn: getStockResearchBoard, staleTime: 300_000, retry: false, placeholderData: keepPreviousData })
  const research = researchQuery.data
  const researchStocks = useMemo(() => (research?.rows ?? []).filter(row => row.kind === 'STOCK'), [research])
  const board = query.data
  const instruments = useMemo(() => board?.instruments ?? [], [board])
  const byKey = useMemo(() => new Map(instruments.map(item => [item.key, item])), [instruments])
  const benchmarks = board?.benchmarks ?? []
  const benchmark = benchmarks.includes(params.get('bench') ?? '') ? params.get('bench') as string : benchmarks[0] ?? 'SPY'
  const range = RANGES.find(item => item.value === params.get('range'))?.value ?? '63'
  const etfSectors = instruments.filter(item => item.kind === 'SECTOR_ETF')
  const stockSectors = instruments.filter(item => item.kind === 'SECTOR')
  // Sector ETFs are the sector rows; the average of tracked stocks stands in only when no sector ETF is tracked.
  const sectorView = !etfSectors.length && stockSectors.length ? 'stocks' : 'etfs'
  const sectors = sectorView === 'etfs' ? etfSectors : stockSectors
  // The focus row is the sectors. SPY and QQQ are the yardsticks; other broad ETFs (IWM) are reference rows of the
  // rotation map and the sector board, and can be charted from there like a stock.
  const broad = instruments.filter(item => item.kind === 'BENCHMARK' && !benchmarks.includes(item.key))
  const choices = [...broad, ...sectors]
  const requested = byKey.get(params.get('focus') ?? '')
  const focus = (requested && !benchmarks.includes(requested.key) ? requested : undefined) ?? sectors.find(item => item.series) ?? choices[0] ?? instruments[0]
  const setFocus = (key: string) => { if (!benchmarks.includes(key)) setParam('focus', key) }
  const shortName = (item: MarketBoardInstrument) => item.ticker ?? item.label.replace(/^IT - /, '')
  const tideTicker = focus?.ticker ?? (focus?.proxy && byKey.get(focus.proxy)?.series ? focus.proxy : null) ?? benchmark
  const seasonTicker = focus?.ticker && board?.seasonality[focus.ticker] ? focus.ticker
    : focus?.proxy && board?.seasonality[focus.proxy] ? focus.proxy : benchmarks.find(name => board?.seasonality[name]) ?? null

  const tideTickers = [...new Set([tideTicker, ...benchmarks])]
  const intraday = useQueries({
    queries: tideTickers.map(ticker => ({
      queryKey: ['market-board-intraday', ticker], queryFn: () => getChartData(ticker, '1d', '5m'),
      // 5-minute bars change once per window, so each open page asks for them once per window, not once a minute.
      enabled: Boolean(board), staleTime: 300_000, refetchInterval: 300_000, retry: 1,
    })),
  })
  const tide = useMemo(() => buildTide(
    Object.fromEntries(tideTickers.map((ticker, index) => [ticker, intraday[index]?.data])),
    Object.fromEntries(tideTickers.map(ticker => [ticker, byKey.get(ticker)])), tideTicker,
    // eslint-disable-next-line react-hooks/exhaustive-deps
  ), [tideTickers.join(','), byKey, ...intraday.map(result => result.dataUpdatedAt)])

  // The options tide follows the focus when that ticker has stored prints, otherwise the yardstick; a pick overrides it.
  const [optionChoice, setOptionChoice] = useState<string | null>(null)
  const knownUnderlyers = useRef<string[]>([])
  const optionUnderlyer = optionChoice ?? (knownUnderlyers.current.includes(tideTicker) ? tideTicker : benchmark)
  const optionsTide = useQuery({
    queryKey: ['options-tide', optionUnderlyer], queryFn: () => getOptionsTide(optionUnderlyer),
    enabled: Boolean(board), staleTime: 60_000, refetchInterval: 60_000, retry: false, placeholderData: keepPreviousData,
  })
  if (optionsTide.data?.underlyers.length) knownUnderlyers.current = optionsTide.data.underlyers
  // Nov 30 (user): SPY / QQQ only - the intraday band and the same-day call and put under the Options tide.
  const indexBand = useIndexBand(optionsTide.data?.underlyer ?? optionUnderlyer)

  usePublishPageContext({
    // Nov 26 (user review): the page's lens (strength against SPY / QQQ) and its sections, in order.
    eyebrow: 'Market · relative strength',
    title: 'Market Conditions',
    detail: 'Each sector and tracked stock against SPY or QQQ: today’s tide, the trend over 1M to 1Y, sector rotation, breadth, and seasonality by month and weekday.',
    status: [{ label: 'Session', value: board?.session ?? 'Unavailable' }],
  })

  if (query.isLoading) return <div className="options-flow-page"><div className="flow-state"><Database size={20} /><div><strong>Loading market conditions</strong><span>Reading the stored daily and monthly bars of the tracked tickers.</span></div></div></div>
  if (!board) return <div className="options-flow-page"><div className="flow-state flow-state--warning" role="alert"><AlertTriangle size={20} /><div><strong>Market Conditions unavailable</strong>
    <span>{query.error instanceof Error ? query.error.message : 'The stored market board could not be read.'}</span>
    <button type="button" className="ov-link" onClick={() => void query.refetch()}>Try again</button></div></div></div>
  if (!focus) return <div className="options-flow-page"><div className="flow-state" role="status"><Database size={20} /><div><strong>Awaiting the first market snapshot</strong><span>No tracked ticker has been published yet.</span></div></div></div>

  const sessions = Number(range)
  const rangeLabel = RANGES.find(item => item.value === range)?.label ?? ''
  const labels = board.calendar.slice(-(sessions + 1))
  const other = benchmarks.filter(name => name !== focus.key)
  const lines = [focus, ...other.map(name => byKey.get(name)).filter((item): item is MarketBoardInstrument => Boolean(item))]
    .map(item => ({ key: item.key, name: nameOf(item).replace(/^IT - /, ''), color: colorOf(item.key), values: indexed(item.series, sessions) }))
  const against = focus.key === benchmark ? benchmarks.find(name => name !== benchmark) ?? benchmark : benchmark
  const spreadValues = spread(lines[0].values, indexed(byKey.get(against)?.series, sessions))
  const read = boardRead(board, benchmark, sectors)
  const breadth = board.breadth
  const stocks = instruments.filter(item => item.kind === 'STOCK' && (stockScope === 'all' || item.sector_key === focus.sector_key))
  const sortValue = (item: MarketBoardInstrument): number | string | null => stockSort === 'ticker' ? item.key
    : stockSort === 'return1' ? item.return1 : stockSort === 'r5' ? item.relative?.[benchmark]?.['5'] ?? null
      : stockSort === 'r20' ? item.relative?.[benchmark]?.['20'] ?? null : stockSort === 'r60' ? item.relative?.[benchmark]?.['60'] ?? null
        : stockSort === 'beta' ? item.statistics?.[benchmark]?.beta ?? null : stockSort === 'correlation' ? item.statistics?.[benchmark]?.correlation ?? null
          : stockSort === 'volatility' ? item.volatility20 ?? null : stockSort === 'volume' ? item.relative_volume ?? null : item.range252?.position ?? null
  const sortedStocks = [...stocks].sort((left, right) => {
    const first = sortValue(left)
    const second = sortValue(right)
    if (first == null || second == null) return first == null && second == null ? left.key.localeCompare(right.key) : first == null ? 1 : -1
    const order = typeof first === 'string' ? first.localeCompare(second as string) : first - (second as number)
    return (descending ? -order : order) || left.key.localeCompare(right.key)
  })
  const sortHeader = (key: StockSort, label: string, title?: string) => (
    <th scope="col" aria-sort={stockSort === key ? (descending ? 'descending' : 'ascending') : undefined} title={title}>
      <button type="button" className={`flow-sort${stockSort === key ? ' is-active' : ''}`} onClick={() => { if (stockSort === key) setDescending(!descending); else { setStockSort(key); setDescending(key !== 'ticker') } }}>
        {label}{stockSort === key ? (descending ? ' ↓' : ' ↑') : ''}</button>
    </th>
  )
  const dayEnd = scaleEnd(choices.map(item => item.return1).filter(isNumber), 1)
  const relativeEnd = (horizon: string) => scaleEnd(choices.map(item => item.relative?.[benchmark]?.[horizon]).filter(isNumber), 1)
  const stockEnd = (horizon: string) => scaleEnd(stocks.map(item => item.relative?.[benchmark]?.[horizon]).filter(isNumber))
  const heatSource = heatRows === 'market' ? instruments.filter(item => item.kind === 'BENCHMARK' || item.kind === 'SECTOR_ETF') : instruments.filter(item => item.kind === 'STOCK')
  const season = seasonTicker ? board.seasonality[seasonTicker] : undefined
  const weekdays = seasonTicker ? board.weekdays[seasonTicker] : undefined
  const weekdayEnd = scaleEnd((weekdays ?? []).map(row => row.average).filter(isNumber), 1)
  // A few buttons (the yardsticks, small caps, the focus and the one shown); every other underlying is in a list.
  const optionNames = optionsTide.data?.underlyers ?? []
  const optionQuick = [...new Set([...benchmarks, ...broad.map(item => item.key), tideTicker, optionsTide.data?.underlyer ?? optionUnderlyer])].filter(name => optionNames.includes(name))
  const optionRest = optionNames.filter(name => !optionQuick.includes(name))
  const tideLoading = intraday.some(result => result.isLoading)
  const missing = Object.keys(board.unavailable)
  const focusName = nameOf(focus).replace(/^IT - /, '')

  return (
    <div className="options-flow-page ov-page mb-page">
      {/* Nov 26 (user): the summary is the page's banner; the data facts below it came from the old data-stamp strip,
          which was removed because its "Session ... prices as of" line repeated the page header. */}
      <section className={`ov-brief${board.stale ? ' is-stale' : ''}`} aria-label="Market summary">
        <Radio size={15} aria-hidden="true" />
        <div className="ov-brief__text">
          <p>
            {board.stale && <span className="ov-brief__stale">Not current (expected {formatSession(board.expected_session)}). </span>}
            {read.market && <><strong>{benchmark} {formatPercent(read.market.return1)}</strong> on {formatSession(board.session)}, {formatPercent(read.market.returns?.['20'])} over 20 sessions. </>}
            {breadth && breadth.sma50.evaluated > 0 && <>{breadth.advancing} of {breadth.stocks} tracked stocks are up; {formatShare(breadth.sma50.above / breadth.sma50.evaluated)} sit above their 50-day average. </>}
            {read.strongest && <>Strongest against {benchmark} over 20 sessions: <strong>{nameOf(read.strongest)}</strong> ({formatPoints(read.strongest.relative?.[benchmark]?.['20'], 1)}){read.weakest && <>; weakest: <strong>{nameOf(read.weakest)}</strong> ({formatPoints(read.weakest.relative?.[benchmark]?.['20'], 1)})</>}. </>}
            <span>Observation, not a trade signal.</span>
          </p>
          <small className="ov-brief__facts">
            {instruments.filter(item => item.ticker).length} tracked tickers · {board.daily_sessions} stored daily sessions{board.bar_date ? ` through ${formatSession(board.bar_date)}, plus today's live price` : ''} · seasonality from stored monthly bars{season?.first_month ? ` since ${season.first_month}` : ''}
            {missing.length > 0 && ` · no daily history: ${missing.join(', ')}`}
            {board.unclassified.length > 0 && ` · not in a sector (other ETFs, or stocks with no sector mapping): ${board.unclassified.join(', ')}`}
          </small>
        </div>
      </section>

      <section className="ov-command" aria-label="Market Conditions controls">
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
        <Segmented label="Measure against" value={benchmark} onChange={value => setParam('bench', value)} options={benchmarks.map(name => ({ value: name, label: name }))} />
        <Segmented label="Range" value={range} onChange={value => setParam('range', value)}
          options={RANGES.map(item => ({ ...item, disabled: board.calendar.length <= Number(item.value), title: board.calendar.length <= Number(item.value) ? 'Not enough stored daily sessions' : undefined }))} />
      </section>

      {query.isError && <div className="flow-state flow-state--warning" role="status"><AlertTriangle size={20} /><div><strong>Latest read failed</strong><span>Showing the last board that loaded ({formatSession(board.session)}).</span></div></div>}

      <section className="flow-summary ov-summary" aria-label="Market summary tiles">
        {/* Nov 26 (user): the SPY, QQQ and IWM tiles repeated the Market Board (the summary above still names the
            yardstick's move); in their place, three reads of the tracked stocks no other page totals. Each links to
            All Tickers with that filter on. */}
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
        <div><span>Breadth · tracked stocks</span><strong>{breadth ? `${breadth.advancing} up / ${breadth.declining} down` : '—'}</strong>
          <small>{breadth ? `${breadth.near_high} within ${formatShare(breadth.near_extreme_fraction)} of a 52-week high, ${breadth.near_low} of a low` : 'No tracked stocks'}</small></div>
        <div><span>Above moving average</span><strong>{breadth?.sma50.evaluated ? formatShare(breadth.sma50.above / breadth.sma50.evaluated) : '—'}</strong>
          <small>50-day · 20-day {breadth?.sma20.evaluated ? formatShare(breadth.sma20.above / breadth.sma20.evaluated) : '—'} · 200-day {breadth?.sma200.evaluated ? formatShare(breadth.sma200.above / breadth.sma200.evaluated) : '—'}</small></div>
        <div><span>{focusName} vs {against}</span><strong className={polarity(focus.relative?.[against]?.['20'])}>{formatPoints(focus.relative?.[against]?.['20'], 1)}</strong>
          <small>20 sessions · {STATE_LABELS[focus.rotation?.[against]?.state ?? ''] ?? 'rotation unavailable'}</small></div>
      </section>

      <div className="mb-grid">
        <Section icon={<Waves size={17} />} title={`Market tide · ${tideTicker}${tide.session ? ` · ${formatSession(tide.session)}` : ''}`}
          detail={`5-minute bars · change from ${tide.baseline === 'PRIOR_CLOSE' ? 'the prior close' : 'the session open'}${tideTicker !== focus.key ? ` · ${focusName} is shown by ${tideTicker}` : ''}`}>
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
          aside={optionNames.length > 1 ? <div className="ov-section__tools"><Segmented label="Underlying" value={optionsTide.data?.underlyer ?? optionUnderlyer} onChange={setOptionChoice}
            options={optionQuick.map(name => ({ value: name, label: name }))} />
            {optionRest.length > 0 && <label className="ov-control ov-control--select"><span>Other</span>
              <select aria-label="Other options underlyings" value="" onChange={event => { if (event.target.value) setOptionChoice(event.target.value) }}>
                <option value="">{optionRest.length} more…</option>{optionRest.map(name => <option key={name} value={name}>{name}</option>)}
              </select></label>}</div> : undefined}>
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

      <div className="mb-grid">
        <Section icon={<LineChart size={17} />} title={`${focusName} against ${other.join(' and ') || benchmark}`}
          detail={`Change since ${labels.length ? formatSession(labels[0]) : '—'} · ${rangeLabel} · daily closes, split-adjusted, dividends excluded`}>
          <TimeChart labels={labels} tick={label => formatSession(label)} describe={label => formatSession(label, true)}
            ariaLabel={`${focusName}, ${other.join(' and ')} change over ${rangeLabel}, and ${focusName} minus ${against}`}
            panels={[
              { key: 'indexed', title: `Change over ${rangeLabel}`, height: 170, format: value => formatPercent(value, 1), zero: true, lines },
              { key: 'spread', title: `${focusName} minus ${against} (pp)`, height: 84, format: value => formatPoints(value, 1).replace(' pp', ''),
                bars: { name: `${focusName} − ${against}`, values: spreadValues } },
            ]} />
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

      <Section icon={<Layers size={17} />} title="Sector board" detail={`${sectorView === 'etfs' ? 'Sector ETFs' : 'Equal-weight average of each sector’s tracked stocks'}${broad.length ? ` and ${broad.map(item => item.key).join(', ')}` : ''} · ranked by 20 sessions vs ${benchmark} · select a row to focus`}>
          <div className="flow-table-wrap">
            <table className="flow-table mb-table">
              <thead><tr><th scope="col">Sector</th><th scope="col">Today</th><th scope="col">5 vs {benchmark}</th><th scope="col">20 vs {benchmark}</th><th scope="col">60 vs {benchmark}</th>
                <th scope="col">{sectorView === 'etfs' ? '52-week range' : 'Stocks up'}</th><th scope="col">Rotation</th></tr></thead>
              <tbody>{[...choices].sort((left, right) => (right.relative?.[benchmark]?.['20'] ?? -Infinity) - (left.relative?.[benchmark]?.['20'] ?? -Infinity)).map(item => (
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

        <Section icon={<ListOrdered size={17} />} title={`Stocks against ${benchmark}`}
          detail={`${sortedStocks.length} stocks${stockScope === 'sector' && focus.sector ? ` in ${focus.sector}` : ''} · returns minus ${benchmark}'s, in percentage points · beta and correlation over ${board.definitions.statistics_window} sessions`}
          aside={<Segmented label="Show" value={stockScope} onChange={setStockScope} options={[{ value: 'all', label: 'All' },
            { value: 'sector', label: focus.sector ? focus.sector.replace(/^IT - /, '') : 'Focus sector', disabled: !focus.sector_key, title: focus.sector_key ? undefined : 'Focus a stock or a sector of tracked stocks first' }]} />}>
          <div className="flow-table-wrap mb-stock-wrap">
            <table className="flow-table mb-table mb-table--stocks">
              <thead><tr>{sortHeader('ticker', 'Stock')}{sortHeader('return1', 'Today')}{sortHeader('r5', `5 vs ${benchmark}`)}{sortHeader('r20', `20 vs ${benchmark}`)}{sortHeader('r60', `60 vs ${benchmark}`)}
                {sortHeader('beta', 'Beta')}{sortHeader('correlation', 'Corr')}{sortHeader('volatility', 'Vol', 'Annualised volatility of 20 daily returns')}
                {sortHeader('volume', 'Rel vol', 'Volume against its average')}{sortHeader('range', '52w', 'Position in the 52-week range')}<th scope="col">Rotation</th></tr></thead>
              <tbody>{sortedStocks.map(item => (
                <tr key={item.key} className={item.key === focus.key ? 'is-selected' : ''}>
                  <td><span className="mb-stock"><Link to={`/ticker/${item.key}`}>{item.key}</Link>
                    <button type="button" className="ov-link" onClick={() => setFocus(item.key)} aria-label={`Focus the page on ${item.key}`}>focus</button></span>
                    <small>{item.sector?.replace(/^IT - /, '')}</small></td>
                  <td className={polarity(item.return1)}>{formatPercent(item.return1)}</td>
                  <td className={polarity(item.relative?.[benchmark]?.['5'])}>{formatPoints(item.relative?.[benchmark]?.['5'], 1).replace(' pp', '')}</td>
                  <td><Diverging value={item.relative?.[benchmark]?.['20']} end={stockEnd('20')} points /></td>
                  <td className={polarity(item.relative?.[benchmark]?.['60'])}>{formatPoints(item.relative?.[benchmark]?.['60'], 1).replace(' pp', '')}</td>
                  <td>{item.statistics?.[benchmark]?.beta?.toFixed(2) ?? '—'}</td>
                  <td>{item.statistics?.[benchmark]?.correlation?.toFixed(2) ?? '—'}</td>
                  <td>{formatShare(item.volatility20)}</td>
                  <td>{isNumber(item.relative_volume) ? `${item.relative_volume.toFixed(2)}×` : '—'}</td>
                  <td><Range52 item={item} /></td>
                  <td className="mb-state">{STATE_LABELS[item.rotation?.[benchmark]?.state ?? ''] ?? '—'}</td>
                </tr>
              ))}</tbody>
            </table>
          </div>
          {!sortedStocks.length && <p className="ov-empty">No tracked stocks in this view.</p>}
        </Section>
      </div>

      <section className="flow-section ov-notes" role="note" aria-label="How to read this page">
        <header className="flow-section__header"><div><Info size={17} /><div><h2>How to read this page</h2><p>Definitions, coverage and limits</p></div></div></header>
        <ul>
          <li><strong>Research observation, not a trade signal.</strong> Nothing on this page places, suggests or ranks an order.</li>
          <li><strong>Coverage is the tracked universe</strong> ({instruments.filter(item => item.ticker).length} tickers), not the whole market. Breadth counts its {breadth?.stocks ?? 0} stocks only. Sector ETFs shown are the ones tracked: {etfSectors.map(item => item.key).join(', ') || 'none'}.</li>
          <li><strong>Sector focus</strong> picks the sector the charts follow. SPY and QQQ are the yardsticks and are always drawn; “Measure against” picks which one the numbers use. {broad.map(item => item.key).join(', ') || 'A broad ETF'} is a reference row in the sector board and rotation map; select it there, or “focus” in the stocks table, to chart it instead.</li>
          <li><strong>“vs {benchmark}”</strong> is a return minus {benchmark}’s return over the same sessions, in percentage points (pp). +2 pp can mean both fell and this fell less.</li>
          <li><strong>Rotation</strong> places each row by its {board.definitions.rotation_window}-session strength against {benchmark} (across) and how that strength changed over {board.definitions.rotation_step} sessions (up). It is this page’s own two-number reading, not a licensed relative-rotation measure.</li>
          <li><strong>Sectors are the tracked sector ETFs.</strong> A sector without a tracked ETF is not shown; the stocks table still lists its stocks, grouped by a sector mapped from their SIC code.</li>
          <li><strong>Seasonality</strong> uses the stored monthly bars{season?.first_month ? ` (since ${season.first_month})` : ''}: about five observations per month. Read the up-years count with the average; five years do not make a pattern reliable.</li>
          <li><strong>Prices</strong> are split-adjusted closes without dividends; today’s value is the latest published 5-minute window while the session runs.</li>
          <li><strong>Options tide</strong> sums premium traded at or above the ask minus at or below the bid, for calls and for puts, from the stored prints: those that passed the stream’s size or premium filter, on the streamed contracts of the options underlyings. It is not a whole-market total and will read smaller than vendor figures.</li>
          <li><strong>Not on this page:</strong> a sentiment gauge; its inputs (volatility index, credit, whole-market breadth) are not stored.</li>
        </ul>
      </section>
    </div>
  )
}
