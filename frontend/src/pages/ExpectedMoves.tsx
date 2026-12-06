import { useEffect, useRef, useState, type PointerEvent } from 'react'
import { useQuery } from '@tanstack/react-query'
import { getExpectedMoves, type ExpectedMovePeriod, type ExpectedMovesRead } from '../services/api'
import { BAND_REASONS, PERIOD_LABELS, bandRecord, bandSegments, currentBands, formatMove } from './expectedMovesModel'
import { formatSession, niceTicks } from './marketBoardModel'

/** Dec 5 (user): SPY / QQQ daily candles with the options-implied range of each session, week and month, set at the
    close before it (the at-the-money straddle of the expiry that ends the period). Context, not a signal. */
export const EXPECTED_MOVE_NAMES = ['SPY', 'QQQ', 'IWM'] as const

const STYLE: Record<ExpectedMovePeriod, { color: string; dash?: string; width: number }> = {
  daily: { color: 'var(--tm-muted)', dash: '2 3', width: 1.25 },
  weekly: { color: 'var(--mb-focus)', width: 2 },
  monthly: { color: 'var(--tm-accent)', dash: '7 4', width: 2 },
}

export function useExpectedMoves(underlyer: string) {
  return useQuery({
    queryKey: ['expected-moves', underlyer], queryFn: () => getExpectedMoves(underlyer),
    staleTime: 300_000, retry: false,
  })
}

function useWidth() {
  const ref = useRef<HTMLDivElement | null>(null)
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

const price = (value: number | null | undefined) => (value == null ? '—' : value.toFixed(2))

export function ExpectedMovesLegend({ periods }: { periods: ExpectedMovePeriod[] }) {
  return (
    <div className="mb-em-legend" aria-label="Legend">
      <span><i className="mb-em-candle mb-em-candle--up" />Up session</span>
      <span><i className="mb-em-candle mb-em-candle--down" />Down session</span>
      {periods.map(period => (
        <span key={period}>
          <svg width="22" height="8" aria-hidden="true"><line x1="0" x2="22" y1="4" y2="4" style={{ stroke: STYLE[period].color, strokeWidth: STYLE[period].width, strokeDasharray: STYLE[period].dash }} /></svg>
          {PERIOD_LABELS[period]} range
        </span>
      ))}
    </div>
  )
}

export function ExpectedMovesChart({ read, sessions: count, periods }: { read: ExpectedMovesRead; sessions: number; periods: ExpectedMovePeriod[] }) {
  const [ref, width] = useWidth()
  const [hover, setHover] = useState<number | null>(null)
  const bars = read.bars.slice(-count)
  const sessions = bars.map(bar => bar.session)
  const segments = bandSegments(read, sessions, periods)
  const slots = sessions.length + 1  // the last slot is the next session
  const left = 52, right = 16, top = 22, plotHeight = 300
  const plot = Math.max(10, width - left - right)
  const slot = plot / Math.max(1, slots)
  const x = (index: number) => left + (index + 0.5) * slot
  const values = [...bars.flatMap(bar => [bar.high, bar.low]),
    ...segments.flatMap(segment => [segment.band.upper as number, segment.band.lower as number])]
  let low = values.length ? Math.min(...values) : 0
  let high = values.length ? Math.max(...values) : 1
  const pad = (high - low) * 0.06 || 1
  low -= pad; high += pad
  const y = (value: number) => top + (high - value) / (high - low) * plotHeight
  const height = top + plotHeight + 22
  const candle = Math.max(1, Math.min(14, slot * 0.62))
  const step = Math.max(1, Math.ceil(slots / Math.max(2, Math.floor(plot / 84))))
  const move = (event: PointerEvent<SVGRectElement>) => {
    const box = event.currentTarget.getBoundingClientRect()
    setHover(Math.max(0, Math.min(slots - 1, Math.floor((event.clientX - box.left) / box.width * slots))))
  }
  const covering = hover == null ? [] : segments.filter(segment => segment.from <= hover && hover <= segment.to)
  const hoverBar = hover != null && hover < bars.length ? bars[hover] : null
  return (
    <div className="ov-chart mb-chart" ref={ref}>
      {width > 0 && <svg width={width} height={height} role="img"
        aria-label={`${read.underlyer} daily candles with the ${periods.map(period => PERIOD_LABELS[period].toLowerCase()).join(', ')} options-implied ranges over the last ${bars.length} sessions`}>
        {niceTicks(low, high, 5).map(value => (
          <g key={value} className="ov-axis">
            <line x1={left} x2={left + plot} y1={y(value)} y2={y(value)} />
            <text x={left - 6} y={y(value) + 3} textAnchor="end">{value.toFixed(0)}</text>
          </g>
        ))}
        <rect className="mb-em-next" x={left + (slots - 1) * slot} y={top} width={slot} height={plotHeight} />
        {segments.map(segment => {
          const style = STYLE[segment.period]
          const x1 = left + segment.from * slot + 1, x2 = left + (segment.to + 1) * slot - 1
          const key = `${segment.period}-${segment.band.anchor_session}`
          return (
            <g key={key} className={segment.current ? 'mb-em-band mb-em-band--current' : 'mb-em-band'}>
              {[segment.band.upper as number, segment.band.lower as number].map(level => (
                <line key={level} x1={x1} x2={x2} y1={y(level)} y2={y(level)}
                  style={{ stroke: style.color, strokeWidth: style.width, strokeDasharray: style.dash }} />
              ))}
              {segment.period !== 'daily' && x2 - x1 > 34 && (
                <text className="mb-em-label" x={(x1 + x2) / 2} y={y(segment.band.upper as number) - 5} textAnchor="middle">
                  ±{segment.band.move?.toFixed(2)}
                </text>
              )}
            </g>
          )
        })}
        {bars.map((bar, index) => {
          const up = bar.close >= bar.open
          const bodyTop = y(Math.max(bar.open, bar.close))
          return (
            <g key={bar.session} className={up ? 'mb-em-bar mb-em-bar--up' : 'mb-em-bar mb-em-bar--down'}>
              <line x1={x(index)} x2={x(index)} y1={y(bar.high)} y2={y(bar.low)} />
              <rect x={x(index) - candle / 2} width={candle} y={bodyTop} height={Math.max(1, y(Math.min(bar.open, bar.close)) - bodyTop)} rx={1} />
            </g>
          )
        })}
        {sessions.map((session, index) => index % step === 0 && (
          <text key={session} className="ov-axis-label" x={x(index)} y={height - 4} textAnchor="middle">{formatSession(session)}</text>
        ))}
        <text className="ov-axis-label" x={x(slots - 1)} y={height - 4} textAnchor="middle">Next</text>
        {hover != null && <line className="mb-crosshair" x1={x(hover)} x2={x(hover)} y1={top} y2={top + plotHeight} />}
        <rect className="ov-hit" x={left} y={0} width={plot} height={height - 16} onPointerMove={move} onPointerLeave={() => setHover(null)} />
      </svg>}
      {hover != null && (
        <div className="ov-tooltip mb-tooltip mb-em-tooltip" style={{ left: Math.max(0, Math.min(width - 250, x(hover) + 14)), top: 8 }}>
          <strong>{hoverBar ? formatSession(hoverBar.session, true) : 'Next session'}</strong>
          {hoverBar && <span>Open · close<b>{price(hoverBar.open)} · {price(hoverBar.close)}</b></span>}
          {hoverBar && <span>High · low<b>{price(hoverBar.high)} · {price(hoverBar.low)}</b></span>}
          {covering.map(segment => (
            <span key={segment.period}>{PERIOD_LABELS[segment.period]} {formatMove(segment.band)}
              <b>{price(segment.band.lower)} – {price(segment.band.upper)}</b></span>
          ))}
          {!covering.length && <span>No range captured for this session</span>}
        </div>
      )}
    </div>
  )
}

/** The bands in force and how the completed ones ended: the table view of the chart. */
export function ExpectedMovesTable({ read }: { read: ExpectedMovesRead }) {
  const current = currentBands(read)
  return (
    <div className="flow-table-wrap">
      <table className="flow-table mb-table">
        <thead><tr>
          <th scope="col">Range</th><th scope="col">Covers</th><th scope="col">Set at close</th><th scope="col">Expected move</th>
          <th scope="col">Lower</th><th scope="col">Upper</th><th scope="col">Straddle</th>
          <th scope="col" title="Completed periods in the stored history that ended inside their range; how many touched an edge on the way">Ended inside</th>
        </tr></thead>
        <tbody>{current.map(({ period, band }) => {
          const record = bandRecord(read.bands[period])
          return (
            <tr key={period}>
              <td><strong>{PERIOD_LABELS[period]}</strong></td>
              <td>{band.start === band.end ? formatSession(band.start) : `${formatSession(band.start)} – ${formatSession(band.end)}`}</td>
              <td>{price(band.close)}<small>{formatSession(band.anchor_session)}</small></td>
              <td><strong>{formatMove(band)}</strong>{band.wide && <small>wide quote</small>}</td>
              <td>{price(band.lower)}</td>
              <td>{price(band.upper)}</td>
              <td>{band.strike == null ? <small>{BAND_REASONS[band.reason ?? ''] ?? band.reason ?? '—'}</small>
                : <>{band.strike.toFixed(0)} strike<small>expires {band.expiry ? formatSession(band.expiry) : '—'}</small></>}</td>
              <td>{record.periods ? `${record.inside} of ${record.periods}` : '—'}<small>{record.periods ? `${record.touched} touched an edge` : 'none completed yet'}</small></td>
            </tr>
          )
        })}</tbody>
      </table>
    </div>
  )
}
