import { useMemo, useState, type CSSProperties, type ReactNode } from 'react'
import { keepPreviousData, useQueries, useQuery } from '@tanstack/react-query'
import { Link } from 'react-router-dom'
import { Activity, AlertTriangle, BellRing, Database, Layers, ListOrdered, Radar, Radio, Target } from 'lucide-react'
import {
  fetchMarketNotificationWindow, getMarketBoard, getOptionDetectorAlerts, getOptionDetectorDatasets, getOptionExposureLevels, getOptionsTide, scanChartPatterns,
  type MarketBoardInstrument, type OptionExposureLevels, type OptionsTideRead,
} from '../services/api'
import { getAlertView } from '../services/stockDiscovery'
import { usePortalIdentity } from '../services/portalIdentity'
import { usePublishPageContext } from '../layout/pageContext'
import {
  formatDollars, formatPercent, formatPoints, formatPrice, formatSession, formatShare, isNumber, marketHoursText, polarity, scaleEnd,
  tickerBreakdown,
} from './marketBoardModel'
import { INDEX_BAND_NOTE, IndexBandCells, useIndexBand } from './IndexBand'
import { patternTickerPath } from './patternWatchNavigation'
import './OptionsFlowPage.css'
import './OptionsOverviewPage.css'
import './MarketConditionsPage.css'
import './DashboardNext.css'

const PULSE = ['SPY', 'QQQ', 'IWM']
const POSITIONING = ['SPY', 'QQQ']
const LIST_ROWS = 8
const eastern = new Intl.DateTimeFormat('en-US', { timeZone: 'America/New_York', hour: 'numeric', minute: '2-digit' })
const formatTime = (value: string | null | undefined) => (value ? `${eastern.format(new Date(value))} ET` : '—')
const words = (value: string | null | undefined) => (value ?? '').toLowerCase().replace(/_/g, ' ').replace(/^./, first => first.toUpperCase())
const strike = (value: string | number | null | undefined) => (value == null ? '—' : Number(value).toLocaleString('en-US', { maximumFractionDigits: 2 }))

function Section({ icon, title, detail, aside, children }: { icon: ReactNode; title: string; detail: string; aside?: ReactNode; children: ReactNode }) {
  return (
    <section className="flow-section ov-section mb-section">
      <header className="flow-section__header"><div>{icon}<div><h2>{title}</h2><p>{detail}</p></div></div>{aside}</header>
      {children}
    </section>
  )
}

const More = ({ to, children }: { to: string; children: ReactNode }) => <Link className="db-more" to={to}>{children} →</Link>

/** A small line of values with a dot at the last one; `zero` draws a baseline at 0. Lines are named by `label`. */
function Spark({ series, label, width = 132, height = 34, zero = false }: {
  series: Array<{ values: Array<number | null>; color: string }>; label: string; width?: number; height?: number; zero?: boolean
}) {
  const all = series.flatMap(line => line.values).filter(isNumber)
  if (all.length < 2) return <span className="mb-faint">—</span>
  let low = Math.min(...all, ...(zero ? [0] : []))
  let high = Math.max(...all, ...(zero ? [0] : []))
  if (high === low) { high += 1; low -= 1 }
  const count = Math.max(...series.map(line => line.values.length))
  const x = (index: number) => 3 + index / Math.max(1, count - 1) * (width - 6)
  const y = (value: number) => 3 + (high - value) / (high - low) * (height - 6)
  return (
    <svg className="db-spark" width={width} height={height} role="img" aria-label={label}>
      {zero && <line className="db-spark__zero" x1={0} x2={width} y1={y(0)} y2={y(0)} />}
      {series.map((line, at) => {
        let path = ''
        let last = -1
        line.values.forEach((value, index) => {
          if (!isNumber(value)) return
          path += `${last < 0 ? 'M' : 'L'}${x(index).toFixed(1)},${y(value).toFixed(1)}`
          last = index
        })
        return <g key={at}><path d={path} style={{ stroke: line.color }} />
          {last >= 0 && <circle cx={x(last)} cy={y(line.values[last] as number)} r={2.5} style={{ fill: line.color }} />}</g>
      })}
    </svg>
  )
}

function Bar({ value, end }: { value: number | null | undefined; end: number }) {
  const share = isNumber(value) && end > 0 ? Math.min(1, Math.abs(value) / end) * 50 : 0
  return (
    <span className="mb-diverging">
      <span className="mb-diverging__track" aria-hidden="true">
        <i className={isNumber(value) && value < 0 ? 'mb-diverging__bar mb-diverging__bar--down' : 'mb-diverging__bar'}
          style={isNumber(value) && value < 0 ? { right: '50%', width: `${share}%` } : { left: '50%', width: `${share}%` }} />
      </span>
      <b className={polarity(value)}>{formatPercent(value)}</b>
    </span>
  )
}

const Side = ({ direction }: { direction: number }) =>
  <span className={`db-side ${direction > 0 ? 'mb-up' : direction < 0 ? 'mb-down' : ''}`}>{direction > 0 ? '▲ Long' : direction < 0 ? '▼ Short' : 'Neutral'}</span>

function Positioning({ underlyer, exposure, tide }: { underlyer: string; exposure?: OptionExposureLevels; tide?: OptionsTideRead }) {
  const levels = exposure?.available ? exposure.levels : undefined
  const spot = exposure?.spot ? Number(exposure.spot) : null
  const regime = levels?.regime_at_spot === 'POSITIVE_GAMMA' ? 'Positive gamma' : levels?.regime_at_spot === 'NEGATIVE_GAMMA' ? 'Negative gamma' : 'Undetermined'
  const band = useIndexBand(underlyer)
  return (
    <div className="db-position">
      <header><Link to={`/options/overview?underlyer=${underlyer}`}>{underlyer}</Link><span>{spot ? `spot ${strike(spot)}` : 'no chain capture'}</span></header>
      <dl>
        <div><dt>Gamma at spot</dt><dd>{levels ? regime : '—'}<small>{levels?.regime_at_spot === 'POSITIVE_GAMMA' ? 'hedging leans against moves' : levels?.regime_at_spot === 'NEGATIVE_GAMMA' ? 'hedging follows moves' : ''}</small></dd></div>
        <div><dt>Flip</dt><dd>{strike(levels?.flip_spot)}<small>{formatPercent(levels?.flip_distance_to_spot_fraction)} from spot</small></dd></div>
        <div><dt>Call wall</dt><dd>{strike(levels?.call_wall?.strike)}<small>{formatPercent(levels?.call_wall?.distance_to_spot_fraction)}</small></dd></div>
        <div><dt>Put wall</dt><dd>{strike(levels?.put_wall?.strike)}<small>{formatPercent(levels?.put_wall?.distance_to_spot_fraction)}</small></dd></div>
      </dl>
      <dl className="db-position__band" title={INDEX_BAND_NOTE}><IndexBandCells band={band.data} /></dl>
      <div className="db-position__tide">
        <div><span>Options tide, running net premium</span>
          <b><i className="db-dot" style={{ background: 'var(--flow-call)' }} />Calls {formatDollars(tide?.totals?.call_net_premium)}</b>
          <b><i className="db-dot" style={{ background: 'var(--flow-put)' }} />Puts {formatDollars(tide?.totals?.put_net_premium)}</b></div>
        {tide?.available ? <Spark width={220} height={54} zero label={`${underlyer} running net call and put premium`} series={[
          { values: tide.buckets.map(bucket => bucket.cumulative_call_net_premium), color: 'var(--flow-call)' },
          { values: tide.buckets.map(bucket => bucket.cumulative_put_net_premium), color: 'var(--flow-put)' }]} />
          : <span className="mb-faint">No stored prints yet</span>}
      </div>
    </div>
  )
}

// Nov 30 2026 (user: "at times stock or option alerts fail to load"): one slow or failed read right after a publication
// (14:39 cold caches, an API restart) showed "could not be read" until the next poll, and the option datasets read had no
// poll at all, so its error stayed until a reload. Reads retry twice (2 s, 4 s) and the datasets read polls until it
// has an answer; lists keep the last good rows when a later poll fails (react-query keeps `data` on a failed refetch).
const TRANSIENT_RETRY = { retry: 2, retryDelay: (attempt: number) => Math.min(2_000 * 2 ** attempt, 10_000) } as const

export default function DashboardNext() {
  const identity = usePortalIdentity()
  const [moverView, setMoverView] = useState<'gainers' | 'losers' | 'volume'>('gainers')
  const boardQuery = useQuery({ queryKey: ['market-board'], queryFn: getMarketBoard, staleTime: 60_000, placeholderData: keepPreviousData })
  const board = boardQuery.data
  const stockAlerts = useQuery({ queryKey: ['dashboard-stock-alerts'], queryFn: () => getAlertView({ view: 'latest', offset: 0, limit: LIST_ROWS }), ...TRANSIENT_RETRY })
  const datasets = useQuery({
    queryKey: ['option-detector-datasets'], queryFn: getOptionDetectorDatasets, staleTime: 300_000, ...TRANSIENT_RETRY,
  })
  const dataset = datasets.data?.available ? datasets.data.data?.default_dataset_id ?? '' : ''
  const optionAlerts = useQuery({
    queryKey: ['dashboard-option-alerts', dataset], queryFn: () => getOptionDetectorAlerts({ dataset_id: dataset, scope: 'LATEST', limit: LIST_ROWS }),
    enabled: Boolean(dataset), ...TRANSIENT_RETRY,
  })
  const patterns = useQuery({ queryKey: ['dashboard-patterns'], queryFn: () => scanChartPatterns('1d'), staleTime: 300_000, ...TRANSIENT_RETRY })
  const exposures = useQueries({ queries: POSITIONING.map(underlyer => ({
    queryKey: ['dashboard-exposure', underlyer], queryFn: () => getOptionExposureLevels(underlyer),
    staleTime: 300_000, ...TRANSIENT_RETRY,
  })) })
  const tides = useQueries({ queries: POSITIONING.map(underlyer => ({
    queryKey: ['options-tide', underlyer], queryFn: () => getOptionsTide(underlyer), staleTime: 60_000, ...TRANSIENT_RETRY,
  })) })
  // Nov 26 (user): today's exchange hours for the status strip; the same query (key, reader, timing) as the header's
  // `useMarketSessionClose`, so it adds no request.
  const marketHours = useQuery({
    queryKey: ['market-session-close'], queryFn: fetchMarketNotificationWindow, staleTime: 5 * 60_000, refetchInterval: 10 * 60_000, retry: false,
  })

  const instruments = useMemo(() => board?.instruments ?? [], [board])
  const byKey = useMemo(() => new Map(instruments.map(item => [item.key, item])), [instruments])

  usePublishPageContext({
    // Nov 26 (user review): the page's sections in order; data currency is the status strip's job.
    eyebrow: 'Start here · today’s session',
    title: 'Market Board',
    detail: 'Today at a glance: indexes, sectors and breadth, the latest stock and option alerts, the day’s movers, setups at an edge, and dealer positioning for SPY and QQQ.',
    status: [{ label: 'Session', value: board?.session ?? 'Unavailable' }],
  })

  if (boardQuery.isLoading) return <div className="options-flow-page"><div className="flow-state"><Database size={20} /><div><strong>Loading the market board</strong><span>Reading the stored market board.</span></div></div></div>
  if (!board) return <div className="options-flow-page"><div className="flow-state flow-state--warning" role="alert"><AlertTriangle size={20} /><div><strong>Market Board unavailable</strong>
    <span>{boardQuery.error instanceof Error ? boardQuery.error.message : 'The stored market board could not be read.'}</span>
    <button type="button" className="ov-link" onClick={() => void boardQuery.refetch()}>Try again</button></div></div></div>

  const sectors = instruments.filter(item => item.kind === 'SECTOR_ETF')
  const sectorEnd = scaleEnd(sectors.map(item => item.return1).filter(isNumber), 1)
  const stocks = instruments.filter(item => item.kind === 'STOCK')
  const ranked = (pick: (item: MarketBoardInstrument) => number | null | undefined, descending: boolean) =>
    stocks.filter(item => isNumber(pick(item))).sort((left, right) => ((pick(right) as number) - (pick(left) as number)) * (descending ? 1 : -1)).slice(0, LIST_ROWS)
  const movers = moverView === 'gainers' ? ranked(item => item.return1, true) : moverView === 'losers' ? ranked(item => item.return1, false)
    : ranked(item => item.relative_volume, true)
  const moverEnd = scaleEnd(stocks.map(item => item.return1).filter(isNumber), 1)
  const breadth = board.breadth
  const stockRows = stockAlerts.data?.rows?.slice(0, LIST_ROWS) ?? []
  const optionReview = optionAlerts.data?.available ? optionAlerts.data.data : undefined
  const optionRows = optionReview?.rows?.slice(0, LIST_ROWS) ?? []
  const readiness = { AT_EDGE: 0, NEAR_EDGE: 1, FORMING: 2 } as const
  // Dec 5 (user): a setup opens the ticker chart with its pattern drawn, the same address Pattern Watch builds (pattern,
  // frame, channel and the publication's cohort and workspace snapshot), not the bare ticker page.
  const patternLink = (row: NonNullable<typeof patterns.data>['results'][number]) => {
    const publication = patterns.data?.publication
    const query = new URLSearchParams()
    if (publication) query.set('cohort_id', publication.cohort_id)
    return patternTickerPath({
      ticker: row.ticker, interval: row.interval ?? '1d', patternType: row.pattern.type, hasChannel: row.channel != null,
      snapshotId: publication?.workspaces.find(item => item.ticker === row.ticker)?.snapshot_id,
    }, query.toString())
  }
  const setups = [...(patterns.data?.results ?? [])].filter(row => row.pattern.readiness !== 'FORMING')
    .sort((left, right) => readiness[left.pattern.readiness] - readiness[right.pattern.readiness] || (left.pattern.edge_distance_atr ?? Infinity) - (right.pattern.edge_distance_atr ?? Infinity))
    .slice(0, LIST_ROWS)
  const part = (label: string, value: typeof identity extends null ? never : NonNullable<typeof identity>['equity'], extra?: string | null) => value
    ? <span><strong>{label}</strong> {words(value.status)}{value.cutoff ? ` · window ${formatTime(value.cutoff)}` : ''}{value.session_date !== board.session ? ` · session ${formatSession(value.session_date)}` : ''}{extra ? ` · ${extra}` : ''}</span>
    : <span><strong>{label}</strong> no publication</span>
  // Nov 26 (user): the strip's facts beside Equity / Options - the Options names (from the tide read the page already
  // makes), what the tracked tickers are, today's exchange hours, and any ticker without data.
  const optionNames = tides.map(result => result.data?.underlyers?.length ?? 0).find(count => count > 0)
  const tickers = tickerBreakdown(instruments)
  const hours = marketHoursText(marketHours.data, Date.now(), formatTime)
  const gaps = Object.keys(board.unavailable ?? {})

  return (
    <div className="options-flow-page ov-page mb-page db-page">
      {/* Nov 26 (user): the status strip without its old first line (session and "prices as of": the page header shows
          both); amber with a "Not current" line when the board is not the expected session's. */}
      <section className={`flow-command__context ov-stamp db-strip${board.stale ? ' is-stale' : ''}`} aria-label="Session status" role="status">
        <Radio size={15} />
        <span>
          {board.stale && <strong>Not current · expected {formatSession(board.expected_session, true)}</strong>}
          <span className="db-strip__parts">
            {identity
              ? <>{part('Equity', identity.equity)}{part('Options', identity.options, optionNames ? `${optionNames} names` : null)}</>
              : <span>Publication status is shown in the realtime portal.</span>}
            <span><strong>Tickers</strong> {tickers.total}{tickers.text ? `: ${tickers.text}` : ''}</span>
            {hours && <span><strong>Market</strong> {hours}</span>}
            {gaps.length > 0 && <span className="db-strip__gap"><strong>No data</strong> {gaps.join(', ')}</span>}
          </span>
        </span>
      </section>

      <section className="db-pulse" aria-label="Market pulse">
        {PULSE.map(ticker => {
          const item = byKey.get(ticker)
          return (
            <div className="db-pulse__card" key={ticker}>
              <div><span>{ticker}{item ? ` · ${item.label}` : ''}</span><strong>{formatPrice(item?.close)}</strong>
                <small>{item ? <><i className={polarity(item.return1)}>{formatPercent(item.return1)} today</i> · 20 sessions {formatPercent(item.returns?.['20'])}</> : 'Not tracked'}</small></div>
              <Spark label={`${ticker} last 60 daily closes`} series={[{ values: (item?.series ?? []).slice(-60), color: 'var(--tm-ink)' }]} />
            </div>
          )
        })}
        <div className="db-pulse__card db-pulse__card--breadth">
          <div><span>Breadth · tracked stocks</span><strong>{breadth ? `${breadth.advancing} up / ${breadth.declining} down` : '—'}</strong>
            <small>{breadth?.sma50.evaluated ? `${formatShare(breadth.sma50.above / breadth.sma50.evaluated)} above their 50-day average` : 'No tracked stocks'}</small></div>
          <Spark label="Share of tracked stocks above their 50-day average, last 60 sessions" series={[{ values: (breadth?.history ?? []).slice(-60).map(row => row.above_average50), color: 'var(--mb-focus)' }]} />
        </div>
      </section>

      <section className="db-heat" aria-label="Sector ETFs, change today">
        {[...sectors].sort((left, right) => (right.return1 ?? -Infinity) - (left.return1 ?? -Infinity)).map(item => {
          const strength = isNumber(item.return1) && sectorEnd > 0 ? Math.min(1, Math.abs(item.return1) / sectorEnd) : 0
          const style: CSSProperties = { background: `color-mix(in srgb, var(${(item.return1 ?? 0) >= 0 ? '--tm-pos' : '--tm-neg'}) ${Math.round(8 + 46 * strength)}%, var(--tm-surface))` }
          return <Link key={item.key} to={`/sector-performance?focus=${item.key}`} className="db-heat__cell" style={style}
            title={`${item.label}: ${formatPercent(item.return1)} today, ${formatPoints(item.relative?.SPY?.['20'], 1)} vs SPY over 20 sessions`}>
            <strong>{item.key}</strong><span>{formatPercent(item.return1)}</span><small>{item.label}</small></Link>
        })}
        {!sectors.length && <p className="ov-empty">No sector ETFs in the tracked universe.</p>}
      </section>

      <div className="mb-grid">
        <Section icon={<BellRing size={17} />} title="Stock alerts · latest run" detail={stockAlerts.data ? `${stockAlerts.data.total} in the run · ${stockAlerts.data.session ? formatSession(stockAlerts.data.session) : 'no session'} · as of ${formatTime(stockAlerts.data.as_of)}` : 'Newest published stock alerts'}
          aside={<More to="/stocks/alerts">All stock alerts</More>}>
          {stockRows.length ? <div className="flow-table-wrap"><table className="flow-table mb-table">
            <thead><tr><th scope="col">Stock</th><th scope="col">Side</th><th scope="col">Model</th><th scope="col">Lane</th><th scope="col">Trigger</th><th scope="col">Time</th><th scope="col">Status</th></tr></thead>
            <tbody>{stockRows.map(row => <tr key={row.alert_id}>
              <td><Link className="db-ticker" to={`/ticker/${row.ticker}`}>{row.ticker}</Link></td><td><Side direction={row.direction} /></td>
              <td>{words(row.model)} <small className="db-inline">{row.interval}</small></td><td>{words(row.lane)}</td>
              <td>{formatPrice(row.trigger_price)}</td><td>{formatTime(row.triggered_at)}</td><td className="mb-state">{words(row.status)}</td>
            </tr>)}</tbody></table></div>
            : <p className="ov-empty">{stockAlerts.isLoading ? 'Reading stock alerts…' : stockAlerts.isError ? 'Stock alerts could not be read.' : 'No stock alerts in the latest run.'}</p>}
        </Section>

        <Section icon={<Target size={17} />} title="Option alerts · latest run" detail={optionReview ? `${optionReview.new_alerts} new · ${optionReview.total} listed · ${optionReview.session_date ? formatSession(optionReview.session_date) : 'no session'} · as of ${formatTime(optionReview.as_of)}` : 'Newest option detector alerts'}
          aside={<More to="/options/alerts">All option alerts</More>}>
          {optionRows.length ? <div className="flow-table-wrap"><table className="flow-table mb-table">
            <thead><tr><th scope="col">Underlying</th><th scope="col">Side</th><th scope="col">Detector</th><th scope="col">Strategy</th><th scope="col">Entry limit</th><th scope="col">Time</th><th scope="col">Status</th></tr></thead>
            <tbody>{optionRows.map(row => <tr key={row.evaluation_id}>
              <td><Link className="db-ticker" to={`/ticker/${row.underlyer}`}>{row.underlyer}</Link></td><td><Side direction={row.direction} /></td>
              <td>{row.detector_id}{row.hit_count > 1 && <small className="db-inline">×{row.hit_count}</small>}</td><td>{row.strategy_name ?? words(row.category)}</td>
              <td>{row.entry_limit ? formatPrice(Number(row.entry_limit)) : '—'}</td><td>{formatTime(row.triggered_at ?? row.first_selected_at)}</td><td className="mb-state">{words(row.management_status)}</td>
            </tr>)}</tbody></table></div>
            : <p className="ov-empty">{optionAlerts.isLoading || datasets.isLoading ? 'Reading option alerts…' : optionAlerts.isError || datasets.isError ? 'Option alerts could not be read.' : 'No option alerts in the latest run.'}</p>}
        </Section>
      </div>

      <div className="mb-grid">
        <Section icon={<ListOrdered size={17} />} title="Movers" detail={`${stocks.length} tracked stocks · ${moverView === 'volume' ? 'highest volume against its average' : moverView === 'gainers' ? 'largest gains today' : 'largest losses today'}`}
          aside={<div className="ov-control"><span>Show</span><div className="flow-segmented ov-segmented" role="group" aria-label="Movers view">
            {([['gainers', 'Gainers'], ['losers', 'Losers'], ['volume', 'Unusual volume']] as const).map(([value, label]) =>
              <button key={value} type="button" className={moverView === value ? 'active' : ''} aria-pressed={moverView === value} onClick={() => setMoverView(value)}>{label}</button>)}
          </div></div>}>
          {movers.length ? <div className="flow-table-wrap"><table className="flow-table mb-table">
            <thead><tr><th scope="col">Stock</th><th scope="col">Today</th><th scope="col">Rel vol</th><th scope="col">5 vs SPY</th><th scope="col">20 vs SPY</th><th scope="col">52w</th></tr></thead>
            <tbody>{movers.map(item => <tr key={item.key}>
              <td><Link className="db-ticker" to={`/ticker/${item.key}`}>{item.key}</Link><small>{item.sector?.replace(/^IT - /, '')}</small></td>
              <td><Bar value={item.return1} end={moverEnd} /></td>
              <td>{isNumber(item.relative_volume) ? `${item.relative_volume.toFixed(2)}×` : '—'}</td>
              <td className={polarity(item.relative?.SPY?.['5'])}>{formatPoints(item.relative?.SPY?.['5'], 1)}</td>
              <td className={polarity(item.relative?.SPY?.['20'])}>{formatPoints(item.relative?.SPY?.['20'], 1)}</td>
              <td>{formatShare(item.range252?.position)}</td>
            </tr>)}</tbody></table></div> : <p className="ov-empty">No tracked stocks.</p>}
        </Section>

        <Section icon={<Radar size={17} />} title="Setups at an edge" detail={patterns.data ? `${patterns.data.matched_tickers} of ${patterns.data.scanned} tickers have a forming daily pattern · shown: at or near the pattern’s boundary` : 'Forming daily patterns at or near their boundary'}
          aside={<More to="/pattern-watch">Pattern Watch</More>}>
          {setups.length ? <div className="flow-table-wrap"><table className="flow-table mb-table">
            <thead><tr><th scope="col">Stock</th><th scope="col">Pattern</th><th scope="col">Bias</th><th scope="col">Where</th><th scope="col">Boundary</th><th scope="col">Distance</th></tr></thead>
            <tbody>{setups.map(row => <tr key={`${row.ticker}-${row.pattern.type}`}>
              <td><Link className="db-ticker" to={patternLink(row)} title={`Open ${row.ticker} with its ${row.pattern.name} drawn`}>{row.ticker}</Link></td>
              <td><Link className="db-pattern" to={patternLink(row)} title={`Open ${row.ticker} with its ${row.pattern.name} drawn`}>{row.pattern.name}</Link></td>
              <td className={row.pattern.bias === 'BULLISH' ? 'mb-up' : row.pattern.bias === 'BEARISH' ? 'mb-down' : ''}>{words(row.pattern.bias)}</td>
              <td>{row.pattern.readiness === 'AT_EDGE' ? 'At' : 'Near'} {row.pattern.boundary_role}</td>
              <td>{formatPrice(row.pattern.boundary_price)}</td><td>{isNumber(row.pattern.edge_distance_atr) ? `${row.pattern.edge_distance_atr.toFixed(2)} ATR` : '—'}</td>
            </tr>)}</tbody></table></div>
            : <p className="ov-empty">{patterns.isLoading ? 'Reading Pattern Watch…' : patterns.isError ? 'Pattern Watch could not be read.' : 'No daily pattern is at or near its boundary.'}</p>}
        </Section>
      </div>

      <Section icon={<Layers size={17} />} title="Options positioning" detail="Price against the intraday band with the same-day call and put · Dealer gamma levels from the stored chain (assumes dealers long calls, short puts) and the options tide from stored large prints"
        aside={<More to="/options/overview">Options Research</More>}>
        <div className="db-positions">
          {POSITIONING.map((underlyer, index) => <Positioning key={underlyer} underlyer={underlyer} exposure={exposures[index]?.data} tide={tides[index]?.data} />)}
        </div>
      </Section>

      <p className="db-foot"><Activity size={13} /> Research observations, not trade signals. Coverage is the tracked universe; sector and stock detail is on <Link to="/sector-performance">Sector Performance</Link>, the market backdrop on <Link to="/market-conditions">Market Conditions</Link>.</p>
    </div>
  )
}
