import { useMemo, useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { ExternalLink, RefreshCw, Search, X } from 'lucide-react'
import { Link, useNavigate, useSearchParams } from 'react-router-dom'
import { CrossFramePatternSummary, FormingChartPattern, PriceChannel, getTickerWorkspacePublication, getTickers, scanChartPatterns, scanTickerChartPatterns } from '../services/api'
import { formingPatternRead } from '../utils/formingPatterns'
import { usePublishPageContext } from '../layout/pageContext'
import { ColumnPicker, useColumnPreferences, type ColumnSpec } from '../layout/PageChrome'
import { patternTickerPath } from './patternWatchNavigation'
import { useSessionDate } from '../layout/sessionDate'
import { analyzedAsOf, liveDistance, matchesWatchFilter, patternRows, priceCell, readsRunningSession, watchView } from './patternWatchLive'

/** Secondary geometry detail starts hidden so the 15-column table fits a laptop screen. */
const PATTERN_COLUMNS: ColumnSpec[] = [
  { key: 'ticker', label: 'Ticker', locked: true },
  { key: 'sector', label: 'Sector', hiddenByDefault: true },
  { key: 'pattern', label: 'Pattern', locked: true },
  { key: 'frame', label: 'Frame' },
  { key: 'bias', label: 'Bias' },
  { key: 'readiness', label: 'Readiness' },
  { key: 'read', label: 'Brief read' },
  { key: 'channel', label: 'Price channel', hiddenByDefault: true },
  { key: 'geometry', label: 'Geometry' },
  { key: 'touches', label: 'Touches' },
  { key: 'contraction', label: 'Contraction', hiddenByDefault: true },
  { key: 'apex', label: 'Apex', hiddenByDefault: true },
  { key: 'age', label: 'Age' },
  { key: 'watch', label: 'Status' },
  { key: 'close', label: 'Price' },
  { key: 'open', label: 'Open chart', locked: true },
]

const LEFT_ALIGNED = new Set(['ticker', 'sector', 'pattern', 'frame', 'bias', 'readiness', 'read', 'channel', 'geometry', 'watch'])

const colors = {
  ink: 'var(--tm-ink)', muted: 'var(--tm-muted)', line: 'var(--tm-line)', panel: 'var(--tm-surface)',
  canvas: 'var(--tm-canvas)', green: 'var(--tm-pos)', greenSoft: 'var(--tm-pos-soft)',
  red: 'var(--tm-neg)', redSoft: 'var(--tm-neg-soft)', amber: 'var(--tm-warn)', amberSoft: 'var(--tm-warn-soft)',
  blue: 'var(--tm-accent)', blueSoft: 'var(--tm-accent-soft)',
}

const intervalLabels: Record<string, string> = {
  all: 'All supported intervals',
  '30m': '30 minutes', '1h': 'Hourly', '1d': 'Daily', '1wk': 'Weekly',
  '1mo': 'Monthly',
}

const tickerOnlyIntervals = new Set(['all'])
const supportsPatternInterval = (value: string) => value !== 'all' && value in intervalLabels

const patternLabels: Record<FormingChartPattern['type'], string> = {
  ASCENDING_TRIANGLE: 'Ascending triangle',
  DESCENDING_TRIANGLE: 'Descending triangle',
  SYMMETRICAL_TRIANGLE: 'Symmetrical triangle',
  RISING_WEDGE: 'Rising wedge',
  FALLING_WEDGE: 'Falling wedge',
  BULL_PENNANT: 'Bull pennant',
  BEAR_PENNANT: 'Bear pennant',
  BULL_FLAG: 'Bull flag',
  BEAR_FLAG: 'Bear flag',
  CUP_AND_HANDLE: 'Cup and handle',
  HEAD_AND_SHOULDERS: 'Head and shoulders',
  INVERSE_HEAD_AND_SHOULDERS: 'Inverse head and shoulders',
  TRIPLE_TOP: 'Triple top',
  TRIPLE_BOTTOM: 'Triple bottom',
}

const watchTone: Record<string, { color: string; background: string }> = {
  FORMING: { color: colors.muted, background: colors.canvas },
  BREAKOUT_UP: { color: colors.green, background: colors.greenSoft },
  BREAKDOWN: { color: colors.red, background: colors.redSoft },
  INVALIDATED: { color: colors.amber, background: colors.amberSoft },
  EXPIRED: { color: colors.muted, background: colors.canvas },
}

const biasTone = (bias: FormingChartPattern['bias']) => (
  bias === 'BULLISH' ? colors.green : bias === 'BEARISH' ? colors.red : colors.blue
)

const numberOrDash = (value: number | null, suffix = '') => (
  value === null || value === undefined || !Number.isFinite(value) ? '—' : `${value.toFixed(0)}${suffix}`
)

const edgePercent = (value: number | null | undefined) => (
  value === null || value === undefined || !Number.isFinite(value) ? '—' : `${value.toFixed(2)}%`
)

const money = (value: number | null) => (
  value === null || value === undefined || !Number.isFinite(value) ? '—' : `$${value.toFixed(2)}`
)

const readinessView = (pattern: FormingChartPattern) => {
  if (pattern.readiness === 'AT_EDGE') {
    return { label: 'At edge', color: colors.amber, background: colors.amberSoft }
  }
  if (pattern.readiness === 'NEAR_EDGE') {
    return { label: 'Near edge', color: colors.blue, background: colors.blueSoft }
  }
  return { label: 'Forming', color: colors.muted, background: colors.canvas }
}

const channelView = (pattern: FormingChartPattern, channel: PriceChannel | null) => {
  if (!channel) return null
  const relation = pattern.bias === 'NEUTRAL'
    ? 'CONTEXT' : pattern.bias === channel.bias ? 'ALIGNED' : 'OPPOSING'
  const position = channel.position === 'NEAR_SUPPORT'
    ? `Near support ${money(channel.support_price)}`
    : channel.position === 'NEAR_RESISTANCE'
      ? `Near resistance ${money(channel.resistance_price)}`
      : `Mid-channel ${money(channel.support_price)}–${money(channel.resistance_price)}`
  return {
    relation,
    relationLabel: relation === 'ALIGNED' ? 'Aligned context' : relation === 'OPPOSING' ? 'Opposing context' : 'Channel context',
    relationColor: relation === 'ALIGNED' ? colors.green : relation === 'OPPOSING' ? colors.amber : colors.blue,
    position,
  }
}

const crossFrameRead = (summary: CrossFramePatternSummary | null | undefined) => {
  if (!summary) return 'No directional cross-frame reading is available.'
  if (summary.state === 'ALIGNED_BULLISH' || summary.state === 'ALIGNED_BEARISH') {
    return `${summary.state === 'ALIGNED_BULLISH' ? 'Aligned bullish' : 'Aligned bearish'} across ${summary.directional_frames} timeframes; the highest active frame leads.`
  }
  if (summary.state === 'COUNTERTREND') {
    const highest = summary.frames.find(frame => frame.bias === summary.dominant_bias)
    return `Countertrend: ${highest ? intervalLabels[highest.interval] : 'the higher frame'} is ${summary.dominant_bias?.toLowerCase()}, while lower frames oppose it.`
  }
  if (summary.state === 'MIXED') return 'Mixed: opposing frame biases are present; do not count them as confirmation.'
  if (summary.state === 'SINGLE_FRAME') return 'Single frame only; there is no cross-frame confirmation yet.'
  return 'Neutral: no directional agreement is present across frames.'
}

export default function PatternWatch() {
  const navigate = useNavigate()
  const [urlParams] = useSearchParams()
  const realtimeOnly = import.meta.env.VITE_REALTIME_ONLY === 'true'
  const { date: sessionDate, loading: sessionLoading, error: sessionError, runningSession } = useSessionDate()
  const awaitingSession = realtimeOnly && !sessionDate
  // Nov 23 (user): today, while its session runs, reads the latest window (the 30m / hourly analyses of the day and the
  // price at the cutoff beside the daily, weekly and monthly patterns); a past date reads that saved close.
  const readingLive = readsRunningSession(realtimeOnly, runningSession, sessionDate)
  const queryClient = useQueryClient()
  const linkedTicker = /^[A-Z][A-Z0-9.\-]{0,9}$/.test((urlParams.get('ticker') || '').toUpperCase())
    ? (urlParams.get('ticker') || '').toUpperCase()
    : ''
  const requestedInterval = urlParams.get('interval') || '1d'
  const [interval, setInterval] = useState(
    (requestedInterval === '5m' || requestedInterval === '15m')
      || requestedInterval in intervalLabels && (requestedInterval !== 'all' || linkedTicker)
      ? requestedInterval : '1d',
  )
  const retiredInterval = interval === '5m' || interval === '15m'
  const [patternType, setPatternType] = useState('all')
  const [readinessFilter, setReadinessFilter] = useState('all')
  const [channelFilter, setChannelFilter] = useState('all')
  const [sector, setSector] = useState('all')
  const [watchFilter, setWatchFilter] = useState('all')
  const [useFormingBar, setUseFormingBar] = useState(false)
  const [search, setSearch] = useState(linkedTicker)
  const normalizedSearch = search.trim().toUpperCase()

  const tickerUniverse = useQuery({
    queryKey: ['tickers'],
    queryFn: () => getTickers(),
    staleTime: 86_400_000,
  })
  const exactTicker = tickerUniverse.data?.includes(normalizedSearch) ? normalizedSearch : ''
  const tickerOnly = tickerOnlyIntervals.has(interval)
  const selectedTicker = tickerOnly ? exactTicker : ''
  const awaitingTicker = tickerOnly && !selectedTicker

  const loadPatterns = async (refresh = false) => {
    if (tickerOnly) {
      if (!realtimeOnly || readingLive) return scanTickerChartPatterns(selectedTicker, refresh)
      const { publication } = await getTickerWorkspacePublication(selectedTicker, undefined, sessionDate, true)
      return scanTickerChartPatterns(selectedTicker, refresh, publication.snapshot_id, true)
    }
    if (realtimeOnly && readingLive) return scanChartPatterns(interval, refresh)
    return realtimeOnly ? scanChartPatterns(interval, refresh, undefined, true, sessionDate) : scanChartPatterns(interval, refresh)
  }
  const queryKey = ['chart-patterns', 'scan', interval, selectedTicker,
    ...(realtimeOnly ? readingLive ? ['live', sessionDate] : ['session_close', sessionDate] : [])]
  const patterns = useQuery({
    queryKey,
    queryFn: () => loadPatterns(),
    enabled: !awaitingTicker && !awaitingSession && !retiredInterval,
    staleTime: readingLive ? 60_000 : interval === '1d' || interval === '1wk' || interval === '1mo' ? 300_000 : 60_000,
    // A window publishes every 5 minutes; while the session runs the page follows it.
    refetchInterval: readingLive ? 60_000 : false,
  })
  const formingAvailable = !!patterns.data?.forming_bar_view
  const showFormingBar = useFormingBar && formingAvailable
  const hasWatch = (patterns.data?.results ?? []).some(row => row.watch) || (patterns.data?.held_results?.length ?? 0) > 0

  const sectors = useMemo(() => (
    [...new Set((patterns.data?.results ?? [])
      .filter(row => supportsPatternInterval(row.interval))
      .map(row => row.sector).filter((value): value is string => !!value))]
      .sort((a, b) => a.localeCompare(b))
  ), [interval, patterns.data])
  const rows = (retiredInterval ? [] : patternRows(patterns.data, showFormingBar)).filter(row => {
    if (!supportsPatternInterval(row.interval)) return false
    const term = search.trim().toUpperCase()
    const channel = row.channel ?? null
    const context = channelView(row.pattern, channel)
    const matchesChannel = channelFilter === 'all'
      || (channelFilter === 'has' && channel !== null)
      || (channelFilter === 'none' && channel === null)
      || (channelFilter === 'aligned' && context?.relation === 'ALIGNED')
      || (channelFilter === 'opposing' && context?.relation === 'OPPOSING')
      || (channelFilter === 'near_support' && channel?.position === 'NEAR_SUPPORT')
      || (channelFilter === 'near_resistance' && channel?.position === 'NEAR_RESISTANCE')
    return (interval !== '5m' || row.interval === '5m')
      && (!term || row.ticker.includes(term) || row.pattern.name.toUpperCase().includes(term))
      && (patternType === 'all' || row.pattern.type === patternType)
      && (readinessFilter === 'all' || row.pattern.readiness === readinessFilter)
      && matchesChannel
      && (sector === 'all' || (sector === 'unclassified' ? !row.sector : row.sector === sector))
      && matchesWatchFilter(row, watchFilter)
  })
  const visibleTickers = new Set(rows.map(row => row.ticker)).size
  const columns = useColumnPreferences('pattern-watch', PATTERN_COLUMNS)
  const show = columns.isVisible

  usePublishPageContext({
    eyebrow: 'Chart research · forming geometry',
    title: 'Pattern Watch',
    detail: 'Unconfirmed formations measured from completed candles. Not scanner signals or recommendations.',
    status: [
      { label: 'Interval', value: intervalLabels[interval] ?? interval },
    ],
    session: realtimeOnly ? '1d' : undefined,
  })

  const refresh = async () => {
    if (awaitingTicker || awaitingSession || retiredInterval) return
    queryClient.removeQueries({ queryKey, exact: true })
    await queryClient.fetchQuery({
      queryKey,
      queryFn: () => loadPatterns(true),
    })
  }
  const patternUrl = (ticker: string, pattern: FormingChartPattern, rowInterval: string, channel: PriceChannel | null) => {
    const publication = patterns.data?.publication
    const workspace = publication?.workspaces.find(item => item.ticker === ticker)
    if (publication && !workspace) throw new Error('Pattern Watch member workspace is missing from the publication')
    const query = new URLSearchParams(urlParams)
    if (publication) query.set('cohort_id', publication.cohort_id)
    if (realtimeOnly && readingLive) {
      // Today's chart: the ticker page follows the running session and draws today's developing bar.
      query.delete('session_date')
      query.delete('snapshot_id')
    } else if (realtimeOnly && sessionDate) {
      query.set('session_date', sessionDate)
      query.delete('snapshot_id')
    }
    return patternTickerPath({
      ticker, interval: rowInterval, patternType: pattern.type, hasChannel: channel !== null,
      snapshotId: workspace?.snapshot_id,
    }, query.toString())
  }
  const openPattern = (ticker: string, pattern: FormingChartPattern, rowInterval: string, channel: PriceChannel | null) => (
    navigate(patternUrl(ticker, pattern, rowInterval, channel))
  )

  const control: React.CSSProperties = {
    height: 34, border: `1px solid ${colors.line}`, borderRadius: 5,
    background: 'var(--tm-surface)', color: colors.ink, padding: '0 9px', fontSize: 12.5,
  }

  return (
    <div style={{ color: colors.ink }}>

      <section style={{ background: colors.panel, border: `1px solid ${colors.line}`, borderRadius: 7, marginBottom: 14 }}>
        <div style={{ padding: 12, display: 'flex', gap: 8, alignItems: 'center', flexWrap: 'wrap', borderBottom: `1px solid ${colors.line}` }}>
          <div style={{ position: 'relative', display: 'flex', alignItems: 'center' }}>
            <Search size={14} aria-hidden="true" style={{ position: 'absolute', left: 9, color: exactTicker ? colors.green : colors.muted }} />
            <input aria-label="Search forming patterns" value={search} onChange={event => setSearch(event.target.value)} placeholder="Ticker or pattern" style={{ ...control, width: 170, paddingLeft: 29, paddingRight: search ? 30 : 9, borderColor: exactTicker ? colors.green : colors.line }} />
            {search && (
              <button
                type="button"
                aria-label="Clear pattern search"
                title="Clear search"
                onClick={() => setSearch('')}
                style={{ position: 'absolute', right: 3, width: 26, height: 28, display: 'grid', placeItems: 'center', border: 0, background: 'transparent', color: colors.muted, cursor: 'pointer', padding: 0 }}
              >
                <X size={14} aria-hidden="true" />
              </button>
            )}
          </div>
          <select aria-label="Pattern interval" value={interval} onChange={event => { setInterval(event.target.value); setPatternType('all'); setReadinessFilter('all'); setChannelFilter('all'); setSector('all'); setWatchFilter('all'); setUseFormingBar(false) }} style={control}>
            {retiredInterval && <option value={interval}>{interval} patterns retired</option>}
            {Object.entries(intervalLabels).map(([value, label]) => (
              <option key={value} value={value} disabled={tickerOnlyIntervals.has(value) && !exactTicker}>
                {label}{tickerOnlyIntervals.has(value) && !exactTicker ? ' · enter ticker first' : ''}
              </option>
            ))}
          </select>
          <select aria-label="Pattern type" value={patternType} onChange={event => setPatternType(event.target.value)} style={control}>
            <option value="all">All pattern types</option>
            {Object.entries(patternLabels)
              .sort((left, right) => left[1].localeCompare(right[1]))
              .map(([value, label]) => <option key={value} value={value}>{label}</option>)}
          </select>
          <select aria-label="Pattern readiness" value={readinessFilter} onChange={event => setReadinessFilter(event.target.value)} style={control}>
            <option value="all">All readiness</option>
            <option value="AT_EDGE">At edge</option>
            <option value="NEAR_EDGE">Near edge</option>
            <option value="FORMING">Forming</option>
          </select>
          <select aria-label="Price channel context" value={channelFilter} onChange={event => setChannelFilter(event.target.value)} style={control}>
            <option value="all">All channel context</option>
            <option value="has">Has price channel</option>
            <option value="aligned">Aligned context</option>
            <option value="opposing">Opposing context</option>
            <option value="near_support">Channel near support</option>
            <option value="near_resistance">Channel near resistance</option>
            <option value="none">No price channel</option>
          </select>
          <select aria-label="Pattern sector" value={sector} onChange={event => setSector(event.target.value)} style={{ ...control, maxWidth: 220 }}>
            <option value="all">All sectors</option>
            {sectors.map(value => <option key={value} value={value}>{value}</option>)}
            <option value="unclassified">Unclassified / ETF</option>
          </select>
          {hasWatch && (
            <select aria-label="Pattern status" value={watchFilter} onChange={event => setWatchFilter(event.target.value)} style={control}>
              <option value="all">All statuses</option>
              <option value="detected">Detected now</option>
              <option value="held">Held (no longer detected)</option>
              <option value="FORMING">Forming</option>
              <option value="BREAKOUT_UP">Broke out</option>
              <option value="BREAKDOWN">Broke down</option>
              <option value="INVALIDATED">Invalidated</option>
              <option value="EXPIRED">Expired</option>
            </select>
          )}
          {formingAvailable && (
            <select aria-label="Pattern bars" value={showFormingBar ? 'forming' : 'completed'} onChange={event => setUseFormingBar(event.target.value === 'forming')} style={control}
              title="Completed bars: measured on the last close. With today's bar: the same frame measured with today's developing bar (research view).">
              <option value="completed">Completed bars</option>
              <option value="forming">With today's developing bar</option>
            </select>
          )}
          <button type="button" onClick={refresh} disabled={patterns.isFetching || awaitingTicker || awaitingSession || retiredInterval} title="Refresh forming patterns" style={{ ...control, display: 'inline-flex', alignItems: 'center', gap: 6, cursor: 'pointer', color: colors.blue }}>
            <RefreshCw size={14} aria-hidden="true" />
            {patterns.isFetching ? realtimeOnly ? 'Reading…' : 'Measuring…' : 'Refresh'}
          </button>
          <span style={{ marginLeft: 'auto', color: colors.muted, fontSize: 11.5, whiteSpace: 'nowrap' }}>
            {retiredInterval ? 'Short-interval patterns retired' : patterns.data
              ? `${rows.length} candidates · ${visibleTickers} tickers shown · ${patterns.data.matched_tickers}/${patterns.data.scanned} matched`
              : awaitingTicker ? 'Enter an exact active ticker' : 'Loading universe…'}
          </span>
          <ColumnPicker
            columns={PATTERN_COLUMNS}
            hidden={columns.hidden}
            onToggle={columns.toggle}
            onShowAll={columns.showAll}
            onReset={columns.reset}
          />
        </div>

        <div style={{ padding: '7px 12px', background: colors.amberSoft, color: colors.amber, fontSize: 11, borderBottom: `1px solid ${colors.line}` }}>
          {interval === 'all'
            ? `Cross-frame · ${crossFrameRead(patterns.data?.cross_frame)} Rows remain ordered by readiness; react only after a completed boundary break.`
            : 'Ordered by readiness: At edge → Near edge → Forming, then geometry quality, boundary distance, and touches. React only after a completed close confirms the boundary break.'}
          {readingLive && ' Live session: 30m and hourly patterns update each window; daily, weekly and monthly patterns are measured on completed bars (as of the last close) and compared with the price at the window cutoff.'}
          {showFormingBar && " Showing the frame measured with today's developing bar: research only, it changes through the day."}
        </div>

        <div className="tm-fit" style={{ maxHeight: 690, overflowY: 'auto' }}>
          <table style={{ width: '100%', borderCollapse: 'collapse', fontSize: 12 }}>
            <thead style={{ position: 'sticky', top: 0, zIndex: 1 }}>
              <tr style={{ background: colors.canvas, color: colors.muted }}>
                {columns.visibleColumns.map(column => (
                  <th key={column.key} style={{ textAlign: LEFT_ALIGNED.has(column.key) ? 'left' : 'right', padding: '8px 9px', borderBottom: `1px solid ${colors.line}`, whiteSpace: 'nowrap' }}>
                    {column.key === 'open' ? '' : column.label}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {retiredInterval && <tr><td role="alert" colSpan={columns.visibleColumns.length} style={{ padding: 18, color: colors.red }}>5m and 15m pattern research is retired. Select 30m, hourly, daily, weekly or monthly.</td></tr>}
              {awaitingTicker && <tr><td colSpan={columns.visibleColumns.length} style={{ padding: 18, color: colors.muted }}>Enter an exact active ticker for cross-frame pattern research.</td></tr>}
              {!awaitingTicker && awaitingSession && <tr><td colSpan={columns.visibleColumns.length} style={{ padding: 18, color: colors.muted }}>
                {sessionLoading ? 'Reading saved closing sessions…' : sessionError ?? 'No saved Pattern Watch closing publications are available.'}
              </td></tr>}
              {!awaitingTicker && !awaitingSession && patterns.isLoading && <tr><td colSpan={columns.visibleColumns.length} style={{ padding: 18, color: colors.muted }}>{realtimeOnly ? 'Reading saved closing-session patterns…' : 'Measuring the active universe…'}</td></tr>}
              {patterns.isError && <tr><td role="alert" colSpan={columns.visibleColumns.length} style={{ padding: 18, color: colors.red }}>Pattern Watch could not be loaded. {patterns.error.message}</td></tr>}
              {!retiredInterval && !awaitingTicker && !awaitingSession && !patterns.isLoading && !patterns.isError && rows.length === 0 && (
                <tr><td colSpan={columns.visibleColumns.length} style={{ padding: 18, color: colors.muted }}>No forming candidates match this interval and filter set.</td></tr>
              )}
              {rows.map(row => {
                const pattern = row.pattern
                const read = formingPatternRead(pattern)
                const readiness = readinessView(pattern)
                const channel = row.channel ?? null
                const channelContext = channelView(pattern, channel)
                return (
                  <tr key={`${row.ticker}-${row.interval}-${pattern.type}-${pattern.start_time}-${row.watch?.detected === false ? 'held' : 'now'}`} style={{ borderBottom: `1px solid ${colors.line}`, opacity: row.watch?.detected === false ? 0.82 : 1 }}>
                    {show('ticker') && <td style={{ padding: '8px 9px' }}>
                      <Link
                        to={patternUrl(row.ticker, pattern, row.interval, channel)}
                        title={`Open ${row.ticker} ${pattern.name} chart`}
                        style={{ color: colors.blue, fontWeight: 800, textDecoration: 'none' }}
                      >
                        {row.ticker}
                      </Link>
                    </td>}
                    {show('sector') && <td style={{ padding: '8px 9px', color: colors.muted, maxWidth: 180 }}>{row.sector ?? 'Unclassified / ETF'}</td>}
                    {show('pattern') && <td style={{ padding: '8px 9px', fontWeight: 700 }}>{pattern.name}</td>}
                    {show('frame') && <td style={{ padding: '8px 9px', color: colors.blue, fontWeight: 700, whiteSpace: 'nowrap' }}>
                      {intervalLabels[row.interval] ?? row.interval}
                      {analyzedAsOf(row) && <div style={{ color: colors.muted, fontSize: 10.5, fontWeight: 400 }}>{analyzedAsOf(row)}</div>}
                      {row.analysis === 'FORMING_BAR' && <div style={{ color: colors.amber, fontSize: 10.5, fontWeight: 400 }}>with today's bar</div>}
                    </td>}
                    {show('bias') && <td style={{ padding: '8px 9px', color: biasTone(pattern.bias), fontWeight: 700 }}>{pattern.bias.toLowerCase()}</td>}
                    {show('readiness') && <td style={{ padding: '8px 9px', minWidth: 175 }}>
                      <span style={{ padding: '2px 5px', borderRadius: 4, color: readiness.color, background: readiness.background, fontWeight: 700 }}>
                        {readiness.label}
                      </span>
                      <div style={{ color: colors.muted, fontSize: 10.5, marginTop: 3 }}>
                        {pattern.edge_distance_atr?.toFixed(2) ?? '—'} ATR ({edgePercent(pattern.edge_distance_pct)}) to {pattern.boundary_role ?? 'boundary'} {money(pattern.boundary_price)}
                      </div>
                      {liveDistance(row) && <div style={{ color: colors.ink, fontSize: 10.5, marginTop: 2 }}>{liveDistance(row)}</div>}
                    </td>}
                    {show('read') && <td style={{ padding: '8px 9px', minWidth: 235, lineHeight: 1.35 }}>
                      <div>{read.watch}</div>
                      <div style={{ color: colors.muted, fontSize: 10.5, marginTop: 2 }}>{read.outcome}</div>
                      <div style={{ color: colors.muted, fontSize: 10.5, marginTop: 2 }}>{read.invalidation} · then remove from watch</div>
                    </td>}
                    {show('channel') && <td style={{ padding: '8px 9px', minWidth: 190, lineHeight: 1.35 }}>
                      {channel && channelContext ? (
                        <>
                          <div style={{ fontWeight: 700 }}>{channel.name}</div>
                          <div style={{ color: colors.muted, fontSize: 10.5 }}>{channelContext.position}</div>
                          <div style={{ color: channelContext.relationColor, fontSize: 10.5, fontWeight: 700 }}>{channelContext.relationLabel}</div>
                        </>
                      ) : <span style={{ color: colors.muted }}>—</span>}
                    </td>}
                    {show('geometry') && <td style={{ padding: '8px 9px' }}>
                      <span style={{ padding: '2px 5px', borderRadius: 4, background: pattern.grade === 'STRONG_GEOMETRY' ? colors.greenSoft : colors.blueSoft, color: pattern.grade === 'STRONG_GEOMETRY' ? colors.green : colors.blue, fontWeight: 700 }}>
                        {pattern.grade === 'STRONG_GEOMETRY' ? 'Strong' : 'Valid'}
                      </span>
                    </td>}
                    {show('touches') && <td style={{ padding: '8px 9px', textAlign: 'right' }}>{pattern.upper_touches + pattern.lower_touches}</td>}
                    {show('contraction') && <td style={{ padding: '8px 9px', textAlign: 'right' }}>{numberOrDash(pattern.contraction_pct, '%')}</td>}
                    {show('apex') && <td style={{ padding: '8px 9px', textAlign: 'right' }}>{numberOrDash(pattern.apex_bars_ahead, ' bars')}</td>}
                    {show('age') && <td style={{ padding: '8px 9px', textAlign: 'right' }}>{pattern.formation_bars} bars</td>}
                    {show('watch') && <td style={{ padding: '8px 9px', minWidth: 150, lineHeight: 1.35 }}>
                      {(() => {
                        const view = watchView(row)
                        if (!view) return <span style={{ color: colors.muted }}>—</span>
                        const tone = watchTone[view.status] ?? watchTone.FORMING
                        return (
                          <>
                            <span style={{ padding: '2px 5px', borderRadius: 4, color: tone.color, background: tone.background, fontWeight: 700 }}>{view.label}</span>
                            {view.detail && <div style={{ color: colors.muted, fontSize: 10.5, marginTop: 3 }}>{view.detail}</div>}
                          </>
                        )
                      })()}
                    </td>}
                    {show('close') && (() => {
                      const price = priceCell(row)
                      return (
                        <td title={price.title} style={{ padding: '8px 9px', textAlign: 'right', whiteSpace: 'nowrap', lineHeight: 1.35 }}>
                          <div style={{ color: price.now ? colors.muted : colors.ink, fontWeight: price.now ? 400 : 700, fontSize: price.now ? 11 : 12 }}>{price.analyzed}</div>
                          {price.now && <div style={{ fontWeight: 700 }}>{price.now}</div>}
                        </td>
                      )
                    })()}
                    {show('open') && <td style={{ padding: '8px 9px', textAlign: 'right' }}>
                      <button type="button" onClick={() => openPattern(row.ticker, pattern, row.interval, channel)} title={`Open ${row.ticker} ${pattern.name} chart`} aria-label={`Open ${row.ticker} ${pattern.name} chart`} style={{ border: 0, background: 'transparent', color: colors.blue, cursor: 'pointer', display: 'inline-grid', placeItems: 'center' }}>
                        <ExternalLink size={16} aria-hidden="true" />
                      </button>
                    </td>}
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  )
}