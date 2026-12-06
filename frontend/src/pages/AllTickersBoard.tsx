import { Fragment, Suspense, lazy, useMemo, useState, type ReactNode } from 'react'
import { keepPreviousData, useQuery } from '@tanstack/react-query'
import { Link, useSearchParams } from 'react-router-dom'
import { AlertTriangle, ChevronDown, ChevronUp, Database, ListTree, Settings, Table2 } from 'lucide-react'
import { getMarketBoard, getStockResearchBoard, type StockResearchBoardRow } from '../services/api'
import { usePublishPageContext } from '../layout/pageContext'
import { useSessionDate } from '../layout/sessionDate'
import { STATE_LABELS, formatCompact, formatPercent, formatPoints, formatPrice, formatSession, formatShare, isNumber, polarity, scaleEnd } from './marketBoardModel'
import { Diverging, Section, Segmented } from './MarketConditionsPage'
import { LaneStrip } from './StockResearchPage'
import { useTypedFilter } from './typedFilter'
import './OptionsFlowPage.css'
import './OptionsOverviewPage.css'
import './MarketConditionsPage.css'
import './StockResearchPage.css'
import './AllTickersBoard.css'

// The table of a chosen past session (the header's date picker): the closing publication of that date, as before.
const TickersOverview = lazy(() => import('./TickersOverview'))

type Row = StockResearchBoardRow
type Column = { key: string; label: string; title?: string; live?: boolean; left?: boolean; value: (row: Row) => number | string | null; cell: (row: Row) => ReactNode }

/** Rotation states from strongest to weakest, so a descending sort puts leaders that are pulling ahead first. */
const ROTATION_ORDER: Record<string, number> = { LEADING_STRENGTHENING: 4, LEADING_WEAKENING: 3, LAGGING_IMPROVING: 2, LAGGING_DETERIORATING: 1 }
const sectorName = (sector: string | null | undefined) => (sector ?? 'No sector').replace(/^IT - /, '')
const dash = <span className="mb-faint">—</span>
const signed = (value: number | null | undefined, digits = 1) => (isNumber(value) ? <span className={polarity(value)}>{formatPercent(value, digits)}</span> : dash)
const points = (value: number | null | undefined) => (isNumber(value) ? <span className={polarity(value)}>{formatPoints(value, 1)}</span> : dash)

/** The last 21 closes as a small line, coloured by whether it ends above where it began. */
function Sparkline({ values, label }: { values: Array<number | null>; label: string }) {
  const known = values.filter(isNumber)
  if (known.length < 2) return dash
  const low = Math.min(...known)
  const span = Math.max(...known) - low || 1
  const width = 72
  const height = 20
  const path = values.map((value, index) => (isNumber(value) ? `${index * width / (values.length - 1)},${(height - 2) - (value - low) / span * (height - 4)}` : null)).filter(Boolean).join(' L')
  return <svg className={`at-spark ${known[known.length - 1] >= known[0] ? 'at-spark--up' : 'at-spark--down'}`} width={width} height={height} role="img" aria-label={label}><path d={`M${path}`} /></svg>
}

function RangeBar({ position }: { position: number | null }) {
  if (!isNumber(position)) return dash
  return <span className="mb-range" title="Where the last close sits between the 52-week low (left) and high (right)"><span className="mb-range__track"><i style={{ left: `${position * 100}%` }} /></span><small>{formatShare(position)}</small></span>
}

const VIEWS = [
  { value: 'overview', label: 'Overview' }, { value: 'trend', label: 'Trend & averages' }, { value: 'momentum', label: 'Momentum' },
  { value: 'volatility', label: 'Volatility' }, { value: 'strength', label: 'Relative strength' }, { value: 'strategies', label: 'Strategies' },
] as const
type View = typeof VIEWS[number]['value']

const num = (value: number | null | undefined, fallback: number) => (isNumber(value) ? value : fallback)
const near = (value: number | null | undefined, band: number) => isNumber(value) && Math.abs(value) <= band
const lane = (row: Row, key: string) => { const cells = row.lanes[key]; return cells?.[cells.length - 1] ?? [0, 0] }
const activeIn = (key: string) => (row: Row) => lane(row, key)[1] === 2
const sectorStrength = (row: Row, horizon: string) => (row.sector_etf ? row.strength?.[row.sector_etf]?.[horizon] ?? null : null)

/** Filters combine: a row must pass every chip that is on. `title` says exactly what the chip tests. */
const CHIPS: Array<{ key: string; label: string; group: string; title: string; test: (row: Row) => boolean }> = [
  { key: 'up', label: 'Up', group: 'Today', title: 'Up on the session', test: row => num(row.change, 0) > 0 },
  { key: 'down', label: 'Down', group: 'Today', title: 'Down on the session', test: row => num(row.change, 0) < 0 },
  { key: 'bigup', label: 'Up 2% or more', group: 'Today', title: 'Session change of +2% or more', test: row => num(row.change, 0) >= 0.02 },
  { key: 'bigdown', label: 'Down 2% or more', group: 'Today', title: 'Session change of −2% or worse', test: row => num(row.change, 0) <= -0.02 },
  { key: 'volume', label: 'Volume 1.5× usual', group: 'Today', title: 'Session volume at least 1.5 times its 20-session average', test: row => num(row.relative_volume, 0) >= 1.5 },
  { key: 'bigmove', label: 'Move beyond a typical day', group: 'Today', title: 'Session change larger than the stock’s own average daily range', test: row => isNumber(row.change) && isNumber(row.atr_pct) && Math.abs(row.change) > row.atr_pct },

  { key: 'uptrend', label: 'Uptrend', group: 'Trend', title: 'Price above a rising 50-day average that is above the 200-day', test: row => num(row.trend, 0) > 0 },
  { key: 'downtrend', label: 'Downtrend', group: 'Trend', title: 'Price below a falling 50-day average that is below the 200-day', test: row => num(row.trend, 0) < 0 },
  { key: 'pullback', label: 'Pullback in an uptrend', group: 'Trend', title: 'In an uptrend but below its 20-day average', test: row => row.trend === 1 },
  { key: 'bounce', label: 'Bounce in a downtrend', group: 'Trend', title: 'In a downtrend but above its 20-day average', test: row => row.trend === -1 },
  { key: 'newtrend', label: 'Trend 5 sessions old or less', group: 'Trend', title: 'An uptrend or downtrend that began within the last 5 sessions', test: row => num(row.trend, 0) !== 0 && row.trend_sessions <= 5 },
  { key: 'strong', label: 'Strong trend (ADX 25+)', group: 'Trend', title: 'ADX of 25 or more', test: row => num(row.adx, 0) >= 25 },
  { key: 'flat', label: 'No trend (ADX under 20)', group: 'Trend', title: 'ADX below 20', test: row => isNumber(row.adx) && row.adx < 20 },

  { key: 'above50', label: 'Above 50-day', group: 'Averages', title: 'Last close at or above its 50-day average', test: row => num(row.distance?.['50'], -1) >= 0 },
  { key: 'above200', label: 'Above 200-day', group: 'Averages', title: 'Last close at or above its 200-day average', test: row => num(row.distance?.['200'], -1) >= 0 },
  { key: 'near50', label: 'Within 2% of 50-day', group: 'Averages', title: 'Last close within 2% of its 50-day average, either side', test: row => near(row.distance?.['50'], 0.02) },
  { key: 'near200', label: 'Within 3% of 200-day', group: 'Averages', title: 'Last close within 3% of its 200-day average, either side', test: row => near(row.distance?.['200'], 0.03) },
  { key: 'stretched', label: '10%+ above 50-day', group: 'Averages', title: 'Last close more than 10% above its 50-day average', test: row => num(row.distance?.['50'], 0) > 0.1 },
  { key: 'washed', label: '10%+ below 50-day', group: 'Averages', title: 'Last close more than 10% below its 50-day average', test: row => num(row.distance?.['50'], 0) < -0.1 },
  { key: 'above200w', label: 'Above 200-week', group: 'Averages', title: 'Price at or above its 200-week average', test: row => num(row.weekly?.['200'], -1) >= 0 },
  { key: 'below200w', label: 'Below 200-week', group: 'Averages', title: 'Price below its 200-week average', test: row => num(row.weekly?.['200'], 1) < 0 },
  { key: 'near200w', label: 'Within 3% of 200-week', group: 'Averages', title: 'Price within 3% of its 200-week average, either side', test: row => near(row.weekly?.['200'], 0.03) },
  { key: 'near50w', label: 'Within 3% of 50-week', group: 'Averages', title: 'Price within 3% of its 50-week average, either side', test: row => near(row.weekly?.['50'], 0.03) },

  { key: 'rsihigh', label: 'RSI 70+', group: 'Momentum', title: 'RSI 14 at 70 or more: stretched up', test: row => num(row.rsi, 50) >= 70 },
  { key: 'rsilow', label: 'RSI 30 or less', group: 'Momentum', title: 'RSI 14 at 30 or less: stretched down', test: row => num(row.rsi, 50) <= 30 },
  { key: 'macdup', label: 'MACD rising above zero', group: 'Momentum', title: 'MACD histogram above zero and rising', test: row => row.macd?.lean === 1 },
  { key: 'macddown', label: 'MACD falling below zero', group: 'Momentum', title: 'MACD histogram below zero and falling', test: row => row.macd?.lean === -1 },
  { key: 'turnup', label: 'MACD turning up', group: 'Momentum', title: 'MACD histogram still below zero but rising', test: row => row.macd != null && !row.macd.above && row.macd.rising },
  { key: 'turndown', label: 'MACD turning down', group: 'Momentum', title: 'MACD histogram still above zero but falling', test: row => row.macd != null && row.macd.above && !row.macd.rising },

  { key: 'nearhigh', label: 'Within 5% of 52-week high', group: 'Range', title: 'Last close within 5% of its 52-week high', test: row => isNumber(row.from_high) && row.from_high >= -0.05 },
  { key: 'nearlow', label: 'Within 10% of 52-week low', group: 'Range', title: 'Last close within 10% of its 52-week low', test: row => isNumber(row.from_low) && row.from_low <= 0.1 },
  { key: 'midrange', label: 'Middle of the range', group: 'Range', title: 'Between 40% and 60% of the way from its 52-week low to its high', test: row => isNumber(row.range_position) && row.range_position >= 0.4 && row.range_position <= 0.6 },

  { key: 'beatspy', label: 'Ahead of SPY', group: 'Strength', title: 'Return over 20 sessions above SPY’s', test: row => num(row.strength?.SPY?.['20'], -1) > 0 },
  { key: 'beatsector', label: 'Ahead of its sector ETF', group: 'Strength', title: 'Return over 20 sessions above its sector ETF’s', test: row => num(sectorStrength(row, '20'), -1) > 0 },
  { key: 'leader', label: 'Top fifth over 60 sessions', group: 'Strength', title: 'Outperformed at least 80% of tracked stocks over 60 sessions', test: row => num(row.rank_60, 0) >= 0.8 },
  { key: 'laggard', label: 'Bottom fifth over 60 sessions', group: 'Strength', title: 'Outperformed at most 20% of tracked stocks over 60 sessions', test: row => isNumber(row.rank_60) && row.rank_60 <= 0.2 },
  { key: 'improving', label: 'Strength improving', group: 'Strength', title: 'Behind SPY over 20 sessions but ahead of it over the last 5', test: row => num(row.strength?.SPY?.['20'], 0) < 0 && num(row.strength?.SPY?.['5'], 0) > 0 },
  { key: 'fading', label: 'Strength fading', group: 'Strength', title: 'Ahead of SPY over 20 sessions but behind it over the last 5', test: row => num(row.strength?.SPY?.['20'], 0) > 0 && num(row.strength?.SPY?.['5'], 0) < 0 },

  { key: 'compressed', label: 'Compressed', group: 'Volatility', title: 'Band width in the lowest fifth of its stored year: often precedes a larger move', test: row => row.volatility_state === 'Compressed' },
  { key: 'expanded', label: 'Expanded', group: 'Volatility', title: 'Band width in the highest fifth of its stored year', test: row => row.volatility_state === 'Expanded' },
  { key: 'calm', label: 'Typical day under 2%', group: 'Volatility', title: 'Average daily range below 2% of price', test: row => isNumber(row.atr_pct) && row.atr_pct < 0.02 },
  { key: 'wild', label: 'Typical day over 4%', group: 'Volatility', title: 'Average daily range above 4% of price', test: row => num(row.atr_pct, 0) > 0.04 },

  { key: 'longbias', label: 'Long bias', group: 'Direction', title: 'At least four more long readings than short', test: row => row.net >= 4 },
  { key: 'shortbias', label: 'Short bias', group: 'Direction', title: 'At least four more short readings than long', test: row => row.net <= -4 },
  { key: 'mixed', label: 'Mixed', group: 'Direction', title: 'Long and short readings within one of each other', test: row => Math.abs(row.net) <= 1 },

  { key: 'setup', label: 'Any active setup', group: 'Strategies', title: 'At least one strategy has an active setup', test: row => row.active_long + row.active_short > 0 },
  { key: 'longsetup', label: 'Long setup', group: 'Strategies', title: 'At least one active long setup', test: row => row.active_long > 0 },
  { key: 'shortsetup', label: 'Short setup', group: 'Strategies', title: 'At least one active short setup', test: row => row.active_short > 0 },
  { key: 'agree', label: 'Two or more agree', group: 'Strategies', title: 'Two or more strategies active on the same side, none on the other', test: row => (row.active_long >= 2 && row.active_short === 0) || (row.active_short >= 2 && row.active_long === 0) },
  { key: 'conflict', label: 'Strategies conflict', group: 'Strategies', title: 'Active setups on both sides', test: row => row.active_long > 0 && row.active_short > 0 },
  { key: 'newsetup', label: 'New this session', group: 'Strategies', title: 'A setup that became active on the last session', test: row => row.new_today.length > 0 },
  { key: 's-momentum', label: 'Momentum pullback', group: 'Strategy', title: 'Momentum pullback is active', test: activeIn('momentum') },
  { key: 's-bearish', label: 'Bearish bounce', group: 'Strategy', title: 'Bearish bounce is active', test: activeIn('bearish') },
  { key: 's-ma', label: 'MA crossover', group: 'Strategy', title: 'A 9/21 cross within the last five bars', test: activeIn('ma') },
  { key: 's-gaps', label: 'Open gap in play', group: 'Strategy', title: 'Price at or inside an unfilled gap', test: activeIn('gaps') },
  { key: 's-fvg', label: 'Fair value gap', group: 'Strategy', title: 'Price inside or near an open fair value gap', test: activeIn('fvg') },
  { key: 's-fibonacci', label: 'At a Fibonacci level', group: 'Strategy', title: 'Price within 1.5% of a Fibonacci level of the confirmed swing', test: activeIn('fibonacci') },
]

/** The column that shows the number a filter tests. When a filter is on and the view lacks its column, the table adds it. */
const CHIP_COLUMNS: Record<string, string[]> = {
  volume: ['relvol'], bigmove: ['atr'], uptrend: ['trend'], downtrend: ['trend'], pullback: ['trend', 'd20'], bounce: ['trend', 'd20'], newtrend: ['trend'],
  above200w: ['w200'], below200w: ['w200'], near200w: ['w200'], near50w: ['w50'],
  strong: ['adx'], flat: ['adx'], above50: ['d50'], near50: ['d50'], stretched: ['d50'], washed: ['d50'], above200: ['d200'], near200: ['d200'],
  rsihigh: ['rsi'], rsilow: ['rsi'], macdup: ['macd'], macddown: ['macd'], turnup: ['macd'], turndown: ['macd'],
  nearhigh: ['fromhigh'], nearlow: ['fromlow'], midrange: ['range'],
  beatspy: ['rs-SPY-20'], beatsector: ['rs-sector-20'], leader: ['rank'], laggard: ['rank'], improving: ['rs-SPY-20', 'rs-SPY-5'], fading: ['rs-SPY-20', 'rs-SPY-5'],
  compressed: ['state'], expanded: ['state'], calm: ['atr'], wild: ['atr'], longbias: ['net'], shortbias: ['net'], mixed: ['net'],
  setup: ['setups'], longsetup: ['setups'], shortsetup: ['setups'], agree: ['setups'], conflict: ['setups'], newsetup: ['setups'],
  's-momentum': ['lane-momentum'], 's-bearish': ['lane-bearish'], 's-ma': ['lane-ma'], 's-gaps': ['lane-gaps'], 's-fvg': ['lane-fvg'], 's-fibonacci': ['lane-fibonacci'],
}

/** The Columns menu lists every column under the heading it belongs to. */
const COLUMN_GROUPS: Array<{ label: string; has: (key: string) => boolean }> = [
  { label: 'Price and range', has: key => ['close', 'change', 'spark', 'volume', 'relvol', 'range', 'fromhigh', 'fromlow'].includes(key) },
  { label: 'Trend and averages', has: key => ['trend', 'd20', 'd50', 'd200', 'w50', 'w200', 'slope', 'adx'].includes(key) },
  { label: 'Momentum', has: key => ['r5', 'r20', 'r60', 'rsi', 'macd', 'net'].includes(key) },
  { label: 'Volatility', has: key => ['hv', 'hvrank', 'state', 'atr', 'beta'].includes(key) },
  { label: 'Relative strength', has: key => key.startsWith('rs-') || key === 'rank' },
  { label: 'Strategies', has: key => key.startsWith('lane-') || key === 'setups' },
]

/** Ready-made combinations: each switches on a set of chips. */
const IDEAS: Array<{ key: string; label: string; chips: string[]; title: string }> = [
  { key: 'leaders-pullback', label: 'Leaders pulling back', chips: ['pullback', 'beatspy'], title: 'In an uptrend, dipped below the 20-day, still ahead of SPY' },
  { key: 'squeeze-up', label: 'Tight range in an uptrend', chips: ['uptrend', 'compressed'], title: 'Uptrend with volatility compressed' },
  { key: 'breakout', label: 'Pushing highs on volume', chips: ['nearhigh', 'volume', 'up'], title: 'Near the 52-week high, up today, on heavy volume' },
  { key: 'turning-up', label: 'Turning up from weakness', chips: ['turnup', 'improving'], title: 'MACD turning up while strength against SPY improves' },
  { key: 'rolling-over', label: 'Leaders losing steam', chips: ['beatspy', 'turndown', 'fading'], title: 'Ahead of SPY but momentum and recent strength are fading' },
  { key: 'breakdown', label: 'Breaking down on volume', chips: ['downtrend', 'nearlow', 'volume'], title: 'Downtrend, near the 52-week low, heavy volume' },
  { key: 'short-bounce', label: 'Downtrend bounce with a short setup', chips: ['bounce', 'shortsetup'], title: 'Bounce inside a downtrend where a short strategy is active' },
  { key: 'agreement', label: 'Strategies agree with the trend', chips: ['agree', 'strong'], title: 'Two or more strategies on one side in a strong trend' },
]

/** All Tickers: the latest session's table, or the closing table of a past session chosen in the header. */
/** The header's coverage line: the counts come from the board, so the sentence stays true when the universe changes. */
function universeText(rows: Array<{ kind: string }> | undefined): string {
  if (!rows?.length) return 'Scan and compare the stocks and ETFs this platform tracks (its own universe, not the whole market)'
  const stocks = rows.filter(row => row.kind === 'STOCK').length
  const etfs = rows.filter(row => row.kind === 'ETF').length
  const parts = [stocks ? `${stocks} stock${stocks === 1 ? '' : 's'}` : '', etfs ? `${etfs} ETF${etfs === 1 ? '' : 's'}` : ''].filter(Boolean)
  return `Scan and compare the ${parts.join(' and ') || `${rows.length} tickers`} this platform tracks (its own universe, not the whole market)`
}

export default function AllTickers() {
  const { pinned, runningSession } = useSessionDate()
  const board = useQuery({ queryKey: ['stock-research-board'], queryFn: getStockResearchBoard, staleTime: 60_000, placeholderData: keepPreviousData }).data
  const latest = board?.live?.session ?? board?.session ?? null
  if (pinned && pinned !== runningSession && latest && pinned < latest) {
    return <Suspense fallback={<div className="options-flow-page"><div className="flow-state"><Database size={20} /><div><strong>Loading the session of {pinned}</strong></div></div></div>}><TickersOverview /></Suspense>
  }
  return <AllTickersBoard />
}

// Nov 26 (user): the filter panel folds away from its top-right corner; the choice is kept in this browser.
const FILTERS_FOLDED = 'all-tickers.filters-folded'
const readFolded = () => { try { return window.localStorage.getItem(FILTERS_FOLDED) === '1' } catch { return false } }

function AllTickersBoard() {
  const [params, setParams] = useSearchParams()
  const [folded, setFoldedState] = useState(readFolded)
  const setFolded = (value: boolean) => {
    setFoldedState(value)
    try { if (value) window.localStorage.setItem(FILTERS_FOLDED, '1'); else window.localStorage.removeItem(FILTERS_FOLDED) } catch { /* storage off: this visit only */ }
  }
  // Every change of one control goes through ONE update: react-router hands the function form the parameters of the
  // current render, not an update queued just before, so two calls in a row keep only the second (Nov 26 review).
  const setParamsTo = (changes: Record<string, string>) => setParams(current => {
    const next = new URLSearchParams(current)
    for (const [name, value] of Object.entries(changes)) { if (value) next.set(name, value); else next.delete(name) }
    return next
  }, { replace: true })
  const setParam = (name: string, value: string) => setParamsTo({ [name]: value })
  // Read again every minute: during a session the API recomputes the price-based columns for each new window (in memory).
  const query = useQuery({ queryKey: ['stock-research-board'], queryFn: getStockResearchBoard, staleTime: 60_000, placeholderData: keepPreviousData })
  const board = query.data
  const rows = useMemo(() => board?.rows ?? [], [board])
  // Dec 5 (user): correlation with SPY and the rotation state come from the market board (the same cached read as
  // Market Conditions and the sector pages); without it the two columns show a dash and nothing else changes.
  const marketBoard = useQuery({ queryKey: ['market-board'], queryFn: getMarketBoard, staleTime: 60_000, retry: false, placeholderData: keepPreviousData }).data
  const marketRows = useMemo(() => new Map((marketBoard?.instruments ?? []).filter(item => item.ticker).map(item => [item.ticker as string, item])), [marketBoard])

  const view = (VIEWS.find(item => item.value === params.get('view'))?.value ?? 'overview') as View
  const kind = params.get('kind') === 'etfs' ? 'etfs' : params.get('kind') === 'all' ? 'all' : 'stocks'
  const sector = params.get('sector') ?? ''
  // Typed text is not written to the URL: the shell remounts the page on every query change (see typedFilter).
  const [typed, setTyped] = useTypedFilter('all-tickers', params.get('q') ?? '')
  const search = typed.toUpperCase()
  const grouped = params.get('group') === '1'
  const active = new Set((params.get('chips') ?? '').split(',').filter(key => CHIPS.some(chip => chip.key === key)))
  const toggle = (key: string) => { const next = new Set(active); if (next.has(key)) next.delete(key); else next.add(key); setParam('chips', [...next].join(',')) }
  // Dec 6 (user): the page opens in alphabetical order. A column chosen later sorts high to low first (the ticker A to Z);
  // its second click flips it, so the direction is written to the address both ways.
  const sortKey = params.get('sort') ?? 'ticker'
  const descending = params.get('dir') === 'desc' || (params.get('dir') !== 'asc' && sortKey !== 'ticker')
  const moreFilters = params.get('more') === '1' || [...active].some(key => !['Today', 'Trend', 'Strategies'].includes(CHIPS.find(chip => chip.key === key)?.group ?? ''))

  usePublishPageContext({
    eyebrow: 'Market · the tracked universe',
    title: 'Market Universe',
    // Dec 6 (user): say what is covered - the platform's own list of stocks and ETFs, not every listed ticker.
    detail: `${universeText(board?.rows)}: today’s move, trend, momentum, volatility, strength against SPY, QQQ and the sector ETF, and which strategies are active.`,
    status: board?.live
      ? [{ label: 'Prices', value: board.live.as_of ? `${new Date(board.live.as_of).toLocaleString('en-US', { timeZone: 'America/New_York', hour: 'numeric', minute: '2-digit' })} ET` : formatSession(board.live.session) }, { label: 'Daily results', value: board.session ? formatSession(board.session) : '—' }]
      : [{ label: 'Through', value: board?.session ?? 'Unavailable' }],
  })

  if (query.isLoading) return <div className="options-flow-page"><div className="flow-state"><Database size={20} /><div><strong>Loading All Tickers</strong><span>Reading the stored daily bars and strategy states.</span></div></div></div>
  if (!board) return <div className="options-flow-page"><div className="flow-state flow-state--warning" role="alert"><AlertTriangle size={20} /><div><strong>All Tickers unavailable</strong>
    <span>{query.error instanceof Error ? query.error.message : 'The board could not be read.'}</span>
    <button type="button" className="ov-link" onClick={() => void query.refetch()}>Try again</button></div></div></div>

  const sectors = [...new Set(rows.filter(row => row.kind === 'STOCK' && row.sector).map(row => row.sector as string))].sort()
  // The rows the chips count over: kind, sector and ticker text applied, chips not yet.
  const pool = rows.filter(row => (kind === 'all' || (kind === 'etfs' ? row.kind === 'ETF' : row.kind === 'STOCK')) && (!sector || row.sector === sector) && (!search || row.ticker.includes(search)))
  const passes = (row: Row, skip?: string) => CHIPS.every(chip => chip.key === skip || !active.has(chip.key) || chip.test(row))
  const shown = pool.filter(row => passes(row))
  // A chip's number is how many rows would be listed with it on, given every other chip that is on.
  const countWith = (key: string) => { const chip = CHIPS.find(item => item.key === key)!; return pool.filter(row => passes(row, key) && chip.test(row)).length }

  const TICKER: Column = { key: 'ticker', label: 'Ticker', left: true, value: row => row.ticker, cell: row => (
    <span className="at-ticker"><Link to={`/ticker/${row.ticker}`} title={`Open ${row.ticker} chart and trade plan`}>{row.ticker}</Link>
      {!grouped && <small>{row.kind === 'ETF' ? 'ETF' : sectorName(row.sector)}</small>}
      <Link className="at-research" to={`/stocks/research?ticker=${row.ticker}`} title={`Research ${row.ticker}`} aria-label={`Research ${row.ticker}`}>research →</Link></span>
  ) }
  const LAST: Column = { key: 'close', label: 'Last', live: true, value: row => row.close, cell: row => <b>{formatPrice(row.close)}</b> }
  const CHANGE: Column = { key: 'change', label: board.live ? 'Today' : 'Last session', live: true, value: row => row.change, cell: row => signed(row.change, 2) }
  const TREND: Column = { key: 'trend', label: 'Trend', title: 'Price against its 20, 50 and 200-day averages, and for how many sessions', left: true,
    value: row => (row.trend == null ? null : row.trend * 1000 + row.trend_sessions * Math.sign(row.trend || 1)),
    live: true, cell: row => <span className={polarity(row.trend)}>{row.trend_label}{row.trend != null && <small className="db-inline">{row.trend_sessions}d</small>}</span> }
  const NET: Column = { key: 'net', label: 'Direction', title: 'Long readings minus short readings across trend, momentum, relative strength and strategies', value: row => row.net,
    cell: row => <><b className={polarity(row.net)}>{row.net > 0 ? '+' : ''}{row.net}</b><small className="db-inline">{row.direction}</small></> }
  const against = (name: 'SPY' | 'QQQ' | 'sector', horizon: string, bar = false): Column => {
    const pick = (row: Row) => (name === 'sector' ? sectorStrength(row, horizon) : row.strength?.[name]?.[horizon] ?? null)
    const label = name === 'sector' ? 'sector ETF' : name
    return { key: `rs-${name}-${horizon}`, label: `${horizon} vs ${label}`, live: true, title: `Return over ${horizon} sessions minus ${name === 'sector' ? 'its sector ETF' : name}’s`, value: pick,
      cell: row => (bar ? <Diverging value={pick(row)} end={scaleEnd(shown.map(pick).filter(isNumber), 1)} points /> : <>{points(pick(row))}{name === 'sector' && row.sector_etf ? <small className="db-inline">{row.sector_etf}</small> : null}</>) }
  }
  const distance = (length: string): Column => ({ key: `d${length}`, label: `From ${length}-day`, live: true, title: `Price against its ${length}-day average (the average is that of the last close)`, value: row => row.distance?.[length] ?? null, cell: row => signed(row.distance?.[length]) })
  const ret = (sessions: string): Column => ({ key: `r${sessions}`, label: `${sessions}-session return`, live: true, title: `Return over ${sessions} sessions`, value: row => row.returns?.[sessions] ?? null, cell: row => signed(row.returns?.[sessions]) })
  const CORR: Column = { key: 'corr', label: 'Corr to SPY', title: 'Correlation of its daily returns with SPY’s over 60 sessions: near 1 it moves with the market, near 0 on its own',
    value: row => marketRows.get(row.ticker)?.statistics?.SPY?.correlation ?? null, cell: row => {
      const value = marketRows.get(row.ticker)?.statistics?.SPY?.correlation
      return isNumber(value) ? value.toFixed(2) : dash
    } }
  const ROTATION: Column = { key: 'rotation', label: 'Rotation vs SPY', left: true,
    title: '20-session strength against SPY (leading or lagging) and its change over 5 sessions (strengthening, weakening, improving, deteriorating)',
    value: row => ROTATION_ORDER[marketRows.get(row.ticker)?.rotation?.SPY?.state ?? ''] ?? null, cell: row => {
      const state = marketRows.get(row.ticker)?.rotation?.SPY?.state
      return state ? <span className={`mb-state ${state.startsWith('LEADING') ? 'mb-up' : 'mb-down'}`}>{STATE_LABELS[state] ?? state}</span> : dash
    } }
  const RANGE: Column = { key: 'range', label: '52-week range', live: true, value: row => row.range_position, cell: row => <RangeBar position={row.range_position} /> }
  const SPARK: Column = { key: 'spark', label: '20-session line', live: true, title: 'Last 20 sessions of closes', value: row => row.returns?.['20'] ?? null, cell: row => <Sparkline values={row.spark ?? []} label={`${row.ticker} last 20 sessions`} /> }
  // Nov 26 (user): one "Volume" column showed shares but sorted by the multiple of the average; two columns, each sorting
  // by the number it shows.
  const VOLUME: Column = { key: 'volume', label: 'Volume', title: 'Shares traded in the last completed session', value: row => (isNumber(row.volume) ? row.volume : null),
    cell: row => (isNumber(row.volume) ? formatCompact(row.volume).replace(/^\+/, '') : dash) }
  const RELVOL: Column = { key: 'relvol', label: 'Volume vs usual', title: 'Volume of the last completed session against its 20-session average; 1.5× or more is marked', value: row => row.relative_volume,
    cell: row => (isNumber(row.relative_volume) ? <span className={row.relative_volume >= 1.5 ? 'at-hot' : ''}>{row.relative_volume.toFixed(1)}×</span> : dash) }
  const SETUPS: Column = { key: 'setups', label: 'Setups', title: 'Strategies with an active setup: long and short', value: row => row.active_long - row.active_short + (row.active_long + row.active_short) / 100,
    cell: row => (row.active_long + row.active_short === 0 ? dash : <><i className="mb-up">▲{row.active_long}</i> <i className="mb-down">▼{row.active_short}</i>{row.new_today.length > 0 && <small className="db-inline at-hot" title={`New this session: ${row.new_today.join(', ')}`}>new</small>}</>) }
  const strip = (key: string, label: string): Column => ({ key: `lane-${key}`, label, title: `${label}: last ${board.sessions.length} sessions; above the line long, below short; faint = context only`,
    value: row => { const cell = lane(row, key); return cell[1] === 2 ? cell[0] * 2 : cell[0] * 0.5 },
    cell: row => <LaneStrip cells={row.lanes[key] ?? []} width={60} height={14} label={`${row.ticker} ${label}`} /> })

  const weekly = (length: string): Column => ({ key: `w${length}`, label: `From ${length}-week`, live: true, title: `Price against its ${length}-week average; empty when fewer than ${length} weekly bars are stored`, value: row => row.weekly?.[length] ?? null, cell: row => signed(row.weekly?.[length]) })
  const columns: Record<View, Column[]> = {
    overview: [LAST, CHANGE, SPARK, VOLUME, RELVOL, TREND, NET, against('SPY', '20', true), RANGE, SETUPS],
    trend: [LAST, CHANGE, TREND, distance('20'), distance('50'), distance('200'), weekly('50'), weekly('200'),
      { key: 'slope', label: '50-day slope', title: 'Change of the 50-day average over 20 sessions', value: row => row.slope50, cell: row => signed(row.slope50) },
      { key: 'adx', label: 'ADX', title: 'Trend strength: below 20 there is no trend to speak of', value: row => row.adx, cell: row => (isNumber(row.adx) ? <span className={row.adx < 20 ? 'mb-faint' : ''}>{row.adx.toFixed(0)}</span> : dash) }, RANGE],
    momentum: [LAST, CHANGE, ret('5'), ret('20'), ret('60'),
      { key: 'rsi', label: 'RSI 14', title: 'Above 70 stretched up, below 30 stretched down', value: row => row.rsi, cell: row => (isNumber(row.rsi) ? <span className={row.rsi >= 70 ? 'mb-up' : row.rsi <= 30 ? 'mb-down' : ''}>{row.rsi.toFixed(0)}</span> : dash) },
      { key: 'macd', label: 'MACD', left: true, title: 'MACD histogram against zero and its direction', value: row => row.macd?.lean ?? null,
        cell: row => (row.macd ? <span className={polarity(row.macd.lean)}>{row.macd.above ? 'Above' : 'Below'} zero, {row.macd.rising ? 'rising' : 'falling'}</span> : dash) }, NET, SPARK],
    volatility: [LAST, CHANGE,
      { key: 'hv', label: 'Volatility', title: 'Annualised from the last 20 daily returns', value: row => row.hv20, cell: row => formatShare(row.hv20) },
      { key: 'hvrank', label: 'Rank in the year', title: 'Share of the stock’s stored sessions with lower volatility', value: row => row.hv_percentile, cell: row => formatShare(row.hv_percentile) },
      { key: 'state', label: 'State', left: true, title: 'Compressed = band width in the lowest fifth of the year; expanded = the highest fifth', value: row => row.band_rank, cell: row => row.volatility_state ?? dash },
      { key: 'atr', label: 'Typical day', title: 'Average daily range (ATR 14) as a share of price', value: row => row.atr_pct, cell: row => (isNumber(row.atr_pct) ? `±${formatShare(row.atr_pct, 1)}` : dash) },
      { key: 'beta', label: 'Beta to SPY', value: row => row.beta, cell: row => row.beta?.toFixed(2) ?? dash }, VOLUME, RELVOL, RANGE],
    strength: [LAST, CHANGE, against('SPY', '20', true), against('QQQ', '20'), against('sector', '20'), against('SPY', '5'), against('SPY', '60'),
      { key: 'rank', label: '60-session rank', live: true, title: 'Share of tracked stocks it outperformed over 60 sessions', value: row => row.rank_60, cell: row => (row.kind === 'ETF' ? dash : formatShare(row.rank_60)) },
      { key: 'beta', label: 'Beta to SPY', value: row => row.beta, cell: row => row.beta?.toFixed(2) ?? dash }, CORR, ROTATION],
    strategies: [LAST, CHANGE, ...board.strategies.map(item => strip(item.key, item.label.replace(' 9/21', ''))), SETUPS, NET],
  }
  // Every column any view has, plus the two 52-week distances, by key: what a filter or the Columns menu can add.
  const FROMHIGH: Column = { key: 'fromhigh', label: 'From 52-week high', live: true, title: 'Price against its 52-week high', value: row => row.from_high, cell: row => signed(row.from_high) }
  const FROMLOW: Column = { key: 'fromlow', label: 'From 52-week low', live: true, title: 'Price against its 52-week low', value: row => row.from_low, cell: row => signed(row.from_low) }
  const registry = new Map<string, Column>()
  ;[...VIEWS.flatMap(item => columns[item.value]), FROMHIGH, FROMLOW, against('QQQ', '5'), against('QQQ', '60'), against('sector', '5'), against('sector', '60')]
    .forEach(column => { if (!registry.has(column.key)) registry.set(column.key, column) })
  const list = (name: string) => (params.get(name) ?? '').split(',').filter(key => registry.has(key))
  const added = list('cols')
  const hidden = new Set(list('hide'))
  const base = columns[view].map(column => column.key)
  // Columns a filter brings in: the number behind every filter that is on, when the view does not already show it.
  const fromFilters = [...new Set([...active].flatMap(key => CHIP_COLUMNS[key] ?? []))].filter(key => registry.has(key) && !base.includes(key))
  const keys = [...new Set([...base.filter(key => !hidden.has(key)), ...fromFilters, ...added.filter(key => !hidden.has(key))])]
  const visible = [TICKER, ...keys.map(key => registry.get(key) as Column)]
  const toggleColumn = (key: string) => {
    const flip = (name: string, on: boolean) => { const next = new Set(list(name)); if (on) next.add(key); else next.delete(key); return { [name]: [...next].join(',') } }
    if (keys.includes(key)) setParamsTo(base.includes(key) ? flip('hide', true) : flip('cols', false))
    else setParamsTo({ ...flip('hide', false), ...(base.includes(key) ? {} : flip('cols', true)) })
  }
  const sorter = visible.find(column => column.key === sortKey) ?? visible.find(column => column.key === 'net') ?? visible[1]
  const order = (first: Row, second: Row) => {
    const a = sorter.value(first)
    const b = sorter.value(second)
    if (a == null || b == null) return a == null ? (b == null ? 0 : 1) : -1
    const compared = typeof a === 'string' ? a.localeCompare(b as string) : (a as number) - (b as number)
    return descending ? -compared : compared
  }
  const sorted = [...shown].sort(order)
  const groupOf = (row: Row) => (row.kind === 'ETF' ? 'ETFs' : sectorName(row.sector))
  const groups = grouped ? [...new Set(sorted.map(groupOf))].sort().map(name => ({ name, rows: sorted.filter(row => groupOf(row) === name) })) : [{ name: '', rows: sorted }]
  const noun = kind === 'etfs' ? 'ETFs' : kind === 'all' ? 'tickers' : 'stocks'
  const chipGroups = [...new Set(CHIPS.map(chip => chip.group))].filter(group => moreFilters || ['Today', 'Trend', 'Strategies'].includes(group))
  const idea = IDEAS.find(item => item.chips.length === active.size && item.chips.every(key => active.has(key)))

  return (
    <div className="options-flow-page ov-page mb-page sr-page at-page">
      <section className="ov-command" aria-label="Market Universe controls">
        <Segmented label="View" value={view} onChange={value => setParamsTo({ view: value === 'overview' ? '' : value, ...(columns[value].some(column => column.key === sortKey) ? {} : { sort: '' }) })} options={VIEWS.map(item => ({ ...item }))} />
        <Segmented label="Show" value={kind} onChange={value => setParam('kind', value === 'stocks' ? '' : value)} options={[{ value: 'stocks', label: 'Stocks' }, { value: 'etfs', label: 'ETFs' }, { value: 'all', label: 'All' }]} />
        <label className="ov-control ov-control--select"><span>Sector</span>
          <select aria-label="Sector" value={sector} onChange={event => setParam('sector', event.target.value)}><option value="">All sectors</option>{sectors.map(name => <option key={name} value={name}>{sectorName(name)}</option>)}</select></label>
        <label className="ov-control ov-control--select sr-pick"><span>Ticker</span>
          <input aria-label="Filter by ticker" placeholder="Filter" value={typed} spellCheck={false} autoComplete="off" onChange={event => setTyped(event.target.value.trim().toUpperCase())} /></label>
        <label className="ov-control ov-control--select"><span>Ideas</span>
          <select aria-label="Ready-made filter combinations" value={idea?.key ?? ''} title={idea?.title} onChange={event => setParam('chips', IDEAS.find(item => item.key === event.target.value)?.chips.join(',') ?? '')}>
            <option value="">{active.size && !idea ? 'Custom filters' : 'None'}</option>{IDEAS.map(item => <option key={item.key} value={item.key} title={item.title}>{item.label}</option>)}</select></label>
        {/* Two icon buttons at the end of the row, as the current All Tickers page has its column gear: grouping and columns. */}
        <div className="at-tools">
          <button type="button" className={`at-icon${grouped ? ' is-on' : ''}`} aria-pressed={grouped} aria-label="Group by sector" title={grouped ? 'Grouped by sector: select to list all together' : 'Group by sector'}
            onClick={() => setParam('group', grouped ? '' : '1')}><ListTree size={17} strokeWidth={2} aria-hidden="true" /></button>
        <details className="at-columns" open={params.get("showcols") === "1" || undefined}>
          <summary className={`at-icon${added.length + hidden.size > 0 ? ' is-on' : ''}`} aria-label={`Choose columns (${keys.length} shown${added.length + hidden.size > 0 ? ', changed' : ''})`}
            title={`Choose columns · ${keys.length} shown${added.length + hidden.size > 0 ? ' (changed)' : ''}`}><Settings size={17} strokeWidth={2} aria-hidden="true" /></summary>
          <div role="group" aria-label="Columns shown in this view">
            {[...COLUMN_GROUPS, { label: 'Other', has: (key: string) => !COLUMN_GROUPS.some(group => group.has(key)) }].map(group => {
              const members = [...registry.values()].filter(column => group.has(column.key))
              if (!members.length) return null
              return (
                <fieldset key={group.label}>
                  <legend>{group.label}<small>{members.filter(column => keys.includes(column.key)).length} of {members.length}</small></legend>
                  {members.map(column => {
                    const locked = fromFilters.includes(column.key)
                    return <label key={column.key} title={locked ? 'Shown because a filter that tests it is on' : column.title}>
                      <input type="checkbox" checked={keys.includes(column.key)} disabled={locked} onChange={() => toggleColumn(column.key)} />{column.label}{locked ? ' · filter' : ''}</label>
                  })}
                </fieldset>
              )
            })}
            {added.length + hidden.size > 0 && <button type="button" className="ov-link" onClick={() => setParams(current => { const next = new URLSearchParams(current); next.delete('cols'); next.delete('hide'); return next }, { replace: true })}>Back to this view’s columns</button>}
          </div>
        </details>
        </div>
      </section>

      <section className={`at-chips${folded ? ' is-folded' : ''}`} aria-label="Filters: every selected filter must hold. The number is how many would be listed with it on.">
        <button type="button" className="ov-link at-chips__toggle" aria-expanded={!folded} aria-controls="at-filter-groups" onClick={() => setFolded(!folded)}
          title={folded ? 'Show the filters' : 'Fold the filters away; filters that are on stay on'}>
          {folded ? <>Show filters<ChevronDown size={14} aria-hidden="true" /></> : <>Hide filters<ChevronUp size={14} aria-hidden="true" /></>}</button>
        {folded ? (
          <div className="at-chips__group at-chips__folded" id="at-filter-groups"><em>Filters</em>
            {active.size === 0 ? <span>None on · {pool.length} {noun} listed</span>
              : [...active].map(key => { const chip = CHIPS.find(item => item.key === key)!; return <button key={key} type="button" className="is-on" title={`${chip.title}. Select to switch it off.`} aria-pressed onClick={() => toggle(key)}>{chip.label} ×</button> })}
            {idea && <span>{idea.label}</span>}
            {(active.size > 0 || sector || search) && <button type="button" className="ov-link" onClick={() => { setTyped(''); setParams(current => { const next = new URLSearchParams(current); ['chips', 'sector', 'q'].forEach(name => next.delete(name)); return next }, { replace: true }) }}>Clear filters</button>}
          </div>
        ) : <div className="at-chips__body" id="at-filter-groups">
        {chipGroups.map(group => (
          <div key={group} className="at-chips__group"><em>{group}</em>
            {CHIPS.filter(chip => chip.group === group).map(chip => {
              const count = countWith(chip.key)
              return <button key={chip.key} type="button" title={chip.title} className={`${active.has(chip.key) ? 'is-on' : ''}${count === 0 ? ' is-empty' : ''}`} aria-pressed={active.has(chip.key)} onClick={() => toggle(chip.key)}>{chip.label}<b>{count}</b></button>
            })}</div>
        ))}
        <div className="at-chips__foot">
          <button type="button" className="ov-link" onClick={() => setParam('more', moreFilters ? '' : '1')} disabled={moreFilters && params.get('more') !== '1'}>{moreFilters ? 'Fewer filters' : `More filters (${CHIPS.length - CHIPS.filter(chip => ['Today', 'Trend', 'Strategies'].includes(chip.group)).length})`}</button>
          {(active.size > 0 || sector || search) && <button type="button" className="ov-link" onClick={() => { setTyped(''); setParams(current => { const next = new URLSearchParams(current); ['chips', 'sector', 'q'].forEach(name => next.delete(name)); return next }, { replace: true }) }}>Clear filters</button>}
          {idea && <span>{idea.label}: {idea.title.toLowerCase()}.</span>}
        </div>
        </div>}
      </section>

      <Section icon={<Table2 size={17} />} title={`${sorted.length} of ${pool.length} ${noun} · ${VIEWS.find(item => item.value === view)?.label}`}
        detail={`Select a column heading to sort. ${board.live ? `● uses today’s price so far (${board.live.tickers} of ${rows.length} tickers); volume, volatility, momentum readings, direction and strategy setups are as of the last close (${board.session ? formatSession(board.session) : '—'}).` : `Everything is as of the last close (${board.session ? formatSession(board.session) : '—'}).`} A tinted column was added by a filter and shows the number it tests. The ticker opens its chart; “research” opens Stocks Research.`}>
        <div className="flow-table-wrap at-wrap"><table className="flow-table mb-table sr-table at-table">
          <thead><tr>{visible.map(column => (
            <th key={column.key} scope="col" title={fromFilters.includes(column.key) ? `${column.title ?? column.label} · shown because a filter that tests it is on` : column.title} className={`${column.left ? 'at-left' : ''}${fromFilters.includes(column.key) ? ' at-fromfilter' : ''}`} aria-sort={sorter.key === column.key ? (descending ? 'descending' : 'ascending') : undefined}>
              <button type="button" className={`flow-sort${sorter.key === column.key ? ' is-active' : ''}`}
                onClick={() => { if (sorter.key === column.key) setParam('dir', descending ? 'asc' : 'desc'); else setParamsTo({ sort: column.key, dir: column.key === 'ticker' ? 'asc' : '' }) }}>
                {column.live && board.live && <i className="at-live" title="Uses today’s price so far" aria-label="today so far">● </i>}{column.label}{sorter.key === column.key ? (descending ? ' ↓' : ' ↑') : ''}</button>
            </th>
          ))}</tr></thead>
          <tbody>{groups.map(group => (
            <Fragment key={group.name}>
              {grouped && <tr className="at-group"><th scope="rowgroup" colSpan={visible.length}>{group.name}<small> · {group.rows.length} · {group.rows.filter(row => num(row.change, 0) > 0).length} up · average today {formatPercent(group.rows.reduce((sum, row) => sum + num(row.change, 0), 0) / Math.max(1, group.rows.length), 2)}</small></th></tr>}
              {group.rows.map(row => <tr key={row.ticker}>{visible.map(column => <td key={column.key} className={`${column.left ? 'at-left' : ''}${fromFilters.includes(column.key) ? ' at-fromfilter' : ''}`}>{column.cell(row)}</td>)}</tr>)}
            </Fragment>
          ))}</tbody>
        </table></div>
        {!sorted.length && <p className="ov-empty">No ticker passes these filters.</p>}
      </Section>
    </div>
  )
}
