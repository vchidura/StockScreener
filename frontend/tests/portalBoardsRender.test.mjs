import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import Module from 'node:module'
import { fileURLToPath } from 'node:url'
import path from 'node:path'
import test from 'node:test'
import ts from 'typescript'
import React from 'react'
import { renderToStaticMarkup } from 'react-dom/server'

// Renders the Market Conditions and Dashboard (new) pages to markup against a board produced by the backend's own
// `build_market_board` (tests/fixtures/marketBoard.json; to regenerate, run the builder as described in the file's
// `generated_by`). The query hooks are replaced by a lookup, and a measured width is supplied so the charts draw.
const require = createRequire(import.meta.url)
const root = fileURLToPath(new URL('../src/', import.meta.url))
const board = JSON.parse(readFileSync(new URL('./fixtures/marketBoard.json', import.meta.url), 'utf8'))
// Stocks Research: a board and one stock produced by the backend's `stock_research.Universe` (see `generated_by`).
const research = JSON.parse(readFileSync(new URL('./fixtures/stockResearch.json', import.meta.url), 'utf8'))

const answer = key => {
  const source = globalThis.__boardQueries?.[key[0]]
  const value = typeof source === 'function' ? source(key) : source
  const failed = value instanceof Error
  return { data: failed ? undefined : value, isLoading: false, isFetching: false, isError: failed, error: failed ? value : null,
    isPlaceholderData: false, dataUpdatedAt: 0, refetch: () => {} }
}
const stubs = {
  react: { ...React, useState: initial => (initial === 0 ? [960, () => {}] : React.useState(initial)) },
  '@tanstack/react-query': { keepPreviousData: 'keep', useQuery: options => answer(options.queryKey), useQueries: ({ queries }) => queries.map(options => answer(options.queryKey)) },
  'react-router-dom': {
    Link: ({ to, children, ...rest }) => React.createElement('a', { href: to, ...rest }, children),
    useSearchParams: () => [new URLSearchParams(globalThis.__boardSearch ?? ''), () => {}],
  },
  'lucide-react': new Proxy({}, { get: () => () => null }),
  '../services/api': {}, '../services/stockDiscovery': {},
  '../services/portalIdentity': { usePortalIdentity: () => globalThis.__boardIdentity ?? null },
  '../layout/pageContext': { usePublishPageContext: () => {} },
  '../layout/sessionDate': { useSessionDate: () => globalThis.__boardSessionDate ?? { pinned: null, runningSession: null } },
  './TickersOverview': { default: () => React.createElement('div', null, 'closing table of a past session') },
}

function compile(file) {
  const filename = path.join(root, file)
  const module = new Module(filename)
  module.filename = filename
  module.paths = Module._nodeModulePaths(path.dirname(filename))
  module.require = specifier => {
    if (specifier.endsWith('.css')) return {}
    if (specifier === './marketBoardModel') return compile('pages/marketBoardModel.ts')
    if (specifier === './MarketConditionsPage') return compile('pages/MarketConditionsPage.tsx')
    if (specifier === './StockResearchPage') return compile('pages/StockResearchPage.tsx')
    if (specifier === './typedFilter') return compile('pages/typedFilter.ts')
    if (specifier === './IndexBand') return compile('pages/IndexBand.tsx')
    if (specifier === './patternWatchNavigation') return compile('pages/patternWatchNavigation.ts')
    if (specifier === './InstrumentQuote') return compile('pages/InstrumentQuote.tsx')
    if (specifier === './ExpectedMoves') return compile('pages/ExpectedMoves.tsx')
    if (specifier === './expectedMovesModel') return compile('pages/expectedMovesModel.ts')
    if (specifier === './sectorInsideModel') return compile('pages/sectorInsideModel.ts')
    if (specifier === './SectorPerformancePage') return compile('pages/SectorPerformancePage.tsx')
    return Object.hasOwn(stubs, specifier) ? stubs[specifier] : require(specifier)
  }
  module._compile(ts.transpileModule(readFileSync(filename, 'utf8'), {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022, jsx: ts.JsxEmit.ReactJSX },
  }).outputText, filename)
  return module.exports
}

const render = (page, queries, search = '', identity = null) => {
  globalThis.__boardQueries = queries
  globalThis.__boardSearch = search
  globalThis.__boardIdentity = identity
  return renderToStaticMarkup(React.createElement(page))
}
const open = Date.UTC(2026, 10, 20, 14, 30) / 1000
const bars = base => Array.from({ length: 6 }, (_, index) => ({ time: open + 300 * index, open: base + index, high: base + index + 1, low: base + index - 1, close: base + index + (index % 2 ? 0.5 : -0.5), volume: 1000 + index }))
const tide = underlyer => ({
  contract: 'options-tide-v1', available: true, reason: null, underlyer, underlyers: ['AAPL', 'IWM', 'NVDA', 'QQQ', 'SPY', 'TSLA'], session_date: '2026-11-20', bucket_seconds: 300,
  buckets: [0, 1, 2].map(index => ({ time: open + 300 * index, call_net_premium: 1000, put_net_premium: -500, cumulative_call_net_premium: 1000 * (index + 1), cumulative_put_net_premium: -500 * (index + 1), cumulative_net_volume: 10 * (index + 1) })),
  totals: { call_net_premium: 3000, put_net_premium: -1500, net_volume: 30, prints: 40, prints_in_net: 30, premium_in_net: 9000, premium_inside_spread: 2000, premium_multi_leg: 1000, premium_other: 0, premium_in_net_fraction: 0.75 },
  observed_through: '2026-11-20T20:55:00+00:00', definition: '',
})

const MarketConditions = compile('pages/MarketConditionsPage.tsx').default
const SectorPerformance = compile('pages/SectorPerformancePage.tsx').default
const Dashboard = compile('pages/DashboardNext.tsx').default
const StockResearch = compile('pages/StockResearchPage.tsx').default
const AllTickers = compile('pages/AllTickersBoard.tsx').default
const SectorIntelligence = compile('pages/SectorIntelligence.tsx').default

const volatility = key => ({ contract: 'index-volatility-v1', underlyer: key[1], tenor_days: 30, available: true, reason: null, note: '',
  history_label: 'RECONSTRUCTED_FROM_OPTION_DAILY_AGGS', current: { session: '2026-11-20', iv: 0.1729, source: 'CHAIN' },
  lookback: { sessions: 252, with_value: 233, missing: 19, start: '2025-11-21', end: '2026-11-20', low: 0.11, high: 0.29, iv_rank: 0.3439, iv_percentile: 0.84 },
  sources: ['CHAIN', 'RECONSTRUCTED'], series: [] })

test('Dec 5: Market Conditions shows the yardstick volatility strip and the 20/50/200-day regime lines', () => {
  // The fixture predates the regime block: one SPY row whose averages are scaled closes.
  const spy = board.instruments.find(item => item.key === 'SPY').series
  const scaled = factor => spy.map(value => value == null ? null : value * factor)
  const regime = { reference: 'SPY', markets: [{ ticker: 'SPY', label: 'S&P 500', trend: null, day: null,
    typical_move: { calm: null, volatile: null, calm_sessions: 0, volatile_sessions: 0 },
    average_series: scaled(0.97), average20_series: scaled(1.01), average50_series: scaled(0.99) }] }
  const html = render(MarketConditions, { 'market-board': { ...board, regime }, 'index-volatility': volatility })
  for (const text of ['SPY implied volatility', '17.29%', '30-day at the money · close Nov 20', 'SPY historic volatility', 'IV rank', '34.39%',
    '11.0% to 29.0% over 233 sessions (19 without a value)', 'IV percentile', '84%', 'of 233 sessions had lower IV', '20, 50 and 200-day averages']) {
    assert.ok(html.includes(text), text)
  }
  assert.ok(!html.includes('Trend mix') && !html.includes('Strategy setups'), 'the stock tiles moved to Sector Performance')
  assert.ok(!html.includes('Measure against'), 'Market Conditions has an Index control, not a yardstick')

  // Dec 5 (user): one Index control drives the tiles, the regime chart, expected moves and the default tide; IWM included.
  const iwm = board.instruments.find(item => item.key === 'IWM')
  assert.ok(iwm, 'the fixture tracks IWM')
  const withIwm = { ...regime, markets: [...regime.markets, { ...regime.markets[0], ticker: 'QQQ', label: 'Nasdaq 100' }, { ...regime.markets[0], ticker: 'IWM', label: 'Russell 2000' }] }
  const moves = key => ({ contract: 'index-expected-moves-v1', underlyer: key[1], periods: ['daily'], note: '', reason: null, bars: [], bands: { daily: [], weekly: [], monthly: [] } })
  const picked = render(MarketConditions, { 'market-board': { ...board, regime: withIwm }, 'index-volatility': volatility, 'expected-moves': moves,
    'market-board-intraday': key => bars(key[1] === 'SPY' ? 100 : 50), 'options-tide': key => tide(key[1]) }, 'index=IWM')
  for (const text of ['IWM implied volatility', 'IWM historic volatility', 'IWM close and its 20, 50 and 200-day averages', 'Expected moves · IWM',
    'No stored daily bars for IWM', 'Market tide · IWM']) {
    assert.ok(picked.includes(text), text)
  }
  // Dec 5 (user): the sector ranking line left the banner (Sector Performance carries it); the tides come before expected moves.
  assert.ok(!picked.includes('Strongest against'), 'no sector ranking in the Market Conditions banner')
  assert.ok(picked.indexOf('Market tide · IWM') < picked.indexOf('Options tide') && picked.indexOf('Options tide') < picked.indexOf('Expected moves · IWM'), 'tides above expected moves')
  assert.match(picked, /href="\/sector-performance\?range=63"/)
  // Dec 5 (second look): each chart keeps its own picker, starting on the top Index (IWM here).
  assert.equal((picked.match(/aria-label="Chart"/g) ?? []).length, 0, 'the regime cards pick the chart (no separate picker)')
  assert.equal((picked.match(/role="group" aria-label="Index"/g) ?? []).length, 4, 'top Index + expected moves + market tide + options tide')
  assert.equal((picked.match(/<button type="button" class="active" aria-pressed="true">IWM<\/button>/g) ?? []).length, 4, 'every picker starts on IWM')
  assert.match(picked, /class="mb-regime-card is-selected" aria-pressed="true"><span class="mb-regime-card__name"><strong>IWM/, 'and so does the regime chart')
  assert.doesNotMatch(picked, /NaN|undefined|Infinity/)
  // An address from before the Index control keeps working.
  assert.ok(render(MarketConditions, { 'market-board': { ...board, regime: withIwm }, 'index-volatility': volatility }, 'bench=QQQ').includes('QQQ implied volatility'))

  const failed = render(MarketConditions, { 'market-board': board, 'index-volatility': new Error('busy') })
  assert.ok(failed.includes('Implied volatility unavailable'))
  assert.doesNotMatch(html + failed, /NaN|undefined|Infinity/)
})

test('Market Conditions draws the market-wide panels from a backend-built board', () => {
  const html = render(MarketConditions, { 'market-board': board, 'market-board-intraday': key => bars(key[1] === 'SPY' ? 100 : 50), 'options-tide': key => tide(key[1]) })
  for (const text of ['Index', 'Chart range', 'Market tide', 'Options tide', 'Expected moves', 'How to read this page', 'Sector Performance']) {
    assert.ok(html.includes(text), text)
  }
  // Dec 5 (user): the sector and stock reads moved to Sector Performance.
  for (const text of ['Sector focus', 'Rotation map', 'Sector board', 'Seasonality by month', 'Breadth of the tracked stocks', 'Stocks against SPY']) {
    assert.ok(!html.includes(text), `not on Market Conditions: ${text}`)
  }
  assert.ok((html.match(/<svg/g) ?? []).length >= 2, 'charts are drawn')
  // Dec 5 (user): both tides follow the Index only; no ticker pickers on this page.
  for (const picker of ['Market tide ticker', 'Other options underlyings', 'aria-label="Underlying"']) assert.ok(!html.includes(picker), picker)
  assert.match(html, /href="\/sector-performance\?range=63"/)
  assert.doesNotMatch(html, /NaN|undefined|Infinity/)
})

test('Dec 5: Market regime is one compact card per index with what the chart does not show; a card charts its index', () => {
  const spy = board.instruments.find(item => item.key === 'SPY').series
  const scaled = factor => spy.map(value => value == null ? null : value * factor)
  const market = (ticker, label, above, state, factor) => ({ ticker, label,
    trend: { above, average: 1, distance: above ? 0.042 : -0.031, sessions: 1, since: '2026-11-20', complete: true },
    day: { move: -0.0151, usual_move: 0.0049, sessions: 252, state },
    typical_move: { calm: 0.0042, volatile: 0.0105, calm_sessions: 140, volatile_sessions: 110 },
    average_series: scaled(factor), average20_series: scaled(1.01), average50_series: scaled(0.99) })
  const regime = { reference: 'SPY', markets: [market('SPY', 'S&P 500', false, 'VOLATILE', 1.02), market('QQQ', 'Nasdaq 100', true, 'CALM', 0.97)] }
  const html = render(MarketConditions, { 'market-board': { ...board, regime }, 'index-volatility': volatility })
  assert.equal((html.match(/class="mb-regime-card[ "]/g) ?? []).length, 2, 'one card per index')
  assert.match(html, /<button type="button" class="mb-regime-card is-selected" aria-pressed="true"><span class="mb-regime-card__name"><strong>SPY<\/strong>S&amp;P 500<\/span>/)
  assert.match(html, /▼ 3\.1% below the 200-day<small>1 session<\/small>/)
  assert.match(html, /<i class="mb-warn"[^>]*>Session -1\.51% · 3\.1× usual<\/i>/, 'calm / volatile is one fact, not a class')
  assert.match(html, />IV 17\.3% · rank 34%<\/i>/)
  assert.match(html, /50-day (above|below) 200-day/)
  assert.match(html, /off its high|At its 52-week high/)
  assert.match(html, /vs SPY<\/i>/, 'QQQ’s card carries its 20 sessions against SPY')
  for (const gone of ['mb-scorecard', 'mb-ribbon', 'mb-regime-box', 'Typical calm day', 'Growth vs broad']) assert.ok(!html.includes(gone), gone)
  assert.doesNotMatch(html, /NaN|undefined|Infinity/)
})

test('Sector Performance draws every sector and stock panel from a backend-built board', () => {
  const html = render(SectorPerformance, { 'market-board': board, 'stock-research-board': research.board })
  for (const text of ['Trend mix · tracked stocks', 'Volatility · tracked stocks', 'Strategy setups', ' vs SPY</span>', 'Sector focus', 'Rotation map', 'Sector board', 'Seasonality by month', 'Breadth of the tracked stocks', 'Participation by sector', 'How the sectors move together', 'How to read this page']) {
    assert.ok(html.includes(text), text)
  }
  // Dec 5 (user): one yardstick (SPY); an old address with bench=QQQ still measures against SPY.
  assert.ok(!html.includes('Measure against'), 'no SPY / QQQ control')
  // Dec 5 (user): a fifth tile - how many sector ETFs beat SPY over 20 sessions, and the focus's rank among them.
  assert.match(html, /<span>Sectors beating SPY · 20 sessions<\/span><strong>\d+ of \d+<\/strong><small>\d+ of \d+ above their 50-day · \S+ \d+(st|nd|rd|th) of the sectors<\/small>/)
  assert.ok(html.includes('mb-summary--five'))
  const old = render(SectorPerformance, { 'market-board': board, 'stock-research-board': research.board }, 'bench=QQQ')
  assert.ok(old.includes('20 vs SPY') && !old.includes('20 vs QQQ'))
  assert.ok(!html.includes('Market tide') && !html.includes('Options tide'), 'the tides stay on Market Conditions')
  assert.ok((html.match(/<svg/g) ?? []).length >= 3, 'charts are drawn')
  assert.match(html, />XLF<\/button>/)
  assert.doesNotMatch(html, />SPY<\/button><button[^>]*>QQQ<\/button><button[^>]*>XL/, 'the yardsticks are not in the sector focus row')
  assert.match(html, /href="\/market-conditions\?range=63"/)
  assert.doesNotMatch(html, /NaN|undefined|Infinity/)
})

test('tide bars stay inside the plot and stay narrow early in the session (Nov 27 live)', () => {
  // Nov 27: the first bar was centred on the plot's left edge (over the axis labels, out of the Options card) and three to
  // six early-session bars were each a sixth of the plot wide. Measured width 960 -> plot from x=48 to x=868.
  const html = render(MarketConditions, { 'market-board': board, 'market-board-intraday': key => bars(key[1] === 'SPY' ? 100 : 50), 'options-tide': key => tide(key[1]) })
  const rects = [...html.matchAll(/<rect class="mb-bar[^"]*" x="([-\d.]+)" width="([\d.]+)"/g)].map(match => [Number(match[1]), Number(match[2])])
  assert.ok(rects.length >= 6, `bars drawn: ${rects.length}`)
  for (const [x, width] of rects) {
    assert.ok(x >= 48 && x + width <= 868, `bar inside the plot: x=${x} width=${width}`)
    assert.ok(width <= 24, `bar width capped: ${width}`)
  }
})

test('Market Conditions holds up without intraday bars or option prints; both tides follow the Index', () => {
  // An old address with a tide ticker (`tide=XLF`) is ignored: the tides show the Index (QQQ from `bench`).
  const html = render(MarketConditions, { 'market-board': board, 'options-tide': new Error('Advanced Options stored reads are disabled') }, 'tide=XLF&bench=QQQ&range=21')
  assert.ok(html.includes('No 5-minute bars are stored for QQQ yet.') && !html.includes('for XLF'))
  assert.ok(html.includes('Options tide · QQQ'))
  assert.ok(html.includes('Options tide unavailable: Advanced Options stored reads are disabled'))
  assert.doesNotMatch(html, /NaN|undefined|Infinity/)
  assert.ok(render(MarketConditions, { 'market-board': new Error('Realtime portal is busy') }).includes('Realtime portal is busy'))
  assert.ok(render(SectorPerformance, { 'market-board': new Error('Realtime portal is busy') }).includes('Realtime portal is busy'))
})

test('Dec 5: Sector Performance draws 1D and 1W from intraday bars on the focus chart', () => {
  const week = key => [16, 17, 18, 19, 20, 23].flatMap((day, index) => [0, 30].map(minute => {
    const time = Date.UTC(2026, 10, day, 15, minute) / 1000
    const base = (key[1] === 'SPY' ? 100 : 50) + index
    return { time, open: base, high: base + 1, low: base - 1, close: base + 0.5, volume: 1000 }
  }))
  const queries = { 'market-board': board, 'market-board-intraday': key => bars(key[1] === 'SPY' ? 100 : 50), 'sector-window': week }
  const day = render(SectorPerformance, queries, 'focus=XLF&range=1d')
  for (const text of ['Change today', 'XLF minus SPY (pp)', 'XLF volume tide', '5-minute bars', '>1D</button>', '>1W</button>']) assert.ok(day.includes(text), text)
  const weekly = render(SectorPerformance, queries, 'focus=XLF&range=1w')
  for (const text of ['Change over 5 sessions', 'Last 5 sessions (Nov 17 to Nov 23)', '30-minute bars', 'the close before Nov 17', 'XLF volume tide']) assert.ok(weekly.includes(text), text)
  const empty = render(SectorPerformance, { 'market-board': board }, 'focus=XLF&range=1w')
  assert.ok(empty.includes('No 30-minute bars are stored for XLF yet.'))
  // A stock in focus is charted by its own bars.
  assert.ok(render(SectorPerformance, queries, 'focus=JPM&range=1d').includes('JPM minus SPY (pp)'))
  assert.doesNotMatch(day + weekly + empty, /NaN|undefined|Infinity/)
})

test('Dec 5: the sector board sorts by any column and opens on 20 sessions vs the benchmark', () => {
  const html = render(SectorPerformance, { 'market-board': board })
  const table = html.slice(html.indexOf('Sector board'), html.indexOf('Seasonality by month'))
  assert.ok(table.includes('ranked by 20 sessions vs SPY · select a header to sort, a row to focus'))
  for (const label of ['Sector', 'Today', '5 vs SPY', '20 vs SPY ↓', '60 vs SPY', '52-week range', 'Rotation'])
    assert.ok(table.includes(`>${label}</button>`), label)
  assert.match(table, /aria-sort="descending"[^>]*><button type="button" class="flow-sort is-active">20 vs SPY ↓/)
  // Rows run from the strongest 20-session lead down; a row without one goes last.
  const order = [...table.matchAll(/<strong>([^<]+)<\/strong><small>/g)].map(match => match[1])
  const lead = key => board.instruments.find(item => (item.ticker ?? item.label.replace(/^IT - /, '')) === key)?.relative?.SPY?.['20'] ?? -Infinity
  assert.ok(order.length > 3)
  assert.deepEqual(order, [...order].sort((left, right) => lead(right) - lead(left)))
})

test('Sector Performance holds up with a stock in focus', () => {
  const html = render(SectorPerformance, { 'market-board': board }, 'focus=JPM&bench=QQQ&range=21')
  assert.ok(html.includes('JPM ×') && html.includes('Participation by sector'))
  assert.doesNotMatch(html, /NaN|undefined|Infinity/)
})

test('Market Conditions and Sector Performance render a board with no sector ETFs, no breadth and no seasonality', () => {
  const bare = { ...board, instruments: board.instruments.filter(item => item.kind === 'BENCHMARK'), breadth: null, seasonality: {}, weekdays: {}, unclassified: ['SMH'] }
  const html = render(SectorPerformance, { 'market-board': bare })
  assert.ok(html.includes('not in a sector') && html.includes('SMH'))
  assert.doesNotMatch(html + render(MarketConditions, { 'market-board': bare }), /NaN|undefined|Infinity/)
})

test('Nov 25: a running-close board names the session its daily bars end with; without bar_date the stamp is as before', () => {
  const before = render(SectorPerformance, { 'market-board': board })
  assert.ok(before.includes(`${board.daily_sessions} stored daily sessions · seasonality`))
  assert.ok(!before.includes('live price'))
  const live = render(SectorPerformance, { 'market-board': { ...board, bar_date: '2026-11-19' } })
  assert.ok(live.includes(`${board.daily_sessions} stored daily sessions through Nov 19, plus today&#x27;s live price · seasonality`))
  assert.equal(live.replace(' through Nov 19, plus today&#x27;s live price', ''), before)
})

test('Dashboard (new) shows the latest alert runs, movers, setups and option levels', () => {
  const identity = { equity: { cohort_id: 'c', session_date: board.session, status: 'CURRENT', latest_session_date: board.session, release_id: 'r', cutoff: '2026-11-20T20:55:00+00:00' }, options: null, options_reads_enabled: true }
  const html = render(Dashboard, {
    'market-board': board,
    'dashboard-stock-alerts': { rows: [{ alert_id: 'a1', ticker: 'JPM', direction: 1, model: 'resumption', interval: '1h', lane: 'TRADE', triggered_at: '2026-11-20T15:35:00+00:00', trigger_price: 250.5, status: 'OPEN' }], total: 3, session: board.session, as_of: '2026-11-20T15:35:00+00:00' },
    'option-detector-datasets': { available: true, data: { default_dataset_id: 'd1' } },
    'dashboard-option-alerts': { available: true, data: { rows: [{ evaluation_id: 'e1', underlyer: 'SPY', direction: -1, detector_id: 'O1', category: 'DIRECTIONAL', strategy_name: null, triggered_at: null, first_selected_at: '2026-11-20T15:40:00+00:00', entry_limit: null, management_status: 'MONITORING', hit_count: 2 }], total: 1, new_alerts: 1, session_date: board.session, as_of: '2026-11-20T15:40:00+00:00' } },
    'dashboard-patterns': { scanned: 3, matched_tickers: 2,
      publication: { cohort_id: 'c1', snapshot_id: 's0', workspaces: [{ ticker: 'GS', snapshot_id: 'sGS', payload_sha256: 'x' }] }, results: [
      { ticker: 'GS', interval: '1d', channel: { name: 'Rising channel' }, pattern: { type: 'BULL_FLAG', name: 'Bull flag', bias: 'BULLISH', readiness: 'AT_EDGE', boundary_role: 'resistance', boundary_price: 500, edge_distance_atr: null } },
      { ticker: 'JPM', pattern: { type: 'BEAR_FLAG', name: 'Bear flag', bias: 'BEARISH', readiness: 'FORMING', boundary_role: 'support', boundary_price: 240, edge_distance_atr: 0.4 } }] },
    'dashboard-exposure': key => ({ available: true, underlyer: key[1], spot: '700', levels: { regime_at_spot: 'NEGATIVE_GAMMA', flip_spot: '705', flip_distance_to_spot_fraction: 0.0071, call_wall: { strike: '710', distance_to_spot_fraction: 0.014 }, put_wall: null } }),
    'options-tide': key => tide(key[1]),
  }, '', identity)
  for (const text of ['Stock alerts · latest run', 'Option alerts · latest run', '▲ Long', '▼ Short', 'Directional', 'Movers', 'Setups at an edge', 'Bull flag', 'Negative gamma', 'Calls +$3K']) {
    assert.ok(html.includes(text), text)
  }
  // Dec 5 (user): a setup opens its chart with the pattern drawn - the same address Pattern Watch builds.
  const gsChart = '/ticker/GS?cohort_id=c1&amp;snapshot_id=sGS&amp;interval=1d&amp;patterns=on&amp;pattern=BULL_FLAG&amp;channel=on'
  assert.ok(html.includes(`<a href="${gsChart}" class="db-ticker"`) && html.includes(`<a href="${gsChart}" class="db-pattern"`), 'ticker and pattern name both open the pattern chart')
  // Nov 26 (user): the status strip stays, without its session / "prices as of" line (the page header shows both).
  assert.match(html, /aria-label="Session status"/)
  for (const text of ['no publication', 'Tickers', 'index and other ETFs']) assert.ok(html.includes(text), text)
  assert.ok(!html.includes('prices as of'), 'no session / time line in the strip')
  assert.ok(!html.includes('Not current'), 'no warning line while the board is current')
  assert.ok(!html.includes('Bear flag'), 'a pattern that is only forming is not listed')
  assert.match(html, /href="\/sector-performance\?focus=XLF"/)
  assert.doesNotMatch(html, /NaN|undefined|Infinity/)
})

test('Dashboard (new) before the first window: empty runs and unavailable option reads read as such', () => {
  const html = render(Dashboard, {
    'market-board': { ...board, stale: true },
    'dashboard-stock-alerts': { rows: [], total: 0, session: null, as_of: null },
    'option-detector-datasets': new Error('disabled'),
    'dashboard-exposure': () => ({ available: false, reason: 'NO_CHAIN_CAPTURE' }),
    'options-tide': () => ({ available: false, reason: 'NO_STORED_PRINTS', underlyers: [], buckets: [], totals: null }),
  })

  for (const text of ['Not current · expected', 'No stock alerts in the latest run.', 'Option alerts could not be read.', 'No daily pattern is at or near its boundary.', 'no chain capture', 'No stored prints yet']) {
    assert.ok(html.includes(text), text)
  }
  // Nov 26 (user): a stale board turns the status strip amber with a "Not current" line above the facts.
  assert.match(html, /db-strip is-stale" aria-label="Session status" role="status"/)
  assert.ok(html.includes('Publication status is shown in the realtime portal.'))
  assert.doesNotMatch(html, /NaN|undefined|Infinity/)
  assert.ok(render(Dashboard, { 'market-board': new Error('busy') }).includes('Market Board unavailable'))
})

test('Dashboard reports closing pending from the split-close read model', () => {
  const identity = {
    equity: {
      cohort_id: 'c', session_date: board.session, status: 'CLOSING_PENDING',
      latest_session_date: board.session, release_id: 'r', cutoff: '2026-11-20T21:00:00+00:00',
    },
    options: null,
    options_reads_enabled: true,
  }
  const html = render(Dashboard, {
    'market-board': board,
    'dashboard-stock-alerts': { rows: [], total: 0, session: board.session, as_of: null },
    'option-detector-datasets': new Error('disabled'),
    'dashboard-exposure': () => ({ available: false, reason: 'NO_CHAIN_CAPTURE' }),
    'options-tide': () => ({ available: false, reason: 'NO_STORED_PRINTS', underlyers: [], buckets: [], totals: null }),
  }, '', identity)
  assert.ok(html.includes('<strong>Equity</strong> Closing pending'))
})

// Nov 30 (user): SPY / QQQ against the intraday band with the same-day call and put, on the Market Board.
test('Dashboard (new) shows the index band, its break and the same-day option prices', () => {
  const band = key => ({ contract: 'options-index-band-v1', underlyer: key[1], available: true, reason: null, note: '', session_date: '2026-11-25',
    as_of: '2026-11-25T16:10:00+00:00', price: 628.4, open: 640, prior_close: 641, upper: 645.2, lower: 636.1, position: 'BELOW',
    signal: { side: -1, close: 634.9, bar_end: '2026-11-25T15:30:00+00:00', move_since_fraction: 0.0102 },
    same_day: { observed_at: '2026-11-25T16:08:00+00:00', call: null,
      put: { contract: 'O:QQQ261125P00628000', strike: 628, bid: 1.41, ask: 1.44, delta: -0.48, quote_at: '2026-11-25T16:07:40+00:00' } } })
  const html = render(Dashboard, { 'market-board': board, 'index-band': band })
  for (const text of ['Below the band', '636.10 to 645.20', 'Down at 10:30', '+1.02% in its direction since', '628 · 1.41 / 1.44', 'no same-day contract in the capture']) {
    assert.ok(html.includes(text), text)
  }
  const short = render(Dashboard, { 'market-board': board, 'index-band': key => ({ underlyer: key[1], available: false, reason: 'HISTORY_SHORT', note: '', same_day: null }) })
  assert.ok(short.includes('fewer than 14 full sessions of 5-minute bars'))
  assert.doesNotMatch(html + short, /NaN|undefined|Infinity/)
})

test('Stocks Research draws one stock and the board from a backend-built read', () => {
  const html = render(StockResearch, { 'stock-research-board': research.board, 'stock-research': research.stock }, 'ticker=JPM&bench=QQQ')
  for (const text of ['Stock · type to search', 'Measure against', 'price, trend and strategies by session', 'Direction evidence', 'Relative strength · JPM against SPY, QQQ, XLF',
    'Volatility · JPM', 'Strategies on JPM today', 'What followed each setup', 'Levels around', 'Momentum · JPM', 'How to read this page',
    'Momentum pullback', 'Bearish bounce', 'Fair value gap', 'completed daily sessions', 'strategy states since']) {
    assert.ok(html.includes(text), text)
  }
  assert.equal((html.match(/class="ov-brief /g) ?? []).length, 1, 'one summary strip: the data stamp is folded into it')
  // Dec 5 (user): the notes use the same section header and bulleted list as Market Conditions and the sector pages.
  assert.match(html, /<section class="flow-section ov-notes" role="note" aria-label="How to read this page"><header class="flow-section__header">/)
  assert.ok((html.match(/<li><strong>/g) ?? []).length >= 5 && !html.includes('flow-notes'))
  assert.ok(html.indexOf('class="ov-brief ') < html.indexOf('class="ov-command"'), 'the summary banner sits under the page header, above the controls')
  assert.match(html, /class="ov-brief__facts">250 completed daily sessions through /)
  assert.ok(!html.includes('ov-stamp') && !html.includes('Sample page'))
  assert.match(html, /<input list="sr-tickers"[^>]*value="JPM"/)
  const row = research.board.rows.find(item => item.ticker === 'JPM')
  assert.ok(html.includes('title="JPM · price last close') && html.includes('<span class="sr-name">JPM</span>') && html.includes(`<strong>$${row.close.toFixed(2)}</strong>`),
    'without a quote or a name the ticker heads the last close and its change')
  const live = render(StockResearch, { 'stock-research-board': research.board, 'stock-research': research.stock,
    'security-identity': { ticker: 'JPM', security: { company_name: 'JPMorgan Chase & Co.' }, fundamental_reports: [] },
    'stock-research-quote': { ticker: 'JPM', price: 123.45, previous_close: 120, change: 3.45, change_percent: 2.875, as_of: '2026-11-24T15:35:00+00:00', trade_date: '2026-11-24', source: '5m' } }, 'ticker=JPM')
  // Nov 26 (user): the company name above the price; the price time is in the tooltip.
  assert.ok(live.includes('<span class="sr-name">JPMorgan Chase &amp; Co.</span>') && live.includes('title="JPMorgan Chase &amp; Co. (JPM) · price as of Nov 24, 10:35 AM ET"'), 'the name heads the price, its time is in the tooltip')
  assert.ok(live.includes('<strong>$123.45</strong>') && live.includes('+$3.45 (+2.88%)'), 'a stored quote is shown')
  const other = render(StockResearch, { 'stock-research-board': research.board, 'stock-research': research.stock,
    'security-identity': { ticker: 'MSFT', security: { company_name: 'Microsoft Corp' }, fundamental_reports: [] } }, 'ticker=JPM')
  assert.ok(!other.includes('Microsoft') && other.includes('<span class="sr-name">JPM</span>'), 'a name read for another ticker is never shown')
  assert.equal((html.match(/<option value="/g) ?? []).length, research.board.rows.length)
  assert.ok((html.match(/<svg/g) ?? []).length >= 8, 'charts and strategy strips are drawn')
  // Nov 27 (user): no table of other stocks on this page; Market Universe compares tickers
  assert.ok(!html.includes('sr-board') && !html.includes('Research board') && !html.includes('in its sector'))
  assert.match(html, /XLF · sector/)
  assert.doesNotMatch(html, /NaN|undefined|Infinity/)
})

test('Stocks Research without strategy history or a trend read says so and keeps the price reads', () => {
  const stock = structuredClone(research.stock)
  stock.facts = { available: false, sessions: 0, first: null, latest: null, current: false, reconstructed: false, rule_version: stock.facts.rule_version }
  stock.reads.trend = { ...stock.reads.trend, state: null, label: 'Not enough history', sessions: 0, strength: null }
  stock.reads.volatility = { ...stock.reads.volatility, state: null, direction: null }
  stock.trend = stock.trend.map(() => null)
  stock.lanes = stock.lanes.map(lane => ({ ...lane, cells: lane.cells.map(() => [0, 0]), states: lane.states.map(() => 'Not evaluated'), evaluated: lane.evaluated.map(() => false) }))
  stock.strategies = stock.strategies.map(card => ({ ...card, direction: 0, strength: 0, state: 'Not evaluated', evaluated: false, run: 0, previous: null, detail: null }))
  stock.seasonality = null
  const html = render(StockResearch, { 'stock-research-board': { ...research.board, unavailable: ['GONE'] }, 'stock-research': stock }, 'ticker=JPM')
  for (const text of ['has too little stored history for a trend read', 'no strategy history recorded yet', 'Needs a 200-day average', 'No strategy history is recorded for JPM yet',
    'No reading', 'No monthly bars are stored for JPM.']) {
    assert.ok(html.includes(text), text)
  }
  assert.doesNotMatch(html, /NaN|undefined|Infinity/)
  assert.ok(render(StockResearch, { 'stock-research-board': new Error('Realtime portal is busy') }).includes('Realtime portal is busy'))
  assert.ok(render(StockResearch, { 'stock-research-board': research.board, 'stock-research': new Error('read failed') }, 'ticker=JPM').includes('JPM could not be read.'))
})

test('All Tickers lists every stock with counted filters, and a filter brings the column it tests', () => {
  const stocks = research.board.rows.filter(row => row.kind === 'STOCK')
  const html = render(AllTickers, { 'stock-research-board': research.board })
  for (const text of ['Overview', 'Trend &amp; averages', 'Relative strength', 'Ideas', 'Group by sector', 'Choose columns', 'More filters', `${stocks.length} of ${stocks.length} stocks · Overview`,
    'Everything is as of the last close', '20-session line', '52-week range']) {
    assert.ok(html.includes(text), text)
  }
  assert.ok(!html.includes('Sample page') && !html.includes('ov-brief') && !html.includes('flow-summary') && !html.includes('Measure against'), 'no banner, tiles or yardstick control')
  assert.ok(!html.includes('at-live'), 'nothing is marked as today so far after the close')
  assert.equal((html.match(/class="at-ticker"/g) ?? []).length, stocks.length)
  assert.match(html, new RegExp(`>Up<b>${stocks.filter(row => row.change > 0).length}</b>`))
  assert.match(html, /href="\/stocks\/research\?ticker=JPM"/)
  assert.doesNotMatch(html, /NaN|undefined|Infinity/)
  // Nov 26 (user): shares and the multiple of the usual volume are two columns, each sorting by what it shows.
  assert.ok(html.includes('>Volume</button>') && html.includes('>Volume vs usual</button>'), 'two volume columns')
  const jpm = stocks.find(row => row.ticker === 'JPM')
  assert.ok(html.includes(`>${jpm.relative_volume.toFixed(1)}×</span>`), 'the multiple has its own cell')
  // The filter panel folds from its top-right corner.
  assert.match(html, /aria-expanded="true" aria-controls="at-filter-groups"[^>]*>Hide filters/)

  const filtered = render(AllTickers, { 'stock-research-board': research.board }, 'chips=rsilow,above200w&view=trend&group=1&kind=all')
  assert.ok(filtered.includes('RSI 14') && filtered.includes('at-fromfilter'), 'the RSI filter adds its column to a view that lacks it')
  assert.ok(filtered.includes('From 200-week') && filtered.includes('tickers · Trend &amp; averages'))
  assert.ok(filtered.includes('RSI 14 · filter') && filtered.includes('Trend and averages'), 'the column menu is grouped and marks the filter column')
  assert.doesNotMatch(filtered, /NaN|undefined|Infinity/)
})

test('All Tickers marks what follows today’s price during a session, and hands a past session to the closing table', () => {
  const live = { ...research.board, live: { session: '2026-11-24', tickers: research.board.rows.length, as_of: '2026-11-24T15:35:00+00:00' },
    rows: research.board.rows.map(row => ({ ...row, live: true, session: '2026-11-24' })) }
  const html = render(AllTickers, { 'stock-research-board': live })
  for (const text of ['at-live', 'uses today’s price so far', 'are as of the last close (Nov 23)']) {
    assert.ok(html.includes(text), text)
  }
  assert.match(html, /at-live[^>]*>● <\/i>Last/)
  assert.doesNotMatch(html, /at-live[^>]*>● <\/i>(Volume|Direction|Setups)/, 'daily results carry no live mark')

  globalThis.__boardSessionDate = { pinned: '2026-11-10', runningSession: '2026-11-24' }
  try {
    // The closing table is loaded on demand, so a static render shows its loading line instead of the board.
    const past = render(AllTickers, { 'stock-research-board': live })
    assert.ok(past.includes('Loading the session of 2026-11-10') && !past.includes('stocks · Overview'))
    globalThis.__boardSessionDate = { pinned: '2026-11-24', runningSession: '2026-11-24' }
    assert.ok(render(AllTickers, { 'stock-research-board': live }).includes('stocks · Overview'))
  } finally {
    globalThis.__boardSessionDate = undefined
  }
  assert.ok(render(AllTickers, { 'stock-research-board': new Error('Realtime portal is busy') }).includes('Realtime portal is busy'))
})

test('Sector Performance totals trend, volatility and setups from the research board and links each to All Tickers', () => {
  // Dec 5 (user): these tiles moved from Market Conditions with the sector and stock reads.
  const html = render(SectorPerformance, { 'market-board': board, 'stock-research-board': research.board })
  const stocks = research.board.rows.filter(row => row.kind === 'STOCK')
  for (const text of ['Trend mix · tracked stocks', 'Volatility · tracked stocks', 'Strategy setups', 'href="/overview?chips=uptrend"', 'href="/overview?chips=compressed"', 'href="/overview?chips=setup"',
    `▲ ${stocks.filter(row => row.trend > 0).length}`]) {
    assert.ok(html.includes(text), text)
  }
  assert.ok(!html.includes('Not in the tracked universe'), 'the index tiles the Market Board already shows are gone')
  assert.ok(render(SectorPerformance, { 'market-board': board }).includes('Trend read unavailable'))
})

// ---- Strategy pages (Nov 26): the five pages on /api/strategies/board. The fixture is the API reader's own answer
// (tests/fixtures/strategyBoards.json, generated from invented prices through the repo's scanners).
const strategies = JSON.parse(readFileSync(new URL('./fixtures/strategyBoards.json', import.meta.url), 'utf8')).boards
const StrategyPages = compile('pages/StrategyPages.tsx')
const strategyQuery = { 'strategy-board': key => strategies[key[1]] }
// The market's calendar date as the pages see it: a later day than every fixture's evaluation unless a test says otherwise.
globalThis.__marketToday = '2026-12-01'
const tickerRows = html => (html.match(/class="at-ticker"/g) ?? []).length

test('Gap & Imbalance lists opening gaps and fair value gaps as one kind of zone, open and near price first', () => {
  const board = strategies.gaps
  const html = render(StrategyPages.GapImbalancePage, strategyQuery)
  for (const text of ['Where price is', 'All in play', '>All<', '>New<', 'At a zone', 'Inside a zone', 'Spent and far', 'Back to prior close', 'st-zone', 'How Gap &amp; Imbalance is computed',
    'Opening gaps: ', 'Fair value gaps: ', 'not evaluated: ', 'short history (90 of 210 bars)', 'What followed these setups', 'href="/stocks/research?ticker=']) {
    assert.ok(html.includes(text), text)
  }
  assert.ok(!html.includes('snapshot_id') && !html.includes('cohort_id'), 'no release pin in any link')
  // Min size: the scanners' floor is 0.75 ATR (the fixture predates it, hence size=0 below); 1 and 1.5 ATR raise it for both kinds
  assert.ok(html.includes('Min size') && html.includes('1.5 ATR'))
  const big = row => !(row.atr_ratio < 1)
  assert.equal(tickerRows(render(StrategyPages.GapImbalancePage, strategyQuery, 'all=1&kind=fvg&size=1')), board.scanners.fvg.results.filter(big).length)
  assert.equal(tickerRows(render(StrategyPages.GapImbalancePage, strategyQuery, 'all=1&kind=gap&size=1')), board.scanners.gaps.results.filter(row => !(row.gap_atr_ratio < 1) || row.range_gap_survived === false && /^(New Gap|Same-Session)/.test(row.gap_type)).length)
  assert.ok(board.scanners.fvg.results.some(row => !big(row)), 'the fixture has small fair value gaps')
  const open = board.scanners.fvg.results.filter(row => row.status !== 'Mitigated' && row.proximity !== 'Away').length
  const shown = tickerRows(render(StrategyPages.GapImbalancePage, strategyQuery, 'size=0'))
  assert.ok(shown >= open && shown < board.scanners.fvg.results.length, 'filled and far zones are held back by default')
  const every = render(StrategyPages.GapImbalancePage, strategyQuery, 'all=1&size=0')
  assert.equal(tickerRows(every), board.scanners.gaps.results.length + board.scanners.fvg.results.length)
  assert.equal(tickerRows(render(StrategyPages.GapImbalancePage, strategyQuery, 'all=1&size=0&kind=gap')), board.scanners.gaps.results.length)
  assert.equal(tickerRows(render(StrategyPages.GapImbalancePage, strategyQuery, 'all=1&q=ZZZZ')), 0)
  for (const page of [html, every]) assert.doesNotMatch(page, /NaN|undefined|Infinity/)
})

test('MA Crossover opens on fresh crosses and reports each cross with its quality', () => {
  const rows = strategies['ma-crossover'].scanners.ma.results
  const fresh = rows.filter(row => /Crossover|Recent/.test(row.signal))
  const html = render(StrategyPages.MaCrossoverPage, strategyQuery)
  assert.equal(tickerRows(html), fresh.length)
  const all = render(StrategyPages.MaCrossoverPage, strategyQuery, 'show=all')
  assert.equal(tickerRows(all), rows.length)
  for (const text of ['Since the cross', 'Crosses in 60', 'Price vs 200', '50 / 200', 'Weekly', 'How MA Crossover is computed', `${fresh.length} fresh cross`]) assert.ok(all.includes(text), text)
  assert.ok(!all.includes('crosss'))
  assert.equal(tickerRows(render(StrategyPages.MaCrossoverPage, strategyQuery, 'show=all&side=bull')), rows.filter(row => /Bullish|Above MA/.test(row.signal)).length)
  assert.doesNotMatch(all, /NaN|undefined|Infinity/)
})

test('Momentum Pullback and Bearish Bounce share one page: gates, a five-part score and the turn', () => {
  const empty = render(StrategyPages.MomentumPullbackPage, strategyQuery)
  assert.ok(empty.includes('No momentum pullback setup passes these filters.') && empty.includes('0 tickers') && empty.includes('How Momentum Pullback is computed'))
  const row = { ticker: 'JPM', last_close: 100, grade: 'B+', score: 74.5, interval: '1d', daily_stack: true, stack_count: 4, weekly_stack: true, below_sma200: true, sma200: 120,
    score_parts: { stochastic: 22.5, ema21: 20, stack: 20, volume: 7, adx: 5 }, plus_di: 24, minus_di: 21, side_of_ema21: 'above', turned: true,
    stoch_k: 75, stoch_d: 78, adx: 29, atr: 2, ema21: 99, dist_to_ema21_pct: 1.01, rubber_band: true, rel_volume: 1.1, volume: 1000000, avg_volume: 900000, rsi: 61, date: '2026-11-23' }
  const board = { ...strategies['bearish-bounce'], scanners: { bearish: { ...strategies['bearish-bounce'].scanners.bearish, results: [row, { ...row, ticker: 'XOM', grade: 'C', score: 41, turned: false, score_parts: undefined }] } } }
  const html = render(StrategyPages.BearishBouncePage, { 'strategy-board': board })
  for (const text of ['2 tickers', '1 graded A or better'.replace('1', '0'), 'Turned down', 'Not yet', 'st-score', '4/4 EMAs', '&lt;200', 'Stochastic depth: 23 of 30', 'How Bearish Bounce is computed']) assert.ok(html.includes(text), text)
  assert.equal(tickerRows(html), 2)
  assert.equal(tickerRows(render(StrategyPages.BearishBouncePage, { 'strategy-board': board }, 'grade=b')), 1)
  assert.equal(tickerRows(render(StrategyPages.BearishBouncePage, { 'strategy-board': board }, 'turned=1')), 1)
  assert.doesNotMatch(html, /NaN|undefined|Infinity/)
})

test('Fibonacci opens on tickers at a level and draws where price is in the swing', () => {
  const rows = strategies.fibonacci.scanners.fibonacci.results
  const all = render(StrategyPages.FibonacciPage, strategyQuery, 'show=all')
  assert.equal(tickerRows(all), rows.length)
  assert.equal(tickerRows(render(StrategyPages.FibonacciPage, strategyQuery)), rows.filter(row => row.signal.startsWith('Near')).length)
  for (const text of ['st-fib', '% retraced', 'Nearest level', 'Next support', 'Developing move', 'Swing failing', 'How Fibonacci is computed']) assert.ok(all.includes(text), text)
  assert.doesNotMatch(all, /NaN|undefined|Infinity/)
})

test('P1-2 (Nov 28): the Hourly button is off with a note while no 1h release exists, and turns on once one does', () => {
  // The API's answer all of Nov 27 (no live job publishes 1h releases), as services/api.ts storedReadError hands it on.
  const unpublished = Object.assign(new Error('No retained 1h strategy release for this cohort'), { status: 503 })
  const hourlyButton = html => /<button[^>]*>Hourly<\/button>/.exec(html)?.[0]
  for (const page of [StrategyPages.GapImbalancePage, StrategyPages.MaCrossoverPage, StrategyPages.MomentumPullbackPage, StrategyPages.BearishBouncePage, StrategyPages.FibonacciPage]) {
    const html = render(page, { 'strategy-board': key => (key[2] === '1h' ? unpublished : strategies[key[1]]) })
    assert.equal(hourlyButton(html), '<button type="button" class="" aria-pressed="false" disabled="" title="No hourly evaluation is published yet. This turns on by itself once one is.">Hourly</button>')
    assert.ok(html.includes(' · no hourly evaluation is published yet'))
    assert.ok(html.includes('class="active" aria-pressed="true"'), 'the daily evaluation stays on screen')
  }
  // Once a producer publishes, the same read succeeds and the button is on, with no note.
  const published = render(StrategyPages.FibonacciPage, { 'strategy-board': key => ({ ...strategies[key[1]], interval: key[2] }) })
  assert.equal(hourlyButton(published), '<button type="button" class="" aria-pressed="false" title="The hourly evaluation, when one is published. It carries no stored history.">Hourly</button>')
  assert.ok(!published.includes('no hourly evaluation is published yet'))
  // Any other failure is not taken as "no release": the button stays on.
  for (const failure of [Object.assign(new Error('Request failed with status code 500'), { status: 500 }), new Error('timeout of 120000ms exceeded'),
    Object.assign(new Error('Independent daily strategy repository is unavailable'), { status: 503 })]) {
    const html = render(StrategyPages.FibonacciPage, { 'strategy-board': key => (key[2] === '1h' ? failure : strategies[key[1]]) })
    assert.ok(!hourlyButton(html).includes('disabled'), failure.message)
  }
  // A saved hourly link still opens on Hourly and says the evaluation is missing (as the next test checks).
  const saved = render(StrategyPages.FibonacciPage, { 'strategy-board': key => (key[2] === '1h' ? unpublished : strategies[key[1]]) }, 'interval=1h')
  assert.ok(hourlyButton(saved).includes('aria-pressed="true"') && !hourlyButton(saved).includes('disabled'))
  assert.ok(saved.includes('No hourly evaluation is available') && saved.includes('Show the daily evaluation'))
})

test('a strategy page says when the hourly evaluation is missing, and the retired pages redirect', () => {
  const missing = render(StrategyPages.FibonacciPage, { 'strategy-board': new Error('No retained 1h strategy release for this cohort') }, 'interval=1h')
  assert.ok(missing.includes('No hourly evaluation is available') && missing.includes('Show the daily evaluation') && missing.includes('How Fibonacci is computed'))
  const app = readFileSync(path.join(root, 'App.tsx'), 'utf8')
  assert.equal((app.match(/path="\/strategies\/overview" element=\{<Navigate to="\/overview\?view=strategies" replace \/>\}/g) ?? []).length, 2)
  assert.equal((app.match(/path="\/strategy-research\/:symbol" element=\{<StrategyTickerRedirect \/>\}/g) ?? []).length, 2)
  assert.ok(!/StrategyOverviewPage|DailyStrategyTicker\b/.test(app))
  const navigation = readFileSync(path.join(root, 'layout/navigation.ts'), 'utf8')
  assert.ok(!navigation.includes("to: '/strategies/overview'") && navigation.includes("to: '/gaps'"))
})

// ---- Sorting (Nov 27, user: "I see wrong prices to the tickers"). On every strategy page, sorting by any column, in
// either direction, must only reorder whole rows: the same rows as the unsorted page, each ticker with its own close.
const tableRows = html => [...html.split('st-outcomes')[0].matchAll(/<tr>(<td.*?)<\/tr>/g)].map(match => {
  const cells = [...match[1].matchAll(/<td[^>]*>(.*?)<\/td>/g)].map(cell => cell[1])
  return { ticker: /\/ticker\/([A-Z.]+)"/.exec(cells[0])[1], cells, text: cells.map(cell => cell.replace(/<[^>]+>/g, ' ')).join(' | ') }
})
const dollars = text => Number(/\$([\d,]+\.\d\d)/.exec(text)[1].replace(/,/g, ''))
const setupRow = (ticker, close, extra) => ({ ticker, last_close: close, grade: 'B', score: 62, quality_grade: 'B+', quality_score: 74.5, interval: '1d', daily_stack: true, stack_count: 4,
  weekly_stack: true, below_sma200: true, above_sma200: true, sma200: 120, score_parts: { stochastic: 22.5, ema21: 20, stack: 20, volume: 7, adx: 5 }, plus_di: 24, minus_di: 21,
  side_of_ema21: 'above', turned: true, stoch_k: 75, stoch_d: 78, adx: 29, atr: 2, ema21: 99, dist_to_ema21_pct: 1.01, rubber_band: true, rel_volume: 1.1, volume: 1e6, avg_volume: 9e5, rsi: 61, date: '2026-11-23', ...extra })
const setups = [setupRow('JPM', 100.5, {}), setupRow('XOM', 61.25, { quality_score: 41, quality_grade: 'C', turned: false, stoch_k: 62, adx: 17, rsi: 48, rel_volume: 0.6, dist_to_ema21_pct: 2.4 }),
  setupRow('AAPL', 233.1, { quality_score: 88, quality_grade: 'A', stoch_k: 81, adx: 35, rsi: 66, rel_volume: 1.6, dist_to_ema21_pct: 0.2, stack_count: 3, weekly_stack: false })]
const setupBoard = (page, key) => ({ ...strategies[page], scanners: { [key]: { ...strategies[page].scanners[key], results: setups } } })
const SORTED_PAGES = [
  { name: 'Gap & Imbalance', page: StrategyPages.GapImbalancePage, queries: strategyQuery, search: 'all=1&size=0', closeCell: 4,
    rows: [...strategies.gaps.scanners.gaps.results, ...strategies.gaps.scanners.fvg.results],
    columns: ['ticker', 'zone', 'where', 'state', 'close', 'range', 'width', 'size', 'formed', 'class', 'fill', 'trend', 'spy', 'history'] },
  { name: 'MA Crossover', page: StrategyPages.MaCrossoverPage, queries: strategyQuery, search: 'show=all', closeCell: 8, rows: strategies['ma-crossover'].scanners.ma.results,
    columns: ['ticker', 'cross', 'since', 'spread', 'higher', 'long', 'p200', 'chop', 'close', 'short', 'longma', 'trend', 'spy', 'history'] },
  { name: 'Momentum Pullback', page: StrategyPages.MomentumPullbackPage, queries: { 'strategy-board': setupBoard('momentum-pullback', 'momentum') }, search: '', closeCell: 9, rows: setups,
    columns: ['ticker', 'score', 'turned', 'gates', 'stoch', 'rsi', 'adx', 'ema', 'volume', 'close', 'trend', 'spy', 'history'] },
  { name: 'Bearish Bounce', page: StrategyPages.BearishBouncePage, queries: { 'strategy-board': setupBoard('bearish-bounce', 'bearish') }, search: '', closeCell: 9, rows: setups,
    columns: ['ticker', 'score', 'turned', 'gates', 'stoch', 'rsi', 'adx', 'ema', 'volume', 'close', 'trend', 'spy', 'history'] },
  { name: 'Fibonacci', page: StrategyPages.FibonacciPage, queries: strategyQuery, search: 'show=all', closeCell: 8, rows: strategies.fibonacci.scanners.fibonacci.results,
    columns: ['ticker', 'swing', 'where', 'level', 'size', 'support', 'resistance', 'leg', 'close', 'trend', 'spy', 'history'] },
]

for (const spec of SORTED_PAGES) {
  test(`sorting ${spec.name} only reorders whole rows, and every ticker keeps its own close`, () => {
    const closeOf = Object.fromEntries(spec.rows.map(row => [row.ticker, row.last_close]))
    const base = tableRows(render(spec.page, spec.queries, spec.search))
    assert.equal(base.length, spec.rows.length)
    const expected = base.map(row => row.text).sort()
    for (const row of base) assert.equal(dollars(row.cells[spec.closeCell]), Number(closeOf[row.ticker].toFixed(2)), `${row.ticker} close`)
    for (const column of spec.columns) {
      for (const direction of ['asc', 'desc']) {
        const search = `${spec.search}${spec.search ? '&' : ''}sort=${column}&dir=${direction}`
        const rows = tableRows(render(spec.page, spec.queries, search))
        assert.deepEqual(rows.map(row => row.text).sort(), expected, `${search}: the rows are not the unsorted page's rows`)
        for (const row of rows) assert.equal(dollars(row.cells[spec.closeCell]), Number(closeOf[row.ticker].toFixed(2)), `${search}: ${row.ticker} shows another close`)
        if (column === 'close' || column === 'ticker') {
          const values = rows.map(row => (column === 'close' ? dollars(row.cells[spec.closeCell]) : row.ticker))
          for (let index = 1; index < values.length; index += 1) {
            assert.ok(direction === 'asc' ? values[index - 1] <= values[index] : values[index - 1] >= values[index], `${search}: row ${index} out of order (${values[index - 1]} then ${values[index]})`)
          }
        }
      }
    }
    // the sorted heading is the one asked for
    const html = render(spec.page, spec.queries, `${spec.search}${spec.search ? '&' : ''}sort=close&dir=asc`)
    assert.match(html, /aria-sort="ascending"[^>]*><button[^>]*>Close ↑/)
  })
}

test('Gap & Imbalance zone width is the range’s top minus its bottom and sorts by that value', () => {
  for (const direction of ['asc', 'desc']) {
    const rows = tableRows(render(StrategyPages.GapImbalancePage, strategyQuery, `all=1&sort=width&dir=${direction}`))
    const widths = rows.map(row => {
      // the range is written in the gap's direction (low to high for support, high to low for resistance)
      const ends = [...row.cells[5].matchAll(/\$([\d,]+\.\d\d)/g)].map(match => Number(match[1].replace(/,/g, '')))
      const [low, high] = [Math.min(...ends), Math.max(...ends)]
      assert.equal(ends[0] < ends[1], /Support/.test(row.cells[1]), `${row.ticker}: range direction against its side`)
      const width = dollars(row.cells[6])
      assert.ok(Math.abs(high - low - width) < 0.011, `${row.ticker}: width ${width} against ${low} – ${high}`)
      return high - low
    })
    for (let index = 1; index < widths.length; index += 1) {
      assert.ok(direction === 'asc' ? widths[index - 1] <= widths[index] + 0.011 : widths[index - 1] + 0.011 >= widths[index], `${direction}: row ${index} out of order`)
    }
  }
})

test('ticker filter boxes do not write each keystroke to the URL (the shell remounts a page on every query change)', () => {
  for (const file of ['pages/StrategyPages.tsx', 'pages/AllTickersBoard.tsx']) {
    const source = readFileSync(path.join(root, file), 'utf8')
    assert.ok(source.includes('useTypedFilter('), file)
    assert.doesNotMatch(source, /onChange=\{event => set(Param)?\(\{? ?'?q'?[:,]/, `${file} writes the typed text to the URL`)
  }
  const boundary = readFileSync(path.join(root, 'layout/PortalViewBoundary.tsx'), 'utf8')
  // Dec 6: only the two screeners (and /ticker/) skip the remount; Strategy and All Tickers pages still remount.
  assert.ok(boundary.includes("new Set(['/options/screener', '/stocks/screener'])") && boundary.includes('key={keepState ? location.pathname : resetKey}'), 'the remount this works around is still there')
  // an old link's q still filters, and the typed value is kept across a remount
  const { useTypedFilter } = compile('pages/typedFilter.ts')
  let setter
  const Probe = ({ fromUrl }) => { const [value, set] = useTypedFilter('probe', fromUrl); setter = set; return React.createElement('i', null, value) }
  assert.ok(renderToStaticMarkup(React.createElement(Probe, { fromUrl: 'NV' })).includes('NV'))
  setter('MSFT')
  assert.ok(renderToStaticMarkup(React.createElement(Probe, { fromUrl: 'NV' })).includes('MSFT'))
})

test('a gap that traded back into the prior range the same day is an event under New today, not a zone (AMD, Nov 25)', () => {
  const base = { ticker: 'AMD', last_close: 406.03, current_open: 382.89, current_high: 407.77, current_low: 370.4, trend: 'Neutral-Bearish', entry_direction: null, gap_atr_ratio: 2.06,
    classification_confidence: 'MODERATE', classification_reason_codes: [], gap_classification: 'CONTINUATION' }
  const held = { ...base, gap_type: 'At Support (Unfilled Gap Up)', gap_low: 359.57, gap_high: 402.04, gap_date: '2026-05-06', gap_pct: 13.88, gap_direction: 'UP', gap_lifecycle: 'PARTIALLY_FILLED',
    fill_pct: 72.08, gap_age_sessions: 141, opening_gap_pct: 15.26, range_gap_survived: true }
  const today = { ...base, gap_type: 'New Gap Down', gap_low: 382.89, gap_high: 413.27, gap_date: '2026-11-25', gap_pct: 3.31, gap_direction: 'DOWN', gap_lifecycle: 'PARTIALLY_FILLED',
    fill_pct: 81.9, gap_age_sessions: 0, opening_gap_pct: 7.35, gap_atr_ratio: 0.9, range_gap_survived: false }
  const heldToday = { ...today, ticker: 'NVDA', gap_low: 150, gap_high: 156, last_close: 149, range_gap_survived: true }
  const board = { ...strategies.gaps, session: '2026-11-25', context: {}, scanners: { gaps: { ...strategies.gaps.scanners.gaps, results: [held, today, heldToday] }, fvg: { ...strategies.gaps.scanners.fvg, results: [] } } }
  const query = { 'strategy-board': board }
  // the next day (Nov 27): what formed on Nov 25 is a standing zone; the gap that traded back is still not one
  const later = render(StrategyPages.GapImbalancePage, query)
  assert.equal(tickerRows(later), 2, 'the May 6 gap and the gap that held on the last session')
  assert.ok(later.includes('$156.00 – $150.00') && render(StrategyPages.GapImbalancePage, query, 'group=new').includes('New last session') && !later.includes('$382.89'), 'a gap down is written high to low')
  assert.equal(tickerRows(render(StrategyPages.GapImbalancePage, query, 'group=at')), 2, 'a zone formed on the last session is placed by where price is')
  // on the day itself (Nov 25)
  globalThis.__marketToday = '2026-11-25'
  try {
  const all = render(StrategyPages.GapImbalancePage, query)
  assert.equal(tickerRows(all), 1, 'All in play lists standing zones only: the May 6 gap, not what formed on the latest bar')
  assert.ok(all.includes('$359.57 – $402.04') && !all.includes('$156.00 – $150.00') && !all.includes('$382.89'), 'a gap up is written low to high')
  assert.ok(all.includes('Under New today: 1 zone formed on the latest bar; they join the standing zones from the next session. 1 more opened with a gap that traded back the same day and left no zone'))
  const fresh = render(StrategyPages.GapImbalancePage, query, 'group=new')
  assert.equal(tickerRows(fresh), 2)
  for (const text of ['No zone left', 'Opening gap down', 'Opened 7.3% lower', '82% retraced to the prior close', 'Traded back into the prior range', 'Resistance']) assert.ok(fresh.includes(text), text)
  assert.ok(!fresh.includes('$382.89'), 'the stand-in open-to-prior-close range is not shown as a zone')
  assert.equal((fresh.match(/class="st-zone"/g) ?? []).length, 1, 'only the gap that held is drawn as a band')
  assert.equal(tickerRows(render(StrategyPages.GapImbalancePage, query, 'group=new&side=resistance')), 1, 'an event has no side')
  assert.equal(tickerRows(render(StrategyPages.GapImbalancePage, query, 'group=at')), 1)
  assert.doesNotMatch(fresh, /NaN|undefined|Infinity/)
  } finally {
    globalThis.__marketToday = '2026-12-01'
  }
})

// ---- Dec 5 2026 (user): Sector Intelligence, the one-sector deep dive.

/** The fixture board with six more Financials stocks (copies of JPM's row with their own closes), so the sector has
    the five stocks the correlation, spread and rotation panels need. */
function withFinancials(count = 6) {
  const jpm = board.instruments.find(item => item.key === 'JPM')
  const extra = Array.from({ length: count }, (_, at) => {
    const key = `FIN${at + 1}`
    const series = jpm.series.map((value, index) => value == null ? null : Number((value * (1 + (at - 2) * 0.0015 * index) * (1 + 0.01 * Math.sin(index * (at + 1)))).toFixed(3)))
    return { ...jpm, key, ticker: key, label: key, series, return1: (at - 2) * 0.004, close: series[series.length - 1] }
  })
  const instruments = board.instruments.map(item => item.key === 'SECTOR:Financials' ? { ...item, members: [...item.members, ...extra.map(row => row.key)] } : item)
  return { ...board, instruments: [...instruments, ...extra] }
}
const earningsRead = {
  contract: 'sector-earnings-v1', source: 'finnhub', as_of: '2026-11-20T21:00:00+00:00',
  window: { start: '2026-11-13', today: '2026-11-20', end: '2026-12-20' },
  events: [{ ticker: 'GS', date: '2026-11-18', time_precision: 'DATE_ONLY', status: 'COMPLETED', past: true },
    { ticker: 'JPM', date: '2026-12-10', time_precision: 'DATE_ONLY', status: 'SCHEDULED', past: false }],
  members: { JPM: { state: 'SCHEDULED', coverage_end: '2027-02-20' }, GS: { state: 'NONE_IN_WINDOW', coverage_end: '2027-02-20' }, FIN1: { state: 'NO_COVERAGE', coverage_end: null } },
  truncated: false,
}
const sectorQueries = (extra = {}) => ({ 'market-board': withFinancials(), 'stock-research-board': research.board, 'sector-earnings': earningsRead,
  'option-exposure-names': { contract: 'options-exposure-names-v1', available: true, reason: null, session_date: '2026-11-20', underlyers: ['JPM', 'SPY'] }, ...extra })

test('Dec 5: Sector Intelligence looks inside one sector: chart, stocks, table, breadth, move-together, rotation, earnings', () => {
  const html = render(SectorIntelligence, sectorQueries(), 'sector=XLF')
  for (const text of ['XLF against its stocks and SPY', 'Stocks’ average vs XLF · 3M', 'Stocks’ average minus XLF (pp)', 'Each stock · 3M', 'Stocks in XLF', 'Breadth inside the sector',
    'How the stocks move together', 'Rotation inside the sector · stocks vs XLF', 'Earnings · next 30 days', 'Stocks up today', 'Move together',
    'Contrib', 'vs XLF', 'Earnings in the last week: GS', 'Unknown, not “no earnings”', 'How to read this page']) {
    assert.ok(html.includes(text), text)
  }
  assert.match(html, /<strong>XLF · Financials<\/strong>: 8 tracked stocks/)
  assert.match(html, /href="\/ticker\/JPM"/)
  assert.match(html, /href="\/options\/flow\?underlyer=JPM"[^>]*>Options</, 'the Options badge on a name with a chain capture')
  assert.doesNotMatch(html, /underlyer=GS/)
  assert.match(html, /href="\/sector-performance\?focus=XLF&amp;range=63"[^>]*>← Sector Performance/)
  assert.ok(!html.includes('Measure against'), 'one yardstick, SPY')
  // Dec 5 (user): a fifth tile - the sector's stocks with earnings in the next 30 days, and the soonest.
  assert.match(html, /<span>Earnings · next 30 days<\/span><strong>\d+ of 8<\/strong><small>(next: [A-Z, ]+ · [A-Z][a-z]{2} \d+ \((today|in \d+d)\)|none in the window)<\/small>/)
  // Dec 5 (user): the sector's active setups beside the earnings list (fixture: JPM short in two strategies, GS new).
  assert.ok(html.includes('Setups in the sector'))
  assert.match(html, /<span class="si-setups__name">Fair value gap<small>2 stocks<\/small><\/span>/)
  assert.match(html, /href="\/stocks\/research\?ticker=GS"[^>]*>▼ GS<small>new<\/small>/)
  assert.ok((html.match(/<svg/g) ?? []).length >= 5, 'sector, stocks, breadth, move-together and rotation charts are drawn')
  assert.ok((html.match(/class="si-member-line/g) ?? []).length === 8, 'one line per stock')
  assert.doesNotMatch(html, /Market regime|Rotation across horizons|Published equity context/, 'the retained-era panels are gone')
  assert.doesNotMatch(html, /NaN|undefined|Infinity/)
})

test('Dec 5: Sector Intelligence on a thin sector, a sector without a tracked ETF, 1D, and failed reads', () => {
  const thin = render(SectorIntelligence, { 'market-board': board }, 'sector=XLK')
  assert.ok(thin.includes('Needs at least 5 tracked stocks; Technology has 1.'))
  assert.ok(thin.includes('Reading the stored earnings dates…'))
  assert.doesNotMatch(thin, /NaN|undefined|Infinity/)
  // No XLE stock and no stock sector without its ETF in the fixture: XLE's button is off.
  assert.match(thin, /<button[^>]*disabled=""[^>]*>XLE<\/button>/)
  const noEtf = { ...board, instruments: board.instruments.filter(item => item.key !== 'XLF') }
  const fallback = render(SectorIntelligence, { 'market-board': noEtf }, 'sector=SECTOR:Financials')
  assert.ok(fallback.includes('no sector ETF is tracked for this sector'))
  assert.ok(fallback.includes('Financials avg minus SPY (pp)'))
  assert.doesNotMatch(fallback, /NaN|undefined|Infinity/)
  const day = render(SectorIntelligence, sectorQueries({ 'market-board-intraday': key => bars(key[1] === 'SPY' ? 100 : 50) }), 'sector=XLF&range=1d')
  assert.ok(day.includes('class="si-bars"') && day.includes('Average minus XLF') && day.includes('XLF against SPY and QQQ →'))
  assert.ok(!day.includes('Change today') && !day.includes('volume tide'), 'the intraday sector chart is Sector Performance’s, not repeated here')
  assert.doesNotMatch(day, /NaN|undefined|Infinity/)
  const failed = render(SectorIntelligence, sectorQueries({ 'sector-earnings': new Error('Realtime portal is busy'), 'stock-research-board': new Error('down') }), 'sector=XLF')
  assert.ok(failed.includes('Earnings dates unavailable: Realtime portal is busy.'))
  assert.ok(failed.includes('Trend and setups unavailable'))
  assert.ok(render(SectorIntelligence, { 'market-board': new Error('Realtime portal is busy') }).includes('Realtime portal is busy'))
})

test('Dec 5: Sector Performance has one way in to Sector Intelligence, for the focus, keeping the range', () => {
  const html = render(SectorPerformance, { 'market-board': board }, 'focus=XLF&bench=QQQ&range=21')
  assert.match(html, /href="\/sector-intelligence\?sector=XLF&amp;range=21"[^>]*>Inside XLF → Sector Intelligence/)
  assert.equal((html.match(/href="\/sector-intelligence/g) ?? []).length, 1, 'no link on every sector row (user, Dec 5)')
  // A stock in focus opens its sector; a broad ETF has none.
  assert.match(render(SectorPerformance, { 'market-board': board }, 'focus=JPM'), /href="\/sector-intelligence\?sector=XLF&amp;range=63"[^>]*>Inside XLF →/)
  assert.doesNotMatch(render(SectorPerformance, { 'market-board': board }, 'focus=IWM'), /sector-intelligence/)
})

test('Dec 5: Sector Intelligence uses the portal classes, no inline layout styles, and none of the retained-era reads', () => {
  const source = readFileSync(path.join(root, 'pages/SectorIntelligence.tsx'), 'utf8')
  assert.doesNotMatch(source, /getSectorIntelligence|getMarketRegime|getTickersOverview|SectorEquityContext|refetchInterval/)
  // No chart twice (user, Dec 5): the intraday sector chart and the rotation-state tile are Sector Performance's.
  assert.doesNotMatch(source, /getChartData|buildTide|buildWindow|STATE_LABELS/)
  assert.doesNotMatch(source, /CSSProperties|const colors =/)
  // Inline styles only for values the data decides (a tooltip's position, a line's colour), as on Sector Performance.
  for (const match of source.matchAll(/style=\{\{([^}]*)\}\}/g)) assert.match(match[1], /^\s*(left|stroke)\b/, match[1])
})

test('Dec 5: Sector Performance compares how broad each sector’s move is, and no longer lists the stocks', () => {
  const html = render(SectorPerformance, { 'market-board': withFinancials() }, 'focus=XLF&range=21')
  assert.ok(html.includes('Participation by sector') && html.includes('Avg − ETF · 1M') && html.includes('Move together'))
  assert.doesNotMatch(html, /Stocks against (SPY|QQQ)|mb-table--stocks/, 'the stocks are on Sector Intelligence and All Tickers')
  const table = html.slice(html.indexOf('mb-table--participation'))
  const xlf = table.slice(table.indexOf('<strong>XLF</strong>'), table.indexOf('</tr>', table.indexOf('<strong>XLF</strong>')))
  assert.match(xlf, /<td>8<\/td>/, 'eight Financials stocks')
  assert.match(xlf, /<td>-?0\.\d\d<\/td>|<td>1\.00<\/td>/, 'a move-together value with five or more stocks')
  assert.match(table, /<strong>XLK<\/strong>[\s\S]*?title="Needs 5 stocks"/, 'one tracked tech stock: no correlation')
  assert.match(table, /<tr class="is-selected"><td><button[^>]*aria-pressed="true"><strong>XLF/, 'the focused sector is marked')
  assert.doesNotMatch(html, /NaN|undefined|Infinity/)
})

test('Dec 5: All Tickers’ Strength view adds correlation with SPY and the rotation state from the market board', () => {
  const html = render(AllTickers, { 'stock-research-board': research.board, 'market-board': board }, 'view=strength')
  assert.ok(html.includes('Corr to SPY') && html.includes('Rotation vs SPY'))
  const jpm = board.instruments.find(item => item.key === 'JPM')
  assert.ok(html.includes(jpm.statistics.SPY.correlation.toFixed(2)))
  if (jpm.rotation?.SPY) assert.ok(html.includes(jpm.rotation.SPY.state.startsWith('LEADING') ? 'Leading · ' : 'Lagging · '))
  // Without the market board the two columns show a dash and the rest of the table is as before.
  const without = render(AllTickers, { 'stock-research-board': research.board, 'market-board': new Error('busy') }, 'view=strength')
  assert.ok(without.includes('Corr to SPY') && without.includes('60-session rank'))
  assert.doesNotMatch(html + without, /NaN|undefined|Infinity/)
})
