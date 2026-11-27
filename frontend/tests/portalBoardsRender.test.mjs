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
const Dashboard = compile('pages/DashboardNext.tsx').default
const StockResearch = compile('pages/StockResearchPage.tsx').default
const AllTickers = compile('pages/AllTickersBoard.tsx').default

test('Market Conditions draws every panel from a backend-built board', () => {
  const html = render(MarketConditions, { 'market-board': board, 'market-board-intraday': key => bars(key[1] === 'SPY' ? 100 : 50), 'options-tide': key => tide(key[1]) })
  for (const text of ['Sector focus', 'Measure against', 'Market tide', 'Options tide', 'Rotation map', 'Sector board', 'Seasonality by month', 'Breadth of the tracked stocks', 'Stocks against SPY', 'How to read this page']) {
    assert.ok(html.includes(text), text)
  }
  assert.ok((html.match(/<svg/g) ?? []).length >= 5, 'charts are drawn')
  assert.match(html, />XLF<\/button>/)
  assert.doesNotMatch(html, />SPY<\/button><button[^>]*>QQQ<\/button><button[^>]*>XL/, 'the yardsticks are not in the sector focus row')
  assert.doesNotMatch(html, /NaN|undefined|Infinity/)
})

test('Market Conditions holds up without intraday bars or option prints, and with a stock in focus', () => {
  const html = render(MarketConditions, { 'market-board': board, 'options-tide': new Error('Advanced Options stored reads are disabled') }, 'focus=JPM&bench=QQQ&range=21')
  assert.ok(html.includes('No 5-minute bars are stored for JPM yet.'))
  assert.ok(html.includes('Options tide unavailable: Advanced Options stored reads are disabled'))
  assert.ok(html.includes('JPM ×') && html.includes('Stocks against QQQ'))
  assert.doesNotMatch(html, /NaN|undefined|Infinity/)
  assert.ok(render(MarketConditions, { 'market-board': new Error('Realtime portal is busy') }).includes('Realtime portal is busy'))
})

test('Market Conditions renders a board with no sector ETFs, no breadth and no seasonality', () => {
  const bare = { ...board, instruments: board.instruments.filter(item => item.kind === 'BENCHMARK'), breadth: null, seasonality: {}, weekdays: {}, unclassified: ['SMH'] }
  const html = render(MarketConditions, { 'market-board': bare })
  assert.ok(html.includes('not in a sector') && html.includes('SMH'))
  assert.doesNotMatch(html, /NaN|undefined|Infinity/)
})

test('Nov 25: a running-close board names the session its daily bars end with; without bar_date the stamp is as before', () => {
  const before = render(MarketConditions, { 'market-board': board })
  assert.ok(before.includes(`${board.daily_sessions} stored daily sessions · seasonality`))
  assert.ok(!before.includes('live price'))
  const live = render(MarketConditions, { 'market-board': { ...board, bar_date: '2026-11-19' } })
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
    'dashboard-patterns': { scanned: 3, matched_tickers: 2, results: [
      { ticker: 'GS', pattern: { type: 'BULL_FLAG', name: 'Bull flag', bias: 'BULLISH', readiness: 'AT_EDGE', boundary_role: 'resistance', boundary_price: 500, edge_distance_atr: null } },
      { ticker: 'JPM', pattern: { type: 'BEAR_FLAG', name: 'Bear flag', bias: 'BEARISH', readiness: 'FORMING', boundary_role: 'support', boundary_price: 240, edge_distance_atr: 0.4 } }] },
    'dashboard-exposure': key => ({ available: true, underlyer: key[1], spot: '700', levels: { regime_at_spot: 'NEGATIVE_GAMMA', flip_spot: '705', flip_distance_to_spot_fraction: 0.0071, call_wall: { strike: '710', distance_to_spot_fraction: 0.014 }, put_wall: null } }),
    'options-tide': key => tide(key[1]),
  }, '', identity)
  for (const text of ['Stock alerts · latest run', 'Option alerts · latest run', '▲ Long', '▼ Short', 'Directional', 'Movers', 'Setups at an edge', 'Bull flag', 'Negative gamma', 'Calls +$3K']) {
    assert.ok(html.includes(text), text)
  }
  // Nov 26 (user): the status strip stays, without its session / "prices as of" line (the page header shows both).
  assert.match(html, /aria-label="Session status"/)
  for (const text of ['no publication', 'Tickers', 'index and other ETFs']) assert.ok(html.includes(text), text)
  assert.ok(!html.includes('prices as of'), 'no session / time line in the strip')
  assert.ok(!html.includes('Not current'), 'no warning line while the board is current')
  assert.ok(!html.includes('Bear flag'), 'a pattern that is only forming is not listed')
  assert.match(html, /href="\/market-conditions\?focus=XLF"/)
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

test('Stocks Research draws one stock and the board from a backend-built read', () => {
  const html = render(StockResearch, { 'stock-research-board': research.board, 'stock-research': research.stock }, 'ticker=JPM&bench=QQQ')
  for (const text of ['Stock · type to search', 'Measure against', 'price, trend and strategies by session', 'Direction evidence', 'Relative strength · JPM against SPY, QQQ, XLF',
    'Volatility · JPM', 'Strategies on JPM today', 'What followed each setup', 'Levels around', 'Momentum · JPM', 'Research board', 'How to read this page',
    'Momentum pullback', 'Bearish bounce', 'Fair value gap', 'completed daily sessions', 'strategy states since']) {
    assert.ok(html.includes(text), text)
  }
  assert.equal((html.match(/class="ov-brief /g) ?? []).length, 1, 'one summary strip: the data stamp is folded into it')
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
  assert.ok((html.match(/<svg/g) ?? []).length >= 20, 'charts and strips are drawn')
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
    'No reading', 'No monthly bars are stored for JPM.', 'no stored daily bars: GONE']) {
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

test('Market Conditions totals trend, volatility and setups from the research board and links each to All Tickers', () => {
  const html = render(MarketConditions, { 'market-board': board, 'stock-research-board': research.board })
  const stocks = research.board.rows.filter(row => row.kind === 'STOCK')
  for (const text of ['Trend mix · tracked stocks', 'Volatility · tracked stocks', 'Strategy setups', 'href="/overview?chips=uptrend"', 'href="/overview?chips=compressed"', 'href="/overview?chips=setup"',
    `▲ ${stocks.filter(row => row.trend > 0).length}`]) {
    assert.ok(html.includes(text), text)
  }
  assert.ok(!html.includes('Not in the tracked universe'), 'the index tiles the Market Board already shows are gone')
  assert.ok(render(MarketConditions, { 'market-board': board }).includes('Trend read unavailable'))
})
