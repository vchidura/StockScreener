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
}

function compile(file) {
  const filename = path.join(root, file)
  const module = new Module(filename)
  module.filename = filename
  module.paths = Module._nodeModulePaths(path.dirname(filename))
  module.require = specifier => {
    if (specifier.endsWith('.css')) return {}
    if (specifier === './marketBoardModel') return compile('pages/marketBoardModel.ts')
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
  for (const text of ['Stock alerts · latest run', 'Option alerts · latest run', '▲ Long', '▼ Short', 'Directional', 'Movers', 'Setups at an edge', 'Bull flag', 'Negative gamma', 'Calls +$3K', 'no publication']) {
    assert.ok(html.includes(text), text)
  }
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
  for (const text of ['not current', 'No stock alerts in the latest run.', 'Option alerts could not be read.', 'No daily pattern is at or near its boundary.', 'no chain capture', 'No stored prints yet']) {
    assert.ok(html.includes(text), text)
  }
  assert.doesNotMatch(html, /NaN|undefined|Infinity/)
  assert.ok(render(Dashboard, { 'market-board': new Error('busy') }).includes('Market Board unavailable'))
})
