// Dec 1 2026 (r202 read): live prices from the open. With REALTIME_V2_API_LIVE_1M_QUOTES=ON the All Tickers session
// list names `running_session` from the exchange open, and a quote may be '1m_live' with the day's bar so far
// (`session_bar`). Without either field every page reads exactly as before.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { createRequire, Module } from 'node:module'
import path from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import ts from 'typescript'

const require = createRequire(import.meta.url)
const root = fileURLToPath(new URL('../src/', import.meta.url))

function load(queries = {}) {
  const filename = path.join(root, 'services/livePrices.ts')
  const module = new Module(filename)
  module.filename = filename
  module.paths = Module._nodeModulePaths(path.dirname(filename))
  const seen = []
  const useQuery = options => {
    seen.push(options)
    return { data: queries[options.queryKey[0]]?.(options) }
  }
  module.require = specifier => (specifier === './api' ? {} : specifier === '@tanstack/react-query' ? { useQuery }
    : specifier === 'react' ? { useMemo: callback => callback() } : require(specifier))
  module._compile(ts.transpileModule(readFileSync(filename, 'utf8').replaceAll('import.meta.env', 'globalThis.__liveEnvironment'), {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 },
  }).outputText, filename)
  return { ...module.exports, seen }
}

globalThis.__liveEnvironment = { VITE_REALTIME_ONLY: 'true' }
const session = '2026-11-27'
const at = text => Date.parse(text) / 1000
const lastClose = { ticker: 'AAPL', price: 276.97, previous_close: 277.55, change: -0.58, change_percent: -0.21,
  as_of: '2026-11-25T21:00:00+00:00', trade_date: '2026-11-25', source: '5m' }
const minute = { ...lastClose, price: 277.9, previous_close: 276.97, change: 0.93, change_percent: 0.34,
  as_of: '2026-11-27T14:31:00+00:00', trade_date: session, source: '1m_live',
  session_bar: { time: at('2026-11-27T14:30:00Z'), open: 277.1, high: 278.2, low: 276.8, close: 277.9, volume: 412345,
    forming: true, as_of: '2026-11-27T14:31:00+00:00', minute_bars: 1 } }
const lastSessionBars = [{ time: at('2026-11-25T20:55:00Z'), open: 276, high: 999, low: 1, close: 276.97, volume: 7777 }]

test('the running session is the API\'s running_session when named, else today\'s publication decides as before', () => {
  const { runningSessionOf } = load()
  // Before today's first window: the last close's summary is current, so only the new field names today.
  assert.equal(runningSessionOf({ current_session: '2026-11-25', current_is_session_close: true, running_session: session }), session)
  assert.equal(runningSessionOf({ current_session: '2026-11-25', current_is_session_close: true }), null)
  // Without the field (switch OFF, outside a session, an older API): today's rule, unchanged.
  assert.equal(runningSessionOf({ current_session: session, current_is_session_close: false }), session)
  assert.equal(runningSessionOf({ current_session: session, current_is_session_close: false, running_session: null }), session)
  assert.equal(runningSessionOf({ current_session: session, current_is_session_close: true, running_session: '' }), null)
  assert.equal(runningSessionOf(undefined), null)
})

test('useRunningSession reads the closing sessions with the new rule', () => {
  const { useRunningSession, seen } = load({ 'running-session': () => ({ current_session: '2026-11-25', current_is_session_close: true, running_session: session }) })
  assert.equal(useRunningSession(), session)
  assert.deepEqual(seen[0].queryKey, ['running-session'])
  assert.equal(seen[0].enabled, true)
})

test('a 1m_live quote brings today\'s open, high, low and volume before any 5m bar of today exists', () => {
  const { toLivePrice } = load()
  assert.deepEqual(toLivePrice(minute, lastSessionBars, session), {
    ticker: 'AAPL', price: 277.9, changePercent: 0.34, asOf: minute.as_of, open: 277.1, high: 278.2, low: 276.8, volume: 412345,
  })
  // The last session's close is not today's price, and a 5m quote keeps reading its range from today's bars.
  assert.equal(toLivePrice(lastClose, lastSessionBars, session), null)
  const fiveMinute = { ...minute, source: '5m_store', session_bar: undefined }
  assert.deepEqual(toLivePrice(fiveMinute, lastSessionBars, session),
    { ticker: 'AAPL', price: 277.9, changePercent: 0.34, asOf: minute.as_of, open: null, high: null, low: null, volume: null })
  // A session bar on a quote that is not 1m_live is not trusted.
  assert.equal(toLivePrice({ ...minute, source: '5m' }, [], session).open, null)
})

test('useLivePrices asks for quotes from the open and reads the bars only for quotes without a 1m session bar', () => {
  const quotes = new Map([['AAPL', minute], ['MSFT', { ...minute, ticker: 'MSFT' }]])
  const { useLivePrices, seen } = load({ 'live-quotes': () => quotes, 'live-bars': () => undefined })
  const live = useLivePrices(['AAPL', 'MSFT'], session)
  const [quoteRead, barRead] = seen
  assert.equal(quoteRead.enabled, true)
  assert.deepEqual(quoteRead.queryKey, ['live-quotes', session, 'AAPL,MSFT'])
  assert.equal(barRead.enabled, false, 'every quote is 1m_live: no session-bars read')
  assert.equal(live.asOf, minute.as_of)
  assert.equal(live.prices.get('AAPL').open, 277.1)

  const mixed = new Map([['AAPL', minute], ['MSFT', { ...minute, ticker: 'MSFT', source: '5m', session_bar: undefined, as_of: '2026-11-27T14:35:00+00:00' }]])
  const second = load({ 'live-quotes': () => mixed, 'live-bars': () => undefined })
  const result = second.useLivePrices(['AAPL', 'MSFT'], session)
  assert.equal(second.seen[1].enabled, true)
  assert.deepEqual(second.seen[1].queryKey, ['live-bars', session, 'AAPL,MSFT', '2026-11-27T14:35:00+00:00'])
  assert.equal(result.asOf, '2026-11-27T14:35:00+00:00')
})

test('without 1m quotes the bars follow the newest quote, as before', () => {
  const plain = new Map([['AAPL', { ...lastClose, trade_date: session, as_of: '2026-11-27T14:40:00+00:00' }]])
  const { useLivePrices, newestAsOf, seen } = load({ 'live-quotes': () => plain, 'live-bars': () => undefined })
  useLivePrices(['AAPL'], session)
  assert.deepEqual(seen[1].queryKey, ['live-bars', session, 'AAPL', '2026-11-27T14:40:00+00:00'])
  assert.equal(newestAsOf(plain, session, true), newestAsOf(plain, session, false))
  assert.equal(newestAsOf(new Map([['AAPL', lastClose]]), session, false), null)
})

test('All Tickers follows the store\'s live session; the store keeps runningSession for the pickers', () => {
  const store = readFileSync(path.join(root, 'layout/sessionDate.tsx'), 'utf8')
  assert.match(store, /const runningSession = followsRunningSession && data\?\.current_is_session_close === false \? data\.current_session \?\? null : null/)
  assert.match(store, /typeof data\?\.running_session === 'string' && data\.running_session \? data\.running_session : runningSession/)
  const page = readFileSync(path.join(root, 'pages/TickersOverview.tsx'), 'utf8')
  assert.match(page, /const \{ pinned: scanDate, liveSession: livePriceSession \} = useSessionDate\(\)/)
  assert.match(page, /const live = useLivePrices\(liveTickers, liveSession\)/)
})
