import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import ts from 'typescript'

// Nov 23 (user): Pattern Watch beside the live price, the hold status and the forming-bar view.
const read = path => readFileSync(new URL(path, import.meta.url), 'utf8')

const helpers = async () => {
  const compiled = ts.transpileModule(read('../src/pages/patternWatchLive.ts'), {
    compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 },
  })
  return import(`data:text/javascript;base64,${Buffer.from(compiled.outputText).toString('base64')}`)
}

const pattern = { type: 'ASCENDING_TRIANGLE', bias: 'BULLISH', readiness: 'FORMING', start_time: 1, end_time: 2 }
const daily = {
  ticker: 'AAPL', sector: 'Technology', interval: '1d', last_close: 342.85, pattern, channel: null,
  last_price: 348.76, last_price_time: '2026-11-23T16:05:00+00:00', analyzed_through: '2026-11-20T21:00:00+00:00',
  analyzed_session: '2026-11-20',
  live: { position: 'INSIDE', upper: 350.1, lower: 340.2, upper_role: 'resistance', lower_role: 'support', boundary: 350.1,
    boundary_role: 'resistance', boundary_distance_pct: 0.38, invalidation_distance_pct: -3.1, bars_ahead: 1, apex_passed: false },
}

test('a daily row reads "Prior close X (Nov 20) · Now Y" and is labelled as of that close', async () => {
  const { priceCell, analyzedAsOf, liveDistance } = await helpers()
  const cell = priceCell(daily)
  assert.equal(cell.analyzed, 'Prior close $342.85 (Nov 20)')
  assert.equal(cell.now, 'Now $348.76')
  assert.match(cell.title, /^Prior close \$342\.85 \(Nov 20\) · Now \$348\.76 \(11:05 AM ET\)$/)
  assert.equal(analyzedAsOf(daily), 'as of Nov 20 close')
  assert.equal(liveDistance(daily), 'Now 0.38% to resistance $350.10')
  assert.equal(liveDistance({ ...daily, live: { ...daily.live, position: 'ABOVE' } }), 'Now above resistance $350.10')
  // a saved close (price = the analyzed close) shows the close only
  const closing = { ...daily, last_price: 342.85, last_price_time: '2026-11-20T21:00:00+00:00' }
  assert.deepEqual(priceCell(closing), { analyzed: 'Close $342.85 (Nov 20)', now: null, title: 'Close $342.85 (Nov 20)' })
  assert.equal(analyzedAsOf(closing), null)
  // a publication without the new fields keeps today's cell
  assert.equal(priceCell({ ...daily, last_price: undefined, last_price_time: undefined, analyzed_through: undefined,
    analyzed_session: undefined }).analyzed, '$342.85')
  const weekly = { ...daily, interval: '1wk', analyzed_session: '2026-11-20' }
  assert.equal(priceCell(weekly).analyzed, 'Close $342.85 (Nov 20)')
  const intraday = { ...daily, interval: '30m', analyzed_through: '2026-11-23T16:00:00+00:00', analyzed_session: '2026-11-23' }
  assert.equal(priceCell(intraday).analyzed, 'Analyzed $342.85 (11:00 AM ET)')
  assert.equal(analyzedAsOf(intraday), null)
})

test('hold statuses, held rows and the forming-bar view', async () => {
  const { watchView, patternRows, matchesWatchFilter, readsRunningSession } = await helpers()
  const held = { ...daily, watch: { status: 'BREAKOUT_UP', detected: false, first_seen_session: '2026-11-18',
    last_detected_session: '2026-11-19', last_detected_at: '2026-11-19T21:00:00+00:00', first_seen_at: '2026-11-18T21:00:00+00:00',
    cross: { side: 'UP', at: '2026-11-20T14:35:00+00:00', price: 351.2, level: 350.1 }, invalidated: null } }
  assert.deepEqual(watchView(held), { status: 'BREAKOUT_UP', label: 'Broke out',
    detail: 'above $350.10: $351.20 at 9:35 AM ET · not detected since Nov 19' })
  const expired = { ...held, watch: { ...held.watch, status: 'EXPIRED', cross: null, expired_reason: 'APEX_PASSED' } }
  assert.equal(watchView(expired).detail, 'lines met without a break · not detected since Nov 19')
  const failed = { ...held, watch: { ...held.watch, status: 'INVALIDATED', invalidated: { at: '2026-11-20T16:05:00+00:00', price: 339.5, level: 340 } } }
  assert.equal(watchView(failed).detail, 'above $350.10: $351.20 at 9:35 AM ET · then $339.50 at 11:05 AM ET beyond the invalidation level $340.00 · not detected since Nov 19')
  assert.equal(watchView(daily), null)
  const detected = { ...daily, watch: { ...held.watch, status: 'FORMING', detected: true, cross: null } }
  const data = { results: [detected], held_results: [held], forming_bar_view: { results: [{ ...daily, analysis: 'FORMING_BAR' }] } }
  assert.deepEqual(patternRows(data, false), [detected, held])
  assert.deepEqual(patternRows(data, true).map(row => row.analysis), ['FORMING_BAR'])
  assert.deepEqual(patternRows({ results: [detected] }, true), [detected])
  assert.equal(matchesWatchFilter(held, 'held'), true)
  assert.equal(matchesWatchFilter(detected, 'held'), false)
  assert.equal(matchesWatchFilter(detected, 'detected'), true)
  assert.equal(matchesWatchFilter(held, 'BREAKOUT_UP'), true)
  assert.equal(matchesWatchFilter(daily, 'all'), true)
  assert.equal(readsRunningSession(true, '2026-11-23', '2026-11-23'), true)
  assert.equal(readsRunningSession(true, '2026-11-23', '2026-11-20'), false)
  assert.equal(readsRunningSession(true, null, '2026-11-20'), false)
  assert.equal(readsRunningSession(false, '2026-11-23', '2026-11-23'), false)
})

test('Pattern Watch follows the running session and opens today\'s chart from it', () => {
  const session = read('../src/layout/sessionDate.tsx')
  assert.match(session, /const followsRunningSession = isTicker \|\| isAllTickers \|\| isPattern/)
  const page = read('../src/pages/PatternWatch.tsx')
  assert.match(page, /const readingLive = readsRunningSession\(realtimeOnly, runningSession, sessionDate\)/)
  assert.match(page, /if \(realtimeOnly && readingLive\) return scanChartPatterns\(interval, refresh\)/)
  assert.match(page, /if \(!realtimeOnly \|\| readingLive\) return scanTickerChartPatterns\(selectedTicker, refresh\)/)
  // a saved date still reads its close, exactly as before
  assert.match(page, /scanChartPatterns\(interval, refresh, undefined, true, sessionDate\)/)
  assert.doesNotMatch(page, /refetchInterval/)   // Dec 5 (user): manual refresh only
  assert.match(page, /if \(realtimeOnly && readingLive\) \{\r?\n\s+\/\/ Today's chart[^\r\n]*\r?\n\s+query\.delete\('session_date'\)/)
  assert.match(page, /\{ key: 'watch', label: 'Status' \}/)
  assert.match(page, /\{ key: 'close', label: 'Price' \}/)
  assert.match(page, /aria-label="Pattern status"/)
  assert.match(page, /aria-label="Pattern bars"/)
  const api = read('../src/services/api.ts')
  assert.match(api, /held_results\?: PatternWatchRow\[\]/)
  assert.match(api, /forming_bar_view\?:/)
  assert.match(api, /last_close: number \| null\r?\n\s+pattern: FormingChartPattern/)
})

test('Dec 5: rows of the retired pattern types never reach the table, held rows included', async () => {
  const { patternRows, isShownPattern } = await helpers()
  const retired = type => ({ ...daily, pattern: { ...pattern, type } })
  const data = {
    results: [daily, retired('HEAD_AND_SHOULDERS'), retired('TRIPLE_BOTTOM')],
    held_results: [retired('INVERSE_HEAD_AND_SHOULDERS'), retired('TRIPLE_TOP'), { ...daily, ticker: 'MSFT' }],
  }
  assert.deepEqual(patternRows(data, false).map(row => `${row.ticker}:${row.pattern.type}`),
    ['AAPL:ASCENDING_TRIANGLE', 'MSFT:ASCENDING_TRIANGLE'])
  assert.equal(isShownPattern({ type: 'FALLING_WEDGE' }), true)
  assert.equal(isShownPattern({ type: 'TRIPLE_TOP' }), false)
})
