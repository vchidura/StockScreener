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

/* P1-2 (Nov 28 fix session): on Nov 27 the ticker pages of SNDK / APH / MNST / CRWV / GEV showed "STALE DATA ... Behind
   within the current session" although every published timeframe was current: the freshness read counted the setup
   reasons the backend gives by design (RAW_SPLIT_WINDOW_REVIEW on 1h / 30m, SETUP_HISTORY_SHORT on 1mo) as unavailable
   data. The fixture holds the real r194 API payloads (copy of the Nov 27 close, clock pinned; see its `_source`). */

const require = createRequire(import.meta.url)
const root = fileURLToPath(new URL('../src/', import.meta.url))
const fixture = JSON.parse(readFileSync(new URL('./fixtures/tickerFreshnessNov27.json', import.meta.url), 'utf8'))
const COHORT = '59a71687-7dd0-5d38-a6dd-13d10008aaaa'

function compile(file, overrides = {}) {
  const filename = path.join(root, file)
  const module = new Module(filename)
  module.filename = filename
  module.paths = Module._nodeModulePaths(path.dirname(filename))
  module.require = specifier => (Object.hasOwn(overrides, specifier) ? overrides[specifier] : require(specifier))
  module._compile(ts.transpileModule(readFileSync(filename, 'utf8').replaceAll('import.meta.env', 'globalThis.__byDesignEnvironment'), {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022, jsx: ts.JsxEmit.ReactJSX },
  }).outputText, filename)
  return module.exports
}

/** The real services/api.ts over a fake HTTP client that answers with one fixture case. */
function services(cases) {
  const get = async url => {
    const [, ticker, route] = url.match(/^\/stock\/([A-Z]+)\/(workspace-publication|trade-setup\/multi)$/) ?? []
    const item = cases[ticker]
    if (!item) throw new Error(`unexpected read ${url}`)
    return { data: route === 'workspace-publication' ? item.publication : item.setup }
  }
  return compile('services/api.ts', {
    axios: { default: { create: () => ({ get }), isAxiosError: () => false } },
    './portalIdentity': {
      realtimeCohortId: () => COHORT, realtimeOptionsCohortId: () => undefined, realtimeOptionsReadsEnabled: () => false,
    },
  })
}

const withEnvironment = async run => {
  const previous = globalThis.__byDesignEnvironment
  globalThis.__byDesignEnvironment = { VITE_REALTIME_ONLY: 'true' }
  try { return await run() } finally { globalThis.__byDesignEnvironment = previous }
}

test('P1-2: by-design setup reasons are per-timeframe notes, not staleness (real Nov 27 payloads)', () => withEnvironment(async () => {
  const sndk = fixture.SNDK_in_session
  assert.deepEqual(sndk.setup.errors, { '1h': 'RAW_SPLIT_WINDOW_REVIEW', '1mo': 'SETUP_HISTORY_SHORT', '30m': 'RAW_SPLIT_WINDOW_REVIEW' })
  const api = services({ SNDK: sndk, MNST: fixture.MNST_in_session, CRWV: fixture.CRWV_in_session, AAPL: fixture.AAPL_after_close })

  const status = await api.fetchMaterializationStatus(undefined, 'SNDK')
  assert.equal(status.status, 'READY')
  assert.deepEqual(status.stale_intervals, [])
  assert.equal(status.staleness_sessions, 0)
  assert.equal(status.oldest_stale_market_time, null)
  assert.deepEqual(status.interval_notes, sndk.setup.errors)
  for (const ticker of ['MNST', 'CRWV']) {
    const other = await api.fetchMaterializationStatus(undefined, ticker)
    assert.equal(other.status, 'READY', ticker)
    assert.deepEqual(other.stale_intervals, [], ticker)
    assert.deepEqual(other.interval_notes, fixture[`${ticker}_in_session`].setup.errors, ticker)
  }
  // Clean control: no reasons, no notes, nothing stale.
  const aapl = await api.fetchMaterializationStatus(undefined, 'AAPL')
  assert.equal(aapl.status, 'READY')
  assert.deepEqual(aapl.stale_intervals, [])
  assert.equal('interval_notes' in aapl, false)
}))

test('P1-2: real staleness and real unavailability keep their status beside by-design notes', () => withEnvironment(async () => {
  // After the early close SNDK's close publication had failed: 1d one session behind, 1wk expired (real), plus the notes.
  const late = fixture.SNDK_after_close
  const aaplMissing = structuredClone(fixture.AAPL_after_close)
  delete aaplMissing.setup.setups['1h']
  delete aaplMissing.setup.setup_read_metrics['1h']
  aaplMissing.setup.errors = { '1h': 'RETAINED_INTERVAL_UNAVAILABLE' }
  const api = services({ SNDK: late, AAPL: aaplMissing })

  const status = await api.fetchMaterializationStatus(undefined, 'SNDK')
  assert.equal(status.status, 'EXPIRED')
  assert.equal(status.staleness_sessions, 4)
  assert.deepEqual(status.stale_intervals, ['1d', '1wk'])
  assert.equal(status.oldest_stale_market_time, late.setup.setup_read_metrics['1wk'].market_time)
  assert.deepEqual(status.interval_notes, late.setup.errors)

  const missing = await api.fetchMaterializationStatus(undefined, 'AAPL')
  assert.equal(missing.status, 'UNAVAILABLE')
  assert.deepEqual(missing.stale_intervals, ['1h'])
  assert.equal('interval_notes' in missing, false)
}))

test('P1-2: the reason notes are plain language for the two by-design codes only', () => withEnvironment(async () => {
  const api = services({})
  assert.match(api.setupReasonNote('RAW_SPLIT_WINDOW_REVIEW'), /^Withheld by design: a stock split/)
  assert.match(api.setupReasonNote('SETUP_HISTORY_SHORT'), /^Not computed by design: .*50 bars/)
  for (const reason of ['RETAINED_INTERVAL_UNAVAILABLE', 'toString', 'hasOwnProperty', '', null, undefined]) {
    assert.equal(api.setupReasonNote(reason), null, String(reason))
  }
  // The ticker page shows the note on the selected timeframe and in the timeframe matrix instead of the raw code.
  const detail = readFileSync(path.join(root, 'pages/TickerDetail.tsx'), 'utf8')
  assert.match(detail, /const tradeSetupError = setupReasonNote\(tradeSetupReason\) \?\? tradeSetupReason/)
  assert.match(detail, /const note = setupReasonNote\(multiSetup\?\.errors\[timeframe\]\)/)
  assert.match(detail, /\{note \? `Unavailable · \$\{note\}` : 'Unavailable'\}/)
}))

test('P1-2: the banner stays off for SNDK in session and still shows real staleness', () => withEnvironment(async () => {
  const originalWindow = globalThis.window
  globalThis.window = { setInterval: () => 1, clearInterval: () => {}, setTimeout: () => 2, clearTimeout: () => {} }
  // Nov 27 was an early close (18:00 UTC); the read is inside the session.
  const market = {
    calendar: 'XNYS', session: '2026-11-27', checked_at: '2026-11-27T17:57:30Z', is_trading_session: true,
    notifications_enabled: true, session_open: '2026-11-27T14:30:00Z', session_close: '2026-11-27T18:00:00Z',
  }
  const render = async item => {
    const api = services({ SNDK: item })
    let state, effect
    const { StalenessBanner } = compile('layout/StalenessBanner.tsx', {
      react: { ...React, useState: () => [state ?? null, value => { state = value }], useEffect: callback => { effect ??= callback } },
      'react-router-dom': { useLocation: () => ({ pathname: '/ticker/SNDK' }), useSearchParams: () => [new URLSearchParams()] },
      './navigation': { activeTickerSymbol: () => 'SNDK' },
      '../pages/publicationNavigation': { isDailyStrategyPath: () => false },
      '../services/portalIdentity': { realtimeOptionsReadsEnabled: () => false },
      '../services/api': {
        fetchMarketNotificationWindow: async () => market,
        fetchMaterializationStatus: api.fetchMaterializationStatus,
        fetchOptionsMaterializationStatus: async () => { throw new Error('not an Options page') },
        fetchScreeningMaterializationStatus: async () => { throw new Error('not the screener') },
      },
    })
    const realNow = Date.now
    Date.now = () => Date.parse(market.checked_at)
    try {
      StalenessBanner()
      const cleanup = effect()
      for (let turn = 0; turn < 5; turn += 1) await new Promise(setImmediate)
      const html = renderToStaticMarkup(StalenessBanner())
      cleanup()
      assert.ok(state?.status, 'the banner read a status')
      return { html, status: state.status }
    } finally {
      Date.now = realNow
    }
  }
  try {
    const current = await render(fixture.SNDK_in_session)
    assert.equal(current.status.status, 'READY')
    assert.equal(current.html, '')
    // The same SNDK page after its close publication failed: really behind, the banner says so, notes are not listed.
    const late = await render(fixture.SNDK_after_close)
    assert.match(late.html, /STALE DATA/)
    assert.match(late.html, /4 sessions behind\./)
    assert.match(late.html, /Affected timeframes: 1d, 1wk\./)
  } finally {
    globalThis.window = originalWindow
  }
}))
