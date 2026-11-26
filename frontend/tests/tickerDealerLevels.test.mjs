import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import ts from 'typescript'

// Nov 26 (user): dealer gamma clusters on the ticker chart, only for names whose options gamma is computed. The model is
// pure; the chart wiring, API reader and URL state are checked from their sources.
const read = path => readFileSync(new URL(path, import.meta.url), 'utf8').replace(/\r/g, '')
const compiled = ts.transpileModule(read('../src/pages/ticker/dealerLevelsModel.ts'),
  { compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 } })
const model = await import(`data:text/javascript;base64,${Buffer.from(compiled.outputText).toString('base64')}`)
const chart = read('../src/pages/TickerDetail.tsx')
const api = read('../src/services/api.ts')
const preferences = read('../src/pages/ticker/chartPreferences.ts')
const primitive = read('../src/pages/ticker/dealerBandsPrimitive.ts')

const NAMES = { contract: 'options-exposure-names-v1', available: true, reason: null, session_date: '2026-11-25',
  underlyers: ['AAPL', 'QQQ', 'SPY'] }

const cluster = (overrides = {}) => ({ rank: 1, low_strike: '630', high_strike: '637', band_low: '628.4', band_high: '638.6',
  center: '633.2', share: 0.213, gross: 1, net: -1, call: 1, put: -2, net_share: -0.5, side: 'NEGATIVE', strikes: 8,
  distance_to_spot_fraction: -0.001, contains_spot: true, tags: [], ...overrides })

const levelsRead = (overrides = {}) => ({
  available: true, reason: null, underlyer: 'QQQ', session_date: '2026-11-25', observed_at: '2026-11-25T20:55:30+00:00',
  spot: '633.95', scope: 'all', quality_reasons: [],
  levels: { flip_spot: '670.10', flip_distance_to_spot_fraction: 0.057, regime_at_spot: 'NEGATIVE_GAMMA',
    flip_search: { low: '507', high: '760', crossings: 1 },
    call_wall: { strike: '700', gamma_notional_per_percent: 1, distance_to_spot_fraction: 0.1 },
    put_wall: { strike: '630', gamma_notional_per_percent: 1, distance_to_spot_fraction: -0.006 },
    peak_gamma_strike: '630', gamma_walls: [], net_gamma_notional_per_percent: -785_700_000 },
  clusters: { version: 'dealer-clusters-v1', available: true, reason: null, clusters: [
    cluster(),
    cluster({ rank: 2, band_low: '699.1', band_high: '708.3', share: 0.12, side: 'POSITIVE' }),
  ] },
  ...overrides,
})

test('the tool is enabled only for names with an options chain capture, and says why otherwise', () => {
  assert.deepEqual(model.dealerToolState('qqq', NAMES, { loading: false, error: null }).enabled, true)
  const other = model.dealerToolState('MSFT', NAMES, { loading: false, error: null })
  assert.equal(other.enabled, false)
  assert.match(other.title, /only for the 3 names with an options chain capture; MSFT is not one of them/)
  assert.deepEqual(model.dealerToolState('QQQ', undefined, { loading: true, error: null }),
    { enabled: false, title: 'Checking which names have options gamma…' })
  assert.equal(model.dealerToolState('QQQ', undefined, { loading: false, error: 'Options exposure read is off' }).enabled, false)
  assert.equal(model.dealerToolState('QQQ', { ...NAMES, available: false, underlyers: [] }, { loading: false, error: null }).enabled, false)
})

test('bands and lines: clusters top-down with G tags by share, zero gamma a line, walls axis labels only', () => {
  const overlay = model.dealerOverlay(levelsRead())
  assert.deepEqual(overlay.bands.map(band => [band.low, band.high, band.side, band.tag, band.label]), [
    [699.1, 708.3, 'POSITIVE', 'G2', 'DEALER CLUSTER  +γ 12%'],
    [628.4, 638.6, 'NEGATIVE', 'G1', 'DEALER CLUSTER  −γ 21%'],
  ])
  assert.deepEqual(overlay.bands.map(band => Number(band.strength.toFixed(2))), [0.4, 0.71])
  assert.deepEqual(overlay.lines, [
    { price: 670.1, kind: 'flip', title: 'Zero G', lineVisible: true },
    { price: 700, kind: 'call_wall', title: 'Call wall', lineVisible: false },
    { price: 630, kind: 'put_wall', title: 'Put wall', lineVisible: false },
  ])
  // A wall inside a band is named on the band, not drawn again (NVDA Nov 25: both walls at 150 inside G1).
  const inside = levelsRead()
  inside.clusters.clusters[0] = cluster({ tags: ['CALL_WALL', 'PUT_WALL', 'PEAK_GAMMA'] })
  const banded = model.dealerOverlay(inside)
  assert.equal(banded.bands[1].label, 'DEALER CLUSTER  −γ 21% · call & put wall')
  assert.deepEqual(banded.lines, [{ price: 670.1, kind: 'flip', title: 'Zero G', lineVisible: true }])
  const shared = levelsRead()
  shared.levels = { ...shared.levels, flip_spot: null, call_wall: { ...shared.levels.put_wall } }
  assert.deepEqual(model.dealerOverlay(shared).lines, [{ price: 630, kind: 'wall', title: 'Call & put wall', lineVisible: false }])
  assert.deepEqual(model.dealerOverlay(levelsRead({ available: false, reason: 'NO_CHAIN_CAPTURE' })), { bands: [], lines: [] })
  assert.deepEqual(model.dealerOverlay(levelsRead({ clusters: { version: 'v', available: false, reason: 'X', clusters: [] } })).bands, [])
  assert.deepEqual(model.dealerOverlay(null), { bands: [], lines: [] })
})

test('legend: regime, net gamma, capture time in New York, and confidence notes', () => {
  const summary = model.dealerSummary(levelsRead(), 'all')
  assert.equal(summary.tone, 'ok')
  assert.equal(summary.headline, 'Negative gamma at spot · net −$786M per 1% · 2 clusters')
  assert.equal(summary.detail, 'chain captured 15:55 ET, Nov 25')
  assert.deepEqual(summary.notes, [])
  const shaky = model.dealerSummary(levelsRead({ quality_reasons: ['SPOT_QUOTE_GAP', 'INSUFFICIENT_CONTRACTS',
    'INSUFFICIENT_GAMMA_CONTRACTS', 'VOLUME_WEIGHT_ESTIMATE', 'SOMETHING_NEW'] }), 'all')
  assert.equal(shaky.tone, 'caution')
  assert.deepEqual(shaky.notes, ['Spot and the option quotes disagree: the shortest expiries are less reliable.',
    'Few contracts in this range: the levels are fragile.', 'SOMETHING_NEW'])
  const quiet = model.dealerSummary(levelsRead({ quality_reasons: ['MULTIPLE_FLIP_CANDIDATES'],
    clusters: { version: 'v', available: true, reason: 'NO_CONCENTRATION', clusters: [] } }), 'all')
  assert.equal(quiet.tone, 'ok')
  assert.match(quiet.headline, /0 clusters$/)
  assert.equal(quiet.notes.at(-1), 'No price zone holds a concentration of gamma: no cluster drawn.')
  const none = model.dealerSummary(levelsRead({ available: false, reason: 'NO_CONTRACTS_IN_SCOPE' }), '0dte')
  assert.deepEqual(none, { tone: 'unavailable', headline: 'No contracts expire in this range.', detail: null,
    notes: ['Try All expiries.'] })
  assert.equal(model.dealerSummary(undefined, 'all').headline, 'Loading dealer gamma…')
})

test('dollars and scopes', () => {
  assert.equal(model.formatDollars(-785_700_000), '−$786M')
  assert.equal(model.formatDollars(1_240_000_000), '+$1.24B')
  assert.equal(model.formatDollars(12_500), '+$12.5K')
  assert.equal(model.formatDollars(0), '$0')
  assert.equal(model.formatDollars(null), '—')
  assert.equal(model.parseDealerScope('7d'), '7d')
  assert.equal(model.parseDealerScope('0dte'), '0dte')
  assert.equal(model.parseDealerScope('month'), 'all')
  assert.equal(model.parseDealerScope(null), 'all')
})

test('Nov 26 (user): hidden for every ticker until longer expiries are captured - no button, no reads, links ignored', () => {
  assert.equal(model.DEALER_LEVELS_ON_CHART, false)
  assert.match(chart, /\{DEALER_LEVELS_ON_CHART && <button/)
  assert.match(chart, /enabled: DEALER_LEVELS_ON_CHART && readsEnabled/)
  assert.match(chart, /const dealerActive = DEALER_LEVELS_ON_CHART && showDealerLevels && dealerTool\.enabled/)
})

test('wiring: gated button, levels read only while on, bands under candles, URL state only when set', () => {
  assert.match(chart, /disabled=\{!dealerTool\.enabled\}/)
  assert.match(chart, /title=\{dealerTool\.title\}/)
  assert.match(chart, /enabled: !!symbol && dealerActive/)
  assert.match(chart, /series\.attachPrimitive\(primitive\)/)
  assert.match(chart, /series\.detachPrimitive\(primitive\)/)
  assert.match(primitive, /zOrder: \(\) => 'bottom'/)
  assert.match(api, /'\/options\/exposure\/levels', \{ params: optionParams\(\{ underlyer, scope, clusters: true \}\) \}/)
  assert.match(api, /'\/options\/exposure\/names', \{ params: optionParams\(\) \}/)
  // The Dashboard's levels read is unchanged (no clusters, default scope).
  assert.match(api, /'\/options\/exposure\/levels', \{ params: optionParams\(\{ underlyer \}\) \}/)
  assert.match(preferences, /if \(state\.showDealerLevels\) next\.set\('gex', 'on'\)\n  else next\.delete\('gex'\)/)
  assert.match(preferences, /if \(state\.dealerScope !== 'all'\) next\.set\('gex_scope', state\.dealerScope\)/)
})
