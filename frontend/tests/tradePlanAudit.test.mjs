import assert from 'node:assert/strict'
import test from 'node:test'
import { build } from 'esbuild'
import { fileURLToPath } from 'node:url'
import { readFileSync } from 'node:fs'

// Dec 5 2026 (user): the trade plan audited on stored setups instead of by hand. The page's own plan code
// (pages/ticker/tickerPlan.ts) runs on every setup of 48 tickers x 5 intervals from the Dec 4 board
// (tests/fixtures/tradePlanAudit.json, captured by tests/fixtures/captureTradePlanAudit.mjs), once as served and again
// with the live price moved by -2..+2 ATR, and every plan must hold the rules below.
const compiled = await build({ entryPoints: [fileURLToPath(new URL('../src/pages/ticker/tickerPlan.ts', import.meta.url))],
  bundle: true, write: false, platform: 'node', format: 'esm', logLevel: 'silent' })
const { buildTradePlan, evaluatePlan, MIN_STOP_ATR, MAX_STOP_ATR, MAX_TARGET_R, MIN_TARGET_ATR, MAX_STOP_PCT } =
  await import(`data:text/javascript;base64,${Buffer.from(compiled.outputFiles[0].text).toString('base64')}`)
const fixture = JSON.parse(readFileSync(new URL('./fixtures/tradePlanAudit.json', import.meta.url), 'utf8'))

const STRENGTH = { S: 'STRONG_CONFLUENCE', C: 'CONFLUENCE', 1: 'SINGLE_REFERENCE' }
const level = ([price, name, source]) => ({ price, level: name, source })
const SHIFTS = [-2, -1, -0.5, 0.5, 1, 2]

/** Every (ticker, interval, case) with its plan, expanded from the compact fixture. */
function auditCases() {
  const cases = []
  for (const [ticker, item] of Object.entries(fixture.tickers)) {
    const zones = item.zones.map(([low, high, strength, intervals]) => ({ low, high, midpoint: (low + high) / 2, distance_pct: 0,
      role: 'SUPPORT', strength: STRENGTH[strength], intervals: intervals.split('+'), families: [], references: [], confirmations: [] }))
    const [price, asOf, tradeDate] = item.quote
    for (const [interval, compact] of Object.entries(item.setups)) {
      const setup = { date: compact.date, last_close: compact.close, direction: { bias: compact.bias }, technicals: { atr: compact.atr },
        stops: compact.stops.map(level), targets: compact.targets.map(level),
        ema_alignment: { confirm_interval: '1wk', multi_tf_agree: true, confirm: 'Bullish' }, confluence: { grade: 'A', count: 3 } }
      const inputs = [{ name: 'as served', livePrice: price, liveAsOf: asOf, liveTradeDate: tradeDate, setupMarketTime: compact.market_time, zones }]
      if (compact.atr > 0) for (const shift of SHIFTS) {
        const moved = compact.close + shift * compact.atr
        if (moved > 0) inputs.push({ name: `live ${shift} ATR`, livePrice: moved, liveAsOf: '2099-01-01T00:00:00Z', setupMarketTime: compact.market_time ?? '2026-12-04T21:00:00Z', zones })
      }
      for (const input of inputs) cases.push({ id: `${ticker} ${interval} ${input.name}`, setup, input, zones, plan: buildTradePlan(setup, input) })
    }
  }
  return cases
}
const cases = auditCases()
const planned = cases.filter(item => item.plan)
const failures = (predicate, describe) => planned.filter(predicate).slice(0, 5).map(describe ?? (item => `${item.id}: entry ${item.plan.entry} stop ${item.plan.stop} target ${item.plan.target}`))

test('the audit covers the stored board: 48 tickers, every interval, served and moved live prices', () => {
  assert.equal(Object.keys(fixture.tickers).length, 48)
  for (const ticker of ['NVDA', 'HL', 'CRDO', 'TMO', 'ACN']) assert.ok(fixture.tickers[ticker], ticker)
  assert.deepEqual([...new Set(cases.map(item => item.id.split(' ')[1]))].sort(), ['1d', '1h', '1mo', '1wk', '30m'])
  assert.ok(planned.length > 1200, `${planned.length} plans`)
  // A long setup with an ATR always gets a plan unless one ATR below the price is below zero (a short: its 2R target).
  assert.deepEqual(cases.filter(item => !item.plan && item.setup.direction.bias === 'Bullish' && item.setup.technicals.atr > 0
    && (item.input.liveAsOf.startsWith('2099') ? item.input.livePrice : item.setup.last_close) - item.setup.technicals.atr > 0)
    .slice(0, 5).map(item => item.id), [])
})

test('every plan brackets its entry: stop on the adverse side, target on the favourable side, both above zero', () => {
  assert.deepEqual(failures(({ plan }) => plan.side === 'LONG'
    ? !(plan.stop < plan.entry && plan.entry < plan.target) : !(plan.target < plan.entry && plan.entry < plan.stop)), [])
  assert.deepEqual(failures(({ plan }) => !(plan.stop > 0 && plan.target > 0)), [])
})

test('a live price newer than the analysis is the entry; the published plan is reported against it', () => {
  assert.deepEqual(failures(({ input, plan }) => input.liveAsOf.startsWith('2099') && (plan.anchor !== 'LIVE' || plan.entry !== input.livePrice)), [])
  // The published plan is reported whenever one could be built at the close.
  assert.deepEqual(failures(({ input, setup, plan }) => input.liveAsOf.startsWith('2099') && buildTradePlan(setup) !== null
    && (!plan.published || plan.published.entry !== setup.last_close)), [])
})

test('every stop is beyond normal noise and within MAX_STOP_ATR (1 to 3 ATR)', () => {
  assert.deepEqual(failures(({ plan }) => plan.stopAtr !== null && (plan.stopAtr < MIN_STOP_ATR - 1e-9 || plan.stopAtr > MAX_STOP_ATR + 1e-9),
    item => `${item.id}: stop ${item.plan.stopAtr.toFixed(2)} ATR`), [])
})

test('no target is more than MAX_TARGET_R risks away', () => {
  assert.deepEqual(failures(({ plan }) => plan.rr > MAX_TARGET_R + 1e-9, item => `${item.id}: ${item.plan.rr.toFixed(2)}R`), [])
})

test('the target never lies beyond a strong support or resistance (user, Dec 5: NVDA weekly aimed at $10.81)', () => {
  const skipped = ({ plan, zones, setup }) => zones
    .filter(zone => (zone.strength === 'STRONG_CONFLUENCE' || zone.strength === 'CONFLUENCE') && !(zone.low <= plan.entry && plan.entry <= zone.high))
    .map(zone => (plan.side === 'LONG' ? zone.low : zone.high))
    .some(price => plan.side === 'LONG'
      ? price > plan.entry + MIN_TARGET_ATR * setup.technicals.atr + 1e-9 && price < plan.target - 1e-9
      : price < plan.entry - MIN_TARGET_ATR * setup.technicals.atr - 1e-9 && price > plan.target + 1e-9)
  assert.deepEqual(failures(skipped, item => `${item.id}: target ${item.plan.target} (${item.plan.targetLabel})`), [])
  // XLK weekly short an ATR above its close: the strong support 2% below is the target, not one beyond it.
  assert.equal(cases.find(item => item.id === 'XLK 1wk live 1 ATR').plan.target, 169.54)
  const nvda = cases.find(item => item.id === 'NVDA 1wk as served').plan
  assert.equal(nvda.target, 125.38)
  assert.match(nvda.targetLabel, /^Support zone \$124\.50–\$125\.38 \(strong\)/)
})

test('a plan too wide to act on (stop over MAX_STOP_PCT) fails a key check (red Mixed); every other plan is checked by the usual verdict', () => {
  const context = { frames: { '1d': { status: 'READY', trend: 'Bullish Stack' } } }
  const wide = planned.filter(({ plan }) => plan.riskPct > MAX_STOP_PCT)
  assert.ok(wide.length > 0, 'the board has weekly and monthly plans this wide (HL, CRDO monthly)')
  assert.deepEqual(wide.filter(({ plan, setup, input }) => !evaluatePlan(plan, setup, input.livePrice, context).summary.includes('too wide to act on')).slice(0, 5).map(item => item.id), [])
  assert.ok(wide.filter(item => item.id.endsWith('as served')).every(item => ['1wk', '1mo'].includes(item.id.split(' ')[1])),
    'as served, only weekly and monthly bars are this wide')
  const hl = cases.find(item => item.id === 'HL 1mo as served').plan
  assert.ok(hl.riskPct > MAX_STOP_PCT)
})
