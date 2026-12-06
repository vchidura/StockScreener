import assert from 'node:assert/strict'
import test from 'node:test'
import { build } from 'esbuild'
import { fileURLToPath } from 'node:url'
import { readFileSync } from 'node:fs'

const compiled = await build({ entryPoints: [fileURLToPath(new URL('../src/pages/ticker/tickerPlan.ts', import.meta.url))],
  bundle: true, write: false, platform: 'node', format: 'esm', logLevel: 'silent' })
const { buildTradePlan, evaluatePlan, liveIsNewer, MAX_STOP_ATR, MAX_TARGET_R, MAX_STOP_PCT } = await import(`data:text/javascript;base64,${Buffer.from(compiled.outputFiles[0].text).toString('base64')}`)
const setup = {
  direction: { bias: 'Bullish' }, last_close: 100, technicals: { atr: 2 },
  stops: [{ price: 96, level: 'Support', source: 'Structure' }],
  targets: [{ price: 112, level: 'Resistance', source: 'Structure' }],
  ema_alignment: { confirm_interval: '1wk', multi_tf_agree: true, confirm: 'Bullish' },
  confluence: { grade: 'A', count: 3 },
}
const context = { daily: { percentile: .99 }, frames: { '1d': { status: 'READY', trend: 'Bullish Stack' } } }

test('long plan geometry depends only on the original technical setup', () => {
  const plan = buildTradePlan(setup)
  assert.ok(plan)
  assert.deepEqual([plan.entry, plan.stop, plan.target, plan.risk, plan.reward, plan.rr], [100, 96, 112, 4, 12, 3])
  assert.equal(evaluatePlan(plan, setup, 100, context).label, 'Clear')
  assert.equal(evaluatePlan(plan, setup, 100, { ...context, daily: { percentile: 0 } }).label, 'Clear')
})

test('short plan geometry retains the original ATR fallback', () => {
  const short = { ...setup, direction: { bias: 'Bearish' } }
  const plan = buildTradePlan(short)
  assert.equal(plan.side, 'SHORT')
  assert.deepEqual([plan.entry, plan.stop, plan.target, plan.rr], [100, 102, 96, 2])
})

test('short plan reads the directional brackets realtime setups publish (TP2, Nov 12)', () => {
  // Bearish setups carry stops above the close and targets below; before TP2 every short fell back to ATR only.
  const short = {
    ...setup, direction: { bias: 'Bearish' },
    stops: [
      { price: 102, level: 'ATR Stop (1R)', source: 'ATR' },
      { price: 101.5, level: 'Swing High', source: 'Price Action' },
      { price: 108, level: 'Prior 252-Bar High', source: 'Price Action' },
    ],
    targets: [
      { price: 97, level: 'Swing Low (3b ago)', source: 'Price Action' },
      { price: 96, level: 'ATR Target (2R)', source: 'ATR' },
      { price: 93, level: '38.2%', source: 'Fibonacci' },
    ],
  }
  const plan = buildTradePlan(short)
  assert.equal(plan.side, 'SHORT')
  // Dec 5: the swing high (0.75 ATR) sits inside normal noise and the prior high (4 ATR) beyond MAX_STOP_ATR, so the
  // stop is one ATR; the first target at least one risk away is the swing low.
  assert.deepEqual([plan.stop, plan.target, plan.risk, plan.reward, plan.rr], [102, 97, 2, 3, 1.5])
  assert.equal(plan.stopLabel, 'ATR stop (1 ATR) (ATR)')
  assert.equal(plan.targetLabel, 'Swing Low (3b ago) (Price Action)')
})

test('short plan keeps the ATR fallback when no structure brackets the entry', () => {
  const short = {
    ...setup, direction: { bias: 'Bearish' },
    stops: [{ price: 102, level: 'ATR Stop (1R)', source: 'ATR' }],
    targets: [{ price: 96, level: 'ATR Target (2R)', source: 'ATR' }],
  }
  const plan = buildTradePlan(short)
  assert.deepEqual([plan.stop, plan.target, plan.rr], [102, 96, 2])
  assert.match(plan.stopLabel, /ATR/)
})

test('missing and stale context cannot improve a plan verdict', () => {
  const plan = buildTradePlan(setup)
  for (const value of [null, { frames: { '1d': { status: 'STALE', trend: 'Bullish Stack' } } }]) {
    assert.equal(evaluatePlan(plan, setup, 100, value).label, 'Unconfirmed')
    assert.equal(plan.target, 112)
  }
})

test('opposing published trend is a caution, not changed plan geometry', () => {
  const plan = buildTradePlan(setup)
  const verdict = evaluatePlan(plan, setup, 100, { frames: { '1d': { status: 'READY', trend: 'Bearish Stack' } } })
  assert.equal(verdict.label, 'Caution')
  assert.match(verdict.cautions[0].detail, /countertrend/)
  assert.equal(plan.stop, 96)
})

test('invalid or neutral setups still cannot create a plan', () => {
  assert.equal(buildTradePlan({ ...setup, direction: { bias: 'Neutral' } }), null)
  assert.equal(buildTradePlan({ ...setup, last_close: 0 }), null)
})

test('current stock pages no longer request legacy discovery or cross-sectional ranks', () => {
  for (const name of ['DashboardNext.tsx', 'SectorIntelligence.tsx', 'TickerDetail.tsx']) {
    const source = readFileSync(new URL(`../src/pages/${name}`, import.meta.url), 'utf8')
    assert.doesNotMatch(source, /getDiscoveryStates|getTickerDiscoveryState|getCrossSectionalSignals|getTickerCrossSectionalSignal|xsmom-1\.0|actionable LONG|actionable SHORT/)
  }
  const dashboard = readFileSync(new URL('../src/pages/DashboardNext.tsx', import.meta.url), 'utf8')
  assert.doesNotMatch(dashboard, /Market Discovery|Validated Signal/)
})

test('the confluence check names the direction and, under grade rule V2, the points for and against', () => {
  const plan = buildTradePlan(setup)
  const line = (confluence, source = setup) => evaluatePlan(buildTradePlan(source), { ...source, confluence }, 100, context).tooltip.split(String.fromCharCode(10)).find(item => item.includes('Signal confluence'))
  assert.equal(line({ grade: 'A', count: 3 }), '✓ Signal confluence — Grade A long · 3 signals')
  assert.equal(line({ grade: 'C', count: 9, rule: 'V2', supporting: 5, opposing: 4, net: 1 }), '✗ Signal confluence — Grade C long · 5 for, 4 against')
  const short = { ...setup, direction: { bias: 'Bearish' } }
  assert.equal(line({ grade: 'A+', count: 8, rule: 'V2', supporting: 9, opposing: 0, net: 9 }, short), '✓ Signal confluence — Grade A+ short · 9 for, 0 against')
  assert.ok(plan)
})

test('the setup-quality line names the direction the grade applies to', () => {
  const shared = readFileSync(new URL('../src/pages/ticker/tickerShared.tsx', import.meta.url), 'utf8')
  const page = readFileSync(new URL('../src/pages/TickerDetail.tsx', import.meta.url), 'utf8')
  assert.match(page, /sub=\{gradeDetail\(tradeSetup\.confluence, tradeSetup\.direction\.bias\)\}/)
  assert.match(shared, /value === 'bullish' \? 'Long' : value === 'bearish' \? 'Short' : ''/)
  assert.match(shared, /reason === 'CONFLICTED' \? `Inputs conflict: \$\{points\}` : `\$\{lead\}\$\{points\}`/)
})

// ------------------------------------------------------------------------------------------------ Dec 5: live plan
const liveSetup = {
  ...setup, date: '2026-12-03', last_close: 100, technicals: { atr: 2 },
  stops: [{ price: 99.5, level: '8 EMA', source: 'EMA' }, { price: 97, level: 'Swing Low', source: 'Price Action' }, { price: 90, level: '200 SMA', source: 'SMA' }],
  targets: [{ price: 101, level: 'Gap', source: 'Gap' }, { price: 106, level: 'Prior High', source: 'Price Action' }],
}
const liveInputs = price => ({ livePrice: price, liveAsOf: '2026-12-04T15:35:00Z', setupMarketTime: '2026-12-03T21:00:00Z' })

test('Dec 5: the stop is the nearest level beyond 1 ATR (and within 3); without zones the target is the first level in the way', () => {
  const plan = buildTradePlan(liveSetup)
  assert.equal(plan.anchor, 'CLOSE')
  assert.equal(plan.published, null)
  // 8 EMA (0.25 ATR) is noise; the swing low at 1.5 ATR is the stop. The gap at 101 is the first level in the way, so it
  // is the target (user, Dec 5: a move stops at the first barrier), and the plan's reward is a third of its risk.
  assert.deepEqual([plan.entry, plan.stop, plan.target], [100, 97, 101])
  assert.ok(Math.abs(plan.rr - 1 / 3) < 1e-12)
  assert.ok(plan.stopAtr >= 1 && plan.stopAtr <= MAX_STOP_ATR)
})

test('Dec 5: a live price newer than the analysis re-anchors the plan, which always brackets that price', () => {
  for (const price of [93, 96, 100, 103, 108, 115]) {
    const plan = buildTradePlan(liveSetup, liveInputs(price))
    assert.equal(plan.anchor, 'LIVE')
    assert.equal(plan.entry, price)
    assert.ok(plan.stop < price && price < plan.target, `bracket at ${price}`)
    assert.ok(plan.stopAtr >= 1 && plan.stopAtr <= MAX_STOP_ATR)
    assert.ok(plan.rr <= MAX_TARGET_R)
  }
  // The published plan (stop 97, target 101 from the close 100), read against the live price.
  assert.equal(buildTradePlan(liveSetup, liveInputs(100.5)).published.status, 'INSIDE')
  assert.equal(buildTradePlan(liveSetup, liveInputs(96)).published.status, 'STOP_CROSSED')
  assert.equal(buildTradePlan(liveSetup, liveInputs(107)).published.status, 'TARGET_REACHED')
  assert.deepEqual(buildTradePlan(liveSetup, liveInputs(96)).published, { entry: 100, stop: 97, target: 101, status: 'STOP_CROSSED' })
})

test('Dec 5: the live anchor applies only when the quote is newer than the analysis', () => {
  assert.equal(liveIsNewer(liveSetup, liveInputs(101)), true)
  assert.equal(liveIsNewer(liveSetup, { ...liveInputs(101), liveAsOf: '2026-12-03T21:00:00Z' }), false, 'the close the analysis was made at')
  assert.equal(liveIsNewer(liveSetup, { livePrice: 101, liveTradeDate: '2026-12-04' }), true, 'no market time: a later trading date')
  assert.equal(liveIsNewer(liveSetup, { livePrice: 101, liveTradeDate: '2026-12-03' }), false)
  assert.equal(liveIsNewer(liveSetup, { ...liveInputs(null) }), false)
  assert.equal(buildTradePlan(liveSetup, { ...liveInputs(101), liveAsOf: '2026-12-03T20:00:00Z' }).anchor, 'CLOSE')
})

test('Dec 5: a crossed published stop blocks the plan; a reached published target fails a check without blocking', () => {
  const crossed = buildTradePlan(liveSetup, liveInputs(96))
  const blocked = evaluatePlan(crossed, liveSetup, 96, context)
  assert.equal(blocked.label, 'Mixed')
  assert.match(blocked.summary, /crossed the published stop \$97\.00 since the analysis close/)
  const reached = evaluatePlan(buildTradePlan(liveSetup, liveInputs(107)), liveSetup, 107, context)
  assert.doesNotMatch(reached.summary, /crossed the published stop/)
  assert.match(reached.tooltip, /✗ Published plan intact — Price reached the published target \$101\.00/)
  assert.match(evaluatePlan(buildTradePlan(liveSetup, liveInputs(100.5)), liveSetup, 100.5, context).tooltip, /✓ Published plan intact/)
})

test('Dec 5: confluence zones add levels - a long stops under support and targets the bottom of resistance', () => {
  const zones = [
    { low: 96, high: 96.5, midpoint: 96.25, distance_pct: -4, role: 'SUPPORT', strength: 'STRONG_CONFLUENCE', intervals: ['1d', '1wk'], families: [], references: [], confirmations: [] },
    { low: 104.5, high: 105, midpoint: 104.75, distance_pct: 4.5, role: 'RESISTANCE', strength: 'CONFLUENCE', intervals: ['1h'], families: [], references: [], confirmations: [] },
  ]
  const bare = { ...liveSetup, stops: [], targets: [] }
  const long = buildTradePlan(bare, { ...liveInputs(100), zones })
  assert.deepEqual([long.stop, long.target, long.rr], [96, 104.5, 1.125])
  assert.match(long.stopLabel, /^Support zone \$96\.00–\$96\.50 \(strong\) \(Confluence 1d\+1wk\)$/)
  assert.match(long.targetLabel, /^Resistance zone \$104\.50–\$105\.00 \(Confluence 1h\)$/)
  const short = buildTradePlan({ ...bare, direction: { bias: 'Bearish' } }, { ...liveInputs(100), zones })
  // Short: above resistance's top; the target is the top of the strong support, though it is under one risk away.
  assert.deepEqual([short.stop, short.target], [105, 96.5])
  // A zone holding the price is neither stop nor target.
  const inside = buildTradePlan(bare, { ...liveInputs(104.75), zones })
  assert.ok(inside.target !== 104.5 && inside.stop !== 104.5)
})

test('Dec 5: the plan card names its anchor and what happened to the published plan', () => {
  const page = readFileSync(new URL('../src/pages/TickerDetail.tsx', import.meta.url), 'utf8')
  assert.match(page, /buildTradePlan\(tradeSetup, \{\s*livePrice: latestQuote\?\.price \?\? null, liveAsOf: latestQuote\?\.as_of \?\? null, liveTradeDate: latestQuote\?\.trade_date \?\? null,\s*setupMarketTime: setupReadMetrics\?\.market_time \?\? null, zones: multiSetup\?\.confluence_zones \?\? null,/)
  assert.match(page, /plan\.anchor === 'LIVE' \? 'Entry · live price' : 'Entry · last close'/)
  assert.match(page, /Published at the \{INTERVAL_NOUN\[setupInterval\] \?\? setupInterval\} close/)
})

const zone = (low, high, strength, intervals = ['1d']) => ({ low, high, midpoint: (low + high) / 2, distance_pct: 0, role: 'SUPPORT', strength, intervals, families: [], references: [], confirmations: [] })

test('Dec 5 (NVDA weekly): a short aims at the first strong support, not a distant prior low', () => {
  // NVDA 1wk as served on Dec 4: close 138.81, ATR 22, prior 252-week low $10.81, strong support at 124.50-125.38.
  const nvda = { ...setup, direction: { bias: 'Bearish' }, last_close: 138.81, technicals: { atr: 22 },
    stops: [{ price: 152.55, level: '23.6%', source: 'Fibonacci' }, { price: 169.91, level: '38.2%', source: 'Fibonacci' }],
    targets: [{ price: 125.38, level: '200 SMA', source: 'SMA' }, { price: 10.81, level: 'Prior 252-Week Low', source: 'Price Action' }] }
  const zones = [zone(158.13, 161.55, 'STRONG_CONFLUENCE', ['1h', '1d', '1wk']), zone(124.5, 125.38, 'STRONG_CONFLUENCE', ['1h', '1d', '1wk']),
    zone(124.5, 135.21, 'SINGLE_REFERENCE'), zone(10.81, 10.81, 'SINGLE_REFERENCE', ['1wk'])]
  const plan = buildTradePlan(nvda, { zones })
  assert.deepEqual([plan.stop, plan.target], [161.55, 125.38])
  assert.match(plan.targetLabel, /^Support zone \$124\.50–\$125\.38 \(strong\)/)
  assert.ok(plan.rr < 1, 'the support is closer than the stop')
  assert.equal(evaluatePlan(plan, nvda, null, context).label, 'Mixed')
  assert.match(evaluatePlan(plan, nvda, null, context).summary, /^Reward is only 0\.\d+R/)
})

test('Dec 5: single-reference zones are not barriers; with no barrier within 3R the path is open and the target is 2R', () => {
  const open = { ...liveSetup, stops: [], targets: [] }
  // Only a single-reference zone in the way: the path is open, 2R from 100 with a 1 ATR (2) stop is 104.
  assert.equal(buildTradePlan(open, { zones: [{ ...zone(102, 102.5, 'SINGLE_REFERENCE'), role: 'RESISTANCE' }] }).target, 104)
  // A confluence zone at 103 is the barrier.
  assert.equal(buildTradePlan(open, { zones: [{ ...zone(103, 103.5, 'CONFLUENCE'), role: 'RESISTANCE' }] }).target, 103)
  // Short, 1 ATR = 3: a strong support topping at 89 is 11 away, beyond 3R (9), so the first target is 2R (94).
  const short = { ...open, direction: { bias: 'Bearish' }, technicals: { atr: 3 } }
  assert.deepEqual([buildTradePlan(short, { zones: [zone(85, 89, 'STRONG_CONFLUENCE', ['1d', '1wk'])] }).stop, buildTradePlan(short, { zones: [zone(85, 89, 'STRONG_CONFLUENCE', ['1d', '1wk'])] }).target], [103, 94])
  // Within 3R (at 92, 8 away) it is the target.
  assert.equal(buildTradePlan(short, { zones: [zone(90, 92, 'STRONG_CONFLUENCE', ['1d', '1wk'])] }).target, 92)
})

test('Dec 5: a plan whose stop is over MAX_STOP_PCT from entry is blocked and not drawn', () => {
  const wide = { ...liveSetup, last_close: 40, technicals: { atr: 18 }, stops: [], targets: [] }
  const plan = buildTradePlan(wide)
  assert.ok(plan.riskPct > MAX_STOP_PCT)
  const verdict = evaluatePlan(plan, wide, null, context)
  assert.equal(verdict.label, 'Mixed')
  assert.match(verdict.summary, /too wide to act on/)
  const page = readFileSync(new URL('../src/pages/TickerDetail.tsx', import.meta.url), 'utf8')
  assert.match(page, /\{plan\.riskPct > MAX_STOP_PCT \? \(/)
  assert.match(page, /No usable \{INTERVAL_NOUN\[setupInterval\] \?\? setupInterval\} plan: one ATR on these bars is/)
})

test('Dec 5 (user): the verdict pill describes the checks; it never tells the reader to take, wait or trade', () => {
  const source = readFileSync(new URL('../src/pages/ticker/tickerPlan.ts', import.meta.url), 'utf8')
  const labels = source.slice(source.indexOf('const label = blocked'), source.indexOf('const tone = blocked'))
  assert.deepEqual([...labels.matchAll(/'([^']+)'/g)].map(match => match[1]),
    ['Mixed', 'Unconfirmed', 'Clear', 'Caution', 'Mixed'])
  assert.doesNotMatch(labels, /'(Take|Take with care|Wait|Not tradeable|Signaled|Blocked)'/)
  // A failed key check keeps the red tone, so it still reads apart from an ordinary mix.
  assert.match(source, /const tone = blocked \? NEG/)
})
