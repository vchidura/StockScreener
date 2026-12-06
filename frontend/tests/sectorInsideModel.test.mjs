import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import Module from 'node:module'
import { fileURLToPath } from 'node:url'
import path from 'node:path'
import test from 'node:test'
import ts from 'typescript'

// Dec 5 2026 (user, Sector Intelligence): the pure reads of one sector's inside. Parity with the backend's own rules is
// checked against the board the backend built (tests/fixtures/marketBoard.json).
const root = fileURLToPath(new URL('../src/', import.meta.url))
const cache = {}
function compile(file) {
  if (cache[file]) return cache[file]
  const filename = path.join(root, file)
  const module = new Module(filename)
  module.filename = filename
  module.paths = Module._nodeModulePaths(path.dirname(filename))
  module.require = specifier => specifier === './marketBoardModel' ? compile('pages/marketBoardModel.ts') : Module.prototype.require.call(module, specifier)
  module._compile(ts.transpileModule(readFileSync(filename, 'utf8'), {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 },
  }).outputText, filename)
  cache[file] = module.exports
  return module.exports
}

const model = compile('pages/sectorInsideModel.ts')
const board = JSON.parse(readFileSync(new URL('./fixtures/marketBoard.json', import.meta.url), 'utf8'))
const close = (key, digits = 3) => Number(key.toFixed(digits))

const stock = (key, sectorKey, proxy, extra = {}) => ({ key, ticker: key, label: key, kind: 'STOCK', sector: sectorKey.slice(7), sector_key: sectorKey, proxy, return1: 0, ...extra })
const group = (label, proxy, members) => ({ key: `SECTOR:${label}`, ticker: null, label, kind: 'SECTOR', sector: label, sector_key: `SECTOR:${label}`, proxy, members, return1: 0 })
const etf = (key, label, relative20, kind = 'SECTOR_ETF') => ({ key, ticker: key, label, kind, sector: null, sector_key: null, proxy: null, return1: 0, relative: { SPY: { 20: relative20 } } })
const universe = {
  instruments: [
    etf('SPY', 'S&P 500', null, 'BENCHMARK'), etf('XLK', 'Technology', 0.03), etf('XLF', 'Financials', -0.01), etf('SMH', 'Semiconductors', 0.05, 'ETF'),
    stock('NVDA', 'SECTOR:IT - Semiconductors & Hardware', 'XLK'), stock('AMD', 'SECTOR:IT - Semiconductors & Hardware', 'XLK'),
    stock('MSFT', 'SECTOR:IT - Software & Services', 'XLK'), stock('JPM', 'SECTOR:Financials', 'XLF'), stock('XOM', 'SECTOR:Energy', null),
    group('IT - Semiconductors & Hardware', 'XLK', ['AMD', 'NVDA']), group('IT - Software & Services', 'XLK', ['MSFT']),
    group('Financials', 'XLF', ['JPM']), group('Energy', null, ['XOM']),
  ],
}

test('sector choices: each tracked sector ETF with its stock groups, then stock sectors without a tracked ETF', () => {
  const choices = model.sectorChoices(universe)
  assert.deepEqual(choices.map(choice => choice.key), ['XLK', 'XLF', 'SECTOR:Energy'])
  const xlk = choices[0]
  assert.deepEqual(xlk.groups.map(item => item.label), ['IT - Semiconductors & Hardware', 'IT - Software & Services'])
  assert.deepEqual(xlk.members.map(item => item.key), ['AMD', 'MSFT', 'NVDA'])
  assert.deepEqual(xlk.related.map(item => item.key), ['SMH'], 'an industry ETF sits beside its sector ETF')
  assert.equal(choices[2].etf, null)
  assert.equal(choices[2].name, 'Energy')
  assert.deepEqual(model.sectorChoices(undefined), [])
})

test('the page opens on the requested sector, else the strongest against the yardstick', () => {
  const choices = model.sectorChoices(universe)
  assert.equal(model.pickSector(choices, 'xlf', 'SPY').key, 'XLF')
  assert.equal(model.pickSector(choices, 'SECTOR:Energy', 'SPY').key, 'SECTOR:Energy')
  assert.equal(model.pickSector(choices, 'NOPE', 'SPY').key, 'XLK')
  assert.equal(model.pickSector(choices, null, 'SPY').key, 'XLK')
  assert.equal(model.pickSector([], null, 'SPY'), undefined)
})

test('a Sector Performance row opens Sector Intelligence on its sector; a broad ETF has none', () => {
  const rows = universe.instruments
  const find = key => rows.find(item => item.key === key)
  assert.equal(model.sectorAddressOf(find('XLK'), rows), 'XLK')
  assert.equal(model.sectorAddressOf(find('SECTOR:IT - Software & Services'), rows), 'XLK')
  assert.equal(model.sectorAddressOf(find('NVDA'), rows), 'XLK')
  assert.equal(model.sectorAddressOf(find('XOM'), rows), 'SECTOR:Energy')
  assert.equal(model.sectorAddressOf(find('SECTOR:Energy'), rows), 'SECTOR:Energy')
  assert.equal(model.sectorAddressOf(find('SMH'), rows), 'XLK')
  assert.equal(model.sectorAddressOf(find('SPY'), rows), null)
})

test('range returns: today from the row, otherwise from its closes', () => {
  const item = { return1: 0.012, series: [100, 101, null, 104, 105, 110] }
  assert.equal(model.rangeReturn(item, '1d'), 0.012)
  assert.ok(Math.abs(model.rangeReturn(item, '1w') - 0.1) < 1e-12)
  assert.ok(Math.abs(model.changeOver(item.series, 2) - (110 / 104 - 1)) < 1e-12)
  assert.equal(model.changeOver(item.series, 3), null, 'a gap at the start of the window')
  assert.equal(model.rangeReturn(item, '21'), null, 'not enough closes')
  assert.equal(model.rangeReturn(undefined, '21'), null)
})

test('beta, correlation and rotation follow the backend: same values as the board for the same closes', () => {
  const spy = board.instruments.find(item => item.key === 'SPY')
  let compared = 0, rotations = 0
  for (const item of board.instruments.filter(row => row.kind === 'STOCK' || row.kind === 'SECTOR_ETF')) {
    const mine = model.statisticsAgainst(item.series, spy.series)
    const theirs = item.statistics?.SPY
    if (theirs?.beta != null) compared += 1
    if (theirs?.beta != null) assert.ok(Math.abs(mine.beta - theirs.beta) < 0.02, `${item.key} beta ${mine.beta} vs ${theirs.beta}`)
    if (theirs?.correlation != null) assert.ok(Math.abs(mine.correlation - theirs.correlation) < 0.02, `${item.key} correlation`)
    const rotation = model.rotationAgainst(item.series, spy.series, board.calendar)
    const expected = item.rotation?.SPY
    assert.equal(rotation?.state ?? null, expected?.state ?? null, `${item.key} rotation state`)
    if (expected) {
      rotations += 1
      assert.deepEqual(rotation.trail.map(step => step.session), expected.trail.map(step => step.session))
      rotation.trail.forEach((step, index) => assert.ok(Math.abs(step.strength - expected.trail[index].strength) < 0.002, `${item.key} strength`))
    }
  }
  assert.ok(compared >= 5 && rotations >= 5, `compared ${compared} statistics and ${rotations} rotations`)
})

test('the equal-weight average chains the members’ mean daily return', () => {
  const average = model.equalWeight([[100, 110, 121], [50, 50, 45], undefined])
  assert.equal(average[0], 1)
  assert.ok(Math.abs(average[1] - 1.05) < 1e-12)
  assert.ok(Math.abs(average[2] - 1.05 * (1 + (0.1 - 0.1) / 2)) < 1e-12)
  assert.deepEqual(model.equalWeight([[null, null]]), [null, null])
})

test('breadth history counts a stock once it has the average’s length of closes', () => {
  const rising = Array.from({ length: 30 }, (_, index) => 100 + index)
  const falling = Array.from({ length: 30 }, (_, index) => 100 - index)
  const { share, counted } = model.aboveAverageHistory([rising, falling, rising.slice(0, 10)], 20)
  assert.equal(share[18], null)
  assert.equal(counted[19], 2)
  assert.equal(share[19], 0.5)
  assert.equal(share[29], 0.5)
})

test('move-together: the pairwise correlation identity matches a brute-force average, and needs five stocks', () => {
  let seed = 7
  const random = () => ((seed = (seed * 16807) % 2147483647) / 2147483647) - 0.5
  const market = Array.from({ length: 90 }, random)
  const members = Array.from({ length: 6 }, () => {
    let level = 100
    return [level, ...market.map(move => (level *= 1 + 0.01 * move + 0.01 * random()))]
  })
  const { correlation, spread, counted } = model.comovementHistory(members, 60, 20)
  const end = members[0].length - 1
  const returns = members.map(series => model.dailyReturns(series).slice(end - 59, end + 1))
  let total = 0, pairs = 0
  for (let a = 0; a < returns.length; a += 1) for (let b = a + 1; b < returns.length; b += 1) {
    total += model.statisticsAgainst([1, ...returns[a].reduce((levels, value) => [...levels, levels[levels.length - 1] * (1 + value)], [1]).slice(1)],
      [1, ...returns[b].reduce((levels, value) => [...levels, levels[levels.length - 1] * (1 + value)], [1]).slice(1)], 60).correlation
    pairs += 1
  }
  assert.equal(counted[end], 6)
  assert.ok(Math.abs(correlation[end] - total / pairs) < 1e-9, `${correlation[end]} vs ${total / pairs}`)
  assert.ok(correlation[end] > 0.3, 'members sharing a market move are correlated')
  assert.ok(spread[end] > 0)
  assert.equal(correlation[59], null, 'no full window yet')
  assert.equal(model.comovementHistory(members.slice(0, 4)).correlation[end], null, 'four stocks are not enough')
  assert.ok(Math.abs(model.averageCorrelationNow(members, 60) - correlation[end]) < 1e-12, 'the latest point, computed alone')
  assert.equal(model.averageCorrelationNow(members.slice(0, 4), 60), null)
})

test('breadth now and contributions', () => {
  const rows = [
    { key: 'A', return1: 0.02, close: 99, range252: { low: 50, high: 100 }, above_sma: { 20: true, 50: true, 200: null } },
    { key: 'B', return1: -0.01, close: 51, range252: { low: 50, high: 100 }, above_sma: { 20: false, 50: true, 200: false } },
    { key: 'C', return1: null, close: 75, range252: { low: 50, high: 100 } },
  ]
  const now = model.breadthNow(rows)
  assert.deepEqual([now.advancing, now.declining, now.moved], [1, 1, 2])
  assert.deepEqual(now.sma50, { above: 2, evaluated: 2 })
  assert.deepEqual(now.sma200, { above: 0, evaluated: 1 })
  assert.deepEqual([now.nearHigh, now.nearLow], [['A'], ['B']])
  const parts = model.contributions({ A: 0.04, B: -0.01, C: null })
  assert.equal(parts.count, 2)
  assert.ok(Math.abs(parts.average - 0.015) < 1e-12)
  assert.ok(Math.abs(parts.byTicker.A + parts.byTicker.B - parts.average) < 1e-12, 'the parts add up to the average')
  assert.equal(parts.byTicker.C, undefined)
})

test('participation by sector: one row per sector with stocks, the stocks’ average against the ETF over the range', () => {
  const rising = Array.from({ length: 30 }, (_, index) => 100 * 1.01 ** index)
  const flat = Array.from({ length: 30 }, () => 100)
  const withSeries = {
    instruments: universe.instruments.map(item => item.key === 'XLK' ? { ...item, series: flat }
      : ['NVDA', 'AMD', 'MSFT'].includes(item.key) ? { ...item, series: rising, return1: 0.01, above_sma: { 50: true, 200: null } } : item),
  }
  const rows = model.sectorParticipation(model.sectorChoices(withSeries), '21')
  assert.deepEqual(rows.map(row => row.choice.key), ['XLK', 'XLF', 'SECTOR:Energy'])
  const xlk = rows[0]
  assert.equal(xlk.stocks, 3)
  assert.deepEqual([xlk.breadth.advancing, xlk.breadth.moved, xlk.breadth.sma50.above], [3, 3, 3])
  assert.ok(Math.abs(xlk.averageEdge - (1.01 ** 21 - 1)) < 1e-9, 'stocks up 1% a day against a flat ETF')
  assert.equal(xlk.cohesion, null, 'three stocks are not enough')
  assert.equal(rows[2].averageEdge, null, 'no tracked ETF')
})

test('Dec 5: the sector setups list each active strategy with its long and short stocks and the new ones', () => {
  const cells = (...last) => [[0, 0], last]
  const research = {
    strategies: [{ key: 'fvg', label: 'Fair value gap' }, { key: 'ma', label: 'MA crossover' }, { key: 'fib', label: 'Fibonacci' }],
    rows: [
      { ticker: 'JPM', lanes: { fvg: cells(-1, 2), ma: cells(1, 1), fib: cells(1, 2) }, new_today: ['Fibonacci'] },
      { ticker: 'GS', lanes: { fvg: cells(-1, 2), ma: cells(0, 0) }, new_today: [] },
      { ticker: 'MS', lanes: { fvg: cells(1, 2) }, new_today: ['Fair value gap'] },
      { ticker: 'AAPL', lanes: { fvg: cells(1, 2) }, new_today: [] },
    ],
  }
  const read = model.sectorSetups(research, ['GS', 'JPM', 'MS'])
  assert.deepEqual(read.setups.map(entry => [entry.label, entry.long, entry.short, entry.fresh]),
    [['Fair value gap', ['MS'], ['GS', 'JPM'], ['MS']], ['Fibonacci', ['JPM'], [], ['JPM']]], 'context-only cells (strength 1) and other sectors are left out')
  assert.equal(read.stocks, 3)
  assert.equal(read.fresh, 2)
  assert.deepEqual(model.sectorSetups(undefined, ['JPM']), { setups: [], stocks: 0, fresh: 0, read: 0 })
})

test('Dec 5: the session states and the regime card attributes follow the board rules', () => {
  const board = compile('pages/marketBoardModel.ts')
  // Moves alternate 1% and 2%: the usual move is 1.5%, so the 2% sessions are volatile once 4 earlier moves exist.
  const closes = [100]
  for (let at = 1; at < 10; at += 1) closes.push(closes[at - 1] * (at % 2 ? 1.01 : 1.02))
  const averages = closes.map((close, at) => (at < 2 ? null : close * (at < 6 ? 0.99 : 1.01)))
  const history = board.regimeHistory(closes, averages, null, 4, 252)
  assert.deepEqual(history.trend, [null, null, 'UP', 'UP', 'UP', 'UP', 'DOWN', 'DOWN', 'DOWN', 'DOWN'])
  assert.deepEqual(history.session, [null, null, null, null, null, 'CALM', 'VOLATILE', 'CALM', 'VOLATILE', 'CALM'])
  assert.equal(board.regimeHistory(closes, averages, 'VOLATILE', 4).session.at(-1), 'VOLATILE', 'the backend state replaces the last session')

  // Scorecard: 80 sessions across a year end, rising then falling; the 50-day crosses under the 200-day.
  const calendar = Array.from({ length: 80 }, (_, at) => (at < 30 ? `2025-12-${String(at + 1).padStart(2, '0')}` : `2026-01-${String(at - 29).padStart(2, '0')}`))
  const path = calendar.map((_, at) => (at < 50 ? 100 + at : 150 - (at - 50) * 2))
  const flat = value => calendar.map(() => value)
  const a50 = calendar.map((_, at) => (at < 60 ? 130 : 110))
  const a200 = calendar.map((_, at) => 120 + at * 0.01)
  const score = board.regimeScore('SPY', path, calendar, { 20: flat(100), 50: a50, 200: a200 }, 'VOLATILE', 4)
  const last = path.at(-1)
  assert.equal(score.close, last)
  assert.ok(Math.abs(score.distance['20'] - (last / 100 - 1)) < 1e-12)
  assert.deepEqual(score.cross, { above: false, since: calendar[60], sessions: 19 })
  assert.ok(Math.abs(score.slope200 - (a200[79] / a200[59] - 1)) < 1e-12)
  assert.ok(Math.abs(score.returns.week - (last / path[74] - 1)) < 1e-12)
  assert.ok(Math.abs(score.returns.ytd - (last / path[29] - 1)) < 1e-12, 'year to date from the last close of 2025')
  assert.ok(Math.abs(score.drawdown - (last / 150 - 1)) < 1e-12)
  assert.equal(score.history.cross[59], 'ABOVE')
  assert.equal(score.history.cross[60], 'BELOW')
  assert.ok(['LOW', 'NORMAL', 'HIGH'].includes(score.volatility.band))
  assert.equal(score.volatileSessions.of, 20)
  // The rolling volatility matches the board's rule (sample deviation of 20 returns, x252).
  const vol = board.rollingVolatility(path)
  const moves = path.slice(60, 80).map((value, at) => value / path[59 + at] - 1)
  const mean = moves.reduce((sum, value) => sum + value, 0) / 20
  assert.ok(Math.abs(vol[79] - Math.sqrt(moves.reduce((sum, value) => sum + (value - mean) ** 2, 0) / 19 * 252)) < 1e-12)
  assert.equal(vol[19], null)
})
