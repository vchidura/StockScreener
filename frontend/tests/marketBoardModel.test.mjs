import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import Module from 'node:module'
import { fileURLToPath } from 'node:url'
import path from 'node:path'
import test from 'node:test'
import ts from 'typescript'

const root = fileURLToPath(new URL('../src/', import.meta.url))

function compile(file) {
  const filename = path.join(root, file)
  const module = new Module(filename)
  module.filename = filename
  module.paths = Module._nodeModulePaths(path.dirname(filename))
  module._compile(ts.transpileModule(readFileSync(filename, 'utf8'), {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 },
  }).outputText, filename)
  return module.exports
}

const model = compile('pages/marketBoardModel.ts')
const at = (hour, minute, day = 20) => Date.UTC(2026, 10, day, hour, minute) / 1000
const bar = (time, open, close, volume = 100) => ({ time, open, high: Math.max(open, close), low: Math.min(open, close), close, volume })

test('returns and return differences are labelled with their unit and sign', () => {
  assert.equal(model.formatPercent(0.0123), '+1.23%')
  assert.equal(model.formatPercent(-0.5, 0), '-50%')
  assert.equal(model.formatPercent(null), '—')
  assert.equal(model.formatPoints(0.021, 1), '+2.1 pp')
  assert.equal(model.formatShare(0.625), '63%')
  assert.equal(model.polarity(-0.1), 'mb-down')
  assert.equal(model.polarity(0), '')
})

test('axis ticks are round numbers inside the range and include zero when it is crossed', () => {
  assert.deepEqual(model.niceTicks(-0.03, 0.03, 4), [-0.02, 0, 0.02])
  assert.deepEqual(model.niceTicks(0, 100, 4), [0, 25, 50, 75, 100])
  assert.deepEqual(model.niceTicks(5, 5), [5])
})

test('the range chart indexes each series to its first close in the window', () => {
  assert.deepEqual(model.indexed([90, 100, 110, 121], 2), [0, 0.1, 0.21].map((value, index) => index === 0 ? 0 : model.indexed([90, 100, 110, 121], 2)[index]))
  const values = model.indexed([null, 100, 105], 5)
  assert.equal(values[0], null)
  assert.equal(values[1], 0)
  assert.ok(Math.abs(values[2] - 0.05) < 1e-12)
  assert.deepEqual(model.spread([0.1, null, 0.3], [0.05, 0.1, null]), [0.05, null, null])
})

test('the colour scale end ignores the single largest outlier', () => {
  const values = Array.from({ length: 99 }, (_, index) => (index + 1) / 1000).concat(5)
  assert.equal(model.scaleEnd(values), 0.099)
  assert.equal(model.scaleEnd(values, 1), 5)
  assert.equal(model.scaleEnd([]), 0)
})

test('the tide measures from the prior close when the bars are the board session', () => {
  const bars = {
    SPY: [bar(at(14, 30), 100, 101, 500), bar(at(14, 35), 101, 100.5, 200), bar(at(14, 40), 100.5, 100.5, 900)],
    QQQ: [bar(at(14, 30), 200, 202), bar(at(14, 40), 202, 204)],
  }
  const instruments = {
    SPY: { session: '2026-11-20', close: 100.5, return1: 0.005 },
    QQQ: { session: '2026-11-20', close: 204, return1: 0.02 },
  }
  const tide = model.buildTide(bars, instruments, 'SPY')
  assert.equal(tide.session, '2026-11-20')
  assert.equal(tide.baseline, 'PRIOR_CLOSE')
  assert.equal(tide.times.length, 3)
  assert.ok(Math.abs(tide.changes.SPY[2] - 0.005) < 1e-12)
  assert.ok(Math.abs(tide.changes.QQQ[2] - 0.02) < 1e-12)
  assert.equal(tide.changes.QQQ[1], null)
  assert.deepEqual(tide.volume, [500, 300, 300])
})

test('the tide keeps only the latest session and falls back to the open without a matching board row', () => {
  const bars = { SPY: [bar(at(19, 55, 19), 90, 95), bar(at(14, 30), 100, 102, 50), bar(at(14, 35), 102, 99, 80)] }
  const tide = model.buildTide(bars, { SPY: { session: '2026-11-19', close: 95, return1: 0.01 } }, 'SPY')
  assert.equal(tide.baseline, 'OPEN')
  assert.equal(tide.times.length, 2)
  assert.ok(Math.abs(tide.changes.SPY[1] + 0.01) < 1e-12)
  assert.deepEqual(tide.volume, [50, -30])
  assert.deepEqual(model.buildTide({ SPY: undefined }, {}, 'SPY').times, [])
})

test('Nov 26: the status strip says what the tracked tickers are', () => {
  const rows = [
    ...Array.from({ length: 132 }, (_, index) => ({ kind: 'STOCK', ticker: `S${index}` })),
    ...Array.from({ length: 11 }, (_, index) => ({ kind: 'SECTOR_ETF', ticker: `X${index}` })),
    { kind: 'BENCHMARK', ticker: 'SPY' }, { kind: 'BENCHMARK', ticker: 'QQQ' }, { kind: 'BENCHMARK', ticker: 'IWM' },
    { kind: 'ETF', ticker: 'SMH' }, { kind: 'SECTOR', ticker: null },
  ]
  assert.deepEqual(model.tickerBreakdown(rows), { total: 147, text: '132 stocks · 11 sector ETFs · 4 index and other ETFs' })
  assert.deepEqual(model.tickerBreakdown([{ kind: 'STOCK', ticker: 'A' }, { kind: 'ETF', ticker: 'B' }]), { total: 2, text: '1 stock · 1 index or other ETF' })
  assert.deepEqual(model.tickerBreakdown([]), { total: 0, text: '' })
})

test('Nov 26: the status strip says where the market day stands, early closes included', () => {
  const format = iso => `${new Intl.DateTimeFormat('en-US', { timeZone: 'America/New_York', hour: 'numeric', minute: '2-digit' }).format(new Date(iso))} ET`
  const regular = { is_trading_session: true, session_open: '2026-11-25T14:30:00Z', session_close: '2026-11-25T21:00:00Z' }
  assert.equal(model.marketHoursText(regular, Date.parse('2026-11-25T13:00:00Z'), format), 'Opens 9:30 AM ET')
  assert.equal(model.marketHoursText(regular, Date.parse('2026-11-25T18:00:00Z'), format), 'Open · closes 4:00 PM ET')
  assert.equal(model.marketHoursText(regular, Date.parse('2026-11-25T21:00:00Z'), format), 'Closed at 4:00 PM ET')
  const early = { is_trading_session: true, session_open: '2026-11-27T14:30:00Z', session_close: '2026-11-27T18:00:00Z' }
  assert.equal(model.marketHoursText(early, Date.parse('2026-11-27T12:00:00Z'), format), 'Opens 9:30 AM ET · early close 1:00 PM ET')
  assert.equal(model.marketHoursText(early, Date.parse('2026-11-27T16:00:00Z'), format), 'Open · closes 1:00 PM ET (early close)')
  assert.equal(model.marketHoursText(early, Date.parse('2026-11-27T19:00:00Z'), format), 'Closed at 1:00 PM ET (early close)')
  assert.equal(model.marketHoursText({ is_trading_session: false, session_open: null, session_close: null }, 0, format), 'No trading session today')
  assert.equal(model.marketHoursText(null, 0, format), null)
  assert.equal(model.marketHoursText({ is_trading_session: true, session_open: null, session_close: null }, 0, format), null)
})

test('Dec 5: buildWindow keeps the last sessions and measures each ticker from its close before them', () => {
  // Six sessions (Nov 16-20 and 23) of two 30-minute bars each; the window is the last five.
  const days = [16, 17, 18, 19, 20, 23]
  const series = (start, step) => days.flatMap((day, index) => [
    bar(at(14, 30, day), start + step * index, start + step * index + 1),
    bar(at(15, 0, day), start + step * index + 1, start + step * index + 2, 50)])
  const window = model.buildWindow({ XLF: series(100, 2), SPY: series(200, 1) }, 'XLF', 5)
  assert.deepEqual(window.sessions, ['2026-11-17', '2026-11-18', '2026-11-19', '2026-11-20', '2026-11-23'])
  assert.equal(window.baseline, 'PRIOR_CLOSE')
  assert.equal(window.times.length, 10)
  // XLF's close before the window is Nov 16's last bar (102); its first bar in the window closes at 103.
  assert.equal(window.changes.XLF[0], 103 / 102 - 1)
  assert.equal(window.changes.SPY[window.times.length - 1], (200 + 5 + 2) / 202 - 1)
  // Every XLF bar closes above its open: the volume tide only grows, across sessions.
  assert.equal(window.volume[window.volume.length - 1], 5 * (100 + 50))
  assert.equal(window.session, '2026-11-23')
})

test('Dec 5: buildWindow falls back to the first open when the bars do not reach before the window', () => {
  const window = model.buildWindow({ XLF: [bar(at(14, 30, 20), 100, 101), bar(at(15, 0, 20), 101, 99)] }, 'XLF', 5)
  assert.equal(window.baseline, 'OPEN')
  assert.deepEqual(window.changes.XLF, [101 / 100 - 1, 99 / 100 - 1])
  assert.deepEqual(window.volume, [100, 0])
  assert.deepEqual(model.buildWindow({ XLF: undefined }, 'XLF', 5).times, [])
})
