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
