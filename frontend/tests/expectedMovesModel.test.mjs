import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import ts from 'typescript'

// Dec 5 (user): SPY / QQQ expected moves on Market Conditions.
const load = async () => {
  const source = readFileSync(new URL('../src/pages/expectedMovesModel.ts', import.meta.url), 'utf8')
  const compiled = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 } })
  return import(`data:text/javascript;base64,${Buffer.from(compiled.outputText).toString('base64')}`)
}

const band = (anchor, start, end, move, extra = {}) => ({
  anchor_session: anchor, close: 700, start, end, expiry: end, strike: 700, move, move_fraction: move / 700,
  upper: 700 + move, lower: 700 - move, wide: false, quote_at: null, reason: null, outcome: null, ...extra,
})
const sessions = ['2026-11-30', '2026-12-01', '2026-12-02', '2026-12-03', '2026-12-04']
const read = {
  bands: {
    daily: [band('2026-12-03', '2026-12-04', '2026-12-04', 5), band('2026-12-04', '2026-12-07', '2026-12-07', 7)],
    weekly: [band('2026-11-20', '2026-11-23', '2026-11-27', 30), band('2026-11-27', '2026-11-30', '2026-12-04', 18,
      { outcome: { complete: true, closed: 'INSIDE', touched_upper: true, touched_lower: false } }),
      band('2026-12-04', '2026-12-07', '2026-12-11', 16)],
    monthly: [band('2026-11-30', '2026-12-01', '2026-12-31', 30)],
  },
}

test('segments sit on their sessions, a running month reaches the next slot and an unstarted week sits in it', async () => {
  const { bandSegments } = await load()
  const segments = bandSegments(read, sessions, ['daily', 'weekly', 'monthly'])
  const view = Object.fromEntries(segments.map(item => [`${item.period}:${item.band.anchor_session}`, [item.from, item.to, item.current]]))
  assert.deepEqual(view, {
    'daily:2026-12-03': [4, 4, false], 'daily:2026-12-04': [5, 5, true],
    'weekly:2026-11-27': [0, 4, false], 'weekly:2026-12-04': [5, 5, true],
    'monthly:2026-11-30': [1, 5, true],
  })
  assert.equal(bandSegments(read, sessions, ['weekly']).every(item => item.period === 'weekly'), true)
})

test('current bands are the newest of each period and the record counts completed periods only', async () => {
  const { currentBands, bandRecord, formatMove } = await load()
  assert.deepEqual(currentBands(read).map(item => [item.period, item.band.anchor_session]),
    [['daily', '2026-12-04'], ['weekly', '2026-12-04'], ['monthly', '2026-11-30']])
  assert.deepEqual(bandRecord(read.bands.weekly), { periods: 1, inside: 1, touched: 1 })
  assert.equal(formatMove(read.bands.weekly[2]), '± 16.00 (2.3%)')
})
