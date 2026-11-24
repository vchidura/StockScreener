// Nov 24: live prices are read for every member in one request; an API without the batch route falls back to one
// read per ticker, once and for good; a failed batch read is an error and never becomes a fan-out.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { createRequire, Module } from 'node:module'
import path from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import ts from 'typescript'

const require = createRequire(import.meta.url)
const root = fileURLToPath(new URL('../src/', import.meta.url))

function load() {
  const filename = path.join(root, 'services/livePrices.ts')
  const module = new Module(filename)
  module.filename = filename
  module.paths = Module._nodeModulePaths(path.dirname(filename))
  module.require = specifier => (specifier === './api' ? {} : specifier === '@tanstack/react-query' ? { useQuery: () => ({}) } : require(specifier))
  module._compile(ts.transpileModule(readFileSync(filename, 'utf8').replaceAll('import.meta.env', 'globalThis.__liveEnvironment'), {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 },
  }).outputText, filename)
  return module.exports
}

test('the batch answers for the asked tickers only, and a ticker it lacks is left out', async () => {
  const { batched } = load()
  const reads = []
  const result = await batched(['AAPL', 'NVDA', 'ZZZ'], async () => ({ AAPL: 1, MSFT: 2, NVDA: 3 }), async ticker => { reads.push(ticker); return 9 })
  assert.deepEqual([...result], [['AAPL', 1], ['NVDA', 3]])
  assert.deepEqual(reads, [], 'no per-ticker read when the batch answers')
})

test('an API without the batch route is asked once, then every read is per ticker', async () => {
  const { batched } = load()
  let batches = 0
  const batch = async () => { batches += 1; return null }
  const read = async ticker => (ticker === 'BAD' ? Promise.reject(new Error('unavailable')) : ticker.length)
  assert.deepEqual([...(await batched(['AAPL', 'BAD', 'NVDA'], batch, read))], [['AAPL', 4], ['NVDA', 4]], 'a failed ticker leaves the others')
  assert.deepEqual([...(await batched(['MSFT'], batch, read))], [['MSFT', 4]])
  assert.equal(batches, 1, 'the missing route is not asked again')
})

test('a failed batch read is thrown and never replaced by one request per ticker', async () => {
  const { batched } = load()
  const reads = []
  await assert.rejects(batched(['AAPL', 'NVDA'], async () => { throw new Error('503') }, async ticker => { reads.push(ticker); return 1 }), /503/)
  assert.deepEqual(reads, [])
})

test('the api helpers read the two batch routes and answer null only for a missing route', () => {
  const source = readFileSync(path.join(root, 'services/api.ts'), 'utf8')
  assert.match(source, /getLatestQuotesBatch = \(\) => batchRead<LatestQuote>\('\/stocks\/quotes', 'quotes'\)/)
  assert.match(source, /getSessionBarsBatch = \(\) => batchRead<ChartDataPoint\[\]>\('\/stocks\/session-bars', 'bars'\)/)
  assert.match(source, /error\.response\?\.status === 404\) return null\s+throw error/)
})
