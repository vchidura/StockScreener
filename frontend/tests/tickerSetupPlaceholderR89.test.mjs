import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import ts from 'typescript'

// R89: the ticker page's analysis stays on screen while a running session's next window loads.

const load = async () => {
  const source = readFileSync(new URL('../src/pages/ticker/setupPlaceholder.ts', import.meta.url), 'utf8')
  const compiled = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 } })
  return import(`data:text/javascript;base64,${Buffer.from(compiled.outputText).toString('base64')}`)
}

const live = { realtimeOnly: true, closingView: false, symbol: 'AAPL', cohortId: 'cohort-mon', snapshotId: 'window-2' }
const previousWindow = ['trade-setup-multi', 'AAPL', 'cohort-mon', 'window-1']

test('the next window of the same ticker and session keeps the previous analysis while it loads', async () => {
  const { keepsPreviousWindowSetup } = await load()
  assert.equal(keepsPreviousWindowSetup(previousWindow, live), true)
})

test('another ticker never shows the previous ticker\'s analysis', async () => {
  const { keepsPreviousWindowSetup } = await load()
  assert.equal(keepsPreviousWindowSetup(previousWindow, { ...live, symbol: 'MSFT' }), false)
  assert.equal(keepsPreviousWindowSetup(['trade-setup-multi', 'MSFT', 'cohort-mon', 'window-1'], live), false)
  // The new ticker's publication is still loading: nothing is borrowed in the gap either.
  assert.equal(keepsPreviousWindowSetup(previousWindow, { ...live, symbol: 'MSFT', cohortId: undefined, snapshotId: undefined }), false)
  assert.equal(keepsPreviousWindowSetup(previousWindow, { ...live, cohortId: undefined, snapshotId: undefined }), false)
})

test('another session, a closing view and the legacy portal never borrow an analysis', async () => {
  const { keepsPreviousWindowSetup } = await load()
  assert.equal(keepsPreviousWindowSetup(previousWindow, { ...live, cohortId: 'cohort-fri' }), false)
  assert.equal(keepsPreviousWindowSetup(previousWindow, { ...live, closingView: true }), false)
  assert.equal(keepsPreviousWindowSetup([...previousWindow, 'session_close'], live), false)
  assert.equal(keepsPreviousWindowSetup(['trade-setup-multi', 'AAPL', undefined, undefined], live), false)
  assert.equal(keepsPreviousWindowSetup(['chart', 'AAPL', 'cohort-mon', 'window-1'], live), false)
  assert.equal(keepsPreviousWindowSetup(undefined, live), false)
  assert.equal(keepsPreviousWindowSetup(['trade-setup-multi', 'AAPL'], { ...live, realtimeOnly: false }), false)
  assert.equal(keepsPreviousWindowSetup(previousWindow, { ...live, realtimeOnly: false }), false)
})

test('the setup read uses the rule, is not repeated on every mount, and the rail is not handed a borrowed analysis', () => {
  const detail = readFileSync(new URL('../src/pages/TickerDetail.tsx', import.meta.url), 'utf8')
  const read = detail.match(/useQuery<MultiTradeSetupResponse \| null>\(\{[\s\S]*?\n {2}\}\)/)?.[0]
  assert.ok(read)
  assert.match(read, /queryKey: \['trade-setup-multi', symbol, \.\.\.queryScope\]/)
  assert.match(read, /queryFn: \(\) => getMultiTradeSetup\(symbol!, false, snapshotId, closingView\)/)
  assert.match(read, /staleTime: realtimeOnly \? 60_000 : 0,/)
  assert.match(read, /placeholderData: \(previous, previousQuery\) => keepsPreviousWindowSetup\(previousQuery\?\.queryKey,\s*\{ realtimeOnly, closingView, symbol, cohortId: publication\?\.cohort_id, snapshotId \}\) \? previous : undefined,/)
  assert.match(read, /refetchInterval: realtimeOnly \? false : 120_000,/)
  assert.match(detail, /isFetching: setupLoading, isPlaceholderData: setupFromPreviousWindow/)
  assert.match(detail, /onAnalysisSetupChange\?\.\(setupFromPreviousWindow \? null : tradeSetup\)\s*\}, \[setupInterval, tradeSetup, setupFromPreviousWindow, onAnalysisIntervalChange, onAnalysisSetupChange\]\)/)
  // The spinner still shows only when there is no analysis at all, and a borrowed one is marked as refreshing.
  assert.match(detail, /\(publicationLoading \|\| setupLoading\) && !tradeSetup && \(\s*<div role="status"[^>]*>\s*<span>Analyzing strategies\.\.\.<\/span>/)
  assert.match(detail, /setupLoading && tradeSetup && \(\s*<div[^>]*>\s*Refreshing synchronized timeframes…/)
  // The chart's own rule (same snapshot only) is unchanged.
  assert.match(detail, /previousQuery\?\.queryKey\[3\] === interval && \(!realtimeOnly \|\| previousQuery\.queryKey\[5\] === snapshotId\)/)
})
