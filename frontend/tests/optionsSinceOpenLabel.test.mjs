import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import ts from 'typescript'

// Nov 21 (user): between the open and the session's first Options window the Options pages read the session's stored
// chain capture and streamed prints; the API marks those reads and each page says so in one small line.
const read = path => readFileSync(new URL(path, import.meta.url), 'utf8').replace(/\r/g, '')
const source = read('../src/pages/optionsSinceOpen.tsx')
const body = source.slice(source.indexOf('export const SINCE_OPEN_PHASE'), source.indexOf('const LABEL_STYLE'))
const js = ts.transpileModule(body, {
  compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2020 },
}).outputText
const { SINCE_OPEN_PHASE, sinceOpenLabel } = await import(`data:text/javascript,${encodeURIComponent(js)}`)

test('a since-open read is labelled with the chain capture time in New York', () => {
  assert.equal(SINCE_OPEN_PHASE, 'SINCE_OPEN_BEFORE_FIRST_WINDOW')
  assert.equal(
    sinceOpenLabel({ phase: SINCE_OPEN_PHASE, since_open: { chain_captured_at: '2026-11-23T14:38:14.870307+00:00' } }),
    'Since the open — before the first Options window · chain captured 9:38 AM ET',
  )
  assert.equal(sinceOpenLabel({ phase: SINCE_OPEN_PHASE, since_open: { chain_captured_at: null } }),
    'Since the open — before the first Options window')
})

test('any other read carries no label', () => {
  assert.equal(sinceOpenLabel(undefined), null)
  assert.equal(sinceOpenLabel(null), null)
  assert.equal(sinceOpenLabel({ available: true, release_id: 'r' }), null)
  assert.equal(sinceOpenLabel({ phase: 'SOMETHING_ELSE' }), null)
})

test('Flow, Activity, Overview and the Screener show the label from their own read', () => {
  assert.match(read('../src/pages/OptionsFlowPage.tsx'), /<SinceOpenLabel read=\{flow\.data\} \/>/)
  assert.match(read('../src/pages/OptionsActivityPage.tsx'), /<SinceOpenLabel read=\{activity\.data\} \/>/)
  assert.match(read('../src/pages/OptionsOverviewPage.tsx'), /<SinceOpenLabel read=\{data\} \/>/)
  assert.match(read('../src/pages/OptionsScreenLibrary.tsx'), /<SinceOpenLabel read=\{query\.data\} \/>/)
  assert.doesNotMatch(read('../src/pages/OptionsAlertsPage.tsx'), /SinceOpenLabel/)
})
