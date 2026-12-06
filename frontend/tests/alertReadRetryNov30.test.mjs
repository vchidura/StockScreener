import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'

const read = path => readFileSync(new URL(path, import.meta.url), 'utf8')

// Nov 30 2026 (user: "at times stock or option alerts fail to load"): 10 Dashboard reads were aborted at 14:39:29 while
// the first publication's cold reads ran, and the option datasets read had retry: false and no poll, so one failure kept
// "Option alerts could not be read." until a reload.
test('Dashboard alert, pattern and positioning reads retry transient failures', () => {
  const dashboard = read('../src/pages/DashboardNext.tsx')
  assert.match(dashboard, /const TRANSIENT_RETRY = \{ retry: 2, retryDelay: \(attempt: number\) => Math\.min\(2_000 \* 2 \*\* attempt, 10_000\) \} as const/)
  for (const key of ['dashboard-stock-alerts', 'option-detector-datasets', 'dashboard-option-alerts', 'dashboard-patterns', 'dashboard-exposure', 'options-tide']) {
    const start = dashboard.indexOf(`'${key}'`)
    assert.ok(start > 0, key)
    const next = dashboard.indexOf('\n  const ', start)
    const block = dashboard.slice(start, next > 0 ? next : undefined)
    assert.match(block, /\.\.\.TRANSIENT_RETRY/, key)
    assert.doesNotMatch(block, /retry: false/, key)
  }
})

test('the Dashboard datasets read no longer polls (Dec 5, user: manual refresh only)', () => {
  const dashboard = read('../src/pages/DashboardNext.tsx')
  assert.doesNotMatch(dashboard, /queryKey: \['option-detector-datasets'\][\s\S]{0,200}refetchInterval/)
})

test('Options Alerts list and run reads retry; candidate detail and preview stay single-shot', () => {
  const page = read('../src/pages/OptionsAlertsPage.tsx')
  assert.match(page, /const LIST_RETRY = \{ retry: 2, retryDelay: \(attempt: number\) => Math\.min\(2_000 \* 2 \*\* attempt, 10_000\) \} as const/)
  assert.equal((page.match(/\.\.\.LIST_RETRY/g) || []).length, 6)
  for (const key of ['option-alert-candidate', 'option-alert-preview', 'option-current-advanced-quotes']) {
    const start = page.indexOf(`'${key}'`)
    assert.match(page.slice(start, page.indexOf('})', start)), /retry: false/, key)
  }
})
