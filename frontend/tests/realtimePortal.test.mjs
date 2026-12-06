import assert from 'node:assert/strict'
import { existsSync, readFileSync } from 'node:fs'
import test from 'node:test'
import ts from 'typescript'

const app = readFileSync(new URL('../src/App.tsx', import.meta.url), 'utf8')
const service = readFileSync(new URL('../src/services/realtime.ts', import.meta.url), 'utf8')
const navigation = readFileSync(new URL('../src/layout/navigation.ts', import.meta.url), 'utf8')
const shell = readFileSync(new URL('../src/layout/AppShell.tsx', import.meta.url), 'utf8')
const globalSearch = readFileSync(new URL('../src/layout/GlobalSearch.tsx', import.meta.url), 'utf8')
const mapped = readFileSync(new URL('../src/pages/realtime/RealtimeMappedPages.tsx', import.meta.url), 'utf8')
const vite = readFileSync(new URL('../vite.config.ts', import.meta.url), 'utf8')
const tasks = JSON.parse(readFileSync(new URL('../../.vscode/tasks.json', import.meta.url), 'utf8'))

test('the validation page and all dedicated client entry points are removed', () => {
  for (const file of ['../src/pages/RealtimeCanaryPage.tsx', '../src/pages/RealtimeCanaryPage.css',
    '../src/services/realtimeCanary.ts']) {
    assert.equal(existsSync(new URL(file, import.meta.url)), false, file)
  }
  assert.doesNotMatch(app + shell + mapped, /RealtimeCanaryPage|realtime-canary|realtimeCanary|Validation status/)
  assert.doesNotMatch(service, /getRealtimeCanaryStatus|getRealtimeTickerPage|getRealtimeScreening|getRealtimeStockAlerts|\/realtime\/canary/)
  assert.equal(app.match(/path="\*" element=\{<Navigate to="\/" replace \/>\}/g)?.length, 2)
})

test('both deployment modes retain the full portal shell and shared realtime adapters', () => {
  assert.match(service, /const cohortParams =/)
  assert.doesNotMatch(service, /api\.(post|put|patch|delete)/)
  assert.doesNotMatch(service, /\/stocks\//)
  assert.doesNotMatch(service, /\/options\//)
  assert.doesNotMatch(navigation, /realtime-canary/)
  assert.match(app, /VITE_REALTIME_ONLY === 'true'/)
  assert.match(app, /Realtime-only portal requires VITE_REALTIME_COHORT_ID/)
  assert.match(app, /<PortalRoutes realtimeOnly \/>/)
  assert.equal(app.match(/<SessionDateProvider>/g)?.length, 2)
  assert.doesNotMatch(app, /SessionDateProvider enabled=/)
  for (const route of [
    '/', '/overview', '/market-conditions', '/sector-performance', '/sector-intelligence', '/pattern-watch',
    '/ticker/:symbol', '/stocks/screener', '/stocks/alerts', '/stocks/persistence',
    '/gaps', '/ma-crossover', '/momentum-pullback', '/bearish-bounce', '/fibonacci',
    '/options/overview', '/options/activity', '/options/flow', '/options/screener', '/options/alerts',
  ]) {
    assert.ok(app.includes(`path="${route}"`), `missing restored route ${route}`)
  }
  for (const reader of ['getRealtimeHealth', 'getRealtimeOptionAlerts']) {
    assert.ok(mapped.includes(reader), `missing mapped reader ${reader}`)
  }
  assert.match(shell, /NAV_GROUPS\.map/)
  assert.match(shell, /PINNED_ITEMS\.map/)
  assert.match(shell, /realtimeOnly \? pinnedPath\(baseDestination\) : baseDestination/)
  assert.match(shell, /<GlobalSearch \/>/)
  assert.match(shell, /<StalenessBanner \/>/)
  assert.doesNotMatch(shell, /!realtimeOnly && <GlobalSearch/)
  assert.doesNotMatch(shell, /!realtimeOnly && <StalenessBanner/)
  assert.match(globalSearch, /navigate\(publicationPath\(/)
  assert.match(globalSearch, /searchParams\.get\('snapshot_id'\)/)
  assert.match(globalSearch, /searchParams\.get\('cohort_id'\)/)
  assert.equal(app.match(/path="\/options\/alerts" element=\{<OptionsAlertsPage \/>\}/g)?.length, 2)
  assert.doesNotMatch(app, /RealtimeOptionsAlertsPage/)
})

test('realtime screener restores the original page with explicit retained cohort scope', () => {
  const screening = readFileSync(new URL('../src/services/screening.ts', import.meta.url), 'utf8')
  assert.equal(app.match(/path="\/stocks\/screener" element=\{<StockScreenerPage \/>\}/g)?.length, 2)
  assert.doesNotMatch(app + mapped, /RealtimeStockScreeningPage/)
  assert.match(screening, /VITE_REALTIME_ONLY !== 'true'/)
  assert.match(screening, /realtimeCohortId/)
  assert.match(screening, /read_mode: 'retained'/)
  assert.equal(screening.match(/params: screeningParams\(\)/g)?.length, 4)
  for (const route of ['catalog', 'query', 'gap-details', 'hourly-details']) {
    assert.ok(screening.includes(`/stocks/screening/${route}`))
  }
})

test('all four original screening requests preserve bodies and abort signals in both deployment modes', async () => {
  const source = readFileSync(new URL('../src/services/screening.ts', import.meta.url), 'utf8')
    .replace("import api from './api'", 'const api = globalThis.__screeningApi')
    .replace("import { realtimeCohortId } from './portalIdentity'", 'const realtimeCohortId = () => globalThis.__screeningCohort')
    .replaceAll('import.meta.env', 'globalThis.__screeningEnvironment')
  const compiled = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 } })
  const calls = []
  globalThis.__screeningApi = {
    get: async (...args) => { calls.push(['get', ...args]); return { data: 'payload' } },
    post: async (...args) => { calls.push(['post', ...args]); return { data: 'payload' } },
  }
  try {
    const module = await import(`data:text/javascript;base64,${Buffer.from(compiled.outputText).toString('base64')}`)
    const signal = new AbortController().signal
    const request = { predicate: { filters: [] }, offset: 0 }
    for (const realtime of [false, true]) {
      globalThis.__screeningEnvironment = { VITE_REALTIME_ONLY: String(realtime), VITE_REALTIME_COHORT_ID: 'cohort' }
      globalThis.__screeningCohort = 'cohort'
      calls.length = 0
      assert.equal(await module.getScreeningCatalog(signal), 'payload')
      await module.queryScreening(request, signal)
      await module.getGapDetails('generation', 'security', null, signal)
      await module.getHourlyDetails('generation', 'security', signal)
      assert.deepEqual(calls.map(call => call[1]), ['/stocks/screening/catalog', '/stocks/screening/query', '/stocks/screening/gap-details', '/stocks/screening/hourly-details'])
      assert.equal(calls[1][2], request)
      assert.deepEqual(calls[2][2], { generation: 'generation', security_id: 'security', gap: null })
      for (const call of calls) {
        const config = call.at(-1)
        assert.equal(config.signal, signal)
        assert.deepEqual(config.params, realtime ? { cohort_id: 'cohort', read_mode: 'retained' } : undefined)
      }
    }
    calls.length = 0
    globalThis.__screeningEnvironment = { VITE_REALTIME_ONLY: 'true' }
    globalThis.__screeningCohort = undefined
    assert.equal(await module.getScreeningCatalog(), 'payload')
    assert.deepEqual(calls[0].at(-1).params, { read_mode: 'retained' })
  } finally {
    delete globalThis.__screeningApi
    delete globalThis.__screeningEnvironment
    delete globalThis.__screeningCohort
  }
})

test('shared realtime readers retain their cohort and cancellation contracts', async () => {
  const calls = []
  globalThis.__realtimeApi = { get: async (...args) => { calls.push(args); return { data: 'stored' } } }
  globalThis.__realtimeEnvironment = { VITE_REALTIME_COHORT_ID: ' cohort ' }
  try {
    const source = service.replace("import api from './api'", 'const api = globalThis.__realtimeApi')
      .replaceAll('import.meta.env', 'globalThis.__realtimeEnvironment')
    const compiled = ts.transpileModule(source, {
      compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 },
    })
    const readers = await import(`data:text/javascript;base64,${Buffer.from(compiled.outputText).toString('base64')}`)
    const signal = new AbortController().signal
    assert.equal(readers.REALTIME_COHORT_ID, 'cohort')
    assert.equal(await readers.getRealtimeHealth(signal), 'stored')
    assert.equal(await readers.getRealtimeEquityValidationStatus('cohort', signal), 'stored')
    assert.equal(await readers.getRealtimeOptionAlerts('cohort', signal), 'stored')
    assert.deepEqual(calls, [
      ['/realtime/health', { signal }],
      ['/realtime/equity-validation', { signal, params: { cohort_id: 'cohort' } }],
      ['/realtime/option-alerts', { signal, params: { cohort_id: 'cohort' } }],
    ])
    const styles = readFileSync(new URL('../src/pages/realtime/RealtimeMappedPages.css', import.meta.url), 'utf8')
    assert.match(mapped, /services\/realtime'/)
    assert.match(styles, /\.rt-isolation/)
    assert.match(styles, /\.rt-state/)
  } finally {
    delete globalThis.__realtimeApi
    delete globalThis.__realtimeEnvironment
  }
})

test('local portal has one realtime factory backend on port 8001', () => {
  const apiTasks = tasks.tasks.filter(task => task.label.includes('API reader'))

  assert.deepEqual(apiTasks.map(task => task.label), ['Start Realtime API reader'])
  assert.deepEqual(apiTasks[0].args, [
    '-B', '-m', 'uvicorn', 'scripts.run_realtime_portal_api:create_app', '--factory',
    '--app-dir', 'backend', '--env-file', 'backend/.env', '--reload',
    '--host', '127.0.0.1', '--port', '8001',
  ])
  assert.equal(apiTasks[0].options.cwd, '${workspaceFolder}')
  assert.match(vite, /VITE_API_PROXY_TARGET \|\| 'http:\/\/127\.0\.0\.1:8001'/)
})