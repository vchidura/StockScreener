import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import ts from 'typescript'

const source = readFileSync(new URL('../src/pages/optionsScreenLibrary.ts', import.meta.url), 'utf8')
const compiled = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 } })
const model = await import(`data:text/javascript;base64,${Buffer.from(compiled.outputText).toString('base64')}`)
const catalog = { categories: ['INCOME', 'DEFINED_RISK_INCOME', 'MOMENTUM', 'NEUTRAL_VOL'].map(id => ({ id, label: id })), models: [
  { id: 'WHEEL', output_kind: 'STRUCTURE', structures: [{ category_ids: ['INCOME'] }] },
  { id: 'ACTIVITY', output_kind: 'OBSERVATION', structures: [{ category_ids: ['MOMENTUM'] }] },
] , contract_filters: {
  calendar_dte: { label: 'DTE', unit: 'days', minimum: 0, maximum: 365, integer: true },
  absolute_delta: { label: 'Absolute delta', unit: 'ratio', minimum: 0, maximum: 1 },
  local_iv: { label: 'IV', unit: 'fraction', minimum: 0 },
  local_theta_per_day: { label: 'Theta', unit: 'USD/share/day' },
  day_volume: { label: 'Volume', unit: 'contracts', minimum: 0, integer: true },
  volume_open_interest_ratio: { label: 'Volume / OI', unit: 'ratio', minimum: 0 },
} }
const screen = { id: 'test-one', name: 'My options', query: { view: 'packages', category: 'INCOME', min_dte: '21', max_dte: '45', max_capital: '5000', sort: 'CAPITAL_ASC', columns: 'underlying,structure_type,legs,capital_at_risk' }, created_at: '2026-09-17T12:00:00Z', updated_at: '2026-09-17T12:00:00Z' }

test('saved package filters, columns and sort round trip in separate options storage', () => {
  const entries = new Map([['stock-screen-library-v1', 'unchanged']])
  const storage = { getItem: key => entries.get(key) ?? null, setItem: (key, value) => entries.set(key, value) }
  model.writeOptionsLibrary(storage, { schema_version: 1, screens: [screen] }, catalog)
  assert.deepEqual(model.readOptionsLibrary(storage, catalog), { schema_version: 1, screens: [screen] })
  assert.equal(entries.get('stock-screen-library-v1'), 'unchanged')
})

test('saving excludes transient session and paging state', () => {
  assert.deepEqual(model.screenQuery(new URLSearchParams('view=packages&min_dte=0&offset=100&session_date=2026-09-16&screen=test-one'), catalog), { min_dte: '0', view: 'packages' })
})

test('built-ins validate through the same contract as personal definitions', () => {
  for (const template of model.optionTemplates(catalog)) assert.ok(model.validateScreenQuery(template.query, catalog))
})

test('the old front-end screens are gone: built-ins are the unfiltered chain plus the published screens', () => {
  const templates = model.optionTemplates(catalog)
  assert.equal(templates[0].id, 'all')
  for (const id of ['unusual-calls', 'unusual-puts', 'long-calls', 'long-puts', 'chain-delta', 'structured', 'sweep', 'smile', 'board']) assert.ok(!templates.some(item => item.id === id))
  assert.deepEqual(templates.slice(1).map(item => item.id), (catalog.screens || []).map(item => item.id))
  for (const template of templates.filter(item => !item.unavailable)) {
    assert.equal(template.query.view, 'chain')
    for (const field of ['model', 'category', 'scope', 'preset']) assert.equal(template.query[field], undefined)
  }
})

test('model-backed saved definitions are retained but blocked from independent screening', () => {
  const original = JSON.stringify({ schema_version: 1, screens: [screen] })
  assert.equal(model.readOptionsLibrary({ getItem: () => original }, catalog).screens[0].query.view, 'packages')
  assert.throws(() => model.independentScreenQuery(new URLSearchParams(screen.query), catalog), /alert-model/)
  assert.deepEqual(model.independentScreenQuery(new URLSearchParams(), catalog), { view: 'chain' })
})

test('open tab identities persist separately from filter definitions', () => {
  const library = { schema_version: 1, screens: [], tabs: ['builtin:unusual-calls', 'builtin:long-puts'] }
  assert.deepEqual(model.readOptionsLibrary({ getItem: () => JSON.stringify(library) }, catalog), library)
  assert.throws(() => model.readOptionsLibrary({ getItem: () => JSON.stringify({ ...library, tabs: ['bad'] }) }, catalog))
})

test('eligible-chain filters retain percentage inputs and convert exactly once', () => {
  const query = model.validateScreenQuery({ view: 'chain', range_local_iv_min: '25', range_local_iv_max: '65', range_local_theta_per_day_min: '-0.5', range_day_volume_min: '0' }, catalog)
  assert.equal(query.range_local_iv_min, '25')
  assert.deepEqual(model.chainFilterRanges(query, catalog), [
    { field: 'local_iv', minimum: .25, maximum: .65 },
    { field: 'local_theta_per_day', minimum: -.5 }, { field: 'day_volume', minimum: 0 },
  ])
})

test('eligible-chain filters reject unsupported, reversed or fractional count bounds', () => {
  for (const input of [{ category: 'INCOME' }, { scope: 'ALL' }, { range_unknown_min: '1' },
    { range_absolute_delta_min: '2' }, { range_calendar_dte_min: '1.5' },
    { range_local_iv_min: '60', range_local_iv_max: '20' }, { range_local_iv_min: ' ' },
    { range_local_iv_min: 'Infinity' }, { descending: 'false' }]) assert.throws(() => model.validateScreenQuery({ view: 'chain', ...input }, catalog))
})

test('chain definitions coexist with old package definitions without migration', () => {
  const chain = { ...screen, id: 'chain', query: { view: 'chain', range_local_iv_min: '30', columns: 'underlying,contract,local_iv', sort: 'local_iv', descending: '0' } }
  const library = { schema_version: 1, screens: [screen, chain] }
  assert.deepEqual(model.readOptionsLibrary({ getItem: () => JSON.stringify(library) }, catalog), library)
})

test('view switching does not leak category, model or typed ranges into another reader', () => {
  const chain = model.switchOptionsView(new URLSearchParams('view=packages&category=INCOME&min_dte=21&underlyer=SPY&screen=one'), 'chain')
  assert.equal(chain.toString(), 'view=chain&underlyer=SPY')
  assert.equal(model.switchOptionsView(new URLSearchParams('view=chain&range_local_iv_min=40'), 'packages').toString(), 'view=packages')
  assert.equal(model.switchOptionsView(new URLSearchParams('view=chain&session_date=2026-09-16'), 'packages').get('session_date'), '2026-09-16')
})

test('column presets always retain view identity columns and supported fields', () => {
  for (const view of ['contracts', 'packages', 'chain']) {
    const available = model.columnsForView(view)
    for (const columns of Object.values(model.optionColumnPresets(view))) {
      assert.ok(available.filter(item => item.locked).every(item => columns.includes(item.key)))
      assert.ok(columns.every(key => available.some(item => item.key === key)))
    }
  }
})

test('cross-view filters and unknown fields cannot silently disappear', () => {
  for (const query of [{ view: 'packages', min_oi: '100' }, { view: 'contracts', max_capital: '100' },
    { view: 'packages', model: 'ACTIVITY' }, { view: 'packages', sort: 'VOLUME' },
    { view: 'packages', scope: 'BOARD' }, { category: 'OTHER' }, { model: 'OTHER' }, { confidence: '99' }]) {
    assert.throws(() => model.validateScreenQuery(query, catalog))
  }
})

test('invalid ranges and incompatible models fail before querying or saving', () => {
  for (const query of [{ min_dte: '-1' }, { min_dte: '46', max_dte: '45' }, { min_dte: '1.5' },
    { max_dte: '366' }, { min_oi: 'NaN' }, { min_volume: ' ' }, { min_ratio: 'Infinity' },
    { category: 'INCOME', model: 'ACTIVITY' }, { type: 'BAD' }]) assert.throws(() => model.validateScreenQuery(query, catalog))
  assert.equal(model.validateScreenQuery({ min_oi: '0' }, catalog).min_oi, '0')
})

test('required identity columns remain visible and view-specific', () => {
  for (const columns of ['underlying', 'underlying,contract,legs', 'underlying,contract,contract']) assert.throws(() => model.validateScreenQuery({ columns }, catalog))
  assert.equal(model.validateScreenQuery({ columns: 'underlying,contract' }, catalog).columns, 'underlying,contract')
})

test('malformed, duplicate, oversized or future-version libraries are preserved', () => {
  for (const raw of ['bad json', 'x'.repeat(250001), JSON.stringify({ schema_version: 2, screens: [] }),
    JSON.stringify({ schema_version: 1, screens: [screen, screen] }),
    JSON.stringify({ schema_version: 1, screens: [{ ...screen, query: { unsupported: '1' } }] })]) {
    assert.throws(() => model.readOptionsLibrary({ getItem: () => raw }, catalog))
  }
  assert.deepEqual(model.readOptionsLibrary({ getItem: () => null }, catalog), { schema_version: 1, screens: [] })
})

test('storage failures are surfaced without success or overwriting another key', () => {
  assert.throws(() => model.writeOptionsLibrary({ setItem: () => { throw new Error('quota') } }, { schema_version: 1, screens: [screen] }, catalog), /quota/)
})

test('editing keeps identity and creation time, copying receives a new identity', () => {
  const updated = model.makeOptionsScreen('Updated', screen.query, catalog, screen)
  const copied = model.makeOptionsScreen('Copy', screen.query, catalog)
  assert.equal(updated.id, screen.id)
  assert.equal(updated.created_at, screen.created_at)
  assert.notEqual(copied.id, screen.id)
  assert.throws(() => model.makeOptionsScreen(' ', {}, catalog))
})

test('routed options screener uses stock layout and only the independent chain results', () => {
  const app = readFileSync(new URL('../src/App.tsx', import.meta.url), 'utf8')
  const workspace = readFileSync(new URL('../src/pages/OptionsScreeningWorkspace.tsx', import.meta.url), 'utf8')
  const library = readFileSync(new URL('../src/pages/OptionsScreenLibrary.tsx', import.meta.url), 'utf8')
  assert.match(app, /import\('\.\/pages\/OptionsScreeningWorkspace'\)/)
  // Dec 6: the rail's body and actions come from the shared filter panel used by both screeners.
  const panel = readFileSync(new URL('../src/pages/ScreenerFilterPanel.tsx', import.meta.url), 'utf8')
  for (const name of ['sw-layout', 'sw-with-rail', 'sw-rail', 'sw-drawer']) assert.ok(workspace.includes(name))
  for (const name of ['sw-filter-body', 'sw-filter-actions']) assert.ok(panel.includes(name))
  assert.ok(workspace.includes('<ScreenerFilterPanel'))
  assert.ok(workspace.includes('draftQuery={draftQuery}'))
  assert.ok(workspace.includes('OptionsChainResults'))
  for (const name of ['getOptionScreener', 'getOptionCandidates', 'OptionsPackageResults', 'getOptionSignals', 'getOptionOpportunities']) assert.equal(workspace.includes(name), false)
  for (const name of ['sw-library-browser', 'sw-choice-list', 'sw-choice-detail', 'sw-library-modes', 'sw-library-footer', 'sw-desktop-pins', 'sw-apply-options']) assert.ok(library.includes(name))
})

test('screener filters start closed and open only through explicit controls', () => {
  const workspace = readFileSync(new URL('../src/pages/OptionsScreeningWorkspace.tsx', import.meta.url), 'utf8')
  assert.match(workspace, /\[filtersOpen, setFiltersOpen\] = useState\(false\)/)
  assert.match(workspace, /aria-label="Toggle filters" aria-expanded=\{filtersOpen\} onClick=\{\(\) => setFiltersOpen\(value => !value\)\}/)
  assert.match(workspace, /if \(filtersOpen && !drawer.current.open\) drawer.current.showModal\(\)/)
  assert.match(workspace, /aria-label="Applied filters"/)
})

test('chain defaults match alert prices without changing explicit saved columns', () => {
  const defaults = model.visibleOptionsColumns('chain').map(column => column.key)
  // Dec 6 (user, screener rebuild): price, spread, activity and IV by default; source time moved to the banner, spot optional.
  assert.deepEqual(defaults, ['underlying', 'contract', 'calendar_dte', 'otm_fraction', 'model_mark', 'spread_fraction', 'day_volume', 'open_interest', 'volume_open_interest_ratio', 'day_premium', 'local_iv'])
  for (const key of ['market_data_time', 'spot', 'open_interest_previous', 'iv_rank', 'iv_percentile']) assert.ok(model.chainColumns.find(column => column.key === key).hiddenByDefault, key)
  assert.deepEqual(model.optionColumnPresets('chain')['Price / activity'], defaults)
  const selected = 'underlying,contract,absolute_delta,local_gamma'
  assert.deepEqual(model.visibleOptionsColumns('chain', selected).map(column => column.key), selected.split(','))
  assert.deepEqual(model.visibleOptionsColumns('chain', '').map(column => column.key), ['underlying', 'contract'])
  assert.equal(model.visibleOptionsColumns('chain', model.optionColumnPresets('chain').All.join(',')).length, model.chainColumns.length)
  assert.ok(model.chainColumns.every(column => column.group))
  assert.match(model.chainColumns.find(column => column.key === 'model_mark').tip, /not a current quote/)
  for (const view of ['contracts', 'packages']) assert.equal(model.visibleOptionsColumns(view).length, model.columnsForView(view).length)
  const saved = { ...screen, query: { view: 'chain', columns: selected } }
  assert.deepEqual(model.readOptionsLibrary({ getItem: () => JSON.stringify({ schema_version: 1, screens: [saved] }) }, catalog).screens[0], saved)
  for (const key of ['local_delta', 'local_rho_per_rate_point', 'bid_ask', 'mark_market_data_time', 'mark_source', 'first_observed_at', 'quality_flags']) {
    assert.ok(model.chainColumns.find(column => column.key === key).hiddenByDefault)
    assert.equal(model.validateScreenQuery({ view: 'chain', columns: `underlying,contract,${key}` }, catalog).columns, `underlying,contract,${key}`)
  }
})

test('chain table and picker share visibility, reset defaults and display-only state', () => {
  const page = readFileSync(new URL('../src/pages/OptionsScreenLibrary.tsx', import.meta.url), 'utf8')
  assert.match(page, /visibleOptionsColumns\(view, params.get\('columns'\)\)/)
  assert.match(page, /visibleOptionsColumns\('chain', params.get\('columns'\)\)/)
  assert.match(page, /<ColumnPicker columns=\{columns\}/)
  assert.match(page, /onShowAll=\{.*next.set\('columns', columns.map/)
  assert.match(page, /onReset=\{.*next.delete\('columns'\)/)
  assert.match(page, /title=\{column.tip\}/)
  assert.match(page, /optionAlertMoney\(value\)/)
  assert.match(page, /optionAlertPercent\(value\)/)
  const request = page.slice(page.indexOf('const request: EligibleChainRequest'), page.indexOf('const query = useQuery', page.indexOf('const request: EligibleChainRequest')))
  assert.doesNotMatch(request, /columns/)
  assert.doesNotMatch(page, /useColumnPreferences|option-alerts-behavior/)
})

test('contract detail preserves exact retained fields, zeros and missingness', () => {
  const row = { snapshot_id: 'original-snapshot', contract_id: 123, contract_ticker: 'O:AAPL261016C00340000',
    model_mark: '7.00', local_iv: .2246, day_volume: 0, open_interest: null, bid: null, ask: null,
    iv_converged: false, quality_flags: [], market_data_time: '2026-09-18T19:45:00Z',
    normalized_payload_sha256: 'a'.repeat(64), exercise_style: 'AMERICAN' }
  const original = structuredClone(row)
  const sections = model.optionContractDetailSections(row)
  assert.deepEqual(sections.map(section => section.title), ['Contract terms', 'Prices and economics', 'Greeks and volatility',
    'Activity', 'Model quality and assumptions', 'Source times', 'Provenance'])
  const fields = Object.fromEntries(sections.flatMap(section => section.fields.map(field => [field.key, field])))
  assert.equal(fields.snapshot_id.value, row.snapshot_id)
  assert.equal(fields.normalized_payload_sha256.value, row.normalized_payload_sha256)
  assert.equal(fields.model_mark.value, '7.00')
  assert.equal(fields.model_mark.format, 'money')
  assert.equal(fields.local_iv.format, 'percent')
  assert.equal(fields.day_volume.value, 0)
  assert.equal(fields.iv_converged.value, false)
  assert.equal(fields.open_interest.value, null)
  assert.equal(fields.shares_per_contract.value, null)
  assert.equal(fields.bid.value, null)
  assert.deepEqual(fields.quality_flags.value, [])
  assert.deepEqual(row, original)
  assert.equal(new Set(sections.flatMap(section => section.fields.map(field => field.key))).size, Object.keys(fields).length)
  assert.ok(Object.values(fields).every(field => field.label && field.format))
  for (const forbidden of ['candidate_id', 'stop_loss', 'take_profit', 'confidence', 'execution_permission']) assert.equal(fields[forbidden], undefined)
})

test('screener View opens a fixed snapshot without new queries or saved screen fields', () => {
  const page = readFileSync(new URL('../src/pages/OptionsScreenLibrary.tsx', import.meta.url), 'utf8')
  const chain = page.slice(page.indexOf('export function OptionsChainResults'))
  const detail = page.slice(page.indexOf('function OptionContractDetail'), page.indexOf('export function OptionsChainResults'))
  assert.match(chain, /setSelectedContract\(structuredClone\(row\)\)/)
  assert.match(chain, /contractTrigger.current = event.currentTarget/)
  assert.match(chain, /if \(!selectedContract\) contractTrigger.current\?\.focus\(\{ preventScroll: true \}\)/)
  assert.match(chain, /className="os-contract-view" scope="col">View/)
  assert.match(chain, /aria-label=\{`View \$\{row.contract_ticker\} details`\}/)
  assert.match(chain, /colSpan=\{columns.length \+ 1\}/)
  assert.match(chain, /<OptionContractDetail row=\{selectedContract\} close=\{\(\) => setSelectedContract\(null\)\}/)
  assert.equal((chain.match(/useQuery\(/g) || []).length, 1)
  assert.doesNotMatch(detail, /useQuery|fetch\(|getOptionCandidate/)
  assert.match(detail, /<Modal title="Option contract details"/)
  assert.match(detail, /optionContractDetailSections\(row\)/)
  assert.match(detail, /className=\{detailTone\(field.key, field.value\)\}/)
  assert.match(detail, /key === 'contract_type'/)
  assert.match(detail, /\['model_mark', 'display_mark'\]/)
  assert.match(detail, /'local_delta', 'local_theta_per_day', 'local_vega_per_vol_point', 'local_rho_per_rate_point'/)
  assert.match(detail, /JSON.stringify\(row, null, 2\)/)
  assert.match(detail, /Not a fill or an alert package/)
  const style = readFileSync(new URL('../src/pages/OptionsScreenerPage.css', import.meta.url), 'utf8')
  assert.match(style, /\.sw-modal:has\(\.os-contract-detail\).*inset: 0 0 0 auto/)
  assert.match(style, /width: min\(680px, 100%\); max-width: 100%/)
  assert.match(style, /\.os-contract-facts dd.*overflow-wrap: anywhere/)
})

test('screener ticker links and table colors match the shared table conventions', () => {
  const page = readFileSync(new URL('../src/pages/OptionsScreenLibrary.tsx', import.meta.url), 'utf8')
  const chain = page.slice(page.indexOf('export function OptionsChainResults'))
  // Nov 12 (user): the ticker opens its Options Flow, not the stock ticker page.
  assert.match(chain, /<Link to=\{optionFlowPath\(row\.underlying\)\} title=\{`Open \$\{row\.underlying\} Options Flow`\}>/)
  assert.doesNotMatch(chain, /`\/ticker\/\$\{encodeURIComponent\(row\.underlying\)\}`/)
  assert.match(chain, /aria-label=\{`View \$\{row.contract_ticker\} details`\}/)
  const style = readFileSync(new URL('../src/pages/OptionsScreenerPage.css', import.meta.url), 'utf8')
  assert.match(style, /\.options-screening-workspace \.os-package-table th \{ color: var\(--tm-muted\); \}/)
  assert.match(style, /\.options-screening-workspace \.os-package-table td \{ color: var\(--tm-ink\); \}/)
  assert.match(style, /\.options-screening-workspace \.os-package-table a \{ color: var\(--tm-accent\); font-weight: 700;/)
  assert.match(style, /\.os-package-table td small.*color: var\(--tm-muted\)/)
})

test('publication identity remains in navigation but outside saved screen definitions', () => {
  const params = new URLSearchParams({
    view: 'chain', underlyer: 'AAPL', cohort_id: 'cohort', snapshot_id: 'snapshot',
  })
  assert.deepEqual(model.independentScreenQuery(params, catalog), { underlyer: 'AAPL', view: 'chain' })
  assert.deepEqual(model.screenQuery(params, catalog), { underlyer: 'AAPL', view: 'chain' })
  const switched = model.switchOptionsView(params, 'chain')
  assert.equal(switched.get('cohort_id'), 'cohort')
  assert.equal(switched.get('snapshot_id'), 'snapshot')
  assert.throws(() => model.validateScreenQuery({ view: 'chain', cohort_id: 'cohort' }, catalog), /Unsupported screen field/)
})
test('an opened built-in server screen lists the rules it applies, its caps and its tiers (Nov 10)', () => {
  const screen = { id: 'unusual-activity-calls', version: 1, sha256: 'a'.repeat(64), name: 'Unusual activity: calls',
    summary: 'Calls trading at least 3 times their prior open interest', contract_type: 'CALL', sort: 'day_premium', descending: true,
    caps: { per_underlying: 3, total: 20 }, rules: ['Open interest >= 500', 'Volume / OI >= 3', 'not (DTE in 3, 4)'],
    tiers: { SPY: 'ETF', QQQ: 'ETF', AAPL: 'CORE_MEGA_CAP' }, source: 'policy' }
  assert.deepEqual(model.builtinScreenRuleLabels(screen), [
    'Open interest >= 500', 'Volume / OI >= 3', 'not (DTE in 3, 4)', 'At most 3 per underlying', 'At most 20 in all',
    'Tiers: ETF QQQ, SPY; CORE_MEGA_CAP AAPL',
  ])
  const library = readFileSync(new URL('../src/pages/OptionsScreenLibrary.tsx', import.meta.url), 'utf8')
  assert.match(library, /builtinScreenRuleLabels\(selectedChoice\.serverScreen\)/)
})

test('every criterion of a built-in server screen fills a field, and the fields go back as edits (Nov 10)', () => {
  const fields = { ...catalog, contract_filters: { ...catalog.contract_filters, open_interest: { label: 'Open interest', unit: 'contracts', minimum: 0, integer: true } } }
  const screen = { id: 'unusual-activity-calls', version: 1, sha256: 'a'.repeat(64), name: 'Unusual activity: calls', summary: 'Calls trading at least 3 times their prior open interest',
    contract_type: 'CALL', sort: 'day_volume', descending: true, caps: { per_underlying: 3, total: 20 }, rules: ['text'],
    criteria: [
      { field: 'open_interest', op: '>=', negated: false, value: 500 },
      { field: 'volume_open_interest_ratio', op: '>=', negated: false, value: 3 },
      { field: 'calendar_dte', op: 'in', negated: true, value: [3, 4] },
      { field: 'day_volume', op: '>=', negated: false, values_by_tier: { ETF: 5000, CORE_MEGA_CAP: 1500 } },
      { field: 'day_premium', op: '>=', negated: false, values_by_tier: { ETF: 1000000, CORE_MEGA_CAP: 500000 } },
    ], tiers: { SPY: 'ETF', AAPL: 'CORE_MEGA_CAP' }, source: 'policy' }
  const defaults = model.serverScreenDefaults(screen, fields)
  assert.deepEqual(defaults, {
    screen_edit: '1', range_open_interest_min: '500', range_volume_open_interest_ratio_min: '3', exclude_calendar_dte: '3, 4',
    tier_day_volume_ETF: '5000', tier_day_volume_CORE_MEGA_CAP: '1500', tier_day_premium_ETF: '1000000', tier_day_premium_CORE_MEGA_CAP: '500000',
    cap_per_underlying: '3', cap_total: '20',
  })
  const template = model.optionTemplates(fields).find(item => item.id === screen.id)
  assert.equal(template, undefined)
  const templated = model.serverScreenTemplate(screen, fields)
  assert.equal(templated.query.tier_day_volume_ETF, '5000')
  assert.ok(model.validateScreenQuery(templated.query, fields))
  assert.deepEqual(model.serverScreenOverrides(defaults, screen, fields), {
    minimums: { open_interest: 500, volume_open_interest_ratio: 3 },
    tier_minimums: { day_volume: { ETF: 5000, CORE_MEGA_CAP: 1500 }, day_premium: { ETF: 1000000, CORE_MEGA_CAP: 500000 } },
    exclude_calendar_dte: [3, 4], caps: { per_underlying: 3, total: 20 },
  })
  const edited = { ...defaults, range_open_interest_min: '100', exclude_calendar_dte: '' , tier_day_volume_ETF: '9000' }
  delete edited.range_volume_open_interest_ratio_min
  delete edited.cap_total
  const overrides = model.serverScreenOverrides(edited, screen, fields)
  assert.deepEqual(overrides.minimums, { open_interest: 100, volume_open_interest_ratio: null })
  assert.deepEqual(overrides.exclude_calendar_dte, [])
  assert.equal(overrides.tier_minimums.day_volume.ETF, 9000)
  assert.deepEqual(overrides.caps, { per_underlying: 3, total: null })
  assert.equal(model.serverScreenOverrides({ type: 'CALL' }, screen, fields), undefined)
  assert.throws(() => model.validateScreenQuery({ ...templated.query, exclude_calendar_dte: '3, x' }, fields), /Excluded DTE/)
  assert.throws(() => model.validateScreenQuery({ ...templated.query, cap_total: '0' }, fields), /result limit/)
  assert.deepEqual(model.screenChangeLabels({ ...defaults, range_open_interest_min: '1000' }, defaults, fields), ['Open interest min: 1000'])
  assert.deepEqual(model.serverScreenFields(screen).tiers, { day_volume: ['ETF', 'CORE_MEGA_CAP'], day_premium: ['ETF', 'CORE_MEGA_CAP'] })
  const workspace = readFileSync(new URL('../src/pages/OptionsScreeningWorkspace.tsx', import.meta.url), 'utf8')
  assert.match(workspace, /<TierMinimums field=\{key\}/)
  assert.match(workspace, /aria-label="Exclude DTE"/)
  // Dec 6 (user): a built-in shows its applied conditions as chips (like a saved screen), not its description.
  assert.doesNotMatch(workspace, /className="os-screen-purpose"/)
  assert.match(workspace, /optionRuleLabels\(applied, catalog\)\.filter\(label => label !== 'All eligible retained contracts'\)/)
  assert.doesNotMatch(workspace, /builtinRules\.map/)
})

test('server screens without tiers and the open interest change fields need no page change (Nov 21)', () => {
  const candidates = { id: 'credit-spread-short-put-candidates', version: 1, sha256: 'a'.repeat(64), name: 'Credit spread: short put candidates', summary: 'Candidate short legs',
    contract_type: 'PUT', sort: 'day_volume', descending: true, caps: { per_underlying: 3, total: 30 }, rules: ['text'], tiers: null, source: 'policy',
    criteria: [
      { field: 'absolute_delta', op: '>=', negated: false, value: 0.15 }, { field: 'absolute_delta', op: '<=', negated: false, value: 0.3 },
      { field: 'calendar_dte', op: '>=', negated: false, value: 7 }, { field: 'calendar_dte', op: '<=', negated: false, value: 45 },
    ] }
  // Minimums fill the Min fields; an upper bound stays with the screen on the server (it is applied by id).
  assert.deepEqual(model.serverScreenDefaults(candidates, catalog), { screen_edit: '1', range_absolute_delta_min: '0.15', range_calendar_dte_min: '7', cap_per_underlying: '3', cap_total: '30' })
  assert.ok(model.validateScreenQuery(model.serverScreenTemplate(candidates, catalog).query, catalog))
  assert.deepEqual(model.builtinScreenRuleLabels(candidates), ['text', 'At most 3 per underlying', 'At most 30 in all'])
  const on = { ...catalog, contract_filters: { ...catalog.contract_filters, open_interest_change: { label: 'OI change', unit: 'contracts', integer: true }, open_interest_change_fraction: { label: 'Relative OI change', unit: 'fraction' } } }
  const opened = { ...candidates, id: 'oi-change-opened', contract_type: null, sort: 'open_interest_change', criteria: [
    { field: 'open_interest_change', op: '>=', negated: false, value: 1000 }, { field: 'open_interest_change_fraction', op: '>=', negated: false, value: 0.25 }] }
  const query = model.serverScreenTemplate(opened, on).query
  assert.equal(query.range_open_interest_change_min, '1000')
  assert.equal(query.range_open_interest_change_fraction_min, '25')
  assert.deepEqual(model.chainFilterRanges(model.validateScreenQuery({ ...query, range_open_interest_change_max: '5000' }, on), on),
    [{ field: 'open_interest_change', minimum: 1000, maximum: 5000 }, { field: 'open_interest_change_fraction', minimum: .25 }])
  // A fall in open interest is a negative bound.
  assert.deepEqual(model.chainFilterRanges(model.validateScreenQuery({ view: 'chain', range_open_interest_change_max: '-1000' }, on), on), [{ field: 'open_interest_change', maximum: -1000 }])
  // Off, the catalog has no such field: the same query is refused, as any unknown field is.
  assert.throws(() => model.validateScreenQuery(query, catalog), /Unsupported screen field|Sort does not match view/)
  for (const key of ['open_interest_change', 'open_interest_change_fraction']) {
    assert.ok(model.chainColumns.find(column => column.key === key).hiddenByDefault)
    assert.ok(model.optionFilterGroups['OI change'].includes(key))
  }
})

test('a built-in screen with upper bounds fills the Max boxes and sends them back as maximums (Nov 22)', () => {
  const fields = { ...catalog, contract_filters: { ...catalog.contract_filters, open_interest_change: { label: 'OI change', unit: 'contracts', integer: true }, otm_fraction: { label: 'OTM distance', unit: 'fraction' } } }
  const criteria = [
    { field: 'absolute_delta', op: '>=', negated: false, value: 0.15 }, { field: 'absolute_delta', op: '<=', negated: false, value: 0.3 },
    { field: 'calendar_dte', op: '>=', negated: false, value: 21 }, { field: 'calendar_dte', op: '<=', negated: false, value: 45 },
    { field: 'otm_fraction', op: '>=', negated: false, value: 0 }, { field: 'open_interest_change', op: '<=', negated: false, value: -1000 },
  ]
  const base = { id: 'income', version: 1, sha256: 'a'.repeat(64), name: 'Income', summary: '', contract_type: 'PUT', sort: 'local_iv', descending: true, caps: { per_underlying: 3, total: 30 }, rules: [], criteria, tiers: null, source: '' }
  // An API that does not publish maximums_editable: the page neither fills nor sends upper bounds (as before).
  const older = model.serverScreenDefaults(base, fields)
  assert.equal(older.range_absolute_delta_max, undefined)
  assert.equal(model.serverScreenOverrides(older, base, fields).maximums, undefined)
  assert.equal(model.serverScreenFields(base).maximums.size, 0)
  const screen = { ...base, maximums_editable: true }
  const defaults = model.serverScreenDefaults(screen, fields)
  assert.equal(defaults.range_absolute_delta_min, '0.15'); assert.equal(defaults.range_absolute_delta_max, '0.3')
  assert.equal(defaults.range_calendar_dte_max, '45'); assert.equal(defaults.range_open_interest_change_max, '-1000'); assert.equal(defaults.range_otm_fraction_min, '0')
  assert.deepEqual([...model.serverScreenFields(screen).maximums].sort(), ['absolute_delta', 'calendar_dte', 'open_interest_change'])
  assert.deepEqual(model.serverScreenOverrides(defaults, screen, fields).maximums, { absolute_delta: 0.3, calendar_dte: 45, open_interest_change: -1000 })
  // A cleared Max removes that bound; an edited one replaces it. The same fields still validate as ranges.
  const edited = { ...defaults, range_absolute_delta_max: '0.4' }
  delete edited.range_calendar_dte_max
  assert.deepEqual(model.serverScreenOverrides(edited, screen, fields).maximums, { absolute_delta: 0.4, calendar_dte: null, open_interest_change: -1000 })
  assert.ok(model.validateScreenQuery({ view: 'chain', ...edited }, fields))
})

test('one-click filter choices are valid ranges of their fields and toggle both bounds (Nov 22)', () => {
  const fields = { ...catalog, contract_filters: { ...catalog.contract_filters,
    otm_fraction: { label: 'OTM distance', unit: 'fraction' }, open_interest: { label: 'Open interest', unit: 'contracts', minimum: 0, integer: true },
    day_premium: { label: 'Day premium', unit: 'USD', minimum: 0 }, model_mark: { label: 'Option mark', unit: 'USD/share', minimum: 0 },
    open_interest_change: { label: 'OI change', unit: 'contracts', integer: true }, open_interest_change_fraction: { label: 'Relative OI change', unit: 'fraction' },
    spread_fraction: { label: 'Bid/ask spread', unit: 'fraction', minimum: 0 }, iv_rank: { label: 'IV rank', unit: 'fraction', minimum: 0, maximum: 1 },
    iv_percentile: { label: 'IV percentile', unit: 'fraction', minimum: 0, maximum: 1 } } }
  const grouped = Object.values(model.optionFilterGroups).flat()
  assert.equal(new Set(grouped).size, grouped.length)
  for (const key of Object.keys(fields.contract_filters)) assert.ok(grouped.includes(key), key)
  for (const [field, presets] of Object.entries(model.optionFilterPresets)) {
    assert.ok(grouped.includes(field), field)
    assert.equal(new Set(presets.map(item => item.label)).size, presets.length)
    for (const preset of presets) {
      const draft = model.togglePreset({ type: 'PUT', [`range_${field}_min`]: '7777' }, field, preset)
      assert.equal(draft.type, 'PUT')
      assert.ok(model.presetActive(draft, field, preset), `${field} ${preset.label}`)
      assert.equal(presets.filter(item => model.presetActive(draft, field, item)).length, 1, `${field} ${preset.label}`)
      const ranges = model.chainFilterRanges(model.validateScreenQuery({ view: 'chain', ...draft }, fields), fields)
      assert.equal(ranges.length, 1); assert.equal(ranges[0].field, field)
      const again = model.togglePreset(draft, field, preset)
      assert.equal(again[`range_${field}_min`], undefined); assert.equal(again[`range_${field}_max`], undefined)
    }
  }
  // The built-in screens' own bounds are among the choices.
  assert.ok(model.presetActive({ range_absolute_delta_min: '0.15', range_absolute_delta_max: '0.3' }, 'absolute_delta', model.optionFilterPresets.absolute_delta[1]))
  assert.ok(model.presetActive({ range_calendar_dte_min: '21', range_calendar_dte_max: '45' }, 'calendar_dte', model.optionFilterPresets.calendar_dte.find(item => item.label === '21-45')))
  assert.ok(!model.presetActive({ range_calendar_dte_min: '21' }, 'calendar_dte', model.optionFilterPresets.calendar_dte.find(item => item.label === '21-45')))
})
