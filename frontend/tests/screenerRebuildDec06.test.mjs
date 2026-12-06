import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import Module from 'node:module'
import { fileURLToPath } from 'node:url'
import path from 'node:path'
import test from 'node:test'
import ts from 'typescript'
import React from 'react'
import { renderToStaticMarkup } from 'react-dom/server'

// Dec 6 2026 (user): Stocks and Options Screener rebuild - the shared filter panel, kept / retired / fixed / added
// filters, saved screens that use a retired filter, and both pages rendered against real API answers on the Dec 4 copy
// (tests/fixtures/screenerRebuildDec06.json, see `generated_by`).
const fixture = JSON.parse(readFileSync(new URL('./fixtures/screenerRebuildDec06.json', import.meta.url), 'utf8'))
const load = async file => {
  const source = readFileSync(new URL(`../src/pages/${file}`, import.meta.url), 'utf8')
  const compiled = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 } })
  return import(`data:text/javascript;base64,${Buffer.from(compiled.outputText).toString('base64')}`)
}
const filters = await load('screenerFilterModel.ts')
const stocks = await load('screeningModel.ts')
const options = await load('optionsScreenLibrary.ts')
const stockCatalog = fixture.stock_catalog
const optionCatalog = fixture.option_catalog
const source = file => readFileSync(new URL(`../src/pages/${file}`, import.meta.url), 'utf8')

// ---- shared model ----------------------------------------------------------------------------------------------

test('presets toggle both bounds or a set of choices, and typed bounds that match none stay custom', () => {
  const preset = { label: '$10-50', min: 10, max: 50 }
  assert.ok(filters.presetMatches('10', '50', preset))
  assert.ok(!filters.presetMatches('10', '', preset))
  assert.deepEqual(filters.toggleRangePreset('', '', preset), { min: '10', max: '50' })
  assert.deepEqual(filters.toggleRangePreset('10', '50', preset), { min: '', max: '' })
  assert.deepEqual(filters.toggleRangePreset('3', '', { label: 'Up 5%+', min: 5 }), { min: '5', max: '' })
  const funds = { label: 'Funds', values: ['ETF', 'ETV'] }
  assert.ok(filters.valuesPresetMatches(['ETV', 'ETF'], funds) && !filters.valuesPresetMatches(['ETF'], funds))
  assert.deepEqual(filters.toggleValuesPreset([], funds), ['ETF', 'ETV'])
  assert.deepEqual(filters.toggleValuesPreset(['ETF', 'ETV'], funds), [])
  assert.ok(filters.hasCustomRange('12', '', [preset]) && !filters.hasCustomRange('10', '50', [preset]) && !filters.hasCustomRange('', '', [preset]))
  const tabs = [{ key: 'a', label: 'Trend', fields: ['vs_ema20', 'rsi_14'] }, { key: 'b', label: 'Company', fields: ['sector'] }]
  assert.deepEqual(filters.visibleTabFields(tabs, 'b', '', field => field), ['sector'])
  assert.deepEqual(filters.visibleTabFields(tabs, 'b', 'trend', field => field), ['vs_ema20', 'rsi_14'])
  assert.deepEqual(filters.tabCounts(tabs, field => field === 'rsi_14'), { a: 1, b: 0 })
  assert.equal(filters.missingLabel('NOT_APPLICABLE_FUND'), 'n/a (fund)')
  assert.equal(filters.missingLabel('BELOW_NO_ARBITRAGE_BOUND'), 'No IV (below arbitrage bound)')
  assert.equal(filters.missingLabel('RESEARCH_UNAVAILABLE:TimeoutError'), 'Source unavailable')
  assert.equal(filters.missingLabel(undefined), 'Unavailable')
})

// ---- Stocks ----------------------------------------------------------------------------------------------------

test('every served stock field is in one tab or retired, and every preset compiles to a valid rule', () => {
  const inTabs = filters.STOCK_FILTER_TABS.flatMap(tab => tab.fields)
  assert.equal(new Set(inTabs).size, inTabs.length)
  for (const field of Object.keys(stockCatalog.fields)) {
    assert.ok(inTabs.includes(field) !== stocks.STOCK_RETIRED_FIELDS.includes(field), field)
  }
  // Dec 6 second pass (user): 6-1 momentum is back in Momentum (its values are served for every name).
  assert.deepEqual([...stocks.STOCK_RETIRED_FIELDS].sort(), ['momentum_3_1', 'realized_volatility_21'])
  for (const field of stockCatalog.context.fields) assert.ok(inTabs.includes(field), field)
  for (const [field, presets] of Object.entries(filters.STOCK_FILTER_PRESETS)) {
    const spec = stockCatalog.fields[field]
    assert.ok(spec && inTabs.includes(field), field)
    for (const preset of presets) {
      const input = preset.values ? { min: '', max: '', values: preset.values } : { ...filters.toggleRangePreset('', '', preset), values: [] }
      const compiled = stocks.compileDraft({ ...stocks.emptyDraft(), fields: { [field]: input } }, stockCatalog)
      assert.deepEqual(compiled.errors, {}, `${field} ${preset.label}`)
      assert.equal(compiled.predicate.filters.length, 1, `${field} ${preset.label}`)
      stocks.validatePredicate(compiled.predicate, stockCatalog)
      if (spec.unit === 'fraction' && preset.min != null) assert.equal(compiled.predicate.filters[0].min, preset.min / 100)
    }
  }
})

test('a saved screen on a retired field still loads, applies and says it is retired', async () => {
  const predicate = { ...stocks.emptyPredicate(), filters: [{ field: 'momentum_3_1', min: 0.05 }, { field: 'rsi_14', max: 30 }] }
  const saved = await stocks.makeScreen('Old momentum', predicate, [...stocks.DEFAULT_COLUMNS, 'momentum_3_1', 'rsi_14'], { field: 'momentum_3_1', descending: true })
  const storage = { getItem: () => JSON.stringify({ schema_version: 1, screens: [saved], pins: [], active_id: null, tabs: [], active_tab: null }) }
  const workspace = await stocks.readWorkspace(storage, stockCatalog)
  assert.equal(workspace.screens[0].predicate.filters[0].field, 'momentum_3_1')
  const draft = stocks.toDraft(workspace.screens[0].predicate, stockCatalog)
  assert.equal(draft.fields.momentum_3_1.min, '5')
  assert.equal(stocks.filterLabel(predicate.filters[0], stockCatalog), '3-1 momentum: 5% to any')
  assert.equal(stocks.filterLabel(predicate.filters[1], stockCatalog), 'RSI (14): any to 30')
  const page = source('StockScreeningPage.tsx')
  assert.match(page, /\(retired\)/)
  assert.match(page, /This screen uses filters no longer in the panel/)
})

test('context fields format with their units and reasons; built-ins show them only when served', () => {
  assert.equal(stocks.formatValue(46.83, stockCatalog.fields.rsi_14), '46.8')
  assert.equal(stocks.formatValue(0.0217, stockCatalog.fields.atr_pct_14), '2.17%')
  assert.equal(stocks.formatValue(12, stockCatalog.fields.earnings_in_days), '12d')
  assert.equal(stocks.formatValue('LEANING_SHORT'), 'Leaning short')
  assert.equal(stocks.formatValue('NOT_IN_30_DAYS'), 'Not in 30 days')
  assert.equal(stocks.formatMarketCap(5.21e12), '$5.2T')
  assert.equal(stocks.formatMarketCap(45.3e9), '$45.3B')
  assert.equal(stocks.formatMarketCap(null), 'Unavailable')
  assert.equal(stocks.screeningLabel('vs_ema20', stockCatalog), '% from EMA20')
  assert.equal(stocks.screeningLabel('rsi_14', stockCatalog), 'RSI (14)')
  assert.equal(stocks.newComparisonReason('CONTEXT_COMPARISON_NOT_ENABLED'), 'New comparison is not enabled for rules on indicators, sector or earnings')
  const all = stocks.getBuiltInScreens(stockCatalog).find(screen => screen.id === 'all')
  assert.equal(all.unavailable, null)
  assert.deepEqual(all.columns, ['ticker', 'price', 'change', 'volume', 'relative_volume_20', 'rsi_14', 'from_high_52w', 'sector', 'earnings_window'])
  const withoutContext = { ...stockCatalog, fields: Object.fromEntries(Object.entries(stockCatalog.fields).filter(([key]) => !stockCatalog.context.fields.includes(key))) }
  const older = stocks.getBuiltInScreens(withoutContext).find(screen => screen.id === 'all')
  assert.equal(older.unavailable, null)
  assert.deepEqual(older.columns, ['ticker', 'price', 'change', 'volume', 'relative_volume_20'])
  const groups = stocks.screeningDetailFacts(fixture.stock_result.rows[0], stockCatalog).map(group => group.title)
  assert.deepEqual(groups, ['Snapshot', 'Trend and location', 'Momentum', 'Liquidity and risk', 'Indicators and range', 'Company and calendar'])
})

// ---- Options ---------------------------------------------------------------------------------------------------

test('every served option field is in one tab or retired; new presets validate; spot screens still load', () => {
  const inTabs = options.OPTION_FILTER_TABS.flatMap(tab => tab.fields)
  assert.equal(new Set(inTabs).size, inTabs.length)
  for (const field of Object.keys(optionCatalog.contract_filters)) {
    assert.ok(inTabs.includes(field) !== options.OPTION_RETIRED_FIELDS.includes(field), field)
  }
  for (const field of ['spread_fraction', 'iv_rank', 'iv_percentile']) {
    for (const preset of options.optionFilterPresets[field]) {
      const draft = options.togglePreset({}, field, preset)
      const ranges = options.chainFilterRanges(options.validateScreenQuery({ view: 'chain', ...draft }, optionCatalog), optionCatalog)
      assert.equal(ranges[0].field, field)
    }
  }
  assert.deepEqual(options.chainFilterRanges({ range_iv_rank_min: '80' }, optionCatalog), [{ field: 'iv_rank', minimum: 0.8 }])
  // A saved screen with the retired underlying-price bound keeps loading and applying it.
  const saved = { id: 'spot-screen', name: 'Spot', query: { view: 'chain', range_spot_min: '100' }, created_at: '2026-12-01T00:00:00Z', updated_at: '2026-12-01T00:00:00Z' }
  const library = options.readOptionsLibrary({ getItem: () => JSON.stringify({ schema_version: 1, screens: [saved] }) }, optionCatalog)
  assert.deepEqual(library.screens[0].query, saved.query)
  assert.ok(options.optionRuleLabels(saved.query, optionCatalog).some(label => label.startsWith('Underlying price: >= 100')))
  assert.deepEqual(options.chainFilterRanges(saved.query, optionCatalog), [{ field: 'spot', minimum: 100 }])
})

test('IV rank names the underlyings it covers; prior OI and spread are optional and default columns', () => {
  assert.deepEqual(optionCatalog.contract_filters.iv_rank.availability.underlyings, ['IWM', 'QQQ', 'SPY'])
  const defaults = options.visibleOptionsColumns('chain').map(column => column.key)
  assert.ok(defaults.includes('spread_fraction') && !defaults.includes('open_interest_previous'))
  for (const key of ['open_interest_previous', 'iv_rank', 'iv_percentile']) assert.ok(options.chainColumns.some(column => column.key === key && column.hiddenByDefault))
  assert.ok(options.optionColumnPresets('chain').Activity.includes('open_interest_previous'))
  const sections = options.optionContractDetailSections(fixture.option_chain.data.rows[0])
  const facts = Object.fromEntries(sections.flatMap(section => section.fields.map(field => [field.key, field.value])))
  assert.equal(facts.iv_rank, fixture.option_chain.data.rows[0].iv_rank)
  assert.equal(facts.open_interest_previous, fixture.option_chain.data.rows[0].open_interest_previous)
})

test('both screeners refresh only on demand; Apply applies at once except the first Apply of a new screen, which asks its name', () => {
  for (const file of ['StockScreeningPage.tsx', 'OptionsScreeningWorkspace.tsx', 'OptionsScreenLibrary.tsx', 'ScreenerFilterPanel.tsx']) {
    assert.doesNotMatch(source(file), /refetchInterval/, file)
  }
  const stockPage = source('StockScreeningPage.tsx')
  const apply = stockPage.slice(stockPage.indexOf('  function apply() {'), stockPage.indexOf('  function applyDraft() {'))
  assert.match(apply, /library\.fresh && !namePrompted[^\n]*setApplyMode\('NEW'\)[^\n]*setApplyOpen\(true\)/)
  const applyDraft = stockPage.slice(stockPage.indexOf('  function applyDraft() {'), stockPage.indexOf('  function openSave() {'))
  assert.doesNotMatch(applyDraft, /setApplyOpen/)
  assert.match(applyDraft, /setRequest/)
  const optionPage = source('OptionsScreeningWorkspace.tsx')
  const applyNow = optionPage.slice(optionPage.indexOf('  function applyNow() {'), optionPage.indexOf('  function applyDraftNow() {'))
  assert.match(applyNow, /isNew && !namePrompted\) \{ setApplyIntent\('NEW'\); setApplyOpen\(true\)/)
  const applyDraftNow = optionPage.slice(optionPage.indexOf('  function applyDraftNow() {'), optionPage.indexOf('  function optionRow('))
  assert.doesNotMatch(applyDraftNow, /setApplyOpen/)
  assert.match(applyDraftNow, /setParams\(next\)/)
  for (const file of ['StockScreeningPage.tsx', 'OptionsScreeningWorkspace.tsx']) assert.match(source(file), /<ScreenerFilterPanel/)
  assert.doesNotMatch(source('ScreenerFilterPanel.tsx'), /style=\{/)
})

// ---- render ----------------------------------------------------------------------------------------------------

const require = createRequire(import.meta.url)
const root = fileURLToPath(new URL('../src/', import.meta.url))
const answer = key => {
  const value = globalThis.__screenerQueries(key)
  return { data: value, isLoading: false, isFetching: false, isError: false, error: null, refetch: () => {} }
}
// The filter rail starts closed; rendering it open shows the panel (a false initial state reads as true here).
// The library hook (stubbed) normally applies the opened screen's columns; here the locked defaults become its columns.
const openState = initial => initial === false ? [true, () => {}]
  : initial === globalThis.__screenerDefaultColumns ? [globalThis.__screenerLibrary.builtIn.columns, () => {}] : React.useState(initial)
const stubs = {
  react: { ...React, useState: openState, useEffectEvent: callback => callback },
  '@tanstack/react-query': { useQuery: options => answer(options.queryKey), useQueryClient: () => ({ invalidateQueries: () => {} }) },
  'react-router-dom': {
    Link: ({ to, children, ...rest }) => React.createElement('a', { href: to, ...rest }, children),
    useSearchParams: () => [new URLSearchParams(globalThis.__screenerSearch ?? ''), () => {}],
    useLocation: () => ({ pathname: '/', search: '' }),
  },
  'lucide-react': new Proxy({}, { get: () => () => null }),
  '../layout/pageContext': { usePublishPageContext: () => {} },
  '../layout/PageChrome': { ColumnPicker: () => null },
  '../services/screening': {}, '../services/livePrices': {
    useLivePrices: () => ({ asOf: null, prices: new Map() }), useRunningSession: () => null, formatLiveTime: () => '', withLiveScreeningRow: row => row },
  '../services/api': { optionsDataTierLabel: () => 'Advanced', queryEligibleChain: () => null, getOptionDiscoveryCatalog: () => null },
  './useScreenLibrary': { useScreenLibrary: () => globalThis.__screenerLibrary },
  './ScreenLibrary': { default: () => null, Modal: () => null },
  './PatternWatchLink': { default: () => null },
  './optionsSinceOpen': { SinceOpenLabel: () => null },
}
const modules = new Map()
function compile(file) {
  if (modules.has(file)) return modules.get(file)
  const filename = path.join(root, file)
  const module = new Module(filename)
  module.filename = filename
  module.paths = Module._nodeModulePaths(path.dirname(filename))
  const local = { './screeningModel': 'pages/screeningModel.ts', './ScreenerFilterPanel': 'pages/ScreenerFilterPanel.tsx',
    './screenerFilterModel': 'pages/screenerFilterModel.ts', './optionsScreenLibrary': 'pages/optionsScreenLibrary.ts',
    './OptionsScreenLibrary.tsx': 'pages/OptionsScreenLibrary.tsx', './optionsAlertPresentation': 'pages/optionsAlertPresentation.ts', './useTabFit': 'pages/useTabFit.ts', './TabMeasure': 'pages/TabMeasure.tsx' }
  module.require = specifier => specifier.endsWith('.css') ? {} : local[specifier] ? compile(local[specifier])
    : Object.hasOwn(stubs, specifier) ? stubs[specifier] : require(specifier)
  module._compile(ts.transpileModule(readFileSync(filename, 'utf8'), {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022, jsx: ts.JsxEmit.ReactJSX },
  }).outputText, filename)
  modules.set(file, module.exports)
  return module.exports
}
globalThis.matchMedia ??= () => ({ matches: false, addEventListener() {}, removeEventListener() {} })
globalThis.window ??= { location: { host: 'preview', search: '' }, addEventListener() {}, removeEventListener() {} }

test('the Stocks Screener renders the tabbed panel, context columns with reasons and sortable headers', () => {
  const model = compile('pages/screeningModel.ts')
  const builtIn = model.getBuiltInScreens(stockCatalog).find(screen => screen.id === 'all')
  globalThis.__screenerDefaultColumns = model.DEFAULT_COLUMNS
  globalThis.__screenerLibrary = { workspace: { active_tab: null }, active: null, builtIn, baseline: builtIn?.predicate || model.emptyPredicate(), fresh: false, freshId: 0, ready: true, writable: true, error: '', recovered: false, busy: false, discardDraft() {}, save: async () => true }
  globalThis.__screenerQueries = key => key[0] === 'screening-catalog' ? stockCatalog : key[0] === 'screening-query' ? fixture.stock_result : undefined
  const Page = compile('pages/StockScreeningPage.tsx').default
  const html = renderToStaticMarkup(React.createElement(Page))
  for (const text of ['>Descriptive<', '>Earnings<', '>Advanced<', 'How to read this page', 'Under $10', 'Relative volume (20d)', 'Custom',
    'class="sw-primary sf-idle" disabled=""', 'aria-label="Filter categories"', 'data-field="sector"', 'data-field="market_cap"']) assert.ok(html.includes(text), text)
  // All equities as opened: nothing to save, reset or clear.
  for (const text of ['Save as new', '>Reset<', '>Clear<']) assert.ok(!html.includes(text), text)
  for (const text of ['>Volatility<', 'Company &amp; calendar', 'Not available yet']) assert.ok(!html.includes(text), text)
  // The opened panel is on its first tab; the retired fields are not offered.
  assert.ok(!html.includes('data-field="momentum_3_1"') && !html.includes('data-field="realized_volatility_21"'))
  // Rows: AAPL with its context, SPY as a fund (no sector / earnings), a stock without a date in the covered window.
  assert.ok(html.includes('RSI (14)') && html.includes('IT - Semiconductors &amp; Hardware'))
  assert.ok(html.includes('n/a (fund)'), 'a fund says why it has no sector or earnings')
  assert.ok(html.includes('Not in 30 days'))
  assert.match(html, /class="sf-sort-header"[^>]*>Stock/)
  assert.ok(html.includes('aria-sort="ascending"'), 'ticker is the current sort')
  assert.ok(html.includes('(context)'), 'publication details count the context fields')
})

test('the Options Screener renders IV rank coverage, prior OI, spread and the reasons for missing values', () => {
  globalThis.__screenerSearch = 'view=chain&columns=underlying,contract,calendar_dte,model_mark,spread_fraction,day_volume,open_interest,open_interest_previous,open_interest_change,iv_rank,local_iv'
  globalThis.__screenerQueries = key => key[1] === 'discovery-catalog' ? optionCatalog : key[1] === 'eligible-chain' ? fixture.option_chain : undefined
  const Page = compile('pages/OptionsScreeningWorkspace.tsx').default
  let html = renderToStaticMarkup(React.createElement(Page))
  for (const text of ['>Contract<', 'Moneyness', '>Activity<', 'OI change', '>Greeks<', 'How to read this page', 'class="sw-primary sf-idle" disabled=""',
    'Prior OI', 'Spread %', 'IV rank']) assert.ok(html.includes(text), text)
  // Dec 6 (user): the header shows the data time, and the OI-change gap is internal for now.
  for (const text of ['Contracts as of', 'OI change not computed for']) assert.ok(!html.includes(text), text)
  assert.ok(!html.includes('>Advanced<') && !html.includes('>Volatility<'), 'Advanced is now Greeks and Volatility is in Activity')
  assert.ok(html.includes('No IV history'), 'a non-index underlying says why it has no IV rank')
  assert.ok(html.includes('No prior OI'), 'a contract outside the previous capture says so')
  assert.ok(html.includes('No IV (below arbitrage bound)'), 'a rejected IV says why')
  assert.match(html, /aria-sort="descending"[^>]*><button type="button" class="sf-sort-header"/)
  // The Volatility tab names the covered underlyings; with none, IV rank is greyed with the reason.
  const tabs = compile('pages/OptionsScreeningWorkspace.tsx')
  assert.ok(tabs)
  globalThis.__screenerSearch = 'view=chain'
  const noHistory = structuredClone(optionCatalog)
  for (const key of ['iv_rank', 'iv_percentile']) noHistory.contract_filters[key].availability = { underlyings: [], lookback_sessions: 252, source: 'index-volatility-v1', reason: 'IV_HISTORY_NOT_AVAILABLE' }
  globalThis.__screenerQueries = key => key[1] === 'discovery-catalog' ? noHistory : key[1] === 'eligible-chain' ? fixture.option_chain : undefined
  html = renderToStaticMarkup(React.createElement(Page))
  assert.ok(html.includes('Expiry') && html.includes('0DTE'), 'the panel opens on Expiry')
})

test('the shared panel greys IV rank with its reason and searches across tabs', () => {
  const { FilterRow, ScreenerFilterPanel } = compile('pages/ScreenerFilterPanel.tsx')
  const row = React.createElement(FilterRow, { field: 'iv_rank', label: 'IV rank', unit: '%', active: false, disabled: 'Needs 252 sessions of IV history; no tracked underlying has it yet.', presets: [{ label: 'High 50%+', min: 50 }] })
  const html = renderToStaticMarkup(React.createElement(ScreenerFilterPanel, { tabs: [{ key: 'volatility', label: 'Volatility', count: 1 }], activeTab: 'volatility', onTab() {}, search: '', onSearch() {},
    onClose() {}, activeCount: 1, footer: { onApply() {}, applyState: 'APPLY_CHANGES', onClear() {} } }, row))
  assert.ok(html.includes('Needs 252 sessions of IV history'))
  assert.ok(!html.includes('High 50%+'), 'a greyed filter offers no choices')
  assert.ok(html.includes('aria-disabled="true"') && html.includes('Apply changes') && html.includes('class="sf-count">1<'))
  const custom = renderToStaticMarkup(React.createElement(FilterRow, { field: 'price', label: 'Price', active: true, presets: [{ label: '$10-50', min: 10, max: 50 }],
    presetOn: preset => preset.min === 10, range: { id: 'price-min', min: '12', max: '', onMin() {}, onMax() {} } }))
  assert.match(custom, /<details class="sf-custom" open="">/)
  assert.ok(custom.includes('Custom (set)'))
})

// ---- Dec 6 second pass (user): tab layout, built-in vs saved vs new screens --------------------------------------

test('stock tabs: sector and market cap in Descriptive, RSI / ADX / ATR in Advanced, Earnings on its own, no Volatility tab', () => {
  const tab = key => filters.STOCK_FILTER_TABS.find(item => item.key === key)
  assert.deepEqual(filters.STOCK_FILTER_TABS.map(item => item.label), ['Descriptive', 'Trend', 'Momentum', 'Setups', 'Earnings', 'Advanced'])
  for (const field of ['sector', 'market_cap', 'instrument_type', 'price']) assert.ok(tab('descriptive').fields.includes(field), field)
  assert.deepEqual(tab('advanced').fields, ['rsi_14', 'adx_14', 'atr_pct_14', 'gap', 'hourly'])
  assert.deepEqual(tab('earnings').fields, ['earnings_window', 'earnings_in_days'])
  assert.ok(tab('momentum').fields.includes('momentum_6_1'))
  const spec = stockCatalog.fields.momentum_6_1
  for (const preset of filters.STOCK_FILTER_PRESETS.momentum_6_1) {
    const compiled = stocks.compileDraft({ ...stocks.emptyDraft(), fields: { momentum_6_1: { ...filters.toggleRangePreset('', '', preset), values: [] } } }, stockCatalog)
    assert.deepEqual(compiled.errors, {}, preset.label)
    assert.equal(spec.unit, 'fraction')
  }
})

test('option tabs: Option mark in Contract, IV in Activity, Greeks holds delta and gamma separately', () => {
  const tab = key => options.OPTION_FILTER_TABS.find(item => item.key === key)
  assert.deepEqual(options.OPTION_FILTER_TABS.map(item => item.label), ['Contract', 'Expiry', 'Moneyness', 'Activity', 'OI change', 'Greeks'])
  assert.deepEqual(tab('contract').fields, ['type', 'underlyer', 'model_mark'])
  for (const field of ['local_iv', 'iv_rank', 'iv_percentile', 'spread_fraction']) assert.ok(tab('activity').fields.includes(field), field)
  assert.deepEqual(tab('greeks').fields, ['absolute_delta', 'local_gamma', 'local_theta_per_day', 'local_vega_per_vol_point'])
  assert.ok(options.optionFilterGroups.Contract.includes('model_mark') && !options.optionFilterGroups.Contract.includes('type'))
  // The new-screen flag is page state, never a filter: it neither validates as one nor reaches the chain query.
  assert.deepEqual(options.independentScreenQuery(new URLSearchParams('view=chain&new=1&range_day_volume_min=10'), optionCatalog),
    options.independentScreenQuery(new URLSearchParams('view=chain&range_day_volume_min=10'), optionCatalog))
})

test('stock library: built-ins change for the session only, a new screen gets its own tab, only saved and new screens ask before leaving', () => {
  const hook = source('useScreenLibrary.ts')
  assert.match(hook, /const guarded = dirty && \(!!active \|\| fresh\)/)
  assert.match(hook, /function guard\(action: \(\) => void\) \{ if \(guarded\) setPending/)
  for (const effect of ['beforeunload', 'popstate']) {
    const at = hook.indexOf(effect === 'beforeunload' ? 'const beforeUnload' : 'const originalIndex')
    assert.match(hook.slice(hook.lastIndexOf('useEffect(() => {', at), at), /if \(!guarded\) return/, effect)
  }
  const start = hook.slice(hook.indexOf('  function startNewScreen('), hook.indexOf('  function template('))
  assert.match(start, /setFresh\(true\)/)
  assert.doesNotMatch(start, /openScreenTab|commit\(/, 'a new screen does not replace or rewrite the opened tab')
  const save = hook.slice(hook.indexOf('  async function save('), hook.indexOf('  async function finishPending('))
  assert.match(save, /copy \? undefined : active/, 'only a saved screen is ever updated in place')
  const page = source('StockScreeningPage.tsx')
  assert.match(page, /library\.save\(applyMode === 'UPDATE' \? library\.active!\.name : applyName, applyMode !== 'UPDATE'\)/)
  assert.doesNotMatch(page, /APPLY_ONLY/, 'Save no longer doubles as Apply')
  const tabs = source('ScreenLibrary.tsx')
  assert.match(tabs, /library\.fresh && <span><button type="button" role="tab" className="sw-pin-name sw-tab-new"/)
})

test('options library: same rules - built-ins never saved over or guarded, New screen opens ?new=1, saves land in My saved screens', () => {
  const library = source('OptionsScreenLibrary.tsx')
  assert.match(library, /const guarded = dirty && \(!!active \|\| isNew\)/)
  assert.match(library, /function select\(next: Record<string, string>\) \{ if \(guarded\) setPending/)
  assert.match(library, /select\(\{ view: 'chain', new: String\(Date\.now\(\)\) \}\)/)
  const applyDraft = library.slice(library.indexOf('  function applyDraft(nameOverride'), library.indexOf('  const selectedName'))
  assert.match(applyDraft, /mode === 'UPDATE' \? active : undefined/)
  assert.match(applyDraft, /next\.set\('screen', saved\.id\)/)
  assert.doesNotMatch(applyDraft, /'builtin'|'new'/, 'a saved screen opens as itself, not as the built-in or new tab')
  assert.doesNotMatch(library, /APPLY_ONLY/)
})

test('the panel footer: Apply changes -> Applied -> idle Apply, and Save / Reset / Clear only when they do something', () => {
  const { ScreenerFilterPanel } = compile('pages/ScreenerFilterPanel.tsx')
  const render = footer => renderToStaticMarkup(React.createElement(ScreenerFilterPanel, { tabs: [], activeTab: '', onTab() {}, search: '', onSearch() {}, onClose() {}, activeCount: 0,
    footer: { onApply() {}, onSave() {}, ...footer } }, null))
  assert.match(render({ applyState: 'APPLIED', saveLabel: 'Save' }), /class="sw-primary sf-applied" disabled="" [^>]*>.*Applied<\/button>/)
  assert.match(render({ applyState: 'IDLE' }), /class="sw-primary sf-idle" disabled="" [^>]*>Apply<\/button><\/div><\/footer>/)
  const changes = render({ applyState: 'APPLY_CHANGES', saveLabel: 'Save as new', onReset() {}, onClear() {} })
  assert.ok(changes.includes('Apply changes') && changes.includes('Save as new') && changes.includes('Reset') && changes.includes('Clear'))
  const css = readFileSync(new URL('../src/pages/ScreenerFilterPanel.css', import.meta.url), 'utf8')
  assert.match(css, /button\.sf-applied:disabled \{ opacity: 1;/)
  assert.match(css, /\.sw-primary:not\(:disabled\):hover \{ background: var\(--tm-accent\);/, 'hover keeps the accent instead of the grey surface')
})

test('footerState: one rule for built-in, saved and new screens on both pages', () => {
  const state = (kind, draftChanged, appliedChanged, hasFilters = true) => filters.footerState({ kind, draftChanged, appliedChanged, hasFilters })
  // As opened (or just saved): idle Apply, nothing else - except a new screen, which can always be saved.
  assert.deepEqual(state('SAVED', false, false), { apply: 'IDLE', save: null, reset: false, clear: false })
  assert.deepEqual(state('BUILTIN', false, false), { apply: 'IDLE', save: null, reset: false, clear: false })
  assert.deepEqual(state('NEW', false, false, false), { apply: 'IDLE', save: 'Save', reset: false, clear: false })
  // Draft edits: Apply changes; a built-in is never saved over.
  assert.deepEqual(state('BUILTIN', true, false), { apply: 'APPLY_CHANGES', save: 'Save as new', reset: true, clear: true })
  assert.deepEqual(state('SAVED', true, false), { apply: 'APPLY_CHANGES', save: 'Save', reset: true, clear: true })
  // Applied but not saved: Applied, and Save stays (a new screen applied without saving keeps Save).
  assert.deepEqual(state('NEW', false, true), { apply: 'APPLIED', save: 'Save', reset: false, clear: true })
  assert.deepEqual(state('SAVED', false, true), { apply: 'APPLIED', save: 'Save', reset: true, clear: true })
  for (const page of ['StockScreeningPage.tsx', 'OptionsScreeningWorkspace.tsx']) {
    const code = source(page)
    assert.match(code, /footerState\(\{ kind: /, page)
    assert.match(code, /applyState: footer\.apply/, page)
    assert.match(code, /saveLabel: footer\.save/, page)
    assert.match(code, /onReset: footer\.reset/, page)
    assert.match(code, /onClear: footer\.clear \?/, page)
  }
  // Options: switching or saving a screen keeps the panel open and loads that screen's filters into the draft.
  assert.match(source('OptionsScreeningWorkspace.tsx'), /onLoaded=\{next => \{ setDraft\(filterFields\(next\)\); setSearch\(''\) \}\}/)
  // Each new screen asks its name again.
  assert.match(source('StockScreeningPage.tsx'), /useEffect\(\(\) => \{ setNamePrompted\(false\) \}, \[library\.freshId\]\)/)
  assert.match(source('OptionsScreeningWorkspace.tsx'), /useEffect\(\(\) => \{ setNamePrompted\(false\); setNewName\(''\) \}, \[params\.get\('new'\)\]\)/)
})

test('a new screen opened after a saved one never offers Update on that saved screen (stocks and options)', () => {
  const hook = source('useScreenLibrary.ts')
  assert.match(hook, /const active = fresh \? undefined : workspace\.screens\.find\(screen => screen\.id === workspace\.active_id\)/)
  assert.match(hook, /const wasActive = !fresh && current\.current\.active_id === id/, 'deleting the earlier saved screen keeps the new screen open')
  const page = source('StockScreeningPage.tsx')
  assert.match(page, /\{library\.active \? <fieldset className="sw-apply-options">/, 'Update / Save as new only with an opened saved screen')
  const library = source('OptionsScreenLibrary.tsx')
  assert.match(library, /const isNew = !active && !!params\.get\('new'\)/)
  assert.match(library, /\{active \? <fieldset className="sw-apply-options">/)
})

test('live screening: the page says which fields are live and as of when, and shows the values the filter used', () => {
  const live = { version: 'screening_live_1m_v1', status: 'LIVE', fields: ['price', 'change', 'volume'], session: '2026-12-04', base_session: '2026-12-03', as_of: '2026-12-04T18:00:00+00:00', covered: 147, total: 147 }
  const notice = stocks.liveNotice(live, () => '1:00 PM')
  assert.equal(notice.tone, 'live')
  assert.match(notice.text, /price, % change and volume as of 1:00 PM ET .*147\/147.*every other field is from the 2026-12-03 close/)
  assert.equal(stocks.liveNotice({ ...live, status: 'NO_LIVE_BARS' }, () => '').tone, 'warn')
  assert.equal(stocks.liveNotice({ ...live, status: 'SESSION_CLOSED' }, () => ''), null)
  assert.equal(stocks.liveNotice(undefined, () => ''), null)
  assert.equal(filters.missingLabel('LIVE_BAR_NOT_YET'), 'No trade yet')
  assert.match(stocks.newComparisonReason('LIVE_COMPARISON_NOT_ENABLED'), /live price, change or volume/)
  const page = source('StockScreeningPage.tsx')
  assert.match(page, /storedResult\.generation\.live\?\.status !== 'LIVE'/, 'no quote repaint over live answers')
  assert.match(page, /price: isLive \? 'Price \(live\)' : 'Close'/)
})

test('saved screen names are unique on each page (trimmed, case-insensitive) everywhere a name is set', () => {
  const screens = [{ id: '1', name: 'Dup A' }, { id: '2', name: 'Momentum' }]
  assert.ok(filters.nameTaken(' dup a ', screens))
  assert.ok(!filters.nameTaken('Dup A', screens, '1'), 'the screen being updated or renamed keeps its own name')
  assert.ok(!filters.nameTaken('Dup B', screens) && !filters.nameTaken('  ', screens))
  assert.match(filters.nameTakenMessage(' Dup A '), /"Dup A" already exists/)
  const hook = source('useScreenLibrary.ts')
  for (const check of [/if \(nameTaken\(name, current\.current\.screens, copy \? undefined : active\?\.id\)\)/, /if \(nameTaken\(name, current\.current\.screens, id\)\)/, /if \(nameTaken\(name, current\.current\.screens\)\) \{ setError/]) assert.match(hook, check)
  const page = source('StockScreeningPage.tsx')
  assert.match(page, /const applyNameTaken = applyMode !== 'UPDATE' && nameTaken\(applyName, library\.workspace\.screens\)/)
  assert.match(page, /disabled=\{library\.busy \|\| applyNameTaken\} onClick=\{applyWithoutSaving\}/)
  const library = source('OptionsScreenLibrary.tsx')
  assert.match(library, /if \(mode !== 'UPDATE' && nameTaken\(screenName, library\.screens\)\)/)
  assert.match(library, /const namingTaken = !!naming && naming\.action !== 'UPDATE' && nameTaken\(name, library\.screens, naming\.action === 'RENAME' \? naming\.screen\?\.id : undefined\)/)
  assert.match(library, /while \(nameTaken\(screenName, taken\)\)/, 'imports get a number instead of a duplicate')
})

test('a new screen named at Apply without saving keeps the name on its tab and Save uses it without asking', async () => {
  const page = source('StockScreeningPage.tsx')
  assert.match(page, /library\.setFreshName\(applyName\.trim\(\)\)/)
  assert.match(page, /if \(library\.fresh && library\.freshName && !nameTaken\(library\.freshName, library\.workspace\.screens\)\) \{ void library\.save\(library\.freshName, true\); return \}/)
  assert.match(source('ScreenLibrary.tsx'), /\{library\.freshName \|\| 'New screen'\}\{library\.dirty \? ' \*' : ''\}/)
  const workspace = source('OptionsScreeningWorkspace.tsx')
  assert.match(workspace, /setApplyIntent\(isNew && newName \? 'QUICK' : 'SAVE'\)/)
  assert.match(workspace, /onApplyOnly=\{name => \{ setNewName\(name\);/)
  assert.match(source('OptionsScreenLibrary.tsx'), /if \(applyIntent === 'QUICK' && newName && !nameTaken\(newName, library\.screens\)\) \{ applyDraft\(newName, 'SAVE_NEW'\); return \}/)
  // Imported stock screens never duplicate a name.
  const merged = stocks.mergeDefinitions({ ...stocks.emptyWorkspace(), screens: [{ id: 'x', name: 'Dup A' }] }, [{ id: 'y', name: 'dup a' }], 'COPY')
  assert.deepEqual(merged.screens.map(screen => screen.name), ['Dup A', 'dup a (2)'])
})

test('one refresh (the header) and the same results layout on both screeners: matches, chips, table, "1-100 of N" pager', () => {
  assert.doesNotMatch(source('StockScreeningPage.tsx'), /Refresh published facts/)
  assert.doesNotMatch(source('OptionsScreeningWorkspace.tsx'), /Refresh stored contracts|Delayed contract observations|os-screen-purpose/)
  assert.match(source('StockScreeningPage.tsx'), /: '0 results'\}<\/span>/, 'no date after "of N"')
  const results = source('OptionsScreenLibrary.tsx')
  assert.match(results, /\{data && !resultsOnly && <details className="os-chain-coverage">/)
  assert.match(results, /\{resultsOnly \? <footer className="sw-pager"><span>\{rows\.length \? `\$\{offset \+ 1\}-\$\{offset \+ rows\.length\} of /)
  assert.match(source('OptionsScreeningWorkspace.tsx'), /<strong>\{total == null \? '\.\.\.' : total\.toLocaleString\('en-US'\)\} matches<\/strong>/)
  assert.match(readFileSync(new URL('../src/pages/OptionsScreenerPage.css', import.meta.url), 'utf8'), /\.options-screening-workspace \.sw-results \{ display: flex; flex-direction: column; height: calc\(100dvh - 190px\)/)
})

test('the built-in screen note says only when the screen limit cut the list, in plain words', () => {
  const results = source('OptionsScreenLibrary.tsx')
  assert.match(results, /data\.screen\.shown < data\.screen\.matched \|\| data\.screen\.untiered_underlyings\.length > 0\) && <p role="status" className="os-screen-note">/)
  assert.match(results, /`This screen shows its top \$\{data\.screen\.shown\} of /)
  assert.doesNotMatch(results, /no tier assigned/)
})

test('volume and day premium read as K / M / B; the exact amount stays on hover', () => {
  assert.equal(filters.formatCompactNumber(950), '950')
  assert.equal(filters.formatCompactNumber(12_345), '12.3K')
  assert.equal(filters.formatCompactNumber(45_612_000), '45.6M')
  assert.equal(filters.formatCompactNumber(1_230_000_000, '$'), '$1.2B')
  assert.equal(filters.formatCompactNumber(-2_500_000, '$'), '-$2.5M')
  assert.equal(filters.formatCompactNumber(null), 'Unavailable')
  assert.match(source('StockScreeningPage.tsx'), /key === 'volume' \? formatCompactNumber\(row\.values\[key\]\) : key === 'dollar_volume_20' \? formatCompactNumber\(row\.values\[key\], '\$'\)/)
  assert.match(source('OptionsScreenLibrary.tsx'), /if \(key === 'day_premium'\) return <span title=\{optionAlertMoney\(value\)\}>\{formatCompactNumber\(Number\(value\), '\$'\)\}/)
})

test('Options export: CSV of the displayed contracts from the toolbar (no Save icon, no JSON at the pager)', () => {
  const csv = options.optionsChainCsv([
    { contract_ticker: 'O:SPY261204C00600000', underlying: 'SPY', contract_type: 'CALL', strike: 600, expiration_date: '2026-12-04', bid: 1.1, ask: 1.2, local_delta: -0.25, quality_flags: ['A', 'B'], day_premium: null },
    { contract_ticker: '=HYPERLINK("x")', underlying: 'QQQ', contract_type: 'PUT', strike: 500, expiration_date: '2026-12-05', bid: null, ask: 2, local_delta: 0.5, quality_flags: [], day_premium: 1500 },
  ], ['contract', 'bid_ask', 'local_delta', 'quality_flags', 'day_premium', 'underlying'], '2026-12-04')
  const lines = csv.split('\r\n')
  assert.equal(lines[0], '"session","contract_ticker","underlying","contract_type","strike","expiration_date","bid","ask","local_delta","quality_flags","day_premium"')
  assert.equal(lines[1], '"2026-12-04","O:SPY261204C00600000","SPY","CALL","600","2026-12-04","1.1","1.2","-0.25","A / B",""')
  assert.ok(lines[2].startsWith('"2026-12-04","\'=HYPERLINK(""x"")","QQQ"'), 'formula text is neutralised, numbers are not')
  const library = source('OptionsScreenLibrary.tsx')
  assert.doesNotMatch(library, /aria-label="Save as new screen"/)
  assert.doesNotMatch(library, /eligible-option-chain\.json/)
  assert.match(library, /optionsChainCsv\(rows as unknown as Record<string, unknown>\[\], columns\.map\(column => column\.key\), exportSession\), `options-screen-\$\{exportSession \|\| 'latest'\}-page-\$\{offset \/ 100 \+ 1\}\.csv`, 'text\/csv;charset=utf-8'\)/)
  const workspace = source('OptionsScreeningWorkspace.tsx')
  assert.match(workspace, /tools=\{<button type="button" className="sw-icon" title="Export displayed contracts \(CSV\)"[^>]*disabled=\{!exportRows\} onClick=\{\(\) => exportRows\?\.\(\)\}><Download size=\{16\} \/><\/button>\}/)
  assert.match(workspace, /resultsOnly onTotal=\{setTotal\} onExport=\{onExport\} \/>/)
})

test('open-screen tabs fill the toolbar before "More" (both pages)', () => {
  assert.equal(filters.fitTabCount(800, [150, 150, 150], 98, 4), 3, 'all fit: no More')
  assert.equal(filters.fitTabCount(500, [150, 150, 150, 150], 98, 4), 2, 'two fit beside More')
  assert.equal(filters.fitTabCount(100, [150, 150], 98, 4), 1, 'the open screen keeps a tab')
  assert.equal(filters.fitTabCount(100, [], 98, 4), 0)
  assert.equal(filters.fitTabCount(460, [100, 100, 100, 100, 180], 98, 4, 4), 2, 'the open tab (180) takes the last place, so only two fit')
  assert.match(source('OptionsScreenLibrary.tsx'), /const shown = tabs\.slice\(0, useTabFit\(tabStrip, tabs\.map\(item => item\.name\), 3, tabs\.findIndex\(item => item\.key === activeKey\)\)\)/)
  assert.match(source('ScreenLibrary.tsx'), /const shown = tabs\.slice\(0, useTabFit\(tabStrip, tabs\.map\(screen => screen\.name\), 4, tabs\.findIndex\(screen => screen\.key === library\.workspace\.active_tab\)\)\)/)
  for (const page of ['OptionsScreenLibrary.tsx', 'ScreenLibrary.tsx']) assert.match(source(page), /<nav ref=\{tabStrip\} className="sw-desktop-pins"[\s\S]*?<span key=\{(item|screen)\.key\} data-fit-tab>/, page)
})
