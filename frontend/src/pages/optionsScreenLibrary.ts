import type { EligibleChainRow, OptionDiscoveryCatalog, OptionScreenDefinitionSummary, OptionScreenOverrides } from '../services/api'

export const OPTIONS_LIBRARY_KEY = 'options-screen-library-v1'

/** Dec 6 (user, screener rebuild): the shared filter panel's tabs on the Options Screener. */
export type OptionFilterTab = { key: string; label: string; fields: string[] }
// ---- Options --------------------------------------------------------------------------------------------------

export const OPTION_FILTER_TABS: OptionFilterTab[] = [
  // Dec 6 (user, second pass): Option mark joins Contract, Volatility joins Activity, Advanced becomes Greeks (delta and
  // gamma side by side).
  { key: 'contract', label: 'Contract', fields: ['type', 'underlyer', 'model_mark'] },
  { key: 'expiry', label: 'Expiry', fields: ['calendar_dte'] },
  { key: 'moneyness', label: 'Moneyness', fields: ['otm_fraction'] },
  { key: 'activity', label: 'Activity', fields: ['day_volume', 'open_interest', 'volume_open_interest_ratio', 'day_premium', 'spread_fraction', 'local_iv', 'iv_rank', 'iv_percentile'] },
  { key: 'oi', label: 'OI change', fields: ['open_interest_change', 'open_interest_change_fraction'] },
  { key: 'greeks', label: 'Greeks', fields: ['absolute_delta', 'local_gamma', 'local_theta_per_day', 'local_vega_per_vol_point'] },
]

/** Removed from the Options panel (Dec 6 review): the Underlying selector covers it; saved screens keep the bound. */
export const OPTION_RETIRED_FIELDS = ['spot'] as const

export type OptionsView = 'contracts' | 'packages' | 'chain'
export type OptionsColumn = { key: string; label: string; locked?: boolean; group?: string; hiddenByDefault?: boolean; tip?: string }
export const contractColumns: OptionsColumn[] = [
  { key: 'underlying', label: 'Ticker', locked: true }, { key: 'contract', label: 'Contract', locked: true },
  { key: 'calendar_dte', label: 'DTE' }, { key: 'spot', label: 'Stock' }, { key: 'otm_fraction', label: 'OTM %' },
  { key: 'mark', label: 'Mark' }, { key: 'mark_change_fraction', label: 'Change %' },
  { key: 'day_volume', label: 'Volume' }, { key: 'open_interest', label: 'OI' },
  { key: 'open_interest_change', label: 'OI change' }, { key: 'open_interest_change_fraction', label: 'OI change %' }, { key: 'volume_open_interest_ratio', label: 'Vol / OI' },
  { key: 'premium_activity', label: 'Premium activity' }, { key: 'local_iv', label: 'IV' },
  { key: 'iv_change', label: 'IV change' }, { key: 'local_delta', label: 'Delta' }, { key: 'local_gamma', label: 'Gamma' },
  { key: 'strategy_names', label: 'Detected by' },
  { key: 'board_position', label: 'Board' }, { key: 'market_data_time', label: 'Source (ET)' },
]
export const packageColumns: OptionsColumn[] = [
  { key: 'underlying', label: 'Ticker', locked: true }, { key: 'structure_type', label: 'Structure', locked: true },
  { key: 'legs', label: 'Ordered legs', locked: true }, { key: 'calendar_dte', label: 'DTE' },
  { key: 'net_premium', label: 'Credit / debit' }, { key: 'capital_at_risk', label: 'Capital at risk' },
  { key: 'collateral_required', label: 'Collateral' }, { key: 'maximum_profit', label: 'Max expiration profit' },
  { key: 'maximum_loss', label: 'Max expiration loss' }, { key: 'breakevens', label: 'Breakevens' },
  { key: 'structure_risk_class', label: 'Risk class' }, { key: 'display_name', label: 'Model' },
  { key: 'market_data_time', label: 'Source (ET)' }, { key: 'eligibility', label: 'Eligibility' },
]
// Dec 6 (user, screener rebuild): default columns are the contract, price, spread, activity and IV; the source time moves
// to the banner above the table and the underlying spot to an optional column.
export const chainColumns: OptionsColumn[] = [
  { key: 'underlying', label: 'Ticker', group: 'Contract', locked: true },
  { key: 'contract', label: 'Contract', group: 'Contract', locked: true },
  { key: 'calendar_dte', label: 'DTE', group: 'Contract', tip: 'Calendar days to expiry at the retained source time.' },
  { key: 'otm_fraction', label: '% OTM', group: 'Price & activity', tip: 'Signed distance from spot to strike; negative means in the money.' },
  { key: 'model_mark', label: 'Option price / share', group: 'Price & activity', tip: 'Retained model mark in USD per share, not a current quote, last trade or fill.' },
  { key: 'spread_fraction', label: 'Spread %', group: 'Price & activity', tip: 'Ask minus bid as a share of the midpoint of the retained quote. Unavailable without a two-sided quote.' },
  { key: 'day_volume', label: 'Volume', group: 'Price & activity', tip: 'Contract day volume in the retained snapshot.' },
  { key: 'open_interest', label: 'OI', group: 'Price & activity', tip: 'Snapshot open interest: the previous settlement, not intraday position changes.' },
  { key: 'open_interest_previous', label: 'Prior OI', group: 'Price & activity', hiddenByDefault: true, tip: "The previous session's open interest for this contract, from the previous close capture. Empty when the contract was not in that capture; its OI change is then not computed." },
  { key: 'open_interest_change', label: 'OI change', group: 'Price & activity', hiddenByDefault: true, tip: "Open interest minus the previous session's. Open interest is the prior settlement, so this is what was opened or closed during the previous session. Unavailable when the comparison is not served or the contract has no previous value." },
  { key: 'open_interest_change_fraction', label: 'OI change %', group: 'Price & activity', hiddenByDefault: true, tip: "OI change as a share of the previous session's open interest. Unavailable when that was zero or missing." },
  { key: 'volume_open_interest_ratio', label: 'Volume / OI', group: 'Price & activity', tip: 'Unavailable when snapshot open interest is zero or missing.' },
  { key: 'day_premium', label: 'Day premium', group: 'Price & activity', tip: 'Day volume x option price x 100 (USD).' },
  { key: 'local_iv', label: 'IV', group: 'Greeks & volatility', tip: 'Retained local model implied volatility, displayed as a percentage.' },
  { key: 'iv_rank', label: 'IV rank', group: 'Greeks & volatility', hiddenByDefault: true, tip: "The underlying's 30-day at-the-money IV between its 252-session low (0%) and high (100%). SPY, QQQ and IWM only until the IV history covers the other underlyings." },
  { key: 'iv_percentile', label: 'IV percentile', group: 'Greeks & volatility', hiddenByDefault: true, tip: "Share of the underlying's last 252 sessions with a lower 30-day IV. Same coverage as IV rank." },
  { key: 'local_delta', label: 'Delta', group: 'Greeks & volatility', hiddenByDefault: true, tip: 'Signed local model delta, not a calibrated probability.' },
  { key: 'absolute_delta', label: 'Absolute delta', group: 'Greeks & volatility', hiddenByDefault: true },
  { key: 'local_gamma', label: 'Gamma', group: 'Greeks & volatility', hiddenByDefault: true },
  { key: 'local_theta_per_day', label: 'Theta / day', group: 'Greeks & volatility', hiddenByDefault: true, tip: 'USD per share per day.' },
  { key: 'local_vega_per_vol_point', label: 'Vega / vol point', group: 'Greeks & volatility', hiddenByDefault: true, tip: 'USD per share per volatility percentage point.' },
  { key: 'local_rho_per_rate_point', label: 'Rho / rate point', group: 'Greeks & volatility', hiddenByDefault: true, tip: 'USD per share per interest-rate percentage point.' },
  { key: 'provider_iv', label: 'Provider IV', group: 'Greeks & volatility', hiddenByDefault: true, tip: "The data provider's implied volatility, shown beside ours (IV)." },
  { key: 'spot', label: 'Stock at source', group: 'Price & activity', hiddenByDefault: true, tip: 'Underlying spot in the retained snapshot, not a live price.' },
  { key: 'bid_ask', label: 'Bid / ask', group: 'Price & activity', hiddenByDefault: true, tip: 'Retained quotes only; unavailable quotes are not inferred from model marks.' },
  { key: 'market_data_time', label: 'Source (ET)', group: 'Evidence', hiddenByDefault: true, tip: 'Market time of the retained snapshot; the banner above the table gives the newest.' },
  { key: 'coverage_source', label: 'Coverage', group: 'Evidence', hiddenByDefault: true, tip: 'BREADTH: the chain snapshot (not streamed, no detector evaluation). Empty: a streamed contract published by the Options window.' },
  { key: 'mark_market_data_time', label: 'Option price time (ET)', group: 'Evidence', hiddenByDefault: true },
  { key: 'mark_source', label: 'Option price basis', group: 'Evidence', hiddenByDefault: true },
  { key: 'first_observed_at', label: 'Observed (ET)', group: 'Evidence', hiddenByDefault: true },
  { key: 'quality_flags', label: 'Quality flags', group: 'Evidence', hiddenByDefault: true },
]
export const columnsForView = (view: OptionsView) => view === 'packages' ? packageColumns : view === 'chain' ? chainColumns : contractColumns

export function visibleOptionsColumns(view: OptionsView, selected: string | null = null): OptionsColumn[] {
  const keys = selected?.split(',')
  return columnsForView(view).filter(column => column.locked || (keys ? keys.includes(column.key) : !column.hiddenByDefault))
}

type ContractDetailFormat = 'text' | 'money' | 'percent' | 'number' | 'time' | 'boolean' | 'flags'
const contractDetailGroups: Array<{ title: string; fields: Array<[keyof EligibleChainRow, string, ContractDetailFormat?]> }> = [
  { title: 'Contract terms', fields: [
    ['underlying', 'Underlying'], ['contract_ticker', 'Contract'],
    ['contract_type', 'Type'], ['asset_type', 'Underlying asset type'], ['expiration_date', 'Expiration'],
    ['expiration_cutoff', 'Expiration cutoff (ET)', 'time'], ['calendar_dte', 'DTE at source', 'number'],
    ['strike', 'Strike / share', 'money'], ['shares_per_contract', 'Contract multiplier', 'number'],
    ['exercise_style', 'Exercise style'], ['otm_fraction', 'Signed OTM distance', 'percent'],
  ] },
  { title: 'Prices and economics', fields: [
    ['spot', 'Underlying spot', 'money'], ['model_mark', 'Model mark / share', 'money'],
    ['display_mark', 'Display mark / share', 'money'], ['mark_source', 'Mark basis'],
    ['intrinsic_value', 'Intrinsic value / share', 'money'], ['extrinsic_value', 'Extrinsic value / share', 'money'],
    ['single_contract_breakeven', 'Long-option expiry breakeven', 'money'],
    ['bid', 'Retained bid / share', 'money'], ['ask', 'Retained ask / share', 'money'], ['midpoint', 'Retained midpoint / share', 'money'],
  ] },
  { title: 'Greeks and volatility', fields: [
    ['local_iv', 'Local IV', 'percent'], ['local_delta', 'Delta', 'number'], ['absolute_delta', 'Absolute delta', 'number'],
    ['local_gamma', 'Gamma', 'number'], ['local_theta_per_day', 'Theta / share / day', 'number'],
    ['local_vega_per_vol_point', 'Vega / share / vol point', 'number'], ['local_rho_per_rate_point', 'Rho / share / rate point', 'number'],
    ['greeks_reason', 'Why our Greeks are unavailable'], ['valuation_basis', 'Rate / dividend basis'],
    ['provider_iv', 'Provider IV', 'percent'], ['provider_delta', 'Provider delta', 'number'],
    ['provider_gamma', 'Provider gamma', 'number'], ['provider_theta', 'Provider theta / day', 'number'],
    ['provider_vega', 'Provider vega', 'number'],
    ['iv_rank', 'Underlying IV rank (252 sessions)', 'percent'], ['iv_percentile', 'Underlying IV percentile (252 sessions)', 'percent'],
    ['iv_rank_reason', 'Why IV rank is unavailable'],
  ] },
  { title: 'Activity', fields: [
    ['day_volume', 'Day volume (contracts)', 'number'], ['open_interest', 'Snapshot open interest', 'number'],
    ['volume_open_interest_ratio', 'Volume / OI ratio', 'number'], ['day_premium', 'Day premium (USD)', 'money'],
    ['open_interest_previous', 'Prior session open interest', 'number'], ['open_interest_change', 'Open interest change', 'number'],
    ['spread_fraction', 'Bid/ask spread / midpoint', 'percent'],
    ['last_trade_price', 'Last trade / share', 'money'], ['last_trade_at', 'Last trade (ET)', 'time'],
    ['coverage_source', 'Coverage'], ['screen_tier', 'Screen tier'],
  ] },
  { title: 'Model quality and assumptions', fields: [
    ['model_version', 'Model version'], ['iv_converged', 'IV converged', 'boolean'], ['iv_solver', 'IV solver'],
    ['iv_iteration_count', 'Solver iterations', 'number'], ['iv_price_error', 'IV price error / share', 'number'],
    ['iv_failure_reason', 'IV failure reason'], ['quality_flags', 'Quality flags', 'flags'],
    ['risk_free_rate', 'Risk-free rate', 'percent'], ['dividend_yield', 'Dividend yield', 'percent'],
    ['time_to_expiration_years', 'Time to expiration (years)', 'number'],
  ] },
  { title: 'Source times', fields: [
    ['market_data_time', 'Snapshot market time (ET)', 'time'], ['spot_market_data_time', 'Stock price time (ET)', 'time'],
    ['mark_market_data_time', 'Option price time (ET)', 'time'], ['first_observed_at', 'First observed (ET)', 'time'],
    ['revised_observed_at', 'Revised observation (ET)', 'time'], ['data_delay_seconds', 'Recorded data delay (seconds)', 'number'],
    ['created_at', 'Stored (ET)', 'time'], ['updated_at', 'Last stored update (ET)', 'time'],
  ] },
  { title: 'Provenance', fields: [
    ['provider', 'Provider'], ['snapshot_id', 'Snapshot ID'], ['batch_id', 'Batch ID'], ['matrix_id', 'Matrix ID'],
    ['revision', 'Snapshot revision', 'number'], ['policy_version', 'Market policy version'], ['policy_sha256', 'Market policy SHA256'],
    ['valuation_policy_version', 'Valuation policy version'], ['valuation_policy_sha256', 'Valuation policy SHA256'],
    ['raw_payload_sha256', 'Raw payload SHA256'], ['normalized_payload_sha256', 'Normalized payload SHA256'],
  ] },
]

export function optionContractDetailSections(row: EligibleChainRow) {
  return contractDetailGroups.map(group => ({ title: group.title,
    fields: group.fields.map(([key, label, format = 'text']) => ({ key, label, format, value: row[key] ?? null })),
  }))
}

export function optionColumnPresets(view: OptionsView): Record<string, string[]> {
  const all = columnsForView(view).map(column => column.key)
  if (view === 'packages') return { All: all, Economics: ['underlying', 'structure_type', 'legs', 'net_premium', 'capital_at_risk', 'maximum_profit', 'maximum_loss', 'eligibility'] }
  const shared = ['underlying', 'contract', 'calendar_dte', 'market_data_time']
  return {
    ...(view === 'chain' ? { 'Price / activity': visibleOptionsColumns(view).map(column => column.key) } : {}),
    All: all,
    'Greeks / volatility': [...shared, view === 'chain' ? 'model_mark' : 'mark', 'local_iv', ...(view === 'chain' ? ['local_delta', 'absolute_delta'] : ['local_delta']), 'local_gamma', ...(view === 'chain' ? ['local_theta_per_day', 'local_vega_per_vol_point', 'local_rho_per_rate_point'] : [])],
    Activity: [...shared, 'day_volume', 'open_interest', ...(view === 'chain' ? ['open_interest_previous', 'open_interest_change'] : []), 'volume_open_interest_ratio', ...(view === 'chain' ? ['day_premium', 'spread_fraction'] : [])],
  }
}
export type OptionsScreen = { id: string; name: string; query: Record<string, string>; created_at: string; updated_at: string }
export type OptionsLibrary = { schema_version: 1; screens: OptionsScreen[]; tabs?: string[] }
const allowedKeys = new Set(['view', 'category', 'model', 'scope', 'underlyer', 'type', 'min_dte', 'max_dte', 'min_volume', 'min_oi', 'min_ratio', 'sort', 'max_capital', 'columns', 'preset'])
const presetIds = ['all', 'unusual-calls', 'unusual-puts', 'structured', 'sweep', 'smile', 'long-calls', 'long-puts', 'board']
const contractSorts = ['PREMIUM_ACTIVITY', 'VOLUME', 'OPEN_INTEREST', 'VOLUME_OI', 'OI_CHANGE', 'IV']
const packageSorts = ['DEFAULT', 'CAPITAL_ASC', 'DTE_ASC']

export function validateScreenQuery(input: Record<string, string>, catalog: OptionDiscoveryCatalog): Record<string, string> {
  const query: Record<string, string> = {}
  for (const key of Object.keys(input).sort()) {
    const rangeKey = input.view === 'chain' && Object.keys(catalog.contract_filters || {}).some(field => key === `range_${field}_min` || key === `range_${field}_max`)
    const screenKey = input.view === 'chain' && (isScreenFieldKey(key) || key === SCREEN_EDIT_KEY)
    if (!(allowedKeys.has(key) || rangeKey || screenKey || input.view === 'chain' && key === 'descending') || typeof input[key] !== 'string' || input[key].length > 2000) throw new Error(`Unsupported screen field: ${key}`)
    if (input[key] !== '') query[key] = input[key]
  }
  const view = query.view || 'contracts'
  if (!['contracts', 'packages', 'chain'].includes(view)) throw new Error('Unsupported screen view')
  if (query.category && !catalog.categories.some(item => item.id === query.category)) throw new Error('Unknown category')
  const model = catalog.models.find(item => item.id === query.model)
  if (query.model && !model) throw new Error('Unknown model')
  if (query.category && model && !model.structures.some(item => item.category_ids.some(id => id === query.category))) throw new Error('Model does not match category')
  if (query.scope && !['ALL', 'STRUCTURED', 'RESEARCH', 'BOARD'].includes(query.scope)) throw new Error('Unknown evidence scope')
  if (query.type && !['ALL', 'CALL', 'PUT'].includes(query.type)) throw new Error('Unknown contract type')
  if (query.underlyer && !/^[A-Z][A-Z0-9.]{0,14}$/.test(query.underlyer)) throw new Error('Invalid underlying')
  if (query.preset && !presetIds.includes(query.preset)) throw new Error('Unknown preset')
  for (const key of ['min_dte', 'max_dte', 'min_volume', 'min_oi', 'min_ratio', 'max_capital']) {
    if (query[key] === undefined) continue
    const value = Number(query[key])
    if (!query[key].trim() || !Number.isFinite(value) || value < 0 || value > 1e12) throw new Error(`Invalid ${key}`)
    if (['min_dte', 'max_dte', 'min_volume', 'min_oi'].includes(key) && !Number.isInteger(value)) throw new Error(`Whole number required for ${key}`)
    if (key.endsWith('dte') && value > 365) throw new Error('DTE cannot exceed 365')
    query[key] = String(value)
  }
  if (Number(query.min_dte || 0) > Number(query.max_dte || 60)) throw new Error('Minimum DTE exceeds maximum DTE')
  if (query.sort && !(view === 'packages' ? packageSorts : view === 'chain' ? Object.keys(catalog.contract_filters || {}) : contractSorts).includes(query.sort)) throw new Error('Sort does not match view')
  if (view === 'chain') {
    if (!catalog.contract_filters) throw new Error('Eligible-chain filter catalog unavailable')
    if (['category', 'model', 'scope', 'preset', 'min_dte', 'max_dte', 'min_volume', 'min_oi', 'min_ratio', 'max_capital'].some(key => key in query)) throw new Error('Detection or package filters cannot be applied to the eligible chain')
    if (query.descending && !['0', '1'].includes(query.descending)) throw new Error('Invalid sort direction')
    chainFilterRanges(query, catalog)
    validateScreenFields(query)
  }
  if (view === 'packages') {
    if (model?.output_kind === 'OBSERVATION') throw new Error('Observation models do not produce packages')
    if (['preset', 'type', 'min_volume', 'min_oi', 'min_ratio'].some(key => key in query) || query.scope && query.scope !== 'STRUCTURED') throw new Error('Contract filters cannot be applied to packages')
  } else if ('max_capital' in query) throw new Error('Capital limit requires package view')
  if (query.columns !== undefined) {
    const columns = columnsForView(view as OptionsView)
    const selected = query.columns.split(',')
    if (new Set(selected).size !== selected.length || selected.some(key => !columns.some(column => column.key === key))) throw new Error('Invalid screen columns')
    if (columns.some(column => column.locked && !selected.includes(column.key))) throw new Error('Required screen columns cannot be hidden')
  }
  return query
}

export function chainFilterRanges(query: Record<string, string>, catalog: OptionDiscoveryCatalog) {
  const filters: { field: string; minimum?: number; maximum?: number }[] = []
  for (const [field, specification] of Object.entries(catalog.contract_filters || {})) {
    const bounds: { field: string; minimum?: number; maximum?: number } = { field }
    for (const [key, suffix] of [['minimum', 'min'], ['maximum', 'max']] as const) {
      const raw = query[`range_${field}_${suffix}`]
      if (raw == null || raw === '') continue
      const value = Number(raw) / (specification.unit === 'fraction' ? 100 : 1)
      if (!raw.trim() || !Number.isFinite(value) || Math.abs(value) > 1e12 || value < (specification.minimum ?? -Infinity) || value > (specification.maximum ?? Infinity) || specification.integer && !Number.isInteger(value)) throw new Error(`Invalid ${specification.label} ${key}`)
      bounds[key] = value
    }
    if (bounds.minimum != null && bounds.maximum != null && bounds.minimum > bounds.maximum) throw new Error(`${specification.label}: minimum exceeds maximum`)
    if (bounds.minimum != null || bounds.maximum != null) filters.push(bounds)
  }
  return filters
}

export function switchOptionsView(params: URLSearchParams, view: OptionsView) {
  const next = new URLSearchParams({ view })
  for (const key of ['underlyer', 'session_date', 'cohort_id', 'snapshot_id']) if (params.has(key)) next.set(key, params.get(key)!)
  if (params.get('view') !== 'chain' && view !== 'chain') {
    for (const key of ['category', 'min_dte', 'max_dte']) if (params.has(key)) next.set(key, params.get(key)!)
  }
  return next
}

export function screenQuery(params: URLSearchParams, catalog: OptionDiscoveryCatalog) {
  return validateScreenQuery(Object.fromEntries([...params].filter(([key]) => !['screen', 'builtin', 'new', 'offset', 'session_date', 'cohort_id', 'snapshot_id'].includes(key))), catalog)
}

export function readOptionsLibrary(storage: Pick<Storage, 'getItem'>, catalog: OptionDiscoveryCatalog): OptionsLibrary {
  const raw = storage.getItem(OPTIONS_LIBRARY_KEY)
  if (raw === null) return { schema_version: 1, screens: [] }
  if (raw.length > 250_000) throw new Error('Options library exceeds size limit')
  const data = JSON.parse(raw)
  if (data?.schema_version !== 1 || !Array.isArray(data.screens) || data.screens.length > 100) throw new Error('Unsupported options library')
  const ids = new Set<string>()
  const screens = data.screens.map((screen: OptionsScreen) => {
    if (!screen || typeof screen.id !== 'string' || !/^[a-zA-Z0-9-]{1,80}$/.test(screen.id) || ids.has(screen.id)) throw new Error('Invalid or duplicate screen ID')
    ids.add(screen.id)
    if (typeof screen.name !== 'string' || !screen.name.trim() || screen.name.length > 80) throw new Error('Screen name must contain 1-80 characters')
    if (![screen.created_at, screen.updated_at].every(value => typeof value === 'string' && Number.isFinite(Date.parse(value)))) throw new Error('Invalid screen timestamp')
    if (!screen.query || typeof screen.query !== 'object' || Array.isArray(screen.query)) throw new Error('Invalid saved filters')
    return { ...screen, query: validateScreenQuery(screen.query, catalog) }
  })
  if (data.tabs !== undefined && (!Array.isArray(data.tabs) || data.tabs.length > 100 || data.tabs.some((key: unknown) => typeof key !== 'string' || !/^(builtin|saved):[a-zA-Z0-9-]{1,80}$/.test(key)))) throw new Error('Invalid open screen tabs')
  return { schema_version: 1, screens, ...(data.tabs === undefined ? {} : { tabs: [...new Set(data.tabs)] as string[] }) }
}

export function writeOptionsLibrary(storage: Pick<Storage, 'setItem'>, library: OptionsLibrary, catalog: OptionDiscoveryCatalog) {
  const serialized = JSON.stringify(library)
  readOptionsLibrary({ getItem: () => serialized }, catalog)
  storage.setItem(OPTIONS_LIBRARY_KEY, serialized)
}

export function makeOptionsScreen(name: string, query: Record<string, string>, catalog: OptionDiscoveryCatalog, prior?: OptionsScreen): OptionsScreen {
  if (!name.trim() || name.trim().length > 80) throw new Error('Screen name must contain 1-80 characters')
  const now = new Date().toISOString()
  return { id: prior?.id || crypto.randomUUID(), name: name.trim(), query: validateScreenQuery(query, catalog), created_at: prior?.created_at || now, updated_at: now }
}

export type OptionTemplate = { id: string; name: string; query: Record<string, string>; summary: string; unavailable?: string; serverScreen?: OptionScreenDefinitionSummary }

/** Nov 10: fields of a built-in server screen beyond plain ranges, carried in the URL like any filter. */
export const SCREEN_EDIT_KEY = 'screen_edit'
export const isScreenFieldKey = (key: string) => /^tier_[a-z_]+_[A-Z_]+$/.test(key) || key === 'exclude_calendar_dte' || key === 'cap_per_underlying' || key === 'cap_total'
export const parseDteList = (raw: string) => raw.split(',').map(value => value.trim()).filter(Boolean).map(Number)

function validateScreenFields(query: Record<string, string>) {
  for (const [key, raw] of Object.entries(query)) {
    if (key.startsWith('tier_')) {
      const value = Number(raw)
      if (!raw.trim() || !Number.isFinite(value) || value < 0 || value > 1e12) throw new Error('A tier minimum must be a number of 0 or more')
    } else if (key === 'exclude_calendar_dte') {
      if (parseDteList(raw).some(value => !Number.isInteger(value) || value < 0 || value > 365)) throw new Error('Excluded DTE must be whole days from 0 to 365, separated by commas')
    } else if (key === 'cap_per_underlying' || key === 'cap_total') {
      const value = Number(raw)
      if (!Number.isInteger(value) || value < 1 || value > 500) throw new Error('A result limit must be a whole number from 1 to 500')
    }
  }
}

/** The URL fields that reproduce a built-in server screen: fixed minimums as Min ranges, per-tier minimums, the DTE
 * exclusion and the caps. Without criteria (older API) the tab runs the built-in unchanged. */
export function serverScreenDefaults(screen: OptionScreenDefinitionSummary, catalog?: OptionDiscoveryCatalog): Record<string, string> {
  if (!screen.criteria) return {}
  const query: Record<string, string> = { [SCREEN_EDIT_KEY]: '1' }
  for (const item of screen.criteria) {
    const field = catalog?.contract_filters?.[item.field]
    if (item.values_by_tier) {
      for (const [tier, value] of Object.entries(item.values_by_tier)) query[`tier_${item.field}_${tier}`] = String(value)
    } else if (item.field === 'calendar_dte' && item.negated && item.op === 'in' && Array.isArray(item.value)) {
      query.exclude_calendar_dte = item.value.join(', ')
    } else if (!item.negated && (item.op === '>=' || item.op === '>') && typeof item.value === 'number' && field) {
      query[`range_${item.field}_min`] = String(Number((item.value * (field.unit === 'fraction' ? 100 : 1)).toPrecision(12)))
    } else if (screen.maximums_editable && !item.negated && (item.op === '<=' || item.op === '<') && typeof item.value === 'number' && field) {
      // Nov 22: the screen's upper bounds fill the Max boxes (delta <= 0.30, DTE <= 45, OI change <= -1000).
      query[`range_${item.field}_max`] = String(Number((item.value * (field.unit === 'fraction' ? 100 : 1)).toPrecision(12)))
    }
  }
  if (screen.caps?.per_underlying) query.cap_per_underlying = String(screen.caps.per_underlying)
  if (screen.caps?.total) query.cap_total = String(screen.caps.total)
  return query
}

/** The page's fields as edits to the built-in screen. Only a tab opened with the screen's fields (SCREEN_EDIT_KEY)
 * sends edits; a cleared field removes its criterion (a tier minimum becomes 0, a limit becomes none). */
export function serverScreenOverrides(query: Record<string, string>, screen: OptionScreenDefinitionSummary, catalog?: OptionDiscoveryCatalog): OptionScreenOverrides | undefined {
  if (query[SCREEN_EDIT_KEY] !== '1' || !screen.criteria) return undefined
  const overrides: OptionScreenOverrides = { minimums: {}, tier_minimums: {}, caps: { per_underlying: null, total: null } }
  for (const item of screen.criteria) {
    const field = catalog?.contract_filters?.[item.field]
    if (item.values_by_tier) {
      overrides.tier_minimums[item.field] = Object.fromEntries(Object.keys(item.values_by_tier).map(tier => {
        const raw = query[`tier_${item.field}_${tier}`]
        return [tier, raw == null || raw === '' ? 0 : Number(raw)]
      }))
    } else if (item.field === 'calendar_dte' && item.negated && item.op === 'in' && Array.isArray(item.value)) {
      overrides.exclude_calendar_dte = parseDteList(query.exclude_calendar_dte || '')
    } else if (!item.negated && (item.op === '>=' || item.op === '>') && typeof item.value === 'number' && field) {
      const raw = query[`range_${item.field}_min`]
      overrides.minimums[item.field] = raw == null || raw === '' ? null : Number(raw) / (field.unit === 'fraction' ? 100 : 1)
    } else if (screen.maximums_editable && !item.negated && (item.op === '<=' || item.op === '<') && typeof item.value === 'number' && field) {
      const raw = query[`range_${item.field}_max`]
      ;(overrides.maximums ||= {})[item.field] = raw == null || raw === '' ? null : Number(raw) / (field.unit === 'fraction' ? 100 : 1)
    }
  }
  if (query.cap_per_underlying) overrides.caps.per_underlying = Number(query.cap_per_underlying)
  if (query.cap_total) overrides.caps.total = Number(query.cap_total)
  return overrides
}

/** Which fields a server screen fills, for the panel's controls and its Built-in marks. */
export function serverScreenFields(screen: OptionScreenDefinitionSummary) {
  const tiers: Record<string, string[]> = {}
  const minimums = new Set<string>()
  const maximums = new Set<string>()
  let excludeDte = false
  for (const item of screen.criteria || []) {
    if (item.values_by_tier) tiers[item.field] = Object.keys(item.values_by_tier)
    else if (item.field === 'calendar_dte' && item.negated && item.op === 'in') excludeDte = true
    else if (!item.negated && (item.op === '>=' || item.op === '>') && typeof item.value === 'number') minimums.add(item.field)
    else if (screen.maximums_editable && !item.negated && (item.op === '<=' || item.op === '<') && typeof item.value === 'number') maximums.add(item.field)
  }
  return { tiers, minimums, maximums, excludeDte, caps: !!(screen.caps?.per_underlying || screen.caps?.total) }
}

export const screenTierLabel = (tier: string) => tierLabel(tier)

/** What the user changed from the built-in screen, for the line above the results. */
export function screenChangeLabels(query: Record<string, string>, defaults: Record<string, string>, catalog?: OptionDiscoveryCatalog): string[] {
  const labels: string[] = []
  const keys = new Set([...Object.keys(defaults), ...Object.keys(query)].filter(key => key.startsWith('range_') || isScreenFieldKey(key) || key === 'underlyer' || key === 'type'))
  for (const key of [...keys].sort()) {
    if ((query[key] ?? '') === (defaults[key] ?? '')) continue
    const value = query[key] || 'none'
    const range = key.match(/^range_(.+)_(min|max)$/)
    const tier = key.match(/^tier_(.+)_([A-Z_]+)$/)
    const label = range ? `${catalog?.contract_filters?.[range[1]]?.label || range[1]} ${range[2]}`
      : tier ? `${catalog?.contract_filters?.[tier[1]]?.label || (tier[1] === 'day_premium' ? 'Day premium' : tier[1])} min (${tierLabel(tier[2])})`
      : key === 'exclude_calendar_dte' ? 'Excluded DTE' : key === 'cap_per_underlying' ? 'Limit per underlying' : key === 'cap_total' ? 'Limit in all'
      : key === 'underlyer' ? 'Underlying' : 'Type'
    labels.push(`${label}: ${value}`)
  }
  return labels
}

/** A backend-defined built-in screen (options-screen-v1): the API applies it by id with the page's edits. */
export function serverScreenTemplate(screen: OptionScreenDefinitionSummary, catalog?: OptionDiscoveryCatalog): OptionTemplate {
  return { id: screen.id, name: screen.name, summary: screen.summary, serverScreen: screen,
    query: { view: 'chain', ...(screen.contract_type ? { type: screen.contract_type } : {}), sort: screen.sort, ...serverScreenDefaults(screen, catalog) } }
}

/** What a built-in (server) screen applies, for display: its rules as published, its caps, and the underlying tiers its
 * tier-sized rules use. Nov 10: an opened built-in tab showed only "Calls" because these are applied on the server by id. */
export function builtinScreenRuleLabels(screen: OptionScreenDefinitionSummary): string[] {
  const labels = [...(screen.rules || [])]
  if (screen.caps?.per_underlying) labels.push(`At most ${screen.caps.per_underlying} per underlying`)
  if (screen.caps?.total) labels.push(`At most ${screen.caps.total} in all`)
  if (screen.tiers && Object.keys(screen.tiers).length) {
    const byTier: Record<string, string[]> = {}
    for (const [ticker, tier] of Object.entries(screen.tiers)) (byTier[tier] ||= []).push(ticker)
    labels.push(`Tiers: ${Object.entries(byTier).map(([tier, tickers]) => `${tier} ${tickers.sort().join(', ')}`).join('; ')}`)
  }
  return labels
}

const TIER_LABELS: Record<string, string> = { ETF: 'ETF', CORE_MEGA_CAP: 'Core mega-cap', HIGH_BETA_HIGH_PREMIUM: 'High beta' }
const tierLabel = (tier: string) => TIER_LABELS[tier] || tier



export function serverScreenFor(builtin: string | null, catalog?: OptionDiscoveryCatalog): OptionScreenDefinitionSummary | undefined {
  return builtin ? catalog?.screens?.find(screen => screen.id === builtin) : undefined
}

export function optionTemplates(catalog?: OptionDiscoveryCatalog): OptionTemplate[] {
  const missing = catalog?.contract_filters ? undefined : 'Contract screening fields are unavailable.'
  const server = (catalog?.screens || []).map(screen => serverScreenTemplate(screen, catalog))
  // Nov 22 (user): the old front-end screens (single-rule Vol/OI, long-dated, delta band and the four former-tab
  // placeholders) are removed; the built-in list is the unfiltered chain plus the screens the backend publishes.
  return [...localOptionTemplates(missing), ...server]
}

function localOptionTemplates(missing: string | undefined): OptionTemplate[] {
  return [
    { id: 'all', name: 'All options', query: { view: 'chain' }, summary: 'All eligible retained contracts, independent of alert detections.', unavailable: missing },
  ]
}

// Nov 22 (user): the panel's groups follow what the built-in screens filter on. Dec 6: they are the shared panel's tabs
// (screenerFilterModel); a field the catalog does not publish is not shown, and a retired field only as a chip.
export const optionFilterGroups: Record<string, string[]> = Object.fromEntries(OPTION_FILTER_TABS
  .map(tab => [tab.label, tab.fields.filter(field => field !== 'type' && field !== 'underlyer')] as const).filter(([, fields]) => fields.length > 0))

/** Nov 22: one-click choices per filter, in the units the boxes use (percent for fraction fields). A choice sets both
 * bounds of its field; the built-in screens' own criteria are among them. */
export type OptionFilterPreset = { label: string; min?: number; max?: number }
export const optionFilterPresets: Record<string, OptionFilterPreset[]> = {
  calendar_dte: [{ label: '0DTE', min: 0, max: 0 }, { label: '1-7', min: 1, max: 7 }, { label: '7-21', min: 7, max: 21 }, { label: '21-45', min: 21, max: 45 }, { label: '7-45', min: 7, max: 45 }, { label: '45-90', min: 45, max: 90 }, { label: '90+', min: 90 }],
  otm_fraction: [{ label: 'Out of the money', min: 0 }, { label: 'In the money', max: 0 }, { label: 'Near the money', min: -5, max: 5 }, { label: '5-15% OTM', min: 5, max: 15 }],
  absolute_delta: [{ label: 'Under 0.15', max: 0.15 }, { label: '0.15-0.30', min: 0.15, max: 0.3 }, { label: '0.30-0.50', min: 0.3, max: 0.5 }, { label: '0.50-0.70', min: 0.5, max: 0.7 }, { label: 'Over 0.70', min: 0.7 }],
  day_volume: [{ label: '100+', min: 100 }, { label: '500+', min: 500 }, { label: '1,000+', min: 1000 }, { label: '5,000+', min: 5000 }, { label: '10,000+', min: 10000 }],
  open_interest: [{ label: '100+', min: 100 }, { label: '500+', min: 500 }, { label: '1,000+', min: 1000 }, { label: '5,000+', min: 5000 }],
  volume_open_interest_ratio: [{ label: '1x+', min: 1 }, { label: '2x+', min: 2 }, { label: '3x+', min: 3 }, { label: '5x+', min: 5 }, { label: '10x+', min: 10 }],
  day_premium: [{ label: '$100K+', min: 100000 }, { label: '$500K+', min: 500000 }, { label: '$1M+', min: 1000000 }, { label: '$5M+', min: 5000000 }],
  open_interest_change: [{ label: 'Opened 1,000+', min: 1000 }, { label: 'Opened 5,000+', min: 5000 }, { label: 'Closed 1,000+', max: -1000 }, { label: 'Closed 5,000+', max: -5000 }],
  open_interest_change_fraction: [{ label: 'Up 25%+', min: 25 }, { label: 'Up 50%+', min: 50 }, { label: 'Up 100%+', min: 100 }, { label: 'Down 25%+', max: -25 }, { label: 'Down 50%+', max: -50 }],
  local_iv: [{ label: 'Under 30%', max: 30 }, { label: '30%+', min: 30 }, { label: '50%+', min: 50 }, { label: '80%+', min: 80 }],
  model_mark: [{ label: 'Under $1', max: 1 }, { label: '$1-5', min: 1, max: 5 }, { label: '$5-20', min: 5, max: 20 }, { label: '$20+', min: 20 }],
  spread_fraction: [{ label: 'Tight <=5%', max: 5 }, { label: '<=10%', max: 10 }, { label: '<=25%', max: 25 }],
  iv_rank: [{ label: 'High 50%+', min: 50 }, { label: 'Very high 80%+', min: 80 }, { label: 'Low <=20%', max: 20 }],
  iv_percentile: [{ label: 'High 50%+', min: 50 }, { label: 'Very high 80%+', min: 80 }, { label: 'Low <=20%', max: 20 }],
}

const sameNumber = (raw: string | undefined, value: number | undefined) => value == null ? raw == null || raw === '' : raw != null && raw.trim() !== '' && Number(raw) === value
/** Whether the draft's two boxes of a field hold exactly this choice (the same rule as screenerFilterModel.presetMatches). */
export const presetActive = (draft: Record<string, string>, field: string, preset: OptionFilterPreset) =>
  sameNumber(draft[`range_${field}_min`], preset.min) && sameNumber(draft[`range_${field}_max`], preset.max)
/** The draft with a choice applied to its field (both bounds), or cleared when that choice is already on. */
export function togglePreset(draft: Record<string, string>, field: string, preset: OptionFilterPreset): Record<string, string> {
  const next = { ...draft }
  const on = presetActive(draft, field, preset)
  delete next[`range_${field}_min`]; delete next[`range_${field}_max`]
  if (!on) {
    if (preset.min != null) next[`range_${field}_min`] = String(preset.min)
    if (preset.max != null) next[`range_${field}_max`] = String(preset.max)
  }
  return next
}

export function independentScreenQuery(params: URLSearchParams, catalog: OptionDiscoveryCatalog) {
  const raw = Object.fromEntries([...params].filter(([key]) => !['screen', 'builtin', 'new', 'offset', 'session_date', 'cohort_id', 'snapshot_id'].includes(key)))
  if (raw.view && raw.view !== 'chain' || ['model', 'category', 'scope', 'preset'].some(key => key in raw)) throw new Error('This legacy screen uses alert-model output. Its saved definition is preserved; choose a contract screen from the library.')
  return validateScreenQuery({ ...raw, view: 'chain' }, catalog)
}

export function optionRuleLabels(query: Record<string, string>, catalog: OptionDiscoveryCatalog): string[] {
  const labels: string[] = []
  if (query.underlyer) labels.push(`Underlying: ${query.underlyer}`)
  if (query.type && query.type !== 'ALL') labels.push(query.type === 'CALL' ? 'Calls' : 'Puts')
  for (const [field, spec] of Object.entries(catalog.contract_filters || {})) {
    const lower = query[`range_${field}_min`]
    const upper = query[`range_${field}_max`]
    if (lower == null && upper == null) continue
    labels.push(`${spec.label}: ${lower != null ? `>= ${lower}` : ''}${lower != null && upper != null ? ', ' : ''}${upper != null ? `<= ${upper}` : ''}${spec.unit === 'fraction' ? '%' : ` ${spec.unit}`}`)
  }
  return labels.length ? labels : ['All eligible retained contracts']
}

/** Dec 6 (user): the displayed contracts as CSV (the visible columns, raw values; the contract column expands to its
 * identifying fields and bid / ask to two columns). Text that a spreadsheet would run as a formula is prefixed with '. */
export function optionsChainCsv(rows: Record<string, unknown>[], columns: string[], session?: string | null): string {
  const keys = ['session', ...columns.flatMap(key => key === 'contract' ? ['contract_ticker', 'underlying', 'contract_type', 'strike', 'expiration_date']
    : key === 'bid_ask' ? ['bid', 'ask'] : [key])].filter((key, index, all) => all.indexOf(key) === index)
  const escape = (value: unknown) => {
    const text = value == null ? '' : Array.isArray(value) ? value.join(' / ') : String(value)
    const safe = typeof value === 'number' || !/^[=+\-@\t\r]/.test(text) ? text : `'${text}`
    return `"${safe.replace(/"/g, '""')}"`
  }
  return [keys.map(escape).join(','), ...rows.map(row => keys.map(key => escape(key === 'session' ? session ?? '' : row[key])).join(','))].join('\r\n')
}
