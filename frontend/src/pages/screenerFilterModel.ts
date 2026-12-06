// Dec 6 2026 (user, screener rebuild): one filter model for the Stocks and Options Screeners - tabs, one-click presets,
// retired fields and the short words a missing value shows. Presets are in the units the boxes use (percent for
// fraction fields, dollars, contracts); each page converts them as it already does for typed values.

export type FilterPreset = { label: string; min?: number; max?: number; values?: string[] }
export type FilterTab = { key: string; label: string; fields: string[] }

/** Whether two typed bounds hold exactly this preset (an empty box is "no bound"). */
export function presetMatches(min: string | undefined, max: string | undefined, preset: FilterPreset): boolean {
  const same = (raw: string | undefined, value: number | undefined) => value == null
    ? raw == null || raw.trim() === '' : raw != null && raw.trim() !== '' && Number(raw) === value
  return !preset.values && same(min, preset.min) && same(max, preset.max)
}

/** The bounds after clicking a preset: its bounds, or both cleared when it was already on. */
export function toggleRangePreset(min: string | undefined, max: string | undefined, preset: FilterPreset): { min: string; max: string } {
  if (presetMatches(min, max, preset)) return { min: '', max: '' }
  return { min: preset.min == null ? '' : String(preset.min), max: preset.max == null ? '' : String(preset.max) }
}

export function valuesPresetMatches(values: readonly string[] | undefined, preset: FilterPreset): boolean {
  const selected = new Set(values || [])
  return !!preset.values && selected.size === preset.values.length && preset.values.every(value => selected.has(value))
}

export function toggleValuesPreset(values: readonly string[] | undefined, preset: FilterPreset): string[] {
  return valuesPresetMatches(values, preset) ? [] : [...(preset.values || [])]
}

/** Whether typed bounds are set but match none of the presets (the Custom boxes then stay open). */
export function hasCustomRange(min: string | undefined, max: string | undefined, presets: readonly FilterPreset[]): boolean {
  const typed = !!(min && min.trim() || max && max.trim())
  return typed && !presets.some(preset => presetMatches(min, max, preset))
}

/** The fields of a tab that match a search, or every field of every tab while searching. */
export function visibleTabFields(tabs: readonly FilterTab[], active: string, search: string, label: (field: string) => string): string[] {
  const wanted = search.trim().toLowerCase()
  if (!wanted) return tabs.find(tab => tab.key === active)?.fields || []
  return tabs.flatMap(tab => tab.fields.filter(field => `${label(field)} ${tab.label} ${field}`.toLowerCase().includes(wanted)))
}

export function tabCounts(tabs: readonly FilterTab[], isSet: (field: string) => boolean): Record<string, number> {
  return Object.fromEntries(tabs.map(tab => [tab.key, tab.fields.filter(isSet).length]))
}

// ---- Footer state (both screeners) ----------------------------------------------------------------------------

export type ScreenKind = 'BUILTIN' | 'SAVED' | 'NEW'
export type ApplyState = 'APPLY_CHANGES' | 'APPLIED' | 'IDLE'
export type FooterState = { apply: ApplyState; save: 'Save' | 'Save as new' | null; reset: boolean; clear: boolean }

/** Dec 6 (user): what the panel footer offers, from three facts - the draft differs from what is applied, what is applied
 * differs from the screen's own definition (saved or built-in), and the kind of screen. A screen that matches its
 * definition shows a plain idle Apply and nothing else; a built-in is never saved over (Save as new); a new screen can
 * always be saved; Reset goes back to the screen's definition, Clear empties the draft. */
export function footerState({ kind, draftChanged, appliedChanged, hasFilters }: { kind: ScreenKind; draftChanged: boolean; appliedChanged: boolean; hasFilters: boolean }): FooterState {
  const changed = draftChanged || appliedChanged
  return {
    apply: draftChanged ? 'APPLY_CHANGES' : appliedChanged ? 'APPLIED' : 'IDLE',
    save: kind === 'NEW' ? 'Save' : !changed ? null : kind === 'SAVED' ? 'Save' : 'Save as new',
    reset: changed && kind !== 'NEW',
    clear: hasFilters && (changed || kind === 'NEW'),
  }
}

/** Dec 6 (user): saved screen names are unique per page (trimmed, case-insensitive); `exceptId` is the screen being
 * updated or renamed, which may keep its own name. */
export function nameTaken(name: string, screens: readonly { id: string; name: string }[], exceptId?: string): boolean {
  const wanted = name.trim().toLowerCase()
  return !!wanted && screens.some(screen => screen.id !== exceptId && screen.name.trim().toLowerCase() === wanted)
}

export function nameTakenMessage(name: string): string {
  return `A saved screen named "${name.trim()}" already exists. Choose another name.`
}

// ---- Stocks ---------------------------------------------------------------------------------------------------

/** Pseudo-fields of the Stocks panel that are not catalog fields. */
export const STOCK_PANEL_SPECIALS = ['patterns', 'gap', 'hourly'] as const

// Dec 6 (user, second pass): Descriptive holds what a stock is (with sector and market cap), Volatility folds into Advanced
// with RSI and ADX, Company & calendar becomes Earnings, 6-1 momentum is back in Momentum.
export const STOCK_FILTER_TABS: FilterTab[] = [
  { key: 'descriptive', label: 'Descriptive', fields: ['price', 'change', 'volume', 'relative_volume_20', 'dollar_volume_20', 'instrument_type', 'sector', 'market_cap'] },
  { key: 'trend', label: 'Trend', fields: ['vs_ema20', 'vs_ema50', 'vs_sma200', 'vs_prior_high20', 'from_high_52w', 'range_position_52w', 'discovery_trend'] },
  { key: 'momentum', label: 'Momentum', fields: ['return_5', 'return_20', 'return_60', 'momentum_6_1', 'momentum_12_1', 'momentum_percentile'] },
  { key: 'setups', label: 'Setups', fields: ['discovery_state', 'bias', 'active_setup', 'patterns'] },
  { key: 'earnings', label: 'Earnings', fields: ['earnings_window', 'earnings_in_days'] },
  { key: 'advanced', label: 'Advanced', fields: ['rsi_14', 'adx_14', 'atr_pct_14', 'gap', 'hourly'] },
]

export const STOCK_FILTER_PRESETS: Record<string, FilterPreset[]> = {
  price: [{ label: 'Under $10', max: 10 }, { label: '$10-50', min: 10, max: 50 }, { label: '$50-200', min: 50, max: 200 }, { label: '$200+', min: 200 }],
  change: [{ label: 'Up 2%+', min: 2 }, { label: 'Up 5%+', min: 5 }, { label: 'Down 2%+', max: -2 }, { label: 'Down 5%+', max: -5 }],
  volume: [{ label: '500K+', min: 500_000 }, { label: '1M+', min: 1_000_000 }, { label: '5M+', min: 5_000_000 }],
  relative_volume_20: [{ label: '1.5x+', min: 1.5 }, { label: '2x+', min: 2 }, { label: '3x+', min: 3 }, { label: 'Quiet <0.7x', max: 0.7 }],
  dollar_volume_20: [{ label: '$20M+', min: 20_000_000 }, { label: '$100M+', min: 100_000_000 }, { label: '$500M+', min: 500_000_000 }],
  instrument_type: [{ label: 'Stocks', values: ['CS'] }, { label: 'Funds', values: ['ETF', 'ETV'] }],
  vs_ema20: [{ label: 'Above', min: 0 }, { label: 'Below', max: 0 }, { label: 'Within 2%', min: -2, max: 2 }, { label: '0-5% below', min: -5, max: 0 }],
  vs_ema50: [{ label: 'Above', min: 0 }, { label: 'Below', max: 0 }, { label: 'Within 3%', min: -3, max: 3 }],
  vs_sma200: [{ label: 'Above', min: 0 }, { label: 'Below', max: 0 }, { label: 'Within 5%', min: -5, max: 5 }],
  vs_prior_high20: [{ label: 'Above prior high', min: 0.0001 }, { label: 'Within 3% below', min: -3, max: 0 }],
  from_high_52w: [{ label: 'Within 2%', min: -2 }, { label: 'Within 10%', min: -10 }, { label: '20%+ below', max: -20 }],
  range_position_52w: [{ label: 'Top 10%', min: 90 }, { label: 'Upper half', min: 50 }, { label: 'Bottom 10%', max: 10 }],
  adx_14: [{ label: 'Trending 25+', min: 25 }, { label: 'Weak <20', max: 20 }],
  discovery_trend: [{ label: 'Up', values: ['UP'] }, { label: 'Down', values: ['DOWN'] }],
  rsi_14: [{ label: 'Oversold <30', max: 30 }, { label: '30-50', min: 30, max: 50 }, { label: '50-70', min: 50, max: 70 }, { label: 'Overbought 70+', min: 70 }],
  return_5: [{ label: 'Up 5%+', min: 5 }, { label: 'Down 5%+', max: -5 }],
  return_20: [{ label: 'Up 10%+', min: 10 }, { label: 'Down 10%+', max: -10 }],
  return_60: [{ label: 'Up 20%+', min: 20 }, { label: 'Down 20%+', max: -20 }],
  momentum_6_1: [{ label: 'Positive', min: 0.01 }, { label: 'Up 10%+', min: 10 }, { label: 'Negative', max: -0.01 }],
  momentum_12_1: [{ label: 'Positive', min: 0.01 }, { label: 'Negative', max: -0.01 }],
  momentum_percentile: [{ label: 'Top 10%', min: 90 }, { label: 'Top 25%', min: 75 }, { label: 'Bottom 10%', max: 10 }],
  atr_pct_14: [{ label: 'Calm <2%', max: 2 }, { label: '2-4%', min: 2, max: 4 }, { label: 'Wide 4%+', min: 4 }],
  discovery_state: [{ label: 'Pullback', values: ['PULLBACK'] }, { label: 'Bounce', values: ['BOUNCE'] }, { label: 'Resuming up', values: ['RESUMING_UP'] }, { label: 'Resuming down', values: ['RESUMING_DOWN'] }],
  bias: [{ label: 'Long', values: ['LONG_BIAS', 'LEANING_LONG'] }, { label: 'Short', values: ['SHORT_BIAS', 'LEANING_SHORT'] }, { label: 'Mixed', values: ['MIXED'] }],
  active_setup: [{ label: 'Long setup', values: ['LONG', 'BOTH'] }, { label: 'Short setup', values: ['SHORT', 'BOTH'] }, { label: 'Any setup', values: ['LONG', 'SHORT', 'BOTH'] }],
  market_cap: [{ label: 'Mega $200B+', min: 200e9 }, { label: 'Large $10-200B', min: 10e9, max: 200e9 }, { label: 'Mid $2-10B', min: 2e9, max: 10e9 }, { label: 'Small <$2B', max: 2e9 }],
  earnings_window: [{ label: 'Next 7 days', values: ['NEXT_7_DAYS'] }, { label: 'Within 30 days', values: ['NEXT_7_DAYS', 'DAYS_8_30'] }, { label: 'Not in 30 days', values: ['NOT_IN_30_DAYS'] }],
  earnings_in_days: [{ label: 'Within 7', min: 1, max: 7 }, { label: 'Within 14', min: 1, max: 14 }],
}

// ---- Options: tabs and retired fields live in optionsScreenLibrary.ts (self-contained for its tests) ----

// ---- Missing values -------------------------------------------------------------------------------------------

const MISSING_WORDS: Record<string, string> = {
  NOT_APPLICABLE_FUND: 'n/a (fund)', NONE_IN_COVERED_WINDOW: 'None in 30d', EARNINGS_COVERAGE_SHORT: 'Unknown',
  EARNINGS_COVERAGE_UNAVAILABLE: 'No coverage', EARNINGS_NOT_PUBLISHED: 'Not published', RESEARCH_SESSION_MISMATCH: 'Other session',
  NOT_IN_RESEARCH_UNIVERSE: 'Not tracked', IV_HISTORY_NOT_AVAILABLE: 'No IV history', IV_OUT_OF_BOUNDS: 'No IV (out of bounds)',
  BELOW_NO_ARBITRAGE_BOUND: 'No IV (below arbitrage bound)', NO_PRIOR_OI: 'No prior OI', OI_ZERO: 'OI 0',
  LIVE_BAR_NOT_YET: 'No trade yet', LIVE_BASE_UNAVAILABLE: 'No prior close',
}

/** The short word a table cell shows for a missing value; the full reason goes in its title. */
export function missingLabel(reason: string | null | undefined): string {
  if (!reason) return 'Unavailable'
  return MISSING_WORDS[reason] || (reason.startsWith('RESEARCH_UNAVAILABLE') || reason.startsWith('EARNINGS_UNAVAILABLE') ? 'Source unavailable' : 'Unavailable')
}

export function missingTitle(reason: string | null | undefined): string {
  return reason ? reason.toLowerCase().replace(/_/g, ' ') : 'unavailable'
}

/** Dec 6 (user): large counts as 950 / 12.3K / 45.6M / 1.2B (volume, dollar volume, option day premium). */
export function formatCompactNumber(value: unknown, prefix = ''): string {
  if (typeof value !== 'number' || !Number.isFinite(value)) return 'Unavailable'
  const size = Math.abs(value)
  const [divisor, suffix] = size >= 1e12 ? [1e12, 'T'] : size >= 1e9 ? [1e9, 'B'] : size >= 1e6 ? [1e6, 'M'] : size >= 1e3 ? [1e3, 'K'] : [1, '']
  return `${value < 0 ? '-' : ''}${prefix}${(size / divisor).toLocaleString('en-US', { maximumFractionDigits: divisor === 1 ? 0 : 1 })}${suffix}`
}

/** Dec 6 (user): how many tabs fit in `available` px; all when they all fit, otherwise as many as fit beside "More"
 * (at least one, so the open screen keeps its tab). `active`: the open tab's index - when it is past the count it takes
 * the last shown place, so its width counts there. */
export function fitTabCount(available: number, widths: number[], moreWidth: number, gap: number, active = -1): number {
  if (widths.reduce((sum, width) => sum + width + gap, 0) <= available) return widths.length
  for (let count = widths.length - 1; count > 1; count--) {
    const shown = widths.slice(0, count)
    if (active >= count) shown[count - 1] = widths[active]
    if (shown.reduce((sum, width) => sum + width + gap, moreWidth) <= available) return count
  }
  return Math.min(1, widths.length)
}
