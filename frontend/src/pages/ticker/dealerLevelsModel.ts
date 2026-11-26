import type { OptionDealerLevels, OptionExposureNames, OptionExposureScope } from '../../services/api'

// Nov 26 (user): "Dealer Cluster" bands, zero gamma and the gamma walls on the ticker chart, only for names whose
// options gamma is computed (the names with a chain capture); the tool is disabled for every other name. Pure: the
// chart draws what these functions return.

/** Nov 26 (user): the tool is hidden for every ticker until the chain capture holds longer expiries (the capture stops
 * at 60 days, so zones away from spot are under-counted) and the bands have been tested as support / resistance. While
 * false the chart shows no button, issues no dealer read and ignores `gex=on` in links. Set true to bring it back. */
export const DEALER_LEVELS_ON_CHART = false

export const DEALER_SCOPES: ReadonlyArray<{ value: OptionExposureScope; label: string }> = [
  { value: 'all', label: 'All expiries' },
  { value: '7d', label: 'Next 7 days' },
  { value: '0dte', label: 'Expiring today' },
]

/** The expiry scope from the `gex_scope` URL value; anything unknown is All expiries. */
export const parseDealerScope = (value: string | null | undefined): OptionExposureScope =>
  value === '7d' || value === '0dte' ? value : 'all'

/** The scope's label for the legend and the selector. */
export const dealerScopeLabel = (scope: OptionExposureScope) =>
  DEALER_SCOPES.find(item => item.value === scope)?.label ?? 'All expiries'

export const DEALER_DEFINITION = 'Dealer gamma from the stored options chain: open interest is the previous settlement, '
  + 'and dealers are assumed long calls and short puts (open interest does not say who holds which side). A cluster is a '
  + 'price zone holding at least 8% of the chain’s gamma; its place and size do not depend on that assumption, its '
  + 'colour does (green: hedging leans against moves, red: hedging follows them). Research observation, not a signal.'

export type DealerToolState = { enabled: boolean; title: string }

/** Whether the chart's dealer levels tool can be used for `symbol`, and the button's tooltip. */
export function dealerToolState(
  symbol: string | undefined,
  names: OptionExposureNames | undefined,
  read: { loading: boolean; error: string | null },
): DealerToolState {
  const name = (symbol ?? '').trim().toUpperCase()
  if (read.error) return { enabled: false, title: `Dealer gamma levels are unavailable: ${read.error}` }
  if (!names) return { enabled: false, title: read.loading ? 'Checking which names have options gamma…' : 'Dealer gamma levels are unavailable' }
  if (!names.available || names.underlyers.length === 0) {
    return { enabled: false, title: 'Dealer gamma levels: no options chain has been captured yet' }
  }
  if (!names.underlyers.includes(name)) {
    return {
      enabled: false,
      title: `Dealer gamma levels exist only for the ${names.underlyers.length} names with an options chain capture; ${name || 'this name'} is not one of them`,
    }
  }
  return { enabled: true, title: 'Dealer gamma: clusters, zero gamma and walls from the options chain' }
}

export type DealerSide = 'POSITIVE' | 'NEGATIVE' | 'ZERO'
/** One band to draw: `tag` G1, G2, ... by share (G1 holds the most gamma), `strength` 0-1 sets how solid it is. */
export type DealerBand = { low: number; high: number; side: DealerSide; tag: string; label: string; rank: number; strength: number }
/** Zero gamma is a line; a wall outside every band is an axis label only (a wall inside a band is named on the band). */
export type DealerLine = { price: number; kind: 'flip' | 'call_wall' | 'put_wall' | 'wall'; title: string; lineVisible: boolean }

/** A price from the read (text or number) as a number; null when missing or not finite, so nothing is drawn for it. */
const finite = (value: string | number | null | undefined) => {
  if (value === null || value === undefined || value === '') return null
  const number = Number(value)
  return Number.isFinite(number) ? number : null
}

const percent = (value: number) => `${Math.round(value * 100)}%`

/** The band's side in its label: +γ (dealer hedging leans against moves), −γ (it follows them). */
export const sideMark = (side: DealerSide) => side === 'POSITIVE' ? '+γ' : side === 'NEGATIVE' ? '−γ' : '0γ'

/** The bands and level lines to draw for one read (nothing when the read or its clusters are unavailable). */
export function dealerOverlay(read: OptionDealerLevels | null | undefined): { bands: DealerBand[]; lines: DealerLine[] } {
  if (!read?.available) return { bands: [], lines: [] }
  const clusters = read.clusters?.available ? read.clusters.clusters : []
  const bands: DealerBand[] = []
  const wallsInBands = new Set<string>()
  for (const cluster of clusters) {
    const low = finite(cluster.band_low), high = finite(cluster.band_high)
    if (low === null || high === null || high < low) continue
    const call = cluster.tags.includes('CALL_WALL'), put = cluster.tags.includes('PUT_WALL')
    if (call) wallsInBands.add('CALL_WALL')
    if (put) wallsInBands.add('PUT_WALL')
    const wall = call && put ? ' · call & put wall' : call ? ' · call wall' : put ? ' · put wall' : ''
    bands.push({ low, high, side: cluster.side, rank: cluster.rank, tag: `G${cluster.rank}`,
      label: `DEALER CLUSTER  ${sideMark(cluster.side)} ${percent(cluster.share)}${wall}`,
      strength: Math.min(1, Math.max(0, cluster.share / 0.3)) })
  }
  bands.sort((a, b) => b.high - a.high)
  const lines: DealerLine[] = []
  const levels = read.levels
  const flip = finite(levels?.flip_spot)
  if (flip !== null) lines.push({ price: flip, kind: 'flip', title: 'Zero G', lineVisible: true })
  const call = wallsInBands.has('CALL_WALL') ? null : finite(levels?.call_wall?.strike)
  const put = wallsInBands.has('PUT_WALL') ? null : finite(levels?.put_wall?.strike)
  if (call !== null && call === put) lines.push({ price: call, kind: 'wall', title: 'Call & put wall', lineVisible: false })
  else {
    if (call !== null) lines.push({ price: call, kind: 'call_wall', title: 'Call wall', lineVisible: false })
    if (put !== null) lines.push({ price: put, kind: 'put_wall', title: 'Put wall', lineVisible: false })
  }
  return { bands, lines }
}

/** Signed compact dollars: +$1.24B, −$786M, +$12.5K. */
export function formatDollars(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return '—'
  const sign = value > 0 ? '+' : value < 0 ? '−' : ''
  const size = Math.abs(value)
  const [scaled, unit] = size >= 1e9 ? [size / 1e9, 'B'] : size >= 1e6 ? [size / 1e6, 'M'] : size >= 1e3 ? [size / 1e3, 'K'] : [size, '']
  const digits = scaled >= 100 || unit === '' ? 0 : scaled >= 10 ? 1 : 2
  return `${sign}$${scaled.toFixed(digits)}${unit}`
}

const NEW_YORK_TIME = new Intl.DateTimeFormat('en-US', { timeZone: 'America/New_York', hour: '2-digit', minute: '2-digit', hourCycle: 'h23' })
const NEW_YORK_DAY = new Intl.DateTimeFormat('en-US', { timeZone: 'America/New_York', month: 'short', day: 'numeric' })

/** "15:55 ET, Nov 25" for a capture time. */
export function captureTime(observedAt: string | null | undefined): string | null {
  if (!observedAt) return null
  const moment = new Date(observedAt)
  if (Number.isNaN(moment.getTime())) return null
  return `${NEW_YORK_TIME.format(moment)} ET, ${NEW_YORK_DAY.format(moment)}`
}

const UNAVAILABLE: Record<string, string> = {
  NO_CHAIN_CAPTURE: 'No options chain capture for this name.',
  NO_CONTRACTS_IN_SCOPE: 'No contracts expire in this range.',
  NO_EXPOSURE_IN_SCOPE: 'No open interest in this range.',
  SCOPE_EXPIRED: 'Every contract in this range has expired for today.',
  SPOT_UNAVAILABLE: 'The chain capture has no spot price.',
}

// Reasons that lower confidence in the levels (warning) and plain notes; unknown reasons are shown as they are.
const QUALITY: Record<string, { warning: boolean; text: string } | null> = {
  LATEST_CAPTURE_NOT_COMPLETE: { warning: true, text: 'The newest chain capture did not complete; this is the last complete one.' },
  SPOT_QUOTE_GAP: { warning: true, text: 'Spot and the option quotes disagree: the shortest expiries are less reliable.' },
  PROVIDER_CROSS_CHECK_DIVERGES: { warning: true, text: 'Our gamma differs from the provider’s by more than 10%.' },
  INSUFFICIENT_CONTRACTS: { warning: true, text: 'Few contracts in this range: the levels are fragile.' },
  INSUFFICIENT_GAMMA_CONTRACTS: { warning: true, text: 'Few contracts in this range: the levels are fragile.' },
  WEIGHT_WITHOUT_GREEKS: { warning: true, text: 'Some open interest has no Greek and is left out.' },
  PARTIAL_GAMMA_RECOMPUTATION: { warning: true, text: 'Some open interest has no Greek and is left out.' },
  NO_FLIP_IN_SEARCH_RANGE: { warning: false, text: 'Net gamma keeps one sign within 20% of spot: no zero-gamma level.' },
  MULTIPLE_FLIP_CANDIDATES: { warning: false, text: 'Net gamma changes sign more than once; Zero G is the crossing nearest spot.' },
  PROVIDER_IV_FALLBACK: { warning: false, text: 'A few contracts use the provider’s IV where ours is missing.' },
  VOLUME_WEIGHT_ESTIMATE: null,
  NO_ELIGIBLE_GAMMA_CONTRACT: null,
}

export type DealerSummary = {
  tone: 'ok' | 'caution' | 'unavailable'
  headline: string
  detail: string | null
  notes: string[]
}

/** The chart's dealer legend for one read. */
export function dealerSummary(read: OptionDealerLevels | null | undefined, scope: OptionExposureScope): DealerSummary {
  if (!read) return { tone: 'unavailable', headline: 'Loading dealer gamma…', detail: null, notes: [] }
  if (!read.available) {
    const headline = UNAVAILABLE[read.reason ?? ''] ?? `Dealer gamma unavailable${read.reason ? ` (${read.reason})` : ''}.`
    return { tone: 'unavailable', headline, detail: null, notes: scope === 'all' ? [] : ['Try All expiries.'] }
  }
  const levels = read.levels
  const regime = levels?.regime_at_spot === 'POSITIVE_GAMMA' ? 'Positive gamma at spot'
    : levels?.regime_at_spot === 'NEGATIVE_GAMMA' ? 'Negative gamma at spot' : 'Gamma at spot undetermined'
  const clusters = read.clusters?.available ? read.clusters.clusters : []
  const count = clusters.length === 1 ? '1 cluster' : `${clusters.length} clusters`
  const headline = `${regime} · net ${formatDollars(levels?.net_gamma_notional_per_percent)} per 1% · ${count}`
  const captured = captureTime(read.observed_at)
  const detail = captured ? `chain captured ${captured}` : null
  const notes: string[] = []
  let caution = false
  for (const reason of read.quality_reasons ?? []) {
    const known = Object.prototype.hasOwnProperty.call(QUALITY, reason) ? QUALITY[reason] : { warning: false, text: reason }
    if (!known || notes.includes(known.text)) continue
    caution = caution || known.warning
    notes.push(known.text)
  }
  if (read.clusters && !read.clusters.available) notes.push(`Clusters unavailable (${read.clusters.reason ?? 'no reason given'}).`)
  else if (clusters.length === 0) notes.push('No price zone holds a concentration of gamma: no cluster drawn.')
  return { tone: caution ? 'caution' : 'ok', headline, detail, notes }
}
