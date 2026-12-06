import axios from 'axios'
import { realtimeCohortId, realtimeOptionsCohortId, realtimeOptionsReadsEnabled } from './portalIdentity'

// Development: uses Vite proxy (/api → localhost:8001)
// Production: set VITE_API_BASE_URL to your backend URL
const API_BASE_URL = import.meta.env.VITE_API_BASE_URL || '/api'

const api = axios.create({
  baseURL: API_BASE_URL,
  timeout: 120000,
})

type StoredReadError = Error & { status?: number }

const storedReadError = (error: unknown): StoredReadError => {
  if (axios.isAxiosError?.(error) && typeof error.response?.data?.detail === 'string') {
    return Object.assign(new Error(error.response.data.detail), {
      status: error.response.status,
    })
  }
  return error instanceof Error ? error : new Error('Stored realtime publication is unavailable')
}

const storedReadStatus = (error: unknown) =>
  axios.isAxiosError?.(error) ? error.response?.status : (error as StoredReadError)?.status

type ApiQueryValue = string | number | boolean | readonly (string | number | boolean)[] | undefined

// Each session has its own cohort, so a read pinned to a past session's snapshot must
// name that session's cohort, not the current one.
const snapshotCohorts = new Map<string, string>()
const rememberSnapshotCohort = (publication?: { snapshot_id?: string | null; cohort_id?: string | null }) => {
  if (publication?.snapshot_id && publication.cohort_id) snapshotCohorts.set(publication.snapshot_id, publication.cohort_id)
}

export const tickerParams = (params?: Record<string, ApiQueryValue>, snapshotId?: string) => {
  if (import.meta.env.VITE_REALTIME_ONLY !== 'true') return params
  // A session read is served from the cohort holding that session, which the API resolves.
  const pinnedCohort = snapshotId !== undefined ? snapshotCohorts.get(snapshotId) : undefined
  const cohort_id = pinnedCohort ?? (params?.session_date === undefined ? realtimeCohortId() : undefined)
  return { ...params, ...(cohort_id ? { cohort_id } : {}), ...(snapshotId !== undefined ? { snapshot_id: snapshotId } : {}) }
}

// Options has its own per-session cohort, so an Equity identity must never reach these reads.
const optionParams = (params?: Record<string, ApiQueryValue>) => {
  if (import.meta.env.VITE_REALTIME_ONLY !== 'true') return params
  const sessionDate = typeof params?.session_date === 'string' ? params.session_date : undefined
  const cohort_id = realtimeOptionsCohortId(sessionDate)
  if (!cohort_id) throw new Error(sessionDate
    ? 'No Options publication is available for the selected session'
    : 'No Options publication is available yet')
  return { ...params, cohort_id }
}

const foreignCohort = (cohortId: string | undefined, sessionDate?: string) => {
  const current = realtimeCohortId()
  return sessionDate === undefined && current !== undefined && cohortId !== current
}

const requireRealtimeOptionsReads = () => {
  if (
    import.meta.env.VITE_REALTIME_ONLY === 'true'
    && !realtimeOptionsReadsEnabled()
  ) throw new Error('Advanced Options stored reads are disabled')
}

export const retainedTickerParams = (params?: Record<string, ApiQueryValue>, snapshotId?: string, closingView = false) =>
  tickerParams(import.meta.env.VITE_REALTIME_ONLY === 'true'
    ? { ...params, read_mode: closingView ? 'session_close' : 'retained' } : params, snapshotId)

export interface TechnicalEvidenceRef {
  cohort_id: string
  evidence_id: string
  evidence_type: 'TRADE_SETUP'
  market_time: string
  payload_sha256: string
  observed_at: string
  published_at: string
}

export interface TickerWorkspacePublication {
  cohort_id: string
  snapshot_id: string
  payload_sha256: string
  ticker: string
  market_time: string
  generated_at: string
  read_at: string
  status: string
  read_mode?: 'RETAINED' | 'SESSION_CLOSE'
  session?: string
  reference_status?: 'CURRENT' | 'UNAVAILABLE'
  action_status?: 'CURRENT' | 'CHANGED'
  current_data_available?: boolean
  section_warnings?: Partial<Record<'reference' | 'actions' | 'market', string>>
  reconstruction?: {
    kind: 'RECONSTRUCTED_RESEARCH'
    session: string
    market_cutoff: string
    input_cutoff: string
    knowledge_cutoff: string
    published_at: string
  }
  evidence_refs: Partial<Record<'30m' | '1h' | '1d' | '1wk' | '1mo', TechnicalEvidenceRef>>
}

export const getTickerWorkspacePublication = async (ticker: string, snapshotId?: string, sessionDate?: string, closingView = false) => {
  try {
    const response = await api.get(`/stock/${ticker}/workspace-publication`, {
      params: retainedTickerParams(sessionDate !== undefined ? { session_date: sessionDate } : undefined, snapshotId, closingView),
    })
    const publication = response.data as TickerWorkspacePublication
    rememberSnapshotCohort(publication)
    if (!publication.snapshot_id || publication.ticker !== ticker.trim().toUpperCase()
      || foreignCohort(publication.cohort_id, sessionDate)
      || (snapshotId !== undefined && publication.snapshot_id !== snapshotId)
      || sessionDate !== undefined && (publication.session !== sessionDate || publication.read_mode !== 'SESSION_CLOSE')
      || closingView && publication.read_mode !== 'SESSION_CLOSE') {
      throw new Error('Ticker publication does not match the requested release')
    }
    return { publication }
  } catch (error) {
    throw storedReadError(error)
  }
}

export interface RotationFact<Value> {
  status: string
  value: Value | null
  reason_codes: string[]
  available_at?: string | null
  market_time?: string | null
  session?: string
  timely_observations?: number
  expected_observations?: number
  last_attempt_at?: string | null
  last_fetch_error?: string
  units?: string
  boundary?: string
  weight?: number
  method?: string
  input_statuses?: string[]
  input_sessions?: Array<string | null>
  input_market_times?: Array<string | null>
  action_review?: Array<{ type: string; effective_date: string; split_from?: number | null; split_to?: number | null; source?: string | null; revision_id: string }>
  split_adjustments?: Array<{ action_revision_id: string; effective_date: string; price_factor: number; reviewed_at: string; review_sha256: string; evidence_url: string }>
  coverage?: Array<{ available: number | null; expected: number | null }>
  source_url?: string
  lineage_ref: string
}

export interface RotationPrices {
  close: number
  direction: string
  ema50: number | null
  ema50_change10: number | null
  moving_average_basis?: 'EMA50' | 'SMA50'
  sma50?: number | null
  sma50_change10?: number | null
  return1: number
  return5: number
  return20: number
  volume: number
  range252_low: number
  range252_high: number
}

export interface RotationValues {
  state: string
  relative1: number
  relative5: number
  relative20: number
  relative_change5: number
  benchmark_return5?: number | null
  absolute_return5: number
  absolute_return20: number
  emerging_leadership: boolean
}

export interface RotationObservation extends RotationFact<RotationValues> {
  persistence?: { status: string; observations: number; confirmed_state: string | null }
}

export interface SectorRotationRow {
  ticker: string
  sector: string
  context: RotationFact<RotationPrices>
  rotation: RotationObservation
  history: RotationObservation[]
}

export interface StockDivergenceRow {
  security_id: string
  security_type: string | null
  ticker: string
  sector: string | null
  proxy: string | null
  context: RotationFact<RotationPrices>
  relative: RotationObservation
  divergence: RotationFact<{ labels: string[]; stock_return: number; sector_return: number }>
}

export interface BondComparisonStatistics {
  expected_pairs: number
  matched_pairs: number
  coverage_fraction: number | null
  pearson: number | null
  spearman: number | null
  directional_agreement: number | null
  nonzero_pairs: number
  tied_or_zero_pairs: number
  correlation_status: string
}

export interface BondComparisonView {
  status: string
  reason_codes?: string[]
  period_start?: string
  period_end?: string
  cutoff?: string
  report_sha256?: string
  input_sha256?: string
  reference?: { status: string; series_id: string; received_at: string | null; last_observation?: string; response_sha256: string | null }
  summary?: Record<string, Record<'rolling' | 'nonoverlapping' | 'first_half' | 'second_half', BondComparisonStatistics>>
  current_proxy?: RotationFact<Record<string, number | string | null>>
  limitations?: string[]
  largest_direction_disagreements?: Array<{ session: string; start_session: string; horizon: number; hyg_return: number; lqd_return: number; proxy_pp: number; oas_change_bps: number; known_distribution_dates: string[] }>
}

export interface MarketConditionsResponse {
  status: string
  price_basis?: string
  split_review_sha256?: string | null
  session?: string
  as_of?: string
  capture_age_seconds?: number
  stale?: boolean
  expected_session?: string
  market?: RotationFact<{ direction: string }>
  benchmarks: Record<string, RotationFact<RotationPrices>>
  sectors: SectorRotationRow[]
  stocks: StockDivergenceRow[]
  coverage?: { expected_sectors: number; ready_sectors: number; expected_stocks: number; stock_states: Record<string, number> }
  warnings?: string[]
  snapshot_sha256?: string
  refresh_mode?: string
  additional_context?: Record<string, RotationFact<Record<string, number | string | null>>>
  intraday_volumes?: Record<string, RotationFact<{ cumulative_volume: number; average_volume20: number; relative_volume: number }>>
  bond_comparison?: BondComparisonView
  score_components?: Record<string, RotationFact<{ score: number; weight: number; contribution: number }>>
  sector_option_activity?: Record<string, RotationFact<{ call_volume: number; put_volume: number; call_premium: number; put_premium: number; put_call_volume_ratio: number | null }>>
  etf_creations?: Record<string, RotationFact<{ net_creations_usd: number; share_change: number; nav: number; shares_outstanding: number; previous_session: string }>>
}

export interface MarketBoardRotation {
  state: string
  trail: Array<{ session: string; strength: number; change: number }>
}

export interface MarketBoardInstrument {
  key: string
  ticker: string | null
  label: string
  kind: 'BENCHMARK' | 'SECTOR_ETF' | 'ETF' | 'STOCK' | 'SECTOR'
  sector: string | null
  sector_key: string | null
  proxy: string | null
  members?: string[]
  advancing?: number
  declining?: number
  close?: number | null
  session?: string | null
  return1: number | null
  relative_volume?: number | null
  range252?: { low: number | null; high: number | null; position: number | null }
  above_sma?: Record<string, boolean | null>
  returns?: Record<string, number | null>
  relative?: Record<string, Record<string, number | null>>
  statistics?: Record<string, { beta: number | null; correlation: number | null; sessions: number }>
  rotation?: Record<string, MarketBoardRotation | null>
  volatility20?: number | null
  series?: Array<number | null>
}

export interface MarketBoardSeasonMonth {
  month: number
  observations: number
  average: number | null
  median: number | null
  positive_fraction: number | null
  best: number | null
  worst: number | null
  years: Array<[number, number]>
}

export interface MarketBoardSeasonality {
  months: MarketBoardSeasonMonth[]
  current: { month: number; year: number; value: number | null }
  first_month: string | null
  observations: number
}

export interface MarketBoardBreadth {
  stocks: number
  advancing: number
  declining: number
  unchanged: number
  sma20: { above: number; evaluated: number }
  sma50: { above: number; evaluated: number }
  sma200: { above: number; evaluated: number }
  near_high: number
  near_low: number
  near_extreme_fraction: number
  /** `above_average200` (Dec 2): the share above their own 200-session average; absent from an API before that. */
  history: Array<{ session: string; above_average50: number | null; above_average200?: number | null; advancing: number; declining: number; advance_decline_line: number }>
}

/** Dec 2: one broad index of the market regime block. */
export interface MarketBoardRegimeMarket {
  ticker: string
  label: string
  /** Against its own 200-session average; `complete` false = the run reaches the first session the average is known for. */
  trend: { above: boolean; average: number; distance: number; sessions: number; since: string; complete: boolean } | null
  /** The session's move against the median size of the moves before it; `state` null until enough sessions are stored. */
  day: { move: number; usual_move: number | null; sessions: number; state: 'CALM' | 'VOLATILE' | null } | null
  /** Its average move on the reference index's calm and volatile sessions. */
  typical_move: { calm: number | null; volatile: number | null; calm_sessions: number; volatile_sessions: number }
  /** The 200-session average, aligned with `calendar`. */
  average_series: Array<number | null>
  /** Dec 5: the 20- and 50-session averages, aligned the same way (absent from an older API). */
  average20_series?: Array<number | null>
  average50_series?: Array<number | null>
}

export interface MarketBoardResponse {
  contract: string
  status: string
  stale: boolean
  session: string
  expected_session: string
  as_of: string
  /** Nov 25: present while the rows show the running session's price; the completed session the daily bars end with. */
  bar_date?: string
  generated_at: string
  snapshot_id: string
  benchmarks: string[]
  calendar: string[]
  daily_sessions: number
  instruments: MarketBoardInstrument[]
  breadth: MarketBoardBreadth | null
  /** Dec 2: the market regime; absent from an API before that. */
  regime?: { reference: string; markets: MarketBoardRegimeMarket[] } | null
  seasonality: Record<string, MarketBoardSeasonality>
  weekdays: Record<string, Array<{ weekday: number; observations: number; average: number | null; positive_fraction: number | null }>>
  definitions: { horizons: number[]; relative_horizons: number[]; rotation_window: number; rotation_step: number; statistics_window: number; volatility_window: number; breadth_average: number; regime_average?: number; usual_move_sessions?: number; usual_move_minimum?: number }
  unavailable: Record<string, string>
  unclassified: string[]
}

/** Nov 24: the Market Conditions board, computed by the API from stored daily and monthly bars. */
export const getMarketBoard = async (): Promise<MarketBoardResponse> => {
  const response = await api.get('/stocks/market-board', { params: tickerParams() })
    .catch(error => { throw storedReadError(error) })
  return response.data
}

/** Dec 5 (user, Sector Intelligence): the earnings dates of one sector's stocks from their published ticker calendars
 * (backend `sector_earnings`). A member's `state`: SCHEDULED (a date in the window), NONE_IN_WINDOW (earnings coverage,
 * no date), NO_COVERAGE (the provider did not answer: unknown, not "no earnings"), NOT_PUBLISHED (no workspace). Past
 * events are reports of the last week. */
export interface SectorEarningsEvent { ticker: string; date: string; time_precision: string; status: string; past: boolean }
export interface SectorEarningsRead {
  contract: 'sector-earnings-v1'; source: string; as_of: string
  window: { start: string; today: string; end: string }
  events: SectorEarningsEvent[]
  members: Record<string, { state: 'SCHEDULED' | 'NONE_IN_WINDOW' | 'NO_COVERAGE' | 'NOT_PUBLISHED'; coverage_end: string | null }>
  truncated: boolean
}

export const getSectorEarnings = async (tickers: string[], daysForward = 30): Promise<SectorEarningsRead> => {
  const response = await api.get('/stocks/earnings-calendar', { params: tickerParams({ tickers: tickers.join(','), days_forward: daysForward }) })
    .catch(error => { throw storedReadError(error) })
  return response.data
}

/** Stocks Research (stock-research-v1): one stock's trend, direction, volatility, relative strength, per-session
 * strategy states and what followed them, from completed daily bars and the recorded strategy states. A lane cell is [direction (1 long, -1 short, 0 none),
 * strength (2 = active setup, 1 = context only, 0 = nothing)]. */
export type StockResearchCell = [number, number]
export interface StockResearchStats { n: number; hit: number | null; median: number | null; average: number | null; excess: number | null }
export interface StockResearchRelative {
  benchmark: string; relative: Record<string, number | null>; beta: number | null; correlation: number | null
  ratio_trend: 'RISING' | 'FALLING' | null; ratio_high_60: boolean; ratio_low_60: boolean; closes: Array<number | null>
}
export interface StockResearchEvidence { group: string; name: string; value: string; lean: number }
export interface StockResearchLevel { price: number; top: number | null; label: string; kind: string; distance: number | null }
export interface StockResearchStrategy {
  key: string; label: string; direction: number; strength: number; state: string; evaluated: boolean; run: number; previous: string | null; active_20: number
  detail: Record<string, string | number | boolean | string[] | null> | null
}
/** How much strategy history is recorded for the stock: `current` = the newest states describe its last bar;
 * `reconstructed` = some sessions were re-evaluated later from stored bars rather than recorded on the day. */
export interface StockResearchFacts {
  available: boolean; sessions: number; first: string | null; latest: string | null; current: boolean; reconstructed: boolean; rule_version: string
}
export interface StockResearchResponse {
  contract: string; ticker: string; sector: string | null; kind: 'STOCK' | 'ETF'; session: string; sessions: string[]
  close: Array<number | null>; volume: number[]; series: Record<string, Array<number | null>>; trend: Array<number | null>
  lanes: Array<{ key: string; label: string; cells: StockResearchCell[]; states: string[]; evaluated: boolean[] }>
  reads: {
    trend: { state: number | null; label: string; sessions: number; adx: number | null; strength: string | null; slope50: number | null
      distance: Record<string, number | null>; range_position: number | null; high_52w: number | null; low_52w: number | null }
    direction: { label: string; long: number; short: number; neutral: number; net: number; evidence: StockResearchEvidence[] }
    volatility: { hv20: number | null; hv60: number | null; hv_percentile: number | null; atr_pct: number | null; bb_width: number | null
      bb_width_percentile: number | null; state: string | null; direction: string | null; expected_move_1d: number | null; expected_move_5d: number | null }
    relative: { benchmarks: StockResearchRelative[]; sector_etf: string | null; rank_60: number | null }
  }
  strategies: StockResearchStrategy[]
  outcomes: Array<{ key: string; label: string; long_entries: number; short_entries: number
    stock: Record<string, StockResearchStats>; all: Record<string, StockResearchStats> }>
  levels: StockResearchLevel[]
  seasonality: MarketBoardSeasonality | null
  horizons: number[]
  facts: StockResearchFacts
}
export interface StockResearchBoardRow {
  ticker: string; sector: string | null; kind: 'STOCK' | 'ETF'; session: string; close: number | null; change: number | null
  trend: number | null; trend_label: string; trend_sessions: number; adx: number | null; net: number; direction: string
  hv20: number | null; hv_percentile: number | null; volatility_state: string | null; relative: Record<string, number | null>
  sector_etf: string | null; rank_60: number | null; lanes: Record<string, StockResearchCell[]>
  active_long: number; active_short: number; new_today: string[]
  /** The fields the All Tickers table scans and sorts on. */
  volume: number; relative_volume: number | null; returns: Record<string, number | null>; distance: Record<string, number | null>; slope50: number | null
  rsi: number | null; macd: { above: boolean; rising: boolean; lean: number } | null; atr_pct: number | null; band_rank: number | null
  range_position: number | null; from_high: number | null; from_low: number | null
  strength: Record<string, Record<string, number | null>>; beta: number | null; spark: Array<number | null>
  /** Distance of the price from the 50 and 200-week averages. */
  weekly: Record<string, number | null>
  /** The row's price fields use today's price so far (its `session` is then today, not the last completed bar). */
  live: boolean
}
export interface StockResearchBoard {
  contract: string; session: string | null; sessions: string[]; strategies: Array<{ key: string; label: string }>; rows: StockResearchBoardRow[]
  unavailable: string[]
  facts: { available: boolean; latest: string | null; reconstructed: boolean; rule_version: string; reason?: string | null }
  /** Set during a session: the rows' price fields follow today's price as of this window. */
  live: { session: string; tickers: number; as_of: string | null } | null
}

export const getStockResearch = async (ticker: string): Promise<StockResearchResponse> => {
  const response = await api.get('/stocks/research', { params: tickerParams({ ticker }) }).catch(error => { throw storedReadError(error) })
  return response.data
}

export const getStockResearchBoard = async (): Promise<StockResearchBoard> => {
  const response = await api.get('/stocks/research/board', { params: tickerParams() }).catch(error => { throw storedReadError(error) })
  return response.data
}

export interface OptionsTideBucket {
  time: number
  call_net_premium: number
  put_net_premium: number
  cumulative_call_net_premium: number
  cumulative_put_net_premium: number
  cumulative_net_volume: number
}

export interface OptionsTideRead {
  contract: string
  available: boolean
  reason: string | null
  underlyer: string
  underlyers: string[]
  session_date: string | null
  bucket_seconds: number
  buckets: OptionsTideBucket[]
  totals: {
    call_net_premium: number; put_net_premium: number; net_volume: number; prints: number; prints_in_net: number
    premium_in_net: number; premium_inside_spread: number; premium_multi_leg: number; premium_other: number
    premium_in_net_fraction: number | null
  } | null
  observed_through: string | null
  definition: string
}

export type OptionExposureLevels = Pick<OptionExposureRead, 'available' | 'reason' | 'underlyer' | 'session_date' | 'observed_at' | 'spot' | 'levels'>

/** Nov 24: the gamma levels of the exposure read alone (spot, regime, flip, walls), for pages that show only those. */
export const getOptionExposureLevels = async (underlyer: string): Promise<OptionExposureLevels> => {
  requireRealtimeOptionsReads()
  const response = await api.get('/options/exposure/levels', { params: optionParams({ underlyer }) })
    .catch(error => { throw storedReadError(error) })
  return response.data
}

/** Nov 26: one dealer gamma band (rule `dealer-clusters-v1`, backend `options_dealer_clusters`). Place and share come
 * from gross gamma; `side` depends on the stated dealer convention (long calls, short puts). */
export interface OptionDealerCluster {
  rank: number
  low_strike: string
  high_strike: string
  band_low: string
  band_high: string
  center: string
  share: number
  gross: number
  net: number
  call: number
  put: number
  net_share: number
  side: 'POSITIVE' | 'NEGATIVE' | 'ZERO'
  strikes: number
  distance_to_spot_fraction: number
  contains_spot: boolean
  tags: Array<'CALL_WALL' | 'PUT_WALL' | 'PEAK_GAMMA' | 'FLIP_INSIDE'>
}

export interface OptionDealerClusters {
  version: string
  available: boolean
  reason: string | null
  clusters: OptionDealerCluster[]
  clustered_share?: number
  gross?: number
}

export type OptionDealerLevels = OptionExposureLevels
  & Partial<Pick<OptionExposureRead, 'scope' | 'quality_reasons' | 'capture' | 'phase'>>
  & { clusters?: OptionDealerClusters }

/** Nov 26 (user, ticker chart): the levels read with the dealer gamma bands, for one expiry scope. */
export const getOptionDealerLevels = async (underlyer: string, scope: OptionExposureScope): Promise<OptionDealerLevels> => {
  requireRealtimeOptionsReads()
  const response = await api.get('/options/exposure/levels', { params: optionParams({ underlyer, scope, clusters: true }) })
    .catch(error => { throw storedReadError(error) })
  return response.data
}

export interface OptionExposureNames {
  contract: 'options-exposure-names-v1'
  available: boolean
  reason: string | null
  session_date: string | null
  underlyers: string[]
}

/** Nov 26: the names with a complete chain capture in the newest session, i.e. whose dealer gamma levels exist. */
export const getOptionExposureNames = async (): Promise<OptionExposureNames> => {
  requireRealtimeOptionsReads()
  const response = await api.get('/options/exposure/names', { params: optionParams() })
    .catch(error => { throw storedReadError(error) })
  return response.data
}

/** Nov 24: premium and contracts traded at the ask minus at the bid, calls and puts, from the stored option prints. */
export const getOptionsTide = async (underlyer: string): Promise<OptionsTideRead> => {
  requireRealtimeOptionsReads()
  const response = await api.get('/options/tide', { params: optionParams({ underlyer }) })
    .catch(error => { throw storedReadError(error) })
  return response.data
}

export interface IndexBandLeg { contract: string; strike: number; bid: number; ask: number; delta: number | null; quote_at: string | null }
/** Nov 30: SPY / QQQ against the intraday noise band (backend `options_index_band_read`). An observation. */
export interface IndexBandRead {
  contract: string; underlyer: string; available: boolean; reason: string | null; note: string
  session_date?: string; full_sessions?: number; as_of?: string; price?: number; open?: number; prior_close?: number
  upper?: number; lower?: number; position?: 'ABOVE' | 'BELOW' | 'INSIDE'
  signal?: { side: 1 | -1; close: number; bar_end: string; move_since_fraction: number } | null
  same_day: { observed_at: string; call: IndexBandLeg | null; put: IndexBandLeg | null } | null
}

/** Dec 5 (user): the options-implied range of each next session, week and month for SPY / QQQ. */
export type ExpectedMovePeriod = 'daily' | 'weekly' | 'monthly'
export interface ExpectedMoveBand {
  anchor_session: string; close: number; start: string; end: string; expiry: string | null; strike: number | null
  move: number | null; move_fraction: number | null; upper: number | null; lower: number | null; wide: boolean | null
  quote_at: string | null; reason: string | null
  outcome: { complete: boolean; sessions: number; high: number; low: number; last_close: number; touched_upper: boolean
    touched_lower: boolean; closed: 'ABOVE' | 'BELOW' | 'INSIDE' } | null
}
export interface ExpectedMovesRead {
  contract: string; underlyer: string; periods: ExpectedMovePeriod[]; note: string; reason: string | null
  bars: Array<{ session: string; open: number; high: number; low: number; close: number }>
  bands: Record<ExpectedMovePeriod, ExpectedMoveBand[]>
}

export const getExpectedMoves = async (underlyer: string): Promise<ExpectedMovesRead> => {
  const response = await api.get('/stocks/expected-moves', { params: { underlyer } })
    .catch(error => { throw storedReadError(error) })
  return response.data
}

/** Dec 5 (user, Market Conditions): 30-day at-the-money IV with its rank and percentile over 252 sessions. */
export interface IndexVolatilityRead {
  contract: string; underlyer: string; tenor_days: number; available: boolean; reason: string | null; note: string
  history_label: string
  current: { session: string; iv: number; source: 'RECONSTRUCTED' | 'CHAIN' | 'LIVE' } | null
  lookback: { sessions: number; with_value: number; missing: number; start: string | null; end: string | null
    low: number | null; high: number | null; iv_rank: number | null; iv_percentile: number | null }
  sources: string[]
  series: Array<{ session: string; iv: number | null; source: string }>
}

export const getIndexVolatility = async (underlyer: string): Promise<IndexVolatilityRead> => {
  const response = await api.get('/options/index-volatility', { params: { underlyer } })
    .catch(error => { throw storedReadError(error) })
  return response.data
}

/** Nov 30: only SPY and QQQ have this read. */
export const getIndexBand = async (underlyer: string): Promise<IndexBandRead> => {
  const response = await api.get('/stocks/index-band', { params: { underlyer } })
    .catch(error => { throw storedReadError(error) })
  return response.data
}

export const getMarketConditions = async (): Promise<MarketConditionsResponse> => {
  const response = await api.get('/stocks/market-conditions')
  return response.data
}

export interface MarketNotificationWindow {
  calendar: 'XNYS'
  checked_at: string
  session: string
  is_trading_session: boolean
  notifications_enabled: boolean
  session_open: string | null
  session_close: string | null
}

export const fetchMarketNotificationWindow = async (): Promise<MarketNotificationWindow> => {
  const response = await api.get('/equity/notification-window')
  const result = response.data as MarketNotificationWindow
  if (result.calendar !== 'XNYS' || typeof result.notifications_enabled !== 'boolean'
    || typeof result.is_trading_session !== 'boolean' || !Number.isFinite(Date.parse(result.checked_at))
    || result.is_trading_session && (!result.session_open || !result.session_close
      || !Number.isFinite(Date.parse(result.session_open)) || !Number.isFinite(Date.parse(result.session_close)))) {
    throw new Error('Exchange notification window is unavailable')
  }
  return result
}

export interface MaterializationStatus {
  status: 'READY' | 'STALE' | 'EXPIRED' | 'UNAVAILABLE'
  checked_at: string
  max_serveable_stale_sessions: number
  staleness_sessions: number
  last_market_time: string | null
  oldest_stale_market_time: string | null
  stale_intervals: string[]
  pipeline_active?: boolean
  active_intervals?: string[]
  source?: string
  ticker_count?: number
  serving_latest_available?: boolean
  retained_setup_generated_at?: string | null
  /** Ticker pages: timeframes whose setup is withheld by design, with the backend reason (see `setupReasonNote`). */
  interval_notes?: Record<string, string>
}

/* P1-2 (Nov 28 fix session): setup reasons the backend gives by design, not because data is late
   (realtime/ticker_projection.py). The Nov 27 live portal showed "STALE DATA ... Behind within the current session" on
   SNDK / APH / MNST / CRWV / GEV for these although every published timeframe was current. They are a note on the
   timeframe; any other reason (for example RETAINED_INTERVAL_UNAVAILABLE: no retained bars at all) still marks the
   ticker UNAVAILABLE. No switch: the frontend image is the unit (undo = the previous frontend image). */
const SETUP_REASON_NOTES: Readonly<Record<string, string>> = {
  // TP6 / G95: a split inside the raw intraday window mixes price scales, so the hourly and 30-minute setups are withheld.
  RAW_SPLIT_WINDOW_REVIEW: 'Withheld by design: a stock split falls inside this timeframe’s intraday history, so its bars are on two price scales. The daily, weekly and monthly reads are split-adjusted.',
  // Fewer than the 50 bars a setup needs (a recent listing or spin-off at the monthly timeframe).
  SETUP_HISTORY_SHORT: 'Not computed by design: this timeframe has fewer than the 50 bars of history a setup needs.',
}

/** The plain-language note for a by-design setup reason, or null when the reason means missing or late data. */
export const setupReasonNote = (reason: string | null | undefined): string | null =>
  reason && Object.prototype.hasOwnProperty.call(SETUP_REASON_NOTES, reason) ? SETUP_REASON_NOTES[reason] : null

export const fetchScreeningMaterializationStatus = async (): Promise<MaterializationStatus> => {
  const response = await api.get('/stocks/screening/status', {
    params: tickerParams({ read_mode: 'retained' }),
  })
  return response.data
}

// Nov 10 (live): Options releases come every 5 minutes and a window takes up to about 2 minutes to publish, with
// cutoffs sometimes 6 minutes apart, so a current release is normally up to about 8 minutes old. The page used 5
// minutes and showed STALE for part of every cycle. 10 minutes still flags one missed window. The server's own
// `stale` flag only turns after the release's valid_until (session close + 35 min), so the age check stays.
export const OPTIONS_RELEASE_STALE_AFTER_MS = 10 * 60 * 1000

export const fetchOptionsMaterializationStatus = async (
  expectedSession: string,
  checkedAt: string,
): Promise<MaterializationStatus> => {
  requireRealtimeOptionsReads()
  const envelope = await getOptionFlow()
  const checked = Date.parse(checkedAt)
  const marketTime = envelope.as_of
  const generatedAt = typeof envelope.generated_at === 'string'
    ? envelope.generated_at
    : new Date(envelope.generated_at).toISOString()
  if (!envelope.available || !marketTime || !Number.isFinite(Date.parse(marketTime))) {
    return {
      status: 'UNAVAILABLE',
      checked_at: checkedAt,
      max_serveable_stale_sessions: 5,
      staleness_sessions: 0,
      last_market_time: marketTime,
      oldest_stale_market_time: marketTime,
      stale_intervals: ['options'],
      pipeline_active: false,
      active_intervals: [],
      source: 'OPTIONS_RETAINED_RELEASE',
      serving_latest_available: envelope.serving_latest_available ?? true,
      retained_setup_generated_at: generatedAt,
    }
  }
  const sessionParts = new Intl.DateTimeFormat('en-US', {
    timeZone: 'America/New_York',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  }).formatToParts(new Date(marketTime))
  const sessionPart = (type: Intl.DateTimeFormatPartTypes) =>
    sessionParts.find(part => part.type === type)?.value ?? ''
  const sourceSession = `${sessionPart('year')}-${sessionPart('month')}-${sessionPart('day')}`
  const age = checked - Date.parse(marketTime)
  const retainedSession = envelope.retained_session_date || sourceSession
  const sessionsBehind = retainedSession < expectedSession ? 1 : 0
  const status: MaterializationStatus['status'] = sessionsBehind
    ? 'EXPIRED'
    : envelope.stale === true || age > OPTIONS_RELEASE_STALE_AFTER_MS
      ? 'STALE'
      : 'READY'
  return {
    status,
    checked_at: checkedAt,
    max_serveable_stale_sessions: 5,
    staleness_sessions: sessionsBehind,
    last_market_time: marketTime,
    // The last published market time; valid_until is the release's expiry, not a publication time.
    oldest_stale_market_time: status === 'READY' ? null : marketTime,
    stale_intervals: status === 'READY' ? [] : ['options'],
    pipeline_active: false,
    active_intervals: [],
    source: 'OPTIONS_RETAINED_RELEASE',
    serving_latest_available: envelope.serving_latest_available ?? status !== 'READY',
    retained_setup_generated_at: generatedAt,
  }
}

export const fetchMaterializationStatus = async (snapshotId?: string, ticker?: string, dailyStrategies = false, interval: StrategyInterval = '1d'): Promise<MaterializationStatus> => {
  if (import.meta.env.VITE_REALTIME_ONLY === 'true' && dailyStrategies) {
    try {
      const publication = await resolveDailyStrategyPublication(snapshotId, interval)
      if (publication.staleness_sessions === undefined || publication.max_serveable_stale_sessions === undefined) {
        throw new Error('Independent strategy freshness metadata is unavailable')
      }
      return { status: publication.status, checked_at: publication.read_at, source: publication.release_type,
        max_serveable_stale_sessions: publication.max_serveable_stale_sessions,
        staleness_sessions: publication.staleness_sessions, last_market_time: publication.market_time,
        oldest_stale_market_time: publication.status === 'READY' ? null : publication.market_time,
        stale_intervals: publication.status === 'READY' ? [] : [interval], pipeline_active: false, active_intervals: [],
        retained_setup_generated_at: publication.generated_at }
    } catch (error) {
      if (storedReadStatus(error) !== 503 || interval !== '1d' || snapshotId !== undefined) throw error
      const response = await api.get('/equity/materialization-status', {
        params: tickerParams(),
      })
      return response.data
    }
  }
  if (import.meta.env.VITE_REALTIME_ONLY === 'true' && ticker) {
    const { publication } = await getTickerWorkspacePublication(ticker, snapshotId)
    const setup = await getMultiTradeSetup(ticker, false, publication.snapshot_id)
    if (setup.ticker !== publication.ticker || setup.as_of !== publication.generated_at) {
      throw new Error('Ticker freshness response does not match the selected publication')
    }
    const metrics = Object.entries(setup.setup_read_metrics ?? {})
    if (metrics.length === 0) throw new Error('Ticker publication freshness metadata is unavailable')
    const severity = { READY: 0, STALE: 1, EXPIRED: 2, UNAVAILABLE: 3 }
    const status = metrics.reduce<MaterializationStatus['status']>((worst, [, metric]) => {
      const state = metric.status === 'MISSING' ? 'UNAVAILABLE' : metric.status
      if (!(state in severity)) throw new Error('Ticker publication freshness state is invalid')
      return severity[state] > severity[worst] ? state : worst
    }, 'READY')
    const stale = metrics.filter(([, metric]) => metric.status !== 'READY')
    // P1-2 (Nov 28): a timeframe withheld by design is a note on that timeframe, not staleness or unavailability.
    const reasons = Object.entries(setup.errors ?? {})
    const unavailableIntervals = reasons.filter(([, reason]) => setupReasonNote(reason) === null).map(([interval]) => interval)
    const notes = reasons.filter(([, reason]) => setupReasonNote(reason) !== null)
    const oldest = stale.map(([, metric]) => metric.market_time).filter((value): value is string => !!value)
      .sort((left, right) => Date.parse(left) - Date.parse(right))[0]
    return {
      ...(notes.length ? { interval_notes: Object.fromEntries(notes) } : {}),
      status: unavailableIntervals.length ? 'UNAVAILABLE' : status,
      checked_at: publication.read_at, source: 'TICKER_WORKSPACE_V1', ticker_count: 1,
      max_serveable_stale_sessions: Math.max(...metrics.map(([, metric]) => metric.max_serveable_stale_sessions ?? 0)),
      staleness_sessions: Math.max(...metrics.map(([, metric]) => metric.staleness_sessions ?? 0)),
      last_market_time: publication.market_time, oldest_stale_market_time: oldest ?? null,
      stale_intervals: Array.from(new Set([...stale.map(([interval]) => interval), ...unavailableIntervals])),
      retained_setup_generated_at: publication.generated_at,
    }
  }
  const params = import.meta.env.VITE_REALTIME_ONLY === 'true' && snapshotId ? { snapshot_id: snapshotId } : undefined
  const response = await api.get('/equity/materialization-status', { params: tickerParams(params) })
  const status = response.data as MaterializationStatus
  if (status.pipeline_active !== undefined) return status
  const health = await api.get('/equity/health')
  const activeIntervals = Array.from(new Set<string>(
    (health.data.recent_runs || [])
      .filter((run: { status?: string }) => run.status === 'PENDING' || run.status === 'RUNNING')
      .map((run: { interval: string }) => run.interval),
  )).sort()
  return { ...status, pipeline_active: activeIntervals.length > 0, active_intervals: activeIntervals }
}

export interface GapResult {
  ticker: string
  gap_type: string
  gap_low: number
  gap_high: number
  last_close: number
  current_open: number
  current_high: number
  current_low: number
  trend: string
  gap_diff: number
  gap_pct: number
  gap_atr_ratio: number
  gap_date: string
  entry_direction: string | null
  gap_direction?: 'UP' | 'DOWN'
  gap_lifecycle?: 'OPEN' | 'PARTIALLY_FILLED' | 'FILLED' | 'SAME_SESSION_FADE' | 'FAILED'
  gap_classification?: 'BREAKAWAY' | 'CONTINUATION' | 'EXHAUSTION_WATCH' | 'COMMON' | 'UNCLASSIFIED'
  classification_confidence?: 'MODERATE' | 'LIMITED'
  classification_reason_codes?: string[]
  formation_trend?: 'BULLISH' | 'BEARISH' | 'SIDEWAYS' | 'UNKNOWN'
  formation_relative_volume?: number | null
  opening_gap_pct?: number
  full_gap_pct?: number
  fill_pct?: number
  fill_target?: number
  first_fill_date?: string | null
  gap_age_bars?: number
  gap_age_sessions?: number
  range_gap_survived?: boolean
}

export interface FVGResult {
  ticker: string
  fvg_type: string
  status: string
  fvg_low: number
  fvg_high: number
  fvg_size: number
  fvg_pct: number
  atr_ratio: number
  last_close: number
  current_open: number
  current_high: number
  current_low: number
  proximity: string
  trend: string
  trend_aligned: boolean
  gap_date: string
  streak_count: number
  streak_direction: string | null
  bull_unmitigated: number
  bear_unmitigated: number
  total_fvgs: number
}

export interface FVGScanResponse extends DailyScannerCoverage {
  publication?: DashboardPublication
  scanner_basis?: ScannerBasis
  scan_datetime: string
  interval: string
  lookback: number
  total_scanned: number
  total_signals: number
  results_by_type: { [key: string]: FVGResult[] }
  results: FVGResult[]
}

export interface MAResult {
  ticker: string
  signal: string
  short_ma: number
  long_ma: number
  last_close: number
  ma_spread_pct: number
  price_vs_short_pct: number
  price_vs_long_pct: number
  days_since_cross: number | null
  crossover_date: string | null
  price_at_cross: number | null
  price_change_since_cross_pct: number | null
  weekly_short_ma: number | null
  weekly_long_ma: number | null
  weekly_spread_pct: number | null
  weekly_signal: string | null
  markers: string[]
  date: string
}

export interface MomentumPullbackResult {
  ticker: string
  last_close: number
  grade: string
  score: number
  daily_stack: boolean
  stack_count: number
  weekly_stack: boolean
  above_sma200: boolean
  sma200: number
  stoch_k: number
  stoch_d: number
  adx: number
  atr: number
  ema21: number
  dist_to_ema21_pct: number
  rubber_band: boolean
  rel_volume: number
  volume: number
  avg_volume: number
  rsi: number
  date: string
}

// Streak Analysis
export interface StreakResult {
  ticker: string
  days_matched: number
  total_days: number
  consistency: number
  dates_matched: string[]
  gap_analysis?: GapStreakAnalysis
  ma_analysis?: MaStreakAnalysis
  fib_analysis?: FibStreakAnalysis
}

export interface GapDailyDetail {
  gap_types: string[]
  gap_count: number
  freshest_gap_age: number | null
  nearest_distance_pct: number | null
  new_gaps: number
  volume_ratio: number | null
  last_close: number
}

export interface GapStreakAnalysis {
  freshest_gap_age: number | null
  freshness: string
  fill_progress: string
  fill_distances: number[]
  new_gaps_in_window: number
  type_sequence: string[]
  transition_summary: string
  avg_volume_ratio: number | null
  daily_details: Record<string, GapDailyDetail>
}

export interface MaDailyDetail {
  signal: string
  ma_spread_pct: number
  price_vs_short_pct: number
  price_vs_long_pct: number
  days_since_cross: number | null
  price_change_since_cross_pct: number | null
  volume_ratio: number | null
  markers: string[]
  last_close: number
  weekly_signal: string | null
  weekly_spread_pct: number | null
}

export interface MaStreakAnalysis {
  direction: string
  spread_trend: string
  spreads: number[]
  price_momentum: string
  price_changes: number[]
  signal_sequence: string[]
  signal_flow: string
  avg_volume_ratio: number | null
  days_since_cross: number | null
  markers: string[]
  weekly_alignment: string
  weekly_signal: string | null
  weekly_spread_pct: number | null
  weekly_spreads: number[]
  weekly_spread_trend: string
  daily_details: Record<string, MaDailyDetail>
}

export interface FibDailyDetail {
  signal: string
  nearest_level: string
  distance_pct: number
  retracement_pct: number
  zone: string
  trend_direction: string
  swing_high: number
  swing_low: number
  swing_size_pct: number
  last_close: number
  volume_ratio: number | null
}

export interface FibStreakAnalysis {
  dominant_level: string
  level_stability: string
  level_sequence: string[]
  proximity_trend: string
  distances: number[]
  depth_trend: string
  retrace_pcts: number[]
  trend_consistency: string
  signal_flow: string
  signal_sequence: string[]
  avg_volume_ratio: number | null
  pivot_stable: boolean
  daily_details: Record<string, FibDailyDetail>
}

export interface StreakResponse {
  strategy: string
  streak_days: number
  scan_dates: string[]
  total_scanned: number
  total_with_signals: number
  results: StreakResult[]
}

export interface GapScanResponse extends DailyScannerCoverage {
  publication?: DashboardPublication
  scanner_basis?: ScannerBasis
  scan_datetime: string
  total_scanned: number
  total_signals: number
  results_by_type: { [key: string]: GapResult[] }
  results: GapResult[]
}

export interface MAScanResponse extends DailyScannerCoverage {
  publication?: DashboardPublication
  scanner_basis?: ScannerBasis
  scan_datetime: string
  total_scanned: number
  total_signals: number
  short_period: number
  long_period: number
  results_by_signal: { [key: string]: MAResult[] }
  results: MAResult[]
}

export interface MomentumPullbackScanResponse extends DailyScannerCoverage {
  publication?: DashboardPublication
  scanner_basis?: ScannerBasis
  scan_datetime: string
  total_scanned: number
  total_signals: number
  results: MomentumPullbackResult[]
}

export interface BearishBounceResult {
  ticker: string
  last_close: number
  grade: string
  score: number
  daily_stack: boolean
  stack_count: number
  weekly_stack: boolean
  below_sma200: boolean
  sma200: number
  stoch_k: number
  stoch_d: number
  adx: number
  atr: number
  ema21: number
  dist_to_ema21_pct: number
  rubber_band: boolean
  rel_volume: number
  volume: number
  avg_volume: number
  rsi: number
  date: string
}

export interface BearishBounceScanResponse extends DailyScannerCoverage {
  publication?: DashboardPublication
  scanner_basis?: ScannerBasis
  scan_datetime: string
  total_scanned: number
  total_signals: number
  results: BearishBounceResult[]
}

export interface FibTarget {
  level: string
  price: number
  pct?: number
}

export interface FibExtension {
  level: string
  price: number
}

export interface FibLevel {
  name: string
  price: number
}

export interface FibNearestLevel {
  name: string
  price: number
  distance_pct: number
}

export interface FibonacciResult {
  ticker: string
  signal: string
  trend_direction: string
  last_close: number
  swing_high: number
  swing_low: number
  swing_high_date: string
  swing_low_date: string
  swing_size_pct: number
  retracement_pct: number
  fib_236: number
  fib_382: number
  fib_500: number
  fib_618: number
  fib_786: number
  nearest_level: string
  distance_pct: number
  zone: string
  support_fibs: FibLevel[]
  resistance_fibs: FibLevel[]
  nearest_support: FibNearestLevel
  nearest_resistance: FibNearestLevel
  support_targets: FibTarget[]
  resistance_targets: FibTarget[]
  upside_extensions: FibExtension[]
  downside_extensions: FibExtension[]
  date: string
}

export interface FibonacciScanResponse extends DailyScannerCoverage {
  publication?: DashboardPublication
  scanner_basis?: ScannerBasis
  scan_datetime: string
  total_scanned: number
  total_signals: number
  min_swing_pct: number
  results: FibonacciResult[]
}

// Market Regime Detection
export interface IndexTechnicals {
  ticker: string
  price: number
  sma_20: number
  sma_50: number
  sma_200: number
  ema_9: number
  ema_21: number
  ema_bullish: boolean
  wsma_50: number | null
  wsma_200: number | null
  macd: number
  macd_signal: number
  macd_histogram: number
  macd_hist_trend: string
  rsi: number
  dist_from_20: number
  dist_from_50: number
  dist_from_200: number
  ma_spread_50_200: number
  golden_cross: boolean
  drawdown_from_52w_high: number
  chg_20d: number
}

export interface MarketRegime {
  regime: string
  description: string
  caution_buy: boolean
  caution_sell: boolean
  divergence: string | null
  spy: IndexTechnicals | null
  qqq: IndexTechnicals | null
}

// Combined scan response (all 5 strategies in one request)
export interface CombinedScanResponse {
  scan_datetime: string
  total_scanned: number
  market_regime?: MarketRegime | null
  publication?: DashboardPublication
  gaps: { total_signals: number; results: GapResult[] }
  ma_crossover: { total_signals: number; results: MAResult[] }
  momentum_pullback: { total_signals: number; results: MomentumPullbackResult[] }
  bearish_bounce: { total_signals: number; results: BearishBounceResult[] }
  fibonacci: { total_signals: number; results: FibonacciResult[]; min_swing_pct: number }
}

export interface ChartDataPoint {
  time: number
  open: number
  high: number
  low: number
  close: number
  volume: number
  derived?: boolean
  provisional?: boolean
  source_interval?: '1m' | '5m'
  available_through?: number
}

export interface FormingPatternLine {
  role: 'resistance' | 'support' | 'neckline' | 'structure' | 'rim' | 'cup' | 'handle' | 'flagpole'
  points: Array<{ time: number; price: number }>
}

export interface FormingChartPattern {
  type: 'ASCENDING_TRIANGLE' | 'DESCENDING_TRIANGLE' | 'SYMMETRICAL_TRIANGLE'
    | 'RISING_WEDGE' | 'FALLING_WEDGE' | 'BULL_PENNANT' | 'BEAR_PENNANT'
    | 'BULL_FLAG' | 'BEAR_FLAG' | 'CUP_AND_HANDLE'
  name: string
  status: 'FORMING'
  bias: 'BULLISH' | 'BEARISH' | 'NEUTRAL'
  grade: 'STRONG_GEOMETRY' | 'VALID_GEOMETRY'
  start_time: number
  end_time: number
  formation_bars: number
  upper_touches: number
  lower_touches: number
  contraction_pct: number | null
  apex_bars_ahead: number | null
  fit_error_atr: number | null
  flagpole_atr: number | null
  invalidation_price: number | null
  readiness: 'AT_EDGE' | 'NEAR_EDGE' | 'FORMING'
  boundary_role: 'resistance' | 'support'
  boundary_price: number
  edge_distance_atr: number
  edge_distance_pct: number | null
  lines: FormingPatternLine[]
}

export interface ChartPatternsResponse {
  ticker: string
  interval: string
  status: 'FORMING_RESEARCH'
  last_close: number | null
  patterns: FormingChartPattern[]
  computed_at: string
}

export interface PriceChannel {
  type: 'RISING_CHANNEL' | 'FALLING_CHANNEL'
  name: string
  bias: 'BULLISH' | 'BEARISH'
  grade: 'STRONG_GEOMETRY' | 'VALID_GEOMETRY'
  position: 'NEAR_SUPPORT' | 'NEAR_RESISTANCE' | 'MID_CHANNEL'
  start_time: number
  end_time: number
  formation_bars: number
  upper_touches: number
  lower_touches: number
  support_price: number
  resistance_price: number
  support_distance_atr: number
  resistance_distance_atr: number
  support_distance_pct: number | null
  resistance_distance_pct: number | null
  width_atr: number
  slope_atr_per_bar: number
  fit_error_atr: number
  lines: Array<{
    role: 'resistance' | 'support'
    points: Array<{ time: number; price: number }>
  }>
}

export interface PriceChannelResponse {
  ticker: string
  interval: string
  status: 'CHANNEL_RESEARCH'
  last_close: number | null
  channel: PriceChannel | null
  computed_at: string
}

/** Nov 23: where the price at the window cutoff stands against the pattern's lines (projected to its bar). */
export interface PatternLiveLevels {
  bars_ahead: number | null
  upper: number | null
  lower: number | null
  upper_role: string | null
  lower_role: string | null
  position: 'INSIDE' | 'ABOVE' | 'BELOW'
  apex_passed: boolean
  boundary: number | null
  boundary_role: string | null
  boundary_distance_pct: number | null
  invalidation_distance_pct: number | null
  channel_support?: number | null
  channel_resistance?: number | null
  channel_support_distance_pct?: number | null
  channel_resistance_distance_pct?: number | null
  status?: 'UNAVAILABLE'
  reason?: string
}

/** Nov 23 (REALTIME_V2_PATTERN_WATCH_HOLD=ON): a pattern's status against the live price, kept for two sessions. */
export interface PatternWatchState {
  first_seen_at: string
  first_seen_session: string
  last_detected_at: string
  last_detected_session: string
  cross: { side: 'UP' | 'DOWN'; at: string; after?: string | null; price: number; level: number | null } | null
  invalidated: { at: string; after?: string | null; price: number; level: number } | null
  status: 'FORMING' | 'BREAKOUT_UP' | 'BREAKDOWN' | 'INVALIDATED' | 'EXPIRED'
  detected: boolean
  expired_reason?: string | null
  sessions_since_detected?: number
  evaluated_at?: string
}

export interface PatternWatchRow {
  ticker: string
  sector: string | null
  interval: string
  /** The close of the bar the pattern was measured on (unchanged meaning). */
  last_close: number | null
  pattern: FormingChartPattern
  channel: PriceChannel | null
  /** Nov 23: the price at the window cutoff (newest 5m close) and the bar the analysis ends on. */
  last_price?: number | null
  last_price_time?: string
  last_price_source?: string
  analyzed_through?: string
  analyzed_session?: string
  live?: PatternLiveLevels
  watch?: PatternWatchState
  analysis?: 'FORMING_BAR'
  forming_bar?: { bar_start: string; as_of: string; open: number; high: number; low: number; close: number; volume: number; intraday_bars: number; daily_bars: number }
}

export interface CrossFramePatternGroup {
  interval: '5m' | '15m' | '30m' | '1h' | '1d' | '1wk'
  tier: 'CONTEXT' | 'SETUP' | 'TRIGGER'
  bias: 'BULLISH' | 'BEARISH' | 'NEUTRAL' | 'MIXED'
  primary_pattern_type: FormingChartPattern['type']
  primary_pattern_name: string
  readiness: FormingChartPattern['readiness']
  pattern_types: FormingChartPattern['type'][]
  pattern_count: number
}

export interface CrossFramePatternSummary {
  state: 'ALIGNED_BULLISH' | 'ALIGNED_BEARISH' | 'COUNTERTREND' | 'MIXED' | 'NEUTRAL' | 'SINGLE_FRAME'
  dominant_bias: 'BULLISH' | 'BEARISH' | null
  directional_frames: number
  frames: CrossFramePatternGroup[]
}

export interface PatternWatchResponse {
  interval: string
  scanned: number
  matched_tickers: number
  results: PatternWatchRow[]
  /** Nov 23 (hold ON): patterns no longer detected, listed for two sessions with their status. */
  held_results?: PatternWatchRow[]
  /** Nov 23 (forming bar ON, 1d / 1wk / 1mo): the same frame measured with today's developing bar. */
  forming_bar_view?: { interval: string; results: PatternWatchRow[]; unavailable: Record<string, string>; matched_tickers: number; computed_at: string; market_time: string | null; policy: string }
  cross_frame: CrossFramePatternSummary | null
  computed_at: string
  publication?: {
    cohort_id: string
    snapshot_id: string
    source_generation: number
    market_time: string
    generated_at: string
    read_at: string
    status: string
    session?: string
    read_mode?: 'RETAINED' | 'SESSION_CLOSE'
    workspaces: Array<{ ticker: string; snapshot_id: string; payload_sha256: string }>
  }
}

export interface LatestQuote {
  ticker: string
  price: number
  previous_close: number | null
  change: number | null
  change_percent: number | null
  as_of: string
  trade_date: string
  // '5m_store': today's newest stored 5m close; '1m_live' (Dec 1, REALTIME_V2_API_LIVE_1M_QUOTES=ON): today's newest
  // final 1m close, with the day's bar so far in `session_bar`.
  source: '5m' | '1h' | 'daily' | '5m_store' | '1m_live'
  session_bar?: LiveSessionBar
}

/** Dec 1: the running session's bar so far, from the same final 1m bars as a '1m_live' quote. */
export interface LiveSessionBar {
  time: number
  open: number
  high: number
  low: number
  close: number
  volume: number
  forming: boolean
  as_of: string
  minute_bars: number
}

export interface FundamentalReport {
  timeframe: string | null
  fiscal_year: number | null
  fiscal_quarter: number | null
  period_end: string | null
  filing_date: string | null
  revenue: number | string | null
  gross_profit: number | string | null
  operating_income: number | string | null
  ebitda: number | string | null
  net_income: number | string | null
  diluted_eps: number | null
  total_assets: number | string | null
  total_liabilities: number | string | null
  total_equity: number | string | null
  operating_cash_flow: number | string | null
  free_cash_flow: number | string | null
  source: string | null
  quality_codes: string[] | null
}

export interface EquitySecurityProfileResponse {
  ticker: string
  security: {
    company_name: string | null
    security_type: string | null
    primary_exchange: string | null
    sector: string | null
    industry: string | null
    sic_description: string | null
    list_date: string | null
    market_cap: number | string | null
    free_float: number | string | null
    free_float_percent: number | null
    weighted_shares: number | string | null
    cik: string | null
    composite_figi: string | null
    share_class_figi: string | null
  } | null
  fundamental_reports: FundamentalReport[]
  /** Set when the workspace kept only the newest periods that fit its size bound (Nov 10, G37). */
  fundamental_reports_status?: string
  fundamental_reports_available?: number
}

export interface TickerOverviewRow {
  ticker: string
  sector: string | null
  date: string | null
  open: number | null
  high: number | null
  low: number | null
  close: number | null
  volume: number
  chg_pct: number | null
  rel_vol: number | null
  high_52w: number | null
  pct_from_high: number | null
  low_52w: number | null
  pct_from_low: number | null
  sma_20: number | null
  sma_50: number | null
  sma_200: number | null
  dist_200: number | null
  wsma_50: number | null
  wsma_200: number | null
  dist_200w: number | null
}

// Gap Strategies
export const scanGaps = async (
  tickers?: string,
  scanDate?: string,
  interval = '1d',
  refresh = false,
  snapshotId?: string,
): Promise<GapScanResponse> => {
  const params: Record<string, string | boolean> = { interval }
  if (tickers) params.tickers = tickers
  if (scanDate) params.scan_date = scanDate
  if (refresh) params.refresh = true
  if (snapshotId && import.meta.env.VITE_REALTIME_ONLY === 'true') params.snapshot_id = snapshotId
  const response = await api.get('/scan/gaps', { params: tickerParams(params) })
  return response.data
}

// Fair Value Gaps
export const scanFVG = async (
  tickers?: string,
  scanDate?: string,
  interval = '1d',
  lookback = 50,
  refresh = false,
  snapshotId?: string,
): Promise<FVGScanResponse> => {
  const params: Record<string, string | number | boolean> = { interval, lookback }
  if (tickers) params.tickers = tickers
  if (scanDate) params.scan_date = scanDate
  if (refresh) params.refresh = true
  if (snapshotId && import.meta.env.VITE_REALTIME_ONLY === 'true') params.snapshot_id = snapshotId
  const response = await api.get('/scan/fvg', { params: tickerParams(params) })
  return response.data
}

// MA Crossover
export const scanMACrossover = async (
  tickers?: string,
  shortPeriod = 9,
  longPeriod = 21,
  scanDate?: string,
  interval = '1d',
  refresh = false,
  snapshotId?: string,
): Promise<MAScanResponse> => {
  const params: Record<string, string | number | boolean> = { short_period: shortPeriod, long_period: longPeriod, interval }
  if (tickers) params.tickers = tickers
  if (scanDate) params.scan_date = scanDate
  if (refresh) params.refresh = true
  if (snapshotId && import.meta.env.VITE_REALTIME_ONLY === 'true') params.snapshot_id = snapshotId
  const response = await api.get('/scan/ma-crossover', { params: tickerParams(params) })
  return response.data
}

// Momentum Pullback
export const scanMomentumPullback = async (
  tickers?: string,
  scanDate?: string,
  interval = '1d',
  refresh = false,
  snapshotId?: string,
): Promise<MomentumPullbackScanResponse> => {
  const params: Record<string, string | boolean> = { interval }
  if (tickers) params.tickers = tickers
  if (scanDate) params.scan_date = scanDate
  if (refresh) params.refresh = true
  if (snapshotId && import.meta.env.VITE_REALTIME_ONLY === 'true') params.snapshot_id = snapshotId
  const response = await api.get('/scan/momentum-pullback', { params: tickerParams(params) })
  return response.data
}

// Bearish Bounce
export const scanBearishBounce = async (
  tickers?: string,
  scanDate?: string,
  interval = '1d',
  refresh = false,
  snapshotId?: string,
): Promise<BearishBounceScanResponse> => {
  const params: Record<string, string | boolean> = { interval }
  if (tickers) params.tickers = tickers
  if (scanDate) params.scan_date = scanDate
  if (refresh) params.refresh = true
  if (snapshotId && import.meta.env.VITE_REALTIME_ONLY === 'true') params.snapshot_id = snapshotId
  const response = await api.get('/scan/bearish-bounce', { params: tickerParams(params) })
  return response.data
}

// Fibonacci Retracement
export const scanFibonacci = async (
  tickers?: string,
  scanDate?: string,
  minSwingPct = 5.0,
  interval = '1d',
  refresh = false,
  snapshotId?: string,
): Promise<FibonacciScanResponse> => {
  const params: Record<string, string | number | boolean> = { min_swing_pct: minSwingPct, interval }
  if (tickers) params.tickers = tickers
  if (scanDate) params.scan_date = scanDate
  if (refresh) params.refresh = true
  if (snapshotId && import.meta.env.VITE_REALTIME_ONLY === 'true') params.snapshot_id = snapshotId
  const response = await api.get('/scan/fibonacci', { params: tickerParams(params) })
  return response.data
}

export const scanAll = async (
  scanDate?: string,
  minSwingPct = 5.0,
  refresh = false,
  snapshotId?: string,
): Promise<CombinedScanResponse> => {
  const params: Record<string, string | number | boolean> = { min_swing_pct: minSwingPct }
  if (scanDate) params.scan_date = scanDate
  if (refresh) params.refresh = true
  if (snapshotId) params.snapshot_id = snapshotId
  const response = await api.get('/scan/all', { params: tickerParams(params) })
  return response.data
}

export const getMarketRegime = async (refresh = false): Promise<MarketRegime> => {
  const params: Record<string, boolean> = {}
  if (refresh) params.refresh = true
  const response = await api.get('/market-regime', { params })
  return response.data
}

// Streak Analysis
export const scanStreak = async (
  strategy: string,
  days: number,
  shortPeriod?: number,
  longPeriod?: number,
): Promise<StreakResponse> => {
  const params: Record<string, string | number> = { strategy, days }
  if (shortPeriod != null) params.short_period = shortPeriod
  if (longPeriod != null) params.long_period = longPeriod
  const response = await api.get('/scan/streak', { params })
  return response.data
}

export interface StreakSummary {
  days: number
  scan_dates: string[]
  total_tickers: number
  tickers_with_signals: number
  summary: Record<string, Record<string, number>>
}

export const getStreakSummary = async (days: number = 3, fibSwingPct: number = 5, refresh = false): Promise<StreakSummary> => {
  const params: Record<string, number | boolean> = { days, fib_swing_pct: fibSwingPct }
  if (refresh) params.refresh = true
  const response = await api.get('/scan/streak-summary', { params })
  return response.data
}

export type SetupSummaryInterval = '30m' | '1h' | '1d' | '1wk' | '1mo'

/** Published per-ticker setup state; descriptive only, never a ranking. */
export interface SetupSummaryRow {
  ticker: string
  trend: string | null
  trend_detail: string | null
  confirm_trend: string | null
  confirm_interval: string | null
  multi_tf_agree: boolean | null
  momentum: string | null
  momentum_detail: string | null
  bias: string | null
  conviction: string | null
  bull_signals: number | null
  bear_signals: number | null
  rsi: number | null
  rsi_state: string | null
  stoch_k: number | null
  adx: number | null
  macd_state: string | null
  macd_histogram: number | null
  trend_consistency: number | null
  atr_pct: number | null
  relative_volume: number | null
  volume_trend_state: string | null
  volume_pressure: string | null
  historical_volatility_pct: number | null
  historical_volatility_state: string | null
  range_position_pct: number | null
  price_vs_vwap: string | null
  golden_cross: string | null
  signals: string[]
}

export interface SetupSummaryResponse {
  interval: SetupSummaryInterval
  source: string
  analysis_run_id: string | null
  computed_at: string | null
  is_fresh: boolean
  staleness_sessions: number
  market_time: string | null
  count: number
  results: SetupSummaryRow[]
  publication?: DashboardPublication
}

export const getSetupSummary = async (interval: SetupSummaryInterval = '1d', snapshotId?: string): Promise<SetupSummaryResponse> => {
  const params: Record<string, string> = { interval }
  if (snapshotId && import.meta.env.VITE_REALTIME_ONLY === 'true') params.snapshot_id = snapshotId
  const response = await api.get('/tickers/setup-summary', { params: tickerParams(params) })
  return response.data
}

// Get Tickers
export const getTickers = async (refresh = false): Promise<string[]> => {
  const params: Record<string, boolean> = {}
  if (refresh) params.refresh = true
  const response = await api.get('/tickers', { params: tickerParams(params) })
  return response.data
}

export interface DashboardPublication {
  cohort_id?: string
  strategy_ticker_available?: boolean
  read_mode?: 'RETAINED' | 'SESSION_CLOSE'
  reference_status?: 'CURRENT' | 'UNAVAILABLE'
  action_status?: 'CURRENT' | 'CHANGED'
  current_data_available?: boolean
  execution_permission?: false
  provider_fetch_performed?: false
  release_type?: 'DAILY_STRATEGIES_V1' | 'DAILY_STRATEGY_HISTORY_V1' | 'DAILY_STRATEGY_ROLLING_V1'
    | 'HOURLY_STRATEGIES_V1' | 'HOURLY_STRATEGY_HISTORY_V1' | 'HOURLY_STRATEGY_ROLLING_V1'
  interval?: StrategyInterval
  payload_sha256?: string
  staleness_sessions?: number
  max_serveable_stale_sessions?: number
  snapshot_id: string
  status: 'READY' | 'STALE' | 'EXPIRED'
  session: string
  market_time: string
  generated_at: string
  evaluation_generated_at?: string
  evaluation_session?: string
  read_at: string
  expected_market_time: string
  scope_note: string
  price_basis: string
  missing_producers: Record<string, string>
}

export interface ScannerBasis {
  price: string
  volume: string
  raw_volume_parity: 'UNVERIFIED'
  weekly: string
  usage: string
}

export type ScannerAnalysisStatus = 'COMPLETE' | 'COMPLETE_EMPTY' | 'PARTIAL' | 'INSUFFICIENT_HISTORY' | 'UNAVAILABLE' | 'FAILED'
export interface ScannerCorporateAction {
  action_id: string
  action_type: string
  effective_date: string
  payload_sha256: string
  cash_amount: string | null
  currency: string | null
  distribution_type: string | null
  handling: 'CORPORATE_ACTION_REVIEW' | 'RECURRING_CASH_DIVIDEND_PRICE_SERIES_UNCHANGED'
}
export interface ScannerMemberAnalysis {
  ticker: string
  status: ScannerAnalysisStatus
  available_bars: number
  required_bars: number
  total_signals: number
  reason: string | null
  corporate_actions?: ScannerCorporateAction[]
}
export interface ScannerAnalysis {
  status: ScannerAnalysisStatus
  total_evaluated: number
  total_unavailable: number
  members: ScannerMemberAnalysis[]
}
export interface DailyScannerCoverage {
  interval?: string
  analysis?: ScannerAnalysis
}

const checkedDailyStrategyPublication = (publication: DashboardPublication | undefined, snapshotId?: string, interval: StrategyInterval = '1d', sessionDate?: string) => {
  const versions = interval === '1d' ? ['DAILY_STRATEGIES_V1', 'DAILY_STRATEGY_HISTORY_V1', 'DAILY_STRATEGY_ROLLING_V1']
    : ['HOURLY_STRATEGIES_V1', 'HOURLY_STRATEGY_HISTORY_V1', 'HOURLY_STRATEGY_ROLLING_V1']
  if (!publication || !versions.includes(publication.release_type ?? '') || (publication.interval ?? '1d') !== interval
    || foreignCohort(publication.cohort_id, sessionDate)
    || !publication.snapshot_id || (snapshotId !== undefined && publication.snapshot_id !== snapshotId)
    || sessionDate !== undefined && publication.session !== sessionDate) {
    throw new Error('Stored independent strategy publication does not match the requested identity')
  }
  return publication
}

const resolveDailyStrategyPublication = async (snapshotId?: string, interval: StrategyInterval = '1d') => {
  const response = await api.get('/strategies/daily', { params: tickerParams({ read_mode: 'retained', ...(interval === '1h' ? { interval } : {}) }, snapshotId) }).catch(error => {
    throw storedReadError(error)
  })
  return checkedDailyStrategyPublication(response.data.publication, snapshotId, interval)
}

export interface LatestPricePublication {
  latest_date: string
  publication?: DashboardPublication
}

export const getLatestPricePublication = async (refresh = false, snapshotId?: string): Promise<LatestPricePublication> => {
  const params: Record<string, boolean | string> = {}
  if (refresh) params.refresh = true
  if (snapshotId && import.meta.env.VITE_REALTIME_ONLY === 'true') params.snapshot_id = snapshotId
  try {
    const response = await api.get('/latest-price-date', { params: tickerParams(params) })
    return response.data
  } catch (error) {
    throw storedReadError(error)
  }
}

export const getLatestPriceDate = async (refresh = false): Promise<string> => {
  return (await getLatestPricePublication(refresh)).latest_date
}

export const resolveDashboardPublication = async (snapshotId?: string) => {
  const latest = await getLatestPricePublication(false, snapshotId)
  const publication = latest.publication
  if (!publication || (snapshotId && publication.snapshot_id !== snapshotId)) {
    throw new Error('Stored realtime publication metadata does not match the requested identity')
  }
  return publication
}

export function requireMatchingPublication(actual: DashboardPublication | undefined, expected: DashboardPublication): asserts actual is DashboardPublication {
  const fields: Array<keyof DashboardPublication> = ['cohort_id', 'snapshot_id', 'session', 'market_time', 'generated_at', 'evaluation_generated_at', 'evaluation_session', 'status', 'expected_market_time', 'strategy_ticker_available', 'release_type', 'payload_sha256', 'interval']
  if (!actual || fields.some(
    key => actual[key] !== expected[key],
  )) throw new Error('Stored response does not match the requested publication')
}

export interface AllTickersPublication {
  overview: TickerOverviewRow[]
  setup: SetupSummaryResponse
  publication: DashboardPublication
  workspaces?: Array<{ ticker: string; snapshot_id: string; payload_sha256: string }>
  setup_evidence_refs?: Record<string, TechnicalEvidenceRef>
}

export const getAllTickersPublication = async (snapshotId?: string, sessionDate?: string, closingView = false): Promise<AllTickersPublication> => {
  if (import.meta.env.VITE_REALTIME_ONLY === 'true' && closingView) {
    const response = await api.get('/tickers/workspace-publication', {
      params: retainedTickerParams(sessionDate !== undefined ? { session_date: sessionDate } : undefined, snapshotId, true),
    }).catch(error => { throw storedReadError(error) })
    const result = response.data as AllTickersPublication
    const publication = result.publication
    rememberSnapshotCohort(publication)
    const members = result.overview?.map(row => row.ticker)
    const setups = result.setup?.results
    if (!publication?.snapshot_id || foreignCohort(publication.cohort_id, sessionDate)
      || publication.read_mode !== 'SESSION_CLOSE'
      || snapshotId !== undefined && publication.snapshot_id !== snapshotId
      || sessionDate !== undefined && publication.session !== sessionDate
      || !members?.length || new Set(members).size !== members.length
      || result.overview.some(row => row.date !== publication.session)
      || !Array.isArray(setups) || setups.length !== members.length
      || new Set(setups.map(row => row.ticker)).size !== members.length
      || setups.some(row => !members.includes(row.ticker))) {
      throw new Error('Saved All Tickers closing data does not match the selected session or cohort')
    }
    requireMatchingPublication(result.setup.publication, publication)
    return result
  }
  try {
    const publication = await resolveDashboardPublication(snapshotId)
    const [overview, setup] = await Promise.all([
      getTickersOverview(undefined, false, publication.snapshot_id),
      getSetupSummary('1d', publication.snapshot_id),
    ])
    requireMatchingPublication(setup.publication, publication)
    return { overview, setup, publication: setup.publication }
  } catch (error) {
    if (import.meta.env.VITE_REALTIME_ONLY !== 'true') throw error
    const response = await api.get('/tickers/workspace-publication', { params: retainedTickerParams(undefined, snapshotId) })
    const result = response.data as AllTickersPublication
    if (snapshotId !== undefined && result.publication.snapshot_id !== snapshotId) {
      throw new Error('Ticker summary does not match the requested release')
    }
    return result
  }
}

export interface DailyScannerPages {
  gaps: { data: GapScanResponse; fvgData: FVGScanResponse; publication: DashboardPublication }
  'ma-crossover': { data: MAScanResponse; publication: DashboardPublication }
  'momentum-pullback': { data: MomentumPullbackScanResponse; publication: DashboardPublication }
  'bearish-bounce': { data: BearishBounceScanResponse; publication: DashboardPublication }
  fibonacci: { data: FibonacciScanResponse; publication: DashboardPublication }
}

export async function getDailyScannerPublication<K extends keyof DailyScannerPages>(kind: K, snapshotId?: string, interval: StrategyInterval = '1d', sessionDate?: string): Promise<DailyScannerPages[K]> {
  const readDashboard = async (): Promise<DailyScannerPages[K]> => {
    if (interval !== '1d' || sessionDate !== undefined) {
      throw new Error('No retained independent strategy release is available for this selection')
    }
    const publication = await resolveDashboardPublication(snapshotId)
    const pin = publication.snapshot_id
    const checked = <T extends { publication?: DashboardPublication; scanner_basis?: ScannerBasis }>(data: T) => {
      requireMatchingPublication(data.publication, publication)
      if (!data.scanner_basis || data.scanner_basis.raw_volume_parity !== 'UNVERIFIED') {
        throw new Error('Stored scanner research basis is unavailable')
      }
      return { data, publication: data.publication }
    }
    const reads: { [P in keyof DailyScannerPages]: () => Promise<DailyScannerPages[P]> } = {
      gaps: async () => {
        const [data, fvgData] = await Promise.all([
          scanGaps(undefined, undefined, '1d', false, pin),
          scanFVG(undefined, undefined, '1d', 50, false, pin),
        ])
        const fvg = checked(fvgData)
        const result = checked(data)
        if (JSON.stringify(data.scanner_basis) !== JSON.stringify(fvgData.scanner_basis)) {
          throw new Error('Opening gaps and FVG research basis does not match')
        }
        return { ...result, fvgData, publication: fvg.publication.read_at > result.publication.read_at ? fvg.publication : result.publication }
      },
      'ma-crossover': async () => checked(await scanMACrossover(undefined, 9, 21, undefined, '1d', false, pin)),
      'momentum-pullback': async () => checked(await scanMomentumPullback(undefined, undefined, '1d', false, pin)),
      'bearish-bounce': async () => checked(await scanBearishBounce(undefined, undefined, '1d', false, pin)),
      fibonacci: async () => checked(await scanFibonacci(undefined, undefined, 5, '1d', false, pin)),
    }
    return reads[kind]()
  }
  if (import.meta.env.VITE_REALTIME_ONLY === 'true') {
    try {
      const response = await api.get('/strategies/daily', { params: tickerParams({ strategy: kind, read_mode: 'retained',
        ...(sessionDate !== undefined ? { session_date: sessionDate } : {}), ...(interval === '1h' ? { interval } : {}) }, snapshotId) })
      const result = response.data as DailyScannerPages[K]
      const publication = checkedDailyStrategyPublication(result.publication, snapshotId, interval, sessionDate)
      const scanners = [result.data, ...('fvgData' in result ? [result.fvgData] : [])]
      for (const scanner of scanners) {
        requireMatchingPublication(scanner.publication, publication)
        if (scanner.interval !== interval || !scanner.scanner_basis || scanner.scanner_basis.raw_volume_parity !== 'UNVERIFIED'
          || JSON.stringify(scanner.scanner_basis) !== JSON.stringify(result.data.scanner_basis)) {
          throw new Error('Stored scanner research basis is unavailable or does not match')
        }
        const coverage = scanner.analysis
        if (!coverage || coverage.total_evaluated + coverage.total_unavailable !== scanner.total_scanned
          || coverage.members.length !== scanner.total_scanned
          || new Set(coverage.members.map(member => member.ticker)).size !== scanner.total_scanned) {
          throw new Error('Stored strategy analysis coverage is unavailable or does not match')
        }
      }
      if (kind === 'gaps' && !('fvgData' in result)) throw new Error('Stored FVG contract is unavailable')
      return result
    } catch (error) {
      if (storedReadStatus(error) !== 503) throw storedReadError(error)
      try {
        return await readDashboard()
      } catch {
        throw storedReadError(error)
      }
    }
  }
  return readDashboard()
}

export type StrategyInterval = '1d' | '1h'
export type DailyScannerContract = 'SCAN_GAPS_1D' | 'SCAN_FVG_1D_50' | 'SCAN_MA_1D_9_21'
  | 'SCAN_MOMENTUM_1D' | 'SCAN_BEARISH_1D' | 'SCAN_FIBONACCI_1D_5'
  | 'SCAN_GAPS_1H' | 'SCAN_FVG_1H_50' | 'SCAN_MA_1H_9_21' | 'SCAN_MOMENTUM_1H' | 'SCAN_BEARISH_1H' | 'SCAN_FIBONACCI_1H_ATR'
export const HOURLY_STRATEGY_CONTRACTS: Record<string, DailyScannerContract> = {
  SCAN_GAPS_1D: 'SCAN_GAPS_1H', SCAN_FVG_1D_50: 'SCAN_FVG_1H_50', SCAN_MA_1D_9_21: 'SCAN_MA_1H_9_21',
  SCAN_MOMENTUM_1D: 'SCAN_MOMENTUM_1H', SCAN_BEARISH_1D: 'SCAN_BEARISH_1H', SCAN_FIBONACCI_1D_5: 'SCAN_FIBONACCI_1H_ATR',
}
export function dailyStrategyContract(contract: DailyScannerContract) {
  return Object.keys(HOURLY_STRATEGY_CONTRACTS).find(key => HOURLY_STRATEGY_CONTRACTS[key] === contract) ?? contract
}
export type DailyEvaluationResult = GapResult | FVGResult | MAResult | MomentumPullbackResult | BearishBounceResult | FibonacciResult
export interface DailyEvaluationScanner {
  interval: string
  scan_datetime: string
  total_scanned: number
  total_signals: number
  results: DailyEvaluationResult[]
  lookback?: number
  short_period?: number
  long_period?: number
  min_swing_pct?: number | null
  swing_policy?: string
}
export interface DailyStrategyEvaluations {
  publication: DashboardPublication
  scanner_basis: ScannerBasis
  members: string[]
  observed_sessions: string[]
  recurrence_available: false
  scanners: Record<DailyScannerContract, DailyEvaluationScanner>
  analysis: Record<DailyScannerContract, ScannerAnalysis>
  evidence_refs: Record<string, Record<string, { cohort_id: string; evidence_id: string; evidence_type: 'SCANNER_RESULT'; market_time: string; payload_sha256: string }>>
}

export async function getDailyStrategyEvaluations(snapshotId?: string, interval: StrategyInterval = '1d', sessionDate?: string): Promise<DailyStrategyEvaluations> {
  if (import.meta.env.VITE_REALTIME_ONLY !== 'true') throw new Error('Stored daily evaluations require realtime-only mode')
  try {
    const response = await api.get('/strategies/daily', { params: tickerParams({ view: 'evaluations', read_mode: 'retained',
      ...(sessionDate !== undefined ? { session_date: sessionDate } : {}), ...(interval === '1h' ? { interval } : {}) }, snapshotId) })
    const result = response.data as DailyStrategyEvaluations
    const publication = checkedDailyStrategyPublication(result.publication, snapshotId, interval, sessionDate)
    const dailyContracts: DailyScannerContract[] = ['SCAN_GAPS_1D', 'SCAN_FVG_1D_50', 'SCAN_MA_1D_9_21',
      'SCAN_MOMENTUM_1D', 'SCAN_BEARISH_1D', 'SCAN_FIBONACCI_1D_5']
    const contracts = interval === '1d' ? dailyContracts : dailyContracts.map(key => HOURLY_STRATEGY_CONTRACTS[key])
    if (!result.members?.length || new Set(result.members).size !== result.members.length
      || result.observed_sessions?.length !== 1 || result.observed_sessions[0] !== publication.session
      || result.recurrence_available !== false || !result.evidence_refs
      || !result.scanner_basis || result.scanner_basis.raw_volume_parity !== 'UNVERIFIED'
      || contracts.some(key => !result.scanners?.[key] || !result.analysis?.[key])) {
      throw new Error('Stored evaluation membership, coverage or research basis is unavailable')
    }
    for (const key of contracts) {
      const scanner = result.scanners[key], coverage = result.analysis[key]
      if (scanner.interval !== interval || scanner.scan_datetime !== (publication.evaluation_generated_at ?? publication.generated_at)
        || scanner.total_scanned !== result.members.length || scanner.total_signals !== scanner.results?.length
        || scanner.results.some(row => !result.members.includes(row.ticker))
        || coverage.members?.length !== result.members.length
        || coverage.members.some((member, index) => member.ticker !== result.members[index])
        || coverage.total_evaluated !== coverage.members.filter(member => ['COMPLETE', 'COMPLETE_EMPTY'].includes(member.status)).length
        || coverage.total_unavailable + coverage.total_evaluated !== result.members.length) {
        throw new Error('Stored evaluation rows or coverage do not match the exact release')
      }
      for (const member of coverage.members) {
        const rows = scanner.results.filter(row => row.ticker === member.ticker)
        const ref = result.evidence_refs[member.ticker]?.[key]
        const evaluated = member.status === 'COMPLETE' || member.status === 'COMPLETE_EMPTY'
        const requiredBars = ({ SCAN_GAPS_1D: 20, SCAN_FVG_1D_50: 50, SCAN_MA_1D_9_21: 26,
          SCAN_MOMENTUM_1D: interval === '1d' ? 210 : 200, SCAN_BEARISH_1D: interval === '1d' ? 210 : 200, SCAN_FIBONACCI_1D_5: 50 } as Record<string, number>)[dailyStrategyContract(key)]
        const invalidRows = member.total_signals !== rows.length || !evaluated && rows.length > 0
          || member.status === 'COMPLETE_EMPTY' && rows.length > 0
          || member.status === 'COMPLETE' && rows.length === 0
          || !['COMPLETE', 'COMPLETE_EMPTY', 'INSUFFICIENT_HISTORY', 'UNAVAILABLE', 'FAILED'].includes(member.status)
          || !Number.isInteger(member.available_bars) || member.available_bars < 0 || member.required_bars !== requiredBars
          || evaluated && member.available_bars < requiredBars
        const invalidEvidence = member.status === 'UNAVAILABLE' || member.status === 'FAILED' ? !!ref
          : !ref || ref.cohort_id !== publication.cohort_id || ref.market_time !== publication.market_time
            || ref.evidence_type !== 'SCANNER_RESULT' || !ref.evidence_id || !ref.payload_sha256
        if (invalidRows || invalidEvidence) {
          throw new Error('Stored member evaluation or evidence reference does not match the release')
        }
      }
    }
    if (result.scanners[contracts[1]].lookback !== 50
      || result.scanners[contracts[2]].short_period !== 9 || result.scanners[contracts[2]].long_period !== 21
      || (interval === '1d' ? result.scanners[contracts[5]].min_swing_pct !== 5
        : result.scanners[contracts[5]].min_swing_pct !== null || result.scanners[contracts[5]].swing_policy !== 'INTERVAL_AWARE_ATR_STRUCTURAL_CONFIRMED_LEG')) throw new Error('Stored evaluation defaults do not match')
    return result
  } catch (error) {
    throw storedReadError(error)
  }
}

export interface DailyStrategyTickerPublication {
  evaluation_session?: string
  evaluation_market_time?: string
  interpretation?: string
  publication: DashboardPublication
  scanner_basis: ScannerBasis
  ticker: string
  cohort_count: number
  overview: TickerOverviewRow | null
  setup: SetupSummaryRow | null
  analysis: Record<'gaps' | 'fvg' | 'ma' | 'momentum' | 'bearish' | 'fibonacci', ScannerMemberAnalysis>
  evidence_refs: Record<string, { cohort_id: string; evidence_id: string; evidence_type: 'SCANNER_RESULT'; market_time: string; payload_sha256: string }>
  scans: {
    gaps: GapResult[]
    fvg: FVGResult[]
    ma: MAResult[]
    momentum: MomentumPullbackResult[]
    bearish: BearishBounceResult[]
    fibonacci: FibonacciResult[]
  }
}

export interface PersistenceSession {
  session: string
  state: 'MATCH' | 'NO_MATCH' | 'UNAVAILABLE' | 'INSUFFICIENT_HISTORY' | 'FAILED'
  reason: string | null
  transition: string
  consecutive_run: number
  event_ids: string[]
  direction: string[]
  direction_changed: boolean
  native_rows: DailyEvaluationResult[]
  evidence_ref?: DailyStrategyEvaluations['evidence_refs'][string][string] | null
  input_sha256?: string | null
  market_time: string | null
  observed_at: string | null
  available_bars: number
  required_bars: number | null
  distance: number | null
  magnitude: number | null
  maturity: number | null
  volume: number | null
}
export interface PersistenceStrategyRow {
  ticker: string
  contract: DailyScannerContract
  sessions: PersistenceSession[]
  matched: number
  evaluated: number
  coverage: string
  consecutive_run: number
  transition: string
}
export interface StrategyPersistencePublication extends Omit<DailyStrategyEvaluations, 'recurrence_available'> {
  evaluation_sessions: string[]
  interpretation: string
  reconstruction_at: string | null
  session_provenance?: Record<string, 'STORED_EVALUATION' | 'RECONSTRUCTED_RESEARCH_NOT_ORIGINAL_ON_TIME_DECISIONS'>
  persistence: { sessions: string[]; window_unit: 'XNYS_TRADING_SESSIONS'; rows: PersistenceStrategyRow[] } | null
}

export async function getStrategyPersistence(snapshotId?: string, interval: StrategyInterval = '1d', sessionDate?: string): Promise<StrategyPersistencePublication> {
  const response = await api.get('/strategies/daily', { params: tickerParams({ view: 'persistence', read_mode: 'retained',
    ...(sessionDate !== undefined ? { session_date: sessionDate } : {}), ...(interval === '1h' ? { interval } : {}) }, snapshotId) })
  const result = response.data as StrategyPersistencePublication
  const publication = checkedDailyStrategyPublication(result.publication, snapshotId, interval, sessionDate)
  if (result.evaluation_sessions?.length !== 5 || new Set(result.evaluation_sessions).size !== 5
    || result.evaluation_sessions[result.evaluation_sessions.length - 1] !== publication.session || !result.members?.length
    || new Set(result.members).size !== result.members.length || !result.observed_sessions?.length
    || result.observed_sessions.some(session => !result.evaluation_sessions.includes(session))
    || result.scanner_basis?.raw_volume_parity !== 'UNVERIFIED') throw new Error('Stored Persistence coverage does not match')
  if (result.persistence) {
    const history = result.persistence
    const rolling = publication.release_type?.includes('_ROLLING_') === true
    if ((rolling ? result.interpretation !== 'STORED_SESSION_OUTCOMES_WITH_EXPLICIT_PROVENANCE'
        || !result.session_provenance || Object.keys(result.session_provenance).sort().join() !== [...result.observed_sessions].sort().join()
        || Object.values(result.session_provenance).some(value => !['STORED_EVALUATION', 'RECONSTRUCTED_RESEARCH_NOT_ORIGINAL_ON_TIME_DECISIONS'].includes(value))
      : result.interpretation !== 'RECONSTRUCTED_RESEARCH_NOT_ORIGINAL_ON_TIME_DECISIONS' || result.reconstruction_at !== publication.generated_at)
      || history.window_unit !== 'XNYS_TRADING_SESSIONS'
      || history.sessions.join() !== result.evaluation_sessions.join() || history.rows.length !== result.members.length * 6
      || new Set(history.rows.map(row => `${row.ticker}:${row.contract}`)).size !== history.rows.length
      || history.rows.some(row => !result.members.includes(row.ticker) || row.sessions.length !== 5
        || row.sessions.some((cell, index) => cell.session !== history.sessions[index]
          || !['MATCH', 'NO_MATCH', 'UNAVAILABLE', 'INSUFFICIENT_HISTORY', 'FAILED'].includes(cell.state)
          || ['MATCH', 'NO_MATCH'].includes(cell.state) && (!cell.evidence_ref
            || cell.evidence_ref.cohort_id !== publication.cohort_id || cell.evidence_ref.market_time !== cell.market_time
            || (rolling ? !cell.observed_at || !Number.isFinite(Date.parse(cell.observed_at))
              || Date.parse(cell.observed_at) > Date.parse(publication.generated_at)
              || !result.session_provenance?.[cell.session] : cell.observed_at !== result.reconstruction_at) || !cell.input_sha256))
        || row.matched !== row.sessions.filter(cell => cell.state === 'MATCH').length
        || row.evaluated !== row.sessions.filter(cell => ['MATCH', 'NO_MATCH'].includes(cell.state)).length
        || row.coverage !== `${row.evaluated}/5`)) throw new Error('Stored Persistence sessions or evidence do not match')
  } else if (result.observed_sessions.length !== 1 || result.interpretation !== 'RETAINED_LATEST_EVALUATION_ONLY') {
    throw new Error('Stored Persistence cannot substitute missing history')
  }
  return result
}

export async function getDailyStrategyTickerPublication(symbol: string, snapshotId?: string, interval: StrategyInterval = '1d', evaluationSession?: string): Promise<DailyStrategyTickerPublication> {
  if (import.meta.env.VITE_REALTIME_ONLY !== 'true') throw new Error('Daily strategy research requires realtime-only mode')
  const ticker = symbol.toUpperCase()
  if (!/^[A-Z][A-Z0-9.-]{0,31}$/.test(ticker)) throw new Error('Invalid daily research ticker')
  const publication = await resolveDailyStrategyPublication(snapshotId, interval)
  if (foreignCohort(publication.cohort_id)) {
    throw new Error('Daily research publication does not match the requested cohort')
  }
  if (publication.strategy_ticker_available !== true) {
    throw new Error('Selected publication does not retain complete daily ticker research contracts')
  }
  const response = await api.get('/strategies/daily', { params: tickerParams({ ticker, read_mode: 'retained', ...(interval === '1h' ? { interval } : {}),
    ...(evaluationSession ? { evaluation_session: evaluationSession } : {}) }, publication.snapshot_id) })
  const result = response.data as DailyStrategyTickerPublication
  requireMatchingPublication(result.publication, publication)
  if (result.evaluation_session !== evaluationSession || evaluationSession && (!result.evaluation_market_time?.startsWith(evaluationSession)
    || !['STORED_EVALUATION', 'RECONSTRUCTED_RESEARCH_NOT_ORIGINAL_ON_TIME_DECISIONS'].includes(result.interpretation ?? ''))) throw new Error('Stored evaluation session does not match')
  if (!result.scanner_basis || result.scanner_basis.raw_volume_parity !== 'UNVERIFIED') {
    throw new Error('Stored scanner research basis is unavailable')
  }
  const names = ['gaps', 'fvg', 'ma', 'momentum', 'bearish', 'fibonacci'] as const
  const contracts = { gaps: 'SCAN_GAPS_1D', fvg: 'SCAN_FVG_1D_50', ma: 'SCAN_MA_1D_9_21',
    momentum: 'SCAN_MOMENTUM_1D', bearish: 'SCAN_BEARISH_1D', fibonacci: 'SCAN_FIBONACCI_1D_5' }
  if (result.ticker !== ticker || !result.cohort_count || result.overview && result.overview.ticker !== ticker
    || result.setup && result.setup.ticker !== ticker || names.some(name => !result.analysis?.[name]
      || result.analysis[name].ticker !== ticker || !result.scans?.[name]
      || result.scans[name].some(row => row.ticker !== ticker)
      || result.analysis[name].total_signals !== result.scans[name].length) || !result.evidence_refs) {
    throw new Error('Daily research membership does not match the publication')
  }
  for (const name of names) {
    const ref = result.evidence_refs[interval === '1d' ? contracts[name] : HOURLY_STRATEGY_CONTRACTS[contracts[name]]]
    if (result.analysis[name].status === 'UNAVAILABLE' ? !!ref || result.scans[name].length > 0 : !ref || ref.cohort_id !== publication.cohort_id
      || ref.market_time !== (result.evaluation_market_time ?? publication.market_time) || ref.evidence_type !== 'SCANNER_RESULT'
      || !ref.evidence_id || !ref.payload_sha256) {
      throw new Error('Daily research evidence references do not match the publication')
    }
  }
  return result
}

// Selectable scan sessions, oldest first (weekends, holidays and un-ingested days absent)
export interface TradingSessionsResponse {
  interval: string
  sessions: string[]
  current_session?: string
  current_is_session_close?: boolean
  // Dec 1 (All Tickers / Pattern Watch session lists, REALTIME_V2_API_LIVE_1M_QUOTES=ON): the exchange session open at
  // the read clock, from its open, whatever publication is current. Absent outside a session or with the switch OFF.
  running_session?: string | null
  data_as_of: string | null
  data_interval: string | null
}

export const getTradingSessions = async (interval = '1d', limit = 260): Promise<TradingSessionsResponse> => {
  const response = await api.get('/trading-sessions', { params: tickerParams({ interval, limit }) })
  return response.data
}

export const getStrategyTradingSessions = async (interval = '1d', snapshotId?: string): Promise<TradingSessionsResponse> => {
  try {
    const response = await api.get('/strategies/daily', { params: tickerParams({
      view: 'sessions', interval, read_mode: 'retained',
    }, snapshotId) })
    const result = response.data as TradingSessionsResponse
    if (result.interval !== interval || !result.sessions?.length || new Set(result.sessions).size !== result.sessions.length
      || result.sessions.some((session, index) => !/^\d{4}-\d{2}-\d{2}$/.test(session)
        || index > 0 && session <= result.sessions[index - 1])) {
      throw new Error('Stored strategy trading sessions do not match the selected interval')
    }
    return result
  } catch (error) {
    if (storedReadStatus(error) !== 503 || interval !== '1d' || snapshotId !== undefined) {
      throw storedReadError(error)
    }
    const publication = await resolveDashboardPublication()
    return {
      interval,
      sessions: [publication.session],
      data_as_of: publication.market_time,
      data_interval: interval,
    }
  }
}

export const getTickerClosingSessions = async (ticker: string): Promise<TradingSessionsResponse> => {
  const response = await api.get(`/stock/${ticker}/sessions`, { params: tickerParams() })
  const result = response.data as TradingSessionsResponse & { ticker: string }
  if (result.ticker !== ticker.toUpperCase() || result.interval !== '1d' || !Array.isArray(result.sessions)
    || new Set(result.sessions).size !== result.sessions.length
    || result.sessions.some((session, index) => !/^\d{4}-\d{2}-\d{2}$/.test(session)
      || index > 0 && session <= result.sessions[index - 1])) {
    throw new Error('Stored ticker closing sessions do not match the requested ticker')
  }
  return result
}

const getClosingSummarySessions = async (path: string): Promise<TradingSessionsResponse> => {
  const response = await api.get(path, { params: tickerParams() })
  const result = response.data as TradingSessionsResponse & { cohort_id: string }
  if (foreignCohort(result.cohort_id) || result.interval !== '1d'
    || !Array.isArray(result.sessions) || new Set(result.sessions).size !== result.sessions.length
    || result.sessions.some((session, index) => !/^\d{4}-\d{2}-\d{2}$/.test(session)
      || index > 0 && session <= result.sessions[index - 1])) {
    throw new Error('Saved closing sessions do not match the requested cohort')
  }
  return result
}

export const getPatternClosingSessions = () => getClosingSummarySessions('/chart-patterns/sessions')
export const getAllTickersClosingSessions = () => getClosingSummarySessions('/tickers/sessions')

// Get Chart Data
export const getChartData = async (
  ticker: string,
  period = '1y',
  interval = '1d',
  refresh = false,
  snapshotId?: string,
  closingView = false,
): Promise<ChartDataPoint[]> => {
  const params: Record<string, string | boolean> = { period, interval }
  if (refresh) params.refresh = true
  const response = await api.get(`/stock/${ticker}/chart`, { params: retainedTickerParams(params, snapshotId, closingView) })
    .catch(error => { throw storedReadError(error) })
  return response.data
}

/** Nov 12 (user): the chart interval's developing bar, built from stored final 1m bars (display only). */
export interface ChartFormingBar {
  interval: string
  status: 'FORMING' | 'NONE'
  reason: string | null
  point: (ChartDataPoint & { forming: true; as_of: string; minute_bars: number; daily_bars: number }) | null
}

export const getChartFormingBar = async (
  ticker: string,
  interval: string,
  snapshotId?: string,
): Promise<ChartFormingBar | null> => {
  try {
    const response = await api.get(`/stock/${ticker}/chart/forming`, { params: retainedTickerParams({ interval }, snapshotId, false) })
    return response.data
  } catch {
    return null // an API without the read (or a failed read) simply draws no developing bar
  }
}

/** Appends the developing bar as the chart's provisional last candle when it starts after the last final one. */
export const withFormingBar = (points: ChartDataPoint[], forming: ChartFormingBar | null | undefined): ChartDataPoint[] => {
  const point = forming?.status === 'FORMING' ? forming.point : null
  const last = points[points.length - 1]
  if (!point || (last && point.time <= last.time)) return points
  return [...points, {
    time: point.time, open: point.open, high: point.high, low: point.low, close: point.close, volume: point.volume,
    provisional: true, source_interval: '1m', available_through: Math.floor(new Date(point.as_of).getTime() / 1000),
  }]
}

export const getChartPatterns = async (
  ticker: string,
  interval = '1d',
  refresh = false,
  snapshotId?: string,
  closingView = false,
): Promise<ChartPatternsResponse> => {
  const params: Record<string, string | boolean> = { interval }
  if (refresh) params.refresh = true
  const response = await api.get(`/stock/${ticker}/chart-patterns`, { params: retainedTickerParams(params, snapshotId, closingView) })
    .catch(error => { throw storedReadError(error) })
  return response.data
}

export const getPriceChannel = async (
  ticker: string,
  interval = '1d',
  refresh = false,
  snapshotId?: string,
  closingView = false,
): Promise<PriceChannelResponse> => {
  const params: Record<string, string | boolean> = { interval }
  if (refresh) params.refresh = true
  const response = await api.get(`/stock/${ticker}/price-channel`, { params: retainedTickerParams(params, snapshotId, closingView) })
    .catch(error => { throw storedReadError(error) })
  return response.data
}

export const scanChartPatterns = async (
  interval = '1d',
  refresh = false,
  snapshotId?: string,
  closingView = false,
  sessionDate?: string,
): Promise<PatternWatchResponse> => {
  const params: Record<string, string | boolean> = { interval }
  if (refresh) params.refresh = true
  if (sessionDate !== undefined) params.session_date = sessionDate
  const response = await api.get('/chart-patterns/scan', { params: retainedTickerParams(params, snapshotId, closingView) })
    .catch(error => { throw storedReadError(error) })
  if (closingView && (!response.data.publication || response.data.publication.read_mode !== 'SESSION_CLOSE'
    || sessionDate !== undefined && response.data.publication.session !== sessionDate)) {
    throw new Error('Saved Pattern Watch publication does not match the selected session close')
  }
  return response.data
}

export const scanTickerChartPatterns = async (
  ticker: string,
  refresh = false,
  snapshotId?: string,
  closingView = false,
): Promise<PatternWatchResponse> => {
  const response = await api.get(`/chart-patterns/ticker/${ticker}`, {
    params: retainedTickerParams(refresh ? { refresh: true } : undefined, snapshotId, closingView),
  }).catch(error => { throw storedReadError(error) })
  return response.data
}

export const getLatestQuote = async (ticker: string, refresh = false, snapshotId?: string, closingView = false): Promise<LatestQuote> => {
  const params: Record<string, boolean> = {}
  if (refresh) params.refresh = true
  const response = await api.get(`/stock/${ticker}/quote`, { params: retainedTickerParams(params, snapshotId, closingView) })
  return response.data
}

/**
 * Nov 24: every member's quote, and every member's one-day 5m bars, each in one read. Each value equals the
 * per-ticker read. Null means this API has no such route (an older image answers 404): the caller reads per ticker.
 * Any other failure is thrown, so a busy API is retried and never answered with one request per ticker.
 */
const batchRead = async <T,>(path: string, field: 'quotes' | 'bars'): Promise<Record<string, T> | null> => {
  try {
    const response = await api.get(path, { params: retainedTickerParams({}) })
    return response.data?.[field] ?? null
  } catch (error) {
    if (axios.isAxiosError(error) && error.response?.status === 404) return null
    throw error
  }
}

export const getLatestQuotesBatch = () => batchRead<LatestQuote>('/stocks/quotes', 'quotes')

export const getSessionBarsBatch = () => batchRead<ChartDataPoint[]>('/stocks/session-bars', 'bars')

export const FINANCIAL_REPORT_LIMIT = 40

export const getEquitySecurityProfile = async (
  ticker: string,
  snapshotId?: string,
  closingView = false,
): Promise<EquitySecurityProfileResponse> => {
  const response = await api.get(`/equity/security/${ticker}`, {
    // Nov 12 (TP14): the publication keeps up to 30 reports (12 quarterly, 6 annual, 12 TTM); 12 across all three
    // skipped quarters (AAPL showed Q4/Q3 only).
    params: retainedTickerParams({ report_limit: FINANCIAL_REPORT_LIMIT }, snapshotId, closingView),
  })
  return response.data
}

/** The security's name and identity only: the profile read without fundamental reports (about 0.7 KB). */
export const getSecurityIdentity = async (ticker: string): Promise<EquitySecurityProfileResponse> => {
  const response = await api.get(`/equity/security/${ticker}`, { params: { report_limit: 0 } })
  return response.data
}

// Get Stock Prices from DB
export const getStockPrices = async (ticker: string, days = 365, refresh = false) => {
  const params: Record<string, number | boolean> = { days }
  if (refresh) params.refresh = true
  const response = await api.get(`/stock/${ticker}/prices`, { params })
  return response.data
}

// Trade Setup Analysis
export interface TradeSetupEntry {
  strategy: string
  condition: string
  price_zone: string
  zone_low: number | null
  zone_high: number | null
  strength: string
}

export interface TradeSetupLevel {
  level: string
  price: number
  source: string
}

export interface TradeSetupZone {
  name: string
  low: number
  high: number
  source: string
  qualifier: string
  pivot_time?: string
  pivot_type?: 'high' | 'low'
  volume_ratio?: number
  bars_ago?: number
  fibonacci_levels?: Array<{ name: string; price: number }>
}

export interface StructuralPattern {
  type: 'HEAD_AND_SHOULDERS' | 'DOUBLE_TOP' | 'DOUBLE_BOTTOM'
  name: string
  direction: 'BULLISH' | 'BEARISH'
  status: 'CONFIRMED'
  confirmation_time: string
  bars_ago: number
  neckline: number
  target: number
  invalidation: number
  pivots: Array<{
    type: 'high' | 'low'
    price: number
    time: string
  }>
}

export interface CandlestickConfirmation {
  name: string
  direction: 'BULLISH' | 'BEARISH' | 'NEUTRAL'
  bar_time: string
  open: number
  high: number
  low: number
  close: number
  interval?: '1h' | '1d' | '1wk'
}

export interface ConfluenceReference {
  interval: '1h' | '1d' | '1wk'
  label: string
  low: number
  high: number
  price: number
  source: string
  family: string
  qualifier: string | null
}

export interface ConfluenceZone {
  low: number
  high: number
  midpoint: number
  distance_pct: number
  role: 'ACTIVE' | 'SUPPORT' | 'RESISTANCE'
  strength: 'STRONG_CONFLUENCE' | 'CONFLUENCE' | 'SINGLE_REFERENCE'
  intervals: Array<'1h' | '1d' | '1wk'>
  families: string[]
  references: ConfluenceReference[]
  confirmations: CandlestickConfirmation[]
}

export interface LevelRetest {
  level_name: string
  level_price: number
  source: string
  candle_high: number
  candle_low: number
  candle_close: number
  touch_type: string
  held: boolean
  bounce_pct: number
  bars_ago: number
}

export interface TradeSetup {
  ticker: string
  last_close: number
  date: string
  computed_at?: string
  technicals: {
    rsi: number
    rsi_state: string
    rsi_method?: 'WILDER'  // TP8: present only when the setup RSI is not the simple average
    atr_method?: 'WILDER'  // TP8: present only when the setup ATR is not the simple mean
    stoch_k: number
    atr: number
    atr_pct: number
    ma10: number | null
    ma20: number | null
    ma50: number | null
    ma100: number | null
    ma200: number | null
    ema8: number
    ema21: number
    ema50: number
    vwap: number
    price_vs_vwap: string
    dist_to_8ema: number
    dist_to_21ema: number
    trend_consistency: number
    macd: number
    macd_signal: number
    macd_histogram: number
    macd_histogram_previous: number
    macd_state: 'BULLISH_RISING' | 'BULLISH_FADING' | 'BEARISH_FALLING' | 'BEARISH_IMPROVING'
    adx: number | null
    plus_di: number | null
    minus_di: number | null
    historical_volatility_pct: number | null
    historical_volatility_percentile: number | null
    historical_volatility_state: 'ELEVATED' | 'NORMAL' | 'QUIET' | 'UNAVAILABLE'
    relative_volume: number | null
    volume_trend_ratio: number | null
    volume_trend_pct: number | null
    volume_trend_state: 'EXPANDING' | 'STABLE' | 'CONTRACTING' | 'UNAVAILABLE'
    volume_slope: number | null
    volume_slope_state: 'RISING' | 'FALLING' | 'FLAT' | 'UNAVAILABLE'
    volume_sparkline: number[]
    cmf_20: number | null
    volume_pressure: 'ACCUMULATION' | 'BALANCED' | 'DISTRIBUTION' | 'UNAVAILABLE'
    range_low: number
    range_high: number
    range_position_pct: number
  }
  ema_alignment: {
    primary: string
    primary_detail: string
    confirm_interval: string
    confirm: string | null
    confirm_ema8: number | null
    confirm_ema21: number | null
    multi_tf_agree: boolean | null
  }
  level_retests: {
    primary: LevelRetest[]
    confirm: LevelRetest[]
    confirm_interval: string
  }
  momentum: { state: string; detail: string }
  direction: { bias: string; conviction: string; bull_signals: number; bear_signals: number }
  golden_cross: { type: string; bars_ago: number | null; detail: string } | null
  interval: string
  signals: string[]
  candlestick_patterns: CandlestickConfirmation[]
  structural_patterns: StructuralPattern[]
  entries: TradeSetupEntry[]
  zones: TradeSetupZone[]
  targets: TradeSetupLevel[]
  stops: TradeSetupLevel[]
  timing: { urgency: string; detail: string }
  duration: { estimate: string; detail: string }
  /** TP4 (Nov 22): under grade rule V2 the grade is the net of supporting over opposing points; 'N/A' when they tie. */
  confluence: { grade: string; count: number; rule?: string; supporting?: number; opposing?: number; net?: number; agreement?: number | null; reason?: string | null }
  strategy_results: {
    ma_crossover: { signal: string; spread_pct: number | null; days_since_cross: number | null; weekly_signal: string | null; markers: string[] } | null
    momentum_pullback: { grade: string; score: number } | null
    bearish_bounce: { grade: string; score: number } | null
    gaps: { support_count: number; resistance_count: number } | null
    fvg: { bull_unmitigated: number; bear_unmitigated: number; total: number } | null
    fibonacci: {
      scoring_role: 'structural_context_only'
      signal: string
      trend_direction: 'uptrend_retracement' | 'downtrend_retracement'
      swing_basis: 'structural_confirmed_leg'
      swing_detection_pct: number
      scope_bars: number
      swing_high: number
      swing_low: number
      swing_high_date: string
      swing_low_date: string
      swing_size_pct: number
      progress_reached_pct: number
      progress_current_pct: number
      target_kind: 'retracement' | 'extension'
      retracement_levels: Array<{ name: string; price: number; kind: 'retracement' | 'full_retracement' }>
      extension_levels: Array<{ name: string; price: number; kind: 'extension' }>
      target_levels: Array<{ name: string; price: number; kind: 'retracement' | 'full_retracement' | 'extension' }>
      developing_pivot: {
        type: 'high' | 'low'
        price: number
        date: string
        move_pct_from_confirmed: number
      }
      active_leg?: {
        status: 'provisional'
        level_role: 'provisional_support' | 'provisional_resistance'
        trend_direction: 'uptrend_retracement' | 'downtrend_retracement'
        start: { type: 'high' | 'low'; price: number; date: string }
        end: { type: 'high' | 'low'; price: number; date: string }
        swing_range: number
        swing_size_pct: number
        retracement_pct: number
        progress_reached_pct: number
        progress_current_pct: number
        levels: Array<{ name: string; price: number }>
        nearest_level: string
        nearest_level_price: number
        distance_pct: number
        confirmation: {
          condition: 'at_or_below' | 'at_or_above'
          price: number
          reversal_pct: number
        }
        current_state: {
          id: 'unconfirmed_range'
          detail: string
        }
        scenarios: Array<{
          id: 'continuation' | 'confirmation' | 'unconfirmed_range' | 'support_hold' | 'resistance_hold' | 'failure'
          title: string
          condition: 'above' | 'below' | 'at_or_below' | 'at_or_above' | 'between' | 'after_confirmation'
          trigger_price?: number
          lower_price?: number
          upper_price?: number
          detail: string
          levels: Array<{ name: string; price: number }>
        }>
      }
      confirmed_legs: Array<{
        status: 'valid' | 'invalidated'
        is_primary: boolean
        level_role: 'confirmed_support' | 'confirmed_resistance'
        trend_direction: 'uptrend_retracement' | 'downtrend_retracement'
        start: { type: 'high' | 'low'; price: number; date: string }
        end: { type: 'high' | 'low'; price: number; date: string }
        swing_range: number
        swing_size_pct: number
        levels: Array<{ name: string; price: number }>
        nearest_level: string
        nearest_level_price: number
        distance_pct: number
        invalidation: {
          condition: 'below' | 'above'
          price: number
          date: string | null
        }
      }>
      nearest_level: string
      nearest_level_price: number
      distance_pct: number
      retracement_pct: number
      levels: Array<{ name: string; price: number }>
    } | null
  }
}

export interface MultiTradeSetupResponse {
  ticker: string
  setups: Partial<Record<'30m' | '1h' | '1d' | '1wk' | '1mo', TradeSetup>>
  errors: Partial<Record<'30m' | '1h' | '1d' | '1wk' | '1mo', string>>
  setup_sources: Partial<Record<
    '30m' | '1h' | '1d' | '1wk' | '1mo',
    'MATERIALIZED_CURRENT_PROJECTION' | 'LEGACY_REQUEST_TIME'
  >>
  setup_read_metrics?: Partial<Record<'30m' | '1h' | '1d' | '1wk' | '1mo', {
    status: 'READY' | 'MISSING' | 'STALE' | 'EXPIRED'
    read_mode: 'MATERIALIZED'
    source: 'MATERIALIZED_CURRENT_PROJECTION'
    process_started_at: string
    analysis_run_id?: string
    evidence_id?: string
    expected_market_time?: string
    market_time?: string
    observed_at?: string
    published_at?: string
    projection_read_latency_ms?: number
    staleness_seconds?: number
    is_serveable?: boolean
    staleness_sessions?: number
    max_serveable_stale_sessions?: number
  }>>
  confluence_zones: ConfluenceZone[]
  as_of: string
}

export const getMultiTradeSetup = async (ticker: string, refresh = false, snapshotId?: string, closingView = false): Promise<MultiTradeSetupResponse> => {
  const params = refresh ? { refresh: true } : undefined
  const response = await api.get(`/stock/${ticker}/trade-setup/multi`, { params: retainedTickerParams(params, snapshotId, closingView) })
  return response.data
}

// Get Tickers Overview (OHLC + daily MAs + weekly MAs)
export const getTickersOverview = async (scanDate?: string, refresh = false, snapshotId?: string): Promise<TickerOverviewRow[]> => {
  const params: Record<string, string | boolean> = {}
  if (scanDate) params.scan_date = scanDate
  if (refresh) params.refresh = true
  if (snapshotId) params.snapshot_id = snapshotId
  const response = await api.get('/tickers/overview', { params: tickerParams(params) })
  return response.data
}

// ============================================================================
// CROSS-SECTIONAL SIGNAL (validated momentum model)
// ============================================================================

export type DiscoveryState =
  | 'CONTINUATION'
  | 'REVERSAL_WATCH'
  | 'EMERGING_REVERSAL'
  | 'REVERSAL_CONFIRMED'
  | 'CONFLICT'
  | 'LAGGARD'
  | 'NEUTRAL'

export interface SectorRotationWindow {
  average_return: number
  positive_breadth: number
  tickers: number
  rank: number
}

export interface SectorCrossSectionalSkew {
  long_skew: number
  short_skew: number
  average_percentile: number | null
  covered: number
  net_tilt: number | null
  long_names: string[]
  short_names: string[]
}

export interface SectorLeaderRow {
  ticker: string
  return_pct: number
}

export interface SectorIntelligenceRow {
  sector: string
  rotation: Record<string, SectorRotationWindow | null>
  rotation_delta: number | null
  discovery_mix: Partial<Record<DiscoveryState, number>>
  discovery_universe: number
  cross_sectional_skew: SectorCrossSectionalSkew | null
  leaders: Record<string, SectorLeaderRow[]>
  laggards: Record<string, SectorLeaderRow[]>
}

export interface SectorIntelligenceResponse {
  trade_date: string | null
  discovery_trade_date: string | null
  cross_sectional_trade_date: string | null
  sessions: number[]
  leader_sessions: number[]
  results: SectorIntelligenceRow[]
}

export const getSectorIntelligence = async (leaderLimit = 5): Promise<SectorIntelligenceResponse> => {
  const response = await api.get('/sector-intelligence', { params: { leader_limit: leaderLimit } })
  return response.data
}

export interface OptionsEnvelope<T> {
  available: boolean
  reason: string | null
  data_tier: string
  generated_at: string
  as_of: string | null
  observed_at: string | null
  policy_sha256: string | null
  model_version: string | null
  data: T
  release_id?: string
  release_cutoff?: string
  retained_session_date?: string
  valid_until?: string
  checked_at?: string
  stale?: boolean
  staleness_seconds?: number
  serving_latest_available?: boolean
  /** Nov 21: set only on a read served between the open and the session's first Options window. */
  phase?: 'SINCE_OPEN_BEFORE_FIRST_WINDOW'
  since_open?: OptionsSinceOpen
}

/** Nov 21: what a read between the open and the session's first Options window was served from. */
export interface OptionsSinceOpen {
  contract: string
  session_date: string
  session_open: string
  chain_captured_at: string | null
  stream_as_of: string | null
  options_cohort_id: string | null
  replaces_release: { session_date: string; cutoff: string | null }
  alerts: 'AWAIT_FIRST_WINDOW'
  definition: string
}

export const optionsDataTierLabel = (dataTier?: string): string => {
  if (dataTier === 'REAL-TIME ADVANCED RESEARCH DATA') return 'Real-time Advanced'
  if (dataTier === '15-MINUTE DELAYED RESEARCH DATA') return '15-minute delayed'
  return dataTier || 'Stored research data'
}

export type OptionEventWindowState = 'BLOCKED' | 'CLEAR' | 'UNAVAILABLE' | 'NOT_APPLICABLE'

export interface OptionCalendarEvent {
  market_event_id: string
  event_type: 'EARNINGS' | 'FED_RATE_DECISION'
  affected_underlying: string | null
  scheduled_time: string
  source: string
  source_key: string
  announcement_time: string | null
  source_observed_at: string
  first_observed_at: string
  confidence: string | number | null
  status: string
  payload_sha256: string
}

export interface OptionCalendarCoverage {
  coverage_id: string
  event_type: 'EARNINGS' | 'FED_RATE_DECISION'
  affected_underlying: string | null
  window_start: string
  window_end: string
  source: string
  source_key: string
  source_observed_at: string
  first_observed_at: string
  payload_sha256: string
}

export interface OptionTickerCalendarData {
  underlyer: string
  asset_type: 'STOCK' | 'ETF'
  configured_source: string | null
  decision_window_start: string
  decision_window_end: string
  earnings_state: OptionEventWindowState
  fed_state: OptionEventWindowState
  events: OptionCalendarEvent[]
  coverage: OptionCalendarCoverage[]
}

export interface OptionFlowOpenInterestChange {
  settlement_session: string
  prior_settlement_session: string
  matched_contract_count: number
  current_contract_count: number
  matched_coverage_fraction: number
  call_open_interest_change: number
  put_open_interest_change: number
  total_open_interest_change: number
}

export interface OptionFlowSummary {
  underlying: string
  asset_type: 'STOCK' | 'ETF'
  batch_id: string
  matrix_id: string
  scheduled_cycle: string
  market_data_time: string
  first_observed_at: string
  received_row_count: number
  retained_row_count: number
  retention_fraction: number
  model_version: string
  spot: string
  contract_count: number
  expiration_count: number
  strike_count: number
  call_contract_count: number
  put_contract_count: number
  call_volume: number
  put_volume: number
  total_volume: number
  call_open_interest: number
  put_open_interest: number
  total_open_interest: number
  call_premium_activity: string
  put_premium_activity: string
  total_premium_activity: string
  premium_activity_contract_count: number
  put_call_volume_ratio: number | null
  put_call_open_interest_ratio: number | null
  open_interest_change: OptionFlowOpenInterestChange | null
  /** Nov 10: BREADTH when the row covers the full listed chain rather than the streamed contracts. */
  coverage_source?: 'BREADTH'
  streamed_contract_count?: number | null
}

export interface OptionFlowExpiration {
  expiration_date: string
  calendar_dte: number
  contract_count: number
  call_volume: number
  put_volume: number
  call_open_interest: number
  put_open_interest: number
  call_premium_activity: string
  put_premium_activity: string
}

export interface OptionFlowStrike {
  expiration_date: string
  strike: string
  contract_count: number
  call_volume: number
  put_volume: number
  call_open_interest: number
  put_open_interest: number
}

export interface OptionFlowContract {
  /** Null for a full-chain (breadth) contract outside the catalog (OF3, Nov 12); `contract_ticker` identifies a row. */
  contract_id: number | null
  contract_ticker: string
  contract_type: 'CALL' | 'PUT'
  expiration_date: string
  calendar_dte: number
  strike: string
  spot: string
  day_volume: number
  open_interest: number | null
  model_mark: string | null
  display_mark: string | null
  local_iv: number | null
  local_delta: number | null
  volume_open_interest_ratio: number | null
  volume_baseline?: string
  premium_activity: string | null
  moneyness_fraction: string
}

export interface OptionFlowData {
  serving_mode: 'CURRENT_POLICY' | 'HISTORICAL_PREVIOUS_POLICY'
  active_policy_sha256: string
  active_configuration_sha256: string
  underlyers: OptionFlowSummary[]
  selected: string
  session_date: string | null
  selected_summary: OptionFlowSummary | null
  expirations: OptionFlowExpiration[]
  strikes: OptionFlowStrike[]
  top_contracts: OptionFlowContract[]
  coverage_source?: 'BREADTH'
  breadth?: { breadth_state?: string; breadth_observed_at?: string; breadth_contracts?: number; breadth_reason?: string | null
    /** R48 (Nov 11): a later capture that was not COMPLETE; the chain shown is the last COMPLETE one. */
    latest_capture_state?: string; latest_capture_at?: string; latest_capture_reason?: string | null }
  /** R48: tickers served from their streamed contracts; `selected` when the selected ticker is one of them. */
  breadth_fallback?: { selected: boolean; streamed_only: string[] } | null
  directional_flow_available: false
  quote_liquidity: 'NOT_AVAILABLE'
  trade_tape_scope: 'EXCLUDED_FROM_TOTALS_WATCHLIST_BIASED'
  definitions: Record<string, string>
}

export type OptionCandidateStatus = 'SELECTED' | 'SUPPRESSED' | 'REJECTED'
export type OptionCandidatePersona = 'INCOME' | 'DEFINED_RISK_INCOME' | 'MOMENTUM' | 'NEUTRAL_VOL'

export interface OptionCandidateLeg {
  snapshot_id?: string
  batch_id?: string | null
  leg_index: number
  contract_id: number
  contract_ticker: string
  side: 'BUY' | 'SELL'
  ratio: number
  multiplier: number
  expiration_date: string
  strike: string
  contract_type: 'CALL' | 'PUT'
  model_mark: string | null
  local_iv: number | null
  local_delta: number | null
  local_gamma: number | null
  // Available when the reader projects original leg market evidence.
  local_theta_per_day?: number | null
  local_vega_per_vol_point?: number | null
  local_rho_per_rate_point?: number | null
  spot?: string | null
  day_volume?: number | null
  open_interest?: number | null
  source_market_time: string
  mark_source: string
  time_to_expiration_years?: number | null
  risk_free_rate?: number | null
  dividend_yield?: number | null
  model_version?: string | null
  valuation_policy_version?: string | null
  valuation_policy_sha256?: string | null
  normalized_payload_sha256?: string | null
  quality_flags: string[]
  quote_bid: string | null
  quote_ask: string | null
  quote_midpoint: string | null
  quote_spread_midpoint: number | null
}

export interface OptionCandidateRow {
  calendar_dte?: number
  candidate_id: string
  matrix_id: string
  strategy_name: string
  strategy_version: string
  display_name: string
  underlying: string
  candidate_kind: 'RESEARCH_ONLY' | 'SINGLE_CONTRACT' | 'MULTI_LEG'
  strategy_archetype: string
  persona_tags: OptionCandidatePersona[]
  structure_type: string
  structure_risk_class: string
  expiration_date: string | null
  candidate_rank: number
  status: OptionCandidateStatus
  primary_metric_name: string | null
  primary_metric_value: number | null
  rank_components: Record<string, unknown>
  primary_evidence: Record<string, unknown>
  net_premium: string | null
  collateral_required: string | null
  capital_at_risk: string | null
  maximum_profit: string | null
  maximum_loss: string | null
  return_on_collateral: number | null
  return_on_risk: number | null
  breakevens: string[]
  execution_eligibility: 'PAPER_PROXY' | 'LIVE_CANDIDATE' | null
  reason_codes: string[]
  management_policy_version: string | null
  management_policy: Record<string, unknown>
  policy_sha256: string
  model_version: string
  market_data_time: string
  observed_time: string
  valid_until: string | null
  presentation_metadata: Record<string, unknown>
  source_contract_id: number | null
  source_contract_ticker: string | null
  legs: OptionCandidateLeg[]
}

export interface OptionCandidatesData {
  serving_mode: 'CURRENT_POLICY' | 'HISTORICAL_PREVIOUS_POLICY'
  active_policy_sha256: string
  title: 'Weekly Research Candidates'
  rows: OptionCandidateRow[]
  total: number
  limit: number
  offset: number
  status_counts: {
    selected: number
    suppressed: number
    rejected: number
  }
  quote_liquidity: 'NOT_AVAILABLE'
  execution_mode: 'READ_ONLY_RESEARCH'
}

export type OptionDetectorSort = 'triggered_at' | 'run' | 'underlyer' | 'detector' | 'category' | 'strategy' | 'rank' | 'entry_limit'

export interface AdvancedOptionsV2Status {
  version: 'advanced-options-v2-read-seam-v1'
  enabled: boolean
  reason: string | null
  stage_catalog: 'stages_v4'
  snapshot_type: null
  provider_fetch_performed: false
  detector_work_performed: false
  publication_performed: false
  pointer_advanced: false
}

export const getAdvancedOptionsV2Status = async (): Promise<AdvancedOptionsV2Status> => {
  if (realtimeOptionsReadsEnabled()) {
    return (await api.get<AdvancedOptionsV2Status>('/realtime/options-v2/status', { params: optionParams() })).data
  }
  const envelope = (await api.get<OptionsEnvelope<AdvancedOptionsV2Status>>('/options/advanced-v2/status')).data
  return envelope.data
}

export type AdvancedOptionsV2ProjectionType = 'OPTIONS_FLOW' | 'OPTIONS_SCREENER' | 'OPTIONS_ALERTS' | 'OPTIONS_MARKS'

export interface AdvancedOptionsV2AlertLane {
  detector: string
  state: string
  reason_codes: string[]
  outcome_sha256: string
}

export interface AdvancedOptionsV2AlertEvaluation {
  evaluation_id: string
  event_id: string
  detector: string
  underlyer: string
  selection_status: string
  observed_at: string
  payload_sha256: string
  payload: Record<string, unknown>
  candidate_id: string | null
}

export interface AdvancedOptionsV2AlertsData {
  status: string
  lanes: AdvancedOptionsV2AlertLane[]
  evaluations: AdvancedOptionsV2AlertEvaluation[]
  production_authorized: false
  delivery_authorized: false
}

export interface AdvancedOptionsV2AlertsProjection {
  available: boolean
  reason: string | null
  cohort_id: string
  snapshot_type: 'OPTIONS_ALERTS'
  snapshot_id?: string
  generated_at?: string
  release_id?: string
  release_cutoff?: string
  release_manifest_sha256?: string
  provider_fetch_performed: false
  detector_work_performed: false
  publication_performed: false
  advanced_options_v2_enabled?: true
  data: AdvancedOptionsV2AlertsData | null
}

export const getAdvancedOptionsV2Projection = async (
  snapshotType: AdvancedOptionsV2ProjectionType,
): Promise<AdvancedOptionsV2AlertsProjection> => {
  if (!realtimeOptionsReadsEnabled()) {
    throw new Error('Advanced Options V2 stored reads are disabled')
  }
  return (await api.get<AdvancedOptionsV2AlertsProjection>(
    `/realtime/options-v2/projections/${snapshotType}`,
    { params: optionParams() },
  )).data
}

export interface OptionDetectorDatasets {
  storage_ready: boolean
  datasets: string[]
  dataset_sessions: Record<string, string[]>
  sessions: string[]
  session_datasets: Record<string, string>
  current_session_date: string | null
  current_dataset_id: string | null
  default_dataset_id: string | null
  configured_dataset_id: string | null
  configured_effective_from: string | null
}

export const getOptionDetectorDatasets = async (): Promise<OptionsEnvelope<OptionDetectorDatasets>> => {
  requireRealtimeOptionsReads()
  return (await api.get('/options/alerts/datasets', { params: optionParams() })).data
}

export interface OptionAlertSchedule {
  dataset_id: string
  as_of: string
  scheduled_cycle: string
  window_start: string
  window_end: string
  status: 'UPCOMING' | 'DUE'
  warning: boolean
  unpublished_windows: number
  last_unpublished_cycle: string | null
  evaluation_attempts?: {
    available: boolean
    attempts: Array<{ scheduled_cycle: string; started_at: string; finished_at: string | null;
      status: 'RUNNING' | 'FAILED' | 'INCOMPLETE' | 'UNVERIFIED'; reason: string | null }>
  }
  dataset_timing: 'EXPECTED_CHECK_WINDOW_NOT_COMPLETION_DEADLINE'
}

export const getOptionAlertSchedule = async (): Promise<OptionsEnvelope<OptionAlertSchedule>> => {
  requireRealtimeOptionsReads()
  return (await api.get('/options/alerts/schedule', { params: optionParams() })).data
}

export interface OptionAlertOriginalPackage {
  status: 'AVAILABLE' | 'UNAVAILABLE'
  basis?: 'ORIGINAL_CANDIDATE_SNAPSHOTS'
  structure_type?: string
  expiration_date?: string | null
  calendar_dte?: number | null
  net_premium?: string | null
  capital_at_risk?: string | null
  maximum_loss?: string | null
  maximum_profit?: string | null
  breakevens?: string[]
  market_data_time?: string
  observed_time?: string
  legs: OptionCandidateLeg[]
}

export interface OptionDetectorRunSummary {
  run_id: string
  scheduled_cycle: string
  selected_at: string
  published_at: string
  market_time: string
  observed_time: string
  expected_underlyings: number
  covered_underlyings: number
  coverage_status?: 'COMPLETE' | 'PARTIAL'
  unavailable_underlyers?: Record<string, string[]>
  selection_counts: Record<string, number>
  rejections: Record<string, number>
}

export interface OptionLocalSurfaceObservation {
  schema_version?: 'option_local_surface_decision_v1'
  contract_type: 'CALL' | 'PUT'
  expiration_date: string
  market_cutoff: string
  decision_at: string
  valid_until: string
  input_count: number
  policy_sha256: string
  source_sha256: string
  finding_disposition: string
  stock_context_status: string
  reasons: string[]
  findings: Array<{ contract_id: number; snapshot_id: string; strike: string; local_iv: number;
    fitted_iv: number; residual: number; robust_z: number }>
}

export interface OptionO1IndicatorObservation {
  schema_version: 'option_o1_indicator_observation_v1' | 'option_o1_indicator_observation_v2' | 'option_o1_indicator_observation_v3'
  baseline_disposition: string
  baseline_reasons: string[]
  volume_oi_ratio: number
  contract_id: number
  snapshot_id: string
  decision_at: string
  valid_until: string
  outcome_status: 'NOT_YET_MEASURED'
  package_status: 'NOT_ASSESSED'
  measurements: Array<{ component_key: string; metric_id: string; unit: string;
    status: 'READY' | 'UNAVAILABLE'; value: number | null; reason_codes: string[] }>
  challengers: Array<{ challenger_id: string; verdict: 'PASS' | 'FAIL' | 'UNAVAILABLE';
    metric_ids: string[]; reason_codes: string[] }>
}

export interface OptionStockSetupIndicatorObservation {
  schema_version: 'option_stock_setup_indicator_observation_v1'
  detector_id: 'OS1' | 'OS2'
  baseline_disposition: string
  baseline_reasons: string[]
  decision_at: string
  valid_until: string
  setup_source: {
    source_status: 'ACTIVE_AT_SOURCE_READ' | 'EXPIRED_BEFORE_SOURCE_READ'
    publication_market_time: string
    published_at: string
    candidate_payload_sha256: string
  }
  outcome_status: 'NOT_YET_MEASURED'
  package_status: 'NOT_ASSESSED'
  measurements: Array<{ metric_id: string; unit: string;
    status: 'READY' | 'UNAVAILABLE'; value: number | null; reason_codes: string[] }>
  challengers: Array<{ challenger_id: string; verdict: 'PASS' | 'FAIL' | 'UNAVAILABLE';
    metric_ids: string[]; reason_codes: string[] }>
}

export interface OptionO3CreditObservation {
  schema_version: 'option_o3_credit_observation_v1'
  detector_id: 'O3'
  underlyer: string
  direction: -1 | 1
  candidate_rank: number
  structure_type: 'PUT_CREDIT_VERTICAL' | 'CALL_CREDIT_VERTICAL'
  decision_at: string
  valid_until: string
  disposition: 'QUALIFIED_INDICATIVE'
  net_credit: string
  maximum_profit: string
  maximum_loss: string
  breakeven: string
  return_on_risk: string
  structural_invalidation: string
  pricing_basis: 'ORIGINAL_COHERENT_MODEL_MARKS'
  legs: Array<{ leg_index: number; snapshot_id: string; contract_id: number; contract_ticker: string;
    side: 'BUY' | 'SELL'; ratio: number; multiplier: 100; expiration_date: string; strike: string;
    spot: string; model_mark: string; local_iv: number; local_delta: number; local_gamma: number;
    local_theta_per_day: number; local_vega_per_vol_point: number; local_rho_per_rate_point: number;
    day_volume: number | null; open_interest: number | null; bid: string | null; ask: string | null;
    source_market_time: string; mark_source: string; valuation_policy_version: string;
    valuation_policy_sha256: string }>
}

// G106 D5 (Nov 18): F0DTE, the 0DTE intraday lane, is an alert's detector id (its evaluations ride the O1 lane).
// The API's ?detector= filter does not accept it yet (portal_api Literal lists move with the next API package).
export type OptionDetectorId = 'O1' | 'O2' | 'O3' | 'OS1' | 'OS2' | 'F0DTE'

export interface OptionDetectorEvaluationReview {
  storage_ready: boolean
  dataset_id: string | null
  datasets: string[]
  sessions: string[]
  session_date: string | null
  as_of: string
  maximum_new_alerts: number
  completed_runs: OptionDetectorRunSummary[]
  outcome_status: string
  total: number
  models: Array<{
    detector_id: OptionDetectorId; evaluated: number; detected: number; selected: number;
    not_selected: number; repeats: number; observations: number;
    accepted?: boolean; lane_state?: 'COMPLETE_SELECTED' | 'COMPLETE_ZERO' | 'BLOCKED' | 'UNAVAILABLE';
    reason_codes?: string[];
    measured: number | null; positive_rate: number | null; mean_net_return: number | null; outcome_status: string;
  }>
  rows: Array<{
    evaluation_id: string; candidate_id: string | null; run_id: string; scheduled_cycle: string;
    detector_id: OptionDetectorId; origin: 'OPTIONS_FIRST' | 'STOCK_FIRST'; underlyer: string;
    direction: -1 | 1 | null; category: string; strategy_name: string | null; candidate_rank: number | null;
    selection_status: 'SELECTED' | 'NOT_SELECTED' | 'REPEAT' | 'OBSERVATION'; selection_reason: string;
    plan_sha256: string | null; selected_at: string; entry_deadline: string | null; exit_deadline: string | null;
    entry_limit: string | null; outcome_status: string; net_return: number | null;
    event_horizon_status: string | null; shared_model_exposure: boolean;
    observation?: OptionLocalSurfaceObservation | OptionO1IndicatorObservation | OptionO3CreditObservation | OptionStockSetupIndicatorObservation;
  }>
  cells: Array<{
    detector_id: OptionDetectorId; selection_status: string; selection_reason: string;
    occurrences: number; distinct_packages: number; repeated_package_occurrences: number;
    measured: number | null; positive_rate: number | null; mean_net_return: number | null; outcome_status: string;
  }>
}

export const getOptionDetectorEvaluations = async (params: {
  session_date?: string; dataset_id?: string; detector?: OptionDetectorId;
  underlyer?: string; sort_by?: OptionDetectorSort; sort_order?: 'asc' | 'desc';
  selection_status?: 'SELECTED' | 'NOT_SELECTED' | 'REPEAT' | 'OBSERVATION'; limit?: number; offset?: number;
}): Promise<OptionsEnvelope<OptionDetectorEvaluationReview>> => {
  requireRealtimeOptionsReads()
  return (await api.get('/options/alerts/evaluations', { params: optionParams(params) })).data
}

export interface OptionCurrentMark {
  status: 'FRESH' | 'STALE' | 'UNAVAILABLE'
  reason: string | null
  market_time: string | null
  observed_time: string | null
  oldest_leg_market_time?: string
  age_seconds: number | null
  maximum_age_seconds?: number
  signed_package_mark: string | null
  package_price: string | null
  gross_pnl: string | null
  price_return: string | null
  estimated_cost: string | null
  net_pnl: string | null
  net_return: string | null
  basis: string
  price_return_basis: string
  net_return_basis: string
  valuation_policy_sha256?: string
  source_snapshot_ids?: string[]
  after_exit_deadline?: boolean | null
  slippage: 'UNAVAILABLE'
  execution_permission: false
}

/** OA2 (Nov 12): model exit estimate for a single bought contract whose detector sets no stop or target (O1). Prices
 * per share; the stock levels are the expected move to the exit deadline (spot x IV x sqrt(time)); not a fill. */
export interface OptionAlertModelExit {
  status: 'AVAILABLE' | 'UNAVAILABLE'
  reason: string | null
  policy_version: string
  basis: 'EXPECTED_MOVE_TO_EXIT'
  target_sigma: number
  stop_sigma: number
  per: 'SHARE'
  not_a_fill: true
  valuation_time?: string
  exit_at?: string
  iv?: number
  spot?: string
  expected_move?: string
  stock_target?: string
  stock_stop?: string
  entry_price?: string
  target_price?: string
  stop_price?: string
  target_price_at_exit?: string
  reward_risk?: number | null
  breakeven_stock_at_exit?: string | null
  breakeven_sigma_at_exit?: number | null
}

export interface OptionDetectorAlertReview {
  version: 'option_detector_alert_review_v2'
  dataset_id: string
  scope: 'LATEST' | 'HISTORY'
  status: 'COMPLETE' | 'PARTIAL' | 'NO_COMPLETE_RUN' | 'RUNNING' | 'FAILED' | 'INCOMPLETE' | 'UNVERIFIED'
  latest_attempt?: { scheduled_cycle: string; started_at: string; finished_at: string | null;
    status: 'RUNNING' | 'FAILED' | 'INCOMPLETE' | 'UNVERIFIED'; reason: string | null } | null
  as_of: string
  latest_run_id: string | null
  run: OptionDetectorRunSummary | null
  latest_run: OptionDetectorRunSummary | null
  runs: OptionDetectorRunSummary[]
  session_date: string | null
  sessions: string[]
  total: number
  new_alerts: number
  detected_observations?: number
  repeat_hits: number
  maximum_new_alerts: number
  outcome_status: 'NOT_BOUND_TO_PROSPECTIVE_OUTCOMES'
  execution_permission: false
  /** R45 (Nov 11): Day History of the current session leaves out the latest run (shown in Latest Run). */
  withheld_run?: OptionDetectorRunSummary | null
  rows: Array<{
    evaluation_id: string; candidate_id: string; matrix_id: string; run_id: string; scheduled_cycle: string;
    triggered_at: string | null;
    /** R46 (Nov 11): detectors that triggered this contract and side, first one first; later ones as confirmations. */
    detectors?: OptionDetectorId[];
    confirmations?: Array<{ detector_id: OptionDetectorId; triggered_at: string | null; entry_limit: string | null;
      net_premium: string | null; hit_count: number }>;
    detector_id: OptionDetectorId; origin: 'OPTIONS_FIRST' | 'STOCK_FIRST'; underlyer: string;
    direction: -1 | 1; category: string; strategy_name: string | null; candidate_rank: number | null; first_selected_at: string;
    hit_count: number; repeat_count: number; confirmation_timeframes?: string[]; last_seen_at: string; plan_sha256: string | null;
    management_status: 'MONITORING' | 'TARGET_MET' | 'STOP_LOSS_HIT' | 'EXPIRED' | 'NOT_APPLICABLE' | 'UNAVAILABLE';
    entry_limit: string | null; entry_deadline: string | null; exit_deadline: string | null;
    management_policy: Record<string, unknown>; event_horizon_status: string | null; original_package: OptionAlertOriginalPackage;
    current_mark: OptionCurrentMark | null;
    setup_follow?: import('../pages/optionsAlertPresentation').OptionSetupFollow | null;
    observation?: OptionLocalSurfaceObservation | OptionO3CreditObservation;
    outcome_status: 'NOT_BOUND_TO_PROSPECTIVE_OUTCOMES'; net_return: null; fill: null;
    model_exit?: OptionAlertModelExit | null;
  }>
}

export const getOptionDetectorAlerts = async (params: {
  dataset_id: string; scope?: 'LATEST' | 'HISTORY'; session_date?: string;
  session_rollup?: boolean;
  underlyer?: string; sort_by?: OptionDetectorSort; sort_order?: 'asc' | 'desc';
  detector?: OptionDetectorId; limit?: number; offset?: number;
}): Promise<OptionsEnvelope<OptionDetectorAlertReview>> => {
  requireRealtimeOptionsReads()
  return (await api.get('/options/alerts/detector-runs', { params: optionParams(params) })).data
}

export interface OptionDiscoveryCatalog {
  version: string
  contract_filters?: Record<string, { label: string; unit: string; minimum?: number; maximum?: number; integer?: boolean; scope?: 'UNDERLYING'
    /** Dec 6: IV rank / percentile - the underlyings that carry a value now (none: the filter is greyed). */
    availability?: { underlyings: string[]; lookback_sessions: number; source: string; reason: string | null } }>
  categories: { id: OptionCandidatePersona; label: string }[]
  models: {
    id: string
    label: string
    output_kind: 'STRUCTURE' | 'OBSERVATION'
    structures: { id: string; category_ids: OptionCandidatePersona[] }[]
  }[]
  /** Built-in screens defined by the backend (options-screen-v1); the API applies them by `screen_id`. */
  screens?: OptionScreenDefinitionSummary[]
}

export interface OptionScreenDefinitionSummary {
  id: string
  version: number
  sha256: string
  name: string
  summary: string
  contract_type: 'CALL' | 'PUT' | null
  sort: string
  descending: boolean
  caps: { per_underlying: number | null; total: number | null }
  rules: string[]
  /** Nov 10: the rule as flat criteria, for prefilling the filter fields; null when the rule is not flat. */
  criteria?: OptionScreenCriterion[] | null
  tiers: Record<string, string> | null
  source: string
  /** Nov 22: the API applies edits to the screen's upper bounds (screen_overrides.maximums). */
  maximums_editable?: boolean
}

export interface OptionScreenCriterion {
  field: string
  op: string
  negated: boolean
  value?: number | number[]
  values_by_tier?: Record<string, number>
}

export interface EligibleChainRow {
  snapshot_id: string
  contract_id: number
  contract_ticker: string
  underlying: string
  contract_type: 'CALL' | 'PUT'
  expiration_date: string
  strike: string
  calendar_dte: number
  spot: string
  model_mark: string
  absolute_delta: number
  local_delta: number
  local_iv: number
  local_gamma: number
  local_theta_per_day: number
  local_vega_per_vol_point: number
  local_rho_per_rate_point?: number | null
  bid?: string | null
  ask?: string | null
  mark_market_data_time?: string | null
  day_volume: number | null
  open_interest: number | null
  /** Served only with REALTIME_V2_OPTIONS_SCREEN_OI_CHANGE=ON: open interest minus the previous session's, per contract. */
  open_interest_previous?: number | null
  open_interest_change?: number | null
  open_interest_change_fraction?: number | null
  volume_open_interest_ratio: number | null
  otm_fraction: string
  market_data_time: string
  first_observed_at: string
  mark_source: string
  quality_flags: string[]
  asset_type?: string | null
  provider?: string | null
  batch_id?: string | null
  matrix_id?: string | null
  expiration_cutoff?: string | null
  time_to_expiration_years?: number | null
  shares_per_contract?: number | null
  exercise_style?: string | null
  spot_market_data_time?: string | null
  display_mark?: string | null
  midpoint?: string | null
  intrinsic_value?: string | null
  extrinsic_value?: string | null
  single_contract_breakeven?: string | null
  provider_iv?: number | null
  provider_delta?: number | null
  provider_gamma?: number | null
  provider_theta?: number | null
  provider_vega?: number | null
  /** STREAM rows are published by the Options window; BREADTH rows come from the chain snapshot. */
  coverage_source?: 'BREADTH' | null
  greeks_reason?: string | null
  valuation_basis?: 'EXACT_EXPIRY' | 'NEAREST_EXPIRY' | null
  day_premium?: string | null
  screen_tier?: string | null
  /** Dec 6: (ask - bid) / midpoint of the retained quote. */
  spread_fraction?: number | null
  /** Dec 6: the underlying's 30-day IV rank / percentile over 252 sessions; null where it has no IV history. */
  iv_rank?: number | null
  iv_percentile?: number | null
  iv_rank_session?: string | null
  iv_rank_reason?: string | null
  last_trade_price?: string | null
  last_trade_at?: string | null
  risk_free_rate?: number | null
  dividend_yield?: number | null
  iv_converged?: boolean | null
  iv_solver?: string | null
  iv_iteration_count?: number | null
  iv_price_error?: number | null
  iv_failure_reason?: string | null
  model_version?: string | null
  revised_observed_at?: string | null
  data_delay_seconds?: number | null
  revision?: number | null
  policy_version?: string | null
  policy_sha256?: string | null
  valuation_policy_version?: string | null
  valuation_policy_sha256?: string | null
  raw_payload_sha256?: string | null
  normalized_payload_sha256?: string | null
  created_at?: string | null
  updated_at?: string | null
}

export interface EligibleChainRequest {
  session_date?: string
  underlyer?: string
  contract_type?: 'CALL' | 'PUT'
  filters: { field: string; minimum?: number; maximum?: number }[]
  sort: string
  descending: boolean
  limit: number
  offset: number
  screen_id?: string
  /** Nov 10: the page's edits to the built-in screen named by screen_id. */
  screen_overrides?: OptionScreenOverrides
}

export interface OptionScreenOverrides {
  minimums: Record<string, number | null>
  /** Nov 22: upper bounds of the screen; sent only to an API that publishes maximums_editable. */
  maximums?: Record<string, number | null>
  tier_minimums: Record<string, Record<string, number>>
  exclude_calendar_dte?: number[]
  caps: { per_underlying: number | null; total: number | null }
}

export interface EligibleChainData {
  rows: EligibleChainRow[]
  total: number
  coverage: { underlying: string; batch_id: string; matrix_id: string; market_time: string; observed_time: string; received: number; retained: number; eligible: number }[]
  missing_underlyers?: string[]
  requested_underlyers?: string[]
  coverage_status?: 'MISSING' | 'PARTIAL' | 'COVERED'
  selection_basis?: 'LATEST_COMPLETE_MATRIX_PER_UNDERLYING'
  serving_mode?: 'CURRENT_POLICY'
  screen?: { id: string; version: number; sha256: string; matched: number; shown: number; untiered_underlyings: string[]; default_tier_underlyings?: string[]; caps?: { per_underlying: number | null; total: number | null } }
  /** Dec 6: contracts with and without an open interest change (no previous close value) in the requested scope. */
  open_interest_change_coverage?: { computed: number; not_computed: number }
}

export interface OptionScenarioResult {
  scenario_result_id: string
  candidate_id: string
  scenario_key: string
  spot_shock_fraction: number
  iv_shock_fraction: number
  time_fraction_remaining: number
  repriced_value: string | null
  profit_loss: string | null
  delta: number | null
  gamma: number | null
  theta_per_day: number | null
  vega_per_vol_point: number | null
  terminal: boolean
  assumptions: Record<string, unknown>
  quality_flags: string[]
}

export interface OptionExecutionGate {
  ledger_version: string
  gate_name: string
  verdict: 'PASS' | 'FAIL' | 'UNAVAILABLE'
  blocking: boolean
  reason_codes: string[]
  evidence: Record<string, unknown>
  evaluated_at: string
}

export interface OptionStockBehaviorGateEvidence {
  gate_id: string
  requirement: 'REQUIRED' | 'ADVISORY'
  verdict: 'PASS' | 'FAIL' | 'UNAVAILABLE' | 'NOT_APPLICABLE'
  factor: string | null
  component_key: string | null
  metric_id: string | null
  formula_id: string | null
  comparator: string
  actual_float: number | null
  actual_text: string | null
  threshold_float: number | null
  source_evidence_ids: string[]
  source_payload_sha256s: string[]
  source_market_times: string[]
  reason_codes: string[]
}

export interface OptionStockBehaviorAssessmentEvidence {
  schema_version: 'option_stock_behavior_assessment_v1'
  detector_policy_version?: string
  detector_policy_sha256?: string
  stock_profile?: string | null
  launch_id?: string | null
  launch_manifest_sha256?: string | null
  disposition: 'ELIGIBLE_RESEARCH' | 'BLOCKED' | 'UNAVAILABLE' | 'NOT_APPLICABLE'
  directional_thesis: string | null
  stock_market_cutoff: string | null
  decision_at: string
  target_horizon: string
  behavior_data_status: string | null
  behavior_alignment_state: string | null
  gates: OptionStockBehaviorGateEvidence[]
  assessment_only: true
  execution_permission: false
}

export interface OptionPackageTermsEvidence {
  schema_version: 'option_package_terms_v1'
  structure: string
  entry_basis: 'CANDIDATE_MODEL_MARKS'
  market_time: string
  observed_at: string
  valid_until: string | null
  net_premium: string
  collateral_required: string | null
  capital_at_risk: string | null
  maximum_loss_status: 'BOUNDED' | 'UNBOUNDED' | 'UNAVAILABLE'
  maximum_loss: string | null
  maximum_profit_status: 'BOUNDED' | 'UNBOUNDED' | 'UNAVAILABLE'
  maximum_profit: string | null
  breakevens: string[]
  research_only: true
  execution_permission: false
}

export interface OptionPackageAssessmentEvidence {
  schema_version: 'option_package_assessment_v1'
  assessment_policy_version: string
  assessment_policy_sha256: string
  valuation_policy_sha256: string
  assessed_at: string
  status: 'READY' | 'UNAVAILABLE'
  package: OptionPackageTermsEvidence | null
  package_terms_sha256: string | null
  reason_codes: string[]
  research_only: true
  execution_permission: false
}

export interface OptionCandidateResearchEvidence {
  version: 'option_candidate_research_evidence_v1'
  detector: {
    id: string
    version: string
    display_name: string
    output_kind: 'OBSERVATION' | 'STRUCTURED_PACKAGE'
  }
  category_ids: OptionCandidatePersona[]
  structure: string
  stock_behavior: {
    availability: 'AVAILABLE' | 'UNAVAILABLE'
    reason: string | null
    payload_sha256?: string
    recorded_at?: string
    assessment: OptionStockBehaviorAssessmentEvidence | null
  }
  package_assessment: {
    availability: 'AVAILABLE' | 'UNAVAILABLE'
    reason: string | null
    payload_sha256?: string
    recorded_at?: string
    assessment: OptionPackageAssessmentEvidence | null
  }
  probability: {
    status: 'UNAVAILABLE'
    value: null
    reason: string
    target: null
    outcome_basis: null
    report_sha256: null
  }
  source_basis: 'PERSISTED_EVIDENCE_ONLY'
  calculation_performed: false
  publication_permission: false
  execution_permission: false
}

export interface OptionCandidateDetailData {
  valuation_assumption?: 'EXPLICIT_ZERO_YIELD_RESEARCH' | 'POLICY_BOUND_SOURCE_INPUTS'
  advisory_context?: {
    gamma: { role: 'ADVISORY'; policy_sha256: string; coverage: string; profiles: Array<{
      scope: string; profile: { net_gamma_notional_per_percent: number; absolute_gamma_notional_per_percent: number;
        coverage_fraction: number; contributing_contract_count: number; convention: string; quality_reasons: string[];
        flip: { flip_spot: string | null; regime_at_spot: string; reasons: string[] } }
    }> }
    trades: { role: 'ADVISORY'; status: string; reason: string | null; volume: number | null; transacted_premium: string | null;
      window_start?: string; window_end?: string; unique_event_count?: number; classification_counts?: Record<string, number>;
      scope?: string; aggressor_side: null; chain_volume_used_as_tape: false }
  }
  candidate: Omit<OptionCandidateRow, 'legs'> & {
    context_status: string | null
    trend_state: string | null
    earnings_blackout_state: string | null
    fed_blackout_state: string | null
    quote_spread_state: string | null
    context_reason_codes: string[] | null
    normalized_legs: Array<Record<string, unknown>>
    decision_context: Record<string, unknown>
    evidence_rank_components: Record<string, unknown>
    trigger_values: Record<string, unknown>
    evidence_quality_flags: string[]
    signal_id: string | null
    signal_status: string | null
    signal_blocked_reasons: string[] | null
  }
  legs: OptionCandidateLeg[]
  scenarios: OptionScenarioResult[]
  execution_gates: OptionExecutionGate[]
  market_event_evidence: Array<{
    market_event_id: string
    event_type: 'EARNINGS' | 'FED_RATE_DECISION'
    affected_underlying: string | null
    scheduled_time: string
    source: string
    source_key: string
    announcement_time: string | null
    source_observed_at: string | null
    first_observed_at: string
    confidence: 'CONFIRMED' | 'ESTIMATED' | 'UNKNOWN'
    status: 'SCHEDULED' | 'COMPLETED' | 'CANCELED' | 'REVISED'
    payload_sha256: string
  }>
  event_coverage_evidence: Array<{
    coverage_id: string
    event_type: 'EARNINGS' | 'FED_RATE_DECISION'
    affected_underlying: string | null
    window_start: string
    window_end: string
    source: string
    source_key: string
    source_observed_at: string | null
    first_observed_at: string
    payload_sha256: string
  }>
  research_evidence?: OptionCandidateResearchEvidence
  quote_liquidity: 'NOT_AVAILABLE'
  execution_mode: 'READ_ONLY_RESEARCH'
}

export interface OptionCurrentAdvancedQuote {
  contract_id: number
  contract_ticker: string
  quote_time: string
  received_at: string
  bid: string
  ask: string
  bid_size: number | null
  ask_size: number | null
  updated_at: string
}

export interface OptionCurrentAdvancedQuotesData {
  quotes: OptionCurrentAdvancedQuote[]
  requested_contract_ids: number[]
  missing_contract_ids: number[]
  source: 'PERSISTED_ADVANCED_QUOTE_CURRENT'
  provider_fetch_performed: false
  execution_permission: false
}

export const getOptionEventCalendar = async (
  underlyer: string,
  daysForward = 30,
  snapshotId?: string,
  closingView = false,
): Promise<OptionsEnvelope<OptionTickerCalendarData>> => {
  const response = await api.get(`/options/calendar/${underlyer}`, {
    params: retainedTickerParams({ days_forward: daysForward }, snapshotId, closingView),
  })
  return response.data
}

export const getOptionFlow = async (
  underlyer?: string,
  sessionDate?: string,
): Promise<OptionsEnvelope<OptionFlowData>> => {
  requireRealtimeOptionsReads()
  const response = await api.get('/options/flow', { params: optionParams({
    underlyer,
    session_date: sessionDate,
    ...(sessionDate ? { read_mode: 'retained' } : {}),
  }) })
  return response.data
}

/** G106 OV1 (Nov 16): dealer exposure per strike and expiry from the stored chain capture (`/api/options/exposure`). */
export type OptionExposureGreek = 'gamma' | 'delta' | 'charm' | 'vanna'
export type OptionExposureWeight = 'oi' | 'oi_volume'
export type OptionExposureScope = '0dte' | '7d' | 'all'

export interface OptionExposureStrike {
  strike: string
  call: number
  put: number
  net: number
  call_open_interest: number
  put_open_interest: number
}

export interface OptionExposureExpiry {
  expiration_date: string
  calendar_dte: number
  call: number
  put: number
  net: number
  absolute: number
  share: number
  contracts: number
}

export interface OptionExposureLevel {
  strike: string
  gamma_notional_per_percent: number
  distance_to_spot_fraction: number
}

export interface OptionExposureRead {
  contract: 'options-exposure-read-v1'
  available: boolean
  reason: string | null
  underlyer: string
  greek: OptionExposureGreek
  weight: OptionExposureWeight
  scope: OptionExposureScope
  greeks_enabled: OptionExposureGreek[]
  underlyers?: string[]
  session_date?: string
  observed_at?: string
  spot?: string
  convention?: string
  units?: { value: string; shares: string }
  definitions?: string
  totals?: { net: number; call: number; put: number; absolute: number; net_shares: number; contracts: number }
  levels?: {
    flip_spot: string | null
    flip_distance_to_spot_fraction: number | null
    regime_at_spot: 'POSITIVE_GAMMA' | 'NEGATIVE_GAMMA' | 'UNDETERMINED'
    flip_search: { low: string; high: string; crossings: number }
    call_wall: OptionExposureLevel | null
    put_wall: OptionExposureLevel | null
    peak_gamma_strike: string | null
    gamma_walls: Array<{ strike: string; share: number; distance_to_spot_fraction: number }>
    net_gamma_notional_per_percent: number
  }
  strikes?: OptionExposureStrike[]
  expiries?: OptionExposureExpiry[]
  /** [strike index, expiry index, call, put] for every filled cell. */
  grid?: Array<[number, number, number, number]>
  largest_levels?: Array<{ strike: string; net: number; call: number; put: number; share: number;
    distance_to_spot_fraction: number; tags: string[] }>
  expiring_today_share?: number
  coverage?: {
    capture_contracts: number
    earlier_capture_rows_excluded: number
    scope_contracts: number
    contributing_contracts: number
    skipped: { zero_weight: number; expired: number; no_greek: number }
    weight_in_scope: number
    weight_with_greeks: number
    weight_coverage_fraction: number | null
    provider_iv_contracts: number
    strike_low: string | null
    strike_high: string | null
    strike_band_fraction: [number, number] | null
    expiry_first: string | null
    expiry_last: string | null
    expiry_count: number
    /** The capture's spot (equity bar at its cutoff) against the provider's underlying price on the quotes. */
    spot_check?: { spot: string; quote_underlying_price: string | null; gap_fraction: number | null }
  }
  cross_check?: {
    source: string
    contracts_compared: number
    provider_missing_contracts: number
    local_absolute: number
    provider_absolute: number
    local_net: number
    provider_net: number
    difference_fraction: number | null
    net_difference_fraction: number | null
  }
  capture?: { latest_capture_state: string; latest_capture_at: string; latest_capture_reason: string | null } | null
  quality_reasons: string[]
  execution_permission: false
  /** Nov 21: the capture is the opened session's and its first Options window has not published yet. */
  phase?: 'SINCE_OPEN_BEFORE_FIRST_WINDOW'
  since_open?: OptionsSinceOpen
}

export const getOptionExposure = async (params: {
  underlyer: string
  greek: OptionExposureGreek
  weight: OptionExposureWeight
  scope: OptionExposureScope
  sessionDate?: string
}): Promise<OptionExposureRead> => {
  requireRealtimeOptionsReads()
  const response = await api.get<OptionExposureRead>('/options/exposure', { params: optionParams({
    underlyer: params.underlyer,
    greek: params.greek,
    weight: params.weight,
    scope: params.scope,
    session_date: params.sessionDate,
  }) })
  return response.data
}

export const getOptionCandidates = async (params?: {
  category?: OptionCandidatePersona
  session_date?: string
  structured_only?: boolean
  minimum_dte?: number
  maximum_dte?: number
  maximum_capital?: number
  sort?: 'DEFAULT' | 'CAPITAL_ASC' | 'DTE_ASC'
  underlyer?: string
  persona?: OptionCandidatePersona
  status?: OptionCandidateStatus
  strategy?: string
  risk_class?: string
  expiration?: string
  limit?: number
  offset?: number
}): Promise<OptionsEnvelope<OptionCandidatesData>> => {
  const response = await api.get('/options/candidates', { params })
  return response.data
}

export const getOptionDiscoveryCatalog = async (): Promise<OptionDiscoveryCatalog> => {
  requireRealtimeOptionsReads()
  const response = await api.get('/options/discovery-catalog', { params: optionParams() })
  return response.data
}

export const queryEligibleChain = async (request: EligibleChainRequest): Promise<OptionsEnvelope<EligibleChainData>> => {
  requireRealtimeOptionsReads()
  const response = await api.post('/options/eligible-chain/query', request, {
    params: optionParams(request.session_date
      ? { session_date: request.session_date }
      : undefined),
  })
  return response.data
}

export const getOptionCandidate = async (
  candidateId: string,
): Promise<OptionsEnvelope<OptionCandidateDetailData>> => {
  requireRealtimeOptionsReads()
  const response = await api.get(`/options/candidates/${candidateId}`, { params: optionParams() })
  return response.data
}

export const getOptionCurrentAdvancedQuotes = async (
  contractIds: number[],
): Promise<OptionsEnvelope<OptionCurrentAdvancedQuotesData>> => {
  requireRealtimeOptionsReads()
  const response = await api.get('/options/quotes/current', { params: optionParams({ contract_id: contractIds }) })
  return response.data
}

export interface OptionAlertAssessment {
  capability: 'OBSERVATION' | 'INDICATIVE' | 'QUOTE_PAPER' | 'EXECUTION'
  status: 'SATISFIED' | 'BLOCKED' | 'UNAVAILABLE' | 'NOT_APPLICABLE'
  blocking_inputs: string[]
}

export interface OptionAlertManagement {
  policy_version: string
  strategy_name: 'DIRECTIONAL_LONG_PREMIUM' | 'DIRECTIONAL_DEBIT_SPREAD'
  stop_loss_fraction: string
  take_profit_fraction: string
  maximum_hold_seconds: number
  minimum_exit_dte: number
}

export interface OptionAlertPreviewRequest {
  entry_deadline?: string
  exit_deadline?: string
  entry_limit?: string
  management_policy?: OptionAlertManagement
}

export interface OptionAlertPreviewData {
  version: string
  status: 'NOT_APPLICABLE' | 'BLOCKED' | 'INDICATIVE_PLAN_VALID'
  candidate_id: string
  assessed_at: string
  original_valid_until: string | null
  source_market_time: string
  source_observed_at: string
  original_package: { legs: OptionCandidateLeg[]; economics: Record<string, unknown> }
  original_management_policy: Record<string, unknown> | null
  original_management_policy_version: string | null
  proposed_management_policy: Record<string, unknown> | null
  qualification: { assessments: OptionAlertAssessment[]; execution_permission: false }
  blockers: Array<{ code: string; field?: string; inputs?: string[]; message?: string }>
  plan_preview: { plan_id: string; plan_sha256: string; source_evidence_omitted: true; plan: Record<string, unknown> } | null
  persisted: false
  publication_permission: false
  execution_permission: false
  paper_position_created: false
}

export const previewOptionAlert = async (candidateId: string, request: OptionAlertPreviewRequest = {}): Promise<OptionsEnvelope<OptionAlertPreviewData>> => {
  requireRealtimeOptionsReads()
  const response = await api.post(`/options/alerts/preview/${candidateId}`, request, { params: optionParams() })
  return response.data
}


export interface AccountEnvelope {
  available: boolean
  status: 'DISABLED'
  reason: string
  generated_at: string
  planned_capabilities: string[]
  user: null
}

// The credential routes answer 501 by design, so the typed envelope arrives on the error path.
const postAccountRequest = async (path: string, payload: unknown): Promise<AccountEnvelope> => {
  try {
    const response = await api.post<AccountEnvelope>(path, payload)
    return response.data
  } catch (error) {
    if (axios.isAxiosError(error) && error.response?.status === 501 && error.response.data) {
      return error.response.data as AccountEnvelope
    }
    throw error
  }
}

export const requestSignIn = (payload: { email: string; password: string }) =>
  postAccountRequest('/auth/signin', payload)

export const requestSignUp = (payload: { email: string; display_name: string; password: string }) =>
  postAccountRequest('/auth/signup', payload)

export const getAccountSession = async (): Promise<AccountEnvelope> => {
  const response = await api.get<AccountEnvelope>('/auth/session')
  return response.data
}


export default api

// ---- Strategy pages (Nov 26): one strategy's rows from the API's in-memory strategy reader (no release pin).
export interface StrategyBoardCoverage {
  status: string | null; evaluated: number | null; unavailable: number | null
  not_evaluated: Array<{ ticker: string; status: string | null; reason: string | null; available_bars: number | null; required_bars: number | null }>
}
export interface StrategyBoardContext {
  sector: string | null; kind: string | null; close: number | null; change: number | null; trend: number | null; trend_label: string | null
  net: number | null; direction: string | null; rank_60: number | null; volatility_state: string | null; relative_volume: number | null
  live?: boolean | null; session: string | null; relative_spy: number | null
  lanes?: Record<string, StockResearchCell[]>; run?: Record<string, number>
}
export interface StrategyBoardScanner<Row> { interval: string; scan_datetime: string; total_scanned: number; total_signals: number; results: Row[] }
export type StrategyBoardPage = 'gaps' | 'ma-crossover' | 'momentum-pullback' | 'bearish-bounce' | 'fibonacci'
export interface StrategyBoard<Scanners = Record<string, StrategyBoardScanner<Record<string, unknown>>>> {
  contract: string; strategy: StrategyBoardPage; interval: '1d' | '1h'; session: string | null; market_time: string | null
  generated_at: string | null; status: string | null; snapshot_id: string | null; cohort_id: string | null; members: number
  staleness_sessions?: number | null
  scanners: Scanners; coverage: Record<string, StrategyBoardCoverage>; context: Record<string, StrategyBoardContext>
  sessions: string[]; outcomes: Record<string, Record<string, StockResearchStats>>
  facts: StockResearchBoard['facts'] | null; live: StockResearchBoard['live'] | null
}

export async function getStrategyBoard<Scanners>(strategy: StrategyBoardPage, interval: '1d' | '1h' = '1d'): Promise<StrategyBoard<Scanners>> {
  const response = await api.get('/strategies/board', { params: tickerParams({ strategy, ...(interval === '1h' ? { interval } : {}) }) })
    .catch(error => { throw storedReadError(error) })
  return response.data
}
