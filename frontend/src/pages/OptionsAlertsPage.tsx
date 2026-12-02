import { useDeferredValue, useEffect, useState, type FormEvent, type KeyboardEvent, type ReactNode } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { Link, useSearchParams } from 'react-router-dom'
import { AlertTriangle, ArrowDown, ArrowLeft, ArrowRight, ArrowUp, ArrowUpDown, BarChart3, CheckCircle2, Clock, Eye, History, ListFilter, RefreshCw, RotateCcw, Save, ShieldAlert, Trash2 } from 'lucide-react'
import { usePublishPageContext, type PageContextValue } from '../layout/pageContext'
import { ColumnPicker, useColumnPreferences, type ColumnSpec } from '../layout/PageChrome'
import {
  getOptionCandidate, getOptionCurrentAdvancedQuotes, getOptionDetectorEvaluations, getOptionDetectorAlerts, getOptionDetectorDatasets, getOptionAlertSchedule, previewOptionAlert,
  optionsDataTierLabel,
  type OptionAlertModelExit, type OptionCurrentMark, type OptionAlertPreviewRequest, type OptionCandidateDetailData, type OptionCandidateLeg,
  type OptionCandidateResearchEvidence, type OptionStockBehaviorGateEvidence,
  type OptionDetectorEvaluationReview, type OptionDetectorAlertReview, type OptionDetectorId, type OptionDetectorSort, type OptionDetectorDatasets, type OptionDetectorRunSummary, type OptionLocalSurfaceObservation, type OptionO3CreditObservation,
} from '../services/api'
import { Modal } from './ScreenLibrary'
import { optionContractExpired, optionFlowPath, optionModelExitView, optionSetupFollowView, optionDetectorSort, optionDetectorSortChange, optionPackageStrategyName, detectorAlertColumns, detectorAlertColumnsForView, detectorObservationFieldStates, detectorColumnPresets, detectorViewPreset, readDetectorPresets, writeDetectorPresets, type DetectorViewPreset } from './optionsAlertPresentation'
import { emptyOptionAlertForm, optionAlertTabParams, optionCandidateBoardFacts, optionContractSummary, optionCurrentPackagePrice, optionLegMarketValues, optionMarketColumns, optionMarkAge, optionPackagePremium, optionPackagePrice, optionPlanTerms, optionAlertCategoryName, optionAlertTriggerBasis, optionAlertLabel as label, optionAlertMoney as money, optionAlertPercent, optionAlertPreviewRequest, optionAlertTime as time, optionEntryWindow, optionGateTimeframe, optionGateValue, type OptionAlertForm, type OptionAlertView } from './optionsAlertPresentation'
import { msUntilWindowRead, OPTIONS_FIRST_CHECK_MS, windowTimeMs } from '../utils/refreshTiming'
import './StockDiscoveryPage.css'
import './StockScreeningPage.css'
import './OptionsAlertsPage.css'

// Nov 30 2026: list and run reads retry twice (2 s, 4 s) so one slow read after a publication or an API restart does
// not show the page as unavailable until the next poll; candidate detail / preview stay single-shot.
const LIST_RETRY = { retry: 2, retryDelay: (attempt: number) => Math.min(2_000 * 2 ** attempt, 10_000) } as const

/** Nov 12 (user, RF1 for Alerts): read when the next Options run lands (its envelope's `as_of` is the run's window
 * time): 50 s after each 5-minute mark, then every 10 s until it does; 30 s when no live run is expected. */
const optionRunRefetch = (current: { state: { data?: { as_of?: string | null } } }) =>
  msUntilWindowRead(Date.now(), windowTimeMs(current.state.data?.as_of), OPTIONS_FIRST_CHECK_MS, 30_000)

const pageSize = 50
const capabilityLabels: Record<string, string> = { OBSERVATION: 'Observation evidence', INDICATIVE: 'Indicative package', QUOTE_PAPER: 'Quote-qualified paper', EXECUTION: 'Execution' }
const markTone = (value: unknown) => { const numeric = Number(value); return !Number.isFinite(numeric) || numeric === 0 ? '' : numeric > 0 ? 'sd-positive' : 'sd-negative' }

function ColumnCells({ columns, values }: { columns: ColumnSpec[]; values: Record<string, ReactNode> }) {
  return <>{columns.map(column => <td key={column.key}>{values[column.key] ?? 'Unavailable'}</td>)}</>
}

function marketCells(legs: Array<Pick<OptionCandidateLeg, 'leg_index' | 'contract_ticker' | 'side' | 'ratio'> & Partial<OptionCandidateLeg>>): Record<string, ReactNode> {
  const entries = legs.map(leg => ({ leg, values: optionLegMarketValues(leg) }))
  return Object.fromEntries(optionMarketColumns.map(column => [column.key, entries.length ? entries.map(({ leg, values }) =>
    <div className="oa-market-leg" key={leg.leg_index} title={leg.contract_ticker}><small>{leg.side} {leg.ratio}</small><span>{values[column.key === 'leg_prices' ? 'option_price' : column.key]}</span></div>
  ) : 'Unavailable']))
}

function PackagePrice({ netPremium, legs }: { netPremium: unknown; legs: Parameters<typeof optionPackagePrice>[1] }) {
  const price = optionPackagePrice(netPremium, legs)
  return <span className="oa-package-price" title="Original retained package price at the recorded leg ratios; not a current quote or fill">
    {price.price == null ? 'Unavailable' : optionPackagePremium(price.price)}
    {price.amount != null && <small>{optionPackagePremium(price.amount)} / package</small>}
    {price.reason && <small>{label(price.reason)}</small>}
  </span>
}

function detectorThresholdCells(netPremium: unknown, legs: Parameters<typeof optionPackagePrice>[1], management: Record<string, unknown> | undefined,
  options: Parameters<typeof optionPlanTerms>[3], modelExit?: OptionAlertModelExit | null, underlyer = ''): Record<'technical_stop' | 'technical_target', ReactNode> {
  // R33 (Nov 10): a detector with no management policy (O1) sets no stop or target; that is not a missing value.
  // OA2 (Nov 12): such a row may carry a model exit estimate (expected move to the exit, valued with the alert's IV).
  if (!options?.version) {
    const model = optionModelExitView(modelExit, underlyer)
    if (model?.available) {
      const cell = (side: { price: string; stock: string; note: string }, tone: string) => <span className={tone} title={model.title}>
        {side.price}<small>{side.stock}</small><small>{side.note}</small><small>Model estimate / share / not a fill</small>
      </span>
      return { technical_stop: cell(model.stop, 'sd-negative'), technical_target: cell(model.target, 'sd-positive') }
    }
    const title = model ? `Model exit estimate unavailable: ${model.reason}` : "This detector's alerts carry no stop or target rule"
    const none = <span className="oa-muted" title={title}>Not set<small>{model ? model.reason : 'No stop / target rule'}</small></span>
    return { technical_stop: none, technical_target: none }
  }
  const plan = optionPlanTerms(netPremium, legs, management, options)
  const threshold = (value: number | null, tone: string) => <span className={tone} title={`${label(plan.basis)} / ${label(plan.closeKind)} / Per share / Not a guaranteed fill`}>
    {value == null ? 'Unavailable' : money(value)}<small>Option package / share</small>
  </span>
  return { technical_stop: threshold(plan.stopPrice, 'sd-negative'), technical_target: threshold(plan.targetPrice, 'sd-positive') }
}

function detectorCurrentMarkCells(mark: OptionCurrentMark | null, originalNetPremium: unknown,
  expirationDate?: string | null, asOf?: string | null, legs: readonly { multiplier?: unknown }[] = []): Record<string, ReactNode> {
  const valid = mark && mark.status !== 'UNAVAILABLE'
  const expired = optionContractExpired(expirationDate, asOf)
  const current = valid ? optionCurrentPackagePrice(mark, legs, originalNetPremium) : { amount: null, price: null }
  return {
    current_price: <span className={markTone(valid ? mark.price_return : null)} title="Package price per share from the latest stored quote midpoints, signed like the trigger price; not a quote or fill">
      {current.price == null ? 'Unavailable' : optionPackagePremium(current.price)}{current.amount != null && <small>{optionPackagePremium(current.amount)} / package</small>}<small>{mark?.market_time ? `As of ${time(mark.market_time)} ET` : 'Timestamp unavailable'}</small></span>,
    price_pnl: <span className={markTone(valid ? mark.price_return : null)} title="Gross marked P/L / absolute original net premium; no fills or stop/target exit simulation">
      {optionAlertPercent(valid ? mark.price_return : null)}<small>{valid ? expired ? 'At last retained mark / Gross' : 'From trigger, gross' : label(mark?.reason || 'CURRENT_MARK_UNAVAILABLE')}</small>
    </span>,
    gross_pnl: <span className={markTone(valid ? mark.gross_pnl : null)}>{money(valid ? mark.gross_pnl : null)}</span>,
    net_pnl: <span className={markTone(valid ? mark.net_pnl : null)}>{money(valid ? mark.net_pnl : null)}</span>,
    estimated_cost: money(valid ? mark.estimated_cost : null),
    net_return: <span className={markTone(valid ? mark.net_return : null)}>{optionAlertPercent(valid ? mark.net_return : null)}</span>,
    current_mark_time: <>{time(mark?.market_time)}<small>{optionMarkAge(mark?.age_seconds)}</small></>,
    current_mark_status: <><Status value={expired ? 'EXPIRED' : mark?.status || 'UNAVAILABLE'} />{expired && <small>Expiration date passed / Not settlement value</small>}{expired && mark?.status && <small>Last mark freshness: {label(mark.status)}</small>}{mark?.reason && <small>{label(mark.reason)}</small>}{mark?.after_exit_deadline && <small>After planned exit deadline</small>}</>,
  }
}

function Status({ value }: { value: string }) {
  const good = ['SATISFIED', 'OPEN', 'PASS', 'READY', 'AVAILABLE', 'ELIGIBLE_RESEARCH', 'TIMELY'].includes(value)
  const inactive = ['ELAPSED', 'EXPIRED', 'NOT_APPLICABLE', 'SUPPRESSED'].includes(value)
  const Icon = good ? CheckCircle2 : inactive ? Clock : ShieldAlert
  return <span className={`oa-status ${good ? 'oa-status--good' : inactive ? 'oa-status--muted' : 'oa-status--warn'}`}><Icon size={12} aria-hidden="true" />{label(value)}</span>
}

function ManagementStatus({ value }: { value: OptionDetectorAlertReview['rows'][number]['management_status'] }) {
  if (value === 'TARGET_MET') return <div><span className="oa-status oa-status--good"><CheckCircle2 size={12} aria-hidden="true" />Target MET</span><small>First fresh retained mark crossing / Not a fill</small></div>
  if (value === 'STOP_LOSS_HIT') return <div><span className="oa-status oa-status--warn"><ShieldAlert size={12} aria-hidden="true" />Stop loss Hit</span><small>First fresh retained mark crossing / Not a fill</small></div>
  if (value === 'EXPIRED') return <div><Status value="EXPIRED" /><small>Last retained mark / Not settlement value</small></div>
  if (value === 'NOT_APPLICABLE') return <div><Status value="NOT_APPLICABLE" /><small>Indicative / no management rule</small></div>
  if (value === 'UNAVAILABLE') return <div><Status value="UNAVAILABLE" /><small>Terminal status storage unavailable</small></div>
  return <div><Status value="OPEN" /><small>No terminal crossing recorded</small></div>
}

// G106 SP4a: an OS1 / OS2 alert's follow-up status (what the stock did after the breakout), in the Management column.
function SetupFollowStatus({ follow, triggeredAt }: { follow: DetectorAlertRow['setup_follow']; triggeredAt?: string | null }) {
  const view = optionSetupFollowView(follow, triggeredAt)
  if (!view) return null
  const Icon = view.tone === 'good' ? CheckCircle2 : ShieldAlert
  return <div><span className={`oa-status oa-status--${view.tone}`}><Icon size={12} aria-hidden="true" />{view.label}</span>
    <small>{view.detail}{view.at ? ` at ${time(view.at)} ET` : ''}</small>
    {view.first && <small>First: {view.first.label} at {time(view.first.at)} ET</small>}
    {view.beforeAlert && <small>Changed before the alert was published</small>}
    <small>Stock setup status / Not an option exit</small></div>
}

function Notice({ children, retry }: { children: ReactNode; retry?: () => void }) {
  return <div className="sd-notice" role="alert"><AlertTriangle size={16} aria-hidden="true" /><span>{children}</span>{retry && <button type="button" onClick={retry}>Retry</button>}</div>
}

function optionAlertsUnavailableReason(reason: string | null | undefined) {
  if (reason === 'EQUITY_ONLY_COHORT') return 'The selected realtime cohort contains no option underlyings or detector datasets.'
  if (reason === 'ACTIVE_COHORT_UNAVAILABLE') return 'The selected realtime cohort is unavailable.'
  return label(reason || 'OPTIONS_ALERTS_UNAVAILABLE')
}

function Rules({ values }: { values: Record<string, unknown> | null | undefined }) {
  if (!values || !Object.keys(values).length) return <p className="oa-muted">No retained management rules</p>
  return <dl className="oa-facts">{Object.entries(values).map(([key, value]) => <div key={key}><dt>{label(key)}</dt><dd>{value == null ? 'Unavailable' : typeof value === 'object' ? JSON.stringify(value) : String(value)}</dd></div>)}</dl>
}

function Economics({ values }: { values: Record<string, unknown> }) {
  return <dl className="oa-facts oa-economics">{[
    ['net_premium', 'Net premium / package'], ['capital_at_risk', 'Model capital at risk'],
    ['maximum_loss', 'Model maximum loss'], ['maximum_profit', 'Model maximum profit'],
    ['collateral_required', 'Collateral required'],
  ].map(([key, title]) => <div key={key}><dt>{title}</dt><dd>{money(values[key])}</dd></div>)}
    <div><dt>Model breakevens</dt><dd>{Array.isArray(values.breakevens) && values.breakevens.length ? values.breakevens.map(value => money(value)).join(', ') : 'Unavailable'}</dd></div>
    <div><dt>Model return on risk</dt><dd>{optionAlertPercent(values.return_on_risk)}</dd></div>
  </dl>
}

function Legs({ rows }: { rows: Pick<OptionCandidateLeg, 'leg_index' | 'contract_ticker' | 'side' | 'ratio' | 'multiplier' | 'expiration_date' | 'strike' | 'contract_type' | 'model_mark' | 'source_market_time'>[] }) {
  if (!rows.length) return <p className="oa-muted">No package legs</p>
  return <div className="oa-leg-scroll" tabIndex={0} role="region" aria-label="Exact option package legs"><table className="oa-legs"><thead><tr><th>Contract</th><th>Side / ratio</th><th>Expiry</th><th>Strike</th><th>Multiplier</th><th>Model mark / share</th><th>Source (ET)</th></tr></thead><tbody>{rows.map(leg => <tr key={leg.leg_index}>
    <td><strong>{leg.contract_type}</strong><small>{leg.contract_ticker}</small></td><td>{leg.side} / {leg.ratio}</td><td>{leg.expiration_date}</td><td>{money(leg.strike)}</td><td>{leg.multiplier}</td><td>{money(leg.model_mark)}</td><td>{time(leg.source_market_time)}</td>
  </tr>)}</tbody></table></div>
}

function GateEvidence({ gate }: { gate: OptionStockBehaviorGateEvidence }) {
  return <tr><td><strong>{optionGateTimeframe(gate.component_key)}</strong><small>{gate.component_key || 'Assessment scope'}</small></td><td>{label(gate.factor || gate.gate_id)}<small>{label(gate.metric_id || gate.gate_id)}</small></td><td><Status value={gate.verdict} /><small>{label(gate.requirement)}</small></td><td>{optionGateValue(gate)}<small>{gate.threshold_float == null ? label(gate.comparator) : `${label(gate.comparator)} ${gate.threshold_float}`}</small></td><td>{gate.source_market_times.length ? gate.source_market_times.map(value => time(value)).join(', ') : 'Unavailable'}<small>{gate.reason_codes.length ? gate.reason_codes.map(label).join(' / ') : 'No gate reason codes'}</small></td></tr>
}

function StockBehaviorEvidence({ evidence }: { evidence: OptionCandidateResearchEvidence | undefined }) {
  const source = evidence?.stock_behavior
  const assessment = source?.assessment
  return <section aria-label="Persisted stock behavior evidence"><div className="oa-section-heading"><h3>Stock behavior evidence</h3><Status value={assessment?.disposition || source?.availability || 'UNAVAILABLE'} /></div>
    {!source || source.availability === 'UNAVAILABLE' || !assessment ? <Notice>{label(source?.reason || 'RESEARCH_EVIDENCE_VERSION_UNAVAILABLE')}</Notice> : <>
      <dl className="oa-facts"><div><dt>Target horizon</dt><dd>{label(assessment.target_horizon)}</dd></div><div><dt>Stock source cutoff (ET)</dt><dd>{time(assessment.stock_market_cutoff)}</dd></div><div><dt>Assessment decision (ET)</dt><dd>{time(assessment.decision_at)}</dd></div><div><dt>Alignment</dt><dd>{label(assessment.behavior_alignment_state || 'UNAVAILABLE')}</dd></div></dl>
      <div className="oa-leg-scroll" tabIndex={0} role="region" aria-label="Daily hourly and 30 minute stock behavior gates"><table className="oa-legs oa-gates"><thead><tr><th>Timeframe</th><th>Factor / metric</th><th>Gate</th><th>Observed value</th><th>Source / reasons</th></tr></thead><tbody>{assessment.gates.map(gate => <GateEvidence key={gate.gate_id} gate={gate} />)}</tbody></table></div>
      <details className="oa-provenance"><summary>Stock evidence provenance</summary><dl className="oa-facts"><div><dt>Detector policy</dt><dd>{assessment.detector_policy_version || 'Unavailable'}<code>{assessment.detector_policy_sha256}</code></dd></div><div><dt>Stock profile</dt><dd>{assessment.stock_profile || 'Unavailable'}</dd></div><div><dt>Collection launch</dt><dd>{assessment.launch_id || 'Unavailable'}<code>{assessment.launch_manifest_sha256}</code></dd></div><div><dt>Payload SHA256</dt><dd><code>{source.payload_sha256}</code></dd></div><div><dt>Recorded (ET)</dt><dd>{time(source.recorded_at)}</dd></div><div><dt>Assessment only</dt><dd>{assessment.assessment_only ? 'Yes' : 'No'}</dd></div><div><dt>Execution permission</dt><dd>{assessment.execution_permission ? 'Yes' : 'No'}</dd></div></dl></details>
    </>}
  </section>
}

function PackageEvidence({ evidence }: { evidence: OptionCandidateResearchEvidence | undefined }) {
  const source = evidence?.package_assessment
  const assessment = source?.assessment
  const pack = assessment?.package
  return <section aria-label="Persisted package reward and risk evidence"><div className="oa-section-heading"><h3>Persisted package reward / risk</h3><Status value={assessment?.status || source?.availability || 'UNAVAILABLE'} /></div>
    {!source || source.availability === 'UNAVAILABLE' || !assessment ? <Notice>{label(source?.reason || 'RESEARCH_EVIDENCE_VERSION_UNAVAILABLE')}</Notice> : assessment.status !== 'READY' || !pack ? <Notice>{assessment.reason_codes.map(label).join(' / ') || 'Package assessment unavailable'}</Notice> : <>
      <dl className="oa-facts oa-economics"><div><dt>Net premium / package</dt><dd>{money(pack.net_premium)}</dd></div><div><dt>Capital at risk / package</dt><dd>{money(pack.capital_at_risk)}</dd></div><div><dt>Maximum loss / package</dt><dd>{pack.maximum_loss_status === 'BOUNDED' ? money(pack.maximum_loss) : label(pack.maximum_loss_status)}</dd></div><div><dt>Maximum profit / package</dt><dd>{pack.maximum_profit_status === 'BOUNDED' ? money(pack.maximum_profit) : label(pack.maximum_profit_status)}</dd></div></dl>
      <dl className="oa-facts"><div><dt>Entry basis</dt><dd>{label(pack.entry_basis)}</dd></div><div><dt>Valuation time (ET)</dt><dd>{time(pack.market_time)}</dd></div><div><dt>Assessment time (ET)</dt><dd>{time(assessment.assessed_at)}</dd></div><div><dt>Breakevens</dt><dd>{pack.breakevens.length ? pack.breakevens.map(money).join(', ') : 'Unavailable'}</dd></div></dl>
      <details className="oa-provenance"><summary>Package evidence provenance</summary><dl className="oa-facts"><div><dt>Package terms SHA256</dt><dd><code>{assessment.package_terms_sha256}</code></dd></div><div><dt>Payload SHA256</dt><dd><code>{source.payload_sha256}</code></dd></div><div><dt>Assessment policy</dt><dd>{assessment.assessment_policy_version}</dd></div><div><dt>Valuation policy SHA256</dt><dd><code>{assessment.valuation_policy_sha256}</code></dd></div></dl></details>
    </>}
  </section>
}

function ScenarioEvidence({ rows }: { rows: OptionCandidateDetailData['scenarios'] }) {
  const percent = (value: number, digits = 1) => Number(value).toLocaleString('en-US', { style: 'percent', maximumFractionDigits: digits })
  return <section aria-label="Retained option package scenarios"><h3>Package scenarios and assumptions</h3>{rows.length ? <details className="oa-scenario-set"><summary>Inspect {rows.length} retained scenarios</summary><div className="oa-scenarios">{rows.map(row => <details key={row.scenario_result_id}><summary><span>Spot {percent(row.spot_shock_fraction)} / IV {percent(row.iv_shock_fraction)} / time {percent(row.time_fraction_remaining, 0)}</span><strong>{row.profit_loss == null ? 'P/L unavailable' : `${money(row.profit_loss)} P/L / package`}</strong></summary><dl className="oa-facts"><div><dt>Scenario key</dt><dd><code>{row.scenario_key}</code></dd></div><div><dt>Repriced value / package</dt><dd>{money(row.repriced_value)}</dd></div><div><dt>Terminal valuation</dt><dd>{row.terminal ? 'Yes' : 'No'}</dd></div><div><dt>Quality flags</dt><dd>{row.quality_flags.length ? row.quality_flags.map(label).join(' / ') : 'None'}</dd></div></dl><Rules values={row.assumptions} /></details>)}</div></details> : <p className="oa-muted">No retained scenario evidence</p>}</section>
}

function RecordedDecisionEvidence({ data }: { data: OptionCandidateDetailData }) {
  const facts = optionCandidateBoardFacts(data)
  const gates = data.execution_gates || []
  const events = data.market_event_evidence || []
  const coverage = data.event_coverage_evidence || []
  return <>
    <section aria-label="Original selection evidence"><h3>Original selection evidence</h3><Rules values={facts.selection} /></section>
    <section aria-label="Original trend and context"><h3>Trend and context</h3><Rules values={facts.context} /></section>
    <section aria-label="Recorded event calendar evidence"><h3>Event calendar evidence</h3>
      {events.length ? <div className="oa-leg-scroll" tabIndex={0} role="region" aria-label="Retained calendar events"><table className="oa-legs"><thead><tr>
        <th>Event / underlying</th><th>Status / confidence</th><th>Scheduled (ET)</th><th>Source / source observed (ET)</th><th>Received (ET)</th>
      </tr></thead><tbody>{events.map(event => <tr key={event.market_event_id}>
        <td>{label(event.event_type)}<small>{event.affected_underlying || 'Market-wide'}</small></td>
        <td>{label(event.status)}<small>{label(event.confidence)}</small></td><td>{time(event.scheduled_time)}</td>
        <td>{event.source}<small>{event.source_key}</small><small>{time(event.source_observed_at)}</small></td><td>{time(event.first_observed_at)}</td>
      </tr>)}</tbody></table></div> : <p className="oa-muted">No retained event rows.</p>}
      {coverage.length ? <div className="oa-leg-scroll" tabIndex={0} role="region" aria-label="Retained event coverage windows"><table className="oa-legs"><thead><tr>
        <th>Coverage / underlying</th><th>Window start (ET)</th><th>Window end (ET)</th><th>Source / source observed (ET)</th><th>Received (ET)</th>
      </tr></thead><tbody>{coverage.map(item => <tr key={item.coverage_id}>
        <td>{label(item.event_type)}<small>{item.affected_underlying || 'Market-wide'}</small></td>
        <td>{time(item.window_start)}</td><td>{time(item.window_end)}</td><td>{item.source}<small>{item.source_key}</small><small>{time(item.source_observed_at)}</small></td><td>{time(item.first_observed_at)}</td>
      </tr>)}</tbody></table></div> : <p className="oa-muted">Calendar coverage unavailable. No event rows does not establish a clear calendar.</p>}
    </section>
    <section aria-label="Original execution gate evidence"><h3>Original execution gates</h3>
      {gates.length ? <div className="oa-leg-scroll" tabIndex={0} role="region" aria-label="Retained execution gate verdicts"><table className="oa-legs"><thead><tr>
        <th>Gate</th><th>Verdict</th><th>Reasons</th><th>Ledger version</th><th>Evaluated (ET)</th>
      </tr></thead><tbody>{gates.map(gate => <tr key={`${gate.ledger_version}:${gate.gate_name}`}>
        <td>{label(gate.gate_name)}</td><td><Status value={gate.verdict} /></td><td>{gate.reason_codes.length ? gate.reason_codes.map(label).join(' / ') : 'None recorded'}</td>
        <td>{gate.ledger_version}</td><td>{time(gate.evaluated_at)}</td>
      </tr>)}</tbody></table></div> : <p className="oa-muted">Original gate verdicts were not recorded for this candidate.</p>}
      <Rules values={facts.execution} />
      <p className="oa-permission"><ShieldAlert size={14} />Original recorded decision / Not current qualification / No execution permission</p>
    </section>
  </>
}

function RetainedAdvisoryContext({ data }: { data: OptionCandidateDetailData }) {
  const context = data.advisory_context
  if (!context) return null
  const trades = context.trades
  return <section aria-label="Retained advisory context">
    <div className="oa-section-heading"><h3>Retained context</h3><Status value="ADVISORY" /></div>
    <dl className="oa-facts">
      <div><dt>Pricing assumption</dt><dd>{data.valuation_assumption === 'EXPLICIT_ZERO_YIELD_RESEARCH' ? 'Zero-yield research' : label(data.valuation_assumption || 'UNAVAILABLE')}</dd></div>
      <div><dt>Trade coverage</dt><dd><Status value={trades.status} /><small>{label(trades.reason || trades.scope || 'TARGET_LOCAL_TRADE_WINDOW_NOT_RETAINED')}</small></dd></div>
      <div><dt>Eligible retained volume</dt><dd>{trades.volume == null ? 'Unavailable' : trades.volume.toLocaleString()}</dd></div>
      <div><dt>Eligible retained premium</dt><dd>{money(trades.transacted_premium)}</dd></div>
      <div><dt>Trade window (ET)</dt><dd>{time(trades.window_start)} / {time(trades.window_end)}</dd></div>
      <div><dt>Aggressor side</dt><dd>Unavailable</dd></div>
    </dl>
    {trades.classification_counts && <Rules values={trades.classification_counts} />}
    {context.gamma.profiles.length ? <div className="oa-leg-scroll" tabIndex={0} role="region" aria-label="Retained gamma context"><table className="oa-legs"><thead><tr>
      <th>Scope</th><th>Signed GEX / 1%</th><th>Unsigned GEX / 1%</th><th>Gamma flip</th><th>Coverage / quality</th><th>Dealer assumption</th>
    </tr></thead><tbody>{context.gamma.profiles.map(({ scope, profile }) => <tr key={scope}>
      <td>{label(scope)}<small>{label(profile.flip.regime_at_spot)}</small></td>
      <td>{money(profile.net_gamma_notional_per_percent)}</td><td>{money(profile.absolute_gamma_notional_per_percent)}</td>
      <td>{money(profile.flip.flip_spot)}<small>{profile.flip.reasons.map(label).join(' / ')}</small></td>
      <td>{optionAlertPercent(profile.coverage_fraction)} / {profile.contributing_contract_count}<small>{profile.quality_reasons.map(label).join(' / ')}</small></td>
      <td>{label(profile.convention)}</td>
    </tr>)}</tbody></table></div> : <Notice>Gamma profiles unavailable</Notice>}
    <p className="oa-muted">Retained chain scope / Dealer hypothesis / No directional trade-flow claim</p>
  </section>
}

function CandidateDetail({ candidateId, close }: { candidateId: string; close: () => void }) {
  const detail = useQuery({ queryKey: ['option-alert-candidate', candidateId], queryFn: () => getOptionCandidate(candidateId), staleTime: 0, refetchOnMount: 'always', retry: false, refetchOnWindowFocus: false })
  const [form, setForm] = useState<OptionAlertForm>({ ...emptyOptionAlertForm })
  const [formError, setFormError] = useState('')
  const [submission, setSubmission] = useState<{ request: OptionAlertPreviewRequest; form: string; revision: number }>({ request: {}, form: JSON.stringify(emptyOptionAlertForm), revision: 0 })
  const preview = useQuery({ queryKey: ['option-alert-preview', candidateId, submission.request, submission.revision], queryFn: () => previewOptionAlert(candidateId, submission.request), staleTime: 0, refetchOnMount: 'always', retry: false, refetchOnWindowFocus: false })
  const data = detail.data?.available ? detail.data.data : undefined
  const candidate = data?.candidate
  const contractIds = data?.legs.map(leg => leg.contract_id) || []
  const currentQuotes = useQuery({ queryKey: ['option-current-advanced-quotes', contractIds], queryFn: () => getOptionCurrentAdvancedQuotes(contractIds), enabled: contractIds.length > 0, staleTime: 0, retry: false, refetchOnWindowFocus: false })
  const assessment = preview.data?.available ? preview.data.data : undefined
  const dirty = JSON.stringify(form) !== submission.form
  const edit = (field: keyof OptionAlertForm, value: string) => { setForm(previous => ({ ...previous, [field]: value })); setFormError('') }
  const submit = (event: FormEvent) => {
    event.preventDefault()
    if (!candidate || preview.isFetching) return
    try {
      const request = optionAlertPreviewRequest(form, candidate.strategy_name)
      setSubmission(previous => ({ request, form: JSON.stringify(form), revision: previous.revision + 1 }))
      setFormError('')
    } catch (error) { setFormError(error instanceof Error ? error.message : 'Invalid preview terms') }
  }
  const canManage = candidate?.strategy_name === 'DIRECTIONAL_LONG_PREMIUM' || candidate?.strategy_name === 'DIRECTIONAL_DEBIT_SPREAD'
  return <Modal title="Option candidate details" close={close} wide><div className="oa-detail">
    {detail.isPending && <div className="oa-loading" role="status">Loading candidate...</div>}
    {detail.isError && <Notice retry={() => { void detail.refetch() }}>Candidate request failed.</Notice>}
    {detail.data && !detail.data.available && <Notice>{optionAlertsUnavailableReason(detail.data.reason)}</Notice>}
    {candidate && <>
      <div className="oa-detail-heading"><div><h3>{candidate.underlying} <span>{label(candidate.structure_type)}</span></h3><p>{candidate.display_name || label(candidate.strategy_name)} <span className="oa-muted">/ {candidate.strategy_version}</span></p></div><Status value={candidate.status} /></div>
      <dl className="oa-facts"><div><dt>Source market time (ET)</dt><dd>{time(candidate.market_data_time)}</dd></div><div><dt>Originally observed (ET)</dt><dd>{time(candidate.observed_time)}</dd></div><div><dt>Original entry deadline (ET)</dt><dd>{time(candidate.valid_until)}</dd></div><div><dt>Entry window</dt><dd><Status value={optionEntryWindow(candidate.valid_until)} /></dd></div></dl>
      <section aria-label="Detector category and structure"><h3>Discovery identity</h3><dl className="oa-facts"><div><dt>Detector</dt><dd>{data?.research_evidence?.detector.display_name || candidate.display_name}<small>{data?.research_evidence?.detector.id || candidate.strategy_name}</small></dd></div><div><dt>Category</dt><dd>{(data?.research_evidence?.category_ids || candidate.persona_tags).map(label).join(', ') || 'Unavailable'}</dd></div><div><dt>Structure</dt><dd>{label(data?.research_evidence?.structure || candidate.structure_type)}</dd></div><div><dt>Output</dt><dd>{label(data?.research_evidence?.detector.output_kind || (candidate.candidate_kind === 'RESEARCH_ONLY' ? 'OBSERVATION' : 'STRUCTURED_PACKAGE'))}</dd></div></dl></section>
      {candidate.candidate_kind !== 'RESEARCH_ONLY' && <section aria-label="Current Advanced quotes"><div className="oa-section-heading"><h3>Current Advanced quotes</h3><button type="button" className="oa-icon" title="Refresh stored Advanced quotes" aria-label="Refresh stored Advanced quotes" disabled={currentQuotes.isFetching} onClick={() => { void currentQuotes.refetch() }}><RefreshCw size={15} /></button></div>{currentQuotes.isFetching && <p className="oa-muted" role="status">Reading stored quotes...</p>}{currentQuotes.data?.available ? <dl className="oa-facts">{currentQuotes.data.data.quotes.map(quote => <div key={quote.contract_id}><dt>{quote.contract_ticker}</dt><dd>{money(quote.bid)} / {money(quote.ask)}<small>{time(quote.quote_time)} ET</small></dd></div>)}</dl> : <Notice>{label(currentQuotes.data?.reason || 'ADVANCED_QUOTES_UNAVAILABLE')}</Notice>}<p className="oa-permission"><ShieldAlert size={14} aria-hidden="true" />Stored stream state only / No provider fetch / No execution permission</p></section>}
      {candidate.candidate_kind === 'RESEARCH_ONLY' ? <section aria-label="Observation evidence"><h3>Observation output</h3><p className="oa-muted">{candidate.source_contract_ticker || 'Source contract unavailable'} / No structured package</p><Rules values={candidate.primary_evidence} /></section> : <section aria-label="Package economics"><h3>Indicative structured package</h3><dl className="oa-facts"><div><dt>Original package price / share</dt><dd><PackagePrice netPremium={candidate.net_premium} legs={data?.legs || []} /></dd></div></dl><Legs rows={data?.legs || []} /><Economics values={candidate as unknown as Record<string, unknown>} /></section>}
      <StockBehaviorEvidence evidence={data?.research_evidence} />
      {data && <RetainedAdvisoryContext data={data} />}
      {candidate.candidate_kind !== 'RESEARCH_ONLY' && <><PackageEvidence evidence={data?.research_evidence} /><ScenarioEvidence rows={data?.scenarios || []} /></>}
      {data && <RecordedDecisionEvidence data={data} />}
      <section aria-label="Calibrated probability"><div className="oa-section-heading"><h3>Probability</h3><Status value={data?.research_evidence?.probability.status || 'UNAVAILABLE'} /></div><Notice>{label(data?.research_evidence?.probability.reason || 'NO_QUALIFIED_CALIBRATION_REPORT')}</Notice><p className="oa-permission"><ShieldAlert size={14} aria-hidden="true" />Probability unavailable / No calibration claim / No execution permission</p></section>
      <section aria-label="Candidate qualification"><div className="oa-section-heading"><h3>Qualification</h3><span className="oa-muted">{assessment ? `${time(assessment.assessed_at)} ET` : ''}</span></div>
        {preview.isFetching && <p className="oa-muted" role="status">Assessing retained evidence...</p>}
        {preview.isError && <Notice retry={() => { void preview.refetch() }}>Qualification request failed. No preview result is available.</Notice>}
        {preview.data && !preview.data.available && <Notice>{optionAlertsUnavailableReason(preview.data.reason)}</Notice>}
        {assessment && <><div className="oa-assessments">{assessment.qualification.assessments.map(item => <div key={item.capability}><strong>{capabilityLabels[item.capability]}</strong><Status value={item.status} /><p>{item.blocking_inputs.length ? item.blocking_inputs.map(label).join(' / ') : 'No blocking inputs for this capability'}</p></div>)}</div>
          <div className="oa-section-heading"><h3>Plan blockers</h3><Status value={preview.isFetching ? 'ASSESSING' : dirty ? 'UNASSESSED_CHANGES' : assessment.status} /></div>
          {assessment.blockers.length ? <ul className="oa-blockers">{assessment.blockers.map((item, index) => <li key={`${item.code}-${index}`}><AlertTriangle size={13} aria-hidden="true" /><span>{label(item.code)}{item.field ? `: ${label(item.field)}` : ''}{item.inputs?.length ? `: ${item.inputs.map(label).join(', ')}` : ''}{item.message ? `: ${item.message}` : ''}</span></li>)}</ul> : <p className="oa-muted">No planning blockers at assessment time</p>}
          <p className="oa-permission"><ShieldAlert size={14} aria-hidden="true" />Not published / No paper position / No execution permission</p>
        </>}
      </section>
      <section><h3>Original management</h3><span className="oa-muted">{candidate.management_policy_version || 'No policy version'}</span><Rules values={candidate.management_policy} /></section>
      {candidate.candidate_kind !== 'RESEARCH_ONLY' && <section><h3>Proposed plan terms</h3><form onSubmit={submit}>
        <div className="oa-form-grid">
          <label>Entry deadline (UTC)<input type="datetime-local" value={form.entryDeadline} onChange={event => edit('entryDeadline', event.target.value)} /></label>
          <label>Exit deadline (UTC)<input type="datetime-local" value={form.exitDeadline} onChange={event => edit('exitDeadline', event.target.value)} /></label>
          <label>Entry limit (USD / package)<input type="number" min="0.01" step="0.01" value={form.entryLimit} onChange={event => edit('entryLimit', event.target.value)} /></label>
          <label>Management source<select aria-label="Management source" value={form.management} onChange={event => edit('management', event.target.value)}><option value="ORIGINAL">Original candidate rules</option>{canManage && <option value="EXPLICIT">Explicit development policy</option>}</select></label>
        </div>
        {form.management === 'EXPLICIT' && <fieldset className="oa-management"><legend>Development policy / Not calibrated</legend><div className="oa-form-grid">
          <label>Policy version<input value={form.policyVersion} maxLength={80} required onChange={event => edit('policyVersion', event.target.value)} /></label>
          <label>Stop loss (% of debit)<input type="number" min="0.01" max="99.99" step="0.01" required value={form.stopPercent} onChange={event => edit('stopPercent', event.target.value)} /></label>
          <label>Take profit (% of debit)<input type="number" min="0.01" step="0.01" required value={form.targetPercent} onChange={event => edit('targetPercent', event.target.value)} /></label>
          <label>Maximum hold (elapsed hours)<input type="number" min="0.01" max="8784" step="0.01" required value={form.holdHours} onChange={event => edit('holdHours', event.target.value)} /></label>
          <label>Minimum exit DTE<input type="number" min="1" step="1" required value={form.exitDte} onChange={event => edit('exitDte', event.target.value)} /></label>
        </div></fieldset>}
        {formError && <Notice>{formError}</Notice>}
        <div className="oa-form-actions"><button type="submit" className="oa-command" aria-disabled={preview.isFetching}><Eye size={15} aria-hidden="true" />Preview plan</button><button type="button" className="oa-icon" title="Clear proposed terms" aria-label="Clear proposed terms" onClick={() => { setForm({ ...emptyOptionAlertForm }); setFormError('') }}><RotateCcw size={15} /></button>{dirty && <span className="oa-muted">Unassessed changes</span>}</div>
      </form></section>}
      {assessment?.plan_preview && !dirty && !preview.isFetching && <section><h3>Indicative plan preview / Unpublished</h3><dl className="oa-facts"><div><dt>Plan ID</dt><dd><code>{assessment.plan_preview.plan_id}</code></dd></div><div><dt>Plan SHA256</dt><dd><code>{assessment.plan_preview.plan_sha256}</code></dd></div></dl>{assessment.proposed_management_policy && <Rules values={assessment.proposed_management_policy} />}</section>}
      <details className="oa-provenance"><summary>Original evidence and provenance</summary><dl className="oa-facts"><div><dt>Candidate ID</dt><dd><code>{candidateId}</code></dd></div><div><dt>Matrix ID</dt><dd><code>{candidate.matrix_id}</code></dd></div><div><dt>Strategy policy SHA256</dt><dd><code>{candidate.policy_sha256}</code></dd></div><div><dt>Model</dt><dd>{candidate.model_version}</dd></div></dl><Rules values={candidate.primary_evidence} />{candidate.reason_codes.length > 0 && <ul>{candidate.reason_codes.map(reason => <li key={reason}>{label(reason)}</li>)}</ul>}</details>
    </>}
  </div></Modal>
}

const detectorNames = { O1: 'High Volume/OI Participation', O2: 'Local IV Surface Distortion',
  O3: 'Defined-Risk Credit',
  OS1: 'Range Breakout Acceptance',
  OS2: 'Relative Trend Resumption',
  F0DTE: '0DTE Intraday Flow' }
// The models the API's ?detector= filter accepts (the Model selects send it). G106 D5: F0DTE, the 0DTE intraday alerts,
// is accepted from API r138 (its evaluations ride the O1 lane, so the evaluation list offers it beside that lane).
const apiDetectorFilters = ['O1', 'O2', 'O3', 'OS1', 'OS2', 'F0DTE'] as const
type ApiDetectorFilter = typeof apiDetectorFilters[number]
const apiDetectorFilter = (value: string | null): ApiDetectorFilter | undefined =>
  apiDetectorFilters.find(id => id === value)
const selectionNames: Record<string, string> = { SELECTED: 'Selected', NOT_SELECTED: 'Not selected', REPEAT: 'Repeat', OBSERVATION: 'Observation' }

function DetectorSortHeader({ title, field, params, update }: {
  title: string; field: OptionDetectorSort; params: URLSearchParams;
  update: (values: Record<string, string | null>) => void;
}) {
  const sort = optionDetectorSort(params)
  const selected = sort.sort_by === field
  const Icon = !selected ? ArrowUpDown : sort.sort_order === 'asc' ? ArrowUp : ArrowDown
  return <th scope="col" aria-sort={!selected ? 'none' : sort.sort_order === 'asc' ? 'ascending' : 'descending'}>
    <button type="button" className="oa-sort" onClick={() => update(optionDetectorSortChange(params, field))}
      title={`Sort by ${title.toLowerCase()}`} aria-label={`Sort by ${title.toLowerCase()}`}>{title}<Icon size={13} aria-hidden="true" /></button>
  </th>
}

function DetectorRunTable({ runs }: { runs: OptionDetectorRunSummary[] }) {
  if (!runs.length) return null
  return <div className="sd-table-scroll" tabIndex={0} role="region" aria-label="Detector run publication history"><table>
      <thead><tr><th>Scheduled run (ET)</th><th>Published (ET)</th><th>Source watermark (ET)</th><th>Coverage</th><th>New alerts</th><th title="Counts use different units: packages, stock windows or surface points. They are not an additive funnel.">Recorded exclusions</th></tr></thead>
      <tbody>{[...runs].reverse().map(run => <tr key={run.run_id}>
        <td>{time(run.scheduled_cycle)}</td><td>{time(run.published_at)}</td><td>{time(run.market_time)}</td>
        <td>{run.covered_underlyings}/{run.expected_underlyings}</td><td>{run.selection_counts.SELECTED ?? 'Unavailable'}</td>
        <td>{Object.entries(run.rejections).filter(([, count]) => count > 0).map(([reason, count]) => <div key={reason} title={reason}>{label(reason)}: {count}</div>)}</td>
      </tr>)}</tbody>
    </table></div>
}

function DetectorRunDetails({ runs }: { runs: OptionDetectorRunSummary[] }) {
  if (!runs.length) return null
  return <details className="oa-provenance"><summary>Completed runs and exclusions ({runs.length})</summary><DetectorRunTable runs={runs} /></details>
}

function DetectorVersionControl({ data, params, update }: {
  data?: OptionDetectorDatasets; params: URLSearchParams; update: (values: Record<string, string | null>) => void;
}) {
  const explicit = params.get('evaluation_dataset')
  return <><label>Results version<select aria-label="Results version" value={explicit || ''} onChange={event => update({ evaluation_dataset: event.target.value, session_date: null, offset: null })}>
    <option value="">Current detector results</option>
    {data?.datasets.map(value => <option key={value} value={value}>{value === data.current_dataset_id ? `Current: ${value}` : value}</option>)}
  </select></label><code>{explicit || data?.default_dataset_id || 'No configured results version'}</code></>
}

function DetectorResultVersion({ data, params, update }: {
  data?: OptionDetectorDatasets; params: URLSearchParams; update: (values: Record<string, string | null>) => void;
}) {
  const explicit = params.get('evaluation_dataset')
  const current = !explicit || explicit === data?.current_dataset_id
  return <details className="oa-result-version"><summary>{current ? 'Current models' : 'Archived results'} / Results version</summary>
    <DetectorVersionControl data={data} params={params} update={update} />
  </details>
}

function DetectorResultsDisclosure({ datasets, review, params, update }: {
  datasets?: OptionDetectorDatasets; review?: OptionDetectorAlertReview; params: URLSearchParams;
  update: (values: Record<string, string | null>) => void;
}) {
  const explicit = params.get('evaluation_dataset')
  const current = !explicit || explicit === datasets?.current_dataset_id
  return <details className="oa-result-version oa-results-disclosure"><summary>{current ? 'Current models' : 'Archived results'} / Results version / Runs and exclusions ({review?.runs.length || 0})</summary>
    <div className="oa-results-disclosure__content"><DetectorVersionControl data={datasets} params={params} update={update} />
      {review?.run && <dl className="oa-results-facts"><div><dt>Scheduled run (ET)</dt><dd>{time(review.run.scheduled_cycle)}</dd></div><div><dt>Published (ET)</dt><dd>{time(review.run.published_at)}</dd></div><div><dt>Coverage</dt><dd>{review.run.covered_underlyings}/{review.run.expected_underlyings}</dd></div><div><dt>Read as of (ET)</dt><dd>{time(review.as_of)}</dd></div></dl>}
      <DetectorRunTable runs={review?.runs || []} /></div>
  </details>
}

type DetectorAlertRow = OptionDetectorAlertReview['rows'][number]

function AlertSidecarFacts({ title, values }: { title: string; values: Array<[string, ReactNode]> }) {
  return <section aria-label={title}><h3>{title}</h3><dl className="oa-alert-sidecar-facts">{values.map(([name, value]) =>
    <div key={name}><dt>{name}</dt><dd>{value ?? 'Unavailable'}</dd></div>)}</dl></section>
}

function CreditObservationDetails({ observation }: { observation: OptionO3CreditObservation }) {
  return <><AlertSidecarFacts title="Credit economics" values={[
    ['Structure', label(observation.structure_type)], ['Model credit / package', money(observation.net_credit)],
    ['Maximum profit', money(observation.maximum_profit)], ['Maximum loss', money(observation.maximum_loss)],
    ['Breakeven', money(observation.breakeven)], ['Return on risk', `${Number(observation.return_on_risk).toFixed(2)}x`],
    ['Structural invalidation', money(observation.structural_invalidation)], ['Output', 'Selected indicative research alert'],
    ['Pricing basis', label(observation.pricing_basis)],
  ]} /><div className="oa-leg-scroll" tabIndex={0} role="region" aria-label="O3 exact credit legs"><table className="oa-legs">
    <thead><tr><th>Contract</th><th>Side / ratio</th><th>Expiry</th><th>Strike</th><th>Model mark / share</th><th>Bid / ask</th><th>Volume</th><th>OI</th></tr></thead>
    <tbody>{observation.legs.map(leg => <tr key={leg.snapshot_id}><td>{leg.contract_ticker}<small>{label(leg.mark_source)}</small></td><td>{leg.side} / {leg.ratio}</td><td>{leg.expiration_date}</td><td>{money(leg.strike)}</td><td>{money(leg.model_mark)}</td><td>{leg.bid == null || leg.ask == null ? 'Unavailable' : `${money(leg.bid)} / ${money(leg.ask)}`}</td><td>{leg.day_volume ?? 'Unavailable'}</td><td>{leg.open_interest ?? 'Unavailable'}</td></tr>)}</tbody>
  </table></div><p className="oa-permission">Selected indicative research alert / Original retained model marks</p></>
}

function DetectorAlertSidecar({ row, asOf, dataTier, close, openCandidate }: { row: DetectorAlertRow; asOf?: string | null; dataTier?: string; close: () => void; openCandidate: () => void }) {
  const original = row.original_package
  const legs = original.status === 'AVAILABLE' ? original.legs : []
  const credit = detectorCreditObservation(row)
  const surface = detectorSurfaceObservation(row)
  const visibleManagement = Object.fromEntries(Object.entries(row.management_policy || {}).filter(([key]) => key !== 'technical_exit'))
  const expired = optionContractExpired(original.expiration_date, asOf)
  const marks = detectorCurrentMarkCells(row.current_mark, original.net_premium, original.expiration_date, asOf, legs)
  const thresholds = detectorThresholdCells(original.net_premium, legs, row.management_policy, {
    version: String(row.management_policy?.policy_version || ''), source: credit ? 'O3_MODEL_MARK_CREDIT' : 'EXPLICIT_ALERT_POLICY',
    entryLimit: row.entry_limit, entryKind: credit ? 'MINIMUM_CREDIT' : 'MAXIMUM_DEBIT', exitDeadline: row.exit_deadline,
  }, row.model_exit, row.underlyer)
  const legValues = (fields: Array<[string, (leg: OptionCandidateLeg) => ReactNode]>) => legs.flatMap(leg => fields.map(([name, value]) =>
    [`Leg ${leg.leg_index + 1} ${name}`, value(leg)] as [string, ReactNode]))
  const ratio = (leg: OptionCandidateLeg) => Number(leg.open_interest) > 0 && Number.isFinite(Number(leg.day_volume))
    ? `${(Number(leg.day_volume) / Number(leg.open_interest)).toFixed(2)}x` : 'Unavailable'
  const otm = (leg: OptionCandidateLeg) => {
    const spot = Number(leg.spot), strike = Number(leg.strike)
    return spot > 0 && Number.isFinite(strike) ? optionAlertPercent(leg.contract_type === 'CALL' ? (strike - spot) / spot : (spot - strike) / spot) : 'Unavailable'
  }
  return <Modal title={`${row.underlyer} ${row.detector_id} ${credit ? 'credit result' : surface ? 'IV observation' : 'alert details'}`} close={close}>
    <div className="oa-detail oa-alert-sidecar">
      <div className="oa-detail-heading"><div><h3>{row.underlyer} <span>{credit ? label(credit.structure_type) : surface ? 'IV observation' : label(original.structure_type || row.strategy_name || 'alert')}</span></h3>
        <p>{detectorNames[row.detector_id]} / {label(row.origin)}</p></div><Status value={surface ? 'OBSERVATION' : 'SELECTED'} /></div>
      <p className="oa-alert-sidecar-notice">{credit ? 'Selected indicative credit / Model marks' : `Retained alert evidence / ${optionsDataTierLabel(dataTier)} marks`} / Not a fill or execution permission</p>
      <AlertSidecarFacts title="Alert selection" values={[
        ['Triggered (ET)', time(row.triggered_at)], ['First selected (ET)', time(row.first_selected_at)],
        ['Run (ET)', time(row.scheduled_cycle)], ['Direction', row.direction === 1 ? <span className="sd-positive">Bullish</span> : <span className="sd-negative">Bearish</span>],
        ['Category', optionAlertCategoryName(row.category)], ['Package strategy', optionPackageStrategyName(row.strategy_name)],
        ['Occurrences', `${row.hit_count} (${row.repeat_count} repeats)`], ['Last observed (ET)', time(row.last_seen_at)],
      ]} />
      {credit ? <CreditObservationDetails observation={credit} /> : surface ? <>
        <AlertSidecarFacts title="Observation evidence" values={[
          ['Source cutoff (ET)', time(surface.market_cutoff)], ['Analyzed (ET)', time(surface.decision_at)],
          ['Valid until (ET)', time(surface.valid_until)], ['Stock context', label(surface.stock_context_status)],
          ['Event context', label(row.event_horizon_status || 'UNAVAILABLE')], ['Disposition', label(surface.finding_disposition)],
        ]} />
        {surface.findings.map(finding => <AlertSidecarFacts key={finding.snapshot_id} title={`${money(finding.strike)} ${surface.contract_type} finding`} values={[
          ['Local IV', optionAlertPercent(finding.local_iv)], ['Fitted IV', optionAlertPercent(finding.fitted_iv)],
          ['IV gap (points)', (finding.residual * 100).toFixed(3)], ['Robust z-score', finding.robust_z.toFixed(3)],
          ['Contract ID', finding.contract_id], ['Snapshot ID', <code>{finding.snapshot_id}</code>],
        ]} />)}
      </> : <>
        <AlertSidecarFacts title="Package prices and performance" values={[
          ['Trigger price / share', <span className="oa-trigger-price"><PackagePrice netPremium={original.net_premium} legs={legs} /></span>],
          [expired ? 'Last retained mark' : 'Current price', marks.current_price], ['Price P/L', marks.price_pnl], [expired ? 'Contract / mark status' : 'Current mark status', marks.current_mark_status],
          ['Option stop / share', thresholds.technical_stop], ['Option target / share', thresholds.technical_target],
          ['Capital at risk', money(original.capital_at_risk)], ['Maximum expiration loss', money(original.maximum_loss)],
          ['Maximum expiration profit', money(original.maximum_profit)], ['Breakevens', original.breakevens?.length ? original.breakevens.map(money).join(', ') : 'Unavailable'],
        ]} />
        <AlertSidecarFacts title="Contract terms" values={legValues([
          ['Contract', leg => <><strong className={leg.contract_type === 'CALL' ? 'sd-positive' : 'sd-negative'}>{leg.contract_type}</strong><small>{leg.contract_ticker}</small></>],
          ['Side / ratio', leg => `${leg.side} / ${leg.ratio}`], ['Expiration', leg => leg.expiration_date],
          ['DTE at source', () => original.calendar_dte ?? 'Unavailable'], ['Strike / share', leg => money(leg.strike)],
          ['Contract multiplier', leg => leg.multiplier], ['Signed OTM distance', otm],
        ])} />
        <AlertSidecarFacts title="Prices and economics" values={legValues([
          ['Underlying spot', leg => money(leg.spot)], ['Original model mark / share', leg => <span className="oa-trigger-price">{money(leg.model_mark)}</span>],
          ['Retained bid / share', leg => money(leg.quote_bid)], ['Retained ask / share', leg => money(leg.quote_ask)],
          ['Mark basis', leg => label(leg.mark_source)],
        ])} />
        <AlertSidecarFacts title="Greeks and volatility" values={legValues([
          ['Local IV', leg => optionAlertPercent(leg.local_iv)], ['Delta', leg => <span className={markTone(leg.local_delta)}>{leg.local_delta ?? 'Unavailable'}</span>],
          ['Gamma', leg => leg.local_gamma ?? 'Unavailable'], ['Theta / share / day', leg => <span className={markTone(leg.local_theta_per_day)}>{leg.local_theta_per_day ?? 'Unavailable'}</span>],
          ['Vega / share / vol point', leg => leg.local_vega_per_vol_point ?? 'Unavailable'], ['Rho / share / rate point', leg => <span className={markTone(leg.local_rho_per_rate_point)}>{leg.local_rho_per_rate_point ?? 'Unavailable'}</span>],
        ])} />
        <AlertSidecarFacts title="Activity" values={legValues([
          ['Day volume', leg => leg.day_volume?.toLocaleString() ?? 'Unavailable'], ['Open interest', leg => leg.open_interest?.toLocaleString() ?? 'Unavailable'],
          ['Volume / OI ratio', ratio],
        ])} />
        <AlertSidecarFacts title="Model quality and assumptions" values={legValues([
          ['Model version', leg => leg.model_version || 'Unavailable'], ['Quality flags', leg => leg.quality_flags?.length ? leg.quality_flags.map(label).join(' / ') : 'None recorded'],
          ['Time to expiration (years)', leg => leg.time_to_expiration_years ?? 'Unavailable'], ['Risk-free rate', leg => optionAlertPercent(leg.risk_free_rate)],
          ['Dividend yield', leg => optionAlertPercent(leg.dividend_yield)], ['Valuation policy version', leg => leg.valuation_policy_version || 'Unavailable'],
        ])} />
        <AlertSidecarFacts title="Source times" values={legValues([
          ['Snapshot market time (ET)', leg => time(leg.source_market_time)], ['Mark basis', leg => label(leg.mark_source)],
          ['Valuation policy SHA256', leg => leg.valuation_policy_sha256 ? <code>{leg.valuation_policy_sha256}</code> : 'Unavailable'],
        ])} />
        <section aria-label="Original alert management"><h3>Original alert management</h3><Rules values={visibleManagement} /></section>
      </>}
      <details className="oa-provenance"><summary>Alert and snapshot provenance</summary><Rules values={{ candidate_id: row.candidate_id,
        matrix_id: row.matrix_id, evaluation_id: row.evaluation_id, plan_sha256: row.plan_sha256, event_horizon: row.event_horizon_status,
        original_basis: original.basis, original_observed_at: original.observed_time }} /></details>
      {!surface && legs.map(leg => <details className="oa-provenance" key={leg.leg_index}><summary>Leg {leg.leg_index + 1} provenance</summary><Rules values={{
        snapshot_id: leg.snapshot_id, batch_id: leg.batch_id, normalized_payload_sha256: leg.normalized_payload_sha256,
        valuation_policy_version: leg.valuation_policy_version, valuation_policy_sha256: leg.valuation_policy_sha256 }} /></details>)}
      {!surface && <button type="button" className="oa-command" onClick={openCandidate}><Eye size={15} />Original candidate evidence</button>}
    </div>
  </Modal>
}

function DetectorAlertsPanel({ view, params, update, offset, onSessionContext, tabs }: {
  view: 'behavior' | 'day_history'; params: URLSearchParams;
  update: (values: Record<string, string | null>) => void; offset: number;
  onSessionContext: (value: NonNullable<PageContextValue['alertSessions']>) => void;
  tabs: ReactNode;
}) {
  const queryClient = useQueryClient()
  const preferenceColumns = detectorAlertColumnsForView(view)
  const preferenceKey = view === 'behavior' ? 'option-detector-alerts-latest-v1' : 'option-detector-alerts-history-v1'
  const preferences = useColumnPreferences(preferenceKey, preferenceColumns,
    { from: 'option-detector-alerts-v9', forceHidden: ['contracts', ...(view === 'behavior' ? ['current_price', 'price_pnl'] : [])] })
  const hidden = new Set([...preferences.hidden].filter(key => !detectorAlertColumns.some(column => column.key === key && column.locked)))
  const columns = detectorAlertColumns.filter(column => !hidden.has(column.key))
  const [planDetail, setPlanDetail] = useState<OptionDetectorAlertReview['rows'][number] | null>(null)
  const [presets, setPresets] = useState<DetectorViewPreset[]>([])
  const [presetError, setPresetError] = useState('')
  const [presetWritable, setPresetWritable] = useState(false)
  const [savingPreset, setSavingPreset] = useState(false)
  const [presetName, setPresetName] = useState('')
  const [selectedPreset, setSelectedPreset] = useState('')
  useEffect(() => {
    try { setPresets(readDetectorPresets(localStorage)); setPresetWritable(true) }
    catch (error) { setPresetError(error instanceof Error ? error.message : 'Saved presets unavailable') }
  }, [])
  const inventory = useQuery({ queryKey: ['option-detector-datasets'], queryFn: getOptionDetectorDatasets,
    ...LIST_RETRY, refetchInterval: optionRunRefetch })
  const index = inventory.data?.available ? inventory.data.data : undefined
  const requestedSession = params.get('session_date') || ''
  const explicitDataset = params.get('evaluation_dataset') || ''
  const dataset = explicitDataset || (requestedSession ? index?.session_datasets[requestedSession] : undefined) || index?.default_dataset_id || ''
  const rawDetector = params.get('evaluation_detector')
  const detector = apiDetectorFilter(rawDetector)
  const underlyer = useDeferredValue((params.get('underlyer') || '').trim().toUpperCase())
  const requestSession = requestedSession || (view === 'day_history' ? index?.current_session_date : undefined)
  const request = { dataset_id: dataset, scope: view === 'behavior' ? 'LATEST' : 'HISTORY',
    session_date: requestSession || undefined, session_rollup: view === 'day_history' && !explicitDataset,
    detector, underlyer: underlyer || undefined,
    ...optionDetectorSort(params), limit: pageSize, offset } as const
  const review = useQuery({ queryKey: ['option-detector-alerts', request], queryFn: () => getOptionDetectorAlerts(request),
    enabled: Boolean(dataset), ...LIST_RETRY, refetchInterval: optionRunRefetch })
  const data = review.data?.available ? review.data.data : undefined
  const incompleteAttempt = Boolean(data && ['RUNNING', 'FAILED', 'INCOMPLETE', 'UNVERIFIED'].includes(data.status))
  const scheduleQuery = useQuery({ queryKey: ['option-alert-schedule'], queryFn: getOptionAlertSchedule, ...LIST_RETRY, refetchInterval: 30_000 })
  const schedule = scheduleQuery.data?.available ? scheduleQuery.data.data : undefined
  const scheduleSession = schedule ? new Intl.DateTimeFormat('en-CA', { timeZone: 'America/New_York', year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date(schedule.scheduled_cycle)) : ''
  const showNextWindow = Boolean(view === 'behavior' && schedule && scheduleSession !== data?.session_date)
  const failed = inventory.isError || inventory.data && !inventory.data.available || index?.storage_ready === false
    || review.isError || review.data && !review.data.available
  useEffect(() => { setPlanDetail(null) }, [params])
  useEffect(() => {
    onSessionContext({ dates: index?.sessions || data?.sessions || [],
      selected: requestedSession || index?.current_session_date || data?.session_date || '', source: 'OPTIONS_DETECTOR_ALERTS',
      emptyLabel: 'No completed detector runs', resetKeys: ['candidate', 'event'], datasetByDate: index?.session_datasets,
      sessionRollup: true })
  }, [data, index, onSessionContext, requestedSession])
  const refresh = () => {
    void inventory.refetch()
    if (dataset) void review.refetch()
    void queryClient.invalidateQueries({ queryKey: ['option-alert-schedule'] })
  }
  const applyColumns = (keys: string[]) => {
    detectorAlertColumns.filter(column => !column.locked).forEach(column => {
      if (preferences.hidden.has(column.key) === keys.includes(column.key)) preferences.toggle(column.key)
    })
  }
  const columnPreset = Object.entries(detectorColumnPresets).find(([, keys]) => detectorAlertColumns.every(column =>
    Boolean(column.locked) || keys.includes(column.key) === !preferences.hidden.has(column.key)))?.[0] || ''
  const applyPreset = (value: string) => {
    setSelectedPreset(value)
    const preset = presets.find(item => `saved:${item.name}` === value)
    if (!preset) return
    applyColumns(preset.columns)
    update({ underlyer: null, evaluation_detector: null, detector_sort: null, detector_order: null, ...preset.query, offset: null })
  }
  const savePreset = (event: FormEvent) => {
    event.preventDefault()
    try {
      const preset = detectorViewPreset(presetName, params, columns.map(column => column.key))
      const next = [...readDetectorPresets(localStorage).filter(item => item.name !== preset.name), preset]
      writeDetectorPresets(localStorage, next); setPresets(next); setSelectedPreset(`saved:${preset.name}`); setSavingPreset(false); setPresetError('')
    } catch (error) { setPresetError(error instanceof Error ? error.message : 'Preset was not saved') }
  }
  const deletePreset = () => {
    try {
      const next = readDetectorPresets(localStorage).filter(item => `saved:${item.name}` !== selectedPreset)
      writeDetectorPresets(localStorage, next); setPresets(next); setSelectedPreset(''); setPresetError('')
    } catch (error) { setPresetError(error instanceof Error ? error.message : 'Preset was not deleted') }
  }
  const sortable = new Set(['triggered_at', 'underlyer', 'detector', 'category', 'strategy', 'run', 'entry_limit'])
  return <section className="oa-evaluation" aria-label={view === 'behavior' ? 'Latest detector alerts' : 'Detector alert day history'}>
    <div className="sd-toolbar oa-alert-toolbar">{tabs}<div className="sd-tools">
      <label className="oa-toolbar-preset"><span>Column preset</span><select aria-label="Alert column preset" value={columnPreset} onChange={event => { setSelectedPreset(''); const keys = detectorColumnPresets[event.target.value]; if (keys) applyColumns(keys) }}>
        <option value="">Custom columns</option>{Object.keys(detectorColumnPresets).map(name => <option key={name} value={name}>{name}</option>)}</select></label>
      <ColumnPicker columns={preferenceColumns} hidden={hidden}
        onToggle={key => { setSelectedPreset(''); preferences.toggle(key) }} onShowAll={() => { setSelectedPreset(''); preferences.showAll() }} onReset={() => { setSelectedPreset(''); preferences.reset() }} />
      <button type="button" className="oa-icon" title="Save filter and column preset" aria-label="Save alert preset" disabled={!presetWritable}
        onClick={() => { setPresetName(selectedPreset.startsWith('saved:') ? selectedPreset.slice(6) : ''); setSavingPreset(true) }}><Save size={15} /></button>
      <button type="button" className="oa-icon" title="Delete selected preset" aria-label="Delete alert preset"
        disabled={!presetWritable || !selectedPreset.startsWith('saved:')} onClick={deletePreset}><Trash2 size={15} /></button>
      <button type="button" className="oa-icon" title="Refresh alerts and retained current marks" aria-label="Refresh alerts and current marks"
        disabled={inventory.isFetching || review.isFetching} onClick={refresh}><RefreshCw size={15} /></button>
    </div></div>
    <div className="sd-filters oa-filters oa-detector-filters">
      {presets.length > 0 && <label>Saved views<select aria-label="Saved alert view" value={selectedPreset} onChange={event => applyPreset(event.target.value)}>
        <option value="">Select saved view</option>
        {presets.map(preset => <option key={preset.name} value={`saved:${preset.name}`}>{preset.name}</option>)}
      </select></label>}
      <label>Underlying<input aria-label="Detector alert underlying" type="search" placeholder="All underlyings" maxLength={12}
        value={params.get('underlyer') || ''} onChange={event => { setSelectedPreset(''); update({ underlyer: event.target.value.toUpperCase() }) }} /></label>
      <label>Model<select aria-label="Detector alert model" value={detector || ''} onChange={event => { setSelectedPreset(''); update({ evaluation_detector: event.target.value }) }}>
        <option value="">All models</option>{apiDetectorFilters.map(id => <option key={id} value={id}>{detectorNames[id]}</option>)}
      </select></label>
      {data?.latest_attempt && view === 'behavior' ? <div className="oa-filter-status oa-filter-status--warning" role="status"><span>Latest attempted run</span><strong>{time(data.latest_attempt.scheduled_cycle)} ET / {label(data.status)}</strong></div>
        : showNextWindow ? <div className={`oa-filter-status${schedule?.warning ? ' oa-filter-status--warning' : ''}`} role="status"><span>Next alert window</span><strong>{time(schedule?.window_start)}-{time(schedule?.window_end)} ET</strong></div>
        : data?.run && <div className="oa-filter-status" role="status"><strong>Scheduled run {time(data.run.scheduled_cycle)} ET</strong><strong>Published {time(data.run.published_at)} ET</strong></div>}
    </div>
    <DetectorResultsDisclosure datasets={index} review={data} params={params} update={update} />
    {presetError && <Notice>{presetError}</Notice>}
    {failed && <Notice retry={refresh}>{optionAlertsUnavailableReason(inventory.data?.reason || review.data?.reason)}</Notice>}
    {incompleteAttempt && <Notice>{data?.status === 'RUNNING' ? 'Detection is in progress.' : 'Detection did not complete.'}{data?.latest_run && ` Last completed run: ${time(data.latest_run.scheduled_cycle)} ET.`}</Notice>}
    {data?.status === 'PARTIAL' && data.run && <Notice>
      {data.run.covered_underlyings}/{data.run.expected_underlyings} tickers evaluated. Unavailable: {Object.keys(data.run.unavailable_underlyers || {}).join(', ')}.
    </Notice>}
    {inventory.isPending || dataset && review.isPending ? <div className="sd-empty" role="status">Loading detector alerts...</div> : !failed && <>
      <div className="sd-metrics"><span>{data?.session_date || 'No completed detector run'}</span>
        {!incompleteAttempt && <><span><strong>{data?.new_alerts ?? 0}</strong> new alerts</span><span><strong>{data?.repeat_hits ?? 0}</strong> repeat hits</span>
        <span><strong>{data?.detected_observations ?? 0}</strong> IV observation groups</span></>}
        <span>Maximum 20 new alerts / run</span>
        {data?.withheld_run && <span title="Alerts from the latest run are in Latest Run; they move here after the next run">Latest run {time(data.withheld_run.scheduled_cycle)} ET in Latest Run</span>}</div>
      <div className="sd-table-panel"><div className="sd-table-scroll" tabIndex={0} role="region" aria-label="Detector alerts table">
        <table><thead><tr>{columns.map(column => sortable.has(column.key)
          ? <DetectorSortHeader key={column.key} title={column.label} field={column.key as OptionDetectorSort} params={params} update={update} />
          : <th key={column.key} scope="col">{column.label}</th>)}</tr></thead>
          <tbody>{data?.rows.map(row => {
            const surface = detectorSurfaceObservation(row)
            const credit = detectorCreditObservation(row)
            const original = row.original_package
            const legs = original?.status === 'AVAILABLE' ? original.legs : []
            const thresholds = detectorThresholdCells(original?.net_premium, legs, row.management_policy ?? undefined, {
              version: String(row.management_policy?.policy_version || ''), source: credit ? 'O3_MODEL_MARK_CREDIT' : 'EXPLICIT_ALERT_POLICY',
              entryLimit: row.entry_limit, entryKind: credit ? 'MINIMUM_CREDIT' : 'MAXIMUM_DEBIT', exitDeadline: row.exit_deadline ?? undefined,
            }, row.model_exit, row.underlyer)
            return <tr key={row.evaluation_id}><ColumnCells columns={columns} values={{
              triggered_at: <span title={optionAlertTriggerBasis(row.detector_id)}>{time(row.triggered_at)}</span>,
              // Nov 12 (user): the ticker opens its Options Flow; the View column still opens the alert's details.
              underlyer: <><Link className="oa-row-link" to={optionFlowPath(row.underlyer)} title={`Open ${row.underlyer} Options Flow`}>{row.underlyer}</Link><small className={surface ? '' : markTone(row.direction)}>{credit ? `O3 / ${row.direction === 1 ? 'Bullish put credit' : 'Bearish call credit'}` : surface ? 'O2 / IV observation' : `${row.detectors && row.detectors.length > 1 ? row.detectors.join(' + ') : row.detector_id} / ${row.direction === 1 ? 'Bullish' : 'Bearish'}`}</small></>,
              detector: <>{detectorNames[row.detector_id]}<small>{label(row.origin)}</small></>,
              category: optionAlertCategoryName(row.category), strategy: row.strategy_name ? optionPackageStrategyName(row.strategy_name) : 'Unavailable',
              contract_summary: legs.length ? <>{label(original?.structure_type || '')}<small>{optionContractSummary(row.underlyer, legs)}</small></> : 'Unavailable',
              contracts: legs.length ? <>{label(original?.structure_type || '')}{legs.map(leg => <small key={leg.leg_index}>{leg.side} {leg.ratio} {leg.contract_ticker}</small>)}</> : 'Unavailable',
              expiry: original?.expiration_date ? <>{original.expiration_date}<small>{original.calendar_dte ?? 'Unavailable'} DTE at source</small></> : 'Unavailable',
              ...marketCells(legs), option_price: <span className="oa-trigger-price"><PackagePrice netPremium={original?.net_premium} legs={legs} /></span>,
              ...detectorCurrentMarkCells(row.current_mark, original?.net_premium, original?.expiration_date, data?.as_of, legs),
              ...thresholds,
              capital: money(original?.capital_at_risk), maximum_loss: money(original?.maximum_loss), maximum_profit: money(original?.maximum_profit),
              breakevens: original?.breakevens?.length ? original.breakevens.map(money).join(', ') : 'Unavailable',
              outcome_status: 'Not connected',
              run: time(row.scheduled_cycle), entry_limit: <>{money(row.entry_limit)}<small>Debit / Not a fill</small></>,
              hit_count: <span title={`Last observed ${time(row.last_seen_at)} ET`}>{row.hit_count}<small>{row.repeat_count} repeats{row.confirmation_timeframes?.length ? ` / ${row.confirmation_timeframes.join(', ')}` : ''}</small></span>,
              management_status: optionSetupFollowView(row.setup_follow) ? <SetupFollowStatus follow={row.setup_follow} triggeredAt={row.triggered_at} /> : <ManagementStatus value={row.management_status === 'UNAVAILABLE' && !row.management_policy?.policy_version ? 'NOT_APPLICABLE' : row.management_status} />,
              entry_window: <><Status value={optionEntryWindow(row.entry_deadline)} /><small>{time(row.entry_deadline)} ET</small></>,
              fitted_iv: 'Not applicable', residual: 'Not applicable', robust_z: 'Not applicable',
              source_cutoff: 'Not applicable', analyzed_at: 'Not applicable',
              details: <button type="button" className="oa-icon" title="View frozen alert plan" aria-label={`View ${row.underlyer} ${row.detector_id} alert plan`} onClick={() => setPlanDetail(row)}><Eye size={15} /></button>,
              ...((surface ? {
                ...Object.fromEntries(Object.entries(detectorObservationFieldStates(row)).map(([key, value]) => [key,
                  <span title={value === 'Not retained' ? 'This market field is not included in the retained O2 observation; no current or unrelated snapshot is substituted.' : value === 'Not applicable' ? 'O2 records an IV observation, not a directional trigger, trade package or fill.' : undefined}>{value}</span>])),
                contracts: surface.findings.map(finding => <div key={finding.snapshot_id}>{money(finding.strike)} {surface.contract_type}<small>{finding.residual > 0 ? 'Rich IV' : 'Cheap IV'} / z {finding.robust_z.toFixed(2)}</small></div>),
                contract_summary: surface.findings.map(finding => <div key={finding.snapshot_id}>{optionContractSummary(row.underlyer, [{ strike: finding.strike, contract_type: surface.contract_type }])}</div>),
                expiry: surface.expiration_date,
                iv: surface.findings.map(finding => <div key={finding.snapshot_id}>{optionAlertPercent(finding.local_iv)}<small>Fitted {optionAlertPercent(finding.fitted_iv)} / gap {(finding.residual * 100).toFixed(2)} pts</small></div>),
                fitted_iv: surface.findings.map(finding => <div key={finding.snapshot_id}>{optionAlertPercent(finding.fitted_iv)}</div>),
                residual: surface.findings.map(finding => <div key={finding.snapshot_id}>{(finding.residual * 100).toFixed(2)}</div>),
                robust_z: surface.findings.map(finding => <div key={finding.snapshot_id}>{finding.robust_z.toFixed(2)}</div>),
                source_cutoff: time(surface.market_cutoff), analyzed_at: time(surface.decision_at),
                risk_assessment: <span>Observation only<small>{label(row.event_horizon_status || 'UNAVAILABLE')} event context</small></span>,
                details: <button type="button" className="oa-icon" title="View retained IV observation evidence" aria-label={`View ${row.underlyer} O2 observation evidence`} onClick={() => setPlanDetail(row)}><Eye size={15} /></button>,
              } : credit ? {
                technical_stop: 'Not applicable', technical_target: 'Not applicable',
                outcome_status: 'Indicative research alert',
                source_cutoff: time(credit.decision_at), analyzed_at: time(credit.decision_at),
                risk_assessment: <span>Indicative research alert<small>{label(credit.pricing_basis)}</small></span>,
                details: <button type="button" className="oa-icon" title="View O3 indicative credit evidence" aria-label={`View ${row.underlyer} O3 credit evidence`} onClick={() => setPlanDetail(row)}><Eye size={15} /></button>,
              } : {}) as Record<string, ReactNode>),
            }} /></tr>
          })}</tbody>
        </table>{!data?.rows.length && <div className="sd-empty">{!dataset ? index?.datasets.length ? 'Select a detector dataset.' : 'No detector runs have been recorded.'
          : data?.status === 'NO_COMPLETE_RUN' ? 'No completed detector run for this dataset and session.'
          : incompleteAttempt ? data?.status === 'RUNNING' ? 'Awaiting detector results.' : 'Alert results are unavailable for this attempt.'
          : data?.status === 'PARTIAL' ? 'No qualified new alerts among the evaluated tickers in this filter scope.'
          : view === 'behavior' ? 'No qualified new alerts in this completed run and filter scope.' : 'No earlier admitted alerts for this session and filter scope.'}</div>}
      </div>
      <div className="sd-pager"><span>{data?.total ?? 0} alert / observation records</span><div>
        <button aria-label="Previous detector alerts page" disabled={!offset || review.isFetching} onClick={() => update({ offset: String(Math.max(0, offset - pageSize)) })}><ArrowLeft size={15} /></button>
        <button aria-label="Next detector alerts page" disabled={offset + pageSize >= (data?.total ?? 0) || review.isFetching} onClick={() => update({ offset: String(offset + pageSize) })}><ArrowRight size={15} /></button>
      </div></div></div>
    </>}
    {savingPreset && <Modal title="Save alert preset" close={() => setSavingPreset(false)}><form className="oa-detail" onSubmit={savePreset}>
      <label>Preset name<input aria-label="Alert preset name" value={presetName} maxLength={60} onChange={event => setPresetName(event.target.value)} required /></label>
      {presetError && <Notice>{presetError}</Notice>}<div className="oa-form-actions"><button className="oa-command" type="submit"><Save size={15} />Save preset</button></div>
    </form></Modal>}
    {planDetail && <DetectorAlertSidecar row={planDetail} asOf={data?.as_of} dataTier={review.data?.data_tier} close={() => setPlanDetail(null)} openCandidate={() => {
      update({ candidate: planDetail.candidate_id, offset: String(offset) }); setPlanDetail(null)
    }} />}
  </section>
}

function DetectorEvaluationPanel({ params, update, offset, onSessionContext }: {
  params: URLSearchParams; update: (values: Record<string, string | null>) => void; offset: number;
  onSessionContext: (value: NonNullable<PageContextValue['alertSessions']>) => void;
}) {
  const detector = params.get('evaluation_detector')
  const status = params.get('evaluation_status')
  const underlyer = useDeferredValue((params.get('underlyer') || '').trim().toUpperCase())
  const inventory = useQuery({ queryKey: ['option-detector-datasets'], queryFn: getOptionDetectorDatasets, ...LIST_RETRY, refetchInterval: optionRunRefetch })
  const index = inventory.data?.available ? inventory.data.data : undefined
  const [observationDetail, setObservationDetail] = useState<OptionDetectorEvaluationReview['rows'][number] | null>(null)
  const requestedSession = params.get('session_date') || ''
  const requestedDataset = params.get('evaluation_dataset') || (requestedSession ? index?.session_datasets[requestedSession] : undefined) || index?.default_dataset_id
  const request = { session_date: requestedSession || undefined, dataset_id: requestedDataset || undefined,
    detector: apiDetectorFilter(detector),
    selection_status: status === 'SELECTED' || status === 'NOT_SELECTED' || status === 'REPEAT' || status === 'OBSERVATION' ? status : undefined,
    underlyer: underlyer || undefined, ...optionDetectorSort(params), limit: pageSize, offset } as const
  const review = useQuery({ queryKey: ['option-detector-evaluations', request], queryFn: () => getOptionDetectorEvaluations(request), ...LIST_RETRY,
    enabled: Boolean(index), refetchInterval: optionRunRefetch })
  const data = review.data?.available ? review.data.data : undefined
  const detectorChoices: readonly OptionDetectorId[] = data?.models?.length
    ? [...data.models.map(model => model.detector_id), ...(data.models.some(model => model.detector_id === 'O1') ? ['F0DTE' as const] : [])]
    : apiDetectorFilters
  const surfaceObservation = observationDetail ? detectorSurfaceObservation(observationDetail) : null
  const creditObservation = observationDetail ? detectorCreditObservation(observationDetail) : null
  useEffect(() => { setObservationDetail(null) }, [params])
  useEffect(() => {
    if (data || index) onSessionContext({ dates: index?.sessions || data?.sessions || [],
      selected: requestedSession || index?.current_session_date || data?.session_date || '', source: 'OPTIONS_DETECTOR_EVALUATIONS',
      emptyLabel: 'No evaluated sessions', resetKeys: ['candidate', 'event'], datasetByDate: index?.session_datasets })
  }, [data, index, onSessionContext, requestedSession])
  return <section className="oa-evaluation" aria-label="Selected and non-selected detector evaluation">
    <div className="oa-section-heading"><h3>Daily model results</h3><DetectorResultVersion data={index} params={params} update={update} /></div>
    <div className="sd-filters oa-filters">
      <label>Underlying<input aria-label="Evaluation underlying" type="search" placeholder="All underlyings" maxLength={12}
        value={params.get('underlyer') || ''} onChange={event => update({ underlyer: event.target.value.toUpperCase() })} /></label>
      <label>Model<select aria-label="Evaluation model" value={detector || ''} onChange={event => update({ evaluation_detector: event.target.value, offset: null })}>
        <option value="">All cycle lanes</option>{detectorChoices.map(id => <option key={id} value={id}>{detectorNames[id]}</option>)}
      </select></label>
      <label>Selection<select aria-label="Evaluation selection" value={status || ''} onChange={event => update({ evaluation_status: event.target.value, offset: null })}>
        <option value="">All retained results</option><option value="SELECTED">Selected</option><option value="NOT_SELECTED">Not selected</option><option value="REPEAT">Repeats</option><option value="OBSERVATION">Observations</option>
      </select></label>
      <button type="button" className="oa-icon" title="Refresh detector evaluation" aria-label="Refresh detector evaluation" disabled={review.isFetching} onClick={() => { void review.refetch() }}><RefreshCw size={15} /></button>
    </div>
    {(inventory.isError || inventory.data && !inventory.data.available) && <Notice>{optionAlertsUnavailableReason(inventory.data?.reason)}</Notice>}
    {(inventory.isPending || index && review.isPending) && <div className="sd-empty" role="status">Loading detector evaluation...</div>}
    {(review.isError || review.data && !review.data.available) && <Notice retry={() => { void review.refetch() }}>{optionAlertsUnavailableReason(review.data?.reason)}</Notice>}
    {data && !data.storage_ready && <Notice>Detector evaluation storage is not deployed. No selected or overflow results have been recorded.</Notice>}
    {data?.storage_ready && <>
      <div className="sd-metrics"><span>{data.session_date || 'No evaluated session'}</span><span><strong>{data.total}</strong> evaluation records in scope</span><span>Alert limit: {data.maximum_new_alerts} new / run</span></div>
      <DetectorRunDetails runs={data.completed_runs || []} />
      <p className="oa-permission">Prospective outcomes are not connected. Success rates are unavailable.</p>
      <div className="sd-table-panel"><div className="sd-table-scroll" tabIndex={0} role="region" aria-label="Selection comparison summary"><table>
        <thead><tr><th>Model</th><th title="Qualified package occurrences, including repeats; O2 counts detected surface groups only.">Detected occurrences</th><th>Selected</th><th>Not selected</th><th>Repeats</th><th>Evaluations</th><th>Measured returns</th><th>Positive rate</th><th>Mean net return</th></tr></thead>
        <tbody>{(data.models || []).map(cell => { const unavailable = cell.accepted === false || cell.lane_state === 'UNAVAILABLE'; return <tr key={cell.detector_id}>
          <td>{detectorNames[cell.detector_id]}<small>{cell.accepted === false ? 'Not accepted' : label(cell.lane_state || 'ACCEPTED')}</small>{cell.reason_codes?.length ? <small>{cell.reason_codes.map(label).join(' / ')}</small> : null}</td><td>{cell.detected}</td><td>{unavailable ? 'Unavailable' : cell.detector_id === 'O2' ? 'Not applicable' : cell.selected}</td>
          <td>{unavailable ? 'Unavailable' : cell.detector_id === 'O2' ? 'Not applicable' : cell.not_selected}</td><td>{unavailable ? 'Unavailable' : cell.detector_id === 'O2' ? 'Not applicable' : cell.repeats}</td><td>{cell.evaluated}</td>
          <td>{unavailable ? 'Unavailable' : cell.detector_id === 'O2' ? 'Not applicable' : cell.measured ?? 'Unavailable'}</td><td>{unavailable ? 'Unavailable' : cell.detector_id === 'O2' ? 'Not applicable' : optionAlertPercent(cell.positive_rate)}</td><td>{unavailable ? 'Unavailable' : cell.detector_id === 'O2' ? 'Not applicable' : optionAlertPercent(cell.mean_net_return)}</td>
        </tr> })}</tbody>
      </table></div></div>
      <div className="sd-table-panel"><div className="sd-table-scroll" tabIndex={0} role="region" aria-label="All qualified detector packages"><table>
        <thead><tr><DetectorSortHeader title="Underlying" field="underlyer" params={params} update={update} />
          <DetectorSortHeader title="Run (ET)" field="run" params={params} update={update} /><th>Selection / reason</th>
          <DetectorSortHeader title="Original rank" field="rank" params={params} update={update} />
          <DetectorSortHeader title="Entry limit / package" field="entry_limit" params={params} update={update} /><th>Net marked return</th>
          <DetectorSortHeader title="Model" field="detector" params={params} update={update} />
          <DetectorSortHeader title="Category" field="category" params={params} update={update} />
          <DetectorSortHeader title="Package strategy" field="strategy" params={params} update={update} /><th>Details</th></tr></thead>
        <tbody>{data.rows.map(row => { const surface = detectorSurfaceObservation(row); const credit = detectorCreditObservation(row); return <tr key={row.evaluation_id}>
          <td><Link className="oa-row-link" to={optionFlowPath(row.underlyer)} title={`Open ${row.underlyer} Options Flow`}>{row.underlyer}</Link><small>{row.direction === 1 ? 'Bullish' : row.direction === -1 ? 'Bearish' : 'Nondirectional'}</small></td>
          <td>{time(row.scheduled_cycle)}</td><td>{selectionNames[row.selection_status]}<small>{label(row.selection_reason)}</small>{surface && <><small>{label(surface.finding_disposition)}</small><small>{surface.findings.length} residual findings</small></>}{credit && <><small>{label(credit.structure_type)}</small><small>{label(credit.pricing_basis)}</small></>}</td>
          <td>{row.candidate_rank ?? 'Not applicable'}</td><td>{row.observation ? 'Not applicable' : <>{money(row.entry_limit)}<small>Not a fill</small></>}</td><td>{row.observation ? 'Not applicable' : optionAlertPercent(row.net_return)}</td>
          <td>{detectorNames[row.detector_id]}<small>{label(row.origin)}</small>{row.shared_model_exposure && <small>Shared exposure</small>}</td>
          <td>{optionAlertCategoryName(row.category)}</td><td>{credit ? optionPackageStrategyName(row.strategy_name) : row.observation ? 'Not applicable' : row.strategy_name ? optionPackageStrategyName(row.strategy_name) : 'Unavailable'}</td>
          <td><button className="oa-icon" aria-label={`View ${row.underlyer} ${row.detector_id} evaluation package`} title={surface ? 'View surface observation evidence' : credit ? 'View indicative credit evidence' : row.observation ? 'Observation detail unavailable in this table' : 'View original candidate evidence'}
            disabled={Boolean(row.observation && !surface && !credit)} onClick={() => surface || credit ? setObservationDetail(row) : !row.observation && update({ candidate: row.candidate_id, offset: String(offset) })}><Eye size={15} /></button></td>
        </tr> })}</tbody>
      </table>{!data.rows.length && <div className="sd-empty">No detector evaluation records for this dataset and session.</div>}</div>
        <div className="sd-pager"><span>{data.total} evaluation records</span><div>
          <button aria-label="Previous evaluation page" disabled={offset === 0 || review.isFetching} onClick={() => update({ offset: String(Math.max(0, offset - pageSize)) })}><ArrowLeft size={15} /></button>
          <button aria-label="Next evaluation page" disabled={offset + pageSize >= data.total || review.isFetching} onClick={() => update({ offset: String(offset + pageSize) })}><ArrowRight size={15} /></button>
        </div></div></div>
    </>}
    {surfaceObservation && observationDetail && <Modal title={`${observationDetail.underlyer} surface observation`} close={() => setObservationDetail(null)}>
      <div className="oa-detail"><dl className="oa-facts">
        <div><dt>Finding</dt><dd>{label(surfaceObservation.finding_disposition)}</dd></div>
        <div><dt>Stock context</dt><dd>{label(surfaceObservation.stock_context_status)}</dd></div>
        <div><dt>Event context</dt><dd>{label(observationDetail.event_horizon_status || 'UNAVAILABLE')}</dd></div>
        <div><dt>Output</dt><dd>Observation only</dd></div>
      </dl><ul>{surfaceObservation.reasons.map(reason => <li key={reason}>{label(reason)}</li>)}</ul>
        <div className="oa-leg-scroll" tabIndex={0} role="region" aria-label="Surface residual evidence"><table className="oa-legs">
          <thead><tr><th>Contract ID</th><th>Strike</th><th>Observed IV</th><th>Fitted IV</th><th>Residual</th><th>Robust z</th></tr></thead>
          <tbody>{surfaceObservation.findings.map(finding => <tr key={finding.snapshot_id}><td>{finding.contract_id}</td><td>{money(finding.strike)}</td>
            <td>{optionAlertPercent(finding.local_iv)}</td><td>{optionAlertPercent(finding.fitted_iv)}</td><td>{optionAlertPercent(finding.residual)}</td><td>{finding.robust_z.toFixed(3)}</td></tr>)}</tbody>
        </table></div>
      </div>
    </Modal>}
    {creditObservation && observationDetail && <Modal title={`${observationDetail.underlyer} O3 credit result`} close={() => setObservationDetail(null)}>
      <div className="oa-detail"><dl className="oa-facts oa-economics">
        <div><dt>Structure</dt><dd>{label(creditObservation.structure_type)}</dd></div>
        <div><dt>Model credit / package</dt><dd>{money(creditObservation.net_credit)}</dd></div>
        <div><dt>Maximum profit</dt><dd>{money(creditObservation.maximum_profit)}</dd></div>
        <div><dt>Maximum loss</dt><dd>{money(creditObservation.maximum_loss)}</dd></div>
        <div><dt>Breakeven</dt><dd>{money(creditObservation.breakeven)}</dd></div>
        <div><dt>Return on risk</dt><dd>{Number(creditObservation.return_on_risk).toFixed(2)}x</dd></div>
        <div><dt>Structural invalidation</dt><dd>{money(creditObservation.structural_invalidation)}</dd></div>
        <div><dt>Output</dt><dd>Selected indicative research alert</dd></div>
      </dl><div className="oa-leg-scroll" tabIndex={0} role="region" aria-label="O3 exact credit legs"><table className="oa-legs">
        <thead><tr><th>Contract</th><th>Side / ratio</th><th>Expiry</th><th>Strike</th><th>Model mark / share</th><th>Volume</th><th>OI</th></tr></thead>
        <tbody>{creditObservation.legs.map(leg => <tr key={leg.snapshot_id}><td>{leg.contract_ticker}</td><td>{leg.side} / {leg.ratio}</td><td>{leg.expiration_date}</td><td>{money(leg.strike)}</td><td>{money(leg.model_mark)}</td><td>{leg.day_volume ?? 'Unavailable'}</td><td>{leg.open_interest ?? 'Unavailable'}</td></tr>)}</tbody>
      </table></div><p className="oa-permission">Selected indicative research alert / Original retained model marks</p></div>
    </Modal>}
  </section>
}

export default function OptionsAlertsPage() {
  const [params, setParams] = useSearchParams()
  const [sessionContext, setSessionContext] = useState<NonNullable<PageContextValue['alertSessions']>>({ dates: [], selected: '', source: 'OPTIONS_DETECTIONS', emptyLabel: 'No completed runs' })
  const tier = useQuery({ queryKey: ['option-detector-datasets'], queryFn: getOptionDetectorDatasets, ...LIST_RETRY, refetchInterval: 30_000 })
  const activeView: OptionAlertView = params.get('view') === 'daily' ? 'daily' : params.get('view') === 'day_history' ? 'day_history' : 'behavior'
  const offsetValue = Number(params.get('offset') || 0)
  const offset = Number.isSafeInteger(offsetValue) && offsetValue >= 0 ? offsetValue : 0
  const selectedId = params.get('candidate')
  const update = (values: Record<string, string | null>) => {
    const next = new URLSearchParams(window.location.search)
    Object.entries(values).forEach(([key, value]) => value ? next.set(key, value) : next.delete(key))
    if (!('offset' in values)) next.delete('offset')
    if (!('candidate' in values)) next.delete('candidate')
    setParams(next)
  }
  const closeDetail = () => { const next = new URLSearchParams(window.location.search); next.delete('candidate'); setParams(next) }
  const switchTab = (view: OptionAlertView) => setParams(optionAlertTabParams(new URLSearchParams(window.location.search), view))
  const tabKey = (event: KeyboardEvent<HTMLButtonElement>) => {
    if (!['ArrowLeft', 'ArrowRight', 'Home', 'End'].includes(event.key)) return
    event.preventDefault()
    const views: OptionAlertView[] = ['behavior', 'day_history', 'daily']
    const nextIndex = event.key === 'Home' ? 0 : event.key === 'End' ? views.length - 1 : (views.indexOf(activeView) + (event.key === 'ArrowRight' ? 1 : views.length - 1)) % views.length
    const buttons = event.currentTarget.parentElement?.querySelectorAll<HTMLButtonElement>('[role="tab"]')
    switchTab(views[nextIndex])
    buttons?.[nextIndex]?.focus()
  }
  usePublishPageContext({ eyebrow: 'Options', title: 'Options Alerts', status: [{ label: 'Mode', value: 'Read-only / Indicative' }, { label: 'Data', value: optionsDataTierLabel(tier.data?.data_tier) }],
    alertSessions: { ...sessionContext, selected: params.get('session_date') || sessionContext.dates[sessionContext.dates.length - 1] || '', historicalView: 'day_history' } })
  const tabs = <div className="sd-presets" role="tablist" aria-label="Options alert views">
      <button type="button" role="tab" aria-selected={activeView === 'behavior'} tabIndex={activeView === 'behavior' ? 0 : -1} onKeyDown={tabKey} className={activeView === 'behavior' ? 'active' : ''} onClick={() => switchTab('behavior')}><ListFilter size={14} />Latest Run</button>
      <button type="button" role="tab" aria-selected={activeView === 'day_history'} tabIndex={activeView === 'day_history' ? 0 : -1} onKeyDown={tabKey} className={activeView === 'day_history' ? 'active' : ''} onClick={() => switchTab('day_history')}><History size={14} />Day History</button>
      <button type="button" role="tab" aria-selected={activeView === 'daily'} tabIndex={activeView === 'daily' ? 0 : -1} onKeyDown={tabKey} className={activeView === 'daily' ? 'active' : ''} onClick={() => switchTab('daily')}><BarChart3 size={14} />EOD Review</button>
    </div>
  return <div className="stock-discovery option-alerts">
    {activeView === 'daily' && <div className="sd-toolbar">{tabs}</div>}
    {activeView === 'daily'
      ? <DetectorEvaluationPanel params={params} update={update} offset={offset} onSessionContext={setSessionContext} />
      : <DetectorAlertsPanel key={`detector-v5-${activeView}`} view={activeView} params={params} update={update} offset={offset} onSessionContext={setSessionContext} tabs={tabs} />}
    {selectedId && <CandidateDetail key={selectedId} candidateId={selectedId} close={closeDetail} />}
  </div>
}

type DetectorObservationRow = OptionDetectorEvaluationReview['rows'][number] | OptionDetectorAlertReview['rows'][number]

function detectorSurfaceObservation(row: DetectorObservationRow): OptionLocalSurfaceObservation | null {
  return row.observation && 'findings' in row.observation ? row.observation : null
}

function detectorCreditObservation(row: DetectorObservationRow): OptionO3CreditObservation | null {
  return row.detector_id === 'O3' && row.observation?.schema_version === 'option_o3_credit_observation_v1'
    ? row.observation as OptionO3CreditObservation : null
}