import type { ConfluenceZone, TradeSetup } from '../../services/api'
import type { StockContextRow } from '../../services/stockContext'
import { MIN_EXECUTABLE_RR, MIN_STOP_ATR, MUTED, NEG, POS, WARN, money, sideOfBias } from './tickerShared'

/** What happened to the plan published at the analysis close, read against the live price. */
export type PublishedPlanStatus = 'INSIDE' | 'STOP_CROSSED' | 'TARGET_REACHED'

export interface TradePlan {
  side: 'LONG' | 'SHORT'
  entry: number
  stop: number
  target: number
  stopLabel: string
  targetLabel: string
  risk: number
  reward: number
  riskPct: number
  rewardPct: number
  rr: number
  stopAtr: number | null
  /** CLOSE: anchored on the analysed bar's close. LIVE: re-anchored on the live price, which is newer than the analysis. */
  anchor: 'CLOSE' | 'LIVE'
  /** With a LIVE anchor: the plan as it stood at the analysis close, and where the live price is against it. */
  published: { entry: number; stop: number; target: number; status: PublishedPlanStatus } | null
}

export interface PlanInputs {
  /** The live price and its time (the latest quote). */
  livePrice?: number | null
  liveAsOf?: string | null
  liveTradeDate?: string | null
  /** When the shown analysis was published (its market time); without it the trading dates are compared. */
  setupMarketTime?: string | null
  /** Multi-timeframe support / resistance zones (1h, 1d, 1wk) served with the setups. */
  zones?: ConfluenceZone[] | null
}

type Level = { level: string; price: number; source: string; barrier?: boolean }

/** A structural stop further than this many ATR is not the plan's risk; one ATR is used instead (the backend's R86 rule
    for entry zones uses the same three ATR). */
export const MAX_STOP_ATR = 3
/** Dec 5 (user: NVDA weekly aimed at $10.81, its five-year low): a level further than this many risks is not a first
    target; the plan then uses 2R. */
export const MAX_TARGET_R = 3
/** A barrier closer than this many ATR is one the price is already at (its edge, in effect inside it); any further one,
    however close, is the first barrier (Dec 5 audit: at 0.5 ATR, XLK weekly's short aimed through two strong supports
    2-3% below the price). */
export const MIN_TARGET_ATR = 0.1
/** A stop further than this share of the price is too wide to act on (weekly and monthly bars of volatile stocks). */
export const MAX_STOP_PCT = 25

/** The live price is newer than the analysis: a later market time, or (without one) a later trading date. */
export function liveIsNewer(setup: TradeSetup, inputs: PlanInputs): boolean {
  const price = inputs.livePrice
  if (typeof price !== 'number' || !Number.isFinite(price) || price <= 0) return false
  const liveAt = inputs.liveAsOf ? Date.parse(inputs.liveAsOf) : NaN
  const setupAt = inputs.setupMarketTime ? Date.parse(inputs.setupMarketTime) : NaN
  if (Number.isFinite(liveAt) && Number.isFinite(setupAt)) return liveAt > setupAt
  return Boolean(inputs.liveTradeDate && setup.date && inputs.liveTradeDate > setup.date)
}

/**
 * Dec 5 (user: stops and targets were wrong against the live price). Replayed on the stored Dec 1-4 sessions, the plan
 * picked the nearest level to the last close of the analysed bar: 83-87% of plans had a stop inside 1 ATR (so the page
 * itself failed them), and at 27-40% of live windows the price had already crossed the stop or the target
 * (daily, weekly and monthly analyses are published at the close, so all session they describe yesterday's close).
 *
 * The plan now: anchors on the live price when it is newer than the analysis (else the analysed close); takes as the stop
 * the nearest served level beyond normal noise (MIN_STOP_ATR x ATR of the interval, at most MAX_STOP_ATR) on the adverse
 * side, else one ATR;
 * and as the target the first strong barrier on the favourable side (a confluence zone confirmed by two intervals or level
 * families; the setup's own levels when no zones are served), at least MIN_TARGET_ATR and at most MAX_TARGET_R risks away,
 * else 2R. Levels are the setup's
 * own stops and targets plus the multi-timeframe confluence zones, each taken by its side of the anchor. The direction
 * stays the published one; what happened to the published plan since its close is reported with the plan.
 */
export function buildTradePlan(setup: TradeSetup, inputs: PlanInputs = {}): TradePlan | null {
  const side = sideOfBias(setup.direction.bias)
  if (!side) return null
  const close = setup.last_close
  if (!Number.isFinite(close) || close <= 0) return null
  const live = liveIsNewer(setup, inputs)
  const anchor = live ? inputs.livePrice as number : close
  const atr = Number.isFinite(setup.technicals.atr) && setup.technicals.atr > 0 ? setup.technicals.atr : null
  const levels = levelPool(setup, inputs.zones ?? [], anchor, side)
  const bracket = pickBracket(side, anchor, levels, atr)
  if (!bracket) return null
  let published: TradePlan['published'] = null
  if (live) {
    const atClose = pickBracket(side, close, levelPool(setup, inputs.zones ?? [], close, side), atr)
    if (atClose) {
      const now = anchor
      const long = side === 'LONG'
      const status: PublishedPlanStatus = (long ? now <= atClose.stop.price : now >= atClose.stop.price) ? 'STOP_CROSSED'
        : (long ? now >= atClose.target.price : now <= atClose.target.price) ? 'TARGET_REACHED' : 'INSIDE'
      published = { entry: close, stop: atClose.stop.price, target: atClose.target.price, status }
    }
  }
  const { stop, target } = bracket
  const risk = Math.abs(anchor - stop.price)
  const reward = Math.abs(target.price - anchor)
  return {
    side,
    entry: anchor,
    stop: stop.price,
    target: target.price,
    stopLabel: `${stop.level} (${stop.source})`,
    targetLabel: `${target.level} (${target.source})`,
    risk,
    reward,
    riskPct: (risk / anchor) * 100,
    rewardPct: (reward / anchor) * 100,
    rr: reward / risk,
    stopAtr: atr ? risk / atr : null,
    anchor: live ? 'LIVE' : 'CLOSE',
    published,
  }
}

/** The setup's served levels (not its ATR levels, which are recomputed from the anchor) and one edge of each confluence
    zone: for a long, the bottom of a zone (below the anchor the stop goes under support; above, the target is the first
    touch of resistance); for a short, the top. A zone holding the anchor is left out. */
function levelPool(setup: TradeSetup, zones: ConfluenceZone[], anchor: number, side: 'LONG' | 'SHORT'): Level[] {
  const served: Level[] = [...(setup.stops ?? []), ...(setup.targets ?? [])]
    .filter(level => level.source !== 'ATR' && Number.isFinite(level.price) && level.price > 0)
    .map(level => ({ level: level.level, price: level.price, source: level.source }))
  const zoneLevels: Level[] = zones
    .filter(zone => Number.isFinite(zone.low) && Number.isFinite(zone.high) && zone.low > 0 && !(zone.low <= anchor && anchor <= zone.high))
    .map(zone => ({
      level: `${zone.high < anchor ? 'Support' : 'Resistance'} ${zone.high > zone.low ? `zone ${money(zone.low)}–${money(zone.high)}` : `level ${money(zone.low)}`}${zone.strength === 'STRONG_CONFLUENCE' ? ' (strong)' : ''}`,
      price: side === 'LONG' ? zone.low : zone.high,
      source: `Confluence ${zone.intervals.join('+')}`,
      // Dec 5 (user: a fall stops at a strong support at some point): a zone confirmed by two or more intervals or level
      // families is a barrier the target cannot be beyond.
      barrier: zone.strength === 'STRONG_CONFLUENCE' || zone.strength === 'CONFLUENCE',
    }))
  return [...served, ...zoneLevels]
}

function pickBracket(side: 'LONG' | 'SHORT', anchor: number, levels: Level[], atr: number | null) {
  const long = side === 'LONG'
  const noise = atr ? MIN_STOP_ATR * atr : 0
  const adverse = levels
    .filter(level => (long ? level.price < anchor : level.price > anchor) && Math.abs(anchor - level.price) >= noise
      && (!atr || Math.abs(anchor - level.price) <= MAX_STOP_ATR * atr))
    .sort((a, b) => Math.abs(anchor - a.price) - Math.abs(anchor - b.price))
  const stop: Level | null = adverse[0]
    ?? (atr && (long ? anchor - atr > 0 : true) ? { level: `ATR stop (${MIN_STOP_ATR} ATR)`, price: long ? anchor - atr : anchor + atr, source: 'ATR' } : null)
  if (!stop) return null
  const risk = Math.abs(anchor - stop.price)
  if (!(risk > 0)) return null
  // Dec 5 (user): the target is the first strong barrier in the trade's way - the nearest confirmed support below a short,
  // resistance above a long - however close it is to the stop's distance (a barrier inside 1R makes the plan fail its
  // reward check, which is the honest read). Without served zones the setup's own levels stand in. Nothing within
  // MAX_TARGET_R risks: the path is open and the first target is 2R.
  const barriers = levels.some(level => level.barrier !== undefined) ? levels.filter(level => level.barrier) : levels
  const favourable = barriers
    .filter(level => (long ? level.price > anchor : level.price < anchor)
      && (!atr || Math.abs(level.price - anchor) >= MIN_TARGET_ATR * atr)
      && Math.abs(level.price - anchor) <= MAX_TARGET_R * risk)
    .sort((a, b) => Math.abs(anchor - a.price) - Math.abs(anchor - b.price))
  const fallback = long ? anchor + 2 * risk : anchor - 2 * risk
  // An open path (no barrier within MAX_TARGET_R risks, so none before 2R either): the first target is 2R.
  const target: Level | null = favourable[0] ?? (fallback > 0 ? { level: 'ATR target (2R)', price: fallback, source: 'ATR' } : null)
  if (!target) return null
  return { stop, target }
}

interface PlanCheck {
  label: string
  detail: string
  /** Sentence fragment used when this check fails; `detail` describes the state either way. */
  reason: string
  /** null means not applicable, so it is excluded from the score rather than counted as a failure. */
  pass: boolean | null
  blocking?: boolean
}

export interface PlanCaution {
  detail: string
  source: string
}

export interface PlanVerdict {
  label: string
  tone: string
  summary: string
  tooltip: string
  cautions: PlanCaution[]
}

/**
 * Confidence is scored only from computed geometry, volatility and timeframe agreement.
 * Unvalidated signals raise cautions instead, so a shadow heuristic can never hide a plan.
 */
export function evaluatePlan(
  plan: TradePlan,
  setup: TradeSetup,
  livePrice: number | null,
  context: StockContextRow | null,
): PlanVerdict {
  const drift = livePrice === null
    ? null
    : plan.side === 'LONG' ? livePrice - plan.entry : plan.entry - livePrice
  const confirmTf = setup.ema_alignment.confirm_interval

  const checks: PlanCheck[] = [
    {
      label: 'Reward covers risk',
      pass: plan.rr >= 1,
      blocking: true,
      detail: `${plan.rr.toFixed(2)}R to the first target`,
      reason: `reward is only ${plan.rr.toFixed(2)}R, closer than the stop`,
    },
    {
      // Dec 5: on weekly and monthly bars of volatile stocks one ATR can be half the price; such a plan is not one to act on.
      label: 'Plan width',
      pass: plan.riskPct <= MAX_STOP_PCT,
      blocking: true,
      detail: `Stop ${plan.riskPct.toFixed(1)}% from entry`,
      reason: `the stop is ${plan.riskPct.toFixed(0)}% from entry, too wide to act on (over ${MAX_STOP_PCT}%); a shorter interval gives a usable plan`,
    },
    {
      label: 'Stop clears noise',
      pass: plan.stopAtr === null ? null : plan.stopAtr >= MIN_STOP_ATR,
      blocking: true,
      detail: plan.stopAtr === null ? 'ATR unavailable' : `${plan.stopAtr.toFixed(2)}× ATR from entry`,
      reason: `the stop sits ${plan.stopAtr?.toFixed(2)}× ATR from entry, inside normal bar range`,
    },
    {
      label: `Meets ${MIN_EXECUTABLE_RR}R floor`,
      pass: plan.rr >= MIN_EXECUTABLE_RR,
      detail: `${plan.rr.toFixed(2)}R`,
      reason: `${plan.rr.toFixed(2)}R is below the ${MIN_EXECUTABLE_RR}R floor`,
    },
    {
      label: 'Higher timeframe agrees',
      pass: setup.ema_alignment.multi_tf_agree,
      detail: setup.ema_alignment.confirm === null
        ? `No ${confirmTf} data to confirm`
        : `${confirmTf} EMA 8/21 ${setup.ema_alignment.confirm.toLowerCase()}`,
      reason: `the ${confirmTf} EMA stack diverges`,
    },
    {
      label: 'Signal confluence',
      pass: /^[AB]/.test(setup.confluence.grade),
      // TP4: under grade rule V2 the check names the points for and against instead of a signal count.
      detail: setup.confluence.rule === 'V2' && setup.confluence.supporting != null && setup.confluence.opposing != null
        ? `Grade ${setup.confluence.grade} ${plan.side === 'LONG' ? 'long' : 'short'} · ${setup.confluence.supporting} for, ${setup.confluence.opposing} against`
        : `Grade ${setup.confluence.grade} ${plan.side === 'LONG' ? 'long' : 'short'} · ${setup.confluence.count} signals`,
      reason: setup.confluence.rule === 'V2' && setup.confluence.supporting != null && setup.confluence.opposing != null
        ? `confluence is only grade ${setup.confluence.grade}: ${setup.confluence.supporting} points for, ${setup.confluence.opposing} against`
        : `confluence is only grade ${setup.confluence.grade} on ${setup.confluence.count} signals`,
    },
    plan.anchor === 'LIVE' && plan.published
      // Dec 5: a live-anchored plan starts at the live price, so it cannot have run past its entry; what can have happened
      // is that the price crossed the published plan's stop (its premise failed) or reached its target (the move is done).
      ? {
          label: 'Published plan intact',
          pass: plan.published.status === 'INSIDE',
          blocking: plan.published.status === 'STOP_CROSSED',
          detail: plan.published.status === 'INSIDE' ? `Price is between the published stop ${money(plan.published.stop)} and target ${money(plan.published.target)}`
            : plan.published.status === 'STOP_CROSSED' ? `Price crossed the published stop ${money(plan.published.stop)}`
              : `Price reached the published target ${money(plan.published.target)}`,
          reason: plan.published.status === 'STOP_CROSSED'
            ? `price crossed the published stop ${money(plan.published.stop)} since the analysis close, so its ${plan.side === 'LONG' ? 'long' : 'short'} premise failed`
            : `price already reached the published target ${money(plan.published.target)} since the analysis close`,
        }
      : {
          label: 'Entry still valid',
          pass: drift === null ? null : drift <= plan.risk * 0.5,
          detail: drift === null ? 'No live quote' : 'Price is still near the entry',
          reason: `price has run ${money(drift ?? 0)} past the entry`,
        },
  ]

  const cautions: PlanCaution[] = []
  const daily = context?.frames['1d']
  const contextReady = daily?.status === 'READY' && !!daily.trend
  if (!contextReady) {
    cautions.push({
      detail: 'Published daily context is unavailable or stale; the technical plan is retained for review.',
      source: 'equity context',
    })
  } else if ((plan.side === 'LONG' && daily.trend?.includes('Bearish'))
      || (plan.side === 'SHORT' && daily.trend?.includes('Bullish'))) {
    cautions.push({
      detail: `Daily EMA context is ${daily.trend}; this ${plan.side} plan is countertrend.`,
      source: `published daily setup ${daily.market_time ?? ''}`,
    })
  }

  const scored = checks.filter(check => check.pass !== null)
  const failures = scored.filter(check => check.pass === false)
  const blocked = failures.some(check => check.blocking)

  // Dec 5 (user): one word for what the checks found, not an instruction ("Take", "Wait" read as trade advice; the page
  // is a research observation, so not "Signaled" either). A failed key check also reads "Mixed" (user, Dec 5), told
  // apart by its red tone; the summary line names the failed check and the tooltip lists every check.
  const label = blocked ? 'Mixed'
    : !contextReady ? 'Unconfirmed'
    : failures.length === 0 && cautions.length === 0 ? 'Clear'
    : failures.length + cautions.length <= 1 ? 'Caution'
    : 'Mixed'
  const tone = blocked ? NEG
    : label === 'Clear' ? POS
    : label === 'Caution' ? WARN
    : MUTED

  const listed = (blocked ? failures.filter(c => c.blocking) : failures).map(c => c.reason)
  const sentence = (parts: string[]) => parts.length <= 1
    ? parts[0]
    : `${parts.slice(0, -1).join(', ')} and ${parts[parts.length - 1]}`
  const summary = listed.length > 0
    ? `${sentence(listed).replace(/^./, c => c.toUpperCase())}.`
    : `${plan.rr.toFixed(2)}R with the stop ${plan.stopAtr !== null ? `${plan.stopAtr.toFixed(1)}× ATR` : 'clear'} from entry; every check passed.`

  const tooltip = checks
    .map(c => `${c.pass === null ? '–' : c.pass ? '✓' : '✗'} ${c.label} — ${c.detail}`)
    .join('\n')

  return { label, tone, summary, tooltip, cautions }
}
