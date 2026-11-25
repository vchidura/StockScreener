# G106 detector filtering proposal November 25 2026

## Decision

Use separate filters for **discovery**, **expression eligibility** and **detector evidence**. Preserve the proposed
ETF/stock absolute-activity thresholds as a RECORD baseline, add a relative-activity route and a stock-signal route,
and treat stock 0DTE separately. Relaxing one global volume filter will otherwise trade missed candidates for crowded
queues without establishing better strike selection.

All numeric values below are **research seeds**, not calibrated trading thresholds. The supplied Nov 24
14:02-14:07 and 14:07-14:12 ET counts were not independently recomputed in this review. They support class-specific
discovery, but not opening-hour settings, DIA calibration, or claims about the quality of selected trades. No code,
policy setting, service or deployment is changed by this proposal. Existing working-tree RB work is preserved.

## 1. Instrument and expiry profiles

Use `BROAD_ETF` for SPY, QQQ, IWM and DIA, matching `market_board.BROAD_MARKET`; these are ETFs, not cash-settled index
options. Keep actual index products in their own instrument class if added. Exercise/settlement, multiplier, calendar
and session close come from instrument metadata, not the classification label. DIA shares the initial policy family,
not an assumption of SPY-like liquidity.

Each instrument class splits into 0DTE and non-0DTE. Determine 0DTE from the actual expiry/session calendar on every
day, not a Friday rule. Sector ETFs can initially use stock-like activity seeds but retain an ETF tag and their own
baselines; do not attach single-company earnings assumptions to them. Keep non-0DTE bands 1-2, 3-4, 5-21 and 22-60
days for coverage measurement. Longer maturities belong to an explicit swing/event policy, not accidental inclusion.

## 2. Broad discovery seeds

Let `V5` be valid volume in a comparable five-minute interval and `P5` its gross traded premium, or a labelled chain
estimate. The triggers below are **OR routes**, with one deduplicated candidate per contract and all matching reasons
retained. These are fetch/research candidates, not tradable signals.

| Profile | Absolute burst route | Relative-activity minimum, before baseline tests | Volume/OI route | Large-day route |
|---|---|---|---|---|
| Broad ETF, 0DTE | V5 >= 2,000 OR P5 >= $500k | V5 >= 250 OR P5 >= $100k | OFF as a qualifier | OFF as an admission route |
| Broad ETF, non-0DTE | V5 >= 1,000 OR P5 >= $250k | V5 >= 50 OR P5 >= $25k | OI >= 250, day volume >= 500, day/OI >= 3, plus current activity | Day volume >= 10,000, plus current activity |
| Stock, non-0DTE | V5 >= 250 OR P5 >= $150k | V5 >= 25 OR P5 >= $10k | Same ratio rule, plus current activity | Day volume >= 5,000, plus current activity |
| Stock, 0DTE | V5 >= 250 OR P5 >= $150k | V5 >= 50 OR P5 >= $25k | OFF as a qualifier | OFF as an admission route |

For a premium-only absolute burst, also require V5 >= 100 for broad ETF 0DTE, 50 for other broad ETF contracts and
25 for stocks. This prevents one expensive contract from monopolizing general burst discovery. A separately labelled
BLOCK detector may inspect smaller-count large-premium executions without calling them broad participation.

“Current activity” for ratio and large-day routes means the corresponding relative-activity minimum above, without
requiring a relative-baseline pass. Cumulative volume alone must not repeatedly promote a contract whose burst ended
hours ago. Keep volume/OI as context on every profile where the inputs exist, including 0DTE; disabling its qualification
role is more precise than saying it contains no information. It is neither a direction nor proof of opening intent.

### Relative activity catches useful smaller moves

When adequate history exists, add this route:

`minimum activity AND interval activity >= 3 x historical median AND interval activity >= historical p95`.

Evaluate volume and premium separately; either complete test can qualify. Compare the same underlying, call/put,
time-of-day bucket, DTE bucket and absolute-delta/moneyness bucket. Use only prior sessions, initially a 20-session
lookback with at least 10 valid comparable observations. Short-lived strikes require bucket baselines rather than
their own contract history. Use a minimum denominator and the absolute activity minimum to prevent near-zero
baselines creating meaningless multiples. Record sample count and any pooled fallback; inadequate history yields
BASELINE_UNAVAILABLE, not an inferred zero. This route can operate on all four profiles.

Do not tune bullish and bearish thresholds independently from two down-day samples. Keep mirrored formulas while
measuring side-specific exposure and capture. Relative baselines correct scale; they still do not identify trade intent.

### Signal-driven and monitored routes

A valid OS setup or spread construction request must be able to request liquid expression contracts **without a
burst, ratio, day-volume or relative-activity pass**. Require expression-quality checks instead. Choose several strikes
across relevant expiries, including protective legs when building spreads. This is the most important way to avoid
missing ordinary-activity contracts that are useful to a detector.

Monitored packages need continued marks even when activity stops. Retention is a recency/monitoring service, not a
new directional signal. Label signal requests, monitored legs and retained activity separately from fresh discoveries.

## 3. Expression eligibility is a different filter

High volume/OI does not guarantee executable liquidity. OIC describes liquidity in terms of spread and available size,
and cautions against inferring it from OI or volume alone. [OIC general information](https://www.optionseducation.org/referencelibrary/faq/general-information)

The following are proposed **long-option entry comparison seeds**, not changes to existing execution gates:

| Profile | Preferred / maximum spread as % of midpoint | Maximum quote age at a proposed entry | Activity/OI requirement |
|---|---|---|---|
| Broad ETF 0DTE | 3% / 5% | 2 seconds | No ratio or day-volume floor; fresh executable size required |
| Broad ETF non-0DTE | 5% / 8% | 5 seconds | OI >= 100 is a preference; low/missing OI does not defeat a verified liquid quote |
| Stock 0DTE | 5% / 8% | 2 seconds | Separate expiry-day treatment; no ratio qualifier |
| Stock non-0DTE | 8% / 12% | 10 seconds | OI >= 100 is a preference; use actual quote quality and size |

All entries require finite non-crossed quotes, bid > 0, known contract terms/multiplier, fresh underlying price and
consistent quote/observation times. Equal bid/ask needs a valid current market, not a stale placeholder. A midpoint
minimum of $0.25 can remain a conservative long-option seed, but is not a universal restriction on protective wings.
Evaluate the all-in cost including both fills, fees and adverse slippage; a narrow quoted spread is only one component.
Available size should cover the proposed order at the chosen price, or the record must say size is unverified.

For **discovery**, a missing or wider quote should normally produce QUOTE_REFRESH_NEEDED rather than exclusion.
A 120-300 second chain quote can locate a candidate, but cannot pass the entry-age requirement. If the architecture
cannot provide the required fresh quote, retain an observation and record the missing capability; do not silently
relax the entry rule. Near-expiry sensitivity is why the separate 0DTE treatment matters. [Cboe 0DTE overview](https://www.cboe.com/tradable-products/0dte)

For **spreads**, evaluate the package at executable leg prices and feasible leg sizes with synchronized quotes
(initial skew limits: 1 second for 0DTE, 2 seconds otherwise). Do not require every protective wing to pass the
long-option delta, day-volume, premium or percentage-spread floor. Require positive net credit after costs for credit
structures, valid max loss, structural invalidation placement, and a preregistered risk/return acceptance rule.
Rank feasible packages by target/stop/flat response and cost; “first pair that builds” is not a quality criterion.

## 4. Detector-specific use

| Detector or situation | Discovery and evidence | Expression criteria to compare in RECORD |
|---|---|---|
| O1 / U-SCAN activity | Absolute/relative burst, ratio or large-day route; disclose unknown side and opening intent | Observation first. Do not turn call activity into a long-call direction. If a separate stock thesis exists, use the OS-style expression search |
| OS1 / OS2 directional intraday | Valid stock setup at decision/entry; signal-driven chain search; compare stock-only, RATIO and FLOW20 separately | Compare abs delta .30-.65, DTE 1-45, with 7-21 days as a preferred comparison band rather than an unconditional ranking veto. Preserve nearer-expiry alternatives. Reject breached/consumed setups and evaluate the chosen holding horizon |
| F0DTE | Expiry-day burst or relative burst plus the detector's own stock/flow confirmation and timing rules | Test abs delta .30-.65 for broad ETFs, .35-.65 for stocks; time remaining must cover the planned hold and exit buffer. Research seed: no new entry in final 45 minutes, using actual session close. This is a separate proposed policy, not an automatic broad-scan admission change |
| O3 trend credit spreads | Existing O3 activity/trend contract, or a separately named stock-first experiment; build geometry before ranking | Keep current 7-30 DTE for comparison; short strike outside structural invalidation; protected widths; executable net credit, max loss and horizon outcomes. Call credit is bearish, put credit bullish |
| Reversal / breakout-failure research | A confirmed stock-level pattern and its own invalidation; burst optional context | Signal-driven expressions under the same quote/cost gates. Do not infer a reversal from opposite-type volume or a failed continuation alone |
| Range / neutral research | Defined range evidence and event/volatility context; no mandatory activity burst | Eligible short strikes outside range boundaries with protective wings; price and assess the entire package. No assumption that every quiet day warrants short premium |
| V-TERM / V-SKEW / future relative-volatility trades | Matched expiries/deltas, fresh synchronized quotes and sufficient surface coverage | Bypass burst/day-volume rules for observations. For a trading rule require a forecast-relative IV edge after cost, event/dividend context and the appropriate holding horizon; high IV alone is not rich |
| Sweep / block / accumulation | Print sequence, timestamps, conditions, side coverage and the detector's cluster definition | Chain changes discover candidates but cannot establish a sweep, opening intent or institutional identity. Keep raw, complex and unclassified activity separate |

For a directional-flow experiment, record HIGH/MEDIUM classified-premium coverage, net signed premium and imbalance
separately. A test seed is coverage >= 50%, absolute imbalance >= 20%, and classified premium >= $100k broad ETF
0DTE / $50k broad ETF non-0DTE / $25k stock in the chosen 5-20 minute window. These are proposed evidence thresholds,
not validated replacements for current FLOW20/F0DTE policies. Missing coverage yields UNKNOWN and cannot confirm
direction; it need not veto an independently defined stock-only arm.

The current `options_rest_trades.py` aggregates eligible REST executions as **unclassified**. RB5 can refresh
participation inputs, but cannot use that data to meet bought-flow or FLOW20 confirmation. Do not infer aggressor
side from a later quote or from chain volume changes.

## 5. Caps and ranking

Keep **20 broad ETF 0DTE / 20 broad ETF non-0DTE / 40 stocks** as the fresh-discovery baseline; stock 0DTE shares
the stock pool with an initial ceiling of 12 of its 40 slots. These class reservations prevent SPY/QQQ from starving
stocks. Unused slots may be borrowed after a fair first pass; measure both reserved and borrowed counts.

Inside each pool: prefer current detector needs, valid quotes/refresh feasibility, then class-normalized activity
strength and cost of completing the data fetch. Allocate round-robin by underlying, then side/expiry opportunity,
before filling remaining slots by score. Initial fresh-discovery name limits: broad ETF 8, stock 6; record discarded
candidates and test these caps rather than silently accepting their lost coverage. Reserve 10% of the fresh budget
for relative-only/near-threshold exploration, with a logged deterministic selection rule. Do not force 50/50 call/put
alerts; prevent one side from being excluded before evidence is evaluated.

Do **not** hard-rank every ratio candidate ahead of every large-day candidate. Once both have current activity,
compare their relative activity, suitability and detector relevance. Burst, ratio and large-day reasons overlap;
deduplicate before applying caps. Pair/protective-leg requests count their component contracts, not just one package.

Specify what the number 80 means. In the current RB design, broad discoveries are additional to monitored contracts,
top-ups and retention; **80 broad candidates is not 80 total contracts or 80 HTTP requests**. If 80 is intended as the
total enrichment-contract ceiling, allocate required monitoring/signal requests first, then divide the residual fresh
budget 25% / 25% / 50% between the three pools. For example, 16 reserved contracts leaves fresh budgets 16 / 16 / 32.
If required work exceeds the budget, report an explicit service shortfall; do not silently drop monitoring to satisfy
an activity cap. Bound total requests/pages/retries and latency separately; heavily traded 0DTE first fetches can
consume many pages. Do not change the shared provider ceiling based on this proposal.

## 6. Data and timing safeguards

- Compare equal intervals. For a near-five-minute capture use V5/P5 directly; otherwise record elapsed seconds and
  a labelled five-minute-equivalent rate for discovery only. Do not call a seven-minute cumulative jump five-minute
  evidence. Short/long or incomplete intervals remain a separate group; the opening capture needs its own baseline.
- Day blocks must be dated to the session; OI must identify its reference session. Missing OI disables the ratio
  route only, not independent quote-based expression discovery. Zero OI is not an infinite ratio.
- Chain premium from the difference of cumulative volume times VWAP is an estimate affected by rounding/corrections.
  Use the contract multiplier, sanity-check negative changes and implied interval prices, preserve its basis, and
  do not promote suspect estimates through the premium-only route. Midpoint/last-trade estimates have lower confidence.
- A partial capture, skipped page, missing timestamp or correction is a data status, not zero activity. Never compare
  a partial universe against a complete one as if declining volume were real.
- Record information availability at the decision and actual quote-refresh/entry time separately. No future quote or
  post-cutoff observation may be used to justify a past decision.

## 7. Implementation and validation

At the reviewed working tree (HEAD `7d62f983` plus uncommitted RB work), `options_broad_scan.POLICY` still embeds the
numbers in Python. It has a 500/$250k burst and OI >= 500 ratio route with interval activity, not the user's proposed
three-class thresholds. Add a typed, versioned configuration loader with range checks, immutable effective settings
per window, canonical hash and logged overrides. Reuse an instrument-class registry rather than importing a UI
module into detector logic. Reload at a declared session/window boundary, never midway through one decision.

`STOCK_SIGNAL` is accepted by the selector but is not wired from OS computation. RB5 still feeds **bound contracts
only** into decisions; unbound discoveries are labelled `needs_stream_promotion` because they lack a cutoff mark.
Therefore lowering thresholds alone cannot make those contracts tradable. Prioritize the signal-request connection
and an approved fresh-quote/mark path alongside RB6 promotion, while keeping discovery useful without stream slots.

The first full RECORD day should test operational completeness, quotas and opening load. Do not automatically reset
thresholds after one day or claim it calibrated them. Freeze a version for at least five full sessions covering open,
midday and close and available expiry/event types, then assess a later holdout. Baseline-dependent routes need their
own history minimum; absence of an uptrend/event regime stays an evidence gap. Emergency load adjustments are allowed
as operational changes but create a new version and sample segment.

Compare current policy, the user's three-class proposal and this augmented policy on the same capture ids. Report:
eligible/triggered/selected/fetched/complete/tradable by class, name, side, DTE and time; post-cap volume and premium
coverage with explicit denominators; distinct valid stock setups with an executable expression; missing or rejected
alternatives; request/page costs and p95 latency; repeat selection; and DQ6 cost-adjusted paired outcomes by signal.
Volume coverage is not trade quality. The supplied counts cannot predict the augmented policy's counts without replay.

Regression cases before implementation qualification: stock 0DTE on any expiry day; DIA override and sector ETF tag;
ratio with missing/zero/stale OI; tiny premium-only print; fresh activity after a large morning day total; irregular
interval and VWAP correction; a valid quiet OS expression; an illiquid protective wing rejected at package level;
call/put and underlying starvation; deduped overlapping triggers; multi-page 0DTE budget exhaustion; and unknown REST
side remaining incapable of confirming FLOW20. No production tests were needed for this documentation-only proposal.
