# G106 detector quality and contract-selection review

Review date: November 18, 2026, America/Los_Angeles. Source checkout: `38c890f`.

**Verdict.** The platform has useful evidence, provenance, package-payoff and replay foundations. Its current Advanced detector path needs material changes to discovery, direction and package selection before it can be described as an effective trade-selection system. Increasing the number of alerts or watched contracts alone will not establish an edge.

This is a review and proposed implementation sequence. No production code, policy, service, database or live switch was changed. Deployment statements below are attributed to local session evidence, not a fresh live inspection. Recent code includes changes described as November 19 UTC; that is consistent with the November 18 Pacific review date.

**Evidence and scope**

Reviewed the G106 target design, plan, first-day note, implementation matrix, detector research, relevant evidence entries, OV1 and AL2 designs; the qualification standard, package/strategy evaluation, chain-scanner, O1, credit-spread, CR3, BF1 and Wheel designs; the Advanced loader/adapters, allocation/selection/rotation policies, O1/OS/O3/F0DTE paths, package builders and relevant legacy strategy engine. The November 18 EOD and AL11 decision artifacts were available locally and read.

Primary local documents:

- [Qualification standard](../OPTION_STRATEGY_QUALIFICATION_STANDARD.md).
- [Package and strategy evaluation](../OPTION_PACKAGE_STRUCTURE_AND_STRATEGY_EVALUATION.md).
- [G106 research](G106_DETECTOR_RESEARCH.md), [implementation matrix](G106_IMPLEMENTATION_MATRIX.md), [target design](G106_TARGET_DESIGN.md).
- [November 18 EOD evidence](../../backend/.realtime-canary/v3-supervised-20261102/recovery-20261104/evidence/eod-20261118/EOD_ANALYSIS.md).
- [AL11 decision](../../backend/.realtime-canary/v3-supervised-20261102/recovery-20261104/evidence/al11-20261118/DECISION.md).

The local evidence is descriptive, with small and correlated samples. This review did not recompute the historical raw-data studies, measure current production latency, or run database integration tests. It did execute 390 focused tests and four synthetic checks against current code.

**What the evidence says about the present problem**

The November 18 AL11 artifact reports 384 watched contracts against 21,680 captured contracts: approximately 1.77% by count. Count alone is not the right quality measure, because many chain contracts are unsuitable. More informative: the watched set represented 17.2% of the study's tradable premium proxy and 22.0% of tradable volume. AL11's alternative increased these to 36.7% and 34.1%, while reducing O1-ready legs and their paired coverage. These are retrospective coverage measurements, not demonstrated profitable opportunities.

The EOD artifact reports 16 O1 alerts, all bullish NVDA/MU calls or call verticals, with a mean close return of -18.2% using its mark methodology. The contradiction-only aggressor challenger retained 12 with -17.8%; STRICT retained one. It also reports zero OS v2 confirmations and zero F0DTE triggers. This is evidence of a poorly matched signal population on that session, not proof that every gate should be loosened.

The earlier five-session study found only 31.2% of retained premium had HIGH/MEDIUM classified direction. Its promising flow-confirmed stock results did not consistently hold on November 18. Do not promote a universal aggressor or gamma filter from the earlier sample.

**Findings, in implementation priority order**

| Priority | Finding | Consequence | Recommended change |
|---|---|---|---|
| P1 | Broad chains are captured, but Advanced O1/OS/O3 packages still depend heavily on watched contracts and retained flow. | Most eligible strikes never reach a model-specific package comparison. | Add chain-based candidate generation and bounded REST quote/trade enrichment; make streaming a model-specific evidence requirement. |
| P1 | Advanced O1 selection is participation-first without a required stock thesis; aggressor checks are optional and incomplete. | Activity can become a bullish call package during a persistent decline. | Separate activity observations from independently confirmed directional opportunities. |
| P1 | OS chooses a contract before packageability; O3 caps candidates before structural/trend qualification. | Valid lower-ranked alternatives are lost. | Qualify then rank, or refill a bounded shortlist until successful candidates or the work budget are exhausted. |
| P1 | Debit vertical selection is first-fit, midpoint-based and does not test the intended holding-horizon target. | A mathematically bounded spread can still be a poor expression of the signal. | Compare complete packages at conservative prices and the actual target, stop and time horizon. |
| P1 | Classified coverage and meaningful net flow are not mandatory in the available flow challengers. | Tiny or unrepresentative classified flow can produce a strong-sounding label. | Separate confidence, coverage, amount and imbalance; calibrate them prospectively. |
| P2 | Fixed DTE exclusions, call-priority allocation and incomplete same-day coverage constrain recall. | Entire useful maturity/side groups can be absent. | Version the flow policy and use strategy-role coverage with complete leg groups. |
| P2 | Expiry payoff, scan freshness and research confidence are sometimes treated as sufficient trade-quality evidence. | Priceable candidates can look more actionable than their evidence supports. | Introduce explicit discovery, thesis, package, quote and research states. |
| P2 | Strategy documents describe several different runtimes and dates as current. | Readers can mistake legacy capabilities or RECORD experiments for live Advanced behavior. | Publish a generated capability and effective-policy matrix per runtime. |

**1. Discovery and streaming are too tightly coupled**

Source: `backend/realtime/advanced_options_native_loader.py:941`, `advanced_options_os_participation.py:414`, `advanced_options_o3_inputs.py:132`, `advanced_options_slot_rotation.py:1`.

O1 loads retained profile events from a ten-minute window. OS v2 derives contract candidates from recent retained prints. O3 enumerates adjacent watched strikes. Neither a broad-chain screen nor AL10 RECORD makes all captured contracts available to these package paths. AL10 ON currently behaves as RECORD with an unavailable-reserve fault; it does not perform rotation.

G106's principle of broad discovery is sound. The requirement that every tradable candidate need streamed trade evidence is too broad: an OS stock signal can be expressed through a liquid, freshly quoted option even when that option did not print a large block. Conversely, a sweep claim really does require appropriately timestamped trade/quote evidence.

Use a versioned information-set contract for each detector:

- Stock-led directional: completed stock setup + current chain + coherent package quotes; classified flow is optional corroboration unless the specific research arm requires it.
- Flow-led: actual trade/quote sequence, classification coverage and stock context; snapshots alone cannot certify a sweep or buyer intent.
- Credit/range: independent directional/range thesis + suitable strikes, volatility/event context and coherent quotes; unusual volume is a separate hypothesis.
- Surface/term/skew: coherent chain surface and dated history; no universal large-print prerequisite.

G106 evidence already records successful REST trades and quotes reads for non-streamed contracts. Build on that capability through the existing request ledger, pagination and time budgets; do not assume unlimited throughput. Preserve event time, receipt time, corrections, conditions and quote-before-trade matching. Do not combine newly fetched quotes with an earlier historical decision as if they were known then.

**2. O1 measures activity more directly than trade direction**

Source: `backend/realtime/detector_adapters.py:186`, `advanced_options_native_adapters.py:522`, `advanced_options_o1_gates.py:389`, `backend/options/dual_origin.py:150`.

The Advanced executor calls the participation detector, then optional floor/DTE/aggressor gates, and selects when the finding is DETECTED and a package exists. It does not invoke the legacy canonical-stock-trend qualification as a mandatory part of this selection. An attached stock/regime context record is not a required directional thesis.

Volume divided by prior OI identifies turnover, with substantial denominator and moneyness effects. It cannot establish who opened a position or whether a call is a bullish purchase. OIC similarly explains that open interest is not intrinsically bullish/bearish and depends on opening/closing transactions: [OIC FAQ](https://www.optionseducation.org/referencelibrary/faq/general-information).

Recommended separate identities:

- `O1_ACTIVITY`: unusual activity, potentially over the full eligible chain; direction UNKNOWN unless supported by the declared information set.
- `O1_FLOW_DIRECTIONAL`: reliable recent net aggressor evidence plus a compatible stock setup, with conflict/unknown states.
- `O1_STOCK_CONFIRMED`: activity context plus an independently defined stock continuation or reversal thesis.

Treat sold-call and sold-put classifications as evidence about likely aggressor side, not automatic instructions to sell those contracts or proof of unhedged investor intent. Keep complex prints separate.

For activity normalization, replace universal ratio ranking with a candidate research feature such as incremental volume divided by the historical median for the same time-of-day, underlying, side, DTE and delta/moneyness bucket. Apply sample floors and hierarchical fallback. Record the ratio to OI as context. A same-session average is causal but does not remove intraday seasonality. End-of-day H1 snapshots cannot supply historical intraday baselines; H2 or equivalent per-window history is required.

O1 episodes at current HEAD improve repetition control. They do not validate direction or repair contract coverage. Their fixed 1.5% invalidation and session-wide suppression should eventually be compared with setup-specific invalidation and new-setup rearming, without retuning from the same small sample.

**3. Two missed-candidate mechanisms reproduced**

OS v2: `backend/realtime/advanced_options_os_participation.py:414` picks the highest ratio; `packageable(...)` is applied only to that winner. The FLOW20 branch similarly picks by ask premium before packageability. The loader does not refill the choice (`advanced_options_native_loader.py:1811`).

Synthetic result: two floor-passing puts, ratios 10 and 6; the ratio-10 contract is unmarked and the ratio-6 contract is packageable. The function confirms the unmarked contract and returns `packageable=False`. The usable alternative is missed. This is reproduced behavior of the optional v2 path, not a claim that v2 was live ON.

Fix: retain confirmation evidence independently from the expression contract. Filter expression candidates by quote/package eligibility, score the viable set, and store why each alternative lost. Keep the strongest confirming activity even when another contract is the better trade vehicle.

O3: `backend/realtime/advanced_options_o3_inputs.py:244` retains two candidates per name by credit/width. `advanced_options_o3_producer.py:403` subsequently checks activity, valuation, trend and structural invalidation. A failed initial candidate is not replaced from the pruned set.

Synthetic result: SPY put strikes 585/588/591/594/597; increasing credits cause 597/594 and 594/591 to occupy both slots. With structural invalidation at 593, both selected short strikes fail the existing structural condition, while two discarded pairs satisfy it. This demonstrates starvation at the structural stage, not that the discarded pairs pass every downstream condition.

Fix: apply inexpensive geometry and direction checks before the cap, retain a bounded oversample per side/expiry, and refill after expensive failures. Preserve a separate computation budget. Also, credit/width and return-on-risk are monotonic transforms for these spreads: they are not independent quality factors.

**4. Confidence checks need more than a side label**

Source: `backend/realtime/advanced_options_o1_gates.py:389`, `advanced_options_os_participation.py:114`, `:341`.

Two synthetic checks against current functions:

| Input | Actual result | Limitation |
|---|---|---|
| O1: $25,000 ask premium, $0 bid, $2,475,000 inside-spread premium | `BOUGHT`, no rejection reasons | Only 1% of retained premium is classified; the remainder does not corroborate direction. |
| FLOW20 defaults: $100,001 bullish, $100,000 bearish, $1,000,000 total | `confirmed=True`; rounded displayed imbalance 0.0 | Minimum net/imbalance/classified thresholds default to zero; a $1 difference is sufficient. |

The defaults support exploratory recording. They are not a calibrated production confirmation rule. Require nontrivial net amount, imbalance and classified coverage for a strong flow-confirmation claim, with thresholds conditioned on the instrument and lane. Preserve UNKNOWN when insufficient. Avoid treating absence of classified evidence as bearish or bullish.

Use recent rolling windows for entry direction, alongside session totals for context. O1 currently accumulates session prints through the event; that can remain dominated by morning flow after a reversal. Compute shared aggregates from all eligible streamed trades, rather than only retained large-profile prints. Otherwise confidence remains conditional on a heavily selected sample. Historical REST can extend coverage for shortlisted non-streamed contracts, with its own measured completeness.

**5. Package selection needs the actual trade thesis**

Source: `backend/realtime/advanced_options_o1_debit_vertical.py:218`, `:252`; `backend/options/policies/o1_debit_vertical_v1.json`; `backend/realtime/advanced_options_mark_producer.py:45`.

The current debit builder fixes the long leg to the event contract, tries nearest further-OTM watched strikes, and returns the first satisfying width/liquidity/expiry reward-risk. The policy explicitly omits legacy long-delta and expected-move constraints. Its prices are cutoff midpoints and its exit is session close. Thus it does not optimize the option expression or demonstrate that expiry maximum profit is reachable during the actual hold.

The EOD report attributes 63% of vertical rejections to an unmarked long leg and 27% to no further-OTM watched contract. The common mark rule is one second. The current 5/15-second tolerance experiment is RECORD-only: count recovery alone is insufficient to promote it.

Recommended sequence:

1. Freeze the setup's direction, invalidation, target, expected horizon and entry deadline.
2. Enumerate suitable expirations and liquid strikes from the chain, retaining multiple expression alternatives. If O1 requires exact activity-leg binding, retain that arm and test a separately identified alternative-expression arm.
3. Build complete packages, including partner legs outside the watched set through quote enrichment.
4. Reject incoherent quotes, unsupported contract terms, unusable size, excessive spread cost, event conflicts and impossible economics.
5. Reprice at target, invalidation and time exit under IV scenarios; compare net outcomes and downside, not just expiration maximum profit/loss.
6. Rank successful packages; store rejected alternatives and reasons. Return no suitable expression when appropriate.

Conservative entry estimates: debit = sum of bought-leg asks minus sold-leg bids; credit = sold-leg bids minus bought-leg asks, with ratios/multipliers and declared costs. These are quote-based estimates, not promised fills. Preserve midpoint marks as valuation context. Bound each leg's age, cross-leg timestamp skew and spot movement through the decision-to-display interval. A quote fresh at cutoff may no longer support entry when the alert is delivered.

Illustration only: at spot 100 with a bullish target 104 in 60 minutes, buying a 100 call at 2.40 and selling a 104 call at 0.90 costs 1.50, or $150 for standard 100-share contracts. The expiry maximum profit is $250. With seven days left at the 60-minute target, the spread need not be worth $4. Revalue at that horizon instead of treating the expiry payoff as the intraday target return. Options retain time value before expiration: [OIC pricing](https://www.optionseducation.org/optionsoverview/options-pricing).

**6. Allocation should serve strategies, not perpetuate O1's current bias**

Source: `advanced_options_activity_momentum_c6.py:4995`; `advanced_options_slot_selection.py`; `advanced_options_stock_same_day.py`; `advanced_options_same_day_admission.py`; `realtime/policies/advanced_options_flow_v1.json`.

The default V4 path has call priority. AL8 supplies a side-balanced alternative behind a switch. Flow-v1 explicitly excludes 3-4 DTE; selecting those contracts alone cannot make that lane process them. The same-day allocation and admission fixes now exist in code, so these should be treated as rollout/validation items rather than newly missing implementations.

Use per-name minimum usable call/put coverage, expiry diversity and complete strategy groups, then redistribute remaining slots by marginal coverage. Balanced opportunity coverage does not mean forcing equal bullish/bearish alert counts or subscribing to poor quotes just to fill a quota.

The AL11 decision correctly followed its frozen acceptance gate. However, its gate counts partners for O1-ready legs, which rewards preservation of the ratio mechanism already under question. A new experiment should jointly evaluate usable expression coverage for OS, O1, O3 and 0DTE, qualified package recall, and forward outcomes. Keep the old gate intact for the old experiment; preregister a new one rather than retroactively declaring the failed version passed. V3 protection of predicted O1-ready legs/partners is already implemented, not yet proof of improved trade quality.

Do not enable burst-driven rotation on the current evidence. The November 18 report says 4 of 5 AL10 promotion criteria failed. Short bursts often end before promotion warms up. Use broad-chain observations and on-demand enrichment first; reserve rotation for durable, prospectively supported opportunities.

At 50 names, 24 contracts each would require 1,200 slots, above both the current 900 effective project budget and the stated 1,000 provider quote limit. Make allocation scale to measured capacity and shared complete groups. Additional processing shards do not increase subscription allowance.

**Detector-specific direction**

These are design and research recommendations. Numerical ranges marked as seeds are not calibrated profitable thresholds.

| Detector/family | Thesis and broad scan | Strike/package selection | Main change or qualification requirement |
|---|---|---|---|
| O1 activity | All in-scope chain contracts with reliable activity; normalize by time/DTE/moneyness. | Observations first; directional arm can compare liquid 1-45 DTE long options/debit spreads. | Retain OI ratio as a feature, separate aggressor inference and stock thesis, and measure exact-package outcomes. |
| OS1 breakout | Scan the liquid chain after a completed underlying break. Existing rule is a crossing of prior close +/-0.5 ATR, not every support/resistance breakout. | Intraday/swing lanes separately; compare calls/puts and debit spreads near the setup's target and horizon. | Remove mandatory unusual activity from a separately versioned stock-only arm; test flow as incremental confirmation. Do not wait for the chosen strike's next large retained print. |
| OS2 continuation | Existing directional pullback/resumption outside the prior-close band; keep a live setup through its validity. | Multiple expiries and moderate-delta long legs, with partner strikes near a justified target. | Recheck invalidation/extension at entry; fix packageability fallback; compare stock-only, ratio and FLOW20 arms. |
| Reversal lane | Explicit rejection/reclaim at a prior-day, opening-range or other declared level, with completed-bar invalidation. | Liquid long option or debit spread matching the nearer target/time horizon. | New detector identity; a failed OS trend setup is not automatically a reversal. |
| O3 credit | Existing 7-30 DTE lane is directional credit, not a neutral detector. Search chain strikes beyond structural invalidation. | Both sides as permitted by thesis; multiple widths, adequate credit after costs, complete quote/assignment evidence. | Fix pre-qualification pruning; compare current options-first 3x-OI arm with a separate stock-first CR2 arm. Do not silently remove O3's defining trigger. |
| CR3 condor | Positive evidence for a bounded range plus event/volatility context. | Same-expiry short strikes beyond both range boundaries, bounded wings, coherent four-leg quotes. | Reuse CR3 design; absence of trend is not evidence of a stable range. Keep it separate from O3. |
| BF1 butterfly | A specific target distribution and time window. | Center near justified target, test several widths and net debit; assess target-miss loss. | Use BF1 design; an OI wall or attractive maximum payoff is not a pin forecast. |
| F0DTE | All listed same-day eligible stocks/ETFs for discovery; actual current trades for flow evidence. | Existing 0.20-0.60 absolute-delta seed, fresh narrow quotes, intraday management and expiry cutoff. | Complete same-day coverage; use time-of-day baselines, confidence coverage and a separately tested stock-confirmed arm. Preserve current thresholds pending broader evidence. |
| F-SWEEP / F-BLOCK | Timestamped multi-exchange clusters / large classified prints. | Classify the event first; choose a liquid expression separately if the detector supports one. | Existing flow profiles are not independent qualified trading detectors. Account for duplicate/corrected prints and complex-trade exclusions. |
| F-ACCUM | Repeated directional participation across non-overlapping windows. | Swing expiry suited to the expected duration; compare long premium with debit spreads. | Do not count overlapping windows of the same trades as repeated independent buying. Next-day OI is subsequent context. |
| O2 smile | Dense coherent expiry/type chain, sufficient strikes and bid/ask IV uncertainty. | Surface observation first; relative-value package only after residual exceeds costs and persists. | Advanced loader explicitly reports MODEL_NOT_ACCEPTED. Current shared fitter is unweighted quadratic log-moneyness with MAD residuals; validate robust/weighted, leave-one-out fits and no-arbitrage constraints. |
| V-TERM / V-SKEW | Matched constant maturities/deltas, historical distribution, event-aware surface. | Observation; calendars/skew trades need separate package and risk contracts. | V-TERM already records 7d/30d >1.3. Exclude unavailable/extrapolated evidence from strong claims; distinguish event premium from unusual mispricing. |
| V-RICH / V-CHEAP | Implied variance versus a horizon-matched realized-volatility forecast with uncertainty. | Credit/debit/volatility structure according to thesis and costs. | Historical volatility or low/high IV rank alone is not a forecast edge. Twenty sessions may bootstrap a baseline, not robust strategy acceptance. |
| P-WALL / GEX / DEX / regime | Broad chain, complete coverage, stable levels and explicit positioning assumptions. | Context for target/risk research; not standalone entry direction. | Keep sign conventions and dealer-position assumptions explicit. Use hysteresis for unstable walls. OI plus today's volume is not actual updated positioning. |
| P-OICHG | Compare dated settlement OI across sessions, including roll/expiry effects. | Corroboration for an existing swing hypothesis. | Never use next-day OI to confirm an earlier entry retrospectively; it does not identify which specific print opened. |
| E-EARN | Known event calendar, expected move and event-matched history. | Structure and expiry explicitly before/after event; scenario IV crush and gaps. | Separate event risk from normal trend/volatility cells. Calendar coverage UNKNOWN must remain visible. |
| I-WHEEL | Stock/capital-first cash-secured-put suitability. | Acceptable ownership price, collateral and assignment economics; separate covered-call inventory phase. | Current engine effectively admits 22-30 DTE because entry must exceed its 21-DTE exit. High-IV ranking is not a full Wheel lifecycle; follow the existing Wheel design. |

A starting directional expression search can reuse the legacy long-premium 0.30-0.60 delta band and debit-long 0.45-0.70 band as separate research seeds. Avoid applying the AL9 0.25-0.70 filter universally: it can remove lower-delta credit shorts or protective wings. Likewise, an income strategy's wing need not meet the long option's activity threshold. Use role-specific eligibility, while retaining adequate executable liquidity for every leg.

F0DTE deserves two additional engineering follow-ups: its current evidence contract requires at least one retained flow event in the cohort, despite calculating its own journal evidence; and its default maximum window delay is 360 seconds. Give the detector its own evidence identity and report/revalidate current entry quotes when the alert arrives. Five-minute detection plus processing delay is material for a short-lived same-day signal. No claim of low-latency sweep detection should be made from this cadence.

**Proposed broad-scan and selection contract**

1. Capture complete, paginated chains within declared expiry/strike bounds. Store per-name capture completeness and market/receipt times. Never treat a failed or partial capture as evidence of no opportunities. Massive's endpoint supplies quotes, trades, IV/Greeks and OI, with up to 250 rows per page and `next_url`: [provider documentation](https://massive.com/docs/rest/options/snapshots/option-chain-snapshot).
2. Compute shared per-contract and per-underlying features once per capture: incremental volume, spread/size/freshness, DTE/delta, event distance, IV surface and dated OI. Label volume-change times midpoint as a premium proxy, not actual traded notional. IV and delta-adjusted price residuals derived from the same midpoint are not independent confirmations.
3. Run detector-specific cheap candidate screens over the full captured set. Stock-led models should search when their underlying setup changes; flow models also use continuous streamed features. Persist candidates and rejection reason counts before expensive enrichment.
4. Hydrate a bounded, diverse shortlist through recent trades/quotes only where the detector requires them. Use multiple sides/expiries and complete leg groups, with a refill budget for failures. Reuse reads across models. Budget by pages, bytes, elapsed time and unique contracts, not merely API call count.
5. Construct and assess exact packages under the setup's horizon. Keep signal quality, data confidence, liquidity, and package economics as separate fields. A scalar score must not compensate for a broken quote or invalid thesis.
6. Publish an understandable opportunity episode with best expression and alternatives. Deduplicate correlated alerts without discarding research evidence or forcing every ticker to produce an alert.

Suggested evidence record:

```text
detector_id/version; effective_policy_hash; setup_id; direction/range
signal_market_time; available_at; cutoff; decision_at; valid_until
universe/capture_ids; source membership; completeness; flow coverage
target; invalidation; holding_horizon; event context
candidate contracts; quote ages/sizes; role-specific rejection reasons
ordered package legs; conservative entry; midpoint valuation
target/stop/time-exit scenarios; spread/fees/slippage assumptions
rank components; selected alternative; unavailable/observational reasons
outcome cell; exact control; receipt/price coverage
```

The broad scan should retain the existing bounded 0-60 DTE scope initially. Extend selected tenor/strike coverage only where a detector needs it: for example the A2 matrix notes a 60-day constant tenor can be missing because no expiry brackets it, and a fixed +/-20% strike range can miss high-IV 25-delta contracts. Targeted expansion is more useful than indiscriminate full-history/LEAP subscriptions.

**How to measure improvement**

Keep the qualification standard. It correctly separates detector validity, structure selection and portfolio viability. Preserve exact structures, costs, controls, independent periods, multiple-testing correction and untouched forward confirmation. Its current measurability floor is 100 paired priced events and 40 independent non-overlapping periods; 20 sessions or a handful of winning alerts do not supersede that contract.

Measure the funnel per detector, name, side, DTE and session:

```text
captured -> data-eligible -> thesis-qualified -> expression candidates
-> quote-enriched -> package-qualified -> published episodes -> priced outcomes
```

Record unavailable separately from rejected and legitimately zero. Report counts and conditional conversion rates; quote-age/latency distributions; qualified package recall against a complete offline chain replay where available; incremental discoveries outside the watched set; and reasons for missed packages. Across unstreamed contracts, a snapshot cannot reconstruct true sweep recall, so report observability limits rather than inventing a denominator.

Evaluate predictive quality using exact-package net returns, adverse/favorable excursion, tail losses, calibration, cost sensitivity and same-structure controls. Cluster by session and setup; several NVDA contracts from one episode are not independent successes/failures. Evaluate incremental flow value after conditioning on the stock signal. Preserve missing outcomes, worthless contracts and rejected-candidate counterfactuals. Freeze each challenger before the forward evaluation.

Also measure compute efficiency: p50/p95/p99 capture-to-decision and decision-to-display latency, per-stage CPU/time, pages and bytes, requests per useful package, and warmup loss. A larger universe with stale alerts is not a coverage win.

**Changes to the documents and rollout order**

The qualification, CR3, BF1 and Wheel documents are substantively stronger than the short G106 detector descriptions: they specify independent theses and complete structures. Preserve them. Reconcile the following before treating G106 as an implementation specification:

- Tag historical 72-contract, 9-name and early 8-contract budgets as historical; keep the latest evidence separate from unverified runtime state.
- Explicitly distinguish legacy strategy/research generation from Advanced detector wiring. A registry entry or payoff constructor is not a deployed detector.
- Replace the universal streamed-evidence rule with per-detector information requirements and explicit evidence grades.
- Separate LIVE/RECORD/OFF and engineering readiness from statistically qualified selection value.
- Replace the mandatory promotion-pool roadmap with a measured branch: full-chain observation/enrichment first, rotation only after demonstrated persistence and useful lead time.
- Resolve contradictory alert cap/fairness language, distinguishing capture limits, work budgets, presentation limits and episode deduplication.
- Generate effective policy values, hashes, source precedence and owning service from code/configuration. The legacy JSON, Python policy objects and environment overrides currently require careful cross-reading.

Recommended implementation order:

| Stage | Deliverable | Acceptance evidence |
|---|---|---|
| A | Refillable OS/O3 selection, per-stage rejection funnel, capability/policy matrix | Synthetic starvation cases fixed; deterministic bounded work; original unchanged path available for comparison. |
| B | Strategy-aware chain expression selection and coherent quote enrichment | More usable packages beyond watched contracts at measured latency/cost; no fabricated flow or stale-price claims. |
| C | O1 activity/direction split; stock-only versus flow-confirmed OS research arms; shared recent flow features | Adequate classified coverage, meaningful flow amounts, distinct policy identities and prospective counterfactuals. |
| D | Target/horizon package optimizer; mark-tolerance and complete-group allocation experiments | Net package improvement versus same-thesis naive expressions, quote-cost and missed-candidate accounting. |
| E | Reversal and stock-first credit, then range/volatility/event families | Separate qualification cells; qualified out-of-sample value, rather than a higher alert count. |

Keep current AL7/FLOW20 and AL10 uncertainty explicit. Reuse the AL8/AL11 v3, same-day admission, OS vertical, mark-tolerance and episode code already built; do not rebuild these as if absent. Their existence is not evidence to enable them automatically.

**Validation performed**

Executed from `backend` using its `.venv/Scripts/python.exe`:

```text
python -m pytest tests/realtime/test_os_participation.py
  tests/realtime/test_o3_inputs_candidates_nov12.py tests/realtime/test_o3_producer_nov13.py
  tests/realtime/test_o1_debit_vertical.py tests/realtime/test_o1_gates.py
  tests/realtime/test_o1_aggressor_policy_v2.py tests/realtime/test_o1_episodes.py
  tests/realtime/test_f0dte.py tests/realtime/test_options_slot_selection_al11_v3.py -q
260 passed

python -m pytest tests/options/test_strategy_engine.py tests/options/test_stock_bar_detection.py
  tests/realtime/test_o1dv_mark_tolerance.py tests/realtime/test_options_same_day_admission_g106.py
  tests/realtime/test_options_slot_side_balance_al8.py -q
130 passed
```

Each command above is shown wrapped for readability; invoke on one line. Existing Pydantic protected-namespace warnings were emitted. Tests establish mechanical behavior, not predictive performance.

The companion [read-only synthetic reproducer](G106_DETECTOR_QUALITY_REPRO_20261118.py) demonstrates the OS fallback, O3 pruning, O1 coverage and FLOW20-default findings without a provider, database or service connection. Run it with the backend virtual environment. These checks intentionally describe current behavior; they are evidence for this review, not acceptance tests for the proposed fix.
