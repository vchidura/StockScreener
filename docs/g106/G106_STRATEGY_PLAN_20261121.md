# Options strategy plan: cover market conditions, then attach trading styles (Nov 21 2026)

Follows [`G106_STRATEGY_REVIEW_20261121.md`](G106_STRATEGY_REVIEW_20261121.md) (both reviews, final position at its
top) and [`G106_DETECTOR_MANUAL_20261121.md`](G106_DETECTOR_MANUAL_20261121.md). Strategy family names and the
capability ladder come from [`OPTION_PACKAGE_STRUCTURE_AND_STRATEGY_EVALUATION.md`](../OPTION_PACKAGE_STRUCTURE_AND_STRATEGY_EVALUATION.md);
the trading styles come from [`ADVANCED_OPTIONS_FLOW_POLICY.md`](../ADVANCED_OPTIONS_FLOW_POLICY.md).
Rows here are SP1-SP10. They add to the G106 matrix; they do not replace DQ1-DQ6 or the Nov 23 package (r158b).

## 1. Aim

1. **Several strategies, each for a stated market condition.** An alert says which condition it was made for.
2. **Each alert carries a fixed description** (section 4): condition, strategy family, structure, risk, holding time,
   evidence level.
3. **Later, trading styles are attached to that description.** A user with a given risk appetite sees the alerts
   that fit it. The style layer chooses among alerts; it does not change a detector.

Point 3 is only as good as points 1 and 2. Today the alerts do not yet carry the description, and no lane has
evidence in more than one market phase. The plan fixes those first.

## 2. Rules for all rows

| Rule | Meaning |
|---|---|
| Four separate questions | (a) Is the stock signal right? (b) Does option activity add anything? (c) Which contract or spread expresses it best? (d) When to exit? Each is measured on its own |
| One change per comparison | Do not change the confirmation and the contract universe in the same comparison |
| Three clocks | Entry validity (`valid_until`), holding time, and option expiry are different values and are recorded separately |
| No alert is a valid result | A condition without a qualified strategy stays empty. No lane is added only to fill a cell |
| Context is recorded first | Stock and market direction are recorded on the alert and tested. They become a gate only if they improve results |
| Offline, then RECORD, then ON | As the matrix already requires. Nothing here changes a Monday mode |
| Equal counts are not the goal | Calls and puts do not need the same number of alerts. Each side must be able to produce a candidate when its condition holds |

## 3. Coverage map: condition by strategy

State today. "Family" is the name in the strategy evaluation document.

| Condition at the decision | Strategy family | Structure | Lane | State | Row |
|---|---|---|---|---|---|
| Stock breaks out with the trend, up or down | Directional long premium | Long call / put | OS1, OS2 | ON; stock rule not validated over history | SP1, SP3, SP4 |
| Same | Directional debit spread | Call / put debit vertical | OS debit vertical | RECORD | SP3, SP4 |
| Stock in a trend, sell away from it | Defined-risk income (directional) | Put / call credit vertical | O3 | ON, no alert yet; holding policy not chosen | SP2, SP5 |
| Short burst of bought flow, same day | Zero-DTE gamma candidate | Long 0DTE call / put | F0DTE | ON; no value shown or disproved | SP6 |
| Unusual contract activity | Activity observation | none (observation) | O1, U-SCAN | O1 ON as alerts; should be read as observation | SP2, SP7 |
| Turn at a level | (reversal, planned QR12) | not chosen | none | **No alert** | SP9 |
| Sideways range | Defined-risk range | Iron condor / butterfly (CR3, BF1) | none | **No alert** | SP9 |
| Volatility dear or cheap against forecast | Volatility relative value (V-RICH, V-CHEAP) | not chosen | V-TERM, V-SKEW observe only | **No alert** | SP9 |
| Willing to own the stock | Income wheel | Cash-secured put | none (I-WHEEL planned) | **No alert** | SP9 |
| Earnings | Event (E-EARN planned) | not chosen | none | **No alert** | SP9 |

## 4. The alert description (what a trading style will read)

Recorded on every alert of every lane. Fields marked * exist today on at least one lane.

| Field | Values | Why a style needs it |
|---|---|---|
| Strategy family * | the names in section 3 | The idea being traded |
| Structure * | long call / put, debit vertical, credit vertical, condor, ... | Shape of profit and loss |
| Premium side | debit or credit | Paying or collecting |
| Maximum loss, capital at risk * | amount per contract or spread | Position size |
| Reward to risk | target against stop, or credit against width | Payoff |
| Entry validity | time until the signal may no longer be entered * | Clock 1 |
| Planned holding time | minutes, session, or days | Clock 2 |
| Days to expiry * | 0, 1-7, 7-30, ... | Clock 3 |
| Exit rule | stock stop / target, option stop / target, time exit | Whether the trade is managed |
| Stock direction at the decision | with / against / flat (VWAP gap, 30-minute momentum) | With or against the stock |
| Market direction at the decision | SPY and QQQ, same measure | With or against the market |
| Session type so far | gap up / gap down / flat open; trend / range since the open | Condition label |
| Volatility state | regime label, term structure, IV against HV30 | Buy or sell premium context |
| Evidence level | OBSERVATION / INDICATIVE / QUOTE_PAPER / EXECUTION | How far the strategy is proven |

**Style mapping (later, SP10).** The styles already exist: the "Objective/style" table in
[`ADVANCED_OPTIONS_FLOW_POLICY.md`](../ADVANCED_OPTIONS_FLOW_POLICY.md) (Investor objectives and research basis). Its
rule is kept: **the objective and the risk are separate tags; investors are not ranked on one cautious-to-aggressive
score.** A defined maximum loss can still be the whole premium. Where each style stands today:

| Objective / style (flow policy) | Structures | Lane that can feed it today | State |
|---|---|---|---|
| Protect an existing holding | Protective put, collar | none | No alert; needs the user's holdings, future package |
| Income / willing stock ownership | Cash-secured put, covered call | none (I-WHEEL planned) | No alert |
| Defined-risk income / range | Credit verticals, iron condor, butterfly | O3 (directional credit only) | ON, no alert yet; range structures not built |
| Directional swing / position | Long calls / puts, debit verticals | OS1 / OS2, OS debit vertical | ON / RECORD; **same-day exit only, so "swing / position" is not yet served** (SP4) |
| Volatility / event research | Smile distortion; later straddles, calendars | V-TERM, V-SKEW (observations) | Observation only |
| Aggressive short-horizon momentum | 0DTE or short-dated long premium | F0DTE | ON; value not shown (SP6) |
| Activity context across styles | Blocks, sweeps, accumulation, volume/OI | O1, U-SCAN | Observation; O1 alerts should be read as this |

Risk tags, separate from the objective, come from the fields above: premium side, maximum loss, days to expiry,
managed exit or not, with or against the stock and the market, evidence level.

## 5. Work rows, in order

| Row | What | Answers | Where it runs | Needs a deploy | Depends on |
|---|---|---|---|---|---|
| **SP1** | **Validate the OS1 / OS2 stock rule over history.** 16 names, 5-minute bars Jun 8 - Nov 20 2026 (about 117 sessions; daily bars from Aug 2025 for ATR). OS1 and OS2 apart, bullish and bearish apart. Entry at the next bar's open. Record: target before stop, stop before target, neither by the close, signed return at +30 / +60 minutes and the close, largest move for and against. Split by: overnight gap class, the stock's day class (UP / DOWN / RANGE as in the Nov 17 research), SPY direction at the decision. If stop and target fall in one bar, mark it ambiguous | Is the stock signal right, in rising and falling conditions (review points 2, 6) | Offline, from one read-only export | No | - |
| **SP2** | **Count every selection stage by side.** For O1, OS and O3, per session: full chain, after the floor, after the ratio, in the watched set, after each gate, packaged, alerted - calls and puts apart (O3: bullish and bearish spreads apart). Stored captures Nov 10-20 first | Where the call/put imbalance arises (point 1); why O3 has no alert (point 4) | Offline; later one RECORD line beside the lane funnel (QR5) | Later, RECORD | - |
| **SP3** | **Paired confirmation and contract comparison on the same OS signals.** Step A: no confirmation / RATIO / FLOW20, same contract selector. Step B: watched set / chain catalog (DQ2, DQ3), same confirmation. Paired by DQ6b signal id, grouped by name and day. Also count skipped signals and missing quotes. FLOW20 unknown is not bearish | Does option activity add to the stock signal; which universe (point 2) | Offline on Nov 16-20; then the RECORD arms already built | No new one beyond DQ2 / DQ3 | SP1 for the signal list |
| **SP4** | **OS exit policy.** Write down before testing: stock stop and target, a maximum holding time from the actual entry, the session-close cap. Build the first-touch path replay offline (DQ6 prices fixed points only). Compare each chosen contract with a simple liquid contract in a fixed delta band | When to exit; whether selection beats a plain choice (points 2, 4) | Offline | No, until a policy is chosen | SP1, SP3 |
| **SP5** | **O3 holding policy.** Two separate experiments: same-day directional credit, and multi-day credit (take profit at 50% of the credit, stop at 2x, exit at 3 days to expiry - needs positions kept across sessions, overnight gaps, events and assignment handled). O3 outcomes are labelled with the policy they were measured under. DQ5 geometry goes on as planned | What O3 is meant to be (point 4) | Offline | No | SP2 for the funnel; **the user chooses which version becomes the product** |
| **SP6** | **F0DTE against baselines.** At each alert time: the alerted contract, a matched liquid 0DTE contract at similar delta, and the stock-only direction. Calls and puts apart, stock and index apart, with and against the 5-minute trend. Missing results stay missing | Does the flow signal add anything (point 5) | Offline on Nov 18-20 and each new session | No | - |
| **SP7** | **O1 as observation.** Keep the direction gate in RECORD under its section-10 conditions. Time-of-day activity baseline (QR10) by side when 5 sessions of chain copies exist. O1 lines carry family "activity observation" in the description | Point 3 | Offline, then RECORD | With SP8 | Chain copies (H2) |
| **SP8** | **Record the alert description on every lane** (section 4): stock and market direction at the decision, session type, the three clocks, premium side, exit rule, evidence level. Record fields only; no gate | The base for styles; with-tape against against-tape per lane | Build, RECORD in the package after r158b | Yes | - |
| **SP9** | **New conditions, only with a rule.** Reversal (QR12), range (CR3 / BF1), volatility value (V-RICH / V-CHEAP), wheel, earnings. Each needs a written hypothesis, an entry and exit rule and a prospective comparison before any alert. Observation first | Point 7 | Design, then offline | Later | SP1-SP6 results; SP8 fields |
| **SP10** | **Trading-style layer.** Each alert gets one objective tag (the seven styles of the flow policy) and its risk tags, applied when alerts are read (API and portal filter). No detector change | The aim (section 1, point 3) | Design now; build after SP8 | Yes (API, frontend batch) | SP8; the user's choice of which tags to show |

Small code items, with the next package that touches the file: direction that cannot be read becomes "unknown"
instead of bullish (`advanced_options_projection.py:1533`, `advanced_options_o1_episodes.py:484`) after counting how
often it happens in emitted packages; the v1 bearish target check; term-structure labels 1.0 "inverted" and 1.3
"strongly inverted" on the same inputs.

## 6. What each result decides

| Result | Decision |
|---|---|
| SP1: the stock rule reaches target before stop clearly more often than a 1:1 rule does by chance, on both sides | OS stays the main directional lane; SP3 and SP4 go ahead as written |
| SP1: it works on one side or one session type only | The lane is limited to that condition and labelled so; the other cell becomes "no alert" |
| SP1: no edge | OS goes back to RECORD (user's decision) and the stock rule is redesigned before more option work |
| SP2: the watched set is the main cause | AL8 / AL11 and the chain catalog come before any ratio change |
| SP3: activity confirmation adds nothing over stock-only | The ratio becomes recorded context; the stock-only arm with the catalog becomes the candidate |
| SP6: F0DTE no better than the matched contract | F0DTE to RECORD (user's decision) |

## 7. Open decisions for the user

1. O3: same-day directional credit, multi-day credit, or observation until one is proven (SP5).
2. F0DTE mode before SP6 has enough sessions: stay ON or RECORD.
3. Call/put balance of the watched set (AL8), after SP2 shows its size.
4. Trading styles (SP10): the seven objectives of the flow policy are taken as given; which risk tags the portal
   offers as filters is the user's choice.

## 8. Status

| Row | State |
|---|---|
| SP1 | History checked Nov 21 21:05 UTC: 5-minute bars exist Jun 8 - Nov 20 (reconstructed to Oct 30, live from Oct 15), daily from Aug 25 2025, 1-minute only from Oct 8. Bars before Oct 15 are reconstructed, not live-observed: results are a research estimate of the rule, not a replay of the live detector |
| SP1 result | **First run done Nov 21** (offline; evidence `backend/.realtime-canary/v3-supervised-20261102/recovery-20261104/evidence/sp1-os-stock-history-20261121/RESULTS.md`). 102 sessions Jun 30 - Nov 20, 1,824 first signals. Target before stop, of the resolved: bullish 47.8% (35-61), bearish 62.7% (48-75), both 55.8% (47-65). Mean move to the close +13 bp, range includes zero. **No edge is shown apart from the market's direction**: bearish 91% in November (SPY -8.1%) and 56% in Jul-Oct; bullish 56% in Jul-Oct and 18% in November. **About three in four signals reach neither the target nor the stop by the close** (target about one ATR from the prior close). SPY direction at the decision and the gap class do not separate good from bad signals |
| SP1 follow-up | By section 6 this is the "no edge" row, with one qualification: the rule does join real moves, it does not pick the days. What it changes: (1) SP4 comes forward - levels and holding time that fit a same-day trade (nearer target, time exit) are tested on these same 1,824 signals before any option work; (2) a market-alignment gate is not built (SP8 still records it); (3) OS mode for Monday is unchanged here - RECORD or ON is the user's decision; (4) the search for what marks a trend day early (relative volume, opening range, first-hour move) is added to SP4 as a recorded feature test |
| SP1b failed breakouts | **Done Nov 21** (same evidence folder, RESULTS.md section SP1b; user's question on false breakouts and traps). 843 first band breakouts: 57% are back inside the band within 30 minutes, up and down alike, in every month. Fading the failure back to the prior close hits 18% against a break-even of 18% (no edge, either direction). The stock goes on through the opposite band edge after 1-4% of failures. Waiting 15-60 minutes for the breakout to hold does not improve it. Tested on the half-ATR band only. **Next (SP9, reversal row):** the same test at levels traders watch - prior day high and low, opening range, VWAP - with a reclaim and relative volume, both directions, before any reversal lane is built |
| SP7 O1 review | **Done Nov 21**: `G106_O1_REVIEW_20261121.md`. O1 is not fixed: a volume / open-interest detection is still published as a trade with the contract type as direction. The direction gate's stock rule was tested on 102 sessions (7,730 samples): right 48.6% at 30 minutes, 48.2% at the close, so the gate is not a candidate for ON. Fix F1-F6: O1 becomes an activity observation with a shadow package for measurement; direction only from a tested source. **F1 built and rehearsed Nov 22** (user's go): switch `REALTIME_V3_O1_ACTIVITY_OBSERVATION`, patch on the r158b tree, not committed, not in an image; ON replay over Nov 18-20: every O1 trade alert becomes an observation, other lanes' alerts unchanged, shadow rows equal the stored alerts 90 of 90 (review section 7) |
| SP7 delayed-data history | **Done Nov 22** (`evidence/o1-observation-20261122/HISTORY.md` part C): `stocks_db_fresh` whole-chain snapshots, 13 names, 31 usable sessions Sep 8 - Oct 30, SPY up on 15. 16,227 observations under today's rule: stock moved with the contract type 48.0% by the close, -0.2 bp (-2.7 to +2.3); option mark to close -2.3%, 37.7% positive, before costs. No split separates it; the day's market decides (calls +36.6% on SPY up days, -19.7% on down days). November's leads on ratio size and chain lean are not confirmed; the bought / sold lead cannot be tested there (no quotes). That database is a usable test bed for chain-based rules; it has no bid / ask and no trade side |
| SP4 exit when faded | **Done Nov 22** (`evidence/sp1-os-stock-history-20261121/RESULTS.md`, SP4 first cut): 842 OS1 breakouts, exits compared on the same signals. Hold to the close +13.9 bp; the alert's plan +10.5 bp; exit at the fade +7.3 bp; fade exit minus hold -6.7 bp (-18.7 to +5.1), bearish -22.0 bp. 77% of breakouts fade during the day. Exit when faded is not a better rule; no exit rule has a range above zero |
| SP4a alert follow-up | **Built Nov 22, in the Monday candidate r158e + f44** (`rollout/monday-r158-20261123/o1obs/OS_ALERT_FOLLOW.md`): `REALTIME_V3_OS_ALERT_FOLLOW` writes Active / Faded / Stopped / Reversed / Target reached on published OS1 / OS2 alerts each window; the portal shows it in the Management column. A state of the setup, not a reversal signal. Replay on the 8 stored OS alerts: 5 faded, 2 reversed |
| Scanner built-ins | **Built Nov 22, in r158e**: six built-in Screener screens (O1's rule on the whole chain, U-SCAN, U-SCAN 0DTE, cash-secured put candidates, credit-spread short put / call candidates) and, behind `REALTIME_V2_OPTIONS_SCREEN_OI_CHANGE`, the day-over-day open-interest change with two screens (D8). Not possible as contract screens: per-name items (term structure, skew, gamma, regime), anything needing trade side, realized volatility, IV history or multi-leg pricing (`WEEKEND_PACKAGE.md`) |
| SP9 traps at levels | **Done Nov 22** (`evidence/sp1-os-stock-history-20261121/RESULTS.md`, SP9): prior-day high / low and opening-range high / low, 2,417 breakouts on 102 sessions. 58% fail within 30 minutes; the reversal trade after the failure reaches 1R before its stop 47.5% (break-even 50%), managed 0.000 R (-0.07 to +0.08). No condition separates it (level, direction, speed, depth, volume, time, SPY, product). With SP1b the second trap definition with no edge: no trap detector is planned from 5-minute bars |
| SP7 observation history | **Built Nov 22** (`evidence/o1-observation-20261122/HISTORY.md`): past sessions under one rule set. Watched contracts Nov 9-20: 105 observations (95 calls, 10 puts); contract type as direction right 36% at the close (-104 bp), option mid to close -13.9%. Whole chain daily: flagged calls and puts near balance. Leads for the new-detector tests, not results: bought / sold side, whole-chain call / put lean per name, ratio size. 10 sessions in one falling stretch: can rule out, cannot qualify |
| SP2-SP6, SP8-SP10 | Planned |
