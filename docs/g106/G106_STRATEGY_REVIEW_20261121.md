# Options strategies review: do they make sense, and do they cover rising and falling markets? (Nov 21 2026)

Companion to [`G106_DETECTOR_MANUAL_20261121.md`](G106_DETECTOR_MANUAL_20261121.md). A broader review than the
detector quality reviews of Nov 18 and Nov 21, which examined individual defects (DQ1-DQ6). The question here is the
strategy set as a whole. Code read at `main` `4edd770`; results quoted from the G106 matrix and
[`G106_DETECTOR_RESEARCH.md`](G106_DETECTOR_RESEARCH.md). No code, switch or deployment was changed. No test was run
for this review.

## Final position (Nov 21, after both reviews)

The follow-up assessment below is accepted on all seven points. The work that follows from it is in
[`G106_STRATEGY_PLAN_20261121.md`](G106_STRATEGY_PLAN_20261121.md) (rows SP1-SP10). What changed against the first
version of this review:

| # | First version said | Final position |
|---|---|---|
| 1 | The ratio leans against the move and explains the call/put imbalance | The ratio is one part. Checked in the Nov 17 research (lines 127, 151, 165): Nov 16 full chain with the floor 209 calls / 227 puts; watched set 57 / 6. **Which contracts are watched matters at least as much as the ratio.** Each selection stage is counted by side before any cause is named (SP2) |
| 2 | OS is the only sound directional idea; the ratio confirmation works against it | OS is the best place to start validation, not a proven strategy. The conflict with the ratio is a hypothesis to test on the same signals and the same contracts (SP3) |
| 3 | O1 is an activity finder | Unchanged |
| 4 | O3 opposes the trend through the ratio; a 7-30 day spread must be held for days | **Withdrawn for O3.** A call credit spread is bearish, so call activity after a fall can supply a spread *with* the trend. Days to expiry do not set the holding time. O3 needs a chosen holding policy (SP5) |
| 5 | F0DTE evidence is against it | Not shown either way. Three alerts and one shadow session cannot decide. It needs matched baselines (SP6) |
| 6 | All outcomes are from falling days | Too strong. The study has 4 UP, 11 DOWN and 30 RANGE name-days. Rising-market behaviour is still not qualified. Overnight gap and intraday trend are counted apart (SP1) |
| 7 | Reversal, range and volatility conditions must be covered | A condition with no qualified strategy gets **no alert**. That is a valid result. A lane is added only with a measurable rule (SP9) |

The three clocks are kept apart everywhere in the plan: how long a signal may be entered (`valid_until`), how long the
position is held, and when the option expires.

Sections 1-7 below are the first version with the other reviewer's corrections applied in place. Section 6 is
superseded by the plan.

## Follow-up assessment at c9b60e9

The main conclusion is supported: symmetric formulas have not produced reliable directional option selections, and
the system needs evidence for direction, contract selection and exits separately. Several explanations below need
narrowing before they become implementation requirements. This follow-up checks the strategy claims against source
code and the cited research; it does not recompute market outcomes or certify a deployed configuration.

| Review claim | Assessment | Consequence for the plan |
|---|---|---|
| 1. Symmetric code, asymmetric alerts | **Supported for the mirrored detector formulas; the complete pipeline is not symmetric.** The research reports call-first selection and bullish fallback behavior. The ratio's effect depends on moneyness, DTE, floor and watched-set composition | Decompose each selection stage by side before attributing the entire imbalance to volume/OI. Equal alert counts are not the objective; comparable opportunity coverage and predictive quality are |
| 2. OS direction versus ratio confirmation | **Plausible conflict and a strong experiment, not a demonstrated universal causal law.** OS has an explicit breakout/pullback hypothesis; this is not proof of predictive edge or the only coherent directional idea. O3 also has a stock-trend thesis | Compare OS stock-only, RATIO and FLOW20 using the same candidate universe, timing and exit rules. Then vary watched versus chain universe separately. Avoid changing signal filter and contract universe simultaneously when claiming why performance improved |
| 3. O1 as activity discovery | **Agree.** A bought call/put direction cannot be inferred from volume/OI. The gate removes unconfirmed expressions; it cannot create missing put candidates | Keep activity observation distinct from direction and purchased expression. A time-of-day baseline addresses unusualness, not direction by itself. Low kept counts are useful honesty, not proof that all rejected signals were bad |
| 4. O3 holding period | **The same-day package deadline is verified; the intended holding policy needs a decision.** No O3 alert is reported in the cited evidence, not a proof that it can never alert. A 7-30 DTE spread is not inherently a multi-day trade | Test a deliberately intraday version against a separately specified multi-day version. Do not conclude that intraday credit spreads necessarily earn almost nothing: direction and volatility repricing can matter before time decay does |
| 5. F0DTE directional value | **Not demonstrated by the current evidence.** Three live alerts and one shadow session cannot isolate the signal's incremental value from the market move, contract selection and costs | Compare against matched liquid 0DTE contracts and a stock-only directional baseline at the same times. Split calls/puts, stock/index and with/against contemporaneous trend. Keep missing results missing. RECORD is a reasonable recommendation, not an enacted mode change |
| 6. Rising-market proof | **Agree that generalization is unproven; “all outcomes are from falling days” is too strong.** The Nov 17 study includes Nov 11 and reports 4 UP, 11 DOWN and 30 RANGE name-days. Nov 11 was largely gap-up then range, not a sustained intraday uptrend | Separate overnight gap, intraday market trend and individual-stock trend. Extend the stock-rule replay, but require option quote/Greek/cost data to establish option profitability |
| 7. Missing regimes | **No qualified dedicated reversal, range or relative-volatility trading lane in the reviewed deployment.** Context already exists: V-TERM/V-SKEW observations and volatility evidence; that is not a trade rule | Do not force an alert for every regime. Abstention is valid. Add strategies only after a measurable hypothesis, execution rule and prospective comparison exist; “high IV” alone is not a sell signal |

### The ratio evidence that changes the diagnosis

The [Nov 17 research](G106_DETECTOR_RESEARCH.md), sections 0 and 2.1, reports **464 calls / 276 puts** above 3x on the
Nov 16 near-spot chain *without* the floor. With the floor the same table has **209 calls / 227 puts**. The watched
set had **57 calls / 6 puts** passing ratio plus floor (DTE >= 1 in the summary). These populations are not identical,
so their differences are not a clean causal decomposition, but they directly contradict “puts do not pass on down
days.” They show why the watched universe, expiry mix and filters must be studied alongside the ratio. The reported
0.4-0.75 OI relationship is a sample/bucket observation, not a rule true at every strike or in every future session.

For O3, do not transfer O1's contract-type direction mechanically: a **call credit spread is bearish** and a put
credit spread bullish. Call activity may supply an O3 bearish spread, while it supplies an O1 long call. O3's ratio
dependency restricts coverage, but the claim that it opposes direction needs a separate O3 side-by-side funnel.

### Entry validity, holding period and expiry are different clocks

OS `valid_until` limits acceptance of the stock signal; it is not an implemented position time-stop. An option's DTE
describes its expiry, not the intended holding duration. The valid concern is the missing explicit link between the
strategy thesis, the package exit deadline and the outcome being evaluated. DQ6 prices supplied outcome points;
it does not, by itself, replay first stop/target touches or implement a managed exit engine.

For OS, preregister entry expiry, stock-based stop/target, maximum holding time from actual entry and session-close
cap separately. For O3 choose intraday directional credit versus multi-day credit as distinct experiments. A multi-day
version also needs retained positions, later-session marks, overnight gaps, event/assignment handling and exit rules.
OIC describes a [bear call spread](https://www.optionseducation.org/strategies/all-strategies/bear-call-spread-credit-call-spread)
as benefiting from a declining underlying as well as time decay; DTE alone does not settle its useful holding period.

### Next experiments, in priority order

1. **Validate the stock hypothesis.** Replay OS1 and OS2 separately across available multi-month history; verify the
   history actually exists and is usable before promising a duration. Include gap-and-go, trend, recovery, range and
   event sessions. Use information available at entry, realistic next-observation entry, and fixed policy versions.
   Record target-before-stop, signed forward return, adverse/favorable excursion and coverage. If both levels occur
   in one OHLC bar, use finer data or mark ordering ambiguous; do not assume the favorable level happened first.
2. **Isolate confirmation from expression.** On each valid signal, compare no activity confirmation, RATIO and FLOW20
   while holding the candidate selector constant. Separately compare watched versus full-chain expressions with the
   same confirmation. Use the new DQ6b signal ids for paired outcomes and cluster inference by underlying/day.
   Measure skipped opportunities and quote coverage as well as the selected sample; FLOW20 unknown is not bearish.
3. **Evaluate exits and costs.** Keep the same actual entry and exit rules for all expression arms. Compare the
   chosen contract against a simple liquid-delta-band baseline. A +60-minute stock-direction hit is not an option win
   rate, target-before-stop rate or net trading edge; magnitude, losses, IV, spread and holding time still matter.
4. **Test market context as a feature before a veto.** Record individual-stock and index trend *at the decision*,
   not the eventual day close. O3 already has a stock-trend gate; OS already uses stock price structure. A universal
   market-alignment requirement can suppress useful relative-strength and reversal setups. Test its incremental value.

Supporting corrections: the 1.0 versus 1.3 term-structure cutoffs may describe “inverted” and “strongly inverted,”
respectively. Standardize tenor/variance definitions and labels before assuming one number must replace the other.
The bullish fallback paths are real code-quality concerns, but their occurrence in valid emitted packages has not
been measured; they should not be presented as an established cause of the observed call imbalance.

Current-source note: `94ac8fc` adds DQ1b history validation and invalidation persistence (r158b); `c9b60e9` adds DQ6b
signal grouping. Earlier r158/DQ1 and day-cluster-only descriptions below are historical. Their deployment status and
full regression qualification are outside this strategy-level follow-up. No runtime switch is changed here.

## 1. Conclusion

1. **The detector formulas are mirrored.** Bullish and bearish rules use the same numbers in O1, OS1, OS2, O3 and
   F0DTE. No lane is "calls only", but selection priorities and fallbacks can introduce pipeline asymmetry.
2. **In practice, the alerts have not followed the market.** Three of the five lanes take evidence from the vol/OI
   ratio inside the watched set. On the down days recorded so far that combination produced mostly bullish alerts
   and few bearish ones. How much comes from the ratio and how much from the contract selection is not yet measured.
3. **OS1 / OS2 is the clearest starting point for directional validation.** The stock hypothesis is explicit and
   trend-following. O3 also has a directional stock thesis; neither is qualified merely by having a coherent rule.
4. **Nothing is proven in a rising market.** Recorded sessions run Nov 10-20, a sell-off; Nov 11 is the one clear up
   day at the index close. The sample includes rising and ranging name-days, but no adequate rising-regime validation.
5. **Two market conditions have no detector at all**: reversals and sideways ranges. Both are planned.

## 2. Coverage by market condition

| Condition | What should alert | What does today | Verdict |
|---|---|---|---|
| Rising trend | Long calls, call debit spreads, put credit spreads | OS1 / OS2 bullish (6 alerts on Nov 11). O1 call alerts fire on any day | Partly covered; not measured |
| Falling trend | Long puts, put debit spreads, call credit spreads | OS bearish signals appear but few confirm. O1 gives calls instead (Nov 19: 324 call packages, 3 put) | **Poorly covered** |
| Reversal at a level | A lane that waits for the stock to turn | Nothing. O1 calls into a selloff act as one by accident and lose | Not covered (QR12 planned) |
| Sideways range | A neutral structure (iron condor) | Nothing. O3 is a trend trade, not a range trade | Not covered (CR3 planned) |
| Relative volatility value | Trade a supported implied-versus-forecast-volatility discrepancy after costs | Volatility context/observations exist; no qualified trading lane implements that comparison | Trading rule not covered (V-RICH, V-CHEAP planned); absolute high/low IV is insufficient |

## 3. The main problem: the vol/OI ratio and the watched set together lean against the move

**Proposed mechanism** (supported by aggregate comparisons in the five-session Nov 17 study). The option type that was in the money
at yesterday's close had lower open interest in the studied buckets. After a fall, the strikes near the new price
are ones where calls were in the money, so those calls have small open interest and reach 3x easily. The puts there
have large open interest and do not. After a rise it is the mirror.

**What it does to each lane**

| Lane | Uses the ratio for | Effect |
|---|---|---|
| O1 | Its trigger, with direction = contract type | Counter-trend skew in the observed sample; direction and strength depend on the universe, floors and expiry mix. Symmetric future behavior is not established |
| OS1 / OS2 (RATIO) | Confirming a contract of the signal's type | The signal follows the trend; the confirmation needs the type the ratio disfavours on that day. In the watched set, bearish signals on the recorded down days rarely confirmed |
| O3 | Required activity on one leg | Restricts eligible pairs; direction comes from the credit structure and stock trend, not call/put type as in O1. Contribution to zero output needs a separate funnel |

**Evidence**
- Nov 16 (down): near the price, 464 calls against 276 puts reached 3x. Nov 11 (up): 249 calls against 417 puts.
- O1: Nov 18 16 alerts, all bullish, -18.2% to the close. Nov 19 38 alerts, all bullish, -33.5%, every name down about
  3%. Nov 20 19 calls and 2 puts, all names down.
- OS: Nov 16 no bearish confirmation under v2. Nov 19 the only confirming contract was a deep in-the-money 0DTE put.
  Nov 20 17 bearish signals lost their confirmation to the 0DTE gate with no replacement.
- The up-day half of this is the mechanism plus one session (Nov 11); it is my reading, not a measured result.

**What follows.** The ratio shows activity relative to OI; it should not set direction (O1). For OS, making it mandatory
can unnecessarily suppress stock setups. Test replacing it with recorded context against RATIO and FLOW20 on identical
setups and candidate universes. The observed conflict is a reason for that experiment, not proof that the ratio always
works against the stock trend.

## 4. Lane by lane

### 4.1 O1: an activity finder, not a strategy

- **Makes sense as**: a list of contracts with unusual volume.
- **Does not make sense as**: a directional trade. Volume above open interest does not say who bought, whether the
  trade opened or closed a position, or which way they expect the stock to go.
- **The direction gate is the right fix**, and its conditions are sensible. Expect it to leave very few alerts: 0 of 38
  on Nov 19, 1 of 21 on Nov 20. That is the honest size of O1's tradable output today.
- **The gate cannot create missing bearish candidates.** It only removes. Puts must first pass the 3x rule, and few
  did in the watched set on the studied down day; full-chain floor-pass counts were much more balanced. The planned
  baseline rule (QR10) is a candidate improvement, not a directional model. In the Nov 17 replay it was
  the only rule balanced on the down day (12 bullish / 13 bearish).
- **Debit spreads** lower the cost of a wrong call but inherit the direction problem. In the Nov 16-18 replay the
  single leg beat its spread 125 of 165 times.
- **Small code point**: when a package's direction cannot be read, the code falls back to bullish
  (`advanced_options_projection.py:1533`, `advanced_options_o1_episodes.py:484`). It should be "unknown".

### 4.2 OS1 / OS2: the soundest idea, held back by its confirmation

- **Makes sense**: a break of half an ATR beyond yesterday's close, with yesterday's close as the stop and an equal
  target. Simple, symmetric, and it defines its own exit levels. In the Nov 17 study OS signals confirmed by flow were
  right 63% of the time at 60 minutes (n = 94).
- **Problem 1, confirmation** (section 3). The alternatives are already built in RECORD. FLOW20 followed the day in
  replay: 30 bearish and 0 bullish on Nov 16, 45 bullish and 1 bearish on Nov 11. The chain catalog (DQ2 / DQ3) found
  a contract for 98 of 98 signals on Nov 19 and 259 of 267 on Nov 20, against 30 and 171 for the watched arm.
- **Problem 2, the option exit is not linked to the thesis.** The stock signal has a stop and target with 30-minute
  entry validity. The package deadline is the close, without those stock levels driving a managed exit. Choose the
  holding rule explicitly; validity alone does not imply a 30-minute holding period. DQ1/DQ1b prevent entry on failed
  setups when ON; their presence in an image does not imply enforcement in RECORD.
- **Problem 3, one entry pattern.** OS1 needs the previous close inside the band. A stock that gaps beyond the band
  at the open and keeps going never gives an OS1. OS2 can catch it only after a pullback. Strong trend days, the days
  that matter most, are the ones most likely to be missed or entered late.
- **Problem 4, no filter for the wider market.** A bullish break in one stock while SPY and QQQ are falling is taken
  the same as one with the market. The regime label exists but nothing reads it.
- **Small code point**: a bearish target is checked to be above zero only in the v2 path; the v1 path
  (`advanced_options_native_loader.py`, `_load_os`) does not catch the error. It needs a fall of more than 50% from
  yesterday's close, so it is theoretical.

### 4.3 O3: reasonable design, unproven, and one inconsistency

- **Makes sense**: selling a spread beyond the invalidation level in the direction of the 30-minute trend. Symmetric.
- **No O3 alert in the recorded sessions**, so there is nothing to judge in either direction.
- **Three things hold it back**: it needs O1-type activity on a leg (section 3); it only pairs neighbouring watched
  strikes; and its two-candidate shortlist per name mixes puts and calls, so the side that cannot pass the trend check
  can take both places. DQ5 addresses the second. The refill softens the third.
- **Holding-policy mismatch to resolve**: the spread is 7-30 days from expiry, but the package ends at the same day's close
  (`advanced_options_o3_producer.py:314`) and no stop or target is applied live. Intraday returns can come from
  direction and volatility repricing, but must exceed execution costs; expiry alone does not establish the holding period. The policy's own
  values (take profit at 50% of the credit, stop at 2x, exit at 3 days to expiry) exist only in the offline path. If
  O3 starts alerting, its outcomes will be measured on a holding period the strategy was not designed for.
- **It is not a range strategy.** It needs a trend. Sideways days remain uncovered.

### 4.4 F0DTE: symmetric rule, no directional value shown

- **Makes sense in form**: it is the only lane with a target, a stop and a time exit, and it uses bought flow rather
  than the ratio.
- **Evidence is against it so far.** 3 live alerts, all calls on a day every name fell. The price-following shadow on
  Nov 20 gave 54 triggers: stock calls -28.9% (n 29), stock puts +17.3% (n 14), index calls -22.2% (n 9). The result
  followed the tape, not the signal. "Bought at the ask" did not indicate direction on either down day.
- **Structural limits**: fixed opening strikes can leave few or no contracts inside the delta range after a large
  move; measure this by window. In the 0-5 day bucket calls rank ahead of puts while the balance rule is in RECORD.
- **It ignores the stock.** The stock's 5-minute move is recorded on each line but does not decide.

## 5. Issues across all lanes

| # | Issue | Why it matters |
|---|---|---|
| 1 | No shared broad-market alignment policy | O3 already requires stock trend, and OS uses stock structure. Record contemporaneous index alignment separately and test whether it improves each lane rather than imposing a universal veto |
| 2 | The watched set decides what can alert, and it is tilted | Without the balance rule, short-dated calls rank first (Nov 16: 73 calls, 16 puts at 0-5 days). With AL11 v3 ON it follows yesterday's volume: Nov 20 had 149 calls and 235 puts. Either way one side is thin on the day the market turns |
| 3 | Observed alerts are dominated by long-premium expressions | O3 can sell credit but has no reported alerts in the sample. Debit spreads contain a sold leg, so net Greeks matter. Volatility context exists, but a qualified relative-value trading rule does not; high IV or STRESS alone does not establish mispricing |
| 4 | Only F0DTE has managed exits | O1, OS and O3 packages run to the close. Results to the close mix the signal's quality with a holding rule nobody chose on purpose |
| 5 | Inadequate independent rising-regime evidence | Some rising/ranging name-days exist, but the strategy set is not qualified across sustained uptrends, downtrends and ranges |
| 6 | Options data starts 8-10 minutes after the open, first alerts 35-50 minutes after | The strongest directional window of the day is mostly missed. r158 (OP5) addresses the start |
| 7 | Potentially confusing term-structure labels | V-TERM uses 1.3; regime uses 1.0. Confirm comparable tenors/inputs, then distinguish inversion from severity before deciding whether thresholds should coincide |

## 6. What I would do, in order

**Superseded by [`G106_STRATEGY_PLAN_20261121.md`](G106_STRATEGY_PLAN_20261121.md).** The order changed: the stock
signal is validated first, then confirmation, contract selection and exits are compared one at a time. The list
below is kept as the first version.

1. **Treat OS1 / OS2 as the main directional lane and change how it picks the option.** Take the chain catalog and
   cost-aware ranking (DQ2 / DQ3) through RECORD as planned, and compare it and FLOW20 against RATIO on the same
   setups, split by bullish and bearish. The ratio should end as recorded context, not as the required confirmation.
2. **Test the OS stock signal over a long history, now.** The stock rule needs only daily and 5-minute bars, not
   options data. A replay over many months of the Equity history, split by up and down market days, would show
   whether the breakout reaches its target before its stop in both directions. This is the cheapest way to close
   issue 5 without waiting for up days. It is offline and must not run on the live host during the session.
3. **Give each package an exit that matches its idea.** OS: stock stop/target, entry validity and a separately chosen holding horizon. O3:
   decide between a multi-day hold with the policy's take-profit and stop, or record it as an observation until that
   exists. Start offline: DQ6 prices fixed outcome points; first-touch stop/target replay requires additional path logic.
4. **Record the stock check and the market direction on every alert of every lane**, including F0DTE and O3, so each
   lane can be judged "with the tape" against "against the tape" from the same lines.
5. **Decide the call/put balance (AL8).** It is condition V5 of the direction gate and it affects O1, OS and F0DTE.
6. **F0DTE to RECORD** until it follows the price and shows value with a stock-agreement condition. This is the
   user's call; the matrix already flags it.
7. **Keep O1 as an observation feed.** Let the direction gate reach its conditions; do not expect volume from it.
   Build the baseline rule (QR10) before spending more on O1 gates.
8. **Then the uncovered conditions**: reversal lane (QR12) and a neutral structure for range days (CR3), observation
   first.

## 7. Limits of this review

- Rules were read from code by three read-only passes; four facts were re-checked by hand (O3 same-day exit, the
  bullish fallback, call priority in the short-dated bucket, the OS band rule). Deployed switch values come from
  `backend/.env.live-switches`, not from the running containers.
- No outcome was recomputed. All figures are quoted from the matrix, the Nov 17 research and the Nov 21 review.
- The samples are small and from one market phase. The mechanism in section 3 is supported by aggregate counts in
  one five-session study; its share of the imbalance against contract selection, and its up-day consequences, are
  not measured.
