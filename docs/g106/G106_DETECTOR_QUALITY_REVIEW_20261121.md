# G106 options detector quality review November 21 2026

## Conclusion and scope

**Follow-up review at `4edd770` (Nov 21):** the changes are in the right order, with qualifications recorded in
[matrix section 13.2](G106_IMPLEMENTATION_MATRIX.md#132-fix-and-plan-review-at-4edd770).
DQ1 is committed in `6734666` / r158 and DQ6 in `a4b61dc`; the earlier text below is the original finding, not a claim
that those implementations are still absent. Monday's DQ1 mode is RECORD, so enforcement remains pending. DQ1 fixes
observed bar breaches but still accepts partial stale history and can revive a spot-only breach before a later bar
records it. DQ6 correctly separates execution estimates from model marks; its current grouping is underlying-day and
direction, not a distinct signal identity. DQ2/DQ3 is suitable for further RECORD work with the timing, hashing and
ranking requirements added inline to its [design](G106_DQ2_DQ3_DESIGN_20261121.md#8-review-acceptance-requirements-at-4edd770).
The DQ2/DQ3 and DQ5 patches are for the package after r158, not Monday's image.

Validation for this follow-up: **60 passed**, six Pydantic warnings, across `test_os_setup_revalidation_dq1.py`,
`test_options_alert_execution_dq6.py`, and `test_o1_print_quality_on_op3.py`. Two additional pure checks reproduced
DQ1's residual gaps: a 15-minute-old setup with only its first later bar and no spot returned valid with
`BARS_MISSING/BARS_STALE/SPOT_UNAVAILABLE`; the same signal returned invalid at spot 99, then valid at spot 101 before
any later bar, with stop 100. This is a focused detector review, not a new full r158 deployment certification.

The refill fixes and evidence collection are useful improvements, but the available results do not establish effective strike selection. The next priority is to validate the stock setup at the actual option decision time, separate signal evidence from expression selection, and compare executable candidate packages over the intended holding period. Increasing the number of alerts or streamed contracts alone will not establish quality.

This resumes the interrupted review of `ea66c43`, updated against `4861ad9` and the existing working-copy additions to [the implementation matrix](G106_IMPLEMENTATION_MATRIX.md), sections 11–12. Those additions include Nov 20 EOD evidence and planned Nov 23 modes. Planned modes are not independently verified deployments. The Nov 18 [review](G106_DETECTOR_QUALITY_REVIEW_20261118.md) remains the historical baseline. No production code, policy, runtime setting, or deployment changes are made by this review.

## What has improved

| Item | Assessment at this review |
|---|---|
| QR1 OS refill | Fixes stopping at an unpackageable highest-ranked contract. Still searches the existing qualifying participation set, not the broader chain. |
| QR2 O3 refill | Evaluates additional pairs after an earlier pair fails. Still bounded by watched contracts and the initial ranking/oversample. |
| QR6 identity and 13.7 direction gate | The direction gate is now implemented in `advanced_options_o1_direction_gate.py`. It checks that the stock-confirmed direction agrees with the purchased expression, including the sold-call/bought-call mismatch. The old finding that there is no gate implementation is superseded. Section 12 correctly keeps it RECORD pending its evidence conditions. |
| QR14 OS 0DTE gate | Removes same-day confirming contracts. Nov 20 records show both removed confirmations and some later-expiry substitutions. This is an expiry constraint, not a complete strike selector. |
| QR7 stock-only arm | Provides a useful comparator independent of the 3x ratio, but only over watched contracts. Remains RECORD in section 12. |
| QR8 horizon and AO1 outcomes | Add necessary diagnostics. Horizon scenarios do not yet rank live expressions; outcome returns are not a complete round-trip execution-cost estimate. |
| OP3 and OP11 | Print-quality and stale chain-day-volume evidence address real attribution/input problems. Section 12 plans OP3 ON in r158; committed code and planned deployment must remain separately identified. |
| U-SCAN, V-SKEW, V-TERM, H2 | Improve discovery/context and research inputs. They are not evidence that a tradable strike has been selected well. |

## Findings requiring action

### DQ1 High priority — OS can confirm an already invalidated setup

[`live_signals`](../../backend/realtime/advanced_options_os_participation.py) reconstructs signals at historical five-minute boundaries over the last 30 minutes. It checks their time validity through the stock detector but does not invalidate them against subsequent bars. `evaluate_os_participation` then checks option participation/packageability without rechecking the current stock price against the setup's stop or target.

A synthetic reproduction using the existing stock-bar fixtures has closes 100, 101.1, then 99. The earlier bullish OS1 signal has stop 100 and remains in `live_signals` after the close of 99. A fresh qualifying non-0DTE call can still confirm it and pass the supplied packageability predicate. This demonstrates a selection-path defect; it does not establish how many recorded live alerts were affected. QR8's `STOP_ALREADY_THROUGH` diagnostic does not prevent selection.

Required change: validate the setup with observations available at the current decision cutoff before evaluating any expression. At minimum reject a currently breached stop and an already-consumed target. Specify whether an earlier touch invalidates permanently or requires a new setup; distinguish touch-based invalidation from close-based invalidation. Require a new signal identity for a permitted re-entry. Record explicit invalidation reasons. Test both directions, a breach followed by recovery, target reached, stale/missing current bars, and cutoff boundaries. Apply the same check to RATIO, FLOW20, and STOCK_ONLY paths.

### DQ2 High priority — broader discovery still does not supply the expression selector

OS RATIO confirmation still requires the signal-side watched contract to have a recent retained print, at least 3x volume/OI, and the O1 activity floor. QR1 retries within that set. QR7 uses the watched contracts supplied through the vertical inputs and records that it did not read the chain. U-SCAN's unusual-volume candidates are also not a neutral catalog of liquid expressions.

The distinction matters: a stock breakout can be valid while the best tradable option has ordinary activity. The Nov 19 QR7 study reported only 44 TOP outcomes in 416 signal-windows, with 372 NONE_ELIGIBLE, principally floor/quote failures. These are repeated signal-window observations, not 416 independent trades. Nov 20 QR14 removed confirmation from 17 distinct bearish signals without a non-0DTE replacement; five other signals found a later expiry. Those counts do not prove the full chain lacked suitable later-expiry contracts.

Required change: use a versioned chain expression catalog per underlying, separate from the unusual-activity candidate list. Let the stock signal determine direction and holding horizon; search the catalog for eligible strikes and expiries; refresh the shortlist's quotes before package selection. Preserve signal evidence separately from the purchased ticker. A quote-only contract can be an expression candidate without being evidence of directional flow.

Do not solve this by unbounded chain requests inside each detector window. Build the catalog once per scheduled capture, enforce observation-time/cutoff rules, and share it across detectors. Record chain coverage, incomplete captures, stale Greeks, quote refresh failures, and each elimination stage. Prioritize fresh quote quality and feasible order size; calibrate OI/day-volume floors by detector purpose rather than automatically inheriting O1's 500-contract daily activity threshold.

### DQ3 Medium priority — the stock arm ranks tiny delta differences ahead of substantial costs

[`select_stock_expression`](../../backend/realtime/advanced_options_os_stock_arm.py) sorts lexicographically by distance from absolute delta 0.45, then spread, then DTE distance. A contract at delta 0.4500 and 10% spread ranks ahead of one at 0.4510 and 1% spread, assuming both pass the other constraints. This behavior is reproducible. It concerns the RECORD stock arm; it is not a claim about which live RATIO contract was selected.

Required change: use delta/DTE as suitability bands, then compare execution cost and package response at the intended horizon. Preserve multiple candidates across expiries instead of treating a negligible delta difference as decisive. Evaluate target, stop, unchanged spot, delayed move, and IV-change scenarios with conservative entry and exit assumptions. Without calibrated scenario probabilities, describe these as scenario comparisons rather than expected value. Report the chosen contract and the reasons alternatives lost.

### DQ4 High priority — O1 direction remains unqualified in the current operating mode

The new gate is an appropriate correction and explicitly rejects stock-confirmed direction opposite to the purchased option. Its implementation does not make current O1 outputs qualified while the gate remains RECORD. Activity ratio, print labels, and episode suppression cannot establish the direction of a bought option.

Nov 19's study had 38 bullish alerts on a falling tape, with a reported mean mark-to-close return of -33.5%. Nov 20 has several denominators: section 11 reports 36 O1 alert rows including debit verticals; the direction-validation table counts 21 contracts with earliest selected events. That table finds only one KEEP, with 10 conflicts, nine unknowns and one confirmed against the package. These figures must not be combined as one alert sample. Episode suppression did not improve the kept group's mean on either day's recorded comparison.

Keep the preregistered direction gate conditions and explicitly label current evidence as unqualified. For a future O1 policy, measure unusual activity against time-of-day, expiry/moneyness and underlying baselines; require an independent directional thesis; then choose an expression separately. A single-leg trigger filter improves attribution but does not remove multi-leg contributions from cumulative volume/OI. Large prints or small-print clusters do not establish institutional identity or opening intent.

### DQ5 Medium priority — O3 refill fixes starvation but not candidate geometry

O3 still constructs watched adjacent pairs and oversamples a bounded set ranked principally by credit/width before all structural checks. QR2 can recover a valid later candidate in that set; it cannot find a valid pair excluded before the bounded walk. Dated activity on either leg and the existing trend requirements also remain part of this detector.

The Nov 19 later-window funnel reported 1,694 built pairs, 939 data-eligible pairs, 53 trend-confirmed and zero structurally passing pairs; QR2 changed no outcomes in 57 ON windows. These are funnel counts over windows, not independent trades. Zero output does not itself justify relaxing structural requirements.

Required change: identify the underlying direction, invalidation level and expiry first; build candidate short strikes outside the invalidation region, then enumerate risk-bounded protective widths and validate executable credit. Track how many candidates are lost before and after the oversample. Keep activity-driven O3 distinguishable from any new stock-first credit-spread detector; do not silently remove its defining evidence requirement.

### DQ6 Medium priority — outcome labels are not yet sufficient to qualify strike ranking

[`options_alert_outcomes._point`](../../backend/realtime/options_alert_outcomes.py) computes conservative exits at bid for long legs and ask for short legs, but subtracts the original package entry dollars derived from its stored entry/model marks. This is not automatically ask-entry/bid-exit performance. Returns divide by absolute entry dollars; credit-premium returns are not return on maximum risk. Fees and fill slippage are not deducted. Quote lags and missing outcomes also matter when comparing candidates.

Required change: retain the existing model-mark series, add explicitly labelled executable-entry/exit estimates with fees and slippage assumptions, and report both dollars and return on capital at risk. Publish observation coverage and quote age per horizon; keep missing outcomes missing. Compare alternatives at identical decision times and holding/exit rules, then aggregate by underlying-day/setup rather than counting repeated windows as independent samples.

Nov 20 illustrates the need: the GOOGL F0DTE outcome was missing, and the AMZN OS2 close estimate used a last quote at 20:18. Neither is a fresh observed close fill. More successful package construction or higher quote tolerance cannot establish better returns.

## Guidance for each detector

| Detector | Required signal evidence | Strike selection and validation priority |
|---|---|---|
| O1 | Abnormal activity plus an independently supported direction; disclose side-classification coverage and unknown intent | Separate activity ticker from expression ticker; compare liquid calls/puts and debit spreads on fresh quotes, holding-period response and cost. Keep the new gate's validation separate from activity filtering. |
| OS1 / OS2 | Valid, unexpired and unbreached stock setup at the current cutoff | Broader chain catalog, direction-compatible delta/DTE bands, cost-aware candidate comparison, refresh before packaging. Compare stock-only and flow-supported arms on the same setups. |
| O3 | Existing dated activity and trend/structure requirements, or a separately named stock-first design | Geometry before credit ranking; several expiries and protective widths; executable credit, max loss and invalidation distance. |
| F0DTE | Fresh short-horizon stock/flow evidence with the existing confidence, volume, delta and spread constraints | Treat as a separate expiry-day problem: remaining time, gamma/theta exposure, executable exit liquidity, and strict outcome coverage. Do not lower volume thresholds merely to produce alerts. |
| U-SCAN / V-SKEW / V-TERM | Discovery or volatility-context evidence | Supply observations and candidate context. They should not independently certify a direction or a tradable strike. |

F0DTE's Nov 20 sample is three long-call alerts: one -41.7% bid stop, one missing outcome and one +0.7% bid time exit (+3.2% mid). This is too small to qualify the detector and does not support broadening admission. Section 12 flags it while retaining the existing user-selected ON mode; this review makes no runtime change.

## Recommended implementation order and acceptance checks

1. **DQ1: setup validity.** Add the deterministic revalidation and regression cases before spending more effort on expression breadth. Count affected historical signals without claiming their counterfactual returns are known.
2. **DQ6: comparable outcomes.** Establish decision-time quotes, explicit execution assumptions, fixed horizon/exit rules and missingness reporting for chosen and rejected candidates.
3. **DQ2 and DQ3: broad expression selection in RECORD.** Start with OS1/OS2. Compare the current RATIO arm, watched stock arm and chain stock arm on identical valid setups. Measure eligible-expression coverage, spread/quote age, target/stop response and realized cost-adjusted outcomes. Distinguish no suitable contract from missing data or exhausted budget.
4. **DQ4: O1 evidence gate.** Continue the recorded validation already specified in matrix section 10: at least five sessions including up days, at least 30 kept alerts, comparison by tape direction, and the explicit side-balance decision. Those are minimum readiness conditions, not statistical proof of profitability.
5. **DQ5: O3 geometry.** Replay geometry-first candidate construction and bounded ranking. Add a fixture with a valid candidate beyond the old oversample. Preserve risk constraints and measure whether additional valid pairs are actually useful.
6. **Opening capture and capacity.** Continue OP5 and the consumer-start work together. A broader selector cannot recover prints never acquired. Measure capture freshness and detector latency before raising subscription capacity; the earlier 480-contract expansion was not qualified.

Use successive sessions with distinct market regimes and freeze policy versions before prospective comparisons. Evaluate incremental improvement over a simple liquid-expression baseline. Five H2 sessions establish a starting dataset, not a calibrated activity model. Tune on one period and assess on later sessions; report sample sizes, dependence between alerts, adverse excursion and costs alongside win rate.

## Document corrections and interpretation

- Target-design section 13 is a desired contract, not a description of every currently active path. OS RATIO still requires participation; O3 still uses watched pairs; QR7/QR8 remain RECORD in the latest mode table. Link each requirement to its implementation mode and evidence row.
- The flow-study review should avoid turning sample-specific research findings into universal labels. Small size is a proxy, not proof of retail identity; large size is not proof of an institution. Historical classification accuracy is not a fixed accuracy ceiling for this feed. Volume/OI does not reveal which trades opened positions, net new positioning, or intent. The [OIC explanation of open interest](https://www.optionseducation.org/news/open-interest-why-it-matters) distinguishes session trading volume from outstanding positions; proposed opening/institutional labels should state the missing information.
- Maintain separate counts for windows, distinct signals, distinct contracts, package variants, alert rows and independent underlying-day observations. Nov 19/20 tables use several of these units.
- The latest matrix's Nov 23 modes are decisions/plans; do not rewrite them as completed deployment evidence. Preserve the distinction between committed source, worktree builds, RECORD evidence and ON qualification.

## Validation record

Before the interruption, the targeted refill, identity, stock-arm, horizon, evidence, expiry-gate, outcomes, U-SCAN, V-SKEW, V-TERM and H2 suite passed: **299 tests**, with six Pydantic warnings, at `ea66c43`. This is implementation coverage, not market-performance validation.

Resumed validation at `4861ad9`: **98 passed**, six Pydantic warnings, across `test_o1_direction_gate_13_7.py`, `test_o1_print_quality_op3.py`, `test_breadth_stale_day_volume_op11.py`, `test_os_stock_arm_fu3.py`, `test_os_participation.py` and `test_os_zero_dte_gate_qr14.py`. [The saved offline reproducer](G106_DETECTOR_QUALITY_REPRO_20261121.py) also completed successfully: DQ1 retained and confirmed the breached-stop signal with a stubbed packageability predicate; DQ3 selected the wider-spread synthetic contract. Its assertions document current behavior and should be replaced by desired-behavior regression tests when the fixes are implemented.

Evidence basis: committed code and tests; G106 matrix sections 7–12; `G106_PLAN_20261119.md`; `G106_MATRIX_NIGHT_20261119.md`; target design; flow-study review; and the previously inspected saved Nov 19 evidence under `backend/.realtime-canary/v3-supervised-20261102/recovery-20261104/evidence/eod-20261119/`. Nov 20 outcome figures above are attributed to matrix sections 10–12, not independently recomputed returns. No fresh live-service or database inspection was performed in this resumed review.
